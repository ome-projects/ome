package replicator

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/ociobjectstore"

	"sigs.k8s.io/ome/internal/ome-agent/replica/common"
	"sigs.k8s.io/ome/pkg/logging"
	testingPkg "sigs.k8s.io/ome/pkg/testing"
	"sigs.k8s.io/ome/pkg/utils/storage"
	testsupport "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/xet"
)

func newHFToOCIReplicator(localPath string, hub *fakeHubClient, transfer *fakeTransfer) *HFToOCIReplicator {
	logger := testsupport.SetupMockLogger()
	return &HFToOCIReplicator{
		Logger: logger,
		Dependencies: Dependencies{
			LocalPath:   localPath,
			Connections: 1,
			HubClient:   hub,
			TargetStore: storeWithLogger(logger),
			Transfer:    transfer,
		},
		ReplicationInput: common.ReplicationInput{
			SourceStorageType: storage.StorageTypeHuggingFace,
			TargetStorageType: storage.StorageTypeOCI,
			Source:            ociobjectstore.ObjectURI{BucketName: "meta-llama/llama-3-70b-instruct"},
			Target:            ociobjectstore.ObjectURI{BucketName: "target-bucket", Namespace: "target-bucket-ns", Prefix: "target-prefix/"},
		},
	}
}

func TestHFToOCIReplicator_Replicate_Success(t *testing.T) {
	localPath := t.TempDir()
	workspace := filepath.Join(localPath, ReplicaWorkspacePath)
	writeFiles(t, workspace, "config.json")
	hub := &fakeHubClient{download: func(context.Context, *xet.SnapshotRequest) (string, error) {
		return workspace, nil
	}}
	transfer := &fakeTransfer{}

	err := newHFToOCIReplicator(localPath, hub, transfer).Replicate(CreateCommonMockReplicationObjects(1))

	assert.NoError(t, err)
	assert.Equal(t, 1, hub.downloads, "the snapshot should be downloaded")
	assert.Equal(t, []string{"target-prefix/config.json"}, transfer.uploaded(), "the downloaded file should be uploaded under the target prefix")
	_, err = os.Stat(workspace)
	assert.True(t, os.IsNotExist(err), "the workspace should be removed after the upload")
}

func TestHFToOCIReplicator_Replicate_Failure(t *testing.T) {
	localPath := t.TempDir()
	workspace := filepath.Join(localPath, ReplicaWorkspacePath)
	writeFiles(t, workspace, "config.json")
	hub := &fakeHubClient{}
	transfer := &fakeTransfer{}
	replicator := newHFToOCIReplicator(localPath, hub, transfer)
	objs := CreateCommonMockReplicationObjects(1)

	// Test download error
	hub.download = func(context.Context, *xet.SnapshotRequest) (string, error) {
		return "", errors.New("download error")
	}
	err := replicator.Replicate(objs)
	assert.Error(t, err)
	assert.Empty(t, transfer.uploaded(), "nothing should be uploaded if the download fails")
	assert.ErrorContains(t, err, "download error")

	// Test upload error
	hub.download = func(context.Context, *xet.SnapshotRequest) (string, error) {
		return workspace, nil
	}
	transfer.uploadErr = failEvery(errors.New("upload error"))
	err = replicator.Replicate(objs)
	assert.Error(t, err)
	assert.ErrorContains(t, err, "some files failed to upload")
	assert.Equal(t, []string{"target-prefix/config.json"}, transfer.uploaded(), "the upload should be attempted")
}

func TestDownloadFromHFLogsProgressAtTheConfiguredInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := newInfoLineLogger()
		hub := &fakeHubClient{download: func(context.Context, *xet.SnapshotRequest) (string, error) {
			time.Sleep(25 * time.Second)
			return "/tmp/model", nil
		}}

		path, err := downloadFromHF(common.ReplicationInput{}, Dependencies{HubClient: hub, ProgressLogInterval: 10 * time.Second}, "", logger)

		require.NoError(t, err)
		require.Equal(t, "/tmp/model", path)
		require.Len(t, logger.progressLines(), 2, "a 25-second download logs progress at 10 and 20 seconds")
	})
}

// Directory uploads preserve file names and wait for all workers.

type fileUploadCall struct {
	store    *ociobjectstore.OCIOSDataStore
	object   ociobjectstore.ObjectURI
	path     string
	contents string
}

type fileReadingTransfer struct {
	fakeTransfer
	files []fileUploadCall
}

// Upload records the bytes at the worker's path, including attempts that fail to open the file.
func (transfer *fileReadingTransfer) Upload(store *ociobjectstore.OCIOSDataStore, object ociobjectstore.ObjectURI, path string) error {
	contents, err := os.ReadFile(path)
	transfer.files = append(transfer.files, fileUploadCall{store, object, path, string(contents)})
	return err
}

// directoryTestDependencies uses one worker so its calls follow the walk order.
func directoryTestDependencies(transfer ObjectTransfer) (Dependencies, *testsupport.MockLogger) {
	logger := testsupport.SetupMockLogger()
	return Dependencies{Connections: 1, TargetStore: storeWithLogger(logger), Transfer: transfer}, logger
}

// directoryLogLines includes the level and the formatted text in the order they were logged.
func directoryLogLines(logger *testsupport.MockLogger) []string {
	var lines []string
	for _, call := range logger.Calls {
		message := fmt.Sprintf(call.Arguments.String(0), call.Arguments.Get(1).([]any)...)
		lines = append(lines, call.Method+" "+message)
	}
	return lines
}

// TestUploadDirectoryStart checks which requests finish before reading the source.
func TestUploadDirectoryStart(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	for _, row := range []struct {
		name          string
		count         int
		noStore       bool
		expectedError string
		wantLogs      []string
	}{
		{"missing store takes precedence over zero count", 0, true, "target ociOSDataStore is nil", nil},
		{"positive count needs a store", 1, true, "target ociOSDataStore is nil", nil},
		{"zero count skips the walk", 0, false, "", []string{"Infof No objects to upload (numberOfObjects: 0), skipping upload"}},
		{"negative count skips the walk", -2, false, "", []string{"Infof No objects to upload (numberOfObjects: -2), skipping upload"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			transfer := &fakeTransfer{}
			dependencies, logger := directoryTestDependencies(transfer)
			if row.noStore {
				dependencies.TargetStore = nil
			}
			err := uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, missing, row.count)
			if row.expectedError != "" {
				require.EqualError(t, err, row.expectedError)
			} else {
				require.NoError(t, err)
			}
			require.Empty(t, transfer.uploaded())
			require.Equal(t, row.wantLogs, directoryLogLines(logger))
		})
	}
}

// TestUploadDirectoryEmpty checks that an empty tree needs neither a transfer nor a logger.
func TestUploadDirectoryEmpty(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "empty"), 0o755))
	dependencies := Dependencies{Connections: 1, TargetStore: &ociobjectstore.OCIOSDataStore{}}
	require.NoError(t, uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 1))
}

// TestUploadDirectoryObjectNames checks the destination and bytes of every file in walk order.
func TestUploadDirectoryObjectNames(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "z", "parts/index", "parts.bin", ".index", "parts/a")
	for _, row := range []struct{ name, prefix, wantPrefix string }{
		{"bucket root", "", ""},
		{"plain prefix", "models", "models/"},
		{"one trailing slash", "models/", "models/"},
		{"repeated slashes", "/a//b//", "/a//b//"},
		{"slash prefix", "/", "/"},
	} {
		t.Run(row.name, func(t *testing.T) {
			transfer := &fileReadingTransfer{}
			dependencies, logger := directoryTestDependencies(transfer)
			dependencies.Checksum = &common.ChecksumConfig{UploadEnabled: true, ChecksumAlgorithm: SHA256ChecksumAlgorithm}
			target := ociobjectstore.ObjectURI{BucketName: "bucket", Namespace: "space", Prefix: row.prefix,
				ObjectName: "other-name", Region: "other-region", Metadata: map[string]string{"other": "value"}}
			require.NoError(t, uploadDirectory(dependencies, target, root, 1))
			order := []string{".index", "parts/a", "parts/index", "parts.bin", "z"}
			require.Len(t, transfer.files, len(order))
			for i, name := range order {
				checksum := sha256.Sum256([]byte(name))
				object := ociobjectstore.ObjectURI{BucketName: "bucket", Namespace: "space", ObjectName: row.wantPrefix + name,
					Metadata: map[string]string{OCIObjectSHA256MetadataKey: base64.StdEncoding.EncodeToString(checksum[:])}}
				require.Same(t, dependencies.TargetStore, transfer.files[i].store)
				require.Equal(t, fileUploadCall{dependencies.TargetStore, object, filepath.Join(root, name), name}, transfer.files[i])
			}
			require.Empty(t, logger.Calls)
		})
	}
}

// TestUploadDirectoryFileRoot checks the local path and object name when the root is itself a file.
func TestUploadDirectoryFileRoot(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "index")
	transfer := &fileReadingTransfer{}
	dependencies, logger := directoryTestDependencies(transfer)
	path := root + string(filepath.Separator) + "." + string(filepath.Separator) + "index"
	require.NoError(t, uploadDirectory(dependencies, ociobjectstore.ObjectURI{Prefix: "models/"}, path, 1))
	require.Equal(t, []fileUploadCall{{
		dependencies.TargetStore, ociobjectstore.ObjectURI{ObjectName: "models/."}, filepath.Join(root, "index"), "index",
	}}, transfer.files)
	require.Empty(t, logger.Calls)
}

// TestUploadDirectoryLinks checks which link names reach storage and which bytes the worker reads.
func TestUploadDirectoryLinks(t *testing.T) {
	target := t.TempDir()
	writeFiles(t, target, "index")
	for _, row := range []struct {
		name, target, contents string
		readFails              bool
	}{
		{"file link reads target bytes", filepath.Join(target, "index"), "index", false},
		{"directory link is attempted as a file", target, "", true},
		{"dangling link is attempted even after a checksum warning", filepath.Join(target, "missing"), "", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			root := t.TempDir()
			link := filepath.Join(root, "link")
			require.NoError(t, os.Symlink(row.target, link))
			transfer := &fileReadingTransfer{}
			dependencies, logger := directoryTestDependencies(transfer)
			dependencies.Checksum = &common.ChecksumConfig{UploadEnabled: true, ChecksumAlgorithm: SHA256ChecksumAlgorithm}
			err := uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 1)
			checksum := ""
			if row.readFails {
				_, readError := os.ReadFile(link)
				require.Error(t, readError)
				require.EqualError(t, err, "some files failed to upload")
				require.Equal(t, []string{"Warnf Failed to compute checksum for " + link + ": " + readError.Error(),
					"Errorf error when uploading a file: upload failed for " + link + ": " + readError.Error()}, directoryLogLines(logger))
			} else {
				require.NoError(t, err)
				require.Empty(t, logger.Calls)
				sum := sha256.Sum256([]byte(row.contents))
				checksum = base64.StdEncoding.EncodeToString(sum[:])
			}
			object := ociobjectstore.ObjectURI{ObjectName: "link", Metadata: map[string]string{OCIObjectSHA256MetadataKey: checksum}}
			require.Equal(t, []fileUploadCall{{dependencies.TargetStore, object, link, row.contents}}, transfer.files)
		})
	}
}

// TestUploadDirectoryTransferErrors checks that later files run and every failed transfer appears in the log.
func TestUploadDirectoryTransferErrors(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "c", "b", "a")
	uploadContext, cancel := context.WithCancel(t.Context())
	cancel()
	refused := errors.New("write refused")
	for _, row := range []struct {
		name   string
		failed map[string]error
		order  []string
	}{
		{"middle file fails", map[string]error{"b": refused}, []string{"b"}},
		{"transfer reports a cancelled context", map[string]error{"b": uploadContext.Err()}, []string{"b"}},
		{"two files fail", map[string]error{"a": refused, "b": uploadContext.Err()}, []string{"a", "b"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			transfer := &fakeTransfer{uploadErr: func(object ociobjectstore.ObjectURI) error { return row.failed[object.ObjectName] }}
			dependencies, logger := directoryTestDependencies(transfer)
			err := uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 3)
			require.EqualError(t, err, "some files failed to upload")
			require.Equal(t, []string{"a", "b", "c"}, transfer.uploaded())
			require.Len(t, logger.Calls, len(row.order))
			var lines []string
			for index, name := range row.order {
				require.NotErrorIs(t, err, row.failed[name])
				lines = append(lines, "Errorf error when uploading a file: upload failed for "+filepath.Join(root, name)+": "+row.failed[name].Error())
				arguments := logger.Calls[index].Arguments.Get(1).([]any)
				require.Len(t, arguments, 1)
				loggedError, _ := arguments[0].(error)
				require.ErrorIs(t, loggedError, row.failed[name])
			}
			require.Equal(t, lines, directoryLogLines(logger))
		})
	}
}

// TestUploadDirectoryMissingRoot checks that the original filesystem error reaches the caller.
func TestUploadDirectoryMissingRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	transfer := &fakeTransfer{}
	dependencies, logger := directoryTestDependencies(transfer)
	_, expectedError := os.Lstat(root)
	require.ErrorIs(t, expectedError, os.ErrNotExist)
	err := uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 1)
	require.Equal(t, expectedError, err)
	require.Equal(t, []string{"Errorf Failed to upload files: " + expectedError.Error()}, directoryLogLines(logger))
	require.Empty(t, transfer.uploaded())
}

// TestUploadDirectoryWalkError checks which error wins when an upload fails and a directory cannot be read.
func TestUploadDirectoryWalkError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a root user reads a directory without read permission")
	}
	root := t.TempDir()
	writeFiles(t, root, "a", "z")
	directory := filepath.Join(root, "b")
	require.NoError(t, os.Mkdir(directory, 0o755))
	require.NoError(t, os.Chmod(directory, 0))
	t.Cleanup(func() { _ = os.Chmod(directory, 0o755) })
	_, expectedError := os.ReadDir(directory)
	require.ErrorIs(t, expectedError, os.ErrPermission)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		transfer := &fakeTransfer{uploadErr: func(ociobjectstore.ObjectURI) error {
			<-release
			return errors.New("write refused")
		}}
		logger := &testsupport.MockLogger{}
		logger.On("Warnf", mock.Anything, mock.Anything).Once()
		logger.On("Errorf", mock.Anything, mock.Anything)
		dependencies := Dependencies{Connections: 1, TargetStore: storeWithLogger(logger), Transfer: transfer,
			Checksum: &common.ChecksumConfig{UploadEnabled: true, ChecksumAlgorithm: "unknown"}}
		done := make(chan error, 1)
		go func() { done <- uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 3) }()
		synctest.Wait()
		warning := "Warnf Failed to compute checksum for " + filepath.Join(root, "a") + ": unsupported checksum algorithm: unknown"
		assert.Equal(t, []string{warning}, directoryLogLines(logger))
		assert.Empty(t, done)
		close(release)
		err := <-done
		require.Equal(t, expectedError, err)
		require.Equal(t, []string{"a"}, transfer.uploaded())
		require.Equal(t, []string{warning, "Errorf Failed to upload files: " + expectedError.Error()}, directoryLogLines(logger))
	})
}

// TestUploadDirectoryWithoutWorkers checks what the caller sees when every file fits in the queue.
func TestUploadDirectoryWithoutWorkers(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "a", "b")
	missing := filepath.Join(root, "missing")
	_, missingError := os.Lstat(missing)
	require.ErrorIs(t, missingError, os.ErrNotExist)
	for _, connections := range []int{0, -1} {
		t.Run(fmt.Sprint(connections), func(t *testing.T) {
			transfer := &fakeTransfer{}
			dependencies, logger := directoryTestDependencies(transfer)
			dependencies.Connections = connections
			require.NoError(t, uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 2))
			require.Empty(t, transfer.uploaded())
			require.Empty(t, logger.Calls)

			require.Equal(t, missingError, uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, missing, 1))
			require.Equal(t, []string{"Errorf Failed to upload files: " + missingError.Error()}, directoryLogLines(logger))
			require.Empty(t, transfer.uploaded())
		})
	}
}

// TestUploadDirectoryWaitsForWorkers checks the worker limit and reports failures in completion order.
func TestUploadDirectoryWaitsForWorkers(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "a", "b", "c")
	synctest.Test(t, func(t *testing.T) {
		release := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}
		transfer := &fakeTransfer{uploadErr: func(object ociobjectstore.ObjectURI) error {
			if wait := release[object.ObjectName]; wait != nil {
				<-wait
				return errors.New("write refused")
			}
			return nil
		}}
		dependencies, logger := directoryTestDependencies(transfer)
		dependencies.Connections = 2
		done := make(chan error, 1)
		go func() { done <- uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 3) }()
		synctest.Wait()
		assert.ElementsMatch(t, []string{"a", "b"}, transfer.uploaded())
		close(release["b"])
		synctest.Wait()
		assert.ElementsMatch(t, []string{"a", "b", "c"}, transfer.uploaded())
		assert.Empty(t, done)
		assert.Empty(t, logger.Calls)
		close(release["a"])
		require.EqualError(t, <-done, "some files failed to upload")
		require.Equal(t, []string{
			"Errorf error when uploading a file: upload failed for " + filepath.Join(root, "b") + ": write refused",
			"Errorf error when uploading a file: upload failed for " + filepath.Join(root, "a") + ": write refused",
		}, directoryLogLines(logger))
	})
}

func TestUploadDirectoryUsesBothWorkersWithOneListedObject(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, "a", "b")
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		transfer := &fakeTransfer{uploadErr: func(ociobjectstore.ObjectURI) error {
			<-release
			return nil
		}}
		dependencies, _ := directoryTestDependencies(transfer)
		dependencies.Connections = 2
		done := make(chan error, 1)
		go func() { done <- uploadDirectory(dependencies, ociobjectstore.ObjectURI{}, root, 1) }()
		synctest.Wait()
		assert.ElementsMatch(t, []string{"a", "b"}, transfer.uploaded())
		close(release)
		require.NoError(t, <-done)
	})
}

func TestEffectiveChecksumConcurrency(t *testing.T) {
	assert.Equal(t, 1, effectiveChecksumConcurrency(nil))
	assert.Equal(t, 1, effectiveChecksumConcurrency(&common.ChecksumConfig{}))
	assert.Equal(t, 1, effectiveChecksumConcurrency(&common.ChecksumConfig{Concurrency: -1}))
	assert.Equal(t, 3, effectiveChecksumConcurrency(&common.ChecksumConfig{Concurrency: 3}))
}

func TestUploadDirectoryLimitsChecksumConcurrency(t *testing.T) {
	originalChecksum := getObjectMetadataWithChecksumFunc
	t.Cleanup(func() {
		getObjectMetadataWithChecksumFunc = originalChecksum
	})

	directory := t.TempDir()
	for i := 0; i < 4; i++ {
		err := os.WriteFile(filepath.Join(directory, fmt.Sprintf("file-%d", i)), []byte("test"), 0600)
		assert.NoError(t, err)
	}

	var active atomic.Int32
	var maximum atomic.Int32
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseChecksums := func() {
		releaseOnce.Do(func() { close(release) })
	}
	t.Cleanup(releaseChecksums)

	getObjectMetadataWithChecksumFunc = func(_ *common.ChecksumConfig, _ string, _ logging.Interface) map[string]string {
		current := active.Add(1)
		for {
			previous := maximum.Load()
			if current <= previous || maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		started <- struct{}{}
		<-release
		active.Add(-1)
		return map[string]string{OCIObjectMD5MetadataKey: "checksum"}
	}
	transfer := &fakeTransfer{uploadErr: func(object ociobjectstore.ObjectURI) error {
		if object.Metadata[OCIObjectMD5MetadataKey] != "checksum" {
			return errors.New("checksum metadata missing")
		}
		return nil
	}}

	logger := testingPkg.SetupMockLogger()
	result := make(chan error, 1)
	go func() {
		result <- uploadDirectory(
			Dependencies{
				Connections: 4,
				Checksum:    &common.ChecksumConfig{UploadEnabled: true, ChecksumAlgorithm: MD5ChecksumAlgorithm, Concurrency: 2},
				TargetStore: storeWithLogger(logger),
				Transfer:    transfer,
			},
			ociobjectstore.ObjectURI{BucketName: "bucket", Namespace: "namespace"},
			directory,
			4,
		)
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for checksum worker")
		}
	}
	select {
	case <-started:
		t.Fatal("checksum concurrency exceeded configured limit")
	case <-time.After(50 * time.Millisecond):
	}

	releaseChecksums()
	assert.NoError(t, <-result)
	assert.Equal(t, int32(2), maximum.Load())
	assert.Len(t, transfer.uploaded(), 4)
}

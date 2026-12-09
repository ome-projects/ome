package replicator

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	testingPkg "sigs.k8s.io/ome/pkg/testing"

	"sigs.k8s.io/ome/internal/ome-agent/replica/common"
	testsupport "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/xet"
)

func TestPrepareObjectChannel(t *testing.T) {
	objName1 := "test1.bin"
	objName2 := "test2.bin"

	objects := []common.ReplicationObject{
		common.ObjectSummaryReplicationObject{
			ObjectSummary: objectstorage.ObjectSummary{
				Name: &objName1,
			},
		},
		common.ObjectSummaryReplicationObject{
			ObjectSummary: objectstorage.ObjectSummary{
				Name: &objName2,
			},
		},
	}

	objChan := PrepareObjectChannel(objects)

	// Collect objects from channel
	var receivedObjects []common.ReplicationObject
	for obj := range objChan {
		receivedObjects = append(receivedObjects, obj)
	}

	assert.Equal(t, len(objects), len(receivedObjects))
	assert.Equal(t, objects[0].GetName(), receivedObjects[0].GetName())
	assert.Equal(t, objects[1].GetName(), receivedObjects[1].GetName())
}

func TestLogProgress(t *testing.T) {
	mockLogger := testsupport.SetupMockLogger()

	startTime := time.Now().Add(-10 * time.Second)
	LogProgress(5, 1, 10, startTime, mockLogger)

	// Verify the logger was called with the expected info
	mockLogger.AssertCalled(t, "Infof", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

func TestGetFileChecksum(t *testing.T) {
	// Create a temporary test file
	tempFile, err := os.CreateTemp("", "test_checksum_*.txt")
	assert.NoError(t, err)
	defer os.Remove(tempFile.Name())

	// Write test content to the file
	testContent := "Hello, World! This is a test file for checksum calculation."
	_, err = tempFile.WriteString(testContent)
	assert.NoError(t, err)
	tempFile.Close()

	tests := []struct {
		name        string
		filePath    string
		algorithm   string
		expectError bool
		errorMsg    string
	}{
		{
			name:        "MD5 checksum calculation",
			filePath:    tempFile.Name(),
			algorithm:   MD5ChecksumAlgorithm,
			expectError: false,
		},
		{
			name:        "SHA256 checksum calculation",
			filePath:    tempFile.Name(),
			algorithm:   SHA256ChecksumAlgorithm,
			expectError: false,
		},
		{
			name:        "unsupported algorithm",
			filePath:    tempFile.Name(),
			algorithm:   "unsupported",
			expectError: true,
			errorMsg:    "unsupported checksum algorithm: unsupported",
		},
		{
			name:        "non-existent file",
			filePath:    "/non/existent/file.txt",
			algorithm:   MD5ChecksumAlgorithm,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checksum, err := GetFileChecksum(tt.filePath, tt.algorithm)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
				assert.Empty(t, checksum)
			} else {
				assert.NoError(t, err)
				assert.NotEmpty(t, checksum)
				// Verify the checksum is base64 encoded
				if tt.algorithm == MD5ChecksumAlgorithm {
					assert.Len(t, checksum, 24) // MD5 base64 length
				} else if tt.algorithm == SHA256ChecksumAlgorithm {
					assert.Len(t, checksum, 44) // SHA256 base64 length
				}
			}
		})
	}
}

func TestGetObjectMetadatWithFileChecksum(t *testing.T) {
	// Create a temporary test file
	tempFile, err := os.CreateTemp("", "test_metadata_*.txt")
	assert.NoError(t, err)
	defer os.Remove(tempFile.Name())

	// Write test content to the file
	testContent := "Hello, World! This is a test file for metadata generation."
	_, err = tempFile.WriteString(testContent)
	assert.NoError(t, err)
	tempFile.Close()

	tests := []struct {
		name           string
		config         *common.ChecksumConfig
		filePath       string
		expectedResult map[string]string
		expectWarning  bool
	}{
		{
			name: "MD5 checksum with upload enabled",
			config: &common.ChecksumConfig{
				UploadEnabled:     true,
				ChecksumAlgorithm: MD5ChecksumAlgorithm,
			},
			filePath: tempFile.Name(),
			expectedResult: map[string]string{
				OCIObjectMD5MetadataKey: mock.Anything,
			},
			expectWarning: false,
		},
		{
			name: "SHA256 checksum with upload enabled",
			config: &common.ChecksumConfig{
				UploadEnabled:     true,
				ChecksumAlgorithm: SHA256ChecksumAlgorithm,
			},
			filePath: tempFile.Name(),
			expectedResult: map[string]string{
				OCIObjectSHA256MetadataKey: mock.Anything,
			},
			expectWarning: false,
		},
		{
			name: "upload disabled",
			config: &common.ChecksumConfig{
				UploadEnabled:     false,
				ChecksumAlgorithm: MD5ChecksumAlgorithm,
			},
			filePath:       tempFile.Name(),
			expectedResult: nil,
			expectWarning:  false,
		},
		{
			name:           "nil config",
			config:         nil,
			filePath:       tempFile.Name(),
			expectedResult: nil,
			expectWarning:  false,
		},
		{
			name: "non-existent file with upload enabled",
			config: &common.ChecksumConfig{
				UploadEnabled:     true,
				ChecksumAlgorithm: MD5ChecksumAlgorithm,
			},
			filePath: "/non/existent/file.txt",
			expectedResult: map[string]string{
				OCIObjectMD5MetadataKey: "",
			},
			expectWarning: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a fresh mock logger for each test
			testLogger := testsupport.SetupMockLogger()

			// Set up mock expectations for Warnf if we expect a warning
			if tt.expectWarning {
				testLogger.On("Warnf", mock.Anything, mock.Anything, mock.Anything).Return()
			}

			result := GetObjectMetadatWithFileChecksum(tt.config, tt.filePath, testLogger)

			if tt.expectedResult == nil {
				assert.Nil(t, result)
			} else {
				assert.NotNil(t, result)
				assert.Len(t, result, 1)

				// Check that the appropriate metadata key exists
				if tt.config.ChecksumAlgorithm == MD5ChecksumAlgorithm {
					assert.Contains(t, result, OCIObjectMD5MetadataKey)
					if tt.expectWarning {
						assert.Empty(t, result[OCIObjectMD5MetadataKey])
					} else {
						assert.NotEmpty(t, result[OCIObjectMD5MetadataKey])
					}
				} else if tt.config.ChecksumAlgorithm == SHA256ChecksumAlgorithm {
					assert.Contains(t, result, OCIObjectSHA256MetadataKey)
					if tt.expectWarning {
						assert.Empty(t, result[OCIObjectSHA256MetadataKey])
					} else {
						assert.NotEmpty(t, result[OCIObjectSHA256MetadataKey])
					}
				}
			}

			if tt.expectWarning {
				testLogger.AssertCalled(t, "Warnf", mock.Anything, mock.Anything, mock.Anything)
			} else {
				testLogger.AssertNotCalled(t, "Warnf")
			}
		})
	}
}

func TestGetFileChecksum_Consistency(t *testing.T) {
	// Create a temporary test file
	tempFile, err := os.CreateTemp("", "test_consistency_*.txt")
	assert.NoError(t, err)
	defer os.Remove(tempFile.Name())

	// Write test content to the file
	testContent := "Consistent checksum test content"
	_, err = tempFile.WriteString(testContent)
	assert.NoError(t, err)
	tempFile.Close()

	// Calculate MD5 checksum twice
	checksum1, err1 := GetFileChecksum(tempFile.Name(), MD5ChecksumAlgorithm)
	checksum2, err2 := GetFileChecksum(tempFile.Name(), MD5ChecksumAlgorithm)

	assert.NoError(t, err1)
	assert.NoError(t, err2)
	assert.Equal(t, checksum1, checksum2, "MD5 checksums should be consistent")

	// Calculate SHA256 checksum twice
	checksum3, err3 := GetFileChecksum(tempFile.Name(), SHA256ChecksumAlgorithm)
	checksum4, err4 := GetFileChecksum(tempFile.Name(), SHA256ChecksumAlgorithm)

	assert.NoError(t, err3)
	assert.NoError(t, err4)
	assert.Equal(t, checksum3, checksum4, "SHA256 checksums should be consistent")

	// Verify different algorithms produce different checksums
	assert.NotEqual(t, checksum1, checksum3, "MD5 and SHA256 checksums should be different")
}

// Downloads respect the overall deadline and the time since the last progress update.

// waitForCancel is a scripted snapshot download that only returns when its context ends.
func waitForCancel(ctx context.Context, _ *xet.SnapshotRequest) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func TestDownloadSnapshotWithTimeouts_EndToEndTimeout(t *testing.T) {
	hub := &fakeHubClient{download: waitForCancel}

	_, err := downloadSnapshotWithTimeouts(hub, &xet.SnapshotRequest{
		RepoID:   "org/model",
		Revision: "main",
	}, hfDownloadOptions{
		DownloadTimeout: 10 * time.Millisecond,
	}, testingPkg.SetupMockLogger())

	if err == nil || !strings.Contains(err.Error(), "exceeded timeout") {
		t.Fatalf("expected end-to-end timeout, got %v", err)
	}
}

func TestDownloadSnapshotWithTimeouts_StaleProgressTimeout(t *testing.T) {
	hub := &fakeHubClient{download: waitForCancel}

	_, err := downloadSnapshotWithTimeouts(hub, &xet.SnapshotRequest{
		RepoID:   "org/model",
		Revision: "main",
	}, hfDownloadOptions{
		DownloadTimeout:      time.Second,
		StaleProgressTimeout: 10 * time.Millisecond,
	}, testingPkg.SetupMockLogger())

	if err == nil || !strings.Contains(err.Error(), "no bytes/files progress") {
		t.Fatalf("expected stale-progress timeout, got %v", err)
	}
}

func TestDownloadSnapshotWithTimeouts_ProgressPreventsStaleTimeout(t *testing.T) {
	hub := &fakeHubClient{}
	hub.download = func(ctx context.Context, _ *xet.SnapshotRequest) (string, error) {
		for i := uint64(1); i <= 5; i++ {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(15 * time.Millisecond):
				hub.progressHandler(xet.ProgressUpdate{CompletedBytes: i})
			}
		}
		return "/tmp/model", nil
	}

	path, err := downloadSnapshotWithTimeouts(hub, &xet.SnapshotRequest{
		RepoID:   "org/model",
		Revision: "main",
	}, hfDownloadOptions{
		DownloadTimeout:      time.Second,
		StaleProgressTimeout: 50 * time.Millisecond,
	}, testingPkg.SetupMockLogger())

	if err != nil {
		t.Fatalf("expected progress to prevent stale timeout, got %v", err)
	}
	if path != "/tmp/model" {
		t.Fatalf("unexpected path: got %s", path)
	}
}

// A download logs its progress on a timer, and only when the interval is set.

const testProgressLogInterval = 30 * time.Second

// reportedDownload is a scripted download that takes 100 seconds. It reports 100 bytes after
// 1 second and 200 bytes after 31 seconds, then repeats the same counters every second.
func reportedDownload(hub *fakeHubClient) func(context.Context, *xet.SnapshotRequest) (string, error) {
	report := func(update xet.ProgressUpdate) {
		if hub.progressHandler != nil {
			hub.progressHandler(update)
		}
	}
	return func(context.Context, *xet.SnapshotRequest) (string, error) {
		time.Sleep(time.Second)
		update := xet.ProgressUpdate{CompletedBytes: 100, TotalBytes: 1000,
			CurrentFile: "https://example.invalid/weights?token=secret"}
		report(update)
		time.Sleep(30 * time.Second)
		update.CompletedBytes = 200
		report(update)
		for i := 0; i < 69; i++ {
			time.Sleep(time.Second)
			report(update)
		}
		return "/tmp/model", nil
	}
}

func TestDownloadSnapshotWithTimeouts_ProgressLogs(t *testing.T) {
	for _, staleTimeout := range []time.Duration{0, 5 * time.Minute} {
		t.Run(staleTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger := newInfoLineLogger()
				hub := &fakeHubClient{}
				hub.download = reportedDownload(hub)
				_, err := downloadSnapshotWithTimeouts(hub, &xet.SnapshotRequest{}, hfDownloadOptions{
					StaleProgressTimeout: staleTimeout,
					ProgressLogInterval:  testProgressLogInterval,
				}, logger)
				if err != nil {
					t.Fatal(err)
				}
				if hub.progressHandler == nil {
					t.Fatal("the progress log needs the progress handler, with or without the stale-progress guard")
				}
				logged := strings.Join(logger.lines, "\n")
				if strings.Contains(logged, "secret") || strings.Contains(logged, "example.invalid") {
					t.Fatalf("the log names the file being downloaded: %s", logged)
				}
				assert.Equal(t, []string{
					"HuggingFace/Xet download progress: downloaded_bytes=100 total_bytes=1000 rate_bytes_per_second=3.33 last_progress_age=29s completed_files=0",
					"HuggingFace/Xet download progress: downloaded_bytes=200 total_bytes=1000 rate_bytes_per_second=3.33 last_progress_age=29s completed_files=0",
					"HuggingFace/Xet download progress: downloaded_bytes=200 total_bytes=1000 rate_bytes_per_second=0.00 last_progress_age=59s completed_files=0",
				}, logger.progressLines(), "a 100-second download logs one line every 30 seconds")
			})
		})
	}
}

func TestDownloadSnapshotWithTimeouts_ZeroIntervalLogsNoProgress(t *testing.T) {
	for _, tt := range []struct {
		name         string
		staleTimeout time.Duration
		wantHandler  bool
	}{
		{name: "stale-progress guard off"},
		{name: "stale-progress guard on", staleTimeout: 5 * time.Minute, wantHandler: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger := newInfoLineLogger()
				hub := &fakeHubClient{}
				hub.download = reportedDownload(hub)
				path, err := downloadSnapshotWithTimeouts(hub, &xet.SnapshotRequest{}, hfDownloadOptions{
					StaleProgressTimeout: tt.staleTimeout,
				}, logger)
				if err != nil || path != "/tmp/model" {
					t.Fatalf("expected the download to complete, got path %q and error %v", path, err)
				}
				if progress := logger.progressLines(); len(progress) != 0 {
					t.Fatalf("expected no periodic progress log, got %v", progress)
				}
				if installed := hub.progressHandler != nil; installed != tt.wantHandler {
					t.Fatalf("progress handler installed: got %v, want %v", installed, tt.wantHandler)
				}
			})
		})
	}
}

// unavailableProgressHub is a hub client that downloads but cannot report progress.
type unavailableProgressHub struct {
	*fakeHubClient
}

func (h *unavailableProgressHub) SetProgressHandler(xet.ProgressHandler, time.Duration) error {
	return fmt.Errorf("progress not supported")
}

func TestDownloadSnapshotWithTimeouts_ProgressUnavailable(t *testing.T) {
	for _, tt := range []struct {
		name              string
		update            *xet.ProgressUpdate
		registrationFails bool
		want              string
	}{
		{name: "no callbacks", want: "download progress: unavailable"},
		{name: "registration failure", registrationFails: true, want: "download progress: unavailable"},
		{name: "unknown total", update: &xet.ProgressUpdate{CompletedBytes: 100},
			want: "downloaded_bytes=100 total_bytes=unavailable rate_bytes_per_second=3.33 last_progress_age=29s"},
		{name: "no observed progress", update: &xet.ProgressUpdate{TotalBytes: 1000},
			want: "downloaded_bytes=0 total_bytes=1000 rate_bytes_per_second=0.00 last_progress_age=unavailable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger := newInfoLineLogger()
				hub := &fakeHubClient{}
				hub.download = func(context.Context, *xet.SnapshotRequest) (string, error) {
					time.Sleep(time.Second)
					if tt.update != nil {
						hub.progressHandler(*tt.update)
					}
					time.Sleep(testProgressLogInterval)
					return "/tmp/model", nil
				}
				var client HubClient = hub
				if tt.registrationFails {
					client = &unavailableProgressHub{fakeHubClient: hub}
				}
				_, err := downloadSnapshotWithTimeouts(client, &xet.SnapshotRequest{}, hfDownloadOptions{
					ProgressLogInterval: testProgressLogInterval,
				}, logger)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(strings.Join(logger.lines, "\n"), tt.want) {
					t.Fatalf("missing %q in logs: %v", tt.want, logger.lines)
				}
				count := len(logger.lines)
				time.Sleep(time.Minute)
				if len(logger.lines) != count {
					t.Fatal("progress logging continued after completion")
				}
			})
		})
	}
}

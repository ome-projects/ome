package replicator

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"sigs.k8s.io/ome/pkg/xet"

	"sigs.k8s.io/ome/internal/ome-agent/replica/common"

	"sigs.k8s.io/ome/pkg/logging"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
)

type HFToOCIReplicator struct {
	Logger           logging.Interface
	Dependencies     Dependencies
	ReplicationInput common.ReplicationInput
}

func (r *HFToOCIReplicator) Replicate(objects []common.ReplicationObject) error {
	r.Logger.Info("Starting replication to target")
	// Download
	tempDirPath := filepath.Join(r.Dependencies.LocalPath, ReplicaWorkspacePath)
	downloadPath, err := downloadFromHF(r.ReplicationInput, r.Dependencies, tempDirPath, r.Logger)
	if err != nil {
		r.Logger.Errorf("Failed to download model %s from HuggingFace: %v", r.ReplicationInput.Source.BucketName, err)
		return err
	}
	r.Logger.Infof("Successfully downloaded model %s from HF to %s ", r.ReplicationInput.Source.BucketName, downloadPath)

	// Upload
	if err = uploadDirectory(r.Dependencies, r.ReplicationInput.Target, tempDirPath, len(objects)); err != nil {
		r.Logger.Errorf("Failed to upload files under %s to OCI Object Storage %v: %v", tempDirPath, r.ReplicationInput.Target, err)
		return err
	}
	r.Logger.Infof("All files under %s uploaded successfully", tempDirPath)
	r.Logger.Infof("Replication completed from HuggingFace to OCI Object Storage for model %s", r.ReplicationInput.Source.BucketName)

	// Clean up temporary directory
	if err := os.RemoveAll(tempDirPath); err != nil {
		r.Logger.Warnf("Failed to clean up the temp local directory %s: %v", tempDirPath, err)
	}
	return nil
}

// downloadFromHF downloads the snapshot of the source repository at the source revision into
// downloadDir, under the dependencies' timeouts and progress log interval.
func downloadFromHF(input common.ReplicationInput, dependencies Dependencies, downloadDir string, logger logging.Interface) (string, error) {
	req := &xet.SnapshotRequest{
		RepoID:   input.Source.BucketName,
		RepoType: xet.RepoTypeModel,
		Revision: input.Source.Prefix,
		LocalDir: downloadDir,
	}

	path, err := downloadSnapshotWithTimeouts(dependencies.HubClient, req, hfDownloadOptions{
		DownloadTimeout:      dependencies.DownloadTimeout,
		StaleProgressTimeout: dependencies.StaleProgressTimeout,
		ProgressLogInterval:  dependencies.ProgressLogInterval,
	}, logger)
	if err != nil {
		logger.Errorf("Failed to download snapshot: %v", err)
	}
	return path, err
}

type uploadTask struct {
	target   ociobjectstore.ObjectURI
	filePath string
}

// uploadDirectory waits for the configured workers. A nonpositive source count skips the walk.
func uploadDirectory(dependencies Dependencies, target ociobjectstore.ObjectURI, root string, numberOfObjects int) error {
	store := dependencies.TargetStore
	if store == nil {
		return fmt.Errorf("target ociOSDataStore is nil")
	}
	if numberOfObjects <= 0 {
		store.Config.AnotherLogger.Infof("No objects to upload (numberOfObjects: %d), skipping upload", numberOfObjects)
		return nil
	}

	tasks := make(chan uploadTask, numberOfObjects)
	failures := make(chan error, numberOfObjects)
	checksumLimiter := newChecksumLimiter(dependencies.Checksum)
	runWorkers(tasks, dependencies.Connections, func(task uploadTask) {
		task.target.Metadata = getObjectMetadataWithChecksumLimit(dependencies.Checksum, task.filePath, store.Config.AnotherLogger, checksumLimiter)
		if err := task.upload(dependencies.Transfer, store); err != nil {
			failures <- err
		}
	}, func() { close(failures) })

	walkError := queueDirectoryFiles(target, root, tasks)
	close(tasks)
	return directoryUploadResult(store, walkError, failures)
}

// queueDirectoryFiles prepares each file in walk order; the worker that uploads it
// adds its checksum. A symbolic link gets its own upload task even when it points to a directory.
func queueDirectoryFiles(target ociobjectstore.ObjectURI, root string, tasks chan<- uploadTask) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}

		relativePath, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relativePath = filepath.ToSlash(relativePath)
		filePath := filepath.Join(root, relativePath)
		tasks <- uploadTask{
			filePath: filePath,
			target: ociobjectstore.ObjectURI{
				BucketName: target.BucketName,
				Namespace:  target.Namespace,
				ObjectName: uploadObjectName(target.Prefix, relativePath),
			},
		}
		return nil
	})
}

// uploadObjectName keeps the relative path at the bucket root and strips one trailing slash from a supplied prefix.
func uploadObjectName(prefix, relativePath string) string {
	if prefix == "" {
		return relativePath
	}
	return strings.TrimSuffix(prefix, "/") + "/" + relativePath
}

// upload identifies a failed transfer by its local file path.
func (task uploadTask) upload(transfer ObjectTransfer, store *ociobjectstore.OCIOSDataStore) error {
	if err := transfer.Upload(store, task.target, task.filePath); err != nil {
		return fmt.Errorf("upload failed for %s: %w", task.filePath, err)
	}
	return nil
}

// directoryUploadResult waits for the workers before logging. A walk error takes precedence over transfer errors.
func directoryUploadResult(store *ociobjectstore.OCIOSDataStore, walkError error, failures <-chan error) error {
	var uploadErrors []error
	for err := range failures {
		uploadErrors = append(uploadErrors, err)
	}
	if walkError != nil {
		store.Config.AnotherLogger.Errorf("Failed to upload files: %+v", walkError)
		return walkError
	}
	if len(uploadErrors) == 0 {
		return nil
	}
	for _, err := range uploadErrors {
		store.Config.AnotherLogger.Errorf("error when uploading a file: %+v", err)
	}
	return fmt.Errorf("some files failed to upload")
}

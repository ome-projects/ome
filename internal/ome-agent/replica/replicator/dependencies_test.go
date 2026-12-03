package replicator

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
)

// Multipart transfers use the settings for each direction.

type recordedParts struct {
	downloadOptions ociobjectstore.DownloadOptions
	uploadSize      int
	uploadThreads   int
}

func (s *recordedParts) MultipartDownload(_ ociobjectstore.ObjectURI, _ string, options ...ociobjectstore.DownloadOption) error {
	for _, option := range options {
		if err := option(&s.downloadOptions); err != nil {
			return err
		}
	}
	return nil
}

func (s *recordedParts) MultipartFileUpload(_ string, _ ociobjectstore.ObjectURI, partSize, threads int) error {
	s.uploadSize = partSize
	s.uploadThreads = threads
	return nil
}

func TestMultipartTransferUsesEachDirectionsSettings(t *testing.T) {
	tuning := MultipartTransfer{
		DownloadChunkSizeMB: 32,
		DownloadThreads:     3,
		UploadChunkSizeMB:   64,
		UploadThreads:       7,
	}
	store := &recordedParts{}
	object := ociobjectstore.ObjectURI{ObjectName: "weights"}
	require.NoError(t, tuning.download(store, object, t.TempDir()))
	require.Equal(t, 32, store.downloadOptions.ChunkSizeInMB)
	require.Equal(t, 3, store.downloadOptions.Threads)
	require.NoError(t, tuning.upload(store, object, "weights"))
	require.Equal(t, 64, store.uploadSize)
	require.Equal(t, 7, store.uploadThreads)
}

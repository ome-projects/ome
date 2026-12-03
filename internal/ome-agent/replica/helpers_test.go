package replica

import (
	"github.com/spf13/viper"

	"sigs.k8s.io/ome/internal/ome-agent/replica/replicator"
)

// Replica transfers require settings with explicit units.

func testTransfer() replicator.MultipartTransfer {
	return replicator.MultipartTransfer{
		UploadChunkSizeMB:   64,
		UploadThreads:       8,
		DownloadChunkSizeMB: 32,
		DownloadThreads:     16,
	}
}

func transferSettings() *viper.Viper {
	v := viper.New()
	v.Set("replica.upload_chunk_size_mb", 64)
	v.Set("replica.upload_threads", 8)
	v.Set("replica.download_chunk_size_mb", 32)
	v.Set("replica.download_threads", 16)
	return v
}

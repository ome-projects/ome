package serving_agent

import (
	"time"

	"github.com/spf13/viper"
)

// The serving agent reads transfer limits from its configuration.

func testServingTransfer() TransferConfig {
	return TransferConfig{
		DownloadChunkSizeMB: 64,
		DownloadThreads:     4,
		BigFileThresholdMB:  500,
		DownloadRetries:     2,
		DownloadRetryDelay:  7 * time.Second,
	}
}

func servingTransferSettings() *viper.Viper {
	v := viper.New()
	v.Set("serving_agent.download_chunk_size_mb", 64)
	v.Set("serving_agent.download_threads", 4)
	v.Set("serving_agent.big_file_threshold_mb", 500)
	v.Set("serving_agent.download_retries", 2)
	v.Set("serving_agent.download_retry_delay", "7s")
	return v
}

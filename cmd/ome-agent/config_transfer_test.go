package main

import (
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	finetunedadapter "sigs.k8s.io/ome/internal/ome-agent/fine-tuned-adapter"
	"sigs.k8s.io/ome/internal/ome-agent/replica"
	"sigs.k8s.io/ome/internal/ome-agent/replica/replicator"
	servingagent "sigs.k8s.io/ome/internal/ome-agent/serving-agent"
	"sigs.k8s.io/ome/pkg/agentconfig"
	"sigs.k8s.io/ome/pkg/xet"
)

func TestBundledConfigSuppliesTransferSettings(t *testing.T) {
	v := viper.New()
	v.SetConfigFile("../../config/ome-agent/ome-agent.yaml")
	require.NoError(t, v.ReadInConfig())

	sidecar, err := agentconfig.Load(v, servingagent.Config{})
	require.NoError(t, err)
	require.Equal(t, servingagent.TransferConfig{
		DownloadChunkSizeMB: 20,
		DownloadThreads:     12,
		BigFileThresholdMB:  200,
		DownloadRetries:     3,
		DownloadRetryDelay:  5 * time.Second,
	}, sidecar.Transfer)

	adapter, err := agentconfig.Load(v, finetunedadapter.Config{})
	require.NoError(t, err)
	require.Equal(t, finetunedadapter.TransferConfig{
		DownloadChunkSizeMB: 128,
		DownloadThreads:     12,
		BigFileThresholdMB:  200,
	}, adapter.Transfer)

	copyConfig, err := agentconfig.Load(v, replica.Config{})
	require.NoError(t, err)
	require.Equal(t, replicator.MultipartTransfer{
		UploadChunkSizeMB:   50,
		UploadThreads:       10,
		DownloadChunkSizeMB: 20,
		DownloadThreads:     20,
	}, copyConfig.Transfer)

	hub, err := agentconfig.Load(v, xet.Config{})
	require.NoError(t, err)
	require.NoError(t, hub.Validate())
	require.Equal(t, uint32(4), hub.MaxConcurrentDownloads)
	require.Equal(t, "https://huggingface.co", hub.Endpoint)
	require.Equal(t, "/tmp/.cache/huggingface", hub.CacheDir)
}

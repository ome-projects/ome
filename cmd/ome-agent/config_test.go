package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"go.uber.org/fx"
	finetunedadapter "sigs.k8s.io/ome/internal/ome-agent/fine-tuned-adapter"
	"sigs.k8s.io/ome/internal/ome-agent/replica"
	"sigs.k8s.io/ome/internal/ome-agent/replica/replicator"
	servingagent "sigs.k8s.io/ome/internal/ome-agent/serving-agent"
	"sigs.k8s.io/ome/pkg/agentconfig"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/xet"
)

// The bundled agent configuration supplies transfer settings.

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

func TestConfigProviderPassesArtifactReuseEnvironmentOverrideToReplicaConfig(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	configPath := filepath.Join(t.TempDir(), "ome-agent.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("local_path: /tmp/models\n"), 0600))

	previousConfigFilePath := configFilePath
	configFilePath = configPath
	t.Cleanup(func() { configFilePath = previousConfigFilePath })
	t.Setenv(constants.AgentTargetArtifactReuseAllowedEnvVarKey, "true")

	command := &cobra.Command{}
	command.Flags().Bool("debug", false, "")

	var configuredViper *viper.Viper
	app := fx.New(
		configProvider(command),
		fx.Populate(&configuredViper),
	)
	require.NoError(t, app.Err())

	config, err := agentconfig.Load(configuredViper, replica.Config{})
	require.NoError(t, err)
	assert.True(t, config.TargetArtifactReuseAllowed)
}

func TestConfigProviderLeavesArtifactReuseDisabledWithoutEnvironmentOverride(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	previousValue, wasSet := os.LookupEnv(constants.AgentTargetArtifactReuseAllowedEnvVarKey)
	require.NoError(t, os.Unsetenv(constants.AgentTargetArtifactReuseAllowedEnvVarKey))
	t.Cleanup(func() {
		if wasSet {
			_ = os.Setenv(constants.AgentTargetArtifactReuseAllowedEnvVarKey, previousValue)
			return
		}
		_ = os.Unsetenv(constants.AgentTargetArtifactReuseAllowedEnvVarKey)
	})

	configPath := filepath.Join(t.TempDir(), "ome-agent.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("local_path: /tmp/models\n"), 0600))

	previousConfigFilePath := configFilePath
	configFilePath = configPath
	t.Cleanup(func() { configFilePath = previousConfigFilePath })

	command := &cobra.Command{}
	command.Flags().Bool("debug", false, "")

	var configuredViper *viper.Viper
	app := fx.New(
		configProvider(command),
		fx.Populate(&configuredViper),
	)
	require.NoError(t, app.Err())

	config, err := agentconfig.Load(configuredViper, replica.Config{})
	require.NoError(t, err)
	assert.False(t, config.TargetArtifactReuseAllowed)
}

// The bundled agent configuration turns the download progress log on.

func TestBundledConfigSuppliesTheDownloadProgressLogInterval(t *testing.T) {
	v := viper.New()
	v.SetConfigFile("../../config/ome-agent/ome-agent.yaml")
	require.NoError(t, v.ReadInConfig())

	copyConfig, err := agentconfig.Load(v, replica.Config{})
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, copyConfig.HFDownloadProgressLogInterval)
}

package fine_tuned_adapter

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/ociobjectstore"

	"sigs.k8s.io/ome/pkg/constants"
	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

// agentViper reads settings the way the agent binary does: every key may
// come from an OME_AGENT_ environment variable, dots written as underscores.
func agentViper() *viper.Viper {
	v := viper.New()
	v.SetEnvPrefix(constants.AgentAppName)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	return v
}

// The webhook hands the adapter its weight location through the environment
// alone: the bucket, namespace and object name of the nested `model` block.
// Every start must read all three.
func TestNewConfig_ModelFromTheEnvironmentAlone_ReadOnEveryStart(t *testing.T) {
	t.Setenv(constants.AgentModelBucketNameEnvVarKey, "example-bucket")
	t.Setenv(constants.AgentModelNamespaceEnvVarKey, "example-namespace")
	t.Setenv(constants.AgentModelObjectName, "weights/adapter.zip")
	for start := 1; start <= 64; start++ {
		c, err := newConfig(agentViper(), fineTunedAdapterParams{})
		require.NoError(t, err)
		require.NotNil(t, c.FineTunedWeightURI, "start %d", start)
		require.Equal(t, "example-bucket", c.FineTunedWeightURI.BucketName, "start %d read no bucket name", start)
		require.Equal(t, "example-namespace", c.FineTunedWeightURI.Namespace, "start %d read no namespace", start)
		require.Equal(t, "weights/adapter.zip", c.FineTunedWeightURI.ObjectName, "start %d read no object name", start)
	}
}

// The adapter reads transfer limits from the agent configuration.

type failedDownload struct {
	options ociobjectstore.DownloadOptions
	err     error
}

func (d *failedDownload) DownloadWithStrategy(_ ociobjectstore.ObjectURI, _ string, opts ...ociobjectstore.DownloadOption) error {
	for _, opt := range opts {
		if err := opt(&d.options); err != nil {
			return err
		}
	}
	return d.err
}

func TestFineTunedAdapterTransferComesFromTheAgentConfig(t *testing.T) {
	v := viper.New()
	v.Set("fine_tuned_adapter.download_chunk_size_mb", 256)
	v.Set("fine_tuned_adapter.download_threads", 6)
	v.Set("fine_tuned_adapter.big_file_threshold_mb", 300)

	cfg, err := newConfig(v, fineTunedAdapterParams{AnotherLogger: testingPkg.SetupMockLogger()})
	require.NoError(t, err)
	store := &failedDownload{err: errors.New("download failed")}
	cfg.ObjectStorageDataStore = store
	cfg.FineTunedWeightURI = &ociobjectstore.ObjectURI{ObjectName: "adapter.zip"}
	cfg.ZippedFineTunedWeightDirectory = t.TempDir()
	adapter, err := NewFineTunedAdapter(cfg)
	require.NoError(t, err)
	require.ErrorIs(t, adapter.Start(), store.err)
	require.Equal(t, 256, store.options.ChunkSizeInMB)
	require.Equal(t, 6, store.options.Threads)
	require.Equal(t, 300, store.options.SizeThresholdInMB)
	require.True(t, store.options.UseBaseNameOnly)

	_, err = NewFineTunedAdapter(&Config{})
	require.ErrorContains(t, err, "fine_tuned_adapter.download_chunk_size_mb")
}

func TestTransferSettingsKeepTheirUnits(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"download_chunk_size_mb", fmt.Sprint(uint64(math.MaxInt>>20) + 1)},
		{"download_chunk_size_mb", "2.5"},
		{"download_chunk_size_mb", "true"},
		{"download_threads", "2.5"},
		{"download_threads", "true"},
		{"big_file_threshold_mb", fmt.Sprint(uint64(math.MaxInt>>20) + 1)},
		{"big_file_threshold_mb", "2.5"},
		{"big_file_threshold_mb", "true"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			v := viper.New()
			v.SetConfigType("yaml")
			v.SetDefault("fine_tuned_adapter.download_chunk_size_mb", 2)
			v.SetDefault("fine_tuned_adapter.download_threads", 2)
			v.SetDefault("fine_tuned_adapter.big_file_threshold_mb", 2)
			require.NoError(t, v.ReadConfig(strings.NewReader("fine_tuned_adapter:\n  "+tc.key+": "+tc.value)))
			c, err := newConfig(v, fineTunedAdapterParams{})
			if err == nil {
				err = c.Transfer.validate()
			}
			require.ErrorContains(t, err, "fine_tuned_adapter."+tc.key)
		})
	}
}

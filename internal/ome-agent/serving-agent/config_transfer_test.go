package serving_agent

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/ome/pkg/ociobjectstore"
	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func testServingTransfer() TransferConfig {
	return TransferConfig{
		DownloadChunkSizeMB: 64,
		DownloadThreads:     4,
		BigFileThresholdMB:  500,
		DownloadRetries:     2,
		DownloadRetryDelay:  7 * time.Second,
	}
}

type failedDownload struct {
	attempts []time.Time
	options  ociobjectstore.DownloadOptions
	err      error
}

func (d *failedDownload) DownloadWithStrategy(_ ociobjectstore.ObjectURI, _ string, opts ...ociobjectstore.DownloadOption) error {
	d.attempts = append(d.attempts, time.Now())
	d.options = ociobjectstore.DownloadOptions{}
	for _, opt := range opts {
		if err := opt(&d.options); err != nil {
			return err
		}
	}
	return d.err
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

func TestServingSidecarTransferComesFromTheAgentConfig(t *testing.T) {
	cfg, err := newConfig(servingTransferSettings(), servingSidecarParams{AnotherLogger: testingPkg.SetupMockLogger()})
	require.NoError(t, err)
	store := &failedDownload{err: errors.New("download failed")}
	cfg.ObjectStorageDataStore = store
	cfg.ZippedFineTunedWeightDirectory = t.TempDir()
	sidecar, err := NewServingSidecar(cfg)
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := sidecar.downloadWithRetries(ociobjectstore.ObjectURI{ObjectName: "adapter.zip"})
		require.ErrorIs(t, err, store.err)
		assert.Equal(t, []time.Time{start, start.Add(7 * time.Second)}, store.attempts)
		assert.Equal(t, start.Add(7*time.Second), time.Now())
	})
	assert.Equal(t, 64, store.options.ChunkSizeInMB)
	assert.Equal(t, 4, store.options.Threads)
	assert.Equal(t, 500, store.options.SizeThresholdInMB)
	require.True(t, store.options.UseBaseNameOnly)

	_, err = NewServingSidecar(&Config{})
	require.ErrorContains(t, err, "serving_agent.download_chunk_size_mb")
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
		{"download_retries", "2.5"},
		{"download_retries", "true"},
		{"download_retry_delay", "true"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			v := viper.New()
			v.SetConfigType("yaml")
			v.SetDefault("serving_agent.download_chunk_size_mb", 2)
			v.SetDefault("serving_agent.download_threads", 2)
			v.SetDefault("serving_agent.big_file_threshold_mb", 2)
			v.SetDefault("serving_agent.download_retries", 2)
			v.SetDefault("serving_agent.download_retry_delay", "1s")
			require.NoError(t, v.ReadConfig(strings.NewReader("serving_agent:\n  "+tc.key+": "+tc.value)))
			c, err := newConfig(v, servingSidecarParams{})
			if err == nil {
				err = c.Transfer.validate()
			}
			require.ErrorContains(t, err, "serving_agent."+tc.key)
		})
	}
}

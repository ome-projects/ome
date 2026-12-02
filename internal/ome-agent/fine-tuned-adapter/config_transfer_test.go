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
	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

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

package replica

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/ome/internal/ome-agent/replica/replicator"
	"sigs.k8s.io/ome/pkg/afero"
)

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

func TestReplicaTransferBlockIsRequired(t *testing.T) {
	for _, key := range []string{"upload_chunk_size_mb", "upload_threads", "download_chunk_size_mb", "download_threads"} {
		t.Run(key, func(t *testing.T) {
			v := transferSettings()
			v.Set("local_path", t.TempDir())
			v.Set("source.storage_uri", "pvc://source/models")
			v.Set("target.storage_uri", "pvc://target/models")
			v.Set("replica."+key, 0)
			params := replicaParams{SourcePVCFileSystem: &afero.OsFs{}, TargetPVCFileSystem: &afero.OsFs{}}
			_, err := provideReplicaAgent(v, params)
			require.ErrorContains(t, err, "replica."+key)
			config, err := newConfig(v, params)
			require.NoError(t, err)
			_, err = NewReplicaAgent(config)
			require.ErrorContains(t, err, "replica."+key)
		})
	}
}

func TestTransferSettingsKeepTheirUnits(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"upload_chunk_size_mb", fmt.Sprint(uint64(math.MaxInt>>20) + 1)},
		{"upload_chunk_size_mb", "2.5"},
		{"upload_chunk_size_mb", "true"},
		{"upload_threads", "2.5"},
		{"upload_threads", "true"},
		{"download_chunk_size_mb", fmt.Sprint(uint64(math.MaxInt>>20) + 1)},
		{"download_chunk_size_mb", "2.5"},
		{"download_chunk_size_mb", "true"},
		{"download_threads", "2.5"},
		{"download_threads", "true"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			v := viper.New()
			v.SetConfigType("yaml")
			v.SetDefault("replica.upload_chunk_size_mb", 2)
			v.SetDefault("replica.upload_threads", 2)
			v.SetDefault("replica.download_chunk_size_mb", 2)
			v.SetDefault("replica.download_threads", 2)
			require.NoError(t, v.ReadConfig(strings.NewReader("replica:\n  "+tc.key+": "+tc.value)))
			c, err := newConfig(v, replicaParams{})
			if err == nil {
				err = c.validateTransfer()
			}
			require.ErrorContains(t, err, "replica."+tc.key)
		})
	}
}

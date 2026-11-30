package xet

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestClientConfigHasNoBuiltInEndpoint(t *testing.T) {
	config := &Config{}
	config.fillDefaults()
	require.Empty(t, config.Endpoint)
	require.Empty(t, config.CacheDir)
	require.Zero(t, config.MaxConcurrentDownloads)

	_, err := NewClient(nil)
	require.ErrorContains(t, err, "endpoint")
	config.Endpoint = "https://hub.example.com"
	_, err = NewClient(config)
	require.ErrorContains(t, err, "max_concurrent_downloads")
}

func TestHubDownloadCountMustFitTheClient(t *testing.T) {
	for _, count := range []string{"-1", "4294967297", "1.5"} {
		t.Run(count, func(t *testing.T) {
			v := viper.New()
			v.SetConfigType("yaml")
			require.NoError(t, v.ReadConfig(strings.NewReader("max_concurrent_downloads: "+count)))
			cfg, err := newConfig(v, HubParams{Logger: testingPkg.SetupMockLogger()})
			if err == nil {
				t.Fatalf("max_concurrent_downloads %s became %d", count, cfg.MaxConcurrentDownloads)
			}
			require.ErrorContains(t, err, "max_concurrent_downloads")
		})
	}
}

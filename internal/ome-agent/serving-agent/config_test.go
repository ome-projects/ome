package serving_agent

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/ociobjectstore"

	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestNewConfig(t *testing.T) {
	mockLogger := testingPkg.SetupMockLogger()
	mockDataStore := &ociobjectstore.OCIOSDataStore{}
	params := servingSidecarParams{
		AnotherLogger:           mockLogger,
		ObjectStorageDataStores: mockDataStore,
	}

	tests := []struct {
		name       string
		setupViper func() *viper.Viper
		check      func(*testing.T, *Config)
	}{
		{
			name: "valid viper config",
			setupViper: func() *viper.Viper {
				v := viper.New()
				v.Set("fine_tuned_weight_info_file_path", "/test/path/weights.json")
				v.Set("unzipped_fine_tuned_weight_directory", "/test/path/unzipped")
				v.Set("zipped_fine_tuned_weight_directory", "/test/path/zipped")
				return v
			},
			check: func(t *testing.T, c *Config) {
				assert.Equal(t, "/test/path/weights.json", c.FineTunedWeightInfoFilePath)
				assert.Equal(t, "/test/path/unzipped", c.UnzippedFineTunedWeightDirectory)
				assert.Equal(t, "/test/path/zipped", c.ZippedFineTunedWeightDirectory)
			},
		},
		{
			name:       "empty viper config",
			setupViper: viper.New,
			check: func(t *testing.T, c *Config) {
				// The sidecar has no defaults, so the fields stay empty
				assert.Equal(t, "", c.FineTunedWeightInfoFilePath)
				assert.Equal(t, "", c.UnzippedFineTunedWeightDirectory)
				assert.Equal(t, "", c.ZippedFineTunedWeightDirectory)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, err := newConfig(tt.setupViper(), params)

			require.NoError(t, err)
			assert.Equal(t, mockLogger, config.AnotherLogger)
			assert.Equal(t, mockDataStore, config.ObjectStorageDataStore)
			tt.check(t, config)
		})
	}
}

func TestConfig_Validate(t *testing.T) {
	// Validation only checks that the data store and its client are set; it
	// never calls the client, so no OCI configuration is needed.
	dataStore := &ociobjectstore.OCIOSDataStore{Client: &objectstorage.ObjectStorageClient{}}

	tests := []struct {
		name        string
		setupConfig func() *Config
		expectError bool
	}{
		{
			name: "valid config",
			setupConfig: func() *Config {
				return &Config{
					FineTunedWeightInfoFilePath:      "/test/path/weights.json",
					UnzippedFineTunedWeightDirectory: "/test/path/unzipped",
					ZippedFineTunedWeightDirectory:   "/test/path/zipped",
					ObjectStorageDataStore:           dataStore,
				}
			},
			expectError: false,
		},
		{
			name: "missing FineTunedWeightInfoFilePath",
			setupConfig: func() *Config {
				return &Config{
					UnzippedFineTunedWeightDirectory: "/test/path/unzipped",
					ZippedFineTunedWeightDirectory:   "/test/path/zipped",
					ObjectStorageDataStore:           dataStore,
				}
			},
			expectError: true,
		},
		{
			name: "missing UnzippedFineTunedWeightDirectory",
			setupConfig: func() *Config {
				return &Config{
					FineTunedWeightInfoFilePath:    "/test/path/weights.json",
					ZippedFineTunedWeightDirectory: "/test/path/zipped",
					ObjectStorageDataStore:         dataStore,
				}
			},
			expectError: true,
		},
		{
			name: "missing ZippedFineTunedWeightDirectory",
			setupConfig: func() *Config {
				return &Config{
					FineTunedWeightInfoFilePath:      "/test/path/weights.json",
					UnzippedFineTunedWeightDirectory: "/test/path/unzipped",
					ObjectStorageDataStore:           dataStore,
				}
			},
			expectError: true,
		},
		{
			name: "missing SourceOCIOSDataStore",
			setupConfig: func() *Config {
				return &Config{
					FineTunedWeightInfoFilePath:      "/test/path/weights.json",
					UnzippedFineTunedWeightDirectory: "/test/path/unzipped",
					ZippedFineTunedWeightDirectory:   "/test/path/zipped",
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := tt.setupConfig()
			config.Transfer = testServingTransfer()
			err := config.Validate()

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// The serving agent reads transfer limits from its configuration.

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

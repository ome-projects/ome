package xet

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestNewConfig(t *testing.T) {
	logger := testingPkg.SetupMockLogger()
	params := HubParams{Logger: logger}

	t.Run("values from the file", func(t *testing.T) {
		v := viper.New()
		v.Set("endpoint", "https://custom.com")
		v.Set("cache_dir", "/custom/cache")
		v.Set("max_concurrent_downloads", 6)
		v.Set("enable_dedup", true)
		v.Set("log_level", "debug")
		v.Set("enable_progress_reporting", true)

		config, err := newConfig(v, params)

		assert.NoError(t, err)
		require.NotNil(t, config)
		assert.Equal(t, logger, config.Logger)
		assert.Equal(t, "https://custom.com", config.Endpoint)
		assert.Equal(t, "/custom/cache", config.CacheDir)
		assert.Equal(t, uint32(6), config.MaxConcurrentDownloads)
		assert.True(t, config.EnableDedup)
		assert.Equal(t, "debug", config.LogLevel)
		assert.True(t, config.EnableProgressReporting)
		assert.NoError(t, config.Validate())
	})

	t.Run("an empty file gets the defaults", func(t *testing.T) {
		config, err := newConfig(viper.New(), params)

		assert.NoError(t, err)
		require.NotNil(t, config)
		assert.Equal(t, logger, config.Logger)
		assert.Empty(t, config.Endpoint)
		assert.Empty(t, config.CacheDir)
		assert.Zero(t, config.MaxConcurrentDownloads)
		assert.Equal(t, DefaultLogLevel, config.LogLevel)
		// Dedup and progress reporting stay off unless the file turns them on
		assert.False(t, config.EnableDedup)
		assert.False(t, config.EnableProgressReporting)
	})

	t.Run("a zero in the file stays zero", func(t *testing.T) {
		v := viper.New()
		v.Set("max_concurrent_downloads", 0)

		config, err := newConfig(v, params)

		assert.NoError(t, err)
		require.NotNil(t, config)
		assert.Equal(t, logger, config.Logger)
		assert.Empty(t, config.Endpoint)
		assert.Empty(t, config.CacheDir)
		assert.Zero(t, config.MaxConcurrentDownloads)
		assert.Equal(t, DefaultLogLevel, config.LogLevel)
	})

	t.Run("a value of the wrong type is an error", func(t *testing.T) {
		v := viper.New()
		v.Set("max_concurrent_downloads", "many")

		config, err := newConfig(v, params)

		assert.Error(t, err)
		assert.Nil(t, config)
	})

	t.Run("with nil logger", func(t *testing.T) {
		config, err := newConfig(viper.New(), HubParams{})

		assert.Error(t, err)
		assert.Nil(t, config)
		assert.Equal(t, "invalid logger nil", err.Error())
	})
}

func TestFillDefaults(t *testing.T) {
	t.Run("apply defaults to empty config", func(t *testing.T) {
		config := &Config{}

		config.fillDefaults()

		assert.Empty(t, config.Endpoint)
		assert.Empty(t, config.CacheDir)
		assert.Zero(t, config.MaxConcurrentDownloads)
		assert.Equal(t, DefaultLogLevel, config.LogLevel)
		// EnableDedup and EnableProgressReporting are not set by fillDefaults
		assert.False(t, config.EnableDedup)
		assert.False(t, config.EnableProgressReporting)
	})

	t.Run("apply defaults to partially set config", func(t *testing.T) {
		config := &Config{
			Endpoint:                "https://custom.com",
			CacheDir:                "/custom/cache",
			MaxConcurrentDownloads:  8,
			LogLevel:                "debug",
			EnableDedup:             true,
			EnableProgressReporting: true,
		}

		config.fillDefaults()

		// Existing values should not be overridden
		assert.Equal(t, "https://custom.com", config.Endpoint)
		assert.Equal(t, "/custom/cache", config.CacheDir)
		assert.Equal(t, uint32(8), config.MaxConcurrentDownloads)
		assert.Equal(t, "debug", config.LogLevel)
		assert.True(t, config.EnableDedup)
		assert.True(t, config.EnableProgressReporting)
	})

	t.Run("apply defaults with zero values", func(t *testing.T) {
		config := &Config{
			Endpoint:                "https://custom.com",
			CacheDir:                "/custom/cache",
			MaxConcurrentDownloads:  0,
			LogLevel:                "",
			EnableDedup:             false,
			EnableProgressReporting: false,
		}

		config.fillDefaults()

		assert.Equal(t, "https://custom.com", config.Endpoint)
		assert.Equal(t, "/custom/cache", config.CacheDir)
		assert.Zero(t, config.MaxConcurrentDownloads)
		assert.Equal(t, DefaultLogLevel, config.LogLevel) // Should be overridden
		assert.False(t, config.EnableDedup)               // Not set by fillDefaults
		assert.False(t, config.EnableProgressReporting)   // Not set by fillDefaults
	})
}

func TestConfig_Validate(t *testing.T) {
	t.Run("valid config", func(t *testing.T) {
		config := &Config{
			Endpoint:               "https://huggingface.co",
			MaxConcurrentDownloads: 4,
		}

		err := config.Validate()

		assert.NoError(t, err)
	})

	t.Run("invalid config - missing required endpoint", func(t *testing.T) {
		config := &Config{
			MaxConcurrentDownloads: 4,
		}

		err := config.Validate()

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "endpoint must be set in the agent config")
	})

	t.Run("invalid config - zero max concurrent downloads", func(t *testing.T) {
		config := &Config{
			Endpoint:               "https://huggingface.co",
			MaxConcurrentDownloads: 0,
		}

		err := config.Validate()

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "max_concurrent_downloads must be set and positive in the agent config")
	})
}

func TestDefaultConfig(t *testing.T) {
	t.Run("default config values", func(t *testing.T) {
		config := defaultConfig()

		assert.Empty(t, config.Endpoint)
		assert.Empty(t, config.CacheDir)
		assert.Zero(t, config.MaxConcurrentDownloads)
		assert.True(t, config.EnableDedup) // Note: defaultConfig sets this to true
		assert.Equal(t, DefaultLogLevel, config.LogLevel)
		assert.False(t, config.EnableProgressReporting)
	})
}

// Client settings validate the endpoint and download count.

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

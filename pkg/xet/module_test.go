package xet

import (
	"context"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"sigs.k8s.io/ome/pkg/logging"
	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestHubParams(t *testing.T) {
	t.Run("HubParams struct", func(t *testing.T) {
		logger := testingPkg.SetupMockLogger()
		params := HubParams{
			Logger: logger,
		}

		assert.NotNil(t, params.Logger)
		assert.Equal(t, logger, params.Logger)
	})
}

func TestModule(t *testing.T) {
	tests := []struct {
		name        string
		setupViper  func(*viper.Viper)
		expectError bool
		// Expected config values after defaults are applied
		expectedConfig struct {
			Endpoint                string
			CacheDir                string
			MaxConcurrentDownloads  uint32
			EnableDedup             bool
			LogLevel                string
			EnableProgressReporting bool
		}
	}{
		{
			name: "successful module creation with defaults",
			setupViper: func(v *viper.Viper) {
				v.Set("endpoint", "https://huggingface.co")
				v.Set("cache_dir", "/tmp/test-cache")
				v.Set("max_concurrent_downloads", 2)
			},
			expectError: false,
			expectedConfig: struct {
				Endpoint                string
				CacheDir                string
				MaxConcurrentDownloads  uint32
				EnableDedup             bool
				LogLevel                string
				EnableProgressReporting bool
			}{
				Endpoint:                "https://huggingface.co",
				CacheDir:                "/tmp/test-cache",
				MaxConcurrentDownloads:  2,
				EnableDedup:             false,  // Zero value (fillDefaults doesn't set this)
				LogLevel:                "info", // Default value
				EnableProgressReporting: false,  // Default value
			},
		},
		{
			name: "successful module creation with progress reporting",
			setupViper: func(v *viper.Viper) {
				v.Set("endpoint", "https://huggingface.co")
				v.Set("cache_dir", "/tmp/test-cache")
				v.Set("max_concurrent_downloads", 2)
				v.Set("enable_progress_reporting", true)
			},
			expectError: false,
			expectedConfig: struct {
				Endpoint                string
				CacheDir                string
				MaxConcurrentDownloads  uint32
				EnableDedup             bool
				LogLevel                string
				EnableProgressReporting bool
			}{
				Endpoint:                "https://huggingface.co",
				CacheDir:                "/tmp/test-cache",
				MaxConcurrentDownloads:  2,
				EnableDedup:             false,  // Zero value (fillDefaults doesn't set this)
				LogLevel:                "info", // Default value
				EnableProgressReporting: true,
			},
		},
		{
			name: "module creation with the endpoint and concurrency the config file supplies",
			setupViper: func(v *viper.Viper) {
				v.Set("endpoint", "https://hub.example.com")
				v.Set("max_concurrent_downloads", 4)
			},
			expectError: false,
			expectedConfig: struct {
				Endpoint                string
				CacheDir                string
				MaxConcurrentDownloads  uint32
				EnableDedup             bool
				LogLevel                string
				EnableProgressReporting bool
			}{
				Endpoint:                "https://hub.example.com",
				CacheDir:                "",
				MaxConcurrentDownloads:  4,
				EnableDedup:             false,  // Zero value (fillDefaults doesn't set this)
				LogLevel:                "info", // Default value
				EnableProgressReporting: false,  // Default value
			},
		},
		{
			name: "module creation with full custom config",
			setupViper: func(v *viper.Viper) {
				v.Set("endpoint", "https://hub.example.com")
				v.Set("cache_dir", "/custom/cache")
				v.Set("max_concurrent_downloads", 8)
				v.Set("enable_dedup", false)
				v.Set("log_level", "debug")
				v.Set("enable_progress_reporting", true)
			},
			expectError: false,
			expectedConfig: struct {
				Endpoint                string
				CacheDir                string
				MaxConcurrentDownloads  uint32
				EnableDedup             bool
				LogLevel                string
				EnableProgressReporting bool
			}{
				Endpoint:                "https://hub.example.com",
				CacheDir:                "/custom/cache",
				MaxConcurrentDownloads:  8,
				EnableDedup:             false,
				LogLevel:                "debug",
				EnableProgressReporting: true,
			},
		},
		{
			name: "module creation with invalid config - no endpoint",
			setupViper: func(v *viper.Viper) {
				v.Set("cache_dir", "/tmp/test-cache")
				v.Set("max_concurrent_downloads", 0)
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := viper.New()
			tt.setupViper(v)
			logger := testingPkg.SetupMockLogger()

			// The configuration the provider builds from the same viper
			config, err := newConfig(v, HubParams{Logger: logger})
			require.NoError(t, err)
			if tt.expectError {
				_, err := provideClient(v, HubParams{Logger: logger})
				require.ErrorContains(t, err, "endpoint")
				return
			}
			assert.Equal(t, tt.expectedConfig.Endpoint, config.Endpoint, "Endpoint should match expected value")
			assert.Equal(t, tt.expectedConfig.CacheDir, config.CacheDir, "CacheDir should match expected value")
			assert.Equal(t, tt.expectedConfig.MaxConcurrentDownloads, config.MaxConcurrentDownloads, "MaxConcurrentDownloads should match expected value")
			assert.Equal(t, tt.expectedConfig.EnableDedup, config.EnableDedup, "EnableDedup should match expected value")
			assert.Equal(t, tt.expectedConfig.LogLevel, config.LogLevel, "LogLevel should match expected value")
			assert.Equal(t, tt.expectedConfig.EnableProgressReporting, config.EnableProgressReporting, "EnableProgressReporting should match expected value")

			var client *Client
			app := fx.New(
				fx.Provide(func() *viper.Viper { return v }),
				fx.Provide(func() logging.Interface { return logger }),
				fx.Provide(fx.Annotate(func() logging.Interface {
					return logger
				}, fx.ResultTags(`name:"another_log"`))),
				Module,
				fx.Populate(&client),
			)

			require.NoError(t, app.Err())
			require.NotNil(t, client)

			// Test that the client can be closed (lifecycle hook)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			assert.NoError(t, app.Stop(ctx))
		})
	}
}

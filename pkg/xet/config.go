package xet

import (
	"errors"
	"strconv"

	"github.com/spf13/viper"

	"sigs.k8s.io/ome/pkg/agentconfig"
	"sigs.k8s.io/ome/pkg/logging"
)

const (
	DefaultLogLevel = "info"
	RepoTypeModel   = "model"
)

// Config holds configuration for the xet client
type Config struct {
	Logger                  logging.Interface
	Endpoint                string `mapstructure:"endpoint" validate:"required"`
	Token                   string `mapstructure:"hf_token"`
	CacheDir                string `mapstructure:"cache_dir"` // Optional: the client passes none to the library when empty
	MaxConcurrentDownloads  uint32 `mapstructure:"max_concurrent_downloads" validate:"gt=0"`
	EnableDedup             bool   `mapstructure:"enable_dedup"`
	LogLevel                string `mapstructure:"log_level"` // Optional: error, warn, info, debug, trace
	EnableProgressReporting bool   `mapstructure:"enable_progress_reporting"`
}

// defaultConfig returns a default configuration
func defaultConfig() *Config {
	return &Config{
		EnableDedup: true,
		LogLevel:    DefaultLogLevel,
	}
}

// newConfig reads the hub settings and supplies the logger.
func newConfig(v *viper.Viper, params HubParams) (*Config, error) {
	c, err := agentconfig.Load(v, Config{})
	if err != nil {
		return nil, err
	}
	if params.Logger == nil {
		return nil, errors.New("invalid logger nil")
	}
	// Viper can truncate fractions or wrap integers when it copies a YAML number into a uint32.
	if count := v.GetString("max_concurrent_downloads"); count != "" {
		if _, err := strconv.ParseUint(count, 0, 32); err != nil {
			return nil, errors.New("max_concurrent_downloads must be a positive 32-bit integer")
		}
	}
	c.Logger = params.Logger
	c.fillDefaults()
	return c, nil
}

// fillDefaults sets the log level when the configuration leaves it empty.
func (c *Config) fillDefaults() {
	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}
}

func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return errors.New("endpoint must be set in the agent config")
	}
	if c.MaxConcurrentDownloads == 0 {
		return errors.New("max_concurrent_downloads must be set and positive in the agent config")
	}
	return nil
}

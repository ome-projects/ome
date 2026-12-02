package xet

import (
	"errors"
	"fmt"

	"github.com/spf13/viper"

	"sigs.k8s.io/ome/pkg/agentconfig"
	"sigs.k8s.io/ome/pkg/logging"
)

// The values WithDefaults fills in for a caller that builds its Config from options.
const (
	DefaultHFEndpoint             = "https://huggingface.co"
	DefaultHFCacheDir             = "/tmp/.cache/huggingface"
	DefaultMaxConcurrentDownloads = 4
)

// Option represents a configuration option function
type Option func(*Config) error

// Apply applies the given options to the configuration
func (c *Config) Apply(opts ...Option) error {
	for _, o := range opts {
		if o == nil {
			continue
		}

		if err := o(c); err != nil {
			return err
		}
	}
	return nil
}

// NewConfig builds and returns a new configuration from the given options
func NewConfig(opts ...Option) (*Config, error) {
	c := &Config{}
	if err := c.Apply(opts...); err != nil {
		return nil, err
	}

	return c, nil
}

// WithViper attempts to resolve the configuration using Viper
func WithViper(v *viper.Viper) Option {
	return func(c *Config) error {
		if err := agentconfig.BindEnvs(v, c); err != nil {
			return fmt.Errorf("error occurred when binding envs: %+v", err)
		}

		if err := v.Unmarshal(c); err != nil {
			return fmt.Errorf("error occurred when unmarshalling config: %+v", err)
		}
		return nil
	}
}

// WithLogger specifies the logger
func WithLogger(logger logging.Interface) Option {
	return func(c *Config) error {
		if logger == nil {
			return errors.New("invalid logger nil")
		}

		c.Logger = logger
		return nil
	}
}

// WithAppParams applies configuration parameters from Hub params.
func WithAppParams(params HubParams) Option {
	return func(c *Config) error {
		return nil
	}
}

// WithEnableProgressReporting specifies if enable progress reporting
func WithEnableProgressReporting(enableProgressReporting bool) Option {
	return func(c *Config) error {
		c.EnableProgressReporting = enableProgressReporting
		return nil
	}
}

// WithDefaults specifies the default values for the configuration if not already set
func WithDefaults() Option {
	return func(c *Config) error {
		if c.Endpoint == "" {
			c.Endpoint = DefaultHFEndpoint
		}
		if c.CacheDir == "" {
			c.CacheDir = DefaultHFCacheDir
		}
		if c.MaxConcurrentDownloads == 0 {
			c.MaxConcurrentDownloads = DefaultMaxConcurrentDownloads
		}
		if c.LogLevel == "" {
			c.LogLevel = DefaultLogLevel
		}

		return nil
	}
}

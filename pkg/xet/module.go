package xet

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/fx"
	"sigs.k8s.io/ome/pkg/logging"
)

// HubParams represents the parameters that can be injected into the Hub client
type HubParams struct {
	fx.In

	// Logger for hub operations
	Logger logging.Interface `name:"another_log"`
}

var Module = ModuleWhen(func(*viper.Viper) bool { return true })

// ModuleWhen opens a hub client for commands that read from the hub.
func ModuleWhen(needed func(*viper.Viper) bool) fx.Option {
	return fx.Options(
		fx.Provide(func(v *viper.Viper, params HubParams) (*Client, error) {
			if !needed(v) {
				return nil, nil
			}
			return provideClient(v, params)
		}),
		fx.Invoke(func(lc fx.Lifecycle, client *Client, logger logging.Interface) {
			if client == nil {
				return
			}
			lc.Append(fx.Hook{
				OnStop: func(ctx context.Context) error {
					if err := client.Close(); err != nil {
						logger.Warnf("warning: error closing xet client: %v", err)
					}
					return nil
				},
			})
		}),
	)
}

func provideClient(v *viper.Viper, params HubParams) (*Client, error) {
	config, err := newConfig(v, params)
	if err != nil {
		return nil, fmt.Errorf("error creating hub config: %+v", err)
	}

	client, err := NewClient(config)
	if err != nil {
		return nil, fmt.Errorf("error creating xet client: %+v", err)
	}

	if config.EnableProgressReporting {
		// Enable progress reporting for the xet client
		if err := client.EnableConsoleProgress("direct", 250*time.Millisecond); err != nil {
			params.Logger.Warnf("warning: unable to enable progress reporting: %v", err)
		}
	}

	return client, nil
}

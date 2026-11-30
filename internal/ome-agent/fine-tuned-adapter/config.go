package fine_tuned_adapter

import (
	"github.com/go-playground/validator/v10"
	"github.com/spf13/viper"

	"sigs.k8s.io/ome/pkg/agentconfig"
	"sigs.k8s.io/ome/pkg/logging"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
)

type weightDownloader interface {
	DownloadWithStrategy(ociobjectstore.ObjectURI, string, ...ociobjectstore.DownloadOption) error
}

type Config struct {
	AnotherLogger logging.Interface

	FineTunedWeightURI               *ociobjectstore.ObjectURI `mapstructure:"model" validate:"required"`
	UnzippedFineTunedWeightDirectory string                    `mapstructure:"unzipped_fine_tuned_weight_directory" validate:"required"`
	ZippedFineTunedWeightDirectory   string                    `mapstructure:"zipped_fine_tuned_weight_directory" validate:"required"`
	ObjectStorageDataStore           weightDownloader          `validate:"required"`
	Transfer                         TransferConfig            `mapstructure:"fine_tuned_adapter"`
}

// TransferConfig is the download tuning of the fine-tuned adapter.
type TransferConfig struct {
	DownloadChunkSizeMB int `mapstructure:"download_chunk_size_mb"`
	DownloadThreads     int `mapstructure:"download_threads"`
	BigFileThresholdMB  int `mapstructure:"big_file_threshold_mb"`
}

func (c TransferConfig) transferSettings() []agentconfig.TransferSetting {
	return []agentconfig.TransferSetting{
		agentconfig.PartSize("fine_tuned_adapter.download_chunk_size_mb", c.DownloadChunkSizeMB),
		agentconfig.Count("fine_tuned_adapter.download_threads", c.DownloadThreads),
		agentconfig.PartSize("fine_tuned_adapter.big_file_threshold_mb", c.BigFileThresholdMB),
	}
}

func (c TransferConfig) validate() error {
	return agentconfig.ValidateTransferSettings(c.transferSettings())
}

// newConfig reads the adapter's settings from v and takes its logger and
// object store from params.
func newConfig(v *viper.Viper, params fineTunedAdapterParams) (*Config, error) {
	c, err := agentconfig.Load(v, Config{})
	if err != nil {
		return nil, err
	}
	if err := agentconfig.CheckTransferInput(v, c.Transfer.transferSettings()); err != nil {
		return nil, err
	}
	c.AnotherLogger = params.AnotherLogger
	c.ObjectStorageDataStore = params.ObjectStorageDataStores
	return c, nil
}

func (c *Config) Validate() error {
	validate := validator.New()
	if err := validate.Struct(c); err != nil {
		return err
	}
	return c.Transfer.validate()
}

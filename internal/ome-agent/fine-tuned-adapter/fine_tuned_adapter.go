package fine_tuned_adapter

import (
	"errors"
	"os"
	"path/filepath"

	"sigs.k8s.io/ome/pkg/logging"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
	"sigs.k8s.io/ome/pkg/zipper"
)

type FineTunedAdapter struct {
	logger logging.Interface
	Config Config
}

// NewFineTunedAdapter checks the download settings before the adapter starts.
func NewFineTunedAdapter(config *Config) (*FineTunedAdapter, error) {
	if config == nil {
		return nil, errors.New("fine-tuned adapter config is nil")
	}
	if err := config.Transfer.validate(); err != nil {
		return nil, err
	}
	return &FineTunedAdapter{
		logger: config.AnotherLogger,
		Config: *config,
	}, nil
}

func (m *FineTunedAdapter) Start() error {
	m.logger.Infof("Start downloading the fine-tuned weight")

	err := os.MkdirAll(m.Config.ZippedFineTunedWeightDirectory, os.ModePerm)
	if err != nil {
		m.logger.Errorf("Failed to create zipped fine-tuned model directory %s", m.Config.ZippedFineTunedWeightDirectory)
		return err
	}

	// 1. Download the fine-tuned weight
	err = m.Config.ObjectStorageDataStore.DownloadWithStrategy(
		*m.Config.FineTunedWeightURI,
		m.Config.ZippedFineTunedWeightDirectory,
		ociobjectstore.WithBaseNameOnly(true),
		ociobjectstore.WithChunkSize(m.Config.Transfer.DownloadChunkSizeMB),
		ociobjectstore.WithThreads(m.Config.Transfer.DownloadThreads),
		ociobjectstore.WithSizeThreshold(m.Config.Transfer.BigFileThresholdMB),
	)
	if err != nil {
		return err
	}

	fineTunedWeightPath := filepath.Join(m.Config.ZippedFineTunedWeightDirectory, ociobjectstore.ObjectBaseName(m.Config.FineTunedWeightURI.ObjectName))
	m.logger.Infof("Finished downloading the fine-tuned weight %s", m.Config.FineTunedWeightURI.ObjectName)

	// 2. Unzip the fine-tuned weight to the required path
	m.logger.Infof("Start unzipping the fine-tuned weight %s", m.Config.FineTunedWeightURI.ObjectName)
	err = zipper.Unzip(fineTunedWeightPath, m.Config.UnzippedFineTunedWeightDirectory)
	if err != nil {
		return err
	}
	m.logger.Infof("Finished unzipping the fine-tuned weight %s", m.Config.FineTunedWeightURI.ObjectName)

	// 3. Delete the downloaded zipped weight
	err = os.Remove(fineTunedWeightPath)
	if err != nil {
		m.logger.Errorf("Failed to remove %s: %v", fineTunedWeightPath, err)
		// do nothing
	}

	return nil
}

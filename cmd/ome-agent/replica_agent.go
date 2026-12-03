package main

import (
	"fmt"

	"github.com/spf13/viper"
	"go.uber.org/fx"

	"sigs.k8s.io/ome/internal/ome-agent/replica"
	"sigs.k8s.io/ome/pkg/afero"
	"sigs.k8s.io/ome/pkg/logging"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
	"sigs.k8s.io/ome/pkg/utils/storage"
)

// The replica command's storage providers: the source and target object stores
// and PVC file systems, each built only when its side is enabled in the config.

type OCIOSDataStoreConfigWrapper struct {
	fx.Out

	OCIOSDataStoreConfig *ociobjectstore.Config `group:"OCIOSDataStoreConfigs"`
}

func OCIOSDataStoreListProvider() fx.Option {
	return fx.Provide(
		provideSourceOCIOSDataSourceConfig,
		provideTargetOCIOSDataStoreConfig,
		ociobjectstore.ProvideListOfOCIOSDataStoreWithAppParams,
	)
}

// storageSide describes one end of the replication job for the config
// reader: the section key to decode, the name the result carries and the
// word the error text uses for that end.
type storageSide struct {
	sectionKey string
	name       string
	errorLabel string
}

func provideSourceOCIOSDataSourceConfig(
	logger logging.Interface,
	v *viper.Viper) (OCIOSDataStoreConfigWrapper, error) {
	return readOCIOSDataStoreConfig(logger, v, storageSide{
		sectionKey: "source.oci",
		name:       replica.SourceStorageConfigKeyName,
		errorLabel: "source",
	})
}

func provideTargetOCIOSDataStoreConfig(logger logging.Interface, v *viper.Viper) (OCIOSDataStoreConfigWrapper, error) {
	return readOCIOSDataStoreConfig(logger, v, storageSide{
		sectionKey: "target.oci",
		name:       replica.TargetStorageConfigKeyName,
		errorLabel: "target",
	})
}

// readOCIOSDataStoreConfig decodes one side's object store section. A
// disabled side returns an empty wrapper. A decode failure keeps the side's
// error text with an empty wrapper.
func readOCIOSDataStoreConfig(logger logging.Interface, v *viper.Viper, side storageSide) (OCIOSDataStoreConfigWrapper, error) {
	if !v.GetBool(side.sectionKey + ".enabled") {
		return OCIOSDataStoreConfigWrapper{}, nil
	}

	config := &ociobjectstore.Config{}
	if err := v.UnmarshalKey(side.sectionKey, config); err != nil {
		return OCIOSDataStoreConfigWrapper{}, fmt.Errorf("error occurred when unmarshalling key %s: %+v", side.errorLabel, err)
	}
	config.AnotherLogger = logger
	config.Name = side.name

	return OCIOSDataStoreConfigWrapper{
		OCIOSDataStoreConfig: config,
	}, nil
}

func PVCFileSystemProviders() fx.Option {
	return fx.Provide(
		fx.Annotate(
			provideSourcePVCFileSystem,
			fx.ResultTags(`name:"source_pvc_fs"`),
		),
		fx.Annotate(
			provideTargetPVCFileSystem,
			fx.ResultTags(`name:"target_pvc_fs"`),
		),
	)
}

func provideSourcePVCFileSystem(v *viper.Viper) *afero.OsFs {
	sourcePVCEnabled := v.GetBool("source.pvc.enabled")
	if !sourcePVCEnabled {
		return nil
	}
	return afero.NewOsFs().(*afero.OsFs)
}

func provideTargetPVCFileSystem(v *viper.Viper) *afero.OsFs {
	targetPVCEnabled := v.GetBool("target.pvc.enabled")
	if !targetPVCEnabled {
		return nil
	}
	return afero.NewOsFs().(*afero.OsFs)
}

func replicaNeedsHub(v *viper.Viper) bool {
	source, err := storage.GetStorageType(v.GetString("source.storage_uri"))
	return err == nil && source == storage.StorageTypeHuggingFace
}

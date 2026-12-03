package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"sigs.k8s.io/ome/pkg/afero"
	"sigs.k8s.io/ome/pkg/logging"

	"sigs.k8s.io/ome/internal/ome-agent/replica"
	testingPkg "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestOCIOSDataStoreListProvider(t *testing.T) {
	t.Run("Source/Target disabled returns empty wrapper and no error", func(t *testing.T) {
		logger := testingPkg.SetupMockLogger()
		v := viper.New()
		v.Set("source.oci.enabled", false)
		v.Set("target.oci.enabled", false)

		w, err := provideSourceOCIOSDataSourceConfig(logger, v)
		assert.NoError(t, err)
		assert.Nil(t, w.OCIOSDataStoreConfig)

		w, err = provideTargetOCIOSDataStoreConfig(logger, v)
		assert.NoError(t, err)
		assert.Nil(t, w.OCIOSDataStoreConfig)
	})

	t.Run("Source/Target enabled with minimal config sets Name and logger", func(t *testing.T) {
		logger := testingPkg.SetupMockLogger()
		v := viper.New()
		v.Set("source.oci.enabled", true)
		v.Set("target.oci.enabled", true)
		// Minimal config: no other fields set

		w, err := provideSourceOCIOSDataSourceConfig(logger, v)
		assert.NoError(t, err)
		if assert.NotNil(t, w.OCIOSDataStoreConfig) {
			assert.Equal(t, "source", w.OCIOSDataStoreConfig.Name)
			assert.Equal(t, logger, w.OCIOSDataStoreConfig.AnotherLogger)
		}

		w, err = provideTargetOCIOSDataStoreConfig(logger, v)
		assert.NoError(t, err)
		if assert.NotNil(t, w.OCIOSDataStoreConfig) {
			assert.Equal(t, "target", w.OCIOSDataStoreConfig.Name)
			assert.Equal(t, logger, w.OCIOSDataStoreConfig.AnotherLogger)
		}
	})

	t.Run("Source/Target enabled with invalid config key returns error", func(t *testing.T) {
		logger := testingPkg.SetupMockLogger()
		v := viper.New()
		v.Set("source.oci.enabled", true)
		v.Set("target.oci.enabled", true)
		// Set a value that will cause UnmarshalKey to fail
		v.Set("source.oci.enable_obo_token", "invalid_value")
		v.Set("target.oci.auth_type", []int{1, 2, 3})

		_, err := provideSourceOCIOSDataSourceConfig(logger, v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unmarshalling key source")

		_, err = provideTargetOCIOSDataStoreConfig(logger, v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unmarshalling key target")
	})
}

// ociSideProviders runs one check against each end of the replication job.
func ociSideProviders() map[string]func(logging.Interface, *viper.Viper) (OCIOSDataStoreConfigWrapper, error) {
	return map[string]func(logging.Interface, *viper.Viper) (OCIOSDataStoreConfigWrapper, error){
		"source": provideSourceOCIOSDataSourceConfig,
		"target": provideTargetOCIOSDataStoreConfig,
	}
}

// An enabled side keeps its decoded fields under the side's name. A side
// with no keys set counts as disabled.
func TestOCIOSDataStoreSideKeepsItsSection(t *testing.T) {
	provide := ociSideProviders()

	t.Run("a side with no keys set returns an empty wrapper", func(t *testing.T) {
		for side, call := range provide {
			w, err := call(testingPkg.SetupMockLogger(), viper.New())
			assert.NoError(t, err, "side %s", side)
			assert.Nil(t, w.OCIOSDataStoreConfig, "side %s", side)
		}
	})

	t.Run("an enabled side keeps the decoded region under the side name", func(t *testing.T) {
		for side, call := range provide {
			logger := testingPkg.SetupMockLogger()
			v := viper.New()
			v.Set(side+".oci.enabled", true)
			v.Set(side+".oci.region", "us-ashburn-1")

			w, err := call(logger, v)
			require.NoError(t, err, "side %s", side)
			if assert.NotNil(t, w.OCIOSDataStoreConfig, "side %s", side) {
				assert.Equal(t, "us-ashburn-1", w.OCIOSDataStoreConfig.Region, "side %s", side)
				assert.Equal(t, side, w.OCIOSDataStoreConfig.Name, "side %s", side)
				assert.Equal(t, logger, w.OCIOSDataStoreConfig.AnotherLogger, "side %s", side)
			}
		}
	})

	t.Run("an enabled side replaces a configured name with the side name", func(t *testing.T) {
		for side, call := range provide {
			v := viper.New()
			v.Set(side+".oci.enabled", true)
			v.Set(side+".oci.name", "custom")

			w, err := call(testingPkg.SetupMockLogger(), v)
			require.NoError(t, err, "side %s", side)
			if assert.NotNil(t, w.OCIOSDataStoreConfig, "side %s", side) {
				assert.Equal(t, side, w.OCIOSDataStoreConfig.Name, "side %s", side)
			}
		}
	})
}

// A decode failure returns an empty wrapper with the side's error text, and
// one side's broken section never changes the other side.
func TestOCIOSDataStoreSideFailuresStayOnTheirSide(t *testing.T) {
	provide := ociSideProviders()

	t.Run("a decode failure returns an empty wrapper with side text", func(t *testing.T) {
		for side, call := range provide {
			v := viper.New()
			v.Set(side+".oci.enabled", true)
			v.Set(side+".oci.enable_obo_token", "invalid_value")

			w, err := call(testingPkg.SetupMockLogger(), v)
			require.Error(t, err, "side %s", side)
			assert.Nil(t, w.OCIOSDataStoreConfig, "side %s", side)
			assert.True(t, strings.HasPrefix(err.Error(), "error occurred when unmarshalling key "+side+": "),
				"side %s got %q", side, err.Error())
		}
	})

	t.Run("a side ignores the other side section", func(t *testing.T) {
		sides := []string{"source", "target"}
		for i, side := range sides {
			other := sides[1-i]
			logger := testingPkg.SetupMockLogger()
			v := viper.New()
			v.Set(side+".oci.enabled", true)
			v.Set(side+".oci.region", "us-ashburn-1")
			v.Set(other+".oci.enabled", true)
			v.Set(other+".oci.enable_obo_token", "invalid_value")

			w, err := provide[side](logger, v)
			require.NoError(t, err, "side %s", side)
			if assert.NotNil(t, w.OCIOSDataStoreConfig, "side %s", side) {
				assert.Equal(t, "us-ashburn-1", w.OCIOSDataStoreConfig.Region, "side %s", side)
				assert.Equal(t, side, w.OCIOSDataStoreConfig.Name, "side %s", side)
			}

			otherWrapper, otherErr := provide[other](logger, v)
			require.Error(t, otherErr, "other side %s", other)
			assert.Nil(t, otherWrapper.OCIOSDataStoreConfig, "other side %s", other)
		}
	})
}

// Every call builds a new config object.
func TestOCIOSDataStoreSideBuildsNewConfig(t *testing.T) {
	provide := ociSideProviders()

	t.Run("every call builds its own config", func(t *testing.T) {
		for side, call := range provide {
			logger := testingPkg.SetupMockLogger()
			v := viper.New()
			v.Set(side+".oci.enabled", true)
			v.Set(side+".oci.region", "us-ashburn-1")

			first, err := call(logger, v)
			require.NoError(t, err, "side %s", side)
			second, err := call(logger, v)
			require.NoError(t, err, "side %s", side)
			require.NotNil(t, first.OCIOSDataStoreConfig, "side %s", side)
			require.NotNil(t, second.OCIOSDataStoreConfig, "side %s", side)
			assert.NotSame(t, first.OCIOSDataStoreConfig, second.OCIOSDataStoreConfig, "side %s", side)
			assert.Equal(t, *first.OCIOSDataStoreConfig, *second.OCIOSDataStoreConfig, "side %s", side)
		}
	})
}

func TestPVCFileSystemProviders(t *testing.T) {
	t.Run("Source/Target PVC disabled returns nil", func(t *testing.T) {
		v := viper.New()
		v.Set("source.pvc.enabled", false)
		v.Set("target.pvc.enabled", false)

		sourceFS := provideSourcePVCFileSystem(v)
		assert.Nil(t, sourceFS)

		targetFS := provideTargetPVCFileSystem(v)
		assert.Nil(t, targetFS)
	})

	t.Run("Source/Target PVC enabled returns OsFs instance", func(t *testing.T) {
		v := viper.New()
		v.Set("source.pvc.enabled", true)
		v.Set("target.pvc.enabled", true)

		sourceFS := provideSourcePVCFileSystem(v)
		assert.NotNil(t, sourceFS)
		assert.IsType(t, &afero.OsFs{}, sourceFS)

		targetFS := provideTargetPVCFileSystem(v)
		assert.NotNil(t, targetFS)
		assert.IsType(t, &afero.OsFs{}, targetFS)
	})

	t.Run("Mixed PVC enabled/disabled returns correct results", func(t *testing.T) {
		v := viper.New()
		v.Set("source.pvc.enabled", true)
		v.Set("target.pvc.enabled", false)

		sourceFS := provideSourcePVCFileSystem(v)
		assert.NotNil(t, sourceFS)
		assert.IsType(t, &afero.OsFs{}, sourceFS)

		targetFS := provideTargetPVCFileSystem(v)
		assert.Nil(t, targetFS)
	})
}

// The replica command chooses the client for its storage source.

func replicaFromCommand(t *testing.T, v *viper.Viper) (*replica.ReplicaAgent, error) {
	t.Helper()
	for _, cmd := range commands {
		if cmd.name == "replica" {
			var agent *replica.ReplicaAgent
			app := fx.New(fx.NopLogger, fx.Supply(v), fx.Options(cmd.modules...), fx.Populate(&agent))
			if err := app.Err(); err != nil {
				return nil, err
			}
			require.NoError(t, app.Start(t.Context()))
			t.Cleanup(func() { require.NoError(t, app.Stop(context.Background())) })
			return agent, nil
		}
	}
	t.Fatal("replica command missing")
	return nil, nil
}

func TestReplicaCommandUsesTheHubOnlyForAHubSource(t *testing.T) {
	dir := t.TempDir()
	v := viper.New()
	v.Set("local_path", dir)
	v.Set("source.storage_uri", "pvc://source/weights")
	v.Set("source.pvc.enabled", true)
	v.Set("target.storage_uri", "pvc://target/copied")
	v.Set("target.pvc.enabled", true)
	v.Set("replica.upload_chunk_size_mb", 64)
	v.Set("replica.upload_threads", 8)
	v.Set("replica.download_chunk_size_mb", 32)
	v.Set("replica.download_threads", 16)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "weights"), 0o750))
	want := []byte("model")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "weights", "part"), want, 0o600))

	t.Run("volume copy", func(t *testing.T) {
		agent, err := replicaFromCommand(t, v)
		require.NoError(t, err)
		require.NoError(t, agent.Start())
		got, err := os.ReadFile(filepath.Join(dir, "target", "copied", "part"))
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("hub source", func(t *testing.T) {
		v.Set("source.storage_uri", "hf://example/model")
		_, err := replicaFromCommand(t, v)
		require.ErrorContains(t, err, "endpoint")
		v.Set("endpoint", "https://hub.example.com")
		_, err = replicaFromCommand(t, v)
		require.ErrorContains(t, err, "max_concurrent_downloads")
		v.Set("max_concurrent_downloads", 2)
		agent, err := replicaFromCommand(t, v)
		require.NoError(t, err)
		require.NotNil(t, agent.Config.Source.HubClient)
	})
}

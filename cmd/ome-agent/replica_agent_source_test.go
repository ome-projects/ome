package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"

	"sigs.k8s.io/ome/internal/ome-agent/replica"
)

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

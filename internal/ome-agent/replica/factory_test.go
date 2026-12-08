package replica

import (
	"testing"
	"time"

	"sigs.k8s.io/ome/internal/ome-agent/replica/common"
	"sigs.k8s.io/ome/internal/ome-agent/replica/replicator"

	"github.com/stretchr/testify/require"

	"sigs.k8s.io/ome/pkg/logging"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
	"sigs.k8s.io/ome/pkg/utils/storage"
)

func TestNewReplicator(t *testing.T) {
	dummyLogger := logging.Discard()
	dummyConfig := Config{}
	dummyObj := ociobjectstore.ObjectURI{}

	tests := []struct {
		name              string
		sourceType        storage.StorageType
		targetType        storage.StorageType
		expectType        interface{}
		expectErrContains string
	}{
		{
			name:       "HF to OCI",
			sourceType: storage.StorageTypeHuggingFace,
			targetType: storage.StorageTypeOCI,
			expectType: &replicator.HFToOCIReplicator{},
		},
		{
			name:       "OCI to OCI",
			sourceType: storage.StorageTypeOCI,
			targetType: storage.StorageTypeOCI,
			expectType: &replicator.OCIToOCIReplicator{},
		},
		{
			name:       "PVC to OCI",
			sourceType: storage.StorageTypePVC,
			targetType: storage.StorageTypeOCI,
			expectType: &replicator.PVCToOCIReplicator{},
		},
		{
			name:       "HF to PVC",
			sourceType: storage.StorageTypeHuggingFace,
			targetType: storage.StorageTypePVC,
			expectType: &replicator.HFToPVCReplicator{},
		},
		{
			name:       "OCI to PVC",
			sourceType: storage.StorageTypeOCI,
			targetType: storage.StorageTypePVC,
			expectType: &replicator.OCIToPVCReplicator{},
		},
		{
			name:       "PVC to PVC",
			sourceType: storage.StorageTypePVC,
			targetType: storage.StorageTypePVC,
			expectType: &replicator.PVCToPVCReplicator{},
		},
		{
			name:              "Unsupported Vendor to OCI",
			sourceType:        storage.StorageTypeVendor,
			targetType:        storage.StorageTypeOCI,
			expectType:        nil,
			expectErrContains: "unsupported replication",
		},
		{
			name:              "Unsupported GitHub to PVC",
			sourceType:        storage.StorageTypeGitHub,
			targetType:        storage.StorageTypePVC,
			expectType:        nil,
			expectErrContains: "unsupported replication",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agent := &ReplicaAgent{
				Logger: dummyLogger,
				Config: dummyConfig,
				ReplicationInput: common.ReplicationInput{
					SourceStorageType: tt.sourceType,
					TargetStorageType: tt.targetType,
					Source:            dummyObj,
					Target:            dummyObj,
				},
			}
			rep, err := NewReplicator(agent)
			if tt.expectErrContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectErrContains)
				require.Nil(t, rep)
			} else {
				require.NoError(t, err)
				require.IsType(t, tt.expectType, rep)
			}
		})
	}
}

func TestDependenciesFromCarriesTheTransferTuning(t *testing.T) {
	config, err := newConfig(transferSettings(), replicaParams{})
	require.NoError(t, err)
	require.Equal(t, testTransfer(), dependenciesFrom(*config).Transfer)
}

func TestDependenciesFromCarriesTheDownloadSettings(t *testing.T) {
	v := transferSettings()
	v.Set("hf_download_timeout", "2h")
	v.Set("hf_download_stale_progress_timeout", "10m")
	v.Set("hf_download_progress_log_interval", "45s")
	config, err := newConfig(v, replicaParams{})
	require.NoError(t, err)

	dependencies := dependenciesFrom(*config)
	require.Equal(t, 2*time.Hour, dependencies.DownloadTimeout)
	require.Equal(t, 10*time.Minute, dependencies.StaleProgressTimeout)
	require.Equal(t, 45*time.Second, dependencies.ProgressLogInterval)
}

// A configuration that names no download setting keeps the two default
// timeouts and logs no progress.
func TestDependenciesFromLeavesAnUnsetProgressLogIntervalOff(t *testing.T) {
	config, err := newConfig(transferSettings(), replicaParams{})
	require.NoError(t, err)

	dependencies := dependenciesFrom(*config)
	defaults := defaultConfig()
	require.Equal(t, defaults.HFDownloadTimeout, dependencies.DownloadTimeout)
	require.Equal(t, defaults.HFDownloadStaleProgressTimeout, dependencies.StaleProgressTimeout)
	require.Zero(t, dependencies.ProgressLogInterval)
}

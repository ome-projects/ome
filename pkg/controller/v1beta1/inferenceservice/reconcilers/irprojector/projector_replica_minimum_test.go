package irprojector

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReplicasFromComponentExt_MinimumFromTheDeployBlock(t *testing.T) {
	unset := &v1beta1.ComponentExtensionSpec{}
	if got := replicasFromComponentExt(unset, ptr.To(2)); got == nil || *got != 2 {
		t.Fatalf("configured minimum 2: got %v", got)
	}
	if got := replicasFromComponentExt(unset, nil); got == nil || *got != 1 {
		t.Fatalf("replica API count: want 1, got %v", got)
	}
	if got := replicasFromComponentExt(&v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, ptr.To(2)); got == nil || *got != 3 {
		t.Fatalf("the spec's own count wins: got %v", got)
	}
}

func TestExternalScalerReadsTheInitialReplicaCount(t *testing.T) {
	store := fakeclient.New(t)
	service := baselineISVC("service", "team-a")
	p := minimalParams(t, service, store)
	p.ComponentExt.MinReplicas = nil
	p.DefaultMinReplicas = nil
	p.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}

	ir, err := EnsureInferenceReplica(t.Context(), p)
	require.NoError(t, err)
	require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(ir), ir))
	require.Equal(t, ptr.To[int32](1), ir.Spec.Replicas)

	ir.Spec.Replicas = ptr.To[int32](4)
	require.NoError(t, store.Update(t.Context(), ir))
	ir, err = EnsureInferenceReplica(t.Context(), p)
	require.NoError(t, err)
	require.Equal(t, ptr.To[int32](4), ir.Spec.Replicas)
}

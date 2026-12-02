package routing

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kptr "k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func staticWeightsPolicy() ResolvedCapacityPolicy {
	return ResolvedCapacityPolicy{Capacity: CapacityConfig{Mode: v1beta1.RoutingCapacityModeStaticWeights}}
}

// allModeISVC runs an engine of up to 8 and a decoder of up to 6 replicas on
// every named cluster, each with the given ready count.
func allModeISVC(clusters []string, ready []int32) *v1beta1.InferenceService {
	isvc := splitISVC(clusters, ready, ready)
	isvc.Spec.Placement.Mode = v1beta1.PlacementModeAll
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: kptr.To(2), MaxReplicas: 8}}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: kptr.To(1), MaxReplicas: 6}}
	return isvc
}

func TestWeights_StaticWeights_WeighsTheGuaranteedCountNotTheLiveCount(t *testing.T) {
	sm := v1beta1.RoutingCapacityModeStaticWeights
	for _, tc := range []struct {
		name     string
		clusters []ClusterCapacity
		want     []int32
	}{
		{
			// One cluster scaled up to 4 replicas while another scaled down to
			// 1. Ceiling mode would follow 4:1; StaticWeights keeps the
			// guaranteed 7:5.
			name: "the guaranteed count, not the ready count, is the basis",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 7, Allocated: 4, Ready: 4},
				{Mode: sm, GuaranteedReplicas: 5, Allocated: 1, Ready: 1},
			},
			want: []int32{7, 5},
		},
		{
			name: "one ready replica earns the whole guaranteed count",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 10, Ready: 1},
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 10, Ready: 10},
			},
			want: []int32{1, 1},
		},
		{
			name: "a cluster with no ready replica weighs nothing",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 10, Ready: 0},
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 3, Ready: 3},
			},
			want: []int32{0, 1},
		},
		{
			name: "a zero guaranteed count weighs nothing",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 0, Allocated: 4, Ready: 4},
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 3, Ready: 3},
			},
			want: []int32{0, 1},
		},
		{
			name: "the capacity factor scales the guaranteed count",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 1, Ready: 1, Factor: factor("2")},
				{Mode: sm, GuaranteedReplicas: 10, Allocated: 9, Ready: 9, Factor: factor("1")},
			},
			want: []int32{2, 1},
		},
		{
			name: "a cluster that fell back keeps its replica count beside guaranteed ones",
			clusters: []ClusterCapacity{
				{Mode: sm, GuaranteedReplicas: 6, Allocated: 6, Ready: 6},
				{Allocated: 3, Ready: 3},
			},
			want: []int32{2, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, weights(tc.clusters, AllFailedPolicyDrain))
		})
	}
}

func TestWeights_StaticWeights_UnreachableClusterIsGated(t *testing.T) {
	sm := v1beta1.RoutingCapacityModeStaticWeights
	clusters := []ClusterCapacity{
		{Mode: sm, GuaranteedReplicas: 10, Ready: 5, Reachable: kptr.To(false)},
		{Mode: sm, GuaranteedReplicas: 10, Ready: 5},
	}
	assert.Equal(t, []int32{0, 1}, weights(clusters, AllFailedPolicyDrain))
}

func TestBuildSpec_StaticWeights_WeighsEachClusterByItsGuaranteedCount(t *testing.T) {
	// Every cluster is guaranteed 8 engines and 6 decoders, 14 replicas. a's
	// factor doubles it; c has no ready replica. The live counts (1 and 8) do not
	// matter.
	isvc := allModeISVC([]string{"a", "b", "c"}, []int32{1, 8, 0})
	isvc.Spec.Routing = &v1beta1.RoutingSpec{CapacityFactors: map[string]resource.Quantity{"a": resource.MustParse("2")}}
	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, staticWeightsPolicy(), nil, nil)

	assert.Equal(t, v1beta1.RoutingCapacityModeStaticWeights, spec.CapacityMode)
	require.Len(t, spec.Entries, 3)
	assert.Equal(t, []int32{2, 1, 0}, []int32{spec.Entries[0].Weight, spec.Entries[1].Weight, spec.Entries[2].Weight})
	for _, entry := range spec.Entries {
		require.NotNil(t, entry.Capacity)
		require.NotNil(t, entry.Capacity.GuaranteedReplicas, entry.Cluster)
		assert.Equal(t, int32(14), *entry.Capacity.GuaranteedReplicas, entry.Cluster)
		assert.Equal(t, v1beta1.CapacitySourceControlPlane, entry.Capacity.Source, entry.Cluster)
		assert.Empty(t, entry.Capacity.FallbackReason, entry.Cluster)
	}
	assert.True(t, spec.Entries[0].Healthy)
	assert.False(t, spec.Entries[2].Healthy, "a cluster with no ready replica is not healthy")
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, reason)
}

func TestBuildSpec_StaticWeights_WithoutAGuaranteedCount_KeepsTheReplicaWeight(t *testing.T) {
	// A source that declares no scaled component has no guaranteed count to
	// read, so each cluster keeps min(admitted, ready) and says why.
	isvc := splitISVC([]string{"a", "b"}, []int32{4, 2}, []int32{4, 2})
	spec, status, _ := buildSpec(isvc, ResolvedProbePolicy{}, staticWeightsPolicy(), nil, nil)

	assert.Equal(t, v1beta1.RoutingCapacityModeStaticWeights, spec.CapacityMode)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, []int32{2, 1}, []int32{spec.Entries[0].Weight, spec.Entries[1].Weight})
	for _, entry := range spec.Entries {
		assert.Nil(t, entry.Capacity.GuaranteedReplicas, entry.Cluster)
		assert.Contains(t, entry.Capacity.FallbackReason, "guaranteed capacity is unavailable", entry.Cluster)
	}
	assert.Equal(t, metav1.ConditionTrue, status)
}

func TestCapacityConfigValidate_StaticWeights_PollsNothing(t *testing.T) {
	assert.NoError(t, CapacityConfig{Mode: v1beta1.RoutingCapacityModeStaticWeights}.Validate())
	err := CapacityConfig{Mode: v1beta1.RoutingCapacityModeStaticWeights, Path: "/capacity"}.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "StaticWeights polls no endpoint")
}

func TestResolveCapacityPolicy_StaticWeightsOverride_KeepsTheModeWithoutPolling(t *testing.T) {
	spec := &v1beta1.InferenceServiceSpec{Routing: &v1beta1.RoutingSpec{
		Capacity: &v1beta1.RoutingCapacitySpec{Mode: v1beta1.RoutingCapacityModeStaticWeights},
	}}
	policy, err := ResolveCapacityPolicy(controllerTestConfig(), spec)
	require.NoError(t, err)
	assert.False(t, policy.IsEnabled(), "StaticWeights runs no capacity poll")
	assert.Equal(t, v1beta1.RoutingCapacityModeStaticWeights, policy.Capacity.Mode)
}

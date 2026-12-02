package plan

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Each assigned cluster retains the replica counts its components require.

func fullHomeProposal() Proposal {
	home := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 3}, {Component: v1beta1.RouterComponent, Replicas: 1}}}
	return Proposal{Mode: v1beta1.PlacementModeAll, InputDigest: "intent", AdoptionDigest: "initial-intent", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"member-a": {ClusterUID: "cluster-uid", Matched: true, CurrentHome: home.DeepCopy(), DesiredHome: home.DeepCopy(), OriginalReplicas: 3, CurrentReplicas: 3, DesiredReplicas: 3},
	}}
}

// A single-cluster plan records which cluster can serve during selection and replacement.

func singleProposalFixture() Proposal {
	home := &v1beta1.PlacementHomePolicy{InputDigest: "intent-a", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 3}}}
	return Proposal{Mode: v1beta1.PlacementModeSingle, InputDigest: "intent-a", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"member-a": {ClusterUID: "registration-a", CurrentReplicas: 3, DesiredReplicas: 3, CurrentHome: home.DeepCopy(), DesiredHome: home.DeepCopy(), RaceCandidate: true},
		"member-b": {ClusterUID: "registration-b", CurrentReplicas: 3, DesiredReplicas: 3, CurrentHome: home.DeepCopy(), DesiredHome: home.DeepCopy(), RaceCandidate: true},
	}}
}

// Placement plan tests share source and storage fixtures.

func sourceFixture() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "source-a", Generation: 1},
		Spec:       v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSplit}},
	}
}

func proposalFixture() Proposal {
	return Proposal{InputDigest: "intent-a", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"member-b": {ClusterUID: "registration-b", OriginalReplicas: 0, CurrentReplicas: 1, DesiredReplicas: 3, MatchingTerms: []int32{2, 0}, Weight: ptr.To(int64(1))},
		"member-a": {ClusterUID: "registration-a", OriginalReplicas: 6, CurrentReplicas: 6, DesiredReplicas: 3, Weight: ptr.To(int64(1))},
	}}
}

func capacityFixture() *v1beta1.PlacementCapacitySample {
	return &v1beta1.PlacementCapacitySample{DemandFingerprint: strings.Repeat("a", 64), DemandContract: &v1beta1.PlacementDemandContract{
		Fingerprint: strings.Repeat("a", 64), Components: []v1beta1.PlacementComponentDemand{
			{Component: v1beta1.EngineComponent, RenderingHash: strings.Repeat("b", 64)},
			{Component: v1beta1.DecoderComponent, RenderingHash: strings.Repeat("c", 64)},
		},
	}, Replicas: 4, Pools: []v1beta1.PlacementCapacityPool{{
		ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a", Demand: 2, Allocatable: 8,
		ObservedAt: metav1.NewTime(time.Unix(100, 0).UTC()), ReportUID: "report-a", ReportResourceVersion: "1",
		Attribution: v1beta1.AcceleratorCapacityAttribution{FlavorUID: "flavor-a", FlavorSetHash: "mapping-a", Complete: true},
	}}}
}

func storeFixture(t *testing.T, source *v1beta1.InferenceService, opts ...fakeclient.Option) Store {
	t.Helper()
	cl := fakeclient.New(t, append([]fakeclient.Option{fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}), fakeclient.WithObjects(source)}, opts...)...)
	return Store{Client: cl, Reader: cl}
}

func mustPersist(t *testing.T, store Store, source *v1beta1.InferenceService, proposal Proposal) *v1beta1.InferenceService {
	t.Helper()
	got, err := store.Persist(t.Context(), source, proposal)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

package placement

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// placedOn records the settled candidates in the source's placement status,
// where MemberGuaranteedReplicas reads the accepted plan from.
func placedOn(source *v1beta1.InferenceService, candidates []v1beta1.CandidatePlacement) *v1beta1.InferenceService {
	source.Status.Placement = &v1beta1.PlacementStatus{Phase: v1beta1.PlacementPhasePlaced, Candidates: candidates}
	return source
}

// guaranteesByMember returns MemberGuaranteedReplicas for every placed member,
// and fails when one differs from the engine and decoder maxReplicas its member
// copy is rendered with.
func guaranteesByMember(t *testing.T, source *v1beta1.InferenceService) map[string]int32 {
	t.Helper()
	out := map[string]int32{}
	for _, candidate := range source.Status.Placement.Candidates {
		got, err := MemberGuaranteedReplicas(source, candidate)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		if copied := memberCopyMaximums(t, source, candidate); got != copied {
			t.Fatalf("%s: guaranteed = %d, member copy maximums sum to %d", candidate.Cluster, got, copied)
		}
		out[candidate.Cluster] = got
	}
	return out
}

// memberCopyMaximums is the sum of the engine and decoder maxReplicas a Split
// member copy is rendered with.
func memberCopyMaximums(t *testing.T, source *v1beta1.InferenceService, candidate v1beta1.CandidatePlacement) int32 {
	t.Helper()
	bounds, err := splitPlannedBounds(source, source.Status.Placement.Candidates, candidate, nil)
	if err != nil {
		t.Fatal(err)
	}
	member := source.DeepCopy()
	setPlannedReplicas(member, bounds)
	return int32(member.Spec.Engine.MaxReplicas + member.Spec.Decoder.MaxReplicas)
}

func TestMemberGuaranteedReplicas_SplitMemberSumsItsMaxShares(t *testing.T) {
	// The plan of TestRatioBoundsDecoderOwnRatios: engines 8-16 and 4-8,
	// decoders 3-6 and 3-3. Each member is guaranteed 16+6 and 8+3.
	source := ratioSplitSource(12, ptr.To(6))
	source.Spec.Engine.MaxReplicas = 24
	source.Spec.Decoder.MaxReplicas = 9
	source.Spec.Placement.ClusterAffinity = ratioTerms(
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 2), "member-b": ratio(1, 1)},
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(1, 2), "member-b": ratio(1, 1)},
	)
	source = placedOn(source, settledOn(t, source, twoMembers()))
	if diff := cmp.Diff(map[string]int32{"member-a": 22, "member-b": 11}, guaranteesByMember(t, source)); diff != "" {
		t.Fatalf("guaranteed counts mismatch (-want +got):\n%s", diff)
	}
}

func TestMemberGuaranteedReplicas_SplitMembersFollowTheirMaxRatios(t *testing.T) {
	// The plan of TestRatioBoundsSummaryExample: max ratios 3:1 divide each
	// component's 40 into 30 and 10, whatever the minimums.
	source := ratioPlanSource(map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 3), "member-b": ratio(1, 1)}, nil)
	source.Spec.Decoder.MinReplicas = nil
	source = placedOn(source, settledOn(t, source, twoMembers()))
	if diff := cmp.Diff(map[string]int32{"member-a": 60, "member-b": 20}, guaranteesByMember(t, source)); diff != "" {
		t.Fatalf("guaranteed counts mismatch (-want +got):\n%s", diff)
	}
}

func TestMemberGuaranteedReplicas_SplitMemberIsGuaranteedItsCopysMaximum(t *testing.T) {
	// The plans of TestSplitPlannedBoundsScaleTheCeiling: without a local
	// ceiling the member is fixed at its minimums of 30 engines and 20
	// decoders; a maxPerCluster of 50 lets the engines grow to 50 and the
	// decoders to 34. Either way the guaranteed count is the sum of the
	// maxReplicas the member copy gets.
	for _, tt := range []struct {
		name    string
		ceiling int32
		want    int32
	}{
		{name: "fixed at its minimums without a local ceiling", want: 50},
		{name: "a local ceiling", ceiling: 50, want: 84},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := ratioSplitSource(60, ptr.To(40))
			source.Spec.Placement.Split = &v1beta1.SplitSpec{MaxPerCluster: engineCap(tt.ceiling)}
			clusters := []v1beta1.WorkloadCluster{wc("member-a", true, map[string]string{"accelerator": "gpu-a"}), wc("member-b", true, map[string]string{"accelerator": "gpu-a"})}
			proposal, err := desiredSplitPlan(source, clusters, nil)
			if err != nil {
				t.Fatal(err)
			}
			candidates := settledCandidates(proposal.Assignments)
			source = placedOn(source, candidates)
			got, err := MemberGuaranteedReplicas(source, candidates[0])
			if err != nil {
				t.Fatal(err)
			}
			if copied := memberCopyMaximums(t, source, candidates[0]); got != tt.want || got != copied {
				t.Fatalf("guaranteed = %d, want %d, member copy maximums sum to %d", got, tt.want, copied)
			}
		})
	}
}

func TestMemberGuaranteedReplicas_UnsplitMemberSumsTheWholeMaximums(t *testing.T) {
	member := v1beta1.CandidatePlacement{Cluster: "member-a"}
	for _, tc := range []struct {
		name            string
		engineMax       int
		decoderMax      int
		decoderMin      *int
		want            int32
		wantErrContains string
	}{
		{name: "the engine and decoder maximums", engineMax: 20, decoderMax: 10, want: 30},
		{name: "an engine without a maximum counts its minimum", engineMax: 0, decoderMax: 10, want: 22},
		{name: "a decoder that can run nothing gates the member", engineMax: 20, decoderMax: 0, decoderMin: nil, want: 0},
		{name: "a fixed-size decoder counts its size", engineMax: 20, decoderMax: 0, decoderMin: ptr.To(4), want: 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := ratioSplitSource(12, tc.decoderMin)
			source.Spec.Placement.Mode = v1beta1.PlacementModeAll
			source.Spec.Engine.MaxReplicas = tc.engineMax
			source.Spec.Decoder.MaxReplicas = tc.decoderMax
			got, err := MemberGuaranteedReplicas(source, member)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("guaranteed = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestMemberGuaranteedReplicas_WithoutACountToRead_Errors(t *testing.T) {
	t.Run("no scaled component", func(t *testing.T) {
		source := ratioSplitSource(12, nil)
		source.Spec.Engine, source.Spec.Decoder, source.Spec.Router = nil, nil, nil
		_, err := MemberGuaranteedReplicas(source, v1beta1.CandidatePlacement{Cluster: "member-a"})
		if err == nil || !strings.Contains(err.Error(), "no scaled component") {
			t.Fatalf("err = %v, want a missing-component error", err)
		}
	})
	t.Run("split member without placement status", func(t *testing.T) {
		source := ratioSplitSource(12, ptr.To(6))
		source.Status.Placement = nil
		_, err := MemberGuaranteedReplicas(source, v1beta1.CandidatePlacement{Cluster: "member-a"})
		if err == nil || !strings.Contains(err.Error(), "no placement status") {
			t.Fatalf("err = %v, want a missing-status error", err)
		}
	})
}

func TestMemberGuaranteedComponentReplicas_SplitMemberReportsEachComponent(t *testing.T) {
	// The plan of TestMemberGuaranteedReplicas_SplitMemberSumsItsMaxShares:
	// member-a is guaranteed 16 engines and 6 decoders, member-b 8 and 3.
	source := ratioSplitSource(12, ptr.To(6))
	source.Spec.Engine.MaxReplicas = 24
	source.Spec.Decoder.MaxReplicas = 9
	source.Spec.Placement.ClusterAffinity = ratioTerms(
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 2), "member-b": ratio(1, 1)},
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(1, 2), "member-b": ratio(1, 1)},
	)
	source = placedOn(source, settledOn(t, source, twoMembers()))
	want := map[string]map[v1beta1.ComponentType]int32{
		"member-a": {v1beta1.EngineComponent: 16, v1beta1.DecoderComponent: 6},
		"member-b": {v1beta1.EngineComponent: 8, v1beta1.DecoderComponent: 3},
	}
	for _, candidate := range source.Status.Placement.Candidates {
		got, err := MemberGuaranteedComponentReplicas(source, candidate)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		if diff := cmp.Diff(want[candidate.Cluster], got); diff != "" {
			t.Fatalf("%s: per-component guarantees mismatch (-want +got):\n%s", candidate.Cluster, diff)
		}
	}
}

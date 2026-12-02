package placement

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// plannedComponentSource plans a per-component Split source over both members
// and records the plan's candidates, settled at their desired shares, in its
// status.
func plannedComponentSource(t *testing.T, source *v1beta1.InferenceService) *v1beta1.InferenceService {
	t.Helper()
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{ID: "plan-a"}, Candidates: settledCandidates(proposal.Assignments)}
	return source
}

func TestComponentSharesCondition(t *testing.T) {
	threeToOne := map[string]int32{"member-a": 3, "member-b": 1}
	even := map[string]int32{"member-a": 1, "member-b": 1}
	for _, test := range []struct {
		name                    string
		source                  func() *v1beta1.InferenceService
		wantReason, wantMessage string
	}{
		{name: "decoders with their own weights", source: func() *v1beta1.InferenceService { return componentSplitSource(4, 12, threeToOne, even) },
			wantReason: "OwnWeights", wantMessage: "decoder is split by its own weights"},
		{name: "decoders following the engine shares", source: func() *v1beta1.InferenceService { return componentSplitSource(4, 12, threeToOne, threeToOne) },
			wantReason: "FollowEngineShares", wantMessage: "decoder follows the engine shares"},
		{name: "a weight on a cluster without an engine is named", source: func() *v1beta1.InferenceService { return componentSplitSource(1, 3, threeToOne, even) },
			wantReason: "OwnWeights", wantMessage: "decoder is split by its own weights; unused because the cluster holds no engine: engine weight on member-b, decoder weight on member-b"},
		{name: "a divided router is reported", source: func() *v1beta1.InferenceService { return dividedRouterSource(4, even) },
			wantReason: "OwnWeights", wantMessage: "decoder follows the engine shares; router is split by its own weights"},
		{name: "a source without weights clears it", source: func() *v1beta1.InferenceService { return ratioSplitSource(4, ptr.To(12)) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkComponentShares(t, plannedComponentSource(t, test.source()), test.wantReason, test.wantMessage)
		})
	}
}

// checkComponentShares verifies all fields, including the empty condition sent when clearing the status.
func checkComponentShares(t *testing.T, source *v1beta1.InferenceService, reason, message string) {
	t.Helper()
	want := policyCondition{condType: apis.ConditionType(v1beta1.PlacementComponentShares), clear: reason == ""}
	if reason != "" {
		want.cond = apis.Condition{Status: corev1.ConditionTrue, Reason: reason, Message: message}
	}
	if got := componentSharesCondition(source); got != want {
		t.Errorf("component shares = %+v, want %+v", got, want)
	}
}

// A weighted share report needs a static split, stored placement status, and a resolved primary minimum.
func TestComponentSharesConditionClears(t *testing.T) {
	weights := map[string]int32{"member-a": 3, "member-b": 1}
	for _, test := range []struct {
		name string
		edit func(*v1beta1.InferenceService)
	}{
		{"no placement spec", func(source *v1beta1.InferenceService) { source.Spec.Placement = nil }},
		{"capacity decides the split", func(source *v1beta1.InferenceService) {
			source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
		}},
		{"no placement status", func(source *v1beta1.InferenceService) { source.Status.Placement = nil }},
		{"unresolved primary minimum", func(source *v1beta1.InferenceService) { source.Spec.Engine.MinReplicas = ptr.To(0) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := plannedComponentSource(t, componentSplitSource(1, 3, weights, weights))
			test.edit(source)
			checkComponentShares(t, source, "", "")
		})
	}
}

// weightedCandidate records a desired primary count and the accepted weights for a member.
func weightedCandidate(name string, desired int32, primary, decoder, router int64) v1beta1.CandidatePlacement {
	return v1beta1.CandidatePlacement{Cluster: name, Allocation: &v1beta1.CandidateAllocationStatus{
		DesiredReplicas: desired, Weight: ptr.To(primary),
		ComponentMatches: []v1beta1.ComponentAffinityMatch{
			{Component: v1beta1.DecoderComponent, Weight: ptr.To(decoder)},
			{Component: v1beta1.RouterComponent, Weight: ptr.To(router)},
		},
	}}
}

// TestComponentSharesConditionAcceptedWeights checks which stored weights the report names and their order.
func TestComponentSharesConditionAcceptedWeights(t *testing.T) {
	even := map[string]int32{"member-a": 1, "member-b": 1}
	engineOnly := engineRatioSource(4, 0, weightedAffinity(even))
	decoderPrimary := engineWeightToDefault(dividedRouterSource(4, even))
	decoderPrimary.Spec.Engine = nil
	stillServing := weightedCandidate("c", 0, 1, 1, 1)
	stillServing.Allocation.CurrentReplicas = 1
	for _, test := range []struct {
		name            string
		source          *v1beta1.InferenceService
		candidates      []v1beta1.CandidatePlacement
		reason, message string
	}{
		{"all primary weights used", engineOnly, []v1beta1.CandidatePlacement{weightedCandidate("a", 1, 1, 0, 0)}, "", ""},
		{"unused weights alone", engineOnly, []v1beta1.CandidatePlacement{weightedCandidate("b", 0, 1, 2, 0), weightedCandidate("a", 1, 1, 0, 0)},
			"FollowEngineShares", "unused because the cluster holds no engine: engine weight on b, decoder weight on b"},
		{"decoder is primary", decoderPrimary, []v1beta1.CandidatePlacement{weightedCandidate("b", 0, 1, 0, 2), weightedCandidate("a", 2, 1, 4, 2)},
			"FollowEngineShares", "router follows the decoder shares; unused because the cluster holds no decoder: decoder weight on b, router weight on b"},
		{"mixed weights in component and member order", dividedRouterSource(4, even), []v1beta1.CandidatePlacement{
			stillServing, weightedCandidate("a", 0, 2, 0, 2), weightedCandidate("b", 1, 1, 4, 1),
			weightedCandidate("d", 0, 0, -1, 0), weightedCandidate("e", -1, 1, 1, 1),
		}, "OwnWeights", "decoder is split by its own weights; router follows the engine shares; unused because the cluster holds no engine: engine weight on a, engine weight on c, decoder weight on c, router weight on a, router weight on c"},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.source.Status.Placement = &v1beta1.PlacementStatus{Candidates: test.candidates}
			checkComponentShares(t, test.source, test.reason, test.message)
		})
	}

	t.Run("one unused engine weight", func(t *testing.T) {
		terms := weightedAffinity(map[string]int32{"member-a": 3, "member-b": 1})
		source := plannedComponentSource(t, engineRatioSource(1, 0, terms))
		checkComponentShares(t, source, "FollowEngineShares", "unused because the cluster holds no engine: engine weight on member-b")
	})
}

func TestComponentFloorsShowAHeldFloor(t *testing.T) {
	source := plannedComponentSource(t, componentSplitSource(4, 12, map[string]int32{"member-a": 3, "member-b": 1}, map[string]int32{"member-a": 2, "member-b": 1}))
	member := func(engine, decoder int) *v1beta1.InferenceService {
		copied := source.DeepCopy()
		copied.Spec.Placement = nil
		copied.Spec.Engine.MinReplicas = ptr.To(engine)
		copied.Spec.Decoder.MinReplicas = ptr.To(decoder)
		return copied
	}
	// member-b still holds the 6 decoders of the previous even split.
	got := componentFloorsFor(source, map[string]plannedMemberObservation{"member-a": {Member: member(3, 8)}, "member-b": {Member: member(1, 6)}})
	want := map[string][]v1beta1.CandidateComponentFloor{
		"member-a": {{Component: v1beta1.EngineComponent, Current: 3, Desired: 3}, {Component: v1beta1.DecoderComponent, Current: 8, Desired: 8}},
		"member-b": {{Component: v1beta1.EngineComponent, Current: 1, Desired: 1}, {Component: v1beta1.DecoderComponent, Current: 6, Desired: 4}},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("component floors (-want +got):\n%s", diff)
	}
}

func TestComponentFloorsNeedASecondaryComponent(t *testing.T) {
	source := ratioSplitSource(4, nil)
	source.Spec.Decoder = nil
	source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 1, "member-b": 1})
	if got := componentFloorsFor(plannedComponentSource(t, source), nil); got != nil {
		t.Errorf("an engine-only source reports component floors %v", got)
	}
}

// componentStatusTargets builds placement status from the accepted primary counts.
func componentStatusTargets(targets map[string]int32) *v1beta1.PlacementStatus {
	status := &v1beta1.PlacementStatus{}
	for name, count := range targets {
		status.Candidates = append(status.Candidates, v1beta1.CandidatePlacement{
			Cluster: name, Allocation: &v1beta1.CandidateAllocationStatus{DesiredReplicas: count},
		})
	}
	return status
}

// OME omits the report when it cannot divide the service's minimums.
// It returns an empty report for a valid split with no member counts.
func TestComponentMinimumsOmittedOrEmpty(t *testing.T) {
	empty := map[string][]v1beta1.CandidateComponentFloor{}
	for _, test := range []struct {
		name string
		edit func(*v1beta1.InferenceService)
		want map[string][]v1beta1.CandidateComponentFloor
	}{
		{"no placement spec", func(source *v1beta1.InferenceService) { source.Spec.Placement = nil }, nil},
		{"single placement", func(source *v1beta1.InferenceService) { source.Spec.Placement.Mode = v1beta1.PlacementModeSingle }, nil},
		{"no placement status", func(source *v1beta1.InferenceService) { source.Status.Placement = nil }, nil},
		{"invalid decoder minimum", func(source *v1beta1.InferenceService) { source.Spec.Decoder.MinReplicas = ptr.To(-1) }, nil},
		{"one decoder cannot serve both members", func(source *v1beta1.InferenceService) { source.Spec.Decoder.MinReplicas = ptr.To(1) }, nil},
		{"no accepted targets", func(source *v1beta1.InferenceService) { source.Status.Placement.Candidates = nil }, empty},
		{"zero counts on every member", func(source *v1beta1.InferenceService) {
			source.Status.Placement = componentStatusTargets(map[string]int32{"a": 0, "b": 0})
		}, empty},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := ratioSplitSource(2, ptr.To(4))
			source.Status.Placement = componentStatusTargets(map[string]int32{"a": 1, "b": 1})
			test.edit(source)
			if diff := cmp.Diff(test.want, componentFloorsFor(source, nil)); diff != "" {
				t.Errorf("component minimums (-want +got):\n%s", diff)
			}
		})
	}
}

// TestComponentMinimumsByMember checks both sources of replica counts and which components each placement mode divides.
func TestComponentMinimumsByMember(t *testing.T) {
	source := ratioSplitSource(2, ptr.To(4))
	source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}}
	source.Status.Placement = componentStatusTargets(map[string]int32{"a": 0, "b": 2, "c": 0, "d": 0})
	routerOnly := &v1beta1.InferenceService{}
	routerOnly.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(7)}}
	observations := map[string]plannedMemberObservation{
		"a": {Member: ratioSplitSource(0, ptr.To(1))}, "d": {Member: routerOnly}, "unplanned": {Member: source},
	}
	for _, test := range []struct {
		mode v1beta1.PlacementMode
		want map[string][]v1beta1.CandidateComponentFloor
	}{
		{v1beta1.PlacementModeSplit, map[string][]v1beta1.CandidateComponentFloor{
			"a": {{Component: v1beta1.EngineComponent}, {Component: v1beta1.DecoderComponent, Current: 1}, {Component: v1beta1.RouterComponent}},
			"b": {{Component: v1beta1.EngineComponent, Desired: 2}, {Component: v1beta1.DecoderComponent, Desired: 4}, {Component: v1beta1.RouterComponent, Desired: 2}},
			"d": {{Component: v1beta1.EngineComponent}, {Component: v1beta1.DecoderComponent}, {Component: v1beta1.RouterComponent, Current: 7}},
		}},
		{v1beta1.PlacementModeSplitByCapacity, map[string][]v1beta1.CandidateComponentFloor{
			"a": {{Component: v1beta1.EngineComponent}, {Component: v1beta1.DecoderComponent, Current: 1}},
			"b": {{Component: v1beta1.EngineComponent, Desired: 2}, {Component: v1beta1.DecoderComponent, Desired: 4}},
		}},
	} {
		t.Run(string(test.mode), func(t *testing.T) {
			source.Spec.Placement.Mode = test.mode
			if diff := cmp.Diff(test.want, componentFloorsFor(source, observations)); diff != "" {
				t.Errorf("component minimums (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("one decoder and router before the member appears", func(t *testing.T) {
		source := engineWeightToDefault(dividedRouterSource(1, nil))
		source.Spec.Engine = nil
		source.Spec.Decoder.MinReplicas = ptr.To(1)
		want := map[string][]v1beta1.CandidateComponentFloor{
			"member-a": {{Component: v1beta1.DecoderComponent, Desired: 1}, {Component: v1beta1.RouterComponent, Desired: 1}},
		}
		if diff := cmp.Diff(want, componentFloorsFor(plannedComponentSource(t, source), nil)); diff != "" {
			t.Errorf("component minimums (-want +got):\n%s", diff)
		}
	})
}

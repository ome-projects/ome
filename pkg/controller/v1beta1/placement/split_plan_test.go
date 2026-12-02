package placement

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	"sigs.k8s.io/ome/pkg/placement/plan"
)

func TestDesiredSplitPlanUsesMatchedSet(t *testing.T) {
	for _, tt := range []struct {
		name       string
		mutate     func(*v1beta1.InferenceService, []v1beta1.WorkloadCluster)
		want       map[string]int32
		unassigned int32
		invalid    bool
	}{
		{name: "equal exact floor", want: map[string]int32{"member-a": 6, "member-b": 6, "member-c": 6}},
		{name: "unready member retains share", mutate: func(_ *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster) {
			clusters[1].Status.Conditions[0].Status = "False"
		}, want: map[string]int32{"member-a": 6, "member-b": 6, "member-c": 6}},
		{name: "surplus admission cannot cover another share", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Status.Placement = &v1beta1.PlacementStatus{Candidates: []v1beta1.CandidatePlacement{{Cluster: "member-a", AdmittedReplicas: 12}, {Cluster: "member-b", AdmittedReplicas: 2}, {Cluster: "member-c", AdmittedReplicas: 6}}}
		}, want: map[string]int32{"member-a": 6, "member-b": 6, "member-c": 6}},
		{name: "lexical remainder and explicit zero", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.Split.Replicas = ptr.To(int32(2))
		}, want: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 0}},
		{name: "cap conflict rejects whole plan", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.Split.MaxPerCluster = engineCap(5)
		}, invalid: true},
		{name: "unresolved floor", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) { s.Spec.Placement.Split.Replicas = nil }, invalid: true},
		{name: "explicit engine floor", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.Split.Replicas = nil
			s.Spec.Engine.MinReplicas = ptr.To(2)
		}, want: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 0}},
		{name: "no matches leaves floor unassigned", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.ClusterAffinity = testAffinity("accelerator=gpu-b")
		}, want: map[string]int32{}, unassigned: 18},
		{name: "unidentified registration", mutate: func(_ *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster) { clusters[0].UID = "" }, invalid: true},
		{name: "capacity cannot fall back to equal", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
		}, invalid: true},
		{name: "weighted floor", mutate: func(s *v1beta1.InferenceService, _ []v1beta1.WorkloadCluster) {
			s.Spec.Placement.Split = nil
			s.Spec.Engine.MinReplicas = ptr.To(18)
			s.Spec.Placement.ClusterAffinity = nil
			for i, name := range []string{"member-a", "member-b", "member-c"} {
				s.Spec.Placement.ClusterAffinity = append(s.Spec.Placement.ClusterAffinity, v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To([]int32{3, 1, 2}[i])}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}})
			}
		}, want: map[string]int32{"member-a": 9, "member-b": 3, "member-c": 6}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCSplit("accelerator=gpu-a", 18)
			clusters := []v1beta1.WorkloadCluster{wc("member-c", true, map[string]string{"accelerator": "gpu-a"}), wc("member-a", true, map[string]string{"accelerator": "gpu-a"}), wc("member-b", true, map[string]string{"accelerator": "gpu-a"})}
			if tt.mutate != nil {
				tt.mutate(source, clusters)
			}
			before := source.DeepCopy()
			got, err := desiredSplitPlan(source, clusters, nil)
			if diff := cmp.Diff(tt.invalid, err != nil); diff != "" {
				t.Fatalf("%s\n%v", diff, err)
			}
			if tt.invalid {
				return
			}
			targets := map[string]int32{}
			for name, assignment := range got.Assignments {
				targets[name] = assignment.DesiredReplicas
			}
			if diff := cmp.Diff(tt.want, targets); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.unassigned, got.UnassignedReplicas); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatalf("mutated source:\n%s", diff)
			}
		})
	}
}

func TestDesiredCapacityPlan(t *testing.T) {
	for _, tt := range []struct {
		name       string
		weights    []int64
		want       map[string]int32
		unassigned int32
	}{
		{name: "proportional hardware", weights: []int64{8, 4, 0}, want: map[string]int32{"member-a": 8, "member-b": 4, "member-c": 0}},
		{name: "request exceeds hardware", weights: []int64{2, 1, 0}, want: map[string]int32{"member-a": 8, "member-b": 4, "member-c": 0}},
		{name: "all zero capacity", weights: []int64{0, 0, 0}, want: map[string]int32{"member-a": 0, "member-b": 0, "member-c": 0}, unassigned: 12},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCSplit("", 12)
			source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
			clusters := []v1beta1.WorkloadCluster{wc("member-a", true, nil), wc("member-b", false, nil), wc("member-c", true, nil)}
			samples := map[string]capacity.Sample{}
			for i, c := range clusters {
				samples[c.Name] = plannedCapacitySample(c, tt.weights[i])
			}
			got, err := desiredSplitPlan(source, clusters, samples)
			if err != nil {
				t.Fatal(err)
			}
			targets := map[string]int32{}
			for name, a := range got.Assignments {
				targets[name] = a.DesiredReplicas
			}
			if diff := cmp.Diff(tt.want, targets); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.unassigned, got.UnassignedReplicas); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestDesiredPlanRetainsTransitionAccounting(t *testing.T) {
	for _, tt := range []struct {
		name          string
		replace       bool
		foreignSource bool
	}{
		{name: "retarget retains original and current floors"},
		{name: "replacement registration cannot inherit allocation", replace: true},
		{name: "source recreation cannot inherit allocation", foreignSource: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCSplit("accelerator=gpu-a", 6)
			source.Status.Placement = &v1beta1.PlacementStatus{
				Plan: &v1beta1.PlacementPlanStatus{SourceUID: source.UID, OriginalUnassignedReplicas: 2},
				Candidates: []v1beta1.CandidatePlacement{
					{Cluster: "member-a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "member-a-uid", OriginalReplicas: 5, CurrentReplicas: 7, DesiredReplicas: 7}},
					{Cluster: "member-z", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "member-z-uid", OriginalReplicas: 2, CurrentReplicas: 2, DesiredReplicas: 2}},
				},
			}
			clusters := []v1beta1.WorkloadCluster{wc("member-a", true, map[string]string{"accelerator": "gpu-a"}), wc("member-b", false, map[string]string{"accelerator": "gpu-a"})}
			if tt.replace {
				clusters[0].UID = "replacement"
			}
			if tt.foreignSource {
				source.UID = "replacement"
			}
			got, err := desiredSplitPlan(source, clusters, nil)
			if diff := cmp.Diff(tt.replace || tt.foreignSource, err != nil); diff != "" {
				t.Fatalf("%s\n%v", diff, err)
			}
			if err != nil {
				return
			}
			want := map[string][3]int32{"member-a": {5, 7, 3}, "member-b": {0, 0, 3}, "member-z": {2, 2, 0}}
			floors := map[string][3]int32{}
			for name, a := range got.Assignments {
				floors[name] = [3]int32{a.OriginalReplicas, a.CurrentReplicas, a.DesiredReplicas}
			}
			if diff := cmp.Diff(want, floors); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(int32(2), got.OriginalUnassignedReplicas); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestDesiredCapacityPlanDigest(t *testing.T) {
	for _, tt := range []struct {
		name      string
		edit      func(*capacity.Sample)
		unchanged bool
	}{
		{name: "heartbeat refresh preserves desired intent", edit: func(sample *capacity.Sample) {
			for i := range sample.Pools {
				sample.Pools[i].ObservedAt = metav1.NewTime(time.Unix(200, 0))
				sample.Pools[i].ReportResourceVersion = "2"
			}
		}, unchanged: true},
		{name: "pool ordering preserves desired intent", edit: func(sample *capacity.Sample) {
			slices.Reverse(sample.Pools)
		}, unchanged: true},
		{name: "hardware changes invalidate desired intent", edit: func(sample *capacity.Sample) { sample.Pools[0].Allocatable++ }},
		{name: "flavor identity changes invalidate desired intent", edit: func(sample *capacity.Sample) { sample.Pools[0].Attribution.FlavorUID = "replacement" }},
		{name: "demand changes invalidate desired intent", edit: func(sample *capacity.Sample) {
			sample.DemandFingerprint = strings.Repeat("c", 64)
			sample.DemandContract.Fingerprint = sample.DemandFingerprint
		}},
		{name: "member rendering changes invalidate desired intent", edit: func(sample *capacity.Sample) {
			sample.DemandContract.Components[0].RenderingHash = strings.Repeat("c", 64)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCSplit("", 3)
			source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
			cluster := wc("member-a", true, nil)
			sample := plannedCapacitySample(cluster, 8)
			sample.Pools = nil
			for _, pool := range [][2]string{{"example.com/accelerator-b", "b"}, {"example.com/accelerator-a", "b"}, {"example.com/accelerator-a", "a"}} {
				sample.Pools = append(sample.Pools, capacity.Evidence{
					ResourceName: pool[0], ResourceFlavor: pool[1], Demand: 2, Allocatable: 16,
					ReportUID: "report", ReportResourceVersion: "1", ObservedAt: metav1.NewTime(time.Unix(100, 0)),
					Attribution: v1beta1.AcceleratorCapacityAttribution{FlavorUID: "flavor", NodeLabels: map[string]string{"zone": "a"}, FlavorSetHash: "set", Complete: true},
				})
			}
			before, err := desiredSplitPlan(source, []v1beta1.WorkloadCluster{cluster}, map[string]capacity.Sample{cluster.Name: sample})
			if err != nil {
				t.Fatal(err)
			}
			tt.edit(&sample)
			after, err := desiredSplitPlan(source, []v1beta1.WorkloadCluster{cluster}, map[string]capacity.Sample{cluster.Name: sample})
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.unchanged, before.InputDigest == after.InputDigest); diff != "" {
				t.Errorf("intent changed (-want +got):\n%s", diff)
			}
			evidence := after.Assignments[cluster.Name].Capacity
			pools := make([][2]string, 0, len(evidence.Pools))
			for _, pool := range evidence.Pools {
				pools = append(pools, [2]string{pool.ResourceName, pool.ResourceFlavor})
			}
			want := [][2]string{{"example.com/accelerator-a", "a"}, {"example.com/accelerator-a", "b"}, {"example.com/accelerator-b", "b"}}
			if diff := cmp.Diff(want, pools); diff != "" {
				t.Error(diff)
			}
			evidence.Pools[0].Attribution.NodeLabels["zone"] = "changed"
			for _, pool := range sample.Pools {
				if diff := cmp.Diff("a", pool.Attribution.NodeLabels["zone"]); diff != "" {
					t.Errorf("plan mutated sample:\n%s", diff)
				}
			}
		})
	}
}

func TestCapacityPlanRejectsUnboundDemand(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*capacity.Sample)
	}{
		{name: "missing contract", edit: func(s *capacity.Sample) { s.DemandContract = nil }},
		{name: "different demand fingerprint", edit: func(s *capacity.Sample) { s.DemandContract.Fingerprint = strings.Repeat("c", 64) }},
		{name: "missing engine", edit: func(s *capacity.Sample) { s.DemandContract.Components = nil }},
		{name: "undeclared decoder", edit: func(s *capacity.Sample) { s.DemandContract.Components[0].Component = v1beta1.DecoderComponent }},
		{name: "missing pool evidence", edit: func(s *capacity.Sample) { s.Pools = nil }},
		{name: "weight inconsistent with hardware", edit: func(s *capacity.Sample) { s.Weight++ }},
		{name: "different registration", edit: func(s *capacity.Sample) { s.ClusterUID = "replacement" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCSplit("", 3)
			source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
			cluster := wc("member-a", true, nil)
			sample := plannedCapacitySample(cluster, 4)
			tt.edit(&sample)
			before := source.DeepCopy()
			got, err := desiredSplitPlan(source, []v1beta1.WorkloadCluster{cluster}, map[string]capacity.Sample{cluster.Name: sample})
			if err == nil || !strings.Contains(err.Error(), "CapacityUnknown") {
				t.Fatalf("expected capacity hold: %v", err)
			}
			if diff := cmp.Diff(plan.Proposal{}, got); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestCapacityPlanRetainsOutgoingContract(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSplitByCapacity, v1beta1.PlacementModeSplit} {
		t.Run(string(mode), func(t *testing.T) {
			source := plannedTestSource()
			source.Spec.Placement.Mode = mode
			outgoing := source.Status.Placement.Candidates[0].Allocation
			oldSample := plannedCapacitySample(*plannedTestRegistration(), 4)
			oldSample.DemandContract.Components = append(oldSample.DemandContract.Components, v1beta1.PlacementComponentDemand{Component: v1beta1.DecoderComponent, RenderingHash: strings.Repeat("c", 64)})
			var err error
			outgoing.Capacity, err = recordedCapacitySample(oldSample)
			if err != nil {
				t.Fatal(err)
			}
			cluster := wc("member-b", true, nil)
			sample := plannedCapacitySample(cluster, 8)
			before := source.DeepCopy()
			got, err := desiredSplitPlan(source, []v1beta1.WorkloadCluster{cluster}, map[string]capacity.Sample{cluster.Name: sample})
			if err != nil {
				t.Fatal(err)
			}
			retained := got.Assignments["member-a"]
			want := outgoing.DeepCopy()
			want.DesiredReplicas = 0
			if mode == v1beta1.PlacementModeSplit {
				want.Capacity = nil
			}
			if diff := cmp.Diff(*want, retained); diff != "" {
				t.Fatal(diff)
			}
			if mode == v1beta1.PlacementModeSplitByCapacity {
				if diff := cmp.Diff(sample.DemandContract, got.Assignments["member-b"].Capacity.DemandContract); diff != "" {
					t.Fatal(diff)
				}
				got.Assignments["member-b"].Capacity.DemandContract.Components[0].RenderingHash = "changed"
				retained.Capacity.DemandContract.Components[0].RenderingHash = "changed"
				if diff := cmp.Diff(plannedCapacitySample(cluster, 8), sample); diff != "" {
					t.Fatalf("sample aliased: %s", diff)
				}
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatalf("source aliased: %s", diff)
			}
		})
	}
}

func TestComponentMatchesArePersisted(t *testing.T) {
	twoToOne := map[string]int32{"member-a": 2, "member-b": 1}
	perComponent, err := desiredSplitPlan(componentSplitSource(4, 12, twoToOne, map[string]int32{"member-a": 1, "member-b": 3}), twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []v1beta1.ComponentAffinityMatch{{Component: v1beta1.DecoderComponent, Weight: ptr.To[int64](3), MinWeight: ptr.To[int64](3), MaxWeight: ptr.To[int64](1)}}
	if diff := cmp.Diff(want, perComponent.Assignments["member-b"].ComponentMatches); diff != "" {
		t.Errorf("member-b component matches (-want +got):\n%s", diff)
	}

	proposal, err := desiredSplitPlan(ratioSplitSource(4, ptr.To(12)), twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, assignment := range proposal.Assignments {
		if assignment.ComponentMatches != nil {
			t.Errorf("%s: a plan without weights records component matches %v", name, assignment.ComponentMatches)
		}
	}
}

func TestDecoderWeightsChangeTheAcceptedPlan(t *testing.T) {
	twoToOne := map[string]int32{"member-a": 2, "member-b": 1}
	digest := func(decoder map[string]int32) string {
		proposal, err := desiredSplitPlan(componentSplitSource(4, 12, twoToOne, decoder), twoMembers(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return proposal.InputDigest
	}
	even := digest(map[string]int32{"member-a": 1, "member-b": 1})
	if even != digest(map[string]int32{"member-a": 1, "member-b": 1}) {
		t.Error("the same decoder weights produced different plans")
	}
	if even == digest(map[string]int32{"member-a": 2, "member-b": 1}) {
		t.Error("new decoder weights kept the accepted plan")
	}
}

// memberBands plans the source over both members and returns each member's
// [min, max] for every component, as setPlannedReplicas writes them.
func memberBands(t *testing.T, source *v1beta1.InferenceService) map[string]map[v1beta1.ComponentType][2]int {
	t.Helper()
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	candidates := settledCandidates(proposal.Assignments)
	out := map[string]map[v1beta1.ComponentType][2]int{}
	for _, candidate := range candidates {
		bounds, err := splitPlannedBounds(source, candidates, candidate, nil)
		if err != nil {
			t.Fatal(err)
		}
		member := source.DeepCopy()
		setPlannedReplicas(member, bounds)
		out[candidate.Cluster] = map[v1beta1.ComponentType][2]int{
			v1beta1.EngineComponent:  {*member.Spec.Engine.MinReplicas, member.Spec.Engine.MaxReplicas},
			v1beta1.DecoderComponent: {*member.Spec.Decoder.MinReplicas, member.Spec.Decoder.MaxReplicas},
			v1beta1.RouterComponent:  {*member.Spec.Router.MinReplicas, member.Spec.Router.MaxReplicas},
		}
	}
	return out
}

func TestSplitMaxPerClusterCapsEachComponent(t *testing.T) {
	// An unweighted source: engines 2 and 2, decoders 6 and 6, routers 2 and 1.
	type band = map[v1beta1.ComponentType][2]int
	e, d, r := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	for _, tt := range []struct {
		name  string
		split *v1beta1.SplitSpec
		want  map[string]band
	}{
		{
			name:  "without a cap every component is fixed at its share",
			split: nil,
			want:  map[string]band{"member-a": {e: {2, 2}, d: {6, 6}, r: {2, 2}}, "member-b": {e: {2, 2}, d: {6, 6}, r: {1, 1}}},
		},
		{
			name:  "an engine key scales the other caps",
			split: &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](3)}},
			want:  map[string]band{"member-a": {e: {2, 3}, d: {6, 9}, r: {2, 3}}, "member-b": {e: {2, 3}, d: {6, 9}, r: {1, 3}}},
		},
		{
			name:  "a router key replaces the scaled router cap",
			split: &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](3), Router: ptr.To[int32](8)}},
			want:  map[string]band{"member-a": {e: {2, 3}, d: {6, 9}, r: {2, 8}}, "member-b": {e: {2, 3}, d: {6, 9}, r: {1, 8}}},
		},
		{
			name:  "a router key alone leaves the engine and decoder fixed",
			split: &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Router: ptr.To[int32](8)}},
			want:  map[string]band{"member-a": {e: {2, 2}, d: {6, 6}, r: {2, 8}}, "member-b": {e: {2, 2}, d: {6, 6}, r: {1, 8}}},
		},
		{
			name:  "default caps every component the map does not name, without scaling",
			split: &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Default: ptr.To[int32](10), Router: ptr.To[int32](4)}},
			want:  map[string]band{"member-a": {e: {2, 10}, d: {6, 10}, r: {2, 4}}, "member-b": {e: {2, 10}, d: {6, 10}, r: {1, 4}}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := withoutWeights(dividedRouterSource(3, nil))
			source.Spec.Placement.Split = tt.split
			if diff := cmp.Diff(tt.want, memberBands(t, source)); diff != "" {
				t.Errorf("member bands (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSplitMaxPerClusterHoldsAShareAboveItsCap(t *testing.T) {
	for _, tt := range []struct {
		name     string
		ceilings v1beta1.SplitCeilings
		wantErr  string
	}{
		{name: "router", ceilings: v1beta1.SplitCeilings{Router: ptr.To[int32](1)}, wantErr: `router share 2 on cluster "member-a" exceeds its ceiling of 1 replicas from split.maxPerCluster`},
		{name: "decoder that follows the engine shares", ceilings: v1beta1.SplitCeilings{Decoder: ptr.To[int32](5)}, wantErr: `decoder share 6 on cluster "member-a" exceeds its ceiling of 5 replicas from split.maxPerCluster`},
		{name: "engine, from default", ceilings: v1beta1.SplitCeilings{Default: ptr.To[int32](1)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := withoutWeights(dividedRouterSource(3, nil))
			source.Spec.Placement.Split = &v1beta1.SplitSpec{MaxPerCluster: &tt.ceilings}
			_, err := desiredSplitPlan(source, twoMembers(), nil)
			if err == nil {
				t.Fatal("the plan was accepted")
			}
			var limit *allocation.TargetLimitError
			if tt.wantErr == "" && !errors.As(err, &limit) {
				t.Fatalf("want the engine cap to hold the plan, got %v", err)
			}
			if tt.wantErr != "" && !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantErr)
			}
		})
	}
}

// requireMinWeightEqualsWeight checks that every assignment and component
// match carries MinWeight equal to Weight.
func requireMinWeightEqualsWeight(t *testing.T, assignments map[string]v1beta1.CandidateAllocationStatus) {
	t.Helper()
	for name, a := range assignments {
		if a.Weight == nil || a.MinWeight == nil || *a.MinWeight != *a.Weight {
			t.Fatalf("%s: weight %v, minWeight %v, want equal and set", name, a.Weight, a.MinWeight)
		}
		for _, m := range a.ComponentMatches {
			if m.Weight == nil || m.MinWeight == nil || *m.MinWeight != *m.Weight {
				t.Fatalf("%s %s: weight %v, minWeight %v, want equal and set", name, m.Component, m.Weight, m.MinWeight)
			}
		}
	}
}

func TestDesiredSplitPlanWritesMinWeightInBothForms(t *testing.T) {
	integer := componentSplitSource(4, 12, map[string]int32{"member-a": 2, "member-b": 1}, map[string]int32{"member-a": 1, "member-b": 3})
	ratios := ratioPlanSource(
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 3), "member-b": ratio(1, 1)},
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(1, 2), "member-b": ratio(1, 1)},
	)
	for name, source := range map[string]*v1beta1.InferenceService{"integer": integer, "ratio": ratios} {
		proposal, err := desiredSplitPlan(source, twoMembers(), nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if a := proposal.Assignments["member-a"]; len(a.ComponentMatches) == 0 {
			t.Fatalf("%s: no component matches recorded", name)
		}
		requireMinWeightEqualsWeight(t, proposal.Assignments)
	}
}

// TestDesiredSplitPlanRecomputesStoredMinWeight reloads a stored plan whose
// MinWeight disagrees with the terms; the proposal carries the terms' weight.
func TestDesiredSplitPlanRecomputesStoredMinWeight(t *testing.T) {
	source := componentSplitSource(4, 12, map[string]int32{"member-a": 2, "member-b": 1}, map[string]int32{"member-a": 1, "member-b": 3})
	first, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{SourceUID: source.UID}}
	for _, name := range []string{"member-a", "member-b"} {
		stored := first.Assignments[name]
		stored.MinWeight = ptr.To(int64(99))
		for i := range stored.ComponentMatches {
			stored.ComponentMatches[i].MinWeight = ptr.To(int64(99))
		}
		source.Status.Placement.Candidates = append(source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: &stored})
	}
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	requireMinWeightEqualsWeight(t, proposal.Assignments)
}

// TestSplitInputDigestExcludesMinWeight checks the exact input digest of
// unweighted and weighted sources. Their identity must not change: a different
// digest re-plans every stored service on upgrade.
func TestSplitInputDigestExcludesMinWeight(t *testing.T) {
	engineRatios := ratioSplitSource(4, nil)
	engineRatios.Spec.Decoder = nil
	engineRatios.Spec.Engine.MaxReplicas = 12
	engineRatios.Spec.Placement.ClusterAffinity = weightedTermsOn(map[string]v1beta1.ClusterAffinityWeights{
		"member-a": {Engine: ratio(2, 3)}, "member-b": {Engine: ratio(1, 1)},
	})
	componentRatios := ratioSplitSource(4, ptr.To(12))
	componentRatios.Spec.Engine.MaxReplicas, componentRatios.Spec.Decoder.MaxReplicas = 12, 24
	componentRatios.Spec.Placement.ClusterAffinity = weightedTermsOn(map[string]v1beta1.ClusterAffinityWeights{
		"member-a": {Default: ratio(2, 1), Decoder: ratio(1, 2)}, "member-b": {Default: ratio(1, 1), Decoder: ratio(3, 1)},
	})
	for name, tt := range map[string]struct {
		source *v1beta1.InferenceService
		want   string
	}{
		"no weights":                 {srcISVCSplit("accelerator=gpu-a", 6), "579355844133b8e6a0383138cb6cec3894ce7a5560991e7357175c69446150f0"},
		"engine ratios":              {engineRatios, "e5da61127f2d9487bd6f73c9ad1b0ce8c42e35bfbd07e20366c18eca9e18fcc2"},
		"default and decoder ratios": {componentRatios, "eea2b71730bd8a610f36f58386983997adc45d3eed7814b5f984a7b8bb7a15d0"},
	} {
		proposal, err := desiredSplitPlan(tt.source, twoMembers(), nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		requireMinWeightEqualsWeight(t, proposal.Assignments)
		if proposal.InputDigest != tt.want {
			t.Fatalf("%s: input digest %s, want %s", name, proposal.InputDigest, tt.want)
		}
	}
}

func TestDesiredSplitPlanRecordsMaxWeight(t *testing.T) {
	source := ratioPlanSource(
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 3), "member-b": ratio(1, 1)},
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(1, 2), "member-b": ratio(1, 1)},
	)
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	type got struct {
		Weight, MaxWeight int64
		Desired           int32
		Decoder           [2]int64
	}
	out := map[string]got{}
	for name, a := range proposal.Assignments {
		g := got{Weight: *a.Weight, MaxWeight: *a.MaxWeight, Desired: a.DesiredReplicas}
		for _, m := range a.ComponentMatches {
			if m.Component == v1beta1.DecoderComponent {
				g.Decoder = [2]int64{*m.Weight, *m.MaxWeight}
			}
		}
		out[name] = g
	}
	want := map[string]got{
		"member-a": {Weight: 2, MaxWeight: 3, Desired: 8, Decoder: [2]int64{1, 2}},
		"member-b": {Weight: 1, MaxWeight: 1, Desired: 4, Decoder: [2]int64{1, 1}},
	}
	if diff := cmp.Diff(want, out); diff != "" {
		t.Fatalf("plan mismatch (-want +got):\n%s", diff)
	}
}

// A plain key without max records a max ratio of 1, as its alias does.
func TestDesiredSplitPlanPlainKeysRecordMaxWeight(t *testing.T) {
	source := componentSplitSource(12, 12, map[string]int32{"member-a": 2, "member-b": 1}, map[string]int32{"member-a": 1, "member-b": 1})
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(proposal.Assignments) != 2 {
		t.Fatalf("want two assignments, got %d", len(proposal.Assignments))
	}
	want := map[string][3]int64{"member-a": {2, 1, 8}, "member-b": {1, 1, 4}}
	for name, a := range proposal.Assignments {
		if a.MaxWeight == nil {
			t.Fatalf("%s: MaxWeight is nil, want 1", name)
		}
		if got := [3]int64{*a.Weight, *a.MaxWeight, int64(a.DesiredReplicas)}; got != want[name] {
			t.Errorf("%s: weight, max weight and desired = %v, want %v", name, got, want[name])
		}
		if len(a.ComponentMatches) == 0 {
			t.Errorf("%s: want component matches", name)
		}
		for _, m := range a.ComponentMatches {
			if m.MaxWeight == nil || *m.MaxWeight != 1 {
				t.Errorf("%s/%s: component MaxWeight = %v, want 1", name, m.Component, m.MaxWeight)
			}
		}
	}
}

// An unweighted source records no max ratio and no component matches.
func TestDesiredSplitPlanUnweightedHasNoMaxWeight(t *testing.T) {
	proposal, err := desiredSplitPlan(srcISVCSplit("accelerator=gpu-a", 6), twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, a := range proposal.Assignments {
		if a.MaxWeight != nil || a.ComponentMatches != nil {
			t.Errorf("%s: MaxWeight = %v, component matches = %v; want neither", name, a.MaxWeight, a.ComponentMatches)
		}
	}
}

func TestDesiredSplitPlanDigestCoversMaxRatio(t *testing.T) {
	digest := func(maxA int32) string {
		source := ratioPlanSource(map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, maxA), "member-b": ratio(1, 1)}, nil)
		proposal, err := desiredSplitPlan(source, twoMembers(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return proposal.InputDigest
	}
	if digest(3) == digest(4) {
		t.Fatal("changing only a maximum ratio left the plan digest unchanged")
	}
}

// decoderOnlyRatioSource is a ratio-form Split source with only a decoder, of
// 6 minimum and 24 maximum replicas, divided 2 to 1 by decoder ratios.
func decoderOnlyRatioSource() *v1beta1.InferenceService {
	source := ratioSplitSource(0, ptr.To(6))
	source.Spec.Engine = nil
	source.Spec.Decoder.MaxReplicas = 24
	source.Spec.Placement.ClusterAffinity = ratioTerms(nil,
		map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 2), "member-b": ratio(1, 1)})
	return source
}

func TestDesiredSplitPlanDecoderOnlyRatioForm(t *testing.T) {
	source := decoderOnlyRatioSource()
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int32{}
	for name, a := range proposal.Assignments {
		got[name] = a.DesiredReplicas
	}
	if diff := cmp.Diff(map[string]int32{"member-a": 4, "member-b": 2}, got); diff != "" {
		t.Fatalf("decoder shares mismatch (-want +got):\n%s", diff)
	}
	checkBounds(t, map[string]bounds{
		"member-a": {v1beta1.DecoderComponent: {4, 16}},
		"member-b": {v1beta1.DecoderComponent: {2, 8}},
	}, boundsOf(t, source, settledOn(t, source, twoMembers()), "member-a", "member-b"))
}

func TestDesiredSplitPlanRatioFormNamesThePrimaryMinimum(t *testing.T) {
	source := decoderOnlyRatioSource()
	source.Spec.Decoder.MinReplicas = nil
	_, err := desiredSplitPlan(source, twoMembers(), nil)
	if err == nil {
		t.Fatal("want ReplicaCountUnresolved for a decoder without minReplicas")
	}
	if msg := err.Error(); !strings.Contains(msg, "ReplicaCountUnresolved") || !strings.Contains(msg, "decoder.minReplicas") || strings.Contains(msg, "split.replicas") {
		t.Fatalf("error = %q, want ReplicaCountUnresolved naming decoder.minReplicas and not split.replicas", msg)
	}
}

func TestDesiredSplitPlanReloadClearsMaxWeight(t *testing.T) {
	source := ratioPlanSource(map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 3), "member-b": ratio(1, 1)}, nil)
	source.UID = "uid-1"
	source.Status.Placement = &v1beta1.PlacementStatus{
		Plan: &v1beta1.PlacementPlanStatus{SourceUID: source.UID},
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "member-gone", Allocation: &v1beta1.CandidateAllocationStatus{
			DesiredReplicas: 3, Weight: ptr.To[int64](5), MaxWeight: ptr.To[int64](7),
		}}},
	}
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		t.Fatal(err)
	}
	gone, ok := proposal.Assignments["member-gone"]
	if !ok {
		t.Fatal("want the stored allocation retained")
	}
	if gone.MaxWeight != nil {
		t.Fatalf("stored MaxWeight = %d, want nil after reload", *gone.MaxWeight)
	}
}

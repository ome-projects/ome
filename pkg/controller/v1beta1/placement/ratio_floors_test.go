package placement

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestSplitMemberFloorsFollowTheRatio(t *testing.T) {
	type member struct{ Engine, Decoder int32 }
	for _, tt := range []struct {
		name    string
		source  func() *v1beta1.InferenceService
		want    map[string]member
		wantErr string
	}{
		{name: "equal weights split both components", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, ptr.To(40)) },
			want: map[string]member{"member-a": {30, 20}, "member-b": {30, 20}}},
		{name: "weighted shares keep the decoder sum exact", source: func() *v1beta1.InferenceService {
			source := ratioSplitSource(60, ptr.To(40))
			source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
			return source
		}, want: map[string]member{"member-a": {40, 27}, "member-b": {20, 13}}},
		{name: "zero decoder minimum places no decoder", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, ptr.To(0)) },
			want: map[string]member{"member-a": {30, 0}, "member-b": {30, 0}}},
		{name: "undeclared decoder minimum pairs one decoder per engine", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, nil) },
			want: map[string]member{"member-a": {30, 30}, "member-b": {30, 30}}},
		{name: "split replicas size the fleet in the declared ratio", source: func() *v1beta1.InferenceService {
			source := ratioSplitSource(60, ptr.To(40))
			source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](30)}
			return source
		}, want: map[string]member{"member-a": {15, 10}, "member-b": {15, 10}}},
		{name: "split replicas without an engine minimum keep the declared decoder minimum", source: func() *v1beta1.InferenceService {
			source := ratioSplitSource(60, ptr.To(40))
			source.Spec.Engine.MinReplicas = nil
			source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](30)}
			return source
		}, want: map[string]member{"member-a": {15, 20}, "member-b": {15, 20}}},
		{name: "decoder minimum below the positive share count holds the plan", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, ptr.To(1)) },
			wantErr: "decoder minimum 1 cannot give each of the 2 homes with a positive engine share at least one replica"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := tt.source()
			clusters := []v1beta1.WorkloadCluster{wc("member-a", true, map[string]string{"accelerator": "gpu-a"}), wc("member-b", true, map[string]string{"accelerator": "gpu-a"})}
			proposal, err := desiredSplitPlan(source, clusters, nil)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			candidates := settledCandidates(proposal.Assignments)
			got := map[string]member{}
			for _, candidate := range candidates {
				floors, err := memberMinimumsFor(source, candidates, candidate, nil)
				if err != nil {
					t.Fatalf("%s: %v", candidate.Cluster, err)
				}
				var h member
				for _, floor := range floors {
					switch floor.Component {
					case v1beta1.EngineComponent:
						h.Engine = floor.Replicas
					case v1beta1.DecoderComponent:
						h.Decoder = floor.Replicas
					default:
						t.Fatalf("%s: unexpected %s floor", candidate.Cluster, floor.Component)
					}
				}
				got[candidate.Cluster] = h
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestSplitMemberFloorsFollowCurrentShares(t *testing.T) {
	for _, tt := range []struct {
		name    string
		source  func() *v1beta1.InferenceService
		current map[string]int32
		want    map[string]int32
		// desired and the weights describe the plan; unset, every member is
		// still moving and the decoder follows the engines. held is the
		// decoder minimum each member copy holds; a member it omits has none.
		desired               map[string]int32
		weight, decoderWeight map[string]int64
		held                  map[string]int32
	}{
		// A growing member and an outgoing member: the decoder follows each member's
		// current engine target, not the plan it is moving toward.
		{name: "move within the fleet floor", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, ptr.To(40)) },
			current: map[string]int32{"member-a": 45, "member-b": 15}, want: map[string]int32{"member-a": 30, "member-b": 10}},
		{name: "surge above the fleet floor keeps the ratio", source: func() *v1beta1.InferenceService { return ratioSplitSource(60, ptr.To(40)) },
			current: map[string]int32{"member-a": 60, "member-b": 30}, want: map[string]int32{"member-a": 40, "member-b": 20}},
		{name: "paired decoders follow every engine", source: func() *v1beta1.InferenceService {
			source := ratioSplitSource(2, nil)
			source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
			return source
		}, current: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}, want: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}},
		// member-b's engine target falls by one while member-a and member-c keep
		// theirs, each holding 1 decoder. Until it lands, the engines in flight
		// carry one decoder more than the minimum: 4 rather than 3, split 2/1/1
		// by the engine targets. member-a already runs its final engine target
		// and has its final decoder, so it does not start a second one.
		{name: "members at their target start no decoder while another shrinks", source: func() *v1beta1.InferenceService { return ratioSplitSource(5, ptr.To(3)) },
			current: map[string]int32{"member-a": 2, "member-b": 2, "member-c": 2}, desired: map[string]int32{"member-a": 2, "member-b": 1, "member-c": 2},
			weight: map[string]int64{"member-a": 2, "member-b": 1, "member-c": 2}, held: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1},
			want: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}},
		// The same with equal decoder weights: 7 decoders in flight split 3/2/2,
		// and each member holds 2 of the minimum of 6.
		{name: "members at their target start no weighted decoder while another shrinks", source: func() *v1beta1.InferenceService { return ratioSplitSource(11, ptr.To(6)) },
			current: map[string]int32{"member-a": 4, "member-b": 4, "member-c": 4}, desired: map[string]int32{"member-a": 4, "member-b": 3, "member-c": 4},
			weight: map[string]int64{"member-a": 4, "member-b": 3, "member-c": 4}, decoderWeight: map[string]int64{"member-a": 1, "member-b": 1, "member-c": 1},
			held: map[string]int32{"member-a": 2, "member-b": 2, "member-c": 2}, want: map[string]int32{"member-a": 2, "member-b": 2, "member-c": 2}},
		// member-c joins while member-b shrinks. Until member-c has engines, the
		// 8 decoders stay on member-a and member-b, 4 each. member-a is at its
		// engine target and will end with 2 decoders, but it keeps 4 until the
		// move gets there: no extra engines are in flight yet.
		{name: "member at its target keeps its decoders while another joins", source: func() *v1beta1.InferenceService { return ratioSplitSource(12, ptr.To(8)) },
			current: map[string]int32{"member-a": 6, "member-b": 6, "member-c": 0}, desired: map[string]int32{"member-a": 6, "member-b": 3, "member-c": 3},
			weight: map[string]int64{"member-a": 2, "member-b": 1, "member-c": 1}, decoderWeight: map[string]int64{"member-a": 1, "member-b": 1, "member-c": 2},
			held: map[string]int32{"member-a": 4, "member-b": 4}, want: map[string]int32{"member-a": 4, "member-b": 4, "member-c": 0}},
		// member-c has reached its 3 engines while member-b still runs 6, so 15
		// engines carry 10 decoders, split 3/2/5. member-c, whose copy holds no
		// decoder yet, takes its final 4 and does not start a fifth. member-a
		// keeps 3 of the 4 it holds.
		{name: "joiner at its target starts no decoder while another shrinks", source: func() *v1beta1.InferenceService { return ratioSplitSource(12, ptr.To(8)) },
			current: map[string]int32{"member-a": 6, "member-b": 6, "member-c": 3}, desired: map[string]int32{"member-a": 6, "member-b": 3, "member-c": 3},
			weight: map[string]int64{"member-a": 2, "member-b": 1, "member-c": 1}, decoderWeight: map[string]int64{"member-a": 1, "member-b": 1, "member-c": 2},
			held: map[string]int32{"member-a": 4, "member-b": 4}, want: map[string]int32{"member-a": 3, "member-b": 2, "member-c": 4}},
		// Both members shrink from 18 engines to 6 and keep the 4 decoders each
		// holds: the change lowers the engine minimum from 36 to 12 and leaves
		// the decoder minimum at 8. Until the engines fall, the 36 in flight
		// would carry 24 decoders at the new ratio. Neither member starts a
		// decoder that the move then removes.
		{name: "shrinking members start no decoder when the ratio changes", source: func() *v1beta1.InferenceService { return ratioSplitSource(12, ptr.To(8)) },
			current: map[string]int32{"member-a": 18, "member-b": 18}, desired: map[string]int32{"member-a": 6, "member-b": 6},
			held: map[string]int32{"member-a": 4, "member-b": 4}, want: map[string]int32{"member-a": 4, "member-b": 4}},
		// The same shrink with the decoder minimum lowered alongside: each member
		// holds 12 decoders for its 18 engines and keeps them until its engines
		// fall.
		{name: "shrinking members keep their decoders while the engines fall", source: func() *v1beta1.InferenceService { return ratioSplitSource(12, ptr.To(8)) },
			current: map[string]int32{"member-a": 18, "member-b": 18}, desired: map[string]int32{"member-a": 6, "member-b": 6},
			held: map[string]int32{"member-a": 12, "member-b": 12}, want: map[string]int32{"member-a": 12, "member-b": 12}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := tt.source()
			var candidates []v1beta1.CandidatePlacement
			for _, name := range []string{"member-a", "member-b", "member-c"} {
				if current, ok := tt.current[name]; ok {
					allocation := &v1beta1.CandidateAllocationStatus{ClusterUID: types.UID(name + "-uid"), CurrentReplicas: current, DesiredReplicas: tt.desired[name]}
					if weight, ok := tt.weight[name]; ok {
						allocation.Weight = ptr.To(weight)
					}
					if weight, ok := tt.decoderWeight[name]; ok {
						allocation.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: v1beta1.DecoderComponent, Weight: ptr.To(weight)}}
					}
					candidates = append(candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: allocation})
				}
			}
			for _, candidate := range candidates {
				var held map[v1beta1.ComponentType]int32
				if tt.held != nil {
					held = map[v1beta1.ComponentType]int32{}
					if decoders, ok := tt.held[candidate.Cluster]; ok {
						held[v1beta1.DecoderComponent] = decoders
					}
				}
				floors, err := memberMinimumsFor(source, candidates, candidate, held)
				if err != nil {
					t.Fatal(err)
				}
				for _, floor := range floors {
					if floor.Component == v1beta1.DecoderComponent {
						if diff := cmp.Diff(tt.want[candidate.Cluster], floor.Replicas); diff != "" {
							t.Fatalf("%s decoder floor (-want +got):\n%s", candidate.Cluster, diff)
						}
					}
				}
			}
		})
	}
}

func TestSplitPlannedBoundsScaleTheCeiling(t *testing.T) {
	for _, tt := range []struct {
		name    string
		ceiling int32
		want    map[v1beta1.ComponentType]plannedBound
	}{
		{name: "pinned without a ceiling", want: map[v1beta1.ComponentType]plannedBound{v1beta1.EngineComponent: {Floor: 30}, v1beta1.DecoderComponent: {Floor: 20}}},
		{name: "ceiling follows the ratio", ceiling: 50, want: map[v1beta1.ComponentType]plannedBound{v1beta1.EngineComponent: {Floor: 30, Ceiling: 50}, v1beta1.DecoderComponent: {Floor: 20, Ceiling: 34}}},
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
			got, err := splitPlannedBounds(source, candidates, candidates[0], nil)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
			member := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
				Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MaxReplicas: 9}},
				Decoder: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MaxReplicas: 9}},
				Router:  &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 7}},
			}}
			router := member.Spec.Router.DeepCopy()
			setPlannedReplicas(member, got)
			engineMax, decoderMax := 30, 20
			if tt.ceiling > 0 {
				engineMax, decoderMax = 50, 34
			}
			if diff := cmp.Diff(v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(30), MaxReplicas: engineMax}, member.Spec.Engine.ComponentExtensionSpec); diff != "" {
				t.Errorf("engine bounds (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(20), MaxReplicas: decoderMax}, member.Spec.Decoder.ComponentExtensionSpec); diff != "" {
				t.Errorf("decoder bounds (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(router, member.Spec.Router); diff != "" {
				t.Errorf("router policy changed (-want +got):\n%s", diff)
			}
		})
	}
}

func TestScaleCeilRoundsUp(t *testing.T) {
	for _, tt := range []struct {
		name                          string
		count, numerator, denominator int64
		want                          int64
	}{
		{name: "exact multiple", count: 60, numerator: 40, denominator: 60, want: 40},
		{name: "remainder rounds up", count: 50, numerator: 40, denominator: 60, want: 34},
		{name: "zero count", count: 0, numerator: 7, denominator: 3, want: 0},
		{name: "unit denominator", count: 9, numerator: 4, denominator: 1, want: 36},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := scaleCeil(tt.count, tt.numerator, tt.denominator); got != tt.want {
				t.Fatalf("scaleCeil(%d, %d, %d) = %d, want %d", tt.count, tt.numerator, tt.denominator, got, tt.want)
			}
		})
	}
	for count := int64(0); count <= 40; count++ {
		for numerator := int64(0); numerator <= 40; numerator++ {
			for denominator := int64(1); denominator <= 40; denominator++ {
				got, product := scaleCeil(count, numerator, denominator), count*numerator
				if got*denominator < product || (got-1)*denominator >= product {
					t.Fatalf("scaleCeil(%d, %d, %d) = %d is not the smallest count whose %d-fold reaches %d", count, numerator, denominator, got, denominator, product)
				}
			}
		}
	}
}

func TestPrimaryUnitsFollowRatioFloors(t *testing.T) {
	admitted := func(n int) []bool {
		out := make([]bool, n)
		for i := range out {
			out[i] = true
		}
		return out
	}
	status := func(component v1beta1.ComponentType, admittedCount int, ready int32) *v1beta1.InferenceReplicaStatus {
		s := irWithInstances(component, admitted(admittedCount)...).Status
		s.ReadyReplicas = ready
		return &s
	}
	pd := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	for _, tt := range []struct {
		name                  string
		comps                 []v1beta1.ComponentType
		floors                map[v1beta1.ComponentType]int32
		engineAdmitted        int
		engineReady           int32
		decoderAdmitted       int
		decoderReady          int32
		wantAdmitted, wantRdy int32
	}{
		{name: "half the decoders admit half the units", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30, v1beta1.DecoderComponent: 20},
			engineAdmitted: 30, engineReady: 30, decoderAdmitted: 10, decoderReady: 10, wantAdmitted: 15, wantRdy: 15},
		{name: "complete ratio floors are whole units", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30, v1beta1.DecoderComponent: 20},
			engineAdmitted: 30, engineReady: 30, decoderAdmitted: 20, decoderReady: 20, wantAdmitted: 30, wantRdy: 30},
		{name: "surplus decoders do not add units", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30, v1beta1.DecoderComponent: 20},
			engineAdmitted: 20, engineReady: 20, decoderAdmitted: 40, decoderReady: 40, wantAdmitted: 20, wantRdy: 20},
		{name: "equal floors are the minimum count", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 4},
			engineAdmitted: 3, engineReady: 3, decoderAdmitted: 2, decoderReady: 1, wantAdmitted: 2, wantRdy: 1},
		{name: "zero decoder floor is skipped", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30, v1beta1.DecoderComponent: 0},
			engineAdmitted: 12, engineReady: 11, decoderAdmitted: 0, decoderReady: 0, wantAdmitted: 12, wantRdy: 11},
		{name: "engine only is the engine count", comps: []v1beta1.ComponentType{v1beta1.EngineComponent}, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30},
			engineAdmitted: 7, engineReady: 5, wantAdmitted: 7, wantRdy: 5},
		{name: "unknown floors are the minimum count", comps: pd, floors: nil,
			engineAdmitted: 3, engineReady: 3, decoderAdmitted: 2, decoderReady: 1, wantAdmitted: 2, wantRdy: 1},
		{name: "a decoder below its share leaves one ready unit", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3},
			engineAdmitted: 1, engineReady: 1, decoderAdmitted: 3, decoderReady: 2, wantAdmitted: 1, wantRdy: 1},
		{name: "a component with no ready instance leaves no ready unit", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3},
			engineAdmitted: 1, engineReady: 1, decoderAdmitted: 3, decoderReady: 0, wantAdmitted: 1, wantRdy: 0},
		{name: "a member short of a full admitted unit counts nothing ready", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3},
			engineAdmitted: 1, engineReady: 1, decoderAdmitted: 2, decoderReady: 2, wantAdmitted: 0, wantRdy: 0},
		{name: "readiness above one unit still rounds down", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 9},
			engineAdmitted: 3, engineReady: 3, decoderAdmitted: 9, decoderReady: 8, wantAdmitted: 3, wantRdy: 2},
		{name: "a member without an engine instance is not lifted", comps: pd, floors: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 0, v1beta1.DecoderComponent: 3},
			engineAdmitted: 0, engineReady: 0, decoderAdmitted: 3, decoderReady: 3, wantAdmitted: 0, wantRdy: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			statuses := map[v1beta1.ComponentType]*v1beta1.InferenceReplicaStatus{v1beta1.EngineComponent: status(v1beta1.EngineComponent, tt.engineAdmitted, tt.engineReady)}
			if len(tt.comps) > 1 {
				statuses[v1beta1.DecoderComponent] = status(v1beta1.DecoderComponent, tt.decoderAdmitted, tt.decoderReady)
			}
			if diff := cmp.Diff(tt.wantAdmitted, placementAdmittedReplicas(tt.comps, statuses, tt.floors)); diff != "" {
				t.Errorf("admitted units (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantRdy, placementReadyReplicas(tt.comps, statuses, tt.floors)); diff != "" {
				t.Errorf("ready units (-want +got):\n%s", diff)
			}
		})
	}
}

// memberMinimumsFor reads the source's fleet minimums and apportions them to
// the named member, trimmed as memberShares describes. held is what the
// member's copy holds now.
func memberMinimumsFor(source *v1beta1.InferenceService, candidates []v1beta1.CandidatePlacement, member v1beta1.CandidatePlacement, held map[v1beta1.ComponentType]int32) ([]v1beta1.PlacementComponentFloor, error) {
	minimums, err := splitComponentMinimums(source)
	if err != nil {
		return nil, err
	}
	trimmed, _, err := minimums.memberShares(source, candidates, member, held)
	return trimmed, err
}

// routerFloors plans the source over both members, settles every member, and
// returns each member's router floor; a member without one reports -1.
func routerFloors(t *testing.T, source *v1beta1.InferenceService) (map[string]int32, error) {
	t.Helper()
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		return nil, err
	}
	candidates := settledCandidates(proposal.Assignments)
	out := map[string]int32{}
	for _, candidate := range candidates {
		floors, err := memberMinimumsFor(source, candidates, candidate, nil)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		router, divided := floorMap(floors)[v1beta1.RouterComponent]
		if !divided {
			router = -1
		}
		out[candidate.Cluster] = router
	}
	return out, nil
}

func TestDividedRouterFloors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		source  func() *v1beta1.InferenceService
		want    map[string]int32
		wantErr string
	}{
		{name: "routers with the engine's weights follow the engine shares", source: func() *v1beta1.InferenceService {
			return dividedRouterSource(3, map[string]int32{"member-a": 3, "member-b": 1})
		}, want: map[string]int32{"member-a": 2, "member-b": 1}},
		{name: "routers with their own weights split by them", source: func() *v1beta1.InferenceService {
			return dividedRouterSource(4, map[string]int32{"member-a": 1, "member-b": 1})
		}, want: map[string]int32{"member-a": 2, "member-b": 2}},
		{name: "fewer routers than engine members holds the plan", source: func() *v1beta1.InferenceService {
			return dividedRouterSource(1, map[string]int32{"member-a": 3, "member-b": 1})
		}, wantErr: "router minimum 1 cannot give each of the 2 homes"},
		{name: "a term without a router weight contributes the engine's", source: func() *v1beta1.InferenceService {
			return dividedRouterSource(4, map[string]int32{"member-a": 1})
		}, want: map[string]int32{"member-a": 2, "member-b": 2}},
		{name: "an engine weight leaves every member the full router policy", source: func() *v1beta1.InferenceService {
			return dividedRouterSource(3, nil)
		}, want: map[string]int32{"member-a": -1, "member-b": -1}},
		{name: "a default weight divides the routers by it", source: func() *v1beta1.InferenceService {
			return engineWeightToDefault(dividedRouterSource(3, nil))
		}, want: map[string]int32{"member-a": 2, "member-b": 1}},
		{name: "a router weight beside default divides the routers by the router weight", source: func() *v1beta1.InferenceService {
			return engineWeightToDefault(dividedRouterSource(4, map[string]int32{"member-a": 1, "member-b": 1}))
		}, want: map[string]int32{"member-a": 2, "member-b": 2}},
		{name: "a default weight with fewer routers than engine members holds the plan", source: func() *v1beta1.InferenceService {
			return engineWeightToDefault(dividedRouterSource(1, nil))
		}, wantErr: "router minimum 1 cannot give each of the 2"},
		{name: "a source without weights divides the routers by the engine shares", source: func() *v1beta1.InferenceService {
			return withoutWeights(dividedRouterSource(3, nil))
		}, want: map[string]int32{"member-a": 2, "member-b": 1}},
		{name: "a source without weights and fewer routers than engine members holds the plan", source: func() *v1beta1.InferenceService {
			return withoutWeights(dividedRouterSource(1, nil))
		}, wantErr: "router minimum 1 cannot give each of the 2"},
		{name: "split replicas scale the router minimum in the declared ratio", source: func() *v1beta1.InferenceService {
			source := withoutWeights(dividedRouterSource(4, nil))
			source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](8)}
			return source
		}, want: map[string]int32{"member-a": 4, "member-b": 4}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := routerFloors(t, tt.source())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("router floors (-want +got):\n%s", diff)
			}
		})
	}
}

// TestSplitRouterCountsWhileTheSameMembersResize keeps 2 routers on each of 4
// members while their engines grow from 2 to 18 each, or shrink from 18 to 2,
// without a change to the router minimum.
func TestSplitRouterCountsWhileTheSameMembersResize(t *testing.T) {
	const members = 4
	for _, tc := range []struct {
		name             string
		local            bool
		from, to         int32
		allocatedPerHome int32
	}{
		{name: "divided routers at the start of growth", from: 2, to: 18, allocatedPerHome: 2},
		{name: "divided routers partway through growth", from: 2, to: 18, allocatedPerHome: 9},
		{name: "local routers at the start of growth", local: true, from: 2, to: 18, allocatedPerHome: 2},
		{name: "divided routers at the start of a shrink", from: 18, to: 2, allocatedPerHome: 18},
		{name: "divided routers partway through a shrink", from: 18, to: 2, allocatedPerHome: 9},
		{name: "local routers at the start of a shrink", local: true, from: 18, to: 2, allocatedPerHome: 18},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routers := members * 2
			if tc.local {
				routers = 2
			}
			source := dividedRouterSource(routers, nil)
			source.Spec.Decoder = nil
			source.Spec.Engine.MinReplicas = ptr.To(members * int(tc.to))
			source.Spec.Engine.MaxReplicas = members * int(max(tc.from, tc.to))
			source.Spec.Router.MaxReplicas = routers
			var candidates []v1beta1.CandidatePlacement
			for i := range members {
				name := "member-" + string(rune('a'+i))
				a := &v1beta1.CandidateAllocationStatus{OriginalReplicas: tc.from, CurrentReplicas: tc.allocatedPerHome, DesiredReplicas: tc.to, Weight: ptr.To[int64](int64(tc.to)), MaxWeight: ptr.To[int64](int64(tc.to))}
				candidates = append(candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: a})
			}
			if !tc.local {
				source = engineWeightToDefault(source)
			}
			for _, candidate := range candidates {
				bounds, err := splitPlannedBounds(source, candidates, candidate, map[v1beta1.ComponentType]int32{v1beta1.RouterComponent: 2})
				if err != nil {
					t.Fatalf("%s: %v", candidate.Cluster, err)
				}
				member := source.DeepCopy()
				setPlannedReplicas(member, bounds)
				if got := *member.Spec.Engine.MinReplicas; got != int(tc.allocatedPerHome) {
					t.Errorf("%s engine floor = %d, want %d", candidate.Cluster, got, tc.allocatedPerHome)
				}
				if min, max := *member.Spec.Router.MinReplicas, member.Spec.Router.MaxReplicas; min != 2 || max != 2 {
					t.Errorf("%s router bounds = %d..%d, want 2..2", candidate.Cluster, min, max)
				}
			}
		})
	}
}

func TestDividedRouterMemberBounds(t *testing.T) {
	for _, tt := range []struct {
		name       string
		unweighted bool
		ceiling    int32
		want       map[string][2]int
	}{
		{name: "weighted routers divide the router maxReplicas by their max ratios", want: map[string][2]int{"member-a": {2, 4}, "member-b": {1, 4}}},
		{name: "routers without weights are fixed at their share", unweighted: true, want: map[string][2]int{"member-a": {2, 2}, "member-b": {1, 1}}},
		{name: "routers without weights scale a local ceiling by the router ratio", unweighted: true, ceiling: 3, want: map[string][2]int{"member-a": {2, 3}, "member-b": {1, 3}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := dividedRouterSource(3, map[string]int32{"member-a": 3, "member-b": 1})
			if tt.unweighted {
				withoutWeights(source)
			}
			if tt.ceiling > 0 {
				source.Spec.Placement.Split = &v1beta1.SplitSpec{MaxPerCluster: engineCap(tt.ceiling)}
			}
			proposal, err := desiredSplitPlan(source, twoMembers(), nil)
			if err != nil {
				t.Fatal(err)
			}
			candidates := settledCandidates(proposal.Assignments)
			got := map[string][2]int{}
			for _, candidate := range candidates {
				bounds, err := splitPlannedBounds(source, candidates, candidate, nil)
				if err != nil {
					t.Fatal(err)
				}
				member := source.DeepCopy()
				setPlannedReplicas(member, bounds)
				got[candidate.Cluster] = [2]int{*member.Spec.Router.MinReplicas, member.Spec.Router.MaxReplicas}
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("router bounds (-want +got):\n%s", diff)
			}
		})
	}
}

type componentFloors struct{ Engine, Decoder int32 }

// settledFloors plans the source over both members, settles every member at its
// desired share, and returns each member's floors.
func settledFloors(t *testing.T, source *v1beta1.InferenceService) (map[string]componentFloors, error) {
	t.Helper()
	proposal, err := desiredSplitPlan(source, twoMembers(), nil)
	if err != nil {
		return nil, err
	}
	candidates := settledCandidates(proposal.Assignments)
	out := map[string]componentFloors{}
	for _, candidate := range candidates {
		floors, err := memberMinimumsFor(source, candidates, candidate, nil)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		var h componentFloors
		for _, floor := range floors {
			switch floor.Component {
			case v1beta1.EngineComponent:
				h.Engine = floor.Replicas
			case v1beta1.DecoderComponent:
				h.Decoder = floor.Replicas
			}
		}
		out[candidate.Cluster] = h
	}
	return out, nil
}

func TestSplitByComponentWeights(t *testing.T) {
	twoToOne := map[string]int32{"member-a": 2, "member-b": 1}
	even := map[string]int32{"member-a": 1, "member-b": 1}
	for _, tt := range []struct {
		name    string
		source  func() *v1beta1.InferenceService
		want    map[string]componentFloors
		wantErr string
	}{
		{name: "the same weights split as the engine weights alone", source: func() *v1beta1.InferenceService { return componentSplitSource(4, 12, twoToOne, twoToOne) },
			want: map[string]componentFloors{"member-a": {3, 9}, "member-b": {1, 3}}},
		{name: "proportional weights split as the engine weights alone", source: func() *v1beta1.InferenceService {
			return componentSplitSource(4, 12, twoToOne, map[string]int32{"member-a": 4, "member-b": 2})
		}, want: map[string]componentFloors{"member-a": {3, 9}, "member-b": {1, 3}}},
		{name: "different decoder weights split the decoders by their own weights", source: func() *v1beta1.InferenceService { return componentSplitSource(4, 12, twoToOne, even) },
			want: map[string]componentFloors{"member-a": {3, 6}, "member-b": {1, 6}}},
		{name: "a decoder weight on a cluster without an engine goes unused", source: func() *v1beta1.InferenceService { return componentSplitSource(1, 3, twoToOne, even) },
			want: map[string]componentFloors{"member-a": {1, 3}, "member-b": {0, 0}}},
		{name: "fewer decoders than engine members holds the plan", source: func() *v1beta1.InferenceService {
			return componentSplitSource(2, 1, even, map[string]int32{"member-a": 3, "member-b": 1})
		}, wantErr: "decoder minimum 1 cannot give each of the 2 homes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := settledFloors(t, tt.source())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("floors (-want +got):\n%s", diff)
			}
		})
	}
}

// Decoder weights equal to the engine's must reproduce the plan the engine
// weights make on their own: the same shares and the same member floors.
func TestEqualDecoderWeightsMatchTheEngineWeightsAlone(t *testing.T) {
	for _, tt := range []struct {
		name              string
		engine, decoder   int
		weights           map[string]int32
		engineMaxReplicas int
	}{
		{name: "even weights", engine: 60, decoder: 40, weights: map[string]int32{"member-a": 1, "member-b": 1}},
		{name: "weighted with a remainder", engine: 60, decoder: 40, weights: map[string]int32{"member-a": 2, "member-b": 1}},
		{name: "prefill-heavy", engine: 5, decoder: 2, weights: map[string]int32{"member-a": 3, "member-b": 2}},
		{name: "an engine maxReplicas", engine: 12, decoder: 36, weights: map[string]int32{"member-a": 1, "member-b": 1}, engineMaxReplicas: 16},
	} {
		t.Run(tt.name, func(t *testing.T) {
			shared := ratioSplitSource(tt.engine, ptr.To(tt.decoder))
			shared.Spec.Placement.ClusterAffinity = weightedAffinity(tt.weights)
			perComponent := componentSplitSource(tt.engine, tt.decoder, tt.weights, tt.weights)
			for _, source := range []*v1beta1.InferenceService{shared, perComponent} {
				source.Spec.Engine.MaxReplicas = tt.engineMaxReplicas
			}
			want, wantErr := settledFloors(t, shared)
			got, gotErr := settledFloors(t, perComponent)
			if wantErr != nil || gotErr != nil {
				t.Fatalf("engine weights: %v; decoder weights: %v", wantErr, gotErr)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("floors with decoder weights differ (-engine weights +decoder weights):\n%s", diff)
			}
		})
	}
}

func TestServingFloorsFollowTheServiceRatio(t *testing.T) {
	twoToOne := map[string]int32{"member-a": 2, "member-b": 1}
	status := func(ready int32) *v1beta1.InferenceReplicaStatus {
		out := &v1beta1.InferenceReplicaStatus{ReadyReplicas: ready}
		for i := range ready {
			out.InstanceStatuses = append(out.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: i, Phase: v1beta1.OMENativeInstanceReady, Admitted: true})
		}
		return out
	}
	ready := func(engine, decoder int32) map[v1beta1.ComponentType]*v1beta1.InferenceReplicaStatus {
		return map[v1beta1.ComponentType]*v1beta1.InferenceReplicaStatus{v1beta1.EngineComponent: status(engine), v1beta1.DecoderComponent: status(decoder)}
	}
	for _, tt := range []struct {
		name   string
		source *v1beta1.InferenceService
		want   map[string]int32
	}{
		// 3 prefill and 6 decode serve twice what 1 prefill and 6 decode do in a
		// 1:3 service.
		{name: "own decoder weights weigh each member against the service ratio",
			source: componentSplitSource(4, 12, twoToOne, map[string]int32{"member-a": 1, "member-b": 1}), want: map[string]int32{"member-a": 2, "member-b": 1}},
		{name: "matching weights keep each member's own floors",
			source: componentSplitSource(4, 12, twoToOne, twoToOne), want: map[string]int32{"member-a": 3, "member-b": 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal, err := desiredSplitPlan(tt.source, twoMembers(), nil)
			if err != nil {
				t.Fatal(err)
			}
			candidates := settledCandidates(proposal.Assignments)
			tt.source.Status.Placement = &v1beta1.PlacementStatus{Candidates: candidates}
			components := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
			got := map[string]int32{}
			for _, candidate := range candidates {
				floors, err := memberMinimumsFor(tt.source, candidates, candidate, nil)
				if err != nil {
					t.Fatal(err)
				}
				memberFloors := floorMap(floors)
				got[candidate.Cluster] = placementReadyReplicas(components, ready(memberFloors[v1beta1.EngineComponent], memberFloors[v1beta1.DecoderComponent]), servingFloors(tt.source, memberFloors))
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("ready units (-want +got):\n%s", diff)
			}
		})
	}
}

func TestProportionalWeights(t *testing.T) {
	for _, tt := range []struct {
		name string
		a, b map[string]int64
		want bool
	}{
		{name: "equal", a: map[string]int64{"member-a": 2, "member-b": 1}, b: map[string]int64{"member-a": 2, "member-b": 1}, want: true},
		{name: "scaled", a: map[string]int64{"member-a": 2, "member-b": 1}, b: map[string]int64{"member-a": 6, "member-b": 3}, want: true},
		{name: "different", a: map[string]int64{"member-a": 2, "member-b": 1}, b: map[string]int64{"member-a": 1, "member-b": 1}},
		{name: "a member only one map weighs", a: map[string]int64{"member-a": 1}, b: map[string]int64{"member-a": 1, "member-b": 1}},
		{name: "large weights do not overflow", a: map[string]int64{"member-a": 1 << 62, "member-b": 1 << 61}, b: map[string]int64{"member-a": 2, "member-b": 1}, want: true},
		{name: "both empty", want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := proportionalWeights(tt.a, tt.b); got != tt.want {
				t.Errorf("proportionalWeights = %t, want %t", got, tt.want)
			}
		})
	}
}

// copyMinimums holds a member copy's engine and decoder minReplicas.
type copyMinimums struct{ Engine, Decoder int }

// threeMemberMinimums plans a source over member-a, member-b and member-c, one
// term each with no engine weight and the given decoder weight (zero leaves it
// unset), settles every member at its desired share, and returns the
// minReplicas each member copy gets.
func threeMemberMinimums(t *testing.T, engine, decoder int, decoderWeights [3]int32) (map[string]copyMinimums, error) {
	t.Helper()
	names := []string{"member-a", "member-b", "member-c"}
	source := ratioSplitSource(engine, ptr.To(decoder))
	source.Spec.Placement.ClusterAffinity = nil
	var clusters []v1beta1.WorkloadCluster
	for i, name := range names {
		term := v1beta1.ClusterAffinityTerm{MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		if decoderWeights[i] > 0 {
			term.Weights = &v1beta1.ClusterAffinityWeights{Decoder: &v1beta1.ReplicaRatio{Min: ptr.To(decoderWeights[i])}}
		}
		source.Spec.Placement.ClusterAffinity = append(source.Spec.Placement.ClusterAffinity, term)
		clusters = append(clusters, wc(name, true, nil))
	}
	proposal, err := desiredSplitPlan(source, clusters, nil)
	if err != nil {
		return nil, err
	}
	var candidates []v1beta1.CandidatePlacement
	for _, name := range names {
		a := proposal.Assignments[name]
		a.CurrentReplicas = a.DesiredReplicas
		candidates = append(candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: &a})
	}
	out := map[string]copyMinimums{}
	for _, candidate := range candidates {
		bounds, err := splitPlannedBounds(source, candidates, candidate, nil)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		member := source.DeepCopy()
		setPlannedReplicas(member, bounds)
		out[candidate.Cluster] = copyMinimums{Engine: *member.Spec.Engine.MinReplicas, Decoder: *member.Spec.Decoder.MinReplicas}
	}
	return out, nil
}

// A one-point weight edit can switch the decoder from following the engine
// shares to its own weights. Over three equal clusters the engine lands 2,1,1;
// decoder weights 99,99,99 follow it to 20,10,10, while 99,99,100 split by
// themselves to 13,13,14, which moves seven decoders.
func TestDecoderWeightEditJumpsFromEngineSharesToOwnWeights(t *testing.T) {
	follow, err := threeMemberMinimums(t, 4, 40, [3]int32{99, 99, 99})
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(map[string]copyMinimums{"member-a": {2, 20}, "member-b": {1, 10}, "member-c": {1, 10}}, follow); diff != "" {
		t.Errorf("minimums with weights 99,99,99 (-want +got):\n%s", diff)
	}
	own, err := threeMemberMinimums(t, 4, 40, [3]int32{99, 99, 100})
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(map[string]copyMinimums{"member-a": {2, 13}, "member-b": {1, 13}, "member-c": {1, 14}}, own); diff != "" {
		t.Errorf("minimums with weights 99,99,100 (-want +got):\n%s", diff)
	}
	moved := 0
	for name, before := range follow {
		moved += max(before.Decoder-own[name].Decoder, 0)
	}
	if moved != 7 {
		t.Errorf("decoders moved = %d, want 7", moved)
	}
}

// With fewer decoders than clusters that hold an engine, the plan holds: 4
// prefill and 2 decode over three equal clusters put engines on all three.
// One more decoder gives each cluster one and resolves it.
func TestPrefillHeavyServiceHoldsOverThreeClusters(t *testing.T) {
	if _, err := threeMemberMinimums(t, 4, 2, [3]int32{}); err == nil || !strings.Contains(err.Error(), "decoder minimum 2 cannot give each of the 3") {
		t.Fatalf("error = %v, want the plan held for 2 decoders over 3 clusters", err)
	}
	got, err := threeMemberMinimums(t, 4, 3, [3]int32{})
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(map[string]copyMinimums{"member-a": {2, 1}, "member-b": {1, 1}, "member-c": {1, 1}}, got); diff != "" {
		t.Errorf("minimums with 3 decoders (-want +got):\n%s", diff)
	}
}

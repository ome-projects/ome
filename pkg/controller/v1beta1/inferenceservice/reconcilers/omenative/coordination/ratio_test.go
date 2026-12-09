package coordination

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// withRouterForDecoder turns a fixture's engine+decoder group into an
// engine+router group, a pair the batch step does not govern, so a start
// reaches the ratio band through the full gate stack.
func withRouterForDecoder(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	dec, rtr := v1beta1.DecoderComponent, v1beta1.RouterComponent
	swap := func(comps []v1beta1.ComponentType) {
		for i := range comps {
			if comps[i] == dec {
				comps[i] = rtr
			}
		}
	}
	if isvc.Spec.Rollout != nil {
		for i := range isvc.Spec.Rollout.Groups {
			swap(isvc.Spec.Rollout.Groups[i].Components)
		}
	}
	if isvc.Status.RolloutCoordination != nil {
		for i := range isvc.Status.RolloutCoordination.Groups {
			gs := &isvc.Status.RolloutCoordination.Groups[i]
			swap(gs.Components)
			if gs.ObservedRatio != nil {
				if n, ok := gs.ObservedRatio.Original[dec]; ok {
					gs.ObservedRatio.Original[rtr] = n
					delete(gs.ObservedRatio.Original, dec)
				}
			}
		}
	}
	if cs, ok := isvc.Status.Components[dec]; ok {
		isvc.Status.Components[rtr] = cs
		delete(isvc.Status.Components, dec)
	}
	return pinActiveRun(isvc)
}

func TestEvaluateSurge_NoSurgeRequested(t *testing.T) {
	t.Parallel()
	d := EvaluateSurge(v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced}, RatioState{}, v1beta1.EngineComponent, 0)
	if d.AllowedSurgeDelta != 0 {
		t.Errorf("zero delta: got %d want 0", d.AllowedSurgeDelta)
	}
	if d.SkewRejected {
		t.Errorf("zero delta should not be a rejection")
	}
}

func TestEvaluateSurge_PerComponentPassThrough(t *testing.T) {
	t.Parallel()
	d := EvaluateSurge(v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingPerComponent}, RatioState{}, v1beta1.EngineComponent, 3)
	if d.AllowedSurgeDelta != 3 {
		t.Errorf("PerComponent should pass through: got %d want 3", d.AllowedSurgeDelta)
	}
}

func TestEvaluateSurge_SingleComponentGroupAllowsSurge(t *testing.T) {
	t.Parallel()
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 10},
		NewPods:  map[v1beta1.ComponentType]int32{},
	}
	d := EvaluateSurge(
		v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced},
		state,
		v1beta1.EngineComponent,
		5,
	)
	if d.AllowedSurgeDelta != 5 {
		t.Errorf("single component: got %d want 5", d.AllowedSurgeDelta)
	}
}

func TestEvaluateSurge_2to1RatioWithinTolerance(t *testing.T) {
	t.Parallel()
	tol := int32(5)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// engine 40 : decoder 20 = 2:1. 10 new engine + 5 new decoder
	// keeps the ratio exact.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		NewPods: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  0,
			v1beta1.DecoderComponent: 5,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 10)
	if d.AllowedSurgeDelta != 10 {
		t.Errorf("balanced 10 engine vs 5 decoder: got %d want 10", d.AllowedSurgeDelta)
	}
}

func TestEvaluateSurge_AlreadySkewedRejectsAnyFurtherSurge(t *testing.T) {
	t.Parallel()
	tol := int32(5)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// 40 engine : 20 decoder. The component being surged already
	// has 15 new pods (37.5%) while decoder has only 5 (25%). The
	// skew is 12.5% > 5% band before any new surge. Any further
	// engine surge can only increase the skew, so every back-off
	// step also gets rejected — the function returns zero with
	// SkewRejected=true.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		NewPods: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  15,
			v1beta1.DecoderComponent: 5,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 5)
	if !d.SkewRejected {
		t.Errorf("expected skew rejection: got %+v", d)
	}
	if d.AllowedSurgeDelta != 0 {
		t.Errorf("rejected surge should produce zero delta: got %d", d.AllowedSurgeDelta)
	}
}

func TestEvaluateSurge_NilToleranceDisablesDriftBound(t *testing.T) {
	t.Parallel()
	// A RatioBalanced pacing whose tolerance never resolved (group omitted it
	// and the operator configured no default) has no band to enforce: the
	// guard admits the surge instead of inventing a bound. Same skewed state
	// as the rejection test above — only the nil tolerance differs.
	pacing := v1beta1.CoordinationPacing{
		Type: v1beta1.CoordinationPacingRatioBalanced,
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		NewPods: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  15,
			v1beta1.DecoderComponent: 5,
		},
		Current: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		Desired: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  0,
			v1beta1.DecoderComponent: 0,
		},
		RecoveryEligible: map[v1beta1.ComponentType]bool{
			v1beta1.EngineComponent:  true,
			v1beta1.DecoderComponent: true,
		},
		InFlightSurge: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent: 1,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 5)
	if d.SkewRejected || d.AllowedSurgeDelta != 5 {
		t.Errorf("nil tolerance must disable the drift bound: got %+v want AllowedSurgeDelta=5", d)
	}
}

func TestEvaluateSurge_BacksOffWhenLiveRatioWouldExceedBand(t *testing.T) {
	t.Parallel()
	tol := int32(5)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// Live serving ratio (larger/smaller).
	// 40 engine : 20 decoder original → orig_ratio = 2.0,
	// band [1.9, 2.1] at tol=5%.
	// Serving snapshot: engine=10, decoder=5 → live = 2.0 (in band).
	// Surge engine +1 → 11/5 = 2.2 → out of band → reject.
	// Surge decoder +1 → 10/6 = 1.67 → out of band → reject.
	// All deltas rejected at this tight tolerance.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  10,
			v1beta1.DecoderComponent: 5,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 5)
	if d.AllowedSurgeDelta != 0 || !d.SkewRejected {
		t.Errorf("tight tolerance should reject all engine surges from balanced state: got %+v", d)
	}
}

func TestEvaluateSurge_AllowsSurgeWhenLiveRatioStaysInBand(t *testing.T) {
	t.Parallel()
	tol := int32(20)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// 40 engine : 20 decoder original → orig_ratio = 2.0,
	// band [1.6, 2.4] at tol=20%.
	// Serving: engine=40, decoder=20 → live = 2.0 (in band).
	// Surge engine: +1 → 41/20=2.05 in. +2 → 42/20=2.1 in. +8 → 48/20=2.4 boundary in.
	// +9 → 49/20=2.45 out.
	// Propose 10 → backs off to 8.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 10)
	if d.AllowedSurgeDelta != 8 {
		t.Errorf("partial back-off to band ceiling: got %d want 8 (49/20=2.45 out, 48/20=2.4 boundary)", d.AllowedSurgeDelta)
	}
	if d.SkewRejected {
		t.Errorf("partial back-off should NOT be flagged as full rejection: got %+v", d)
	}
}

func TestEvaluateSurge_RejectsWhenPeerSerivngWouldBeZero(t *testing.T) {
	t.Parallel()
	tol := int32(50)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// Peer's serving count is zero → ratio undefined → any surge of
	// the other component is rejected. This is the mass-drain
	// failure mode the gate must block.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  10,
			v1beta1.DecoderComponent: 0,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 5)
	if !d.SkewRejected || d.AllowedSurgeDelta != 0 {
		t.Errorf("zero-peer-serving must reject all surges (would compute infinite ratio): got %+v", d)
	}
}

func TestEvaluateSurge_3WayRatioIsPairwise(t *testing.T) {
	t.Parallel()
	tol := int32(5)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// router 1 : engine 40 : decoder 20. Propose 4 new router pods
	// (fraction = 400%) — should be rejected wholly because router
	// is so small that any surge skews.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.RouterComponent:  1,
			v1beta1.EngineComponent:  40,
			v1beta1.DecoderComponent: 20,
		},
		NewPods: map[v1beta1.ComponentType]int32{},
	}
	d := EvaluateSurge(pacing, state, v1beta1.RouterComponent, 4)
	if !d.SkewRejected {
		t.Errorf("router surge should be rejected (out of pairwise band): got %+v", d)
	}
}

func TestEvaluateSurge_ZeroOriginalReplicasIgnored(t *testing.T) {
	t.Parallel()
	tol := int32(5)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tol,
	}
	// One component has zero original replicas — it shouldn't
	// anchor ratio enforcement. Treating it as a valid pair would
	// reject all surges.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent: 10,
			v1beta1.RouterComponent: 0,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 3)
	if d.AllowedSurgeDelta != 3 {
		t.Errorf("zero-original component should not block: got %d want 3", d.AllowedSurgeDelta)
	}
}

func TestSnapshotOriginal(t *testing.T) {
	t.Parallel()
	in := map[v1beta1.ComponentType]int32{
		v1beta1.EngineComponent:  40,
		v1beta1.DecoderComponent: 0,
	}
	out := SnapshotOriginal(in)
	if out[v1beta1.EngineComponent] != 40 {
		t.Errorf("engine: got %d want 40", out[v1beta1.EngineComponent])
	}
	if out[v1beta1.DecoderComponent] != 1 {
		t.Errorf("zero clamped to 1: got %d want 1", out[v1beta1.DecoderComponent])
	}
	// Original input should not be mutated.
	if in[v1beta1.DecoderComponent] != 0 {
		t.Errorf("input mutated: %v", in)
	}
}

// =============================================================================
// CheckRatioGate
// =============================================================================

func TestCheckRatioGate_NilISVC(t *testing.T) {
	t.Parallel()
	allowed, _ := CheckRatioGate(nil, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("nil ISVC should be allowed (no-op gate)")
	}
}

func TestCheckRatioGate_NoCoordBlock(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{}
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("no coord block should be allowed: %s", reason)
	}
}

func TestCheckRatioGate_PerComponentPacingBypasses(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					BlueGreen:  &v1beta1.GroupBlueGreen{},
				}},
			},
		},
	}
	pinActiveRun(isvc)
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("PerComponent pacing should bypass the gate: %s", reason)
	}
}

func TestCheckRatioGate_NoAnchorWithCompleteIRAllowed(t *testing.T) {
	t.Parallel()
	// RatioBalanced configured with complete positive IR observations but no
	// ObservedRatio snapshot yet. There is no stable ratio anchor to enforce.
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent:  {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
				v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
			},
		},
	}
	pinActiveRun(isvc)
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("complete IR observations without an anchor must allow: %s", reason)
	}
}

func TestCheckRatioGate_NoAnchorAllowsWithoutIR(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
				}},
			},
		},
	}
	pinActiveRun(isvc)
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed || !strings.Contains(reason, "no ObservedRatio") {
		t.Fatalf("the no-anchor fast path must not require IR observations: allowed=%t reason=%q", allowed, reason)
	}
}

func TestCheckRatioGate_PDScenarioEngineMustWaitForDecoder(t *testing.T) {
	t.Parallel()
	// Canonical PD: engine 20 pods, decoder 5 pods (4:1, decoder=25%).
	// Tolerance 5%. After engine surges 1 pod (1/20 = 5%) and decoder is
	// still at 0/5 (0%), the next engine surge would push 2/20 = 10%
	// against 0% → 10pp diff > 5pp tolerance → MUST be denied.
	isvc := mkPDFixture(int32Ptr(5))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        20,
				UpdatedReplicas: 1,
			},
		},
		v1beta1.DecoderComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				UpdatedReplicas: 0,
			},
		},
	}

	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if allowed {
		t.Errorf("engine should be gated when decoder hasn't moved (1/20=5%% vs 0/5=0%%, asking for 2/20=10%%): got allowed=true reason=%s", reason)
	}
}

func TestCheckRatioGate_PDScenarioDecoderAllowedToCatchUp(t *testing.T) {
	t.Parallel()
	// Same PD setup; ask whether decoder can move. decoder going from
	// 0/5 to 1/5 = 20% is a 15pp leap from 5% (engine), beyond 5%
	// tolerance — so the strict band-check rejects decoder too. This is
	// the "ratio convergence freezes" failure mode the operator must
	// address by widening tolerance or restructuring replicas. The gate
	// reports it honestly.
	isvc := mkPDFixture(int32Ptr(5))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        20,
				UpdatedReplicas: 1,
			},
		},
		v1beta1.DecoderComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				UpdatedReplicas: 0,
			},
		},
	}
	allowed, _ := CheckRatioGate(isvc, v1beta1.DecoderComponent, 0)
	// At tolerance=5, the discrete granularity prevents decoder from
	// moving. The test pins this honest deadlock so a reviewer can see
	// it; widening tolerance fixes it.
	if allowed {
		t.Errorf("expected decoder gated at tolerance=5: discrete granularity (decoder pod = 20%% jump) cannot satisfy band; got allowed=true")
	}
}

func TestCheckRatioGate_PDScenarioWiderToleranceAllowsDrain(t *testing.T) {
	t.Parallel()
	// Wider tolerance lets an engine drain through that tighter tolerance
	// would block. Setup: engine 20, decoder 5 → orig_ratio=4.0,
	// tol=20% → band [3.2, 4.8].
	// Live state: full capacity (engine=20, decoder=5).
	// Engine drain –1 → projected (19, 5), ratio = 19/5 = 3.8 → in band.
	// (Tighter tol=5% → band [3.8, 4.2] → 3.8 sits at boundary, still in;
	// at tol=2% → band [3.92, 4.08] → 3.8 < 3.92 → out → reject. The
	// 20% tolerance test pins the "wider band gives more drain headroom"
	// property the redesign promises.)
	isvc := mkPDFixture(int32Ptr(20))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        20,
				ServingReplicas: 20,
			},
		},
		v1beta1.DecoderComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				ServingReplicas: 5,
			},
		},
	}
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("expected engine drain allowed at tolerance=20: projected ratio 19/5=3.8 in band [3.2, 4.8]; got reason=%s", reason)
	}
}

func TestCheckRatioGate_SingleComponentGroupBypasses(t *testing.T) {
	t.Parallel()
	// A single-Component group has no peer to ratio-balance against, so the
	// gate bypasses. (v2: single-Component groups can't carry MaintainRatio
	// meaningfully — and rollingUpdate, the MaintainRatio carrier, requires
	// 2+ Components — so a lone Component is a plain blueGreen group.)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					BlueGreen:  &v1beta1.GroupBlueGreen{},
				}},
			},
		},
	}
	pinActiveRun(isvc)
	allowed, _ := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("single-component group must bypass the gate")
	}
}

func TestCheckRatioGate_ComponentNotInAnyGroup(t *testing.T) {
	t.Parallel()
	// router not in declared group → no gate, allowed.
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
				}},
			},
		},
	}
	allowed, _ := CheckRatioGate(isvc, v1beta1.RouterComponent, 0)
	if !allowed {
		t.Errorf("component outside any coord group must bypass the gate")
	}
}

// TestCheckRatioGate_InFlightProjectionTightensBand pins the
// in-wake-up stale-snapshot fix. status.ServingReplicas reports 30
// (snapshot from the prior reconcile) but the dispatcher has already
// pulled 3 engine pods from rotation this wake-up — projected serving
// is 27. Tolerance 10% on a 30:10 fleet → band [2.7, 3.3]. Without
// the in-flight delta, the gate sees 30/10 = 3.0 → allowed. With
// inFlightDelta=3, it sees (30-3)/10 = 2.7 → at the boundary. The
// caller asks for one more drain; gate must REJECT because
// (27-1)/10 = 2.6 sits outside the band.
func TestCheckRatioGate_InFlightProjectionTightensBand(t *testing.T) {
	t.Parallel()
	tol := int32(10)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        30,
						ServingReplicas: 30,
					},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        10,
						ServingReplicas: 10,
					},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  30,
							v1beta1.DecoderComponent: 10,
						},
					},
				}},
			},
		},
	}

	pinActiveRun(isvc)
	// Baseline: no in-flight → projected serving stays at status (30/10=3.0
	// → in band) → allowed.
	if allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0); !allowed {
		t.Fatalf("baseline (0 in-flight) should be allowed: %s", reason)
	}

	// At the band boundary: 3 already drained → projected serving 27,
	// asking for +1 puts us at (27-1)/10 = 2.6 → out of band → MUST reject.
	if allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 3); allowed {
		t.Fatalf("with 3 in-flight, one more drain would cross the band; expected reject, got allowed (reason=%s)", reason)
	}

	// Sanity: at 2 in-flight, (28-1)/10 = 2.7 → exactly the band edge →
	// still allowed (band is inclusive).
	if allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 2); !allowed {
		t.Fatalf("with 2 in-flight, projected 2.7 sits at band edge and should remain allowed: %s", reason)
	}
}

// TestCheckRatioGate_BlueGreenRatioBalancedDoesNotDeadlock pins the
// fix for the BlueGreen + RatioBalanced deadlock observed in KIND tests.
//
// Reproduction shape: 4 engine + 2 decoder, BlueGreen + RatioBalanced
// (tol 25%, band [1.5, 2.5]). The original ObservedRatio anchor must
// reflect the 4:2 fleet — NOT the bogus {1, 1} that SnapshotOriginal
// produced on the very first reconcile (when status.OMENative.Replicas
// hadn't been written yet, so DesiredReplicas defaulted to 0 → clamped
// to 1 by SnapshotOriginal). With the bogus 1:1 anchor, every drain
// projection produced a ratio outside the 0.75-1.25 band derived from
// 1.0 * (1 ± 25%), even though the LIVE 4:2 = 2.0 ratio sat perfectly
// inside the intended 2.0 * (1 ± 25%) = [1.5, 2.5] band.
//
// This test asserts the gate ALLOWS the first drain when Original
// matches the cluster's actual 4:2 shape — the property that broke
// when buildRatioState snapshotted from an empty status.
func TestCheckRatioGate_BlueGreenRatioBalancedDoesNotDeadlock(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        4,
						ServingReplicas: 4,
					},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        2,
						ServingReplicas: 2,
					},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyBlueGreen,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 2,
						},
					},
				}},
			},
		},
	}

	pinActiveRun(isvc)
	// Engine drain (-1): projected serving = {eng: 3, dec: 2}, ratio
	// 3/2 = 1.5, lower band 2.0 * (1 - 0.25) = 1.5 → boundary, in band
	// (inclusive) → MUST be allowed. With Original anchored at {1, 1}
	// rather than {4, 2} this gate would reject EVERY surge.
	if allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0); !allowed {
		t.Fatalf("BlueGreen + RatioBalanced with 4:2 fleet and 25%% tolerance: first engine drain should be allowed (projected 3/2=1.5 sits at band lower edge [1.5, 2.5]); got allowed=false reason=%s", reason)
	}
}

// TestCheckRatioGate_BogusOnePerComponentAnchorReproducesDeadlock pins
// the failure side of the same invariant: with a {1, 1} anchor (the
// shape an empty-status snapshot produces when status.OMENative.Replicas
// is 0 at snapshot time), the gate rejects every drain on a fleet
// whose live ratio differs from 1:1. This test documents the failure
// mode so an empty-status snapshot trips here and in the
// cluster-level suite alike.
func TestCheckRatioGate_BogusOnePerComponentAnchorReproducesDeadlock(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        4,
						ServingReplicas: 4,
					},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        2,
						ServingReplicas: 2,
					},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyBlueGreen,
					// Bogus 1:1 anchor — what the old buildRatioState
					// snapshotted when status.OMENative.Replicas was 0
					// at first reconcile (SnapshotOriginal clamps zero
					// to one).
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  1,
							v1beta1.DecoderComponent: 1,
						},
					},
				}},
			},
		},
	}

	pinActiveRun(isvc)
	// With anchor {1, 1}, band = 1.0 * (1 ± 0.25) = [0.75, 1.25].
	// Live ratio 4/2 = 2.0 is OUT of band. Engine drain projects
	// 3/2 = 1.5 → still out of band → REJECT.
	// (This is the deadlock: the gate rejects every drain because the
	// anchor doesn't match the cluster shape.)
	if allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0); allowed {
		t.Fatalf("with bogus 1:1 anchor against 4:2 live fleet, gate should reject (projection 3:2=1.5 is outside band [0.75, 1.25] derived from 1.0); got allowed=true reason=%q — if this test PASSES with the bogus anchor it means the band semantics changed and the deadlock can't be reproduced from this anchor any more", reason)
	}
}

// mkPDFixture returns a coordinated ISVC with engine+decoder in one
// RatioBalanced group + an ObservedRatio snapshot of 20:5 (4:1, decoder
// = 25% of engine). Caller sets Status.Components.
//
// v2: cross-Component ratio guarding rides on MaintainRatio on a
// multi-Component rollingUpdate group. A nil argument makes the fixture
// spell out tolerance 5 explicitly (the value the manager resolves from
// operator configuration).
func mkPDFixture(tolerance *int32) *v1beta1.InferenceService {
	tol := int32(5)
	if tolerance != nil {
		tol = *tolerance
	}
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyBlueGreen,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  20,
							v1beta1.DecoderComponent: 5,
						},
					},
				}},
			},
		},
	})
}

// =============================================================================
// CheckUnavailabilityGate
// =============================================================================

func TestCheckUnavailabilityGate_NilISVC(t *testing.T) {
	t.Parallel()
	allowed, _ := CheckUnavailabilityGate(nil, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("nil ISVC should bypass the gate")
	}
}

func TestCheckUnavailabilityGate_NoCoordBlock(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{}
	allowed, _ := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("no coord block should bypass the gate")
	}
}

func TestCheckUnavailabilityGate_ComponentNotInAnyGroup(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					BlueGreen:  &v1beta1.GroupBlueGreen{},
				}},
			},
		},
	}
	allowed, _ := CheckUnavailabilityGate(isvc, v1beta1.RouterComponent, 0)
	if !allowed {
		t.Errorf("component outside any coord group must bypass the gate")
	}
}

func TestCheckUnavailabilityGate_NoObservationYet(t *testing.T) {
	t.Parallel()
	isvc := mkUnavailFixture(iosInt(1))
	// No Status.Components populated.
	allowed, _ := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("missing OMENative observation must bypass the gate (first reconcile)")
	}
}

func TestCheckUnavailabilityGate_WithinBudget(t *testing.T) {
	t.Parallel()
	// MaxUnavailable=1, 5 replicas, 5 Ready → currentUnavailable=0,
	// projected=1, budget=1 → ALLOWED.
	isvc := mkUnavailFixture(iosInt(1))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				ReadyReplicas:   5,
				ServingReplicas: 5,
			},
		},
	}
	allowed, reason := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("0 current unavailable + budget=1 must allow: %s", reason)
	}
}

func TestCheckUnavailabilityGate_BudgetExhausted(t *testing.T) {
	t.Parallel()
	// MaxUnavailable=1, 5 replicas, 4 Ready → currentUnavailable=1,
	// projected=2, budget=1 → DENIED.
	isvc := mkUnavailFixture(iosInt(1))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				ReadyReplicas:   4,
				ServingReplicas: 4,
			},
		},
	}
	allowed, reason := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if allowed {
		t.Errorf("1 current unavailable + budget=1 must deny next termination: %s", reason)
	}
}

func TestCheckUnavailabilityGate_ZeroBudgetDeadlocks(t *testing.T) {
	t.Parallel()
	// MaxUnavailable=0 + 5 Ready/5 Replicas → projected=1 > budget=0 → DENIED.
	// This is the documented honest semantic: zero maxUnavailable without
	// surge-then-drain support deadlocks rollouts.
	isvc := mkUnavailFixture(iosInt(0))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        5,
				ReadyReplicas:   5,
				ServingReplicas: 5,
			},
		},
	}
	allowed, _ := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if allowed {
		t.Errorf("MaxUnavailable=0 + all Ready must STILL deny (no surge-then-drain support)")
	}
}

func TestCheckUnavailabilityGate_PercentBudget(t *testing.T) {
	t.Parallel()
	// MaxUnavailable=20%, 10 replicas → budget=2. 0 unavailable, projected=1
	// → ALLOWED.
	pct := intstr.FromString("20%")
	isvc := mkUnavailFixture(&pct)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        10,
				ReadyReplicas:   10,
				ServingReplicas: 10,
			},
		},
	}
	allowed, _ := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("20%% of 10 = 2 budget; first termination must be allowed")
	}
}

func TestCheckUnavailabilityGate_InFlightDeltaCharges(t *testing.T) {
	t.Parallel()
	// MaxUnavailable=2, 10 replicas, all serving. Budget=2.
	// inFlightDelta=0 → projected=1 → allowed.
	// inFlightDelta=1 → projected=2 → allowed (boundary).
	// inFlightDelta=2 → projected=3 → DENIED.
	// Proves the wake-up counter closes the within-pass stale-state hole
	// through which the dispatcher would otherwise fire every instance at once.
	pct := intstr.FromString("20%")
	isvc := mkUnavailFixture(&pct)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        10,
				ReadyReplicas:   10,
				ServingReplicas: 10,
			},
		},
	}
	cases := []struct {
		inFlight int32
		want     bool
	}{
		{0, true},
		{1, true}, // boundary
		{2, false},
		{5, false},
	}
	for _, c := range cases {
		got, reason := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, c.inFlight)
		if got != c.want {
			t.Errorf("inFlight=%d: got allowed=%v want %v (%s)", c.inFlight, got, c.want, reason)
		}
	}
}

func TestCheckUnavailabilityGate_ServingDivergesFromReady(t *testing.T) {
	t.Parallel()
	// ReadyReplicas=10 but ServingReplicas=7 — simulates the in-place
	// drain mid-rollout state where containers are still Ready but the
	// controller has flipped serving=False on 3 pods. The gate must
	// see 3 currently unavailable (from serving count), not 0 (from
	// ready count). MaxUnavailable=3 → projected=4 > budget=3 → DENY.
	// Counting from ReadyReplicas instead would admit every drain at once.
	isvc := mkUnavailFixture(iosInt(3))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				Replicas:        10,
				ReadyReplicas:   10, // misleading — kubelet sees containers Ready
				ServingReplicas: 7,  // truth — 3 pods are out of rotation
			},
		},
	}
	allowed, reason := CheckUnavailabilityGate(isvc, v1beta1.EngineComponent, 0)
	if allowed {
		t.Errorf("gate must use ServingReplicas, not ReadyReplicas, so the drained-but-Ready state denies more drains: %s", reason)
	}
}

func TestCheckSurgeGate_NilISVC(t *testing.T) {
	t.Parallel()
	allowed, _ := CheckSurgeGate(nil, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("nil ISVC: allow (bypass)")
	}
}

func TestCheckSurgeGate_NoCoordBlock(t *testing.T) {
	t.Parallel()
	isvc := &v1beta1.InferenceService{}
	allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("no coord: allow (bypass)")
	}
}

func TestCheckSurgeGate_NoObservationYet(t *testing.T) {
	t.Parallel()
	isvc := mkSurgeFixture(iosInt(1))
	allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("first reconcile (no status): allow")
	}
}

func TestCheckSurgeGate_NoInFlight_WithinBudget(t *testing.T) {
	t.Parallel()
	// MaxSurge=1, 5 replicas, no in-flight surge → projected=1, budget=1
	// → ALLOWED.
	isvc := mkSurgeFixture(iosInt(1))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
	}
	allowed, reason := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Errorf("no in-flight + budget=1: allow; got reason=%s", reason)
	}
}

func TestCheckSurgeGate_OneInFlight_BudgetExhausted(t *testing.T) {
	t.Parallel()
	// MaxSurge=1, 5 replicas, ONE instance already on Step=Surge → projected=2 > budget=1
	// → DENIED.
	isvc := mkSurgeFixture(iosInt(1))
	insts := []v1beta1.OMENativeInstanceStatus{{
		Index:     0,
		Phase:     v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "Surge"},
	}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
	}
	allowed, reason := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0, insts...)
	if allowed {
		t.Errorf("1 in-flight Surge + budget=1: deny; got allow reason=%s", reason)
	}
}

func TestCheckSurgeGate_SurgeDrainStepAlsoCounts(t *testing.T) {
	t.Parallel()
	// SurgeDrain is the Phase 2 step (surge ready, draining old). Pod
	// still counts as in-flight surge for budget purposes — the extra
	// pod is alive until old is deleted.
	isvc := mkSurgeFixture(iosInt(1))
	insts := []v1beta1.OMENativeInstanceStatus{{
		Index:     0,
		Phase:     v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "SurgeDrain"},
	}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
	}
	allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0, insts...)
	if allowed {
		t.Errorf("SurgeDrain step must count toward in-flight surge budget")
	}
}

func TestCheckSurgeGate_SurgeDrainSettleStepAlsoCounts(t *testing.T) {
	t.Parallel()
	isvc := mkSurgeFixture(iosInt(1))
	insts := []v1beta1.OMENativeInstanceStatus{{
		Index:     0,
		Phase:     v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "SurgeDrainSettle"},
	}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
	}
	allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0, insts...)
	if allowed {
		t.Errorf("SurgeDrainSettle step must count toward in-flight surge budget")
	}
}

func TestCheckSurgeGate_OtherStepsDoNotCount(t *testing.T) {
	t.Parallel()
	// Step=Drain (recreate) and Step=InPlace are NOT surge — they don't
	// add an extra pod. Gate must not count them.
	for _, step := range []string{"Drain", "InPlace"} {
		isvc := mkSurgeFixture(iosInt(1))
		insts := []v1beta1.OMENativeInstanceStatus{{
			Index:     0,
			Phase:     v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: step},
		}}
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
		}
		allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0, insts...)
		if !allowed {
			t.Errorf("step=%s (not surge) must not consume surge budget", step)
		}
	}
}

func TestCheckSurgeGate_InFlightDeltaProjection(t *testing.T) {
	t.Parallel()
	// No status in-flight, but dispatcher's wake-up tally says we already
	// kicked off 1 surge this wake-up. With MaxSurge=1, projected=2 → DENIED.
	isvc := mkSurgeFixture(iosInt(1))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5}},
	}
	allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 1)
	if allowed {
		t.Errorf("inFlightDelta=1 + budget=1 must deny the next surge")
	}
}

func TestCheckSurgeGate_PercentBudget(t *testing.T) {
	t.Parallel()
	// MaxSurge=25%, 8 replicas → ceil(8*0.25)=2 budget. 0 in-flight,
	// projected=1 → ALLOWED. inFlightDelta=2 would project=3 → DENIED.
	pct := intstr.FromString("25%")
	isvc := mkSurgeFixture(&pct)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 8}},
	}
	if allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 0); !allowed {
		t.Errorf("25%% of 8 = 2, 0 in-flight, projected=1: allow")
	}
	if allowed, _ := CheckSurgeGate(isvc, v1beta1.EngineComponent, 2); allowed {
		t.Errorf("25%% of 8 = 2, in-flight=2, projected=3: deny")
	}
}

// mkSymmetricRatioFixture builds a symmetric engine 4 : decoder 4
// RatioBalanced group with an ObservedRatio snapshot of 4:4 and both
// Components fully serving (4/4). This is the symmetric deadlock
// shape: a 1:1 ratio where, at tolerance 25%, the discrete pod
// granularity leaves no room for a single -1 drain.
func mkSymmetricRatioFixture(tol int32) *v1beta1.InferenceService {
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 4,
						},
					},
				}},
			},
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent:  {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
				v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
			},
		},
	})
}

// TestCheckRatio_SurgeVsDrainProjection_SymmetricBand pins that a
// symmetric 4:4 RatioBalanced pair (tol=25% → band [0.75, 1.25]) is not
// deadlocked in EITHER direction:
//   - surge (+1) projects 5/4 = 1.25, in band → allowed (the
//     projection must carry the surge sign);
//   - drain (-1) projects 4/3 = 1.333, which the STRICT band rejects, but
//     the discrete-granularity tiebreaker allows one rounding-error
//     pod from a balanced baseline (1.333 <= 2x band 1.5) → allowed.
//
// If the code hardcoded -1 for ALL strategies, even a SurgeThenDrain
// roll would hit the drain math and BOTH members would deadlock at the
// start. Asymmetric large skews still stay denied — see
// ratio_drain_tiebreaker_test.go.
func TestCheckRatio_SurgeVsDrainProjection_SymmetricBand(t *testing.T) {
	t.Parallel()
	isvc := mkSymmetricRatioFixture(25)
	ctx := ResolveGateContext(context.Background(), fakeClientForISVC(isvc), isvc, v1beta1.EngineComponent)

	if allowed, reason := ctx.CheckRatio(0, 0, +1); !allowed {
		t.Errorf("surge projection (+1) on symmetric 4:4 tol=25%% must be allowed (5/4=1.25 <= 1.25); got denied: %s", reason)
	}
	if allowed, reason := ctx.CheckRatio(0, 0, -1); !allowed {
		t.Errorf("drain (-1) on symmetric 4:4 tol=25%% must be allowed by the discrete-granularity tiebreaker (1.333 <= 2x band 1.5); got denied: %s", reason)
	}
}

// TestEvaluateUpdateGate_RatioBalancedSurgeNotDeadlocked is the
// end-to-end symmetric-deadlock regression: a SurgeThenDrain roll on a
// symmetric 4:4 RatioBalanced group must NOT be blocked by the gate
// stack (it would be if CheckRatio projected -1 for it).
func TestEvaluateUpdateGate_RatioBalancedSurgeNotDeadlocked(t *testing.T) {
	t.Parallel()
	isvc := mkSymmetricRatioFixture(25)
	client := fakeClientForISVC(isvc)

	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Errorf("SurgeThenDrain RatioBalanced 4:4 must be allowed (no deadlock); got denied: %s", reason)
	}
	// (RecreatePod on a symmetric pair is likewise allowed, by the
	// tiebreaker — see TestEvaluateUpdateGate_RecreatePodSymmetricCleared.)
}

// mkRatioProgressFixture builds a 2-member [engine, router] RatioBalanced
// group with per-Component (original, new-revision, serving) counts so the
// surge-path new-revision lockstep can be exercised end-to-end through
// EvaluateUpdateGate. Serving is held at the original for both Components —
// the SurgeThenDrain steady state — so the serving-capacity band alone
// would authorize every surge; only the new-revision lockstep can pace it.
// The pair is an engine beside a router because the batch step does not
// govern it; an engine beside a decoder is paced by the step instead.
func mkRatioProgressFixture(tol, origE, newE, origR, newR int32) *v1beta1.InferenceService {
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent: origE,
							v1beta1.RouterComponent: origR,
						},
					},
				}},
			},
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{
					Replicas: origE, ServingReplicas: origE, UpdatedReplicas: newE,
				}},
				v1beta1.RouterComponent: {Lifecycle: &v1beta1.LifecycleStatus{
					Replicas: origR, ServingReplicas: origR, UpdatedReplicas: newR,
				}},
			},
		},
	})
}

// TestEvaluateUpdateGate_RatioBalancedHoldsLeadingComponent is the
// leading-Component regression: a
// multinode SurgeThenDrain RatioBalanced roll let one Component rotate its
// Instances onto the new revision while its peer lagged, holding the
// live ready-capacity ratio off band for the whole gap. The serving
// counts stay at the original N for both Components throughout a
// SurgeThenDrain roll (surge rotates IN before the source drains OUT), so
// the serving-capacity band — and its deadlock-breaking tiebreaker —
// authorize every surge and never pace the leader. The new-revision
// lockstep is what holds it, in a pair the batch step does not govern: an
// engine beside a router here; an engine beside a decoder is paced by the
// batch step instead (batch_step_test.go).
//
// Each row reads "engine at newE/origE rolled, router at newR/origR; may
// `comp` start its next surge?" through the production decision site
// (EvaluateUpdateGate with SurgeThenDrain).
func TestEvaluateUpdateGate_RatioBalancedHoldsLeadingComponent(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	cases := []struct {
		name                     string
		tol                      int32
		origE, newE, origR, newR int32
		comp                     v1beta1.ComponentType
		wantAllowed              bool
	}{
		{ // Start of roll: nobody is ahead → opening surge proceeds.
			name: "N=2 tol=25 both at 0 new — first surge allowed", tol: 25,
			origE: 2, newE: 0, origR: 2, newR: 0, comp: eng, wantAllowed: true,
		},
		{ // The leading-Component bug: engine already 1/2 (50%), router 0/2 (0%);
			// engine's NEXT surge would extend a 50pp lead > 25% → HELD.
			name: "N=2 tol=25 engine 1 ahead of router 0 — engine held", tol: 25,
			origE: 2, newE: 1, origR: 2, newR: 0, comp: eng, wantAllowed: false,
		},
		{ // …while the lagging router (0/2, behind engine's 50%) proceeds,
			// so the pair converges instead of deadlocking.
			name: "N=2 tol=25 router behind — router catches up", tol: 25,
			origE: 2, newE: 1, origR: 2, newR: 0, comp: rtr, wantAllowed: true,
		},
		{ // Both level at 1/2 → neither leads → both may take the next step.
			name: "N=2 tol=25 both at 1 new — level, engine proceeds", tol: 25,
			origE: 2, newE: 1, origR: 2, newR: 1, comp: eng, wantAllowed: true,
		},
		{ // Tight band at N=4: engine 1/4 (25%) vs router 0 (0%) is a
			// 25pp lead > 10% tol → engine held one step earlier than at 25%.
			name: "N=4 tol=10 engine 1 ahead — engine held", tol: 10,
			origE: 4, newE: 1, origR: 4, newR: 0, comp: eng, wantAllowed: false,
		},
		{ // Asymmetric 4:2 rolls in FRACTION lockstep: engine 2/4 (50%) and
			// router 1/2 (50%) are level, so engine's next surge proceeds —
			// the guard is ratio-correct, not a raw equal-count rule.
			name: "asymmetric 4:2 both at 50% — engine proceeds", tol: 25,
			origE: 4, newE: 2, origR: 2, newR: 1, comp: eng, wantAllowed: true,
		},
		{ // Asymmetric 4:2: engine 2/4 (50%) ahead of router 0/2 (0%) →
			// 50pp lead > 25% → engine held.
			name: "asymmetric 4:2 engine 50% ahead of router 0% — held", tol: 25,
			origE: 4, newE: 2, origR: 2, newR: 0, comp: eng, wantAllowed: false,
		},
		{ // No false hold at the finish: once the router is fully rolled it
			// stops pacing, so the engine's trailing surges complete.
			name: "router done — engine final surge allowed", tol: 25,
			origE: 2, newE: 1, origR: 2, newR: 2, comp: eng, wantAllowed: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := mkRatioProgressFixture(tc.tol, tc.origE, tc.newE, tc.origR, tc.newR)
			client := fakeClientForISVC(isvc)
			allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, tc.comp, "", forwardTarget(isvc, tc.comp), nil, GroupDefaults{},
				workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
			if allowed != tc.wantAllowed {
				t.Errorf("allowed=%v want %v (reason=%q)", allowed, tc.wantAllowed, reason)
			}
		})
	}
}

// TestEvaluateUpdateGate_RatioLockstepDecidesWhileTheGroupReadsScalingDown
// asks the ratio gate between two steps of a pair the batch step does not
// govern (an engine beside a router, both SurgeThenDrain, maintainRatio at
// 20): 12 engines with 4 on the new version beside 8 routers with 1, every
// pod of both sides serving. The group reads ScalingDown under RollingUpdate,
// the engine's next surge is held because it runs ahead of the router by
// more than the tolerance, and the router's next surge is admitted. The
// group's RatioSkewRejected event fires only while the group reads Surging
// or Waiting, so between steps the hold is visible on the replica alone.
//
// Cells: coordination/ScalingDown/ratio.lost/before, coordination/ScalingDown/ratio.met/before
func TestEvaluateUpdateGate_RatioLockstepDecidesWhileTheGroupReadsScalingDown(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 12, surge: "10%", strategy: surge, promoted: 4},
		rtr: {desired: 8, surge: "10%", strategy: surge, promoted: 1},
	}
	if got := batchGroupPhase(members, eng, rtr); got != v1beta1.CoordinationPhaseScalingDown {
		t.Fatalf("group phase %q, want %q", got, v1beta1.CoordinationPhaseScalingDown)
	}
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20)), components: []v1beta1.ComponentType{eng, rtr}}, members)
	c := batchClient(t, members)
	t.Run("the-leading-engine-is-held", func(t *testing.T) {
		allowed, gate, reason := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
		if allowed || gate != v1beta1.RolloutHoldGateRatio {
			t.Fatalf("allowed=%v gate=%q reason=%q, want a Ratio hold", allowed, gate, reason)
		}
		if !strings.Contains(reason, "outpace") {
			t.Errorf("reason=%q, want the lockstep's", reason)
		}
	})
	t.Run("the-lagging-router-is-admitted", func(t *testing.T) {
		if allowed, gate, reason := batchGate(t, isvc, c, rtr, workloadtypes.UpdateStrategySurgeThenDrain, 0); !allowed {
			t.Fatalf("held under %q with %q, want the surge admitted", gate, reason)
		}
	})
}

// TestEvaluateUpdateGate_RatioLockstepDecidesWhileTheGroupReadsShifting is
// the same picture under the blueGreen progression: 12 engines with 4 on the
// new version beside 8 routers with 1, every new pod Ready and the old pods
// still serving. BlueGreen reads a surge pair between two steps as Shifting,
// the engine's next surge is held because it runs ahead of the router by
// more than the tolerance, and the router's next surge is admitted.
//
// Cells: coordination/Shifting/ratio.lost/before, coordination/Shifting/ratio.met/before
func TestEvaluateUpdateGate_RatioLockstepDecidesWhileTheGroupReadsShifting(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 12, surge: "10%", strategy: surge, promoted: 4},
		rtr: {desired: 8, surge: "10%", strategy: surge, promoted: 1},
	}
	if got := batchGroupPhaseUnder(v1beta1.CoordinationPolicyBlueGreen, members, eng, rtr); got != v1beta1.CoordinationPhaseShifting {
		t.Fatalf("group phase %q, want %q", got, v1beta1.CoordinationPhaseShifting)
	}
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20)), components: []v1beta1.ComponentType{eng, rtr}, blueGreen: true}, members)
	c := batchClient(t, members)
	t.Run("the-leading-engine-is-held", func(t *testing.T) {
		allowed, gate, reason := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
		if allowed || gate != v1beta1.RolloutHoldGateRatio {
			t.Fatalf("allowed=%v gate=%q reason=%q, want a Ratio hold", allowed, gate, reason)
		}
		if !strings.Contains(reason, "outpace") {
			t.Errorf("reason=%q, want the lockstep's", reason)
		}
	})
	t.Run("the-lagging-router-is-admitted", func(t *testing.T) {
		if allowed, gate, reason := batchGate(t, isvc, c, rtr, workloadtypes.UpdateStrategySurgeThenDrain, 0); !allowed {
			t.Fatalf("held under %q with %q, want the surge admitted", gate, reason)
		}
	})
}

// TestEvaluateUpdateGate_RatioGateDecidesBesideAFailedMember asks the ratio
// gate while the group reads Failed: 12 engines with 4 on the new version
// beside 8 routers with 1, both SurgeThenDrain under maintainRatio at 20,
// and one router Instance whose surge toward the new version ended Failed
// (the retry schedule holds it). The group phase is the Failed rollup under
// every policy. The gate still answers the other starts: the engine's next
// surge is held because it runs ahead of the router by more than the
// tolerance, with the failed Instance counting for nothing on the router's
// side, and the router's next surge on another Instance is admitted.
//
// Cells: coordination/Failed/ratio.lost/before, coordination/Failed/ratio.met/before
func TestEvaluateUpdateGate_RatioGateDecidesBesideAFailedMember(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 12, surge: "10%", strategy: surge, promoted: 4},
		rtr: {desired: 8, surge: "10%", strategy: surge, promoted: 1, failed: 1},
	}
	for _, policy := range []v1beta1.CoordinationPolicy{v1beta1.CoordinationPolicyRollingUpdate, v1beta1.CoordinationPolicyBlueGreen} {
		if got := batchGroupPhaseUnder(policy, members, eng, rtr); got != v1beta1.CoordinationPhaseFailed {
			t.Fatalf("%s group phase %q, want %q", policy, got, v1beta1.CoordinationPhaseFailed)
		}
	}
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20)), components: []v1beta1.ComponentType{eng, rtr}}, members)
	c := batchClient(t, members)
	t.Run("the-leading-engine-is-held", func(t *testing.T) {
		allowed, gate, reason := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
		if allowed || gate != v1beta1.RolloutHoldGateRatio {
			t.Fatalf("allowed=%v gate=%q reason=%q, want a Ratio hold", allowed, gate, reason)
		}
		if !strings.Contains(reason, "outpace") {
			t.Errorf("reason=%q, want the lockstep's", reason)
		}
	})
	t.Run("the-lagging-router-is-admitted", func(t *testing.T) {
		if allowed, gate, reason := batchGate(t, isvc, c, rtr, workloadtypes.UpdateStrategySurgeThenDrain, 0); !allowed {
			t.Fatalf("held under %q with %q, want the surge admitted", gate, reason)
		}
	})
}

// mkRatioLockstepFixture is mkRatioProgressFixture with the group's
// maxUnavailable set to one, the budget a drain-first or in-place roll
// takes one pod at a time under: a step the ratio gate admits must also
// pass the unavailability gate for a row to read "allowed" end to end.
func mkRatioLockstepFixture(tol, origE, newE, origD, newD int32) *v1beta1.InferenceService {
	isvc := mkRatioProgressFixture(tol, origE, newE, origD, newD)
	mu := intstr.FromInt(1)
	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = &mu
	return pinActiveRun(isvc) // re-pin so the recorded plan carries the budget the fixture declares
}

// TestEvaluateUpdateGate_LockstepHoldsEveryStrategy pins the new-revision
// lockstep on the drain-first and in-place paths, beside the surge path
// TestEvaluateUpdateGate_RatioBalancedHoldsLeadingComponent covers. The
// story: 8 engine and 8 router Instances in one RatioBalanced group with a
// tolerance of 20 percent, a pair the batch step does not govern, both
// rolling one pod at a time; the engine's replacements are Ready in
// seconds, the router's in minutes. Between two steps serving is back at
// 8:8 for both Components, so the serving band alone admits every engine
// step; only the lockstep can hold the engine while the router lags. Each
// row reads "engine at newE/origE rolled, router at newR/origR; may `comp`
// start its next step?" through the production decision site, once per
// lifecycle strategy.
func TestEvaluateUpdateGate_LockstepHoldsEveryStrategy(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	strategies := []workloadtypes.UpdateStrategyType{
		workloadtypes.UpdateStrategyRecreatePod,
		workloadtypes.UpdateStrategyInPlaceIfPossible,
		workloadtypes.UpdateStrategyInPlaceOnly,
		workloadtypes.UpdateStrategySurgeThenDrain,
	}
	cases := []struct {
		name                     string
		tol                      int32
		origE, newE, origR, newR int32
		comp                     v1beta1.ComponentType
		wantAllowed              bool
	}{
		{ // The story's end state: the engine finished while the router is at 3 of 8.
			name: "8:8 tol=20 engine 8 of 8 ahead of router 3 of 8 - engine held", tol: 20,
			origE: 8, newE: 8, origR: 8, newR: 3, comp: eng, wantAllowed: false,
		},
		{ // The lagging router always proceeds, so the pair converges.
			name: "8:8 tol=20 router 3 of 8 behind engine 8 of 8 - router proceeds", tol: 20,
			origE: 8, newE: 8, origR: 8, newR: 3, comp: rtr, wantAllowed: true,
		},
		{ // One step ahead (12.5 points) is inside a 20 percent band.
			name: "8:8 tol=20 engine 4 of 8 vs router 3 of 8 - engine proceeds", tol: 20,
			origE: 8, newE: 4, origR: 8, newR: 3, comp: eng, wantAllowed: true,
		},
		{ // Two steps ahead (25 points) is past it: the engine waits here.
			name: "8:8 tol=20 engine 5 of 8 vs router 3 of 8 - engine held", tol: 20,
			origE: 8, newE: 5, origR: 8, newR: 3, comp: eng, wantAllowed: false,
		},
		{ // Symmetric start: nobody leads, so either side may go first.
			name: "8:8 tol=20 both at 0 of 8 - engine's first step allowed", tol: 20,
			origE: 8, newE: 0, origR: 8, newR: 0, comp: eng, wantAllowed: true,
		},
		{
			name: "8:8 tol=20 both at 0 of 8 - router's first step allowed", tol: 20,
			origE: 8, newE: 0, origR: 8, newR: 0, comp: rtr, wantAllowed: true,
		},
		{ // Asymmetric 4:2 rolls in FRACTION lockstep: 2 of 4 and 1 of 2 are level.
			name: "4:2 tol=25 both at 50 percent - engine proceeds", tol: 25,
			origE: 4, newE: 2, origR: 2, newR: 1, comp: eng, wantAllowed: true,
		},
		{
			name: "4:2 tol=25 engine 50 percent ahead of router 0 - engine held", tol: 25,
			origE: 4, newE: 2, origR: 2, newR: 0, comp: eng, wantAllowed: false,
		},
		{ // No false hold at the finish: a fully rolled peer stops pacing.
			name: "8:8 tol=20 router done - engine's last step allowed", tol: 20,
			origE: 8, newE: 7, origR: 8, newR: 8, comp: eng, wantAllowed: true,
		},
	}
	for _, strategy := range strategies {
		for _, tc := range cases {
			t.Run(string(strategy)+"/"+tc.name, func(t *testing.T) {
				isvc := mkRatioLockstepFixture(tc.tol, tc.origE, tc.newE, tc.origR, tc.newR)
				client := fakeClientForISVC(isvc)
				allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, tc.comp, "", forwardTarget(isvc, tc.comp), nil, GroupDefaults{},
					strategy, 0, 0)
				if allowed != tc.wantAllowed {
					t.Fatalf("allowed=%v want %v (gate=%q reason=%q)", allowed, tc.wantAllowed, gate, reason)
				}
				if allowed {
					return
				}
				if gate != v1beta1.RolloutHoldGateRatio {
					t.Errorf("hold gate=%q want %q (reason=%q)", gate, v1beta1.RolloutHoldGateRatio, reason)
				}
				if !strings.Contains(reason, "outpace") {
					t.Errorf("the hold must name the lockstep (a lead past the peer's new-revision progress); got reason=%q", reason)
				}
			})
		}
	}
}

// TestEvaluateSurge_DrainLockstep pins the lockstep on the drain branch of
// EvaluateSurge itself, with serving full on both sides (the picture
// between two drain-first steps, which the band reads as balanced): the
// Component ahead of its peer by more than the band is refused with the
// lockstep reason before the band is consulted, the lagging peer's drain
// is admitted by the band, and a fully rolled peer stops pacing.
func TestEvaluateSurge_DrainLockstep(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(20),
	}
	state := func(newE, newD int32) RatioState {
		return RatioState{
			Original: map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
			Serving:  map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
			NewPods:  map[v1beta1.ComponentType]int32{eng: newE, dec: newD},
		}
	}
	if d := EvaluateSurge(pacing, state(5, 3), eng, -1); d.AllowedSurgeDelta != 0 || !d.SkewRejected ||
		d.Reason != "drain would outpace peer new-revision rollout past tolerance" {
		t.Errorf("engine 5 of 8 against decoder 3 of 8 at tol 20 must be held by the lockstep; got %+v", d)
	}
	if d := EvaluateSurge(pacing, state(5, 3), dec, -1); d.AllowedSurgeDelta != -1 || d.Reason != "drain within tolerance" {
		t.Errorf("the lagging decoder's drain must be admitted by the band; got %+v", d)
	}
	if d := EvaluateSurge(pacing, state(4, 3), eng, -1); d.AllowedSurgeDelta != -1 {
		t.Errorf("engine one step ahead (4 of 8 against 3 of 8) is inside a 20 percent band; got %+v", d)
	}
	if d := EvaluateSurge(pacing, state(7, 8), eng, -1); d.AllowedSurgeDelta != -1 {
		t.Errorf("a fully rolled decoder must not hold the engine's last drain; got %+v", d)
	}
}

// TestLockstepHold pins the in-place consult: an in-place start keeps its
// pod, so the serving band is waived, but the Instance still moves to the
// new revision and the lockstep alone decides. The preconditions that admit
// a step outright in EvaluateSurge admit it here too.
func TestLockstepHold(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	ratio := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(20),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
		Serving:  map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
		NewPods:  map[v1beta1.ComponentType]int32{eng: 5, dec: 3},
	}
	if held, reason := LockstepHold(ratio, state, eng); !held || !strings.Contains(reason, "outpace") {
		t.Errorf("engine 5 of 8 against decoder 3 of 8 at tol 20 must be held; got held=%v reason=%q", held, reason)
	}
	if held, reason := LockstepHold(ratio, state, dec); held {
		t.Errorf("the lagging decoder must proceed; got held reason=%q", reason)
	}
	perComponent := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingPerComponent}
	if held, _ := LockstepHold(perComponent, state, eng); held {
		t.Errorf("PerComponent pacing has no lockstep")
	}
	noTolerance := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced}
	if held, _ := LockstepHold(noTolerance, state, eng); held {
		t.Errorf("no resolved tolerance means no band to hold on")
	}
	alone := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 8},
		NewPods:  map[v1beta1.ComponentType]int32{eng: 5},
	}
	if held, _ := LockstepHold(ratio, alone, eng); held {
		t.Errorf("a single-member group has no peer to outpace")
	}
}

// TestEvaluateSurge_SurgeTiebreaker pins the surge-side tiebreaker. When the
// band is narrower than one whole pod, a surge-first roll deadlocks because the
// discrete (N+1):N step exceeds the band. A surge only ADDS capacity (it can
// NEVER starve a peer) and SurgeThenDrain drains it back, so ONE minimal +1
// surge from a balanced full-original baseline is allowed through regardless of
// overshoot magnitude. Only mid-roll / already-skewed / zero-peer baselines
// stay denied (guards (a) full-original + (b) balanced). The overshoot is NOT
// capped: a 2x-band cap would permanently wedge the unavoidable minimal
// surge at small N / tight band (N=1 2:1, tol 10% at N=4 5:4) — a roll
// that can only proceed by surging.
func TestEvaluateSurge_SurgeTiebreaker(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	cases := []struct {
		name        string
		tol         int32
		original    map[v1beta1.ComponentType]int32
		serving     map[v1beta1.ComponentType]int32
		comp        v1beta1.ComponentType
		wantAllowed bool
	}{
		// Allowed — rounding-error overshoot within 2x band:
		{ // 3:3 -> 4:3 = 1.333 <= 2x band 1.5
			name: "N=3 symmetric (ratio_n3)", tol: 25, comp: eng, wantAllowed: true,
			original: map[v1beta1.ComponentType]int32{eng: 3, dec: 3},
			serving:  map[v1beta1.ComponentType]int32{eng: 3, dec: 3},
		},
		{ // decoder 2->3, 4:3 = 1.333 within orig-2.0 2x band [1.0,3.0]
			name: "asymmetric 4:2, small decoder surges", tol: 25, comp: dec, wantAllowed: true,
			original: map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
			serving:  map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		},
		{ // decoder 2->3, 8:3 = 2.667 within orig-4.0 2x band [2.0,6.0]
			name: "asymmetric 8:2, small decoder surges", tol: 25, comp: dec, wantAllowed: true,
			original: map[v1beta1.ComponentType]int32{eng: 8, dec: 2},
			serving:  map[v1beta1.ComponentType]int32{eng: 8, dec: 2},
		},
		// A minimal +1 surge on a balanced full-original baseline is
		// allowed regardless of overshoot magnitude: a surge can't starve
		// a peer and SurgeThenDrain drains it back. A 2x-band cap would
		// leave these as permanent deadlocks, wedging a roll that can ONLY
		// proceed by surging, on both single-pod and gang shapes.
		{ // 1:1 -> 2:1 — N=1 can only roll by surging
			name: "N=1 minimal surge", tol: 25, comp: eng, wantAllowed: true,
			original: map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
			serving:  map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
		},
		{ // 4:4 tol=10 -> 5:4 — band narrower than one pod
			name: "tight tol=10 at N=4 minimal surge", tol: 10, comp: eng, wantAllowed: true,
			original: map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
			serving:  map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pacing := v1beta1.CoordinationPacing{
				Type:                  v1beta1.CoordinationPacingRatioBalanced,
				RatioTolerancePercent: int32Ptr(tc.tol),
			}
			d := EvaluateSurge(pacing, RatioState{Original: tc.original, Serving: tc.serving}, tc.comp, +1)
			got := d.AllowedSurgeDelta != 0
			if got != tc.wantAllowed {
				t.Errorf("surge allowed=%v want %v (delta=%d, reason=%q)", got, tc.wantAllowed, d.AllowedSurgeDelta, d.Reason)
			}
		})
	}
}

// TestEvaluateSurge_DrainKeepsItsOwnBounds guards that the surge tiebreaker
// did not loosen the drain direction: a drain has its own one-step rule,
// bounded to one pod of the side at a time from a fleet serving its
// reference in band. On 4:2 at tolerance 25 the decoder's drain reads 4:1,
// past twice the tolerance, and is admitted as the one step no single step
// could keep inside the tolerance, read as outside it; the same drain with
// the decoder already a pod short, or with one drain open, stays refused.
func TestEvaluateSurge_DrainKeepsItsOwnBounds(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25),
	}
	full := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		Serving:  map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
	}
	if d := EvaluateSurge(pacing, full, dec, -1); d.AllowedSurgeDelta != -1 || !d.OutsideTolerance {
		t.Errorf("the decoder's drain on 4:2 (4:1, past twice the tolerance) is the one step the band admits when none fits, read as outside the tolerance: got %+v", d)
	}
	short := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		Serving:  map[v1beta1.ComponentType]int32{eng: 4, dec: 1},
	}
	if d := EvaluateSurge(pacing, short, dec, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("a decoder already a pod short is below its reference; its drain must stay refused: got %+v", d)
	}
	open := RatioState{
		Original:        map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		Serving:         map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		InFlightUnavail: map[v1beta1.ComponentType]int32{dec: 1},
	}
	if d := EvaluateSurge(pacing, open, dec, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("a decoder with one drain open has a pod out of rotation; a second must stay refused: got %+v", d)
	}
}

// TestEvaluateSurge_DrainTiebreaker pins the one-pod allowance of the drain
// path: a drain-first roll (RecreatePod / in-place) gets exactly ONE pod
// through when a tight band otherwise permits zero whole-pod moves. Within
// twice the tolerance it is the rounding-error overshoot; past that the one
// step is admitted as outside the tolerance, a side of one included, since
// no single step of the side could ever fit. A second pod, from an
// already-skewed baseline, and a drain on a side of two short of a pod,
// which would empty it, are refused.
func TestEvaluateSurge_DrainTiebreaker(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25), // band [0.75, 1.25]; 2x band [0.5, 1.5]
	}
	cases := []struct {
		name        string
		original    map[v1beta1.ComponentType]int32
		serving     map[v1beta1.ComponentType]int32
		comp        v1beta1.ComponentType
		wantAllowed bool
		wantOutside bool
	}{
		{
			// 4/3 = 1.333 > 1.25 (strict) but <= 1.5 (2x band) from a
			// balanced 4:4 → tiebreaker allows the one pod.
			name:        "symmetric 4:4 drain — tiebreaker allows one pod",
			original:    map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
			serving:     map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
			comp:        eng,
			wantAllowed: true,
		},
		{
			// 4:1 = 4.0 > 3.0 (2x band on orig 2.0): no single step of the
			// decoder fits, so the one step is admitted and read as outside
			// the tolerance, for the event.
			name:        "asymmetric 4:2 decoder drain — the one step, outside the tolerance",
			original:    map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
			serving:     map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
			comp:        dec,
			wantAllowed: true,
			wantOutside: true,
		},
		{
			// Baseline already 3:4 (one pod out) → not in band → tiebreaker
			// refuses, bounding in-flight drains to ONE pod at a time.
			name:        "bounded — second pod from skewed 3:4 baseline denied",
			original:    map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
			serving:     map[v1beta1.ComponentType]int32{eng: 3, dec: 4},
			comp:        eng,
			wantAllowed: false,
		},
		{
			// A side of one has no step that keeps a pod serving; its one
			// drain is the drain-first step the operator chose for it.
			name:        "a side of one takes its one drain, outside the tolerance",
			original:    map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
			serving:     map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
			comp:        eng,
			wantAllowed: true,
			wantOutside: true,
		},
		{
			// A side of two serving one pod is below its reference; the
			// drain that would empty it is refused (mass-drain guard).
			name:        "zero-guard — a side of two short of a pod is never emptied",
			original:    map[v1beta1.ComponentType]int32{eng: 2, dec: 2},
			serving:     map[v1beta1.ComponentType]int32{eng: 1, dec: 2},
			comp:        eng,
			wantAllowed: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := EvaluateSurge(pacing, RatioState{Original: tc.original, Serving: tc.serving}, tc.comp, -1)
			gotAllowed := d.AllowedSurgeDelta != 0
			if gotAllowed != tc.wantAllowed || d.OutsideTolerance != tc.wantOutside {
				t.Errorf("allowed=%v want %v, outsideTolerance=%v want %v (delta=%d, skewRejected=%v, reason=%q)",
					gotAllowed, tc.wantAllowed, d.OutsideTolerance, tc.wantOutside, d.AllowedSurgeDelta, d.SkewRejected, d.Reason)
			}
		})
	}
}

// TestEvaluateUpdateGate_RecreatePodSymmetricCleared is the end-to-end
// tiebreaker regression: a RecreatePod (drain-first) roll on a
// symmetric 4:4 RatioBalanced group, with a MaxUnavailable budget so the
// unavailability gate permits the pod, must be allowed — the ratio
// tiebreaker clears the drain that would otherwise deadlock.
func TestEvaluateUpdateGate_RecreatePodSymmetricCleared(t *testing.T) {
	t.Parallel()
	isvc := mkSymmetricRatioFixture(25)
	mu := intstr.FromInt(3)
	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = &mu
	pinActiveRun(isvc) // re-pin so the recorded plan carries the budget the fixture declares
	client := fakeClientForISVC(isvc)

	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0); !allowed {
		t.Errorf("RecreatePod on symmetric 4:4 (MaxUnavailable=3) must be allowed via the tiebreaker; got denied: %s", reason)
	}
}

// TestEvaluateUpdateGate_RatioWaiverFollowsTheMechanism pins the ratio
// waiver to the mechanism the caller reports, on an engine beside a router,
// a pair the batch step does not govern. On an asymmetric 4:2 pair
// (tol 25%, band [1.5, 2.5]) a router recreate projects 4:1 = 4.0, past
// even the 2x-band tiebreaker, so a RecreatePod consult — the consult a
// gang's in-place fallback arrives as — is held on Ratio. The same
// consult as an in-place mechanism is waived, since a same-pod patch
// keeps the router's capacity, and passes on the unavailability budget.
// A recreate that stays in band (the engine's, 3:2 = 1.5) is admitted,
// so the mechanism decides which check runs, not whether the start runs.
func TestEvaluateUpdateGate_RatioWaiverFollowsTheMechanism(t *testing.T) {
	t.Parallel()
	isvc := mkRatioProgressFixture(25, 4, 0, 2, 0)
	mu := intstr.FromInt(1)
	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = &mu
	pinActiveRun(isvc) // re-pin so the recorded plan carries the budget the fixture declares
	client := fakeClientForISVC(isvc)
	rec := record.NewFakeRecorder(10)
	event := func() string {
		select {
		case e := <-rec.Events:
			return e
		default:
			return ""
		}
	}

	// RecreatePod consults the band. On 4:2 at tolerance 25 one router pod
	// out reads 4:1, past twice the tolerance, so the router's drain is the
	// one step the band admits when none fits, announced on the service; a
	// second router pod in the same pass would leave the side serving
	// nothing and is the band's to refuse.
	if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.RouterComponent, "", forwardTarget(isvc, v1beta1.RouterComponent), rec, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0); !allowed {
		t.Errorf("router RecreatePod on 4:2 tol=25%% is the one step the band admits when none fits; got held gate=%q reason=%q", gate, reason)
	}
	if e := event(); !strings.Contains(e, EventReasonRatioStepOutsideTolerance) {
		t.Errorf("the band's step outside the tolerance must be announced; got event %q", e)
	}
	if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.RouterComponent, "", forwardTarget(isvc, v1beta1.RouterComponent), rec, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 1); allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Errorf("a second router pod in the same pass must be held on Ratio (nothing would serve); got allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if e := event(); e != "" {
		t.Errorf("a held start announces nothing; got %q", e)
	}
	// An in-place start never consults the band: it is waived past it with
	// its own event, whatever the shape.
	for _, mechanism := range []workloadtypes.UpdateStrategyType{
		workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyInPlaceOnly,
	} {
		if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.RouterComponent, "", forwardTarget(isvc, v1beta1.RouterComponent), rec, GroupDefaults{},
			mechanism, 0, 0); !allowed {
			t.Errorf("router %s on 4:2 tol=25%% must be waived past the ratio gate; got held gate=%q reason=%q", mechanism, gate, reason)
		}
		if e := event(); !strings.Contains(e, EventReasonRatioGateBypassed) {
			t.Errorf("router %s: the waiver must be announced as RatioGateBypassed; got event %q", mechanism, e)
		}
	}
	if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), rec, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0); !allowed {
		t.Errorf("engine RecreatePod on 4:2 tol=25%% must be admitted (3:2 = 1.5 stays in band); got held gate=%q reason=%q", gate, reason)
	}
	if e := event(); e != "" {
		t.Errorf("a drain inside the band announces nothing; got %q", e)
	}
}

// TestEvaluateSurge_DrainTiebreaker_InFlightOpBoundsAcrossWakeups pins the
// cross-wake-up bound: when a prior recreate's drain is still in flight
// (operation-tracked InFlightUnavail=1) but the cache-derived Serving still
// over-reports a full 4:4 (the watch lag), the tiebreaker must NOT fire — it
// would let a SECOND pod drain (2:4, past the band) during a recreate burst.
// The fresh op count is what catches it; stale Serving alone does not.
func TestEvaluateSurge_DrainTiebreaker_InFlightOpBoundsAcrossWakeups(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25),
	}
	// Serving STALE-high at 4:4 (cache hasn't observed the prior drain), but
	// InFlightUnavail=1 (op-tracked: one engine pod is already mid-recreate).
	state := RatioState{
		Original:        map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
		Serving:         map[v1beta1.ComponentType]int32{eng: 4, dec: 4},
		InFlightUnavail: map[v1beta1.ComponentType]int32{eng: 1},
	}
	if d := EvaluateSurge(pacing, state, eng, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("a second drain must be denied while a prior drain is in flight "+
			"(InFlightUnavail=1), even though stale Serving shows a full 4:4; got allowed (reason=%q)", d.Reason)
	}

	// Sanity: with InFlightUnavail=0 (no prior drain), the FIRST pod IS allowed.
	state.InFlightUnavail = map[v1beta1.ComponentType]int32{}
	if d := EvaluateSurge(pacing, state, eng, -1); d.AllowedSurgeDelta == 0 {
		t.Errorf("the first drain (no in-flight op) must be allowed by the tiebreaker; got denied (reason=%q)", d.Reason)
	}
}

// Decoder surge-budget pins: a bumped SurgeThenDrain maxSurge=1 decoder
// must peak at N+1, not be clamped to N.
//
// Shape (both cases): a PD [engine, decoder] coordination group, engine
// maxSurge=50% (per-Component) and decoder SurgeThenDrain maxSurge=1, with
// the group's pacing.maxSurge left unset → defaulted to "25%". Both
// Components are bumped in the same spec update, so each
// rolls off its OWN revision and surges per its OWN budget — the documented
// per-Component surge model ("each component paces on its OWN budget, no
// cross-ratio"; a bumped SurgeThenDrain maxSurge=1 decoder surges to N+1=5).
//
// The correct decoder peak is therefore N(4) + maxSurge(1) = 5. These tests
// lock that in at the gate level: the decoder is permitted EXACTLY ONE surge
// (one extra pod alive → peak 5) and is gated from a SECOND (peak never
// reaches 6). A future change that wrongly clamped the decoder to peak 4
// (surge 0) would make
// the "allowed" assertions fail; a change that let it surge twice would make
// the "denied" assertions fail.

// mkPDGroupSurge builds the group shape for the DECODER's surge
// gate: a 2-member [engine, decoder] group with the given pacing, the group's
// pacing.MaxSurge defaulted to "25%" (= budget 1 at N=4), and a 4:4
// ObservedRatio anchor (needed by RatioBalanced; harmless for PerComponent).
// decoderSurgesInFlight controls how many decoder Instances are already on a
// surge step (Surge/SurgeDrain) from a prior wake-up.
func mkPDGroupSurge(pacingType v1beta1.CoordinationPacingType, decoderSurgesInFlight int) (*v1beta1.InferenceService, []v1beta1.OMENativeInstanceStatus) {
	groupSurge := intstr.FromString("25%") // the webhook default when maxSurge is unset
	group := v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{MaxSurge: &groupSurge},
	}
	// RatioBalanced pacing is expressed as MaintainRatio on the
	// rollingUpdate group; PerComponent is the absence of MaintainRatio.
	if pacingType == v1beta1.CoordinationPacingRatioBalanced {
		group.MaintainRatio = &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(25))}
	}

	decoderInstances := make([]v1beta1.OMENativeInstanceStatus, 0, decoderSurgesInFlight)
	for i := 0; i < decoderSurgesInFlight; i++ {
		decoderInstances = append(decoderInstances, v1beta1.OMENativeInstanceStatus{
			Index:     int32(i),
			Phase:     v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "Surge"},
		})
	}

	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{group},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 4,
						},
					},
				}},
			},
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
				v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{
					Replicas:        4,
					ServingReplicas: 4,
				}},
			},
		},
	}), decoderInstances
}

// TestDecoderSurgeBudget_RatioBalanced pins the shape: a bumped
// SurgeThenDrain maxSurge=1 decoder under RatioBalanced pacing surges EXACTLY
// once (peak N+1 = 5) and no more.
func TestDecoderSurgeBudget_RatioBalanced(t *testing.T) {
	t.Parallel()
	// First surge: no decoder surge in flight → the gate stack (CheckRatio
	// +1 projects 5:4 = 1.25, in band [0.75,1.25]; CheckSurge 0+0+1 <=
	// budget 1) must ALLOW. This is the surge that takes the decoder to
	// peak 5.
	isvc, decInsts := mkPDGroupSurge(v1beta1.CoordinationPacingRatioBalanced, 0)
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.DecoderComponent: decInsts})
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Fatalf("RatioBalanced: decoder's FIRST surge (→ peak N+1=5) must be allowed; got denied: %s", reason)
	}

	// Second surge: one decoder Instance already surging → CheckSurge
	// projects 1+0+1 = 2 > budget 1 → must DENY. This is what keeps the
	// decoder peak at 5 and not 6. (If the decoder were wrongly clamped to
	// peak 4, the first-surge assertion above would already have failed.)
	isvc, decInsts = mkPDGroupSurge(v1beta1.CoordinationPacingRatioBalanced, 1)
	client = fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.DecoderComponent: decInsts})
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); allowed {
		t.Fatalf("RatioBalanced: decoder's SECOND surge (would be peak 6 > maxSurge=1 budget) must be denied; got allowed (reason=%s)", reason)
	}
}

// TestDecoderSurgeBudget_PerComponent pins the identical shape under
// PerComponent pacing (no cross-ratio gate). The decoder still
// surges exactly once to peak 5 — governed solely by the group MaxSurge
// budget (defaulted "25%" = 1 at N=4).
func TestDecoderSurgeBudget_PerComponent(t *testing.T) {
	t.Parallel()
	isvc, decInsts := mkPDGroupSurge(v1beta1.CoordinationPacingPerComponent, 0)
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.DecoderComponent: decInsts})
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Fatalf("PerComponent: decoder's FIRST surge (→ peak N+1=5) must be allowed; got denied: %s", reason)
	}

	isvc, decInsts = mkPDGroupSurge(v1beta1.CoordinationPacingPerComponent, 1)
	client = fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.DecoderComponent: decInsts})
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); allowed {
		t.Fatalf("PerComponent: decoder's SECOND surge (would be peak 6 > maxSurge=1 budget) must be denied; got allowed (reason=%s)", reason)
	}
}

// TestDecoderSurgeBudget_InWakeUpDeltaGatesSecondSurge guards the
// within-wake-up tally path: even before status reflects the first surge, the
// dispatcher threads inFlightSurge into the gate, so a second surge in the
// SAME wake-up (inFlightSurge=1) is denied. This is the other half of
// "decoder peak never exceeds 5" — the stale-snapshot hole that would
// otherwise let the dispatcher fire two decoder surges in one pass.
func TestDecoderSurgeBudget_InWakeUpDeltaGatesSecondSurge(t *testing.T) {
	t.Parallel()
	for _, pt := range []v1beta1.CoordinationPacingType{
		v1beta1.CoordinationPacingRatioBalanced,
		v1beta1.CoordinationPacingPerComponent,
	} {
		isvc, decInsts := mkPDGroupSurge(pt, 0)
		client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.DecoderComponent: decInsts})
		// inFlightSurge=1 → CheckSurge projects 0+1+1 = 2 > budget 1.
		if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{},
			workloadtypes.UpdateStrategySurgeThenDrain, 1, 0); allowed {
			t.Errorf("pacing=%s: a second decoder surge in one wake-up (inFlightSurge=1, budget=1) must be denied; got allowed (reason=%s)", pt, reason)
		}
	}
}

// mkGangSurgeFixture builds a symmetric engine 2 : decoder 2 RatioBalanced
// group (tol 25%, band [0.75, 1.25]) where ENGINE is mid multi-node (gang)
// SurgeThenDrain: its surge-target Instance has a full, serving gang, so the
// status aggregator counts it and engine ServingReplicas reads N+1=3 — the
// transient surge PEAK. Decoder is at steady N=2.
//
// For a single-pod Component the surge flip is atomic within one reconcile,
// so ServingReplicas never reports N+1 across a status write; for a gang the
// surge gang lingers serving alongside the source, so the gate genuinely
// observes the peak. The gate must treat that peak as the transient surge
// headroom it is — NOT durable serving capacity a drain may eat into.
func mkGangSurgeFixture() (*v1beta1.InferenceService, []v1beta1.OMENativeInstanceStatus) {
	engineInstances := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			PodCount: 2, ServingPodCount: 2,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate, Step: "Surge",
				SurgeIndex: int32Ptr(3)}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 2, ServingPodCount: 2},
		// A gang short of a serving member: not counted in ServingReplicas,
		// so the engine's steady serving is one below its reference.
		{Index: 2, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 2, ServingPodCount: 1},
		// Surge-target gang: full pod set, all serving →
		// counted in ServingReplicas (the N+1 peak).
		{Index: 3, Phase: v1beta1.OMENativeInstanceCreating,
			PodCount: 2, ServingPodCount: 2,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepGangSurgeTarget}},
	}
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(25))},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        3,
						ServingReplicas: 3, // two steady gangs + the surge gang = peak; the third gang is short
					},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        3,
						ServingReplicas: 3,
					},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  3,
							v1beta1.DecoderComponent: 3,
						},
					},
				}},
			},
		},
	}), engineInstances
}

// TestCheckRatioGate_GangSurgePeakDoesNotAuthorizeDrain pins multi-node
// RatioBalanced pacing during a gang surge. Engine is mid gang
// SurgeThenDrain with one of its three gangs short of a serving member, so
// its ServingReplicas reads 3 (two steady gangs and the surge gang, the
// transient PEAK) against decoder's steady 3: the inflated count looks like
// a full fleet at its reference. A drain of one engine Instance would, once
// the surge settles, leave engine at 1 : decoder 3 = ratio 3.0 vs the 1:1
// anchor — far past the 25% band. The gate must REJECT the drain.
//
// Counting the surge peak as durable serving would read 3:3 at the
// reference and let the one-pod allowance take the drain (2:3 = 1.5 is
// within twice the tolerance). The gate nets the in-flight gang-surge peak
// out, sees the engine at 2 of its 3, below its reference, and a -1 drain
// projects 1:3 (out of band) → DENIED. Single-pod is unaffected: it has no
// GangSurgeTarget Instance, so nothing is netted.
func TestCheckRatioGate_GangSurgePeakDoesNotAuthorizeDrain(t *testing.T) {
	t.Parallel()
	isvc, engInsts := mkGangSurgeFixture()
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0, engInsts...)
	if allowed {
		t.Fatalf("a drain on an engine whose serving is inflated by an in-flight "+
			"gang surge (peak 3 over steady 2 of 3) must be DENIED — once the surge "+
			"settles the drain leaves 1:3 (ratio 3.0 vs 1:1 anchor, >25%% band); "+
			"got allowed (reason=%q)", reason)
	}
}

// TestUnavailableInFlight_GangSurgeTargetNotCountedUnavailable pins that a
// gang surge TARGET Instance (Step=GangSurgeTarget) is NOT counted as
// unavailable-in-flight — it ADDS a replacement gang, it does not pull one
// from rotation. Counting it would poison the drain-side tiebreaker's
// "no pod already out of rotation" guard during every gang surge.
func TestUnavailableInFlight_GangSurgeTargetNotCountedUnavailable(t *testing.T) {
	t.Parallel()
	statuses := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Operation: &v1beta1.InstanceOperation{Step: "Surge"}},
		{Index: 1, Operation: &v1beta1.InstanceOperation{Step: workloadtypes.UpdateStepGangSurgeTarget}},
		{Index: 2, Operation: &v1beta1.InstanceOperation{Step: "Drain"}},
	}
	if got := unavailableInFlight(statuses); got != 1 {
		t.Fatalf("only the Drain Instance is unavailable-in-flight; Surge and "+
			"GangSurgeTarget add/keep capacity: want 1, got %d", got)
	}
}

// mkGangSurgeDrainedFixture is mkGangSurgeFixture advanced one step: the
// engine surge source (idx 0) has been DRAINED from serving (gangSurgeUpdate
// flipped it serving=False before deletion), so engine ServingReplicas reads
// the STEADY N=2 (idx1 serving + the surge target idx2 serving). The target
// still carries its GangSurgeTarget marker — it isn't promoted/removed until a
// later reconcile. Decoder is at steady N=2. This is the post-drain / pre-
// promote window where there is NO peak left to net out.
func mkGangSurgeDrainedFixture() (*v1beta1.InferenceService, []v1beta1.OMENativeInstanceStatus) {
	engineInstances := []v1beta1.OMENativeInstanceStatus{
		// Source: drained from serving (0/2), delete pending.
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			PodCount: 2, ServingPodCount: 0,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate, Step: "Surge",
				SurgeIndex: int32Ptr(2)}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 2, ServingPodCount: 2},
		// Surge target still serving + still marked, but its
		// source has drained → it IS the steady serving slot.
		{Index: 2, Phase: v1beta1.OMENativeInstanceCreating,
			PodCount: 2, ServingPodCount: 2,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepGangSurgeTarget}},
	}
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(25))},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        2,
						ServingReplicas: 2, // source drained → steady N, NOT a peak
					},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{
						Replicas:        2,
						ServingReplicas: 2,
					},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  2,
							v1beta1.DecoderComponent: 2,
						},
					},
				}},
			},
		},
	}), engineInstances
}

// TestCheckRatioGate_DrainedGangSurgeNotANetTrough: the gate nets the
// gang-surge PEAK (replacement serving beside the not-yet-drained
// source) out of its serving view. Netting it UNCONDITIONALLY — still
// subtracting the target after gangSurgeUpdate drained the source from
// serving — makes the gate see N-1 in the post-drain / pre-promote
// window: a phantom TROUGH, even though ServingReplicas has already
// collapsed to the steady N. With engine and decoder gangs flipping at
// staggered times, that N-1 read swings the live ratio to 2:1 / 1:2.
//
// Here engine is in that window: source drained (0/2), target serving (2/2) →
// engine's STEADY serving is N=2, equal to decoder. A DECODER drain takes the
// true 2:2 to engine 2 : decoder 1 = ratio 2.0 vs the 1:1 anchor — past twice
// the 25% band — so it is the one step the band admits when no single step
// fits, read as outside the tolerance and named at 2:2.
//
// Netting the still-marked target out of engine's serving would read
// engine=1, and a decoder -1 would project 1:1 (in band) → admitted as a
// drain within tolerance, driving the very trough this proves. Because the
// target's source is not serving, nothing is netted: engine reads the steady
// 2, and the decoder drain is admitted by the one-step rule at 2:2, not read
// as within tolerance.
func TestCheckRatioGate_DrainedGangSurgeNotANetTrough(t *testing.T) {
	t.Parallel()
	isvc, engInsts := mkGangSurgeDrainedFixture()
	if got := servingSurgePeakInFlight(engInsts); got != 0 {
		t.Fatalf("once the surge source is drained the target is the steady "+
			"serving slot, not a peak: want servingSurgePeakInFlight=0, got %d", got)
	}
	// The gang-surge instance detail lives on the engine IR; overlay it there
	// (not the queried decoder) so the gate nets engine's serving correctly.
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.EngineComponent: engInsts})
	allowed, reason := ResolveGateContext(context.Background(), client, isvc, v1beta1.DecoderComponent).CheckRatio(0, 0, -1)
	want := "decoder 1 of 2 serving after the drain; no single step fits tolerance 25 at 2:2; admitting one"
	if !allowed || reason != want {
		t.Fatalf("a decoder drain against an engine at its STEADY N=2 (surge "+
			"source already drained) is the one step the band admits at 2:2; "+
			"a phantom N-1 trough would read it as within tolerance at 1:2: "+
			"got allowed=%v reason=%q, want %q", allowed, reason, want)
	}
}

// CheckRatioGate, CheckUnavailabilityGate, and CheckSurgeGate are
// test-only shims preserving the (isvc, component, inFlightDelta) call
// shape the gate unit tests exercise. The production package-level
// wrappers were removed (zero production callers — the dispatcher uses
// the GateContext-aware methods via EvaluateUpdateGate); these helpers
// keep the per-gate band-math coverage by delegating to the same
// GateContext methods the wrappers did.
func CheckRatioGate(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, inFlightDelta int32, insts ...v1beta1.OMENativeInstanceStatus) (bool, string) {
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{component: insts})
	return ResolveGateContext(context.Background(), client, isvc, component).CheckRatio(0, inFlightDelta, -1)
}

func CheckUnavailabilityGate(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, inFlightDelta int32, insts ...v1beta1.OMENativeInstanceStatus) (bool, string) {
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{component: insts})
	return ResolveGateContext(context.Background(), client, isvc, component).CheckUnavailability(inFlightDelta)
}

func CheckSurgeGate(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, inFlightDelta int32, insts ...v1beta1.OMENativeInstanceStatus) (bool, string) {
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{component: insts})
	return ResolveGateContext(context.Background(), client, isvc, component).CheckSurge(inFlightDelta)
}

// The fail-closed trio: a transient IR read error must DENY, not read as "no
// observation yet". RatioBalanced also denies a missing member IR because its
// cross-Component decision requires a complete view. The single-Component
// surge and unavailability gates retain their first-observation behavior.

func TestCheckRatio_ReadErrorFailsClosed(t *testing.T) {
	t.Parallel()
	isvc := mkPDFixture(nil)
	reader := &failingIRClient{Client: fakeClientForISVC(isvc)}
	allowed, reason := ResolveGateContext(context.Background(), reader, isvc, v1beta1.EngineComponent).CheckRatio(0, 0, -1)
	if allowed {
		t.Fatalf("ratio gate must fail closed on IR read error: %s", reason)
	}
	if !strings.Contains(reason, "failing closed") {
		t.Errorf("denial reason should mark the degraded read: %s", reason)
	}
}

func TestCheckUnavailability_ReadErrorFailsClosed(t *testing.T) {
	t.Parallel()
	mu := intstr.FromInt32(2)
	isvc := mkUnavailFixture(&mu)
	reader := &failingIRClient{Client: fakeClientForISVC(isvc)}
	allowed, reason := ResolveGateContext(context.Background(), reader, isvc, v1beta1.EngineComponent).CheckUnavailability(0)
	if allowed {
		t.Fatalf("unavailability gate must fail closed on IR read error: %s", reason)
	}
	if !strings.Contains(reason, "failing closed") {
		t.Errorf("denial reason should mark the degraded read: %s", reason)
	}
}

func TestCheckSurge_ReadErrorFailsClosed(t *testing.T) {
	t.Parallel()
	ms := intstr.FromInt32(2)
	isvc := mkSurgeFixture(&ms)
	reader := &failingIRClient{Client: fakeClientForISVC(isvc)}
	allowed, reason := ResolveGateContext(context.Background(), reader, isvc, v1beta1.EngineComponent).CheckSurge(0)
	if allowed {
		t.Fatalf("surge gate must fail closed on IR read error: %s", reason)
	}
	if !strings.Contains(reason, "failing closed") {
		t.Errorf("denial reason should mark the degraded read: %s", reason)
	}
}

// TestEvaluateUpdateGate_PlanGateHoldsWithoutRun pins the run-model ordering
// invariant: a Component in a declared rollout group takes no updates until a
// run pins the effective plan — the gate denies with RolloutHoldGatePlan.
// Pinning the run restores the normal allowed path.
func TestEvaluateUpdateGate_PlanGateHoldsWithoutRun(t *testing.T) {
	t.Parallel()
	isvc := mkUnavailFixture(iosInt(1))
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 5, ReadyReplicas: 5, ServingReplicas: 5},
		},
	}
	isvc.Status.Rollout = nil // no run pinned yet
	client := fakeClientForISVC(isvc)

	allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if allowed {
		t.Fatalf("a grouped Component without an active run must be denied, got allowed (reason=%q)", reason)
	}
	if gate != v1beta1.RolloutHoldGatePlan {
		t.Fatalf("denial must name the plan gate, got gate=%q reason=%q", gate, reason)
	}

	pinActiveRun(isvc)
	allowed, gate, reason = EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if !allowed {
		t.Fatalf("with the run pinned the normal gate path must allow, got denied: gate=%q reason=%q", gate, reason)
	}
}

// TestResolveGateContext_HoldsWithoutActiveRun pins the GateContext surface of
// the same invariant: group membership with no active run resolves to a Hold
// (not a ShortCircuit, not a resolved group).
func TestResolveGateContext_HoldsWithoutActiveRun(t *testing.T) {
	t.Parallel()
	isvc := mkUnavailFixture(iosInt(1))
	isvc.Status.Rollout = nil
	ctx := ResolveGateContext(context.Background(), nil, isvc, v1beta1.EngineComponent)
	if !ctx.Hold || ctx.ShortCircuit {
		t.Fatalf("grouped Component without a run: want Hold=true ShortCircuit=false, got %+v", ctx)
	}
	if ctx.HoldReason == "" {
		t.Fatal("Hold must carry an operator-facing reason")
	}
	// A Component outside every group is not held — it is outside the run.
	ctx = ResolveGateContext(context.Background(), nil, isvc, v1beta1.RouterComponent)
	if ctx.Hold || !ctx.ShortCircuit {
		t.Fatalf("ungrouped Component: want ShortCircuit (not Hold), got %+v", ctx)
	}
}

// The ratio tolerance can admit a single drain when no whole step fits.

// drainFirstRoll plays a roll in which every side recreates one Instance at
// a time through the serving band alone, the way a prefill/decode pair rolls
// where the batch step does not govern it. Each round asks for one drain of
// each side in order; an admitted drain's replacement serves before the next
// question, so serving is back at the reference between steps and only the
// new-revision counts move. The play stops when every side is on the new
// revision or a whole round admits nothing. It returns the admitted starts
// in order, the decision that admitted each side's first start, and the
// last refusal of each side.
func drainFirstRoll(pacing v1beta1.CoordinationPacing, state RatioState, order []v1beta1.ComponentType) (starts []string, first map[v1beta1.ComponentType]RatioDecision, holds map[v1beta1.ComponentType]string) {
	first = map[v1beta1.ComponentType]RatioDecision{}
	holds = map[v1beta1.ComponentType]string{}
	var total int32
	for _, n := range state.Original {
		total += n
	}
	for round := int32(0); round <= total; round++ {
		moved := false
		for _, c := range order {
			if state.NewPods[c] >= state.Original[c] {
				continue
			}
			d := EvaluateSurge(pacing, state, c, -1)
			if d.AllowedSurgeDelta == 0 {
				holds[c] = d.Reason
				continue
			}
			if _, seen := first[c]; !seen {
				first[c] = d
			}
			delete(holds, c)
			state.NewPods[c]++
			starts = append(starts, string(c))
			moved = true
		}
		if !moved || int32(len(starts)) == total {
			break
		}
	}
	return starts, first, holds
}

func ratioBalancedAt(tolerance int32) v1beta1.CoordinationPacing {
	return v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(tolerance)}
}

// balancedFleet is a group serving every Instance of the counts the spec
// asks for, nothing on the new revision yet, with the reference already
// following those counts.
func balancedFleet(counts map[v1beta1.ComponentType]int32) RatioState {
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{},
		Current:  map[v1beta1.ComponentType]int32{},
		Desired:  map[v1beta1.ComponentType]int32{},
		Serving:  map[v1beta1.ComponentType]int32{},
		NewPods:  map[v1beta1.ComponentType]int32{},
	}
	for c, n := range counts {
		state.Original[c], state.Current[c], state.Desired[c], state.Serving[c] = n, n, n, n
		state.NewPods[c] = 0
	}
	return state
}

// TestEvaluateSurge_DrainAdmitsTheOneStepWhenNoneFitsTheTolerance is a
// roll that would hold for ever: 8 prefill beside 4 decode, both recreating one
// Instance at a time under maintainRatio tolerance 20, the decode side
// scaled to 2 by its autoscaler through the scale subresource, which asks
// no admission. One decode pod out reads 8:1, 100 points off 8:2, past
// twice the tolerance, so a band with no way out would refuse every decode
// drain; the prefill side would roll two and lead by 25 points, the lockstep
// would hold it, and both sides would read rolloutHold.gate=Ratio for good.
// A hold with no way out is never the right answer: when no single step of a side fits the tolerance the
// band admits the one step, from a balanced fleet at its reference with
// nothing of that side out of rotation, and says so with the numbers. The
// lockstep still paces the sides against each other, so both finish.
//
// The same shape at 15 prefill beside 15 decode under tolerance 5 with one
// side scaled to 8 (one pod out of the smaller side reads 14 points off),
// and a side scaled to one, whose one drain leaves it serving nothing for
// the length of the recreate, the strategy the operator chose for it.
func TestEvaluateSurge_DrainAdmitsTheOneStepWhenNoneFitsTheTolerance(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pictures := []struct {
		name       string
		tolerance  int32
		counts     map[v1beta1.ComponentType]int32
		side       v1beta1.ComponentType
		wantReason string
	}{
		{
			name: "8 prefill beside 4 decode, the decoder scaled to 2, tolerance 20", tolerance: 20,
			counts: map[v1beta1.ComponentType]int32{eng: 8, dec: 2}, side: dec,
			wantReason: "decoder 1 of 2 serving after the drain; no single step fits tolerance 20 at 8:2; admitting one",
		},
		{
			name: "15 prefill beside 15 decode, the decoder scaled to 8, tolerance 5", tolerance: 5,
			counts: map[v1beta1.ComponentType]int32{eng: 15, dec: 8}, side: dec,
			wantReason: "decoder 7 of 8 serving after the drain; no single step fits tolerance 5 at 15:8; admitting one",
		},
		{
			name: "15 prefill beside 15 decode, the prefill side scaled to 8, tolerance 5", tolerance: 5,
			counts: map[v1beta1.ComponentType]int32{eng: 8, dec: 15}, side: eng,
			wantReason: "engine 7 of 8 serving after the drain; no single step fits tolerance 5 at 8:15; admitting one",
		},
		{
			name: "6 prefill beside 2 decode, the decoder scaled to 1, tolerance 20", tolerance: 20,
			counts: map[v1beta1.ComponentType]int32{eng: 6, dec: 1}, side: dec,
			wantReason: "decoder 0 of 1 serving after the drain; no single step fits tolerance 20 at 6:1; admitting one",
		},
	}
	for _, p := range pictures {
		t.Run(p.name, func(t *testing.T) {
			total := p.counts[eng] + p.counts[dec]
			starts, first, holds := drainFirstRoll(ratioBalancedAt(p.tolerance), balancedFleet(p.counts), []v1beta1.ComponentType{eng, dec})
			if int32(len(starts)) != total {
				t.Fatalf("the roll stopped after %d of %d starts (%s); engine holds on %q, decoder holds on %q",
					len(starts), total, strings.Join(starts, ","), holds[eng], holds[dec])
			}
			d := first[p.side]
			if d.Reason != p.wantReason {
				t.Errorf("the %s side's first drain must be admitted with the numbers: got %q, want %q", p.side, d.Reason, p.wantReason)
			}
			if !d.OutsideTolerance {
				t.Errorf("the %s side's first drain leaves the tolerance and must be read so, for the event: %+v", p.side, d)
			}
			other := eng
			if p.side == eng {
				other = dec
			}
			if first[other].OutsideTolerance {
				t.Errorf("the %s side has a step inside the tolerance or within twice it and must not be read as outside: %+v", other, first[other])
			}
		})
	}
}

// TestEvaluateSurge_TheAdmittedStepIsOneAtATime holds the admitted step to
// the bounds the band's one-pod allowance has always had: one pod of the
// side out at a time, from a fleet serving its reference in band. 8 prefill
// beside 2 decode under tolerance 20, the decoder's first drain open.
func TestEvaluateSurge_TheAdmittedStepIsOneAtATime(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := ratioBalancedAt(20)
	counts := map[v1beta1.ComponentType]int32{eng: 8, dec: 2}

	open := balancedFleet(counts)
	open.Serving[dec] = 1
	open.InFlightUnavail = map[v1beta1.ComponentType]int32{dec: 1}
	if d := EvaluateSurge(pacing, open, dec, -1); d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "skew") {
		t.Errorf("a second decode drain while the first is open would empty the side; it must wait: %+v", d)
	}
	if d := EvaluateSurge(pacing, open, eng, -1); d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "skew") {
		t.Errorf("the prefill side waits for the decode replacement: 8:1 is out of band, so no balanced baseline admits its drain: %+v", d)
	}

	// The second pod of one pass: the caller nets its own drain out of the
	// baseline before the rows record it.
	samePass := balancedFleet(counts)
	samePass.Serving[dec] = 1
	if d := EvaluateSurge(pacing, samePass, dec, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("the second decode pod of one pass sees a baseline below the reference and must be refused: %+v", d)
	}

	// A side short of a pod with nothing in flight: the repair brings the
	// pod back; the roll does not take the other one down.
	short := balancedFleet(counts)
	short.Serving[dec] = 1
	short.Current[dec] = 2
	if d := EvaluateSurge(pacing, short, dec, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("a decode side serving 1 of 2 with no drain open is not at its reference; its drain must wait for the repair: %+v", d)
	}

	// The reference still at the old counts, one ISVC pass after the scale:
	// the fleet reads skewed against 8:4 and nothing is admitted until the
	// reference follows the spec.
	stale := balancedFleet(counts)
	stale.Original = map[v1beta1.ComponentType]int32{eng: 8, dec: 4}
	if d := EvaluateSurge(pacing, stale, dec, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("against a reference of 8:4 the fleet at 8:2 is out of band, so the one step waits for the reference to follow the spec: %+v", d)
	}
}

// TestEvaluateUpdateGate_AnnouncesTheStepOutsideTheTolerance asks the
// production decision site on the wiring that reaches the band:
// 8 prefill patched in place beside 2 decode recreated one at a time, one
// rollingUpdate group under maintainRatio tolerance 20, the reference at
// 8:2. Two prefill Instances are on the new revision, so the lockstep holds
// the prefill side (25 points ahead of 0 of 2). The decode side's first
// drain is admitted and the service gets a RatioStepOutsideTolerance event
// with the numbers; a second decode drain in the same pass is refused and
// raises nothing.
func TestEvaluateUpdateGate_AnnouncesTheStepOutsideTheTolerance(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 8, step: "1", strategy: v1beta1.UpdateStrategyInPlaceIfPossible, promoted: 2},
		dec: {desired: 2, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", tolerance: ptr.To(int32(20))}, members)
	c := batchClient(t, members)
	rec := record.NewFakeRecorder(10)
	ask := func(comp v1beta1.ComponentType, mechanism workloadtypes.UpdateStrategyType, inFlightUnavail int32) (bool, v1beta1.RolloutHoldGate, string) {
		return EvaluateUpdateGate(context.Background(), c, isvc, comp, "", forwardTarget(isvc, comp), rec, GroupDefaults{}, mechanism, 0, inFlightUnavail)
	}
	event := func() string {
		select {
		case e := <-rec.Events:
			return e
		default:
			return ""
		}
	}

	if allowed, gate, reason := ask(eng, workloadtypes.UpdateStrategyInPlaceIfPossible, 0); allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
		t.Fatalf("the prefill side at 2 of 8 beside 0 of 2 decode leads by 25 points and must wait: allowed=%v gate=%s reason=%q", allowed, gate, reason)
	}
	if e := event(); e != "" {
		t.Fatalf("a held start raises nothing: %q", e)
	}

	allowed, gate, reason := ask(dec, workloadtypes.UpdateStrategyRecreatePod, 0)
	if !allowed {
		t.Fatalf("the decode side's first drain is the one step the band admits when none fits the tolerance: gate=%s reason=%q", gate, reason)
	}
	want := fmt.Sprintf("%s: decoder 1 of 2 serving after the drain; no single step fits tolerance 20 at 8:2; admitting one", EventReasonRatioStepOutsideTolerance)
	if e := event(); !strings.Contains(e, want) {
		t.Fatalf("the service must get the event with the numbers: got %q, want it to contain %q", e, want)
	}

	if allowed, gate, reason := ask(dec, workloadtypes.UpdateStrategyRecreatePod, 1); allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("a second decode drain in the same pass would empty the side and must be refused: allowed=%v gate=%s reason=%q", allowed, gate, reason)
	}
	if e := event(); e != "" {
		t.Fatalf("a refused drain raises nothing: %q", e)
	}
}

// TestCheckRatio_TheOneStepWaitsForTheReferenceToFollowTheSpec is the pass
// between the scale and the reference rewrite: the decoder of 8 prefill and
// 4 decode is scaled to 2, the fleet serves 8:2, and the group status still
// records 8:4. Against the stale reference the fleet reads out of band, so
// no step is admitted; once the ISVC pass rewrites the reference to 8:2 the
// decode side's drain is the one step the band admits. The ratio consult is
// asked directly, as on a pair the batch step does not govern.
func TestCheckRatio_TheOneStepWaitsForTheReferenceToFollowTheSpec(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	isvc := mkRatioPairFixture(20, map[v1beta1.ComponentType]int32{eng: 8, dec: 4}, map[v1beta1.ComponentType]v1beta1.LifecycleStatus{
		eng: {Replicas: 8, ServingReplicas: 8, UpdatedReplicas: 0},
		dec: {Replicas: 2, ServingReplicas: 2, UpdatedReplicas: 0},
	})
	client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{eng: int32Ptr(8), dec: int32Ptr(2)}, nil)

	if allowed, reason := ResolveGateContext(context.Background(), client, isvc, dec).CheckRatio(0, 0, -1); allowed || !strings.Contains(reason, "skew") {
		t.Fatalf("against the stale 8:4 the fleet at 8:2 is out of band and the decode drain waits: allowed=%v reason=%q", allowed, reason)
	}

	g := ratioGroup(eng, dec)
	obs, err := buildGroupObservation(context.Background(), client, isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	state := buildRatioState(isvc, g, obs, map[v1beta1.ComponentType]map[string]int32{})
	if state.Original[eng] != 8 || state.Original[dec] != 2 {
		t.Fatalf("the reference must follow the scale to 8:2; got %v", state.Original)
	}
	isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original = state.Original

	allowed, reason := ResolveGateContext(context.Background(), client, isvc, dec).CheckRatio(0, 0, -1)
	if !allowed || reason != "decoder 1 of 2 serving after the drain; no single step fits tolerance 20 at 8:2; admitting one" {
		t.Fatalf("against 8:2 the decode side's first drain is the one step the band admits: allowed=%v reason=%q", allowed, reason)
	}
}

// Surge decisions account for exact tolerances and small replica counts.

// Edge-state coverage for the RatioBalanced gate: degenerate tolerance
// tolerances, members at zero serving, deliberate mid-roll scale changes,
// and anchor bookkeeping for group-membership changes.

// A zero tolerance admits only projections that exactly preserve
// the anchored ratio. The discrete surge tiebreaker still applies: a
// balanced fleet at full original serving may take exactly ONE
// transient +1 surge (a surge only adds capacity), so a SurgeThenDrain
// roll never holds forever, even under the tightest tolerance.
func TestEvaluateSurge_ZeroToleranceAllowsOnlyMinimalSurge(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(0),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 2)
	if d.AllowedSurgeDelta != 1 {
		t.Errorf("zero tolerance on a balanced 4:4 fleet: surge must be trimmed to the minimal +1 tiebreaker step; got %+v", d)
	}
}

// A zero tolerance admits the one drain no single step can keep inside it, one
// pod of the side at a time: twice zero is still zero, so the rounding-
// error allowance never fires, and the tolerance's one-step rule admits the
// drain from a balanced fleet at its reference rather than holding a
// drain-first roll for good. The second pod, from a baseline below the
// reference, is refused. Admission refuses this shape at creation; the
// gate meets it after a resize.
func TestEvaluateSurge_ZeroToleranceAdmitsTheOneDrainAtATime(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(0),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
	}
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, -1)
	if d.AllowedSurgeDelta != -1 || !d.OutsideTolerance ||
		d.Reason != "engine 3 of 4 serving after the drain; no single step fits tolerance 0 at 4:4; admitting one" {
		t.Errorf("zero tolerance admits the one drain no step keeps inside it, from a balanced 4:4, and says so: got %+v", d)
	}
	state.Serving[v1beta1.EngineComponent] = 3
	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, -1); d.AllowedSurgeDelta != 0 || !d.SkewRejected {
		t.Errorf("the second pod, from a 3:4 baseline below the reference, must be refused: got %+v", d)
	}
}

// A negative tolerance clamps to zero rather than inverting the range.
// An inverted range (low > high) would reject even the exact-ratio
// baseline and disable the surge tiebreaker; the clamp keeps the
// semantics identical to tolerance zero.
func TestEvaluateSurge_NegativeToleranceClampsToZero(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(-25),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
	}
	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 1); d.AllowedSurgeDelta != 1 {
		t.Errorf("negative tolerance must behave as zero (minimal +1 surge allowed on a balanced baseline), not as an inverted reject-all range: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, -1); d.AllowedSurgeDelta != -1 || !d.OutsideTolerance ||
		d.Reason != "engine 3 of 4 serving after the drain; no single step fits tolerance 0 at 4:4; admitting one" {
		t.Errorf("negative tolerance must behave as zero for drains too (the one drain admitted and named at tolerance 0): got %+v", d)
	}
}

// The tolerance is inclusive at its edges: a projection landing EXACTLY on
// originalRatio*(1+tolerance) passes the strict tolerance check (not the
// tiebreaker). A requested multi-pod surge is trimmed down to the
// largest delta that stays on or inside the edge.
func TestEvaluateSurge_UpperToleranceEdgeInclusiveAndTrimsDelta(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
	}
	// Requested +2 projects 6/4 = 1.5 > 1.25 (out); trimmed +1 projects
	// 5/4 = 1.25 == bandHigh (in, inclusive).
	d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 2)
	if d.AllowedSurgeDelta != 1 {
		t.Fatalf("surge must be trimmed to +1 (5/4 = 1.25 sits exactly on the tolerance edge): got %+v", d)
	}
	if d.Reason != "within tolerance" {
		t.Errorf("a projection on the inclusive tolerance edge must pass the strict tolerance check, not fall through to the tiebreaker: reason=%q", d.Reason)
	}
}

// A member at zero live serving makes every pairwise ratio against it
// undefined, and the gate fails safe: no drain of the healthy peer, no
// single-pod re-entry of the drained member. Restoring serving is the
// workload controller's job; the pacing gate only admits a step once
// the projection lands back inside the tolerance — which is why a surge
// proposal large enough to fully restore the drained member IS
// admitted.
func TestEvaluateSurge_MemberAtZeroServingFailsSafe(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25),
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 0,
		},
	}

	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, -1); d.AllowedSurgeDelta != 0 || !d.SkewRejected {
		t.Errorf("draining the healthy member while its peer serves zero must be refused: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 1); d.AllowedSurgeDelta != 0 || !d.SkewRejected {
		t.Errorf("a +1 surge of the zero-serving member projects 4:1 (outside the tolerance) and its baseline is below original, so the tiebreaker must not fire: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 4); d.AllowedSurgeDelta != 4 {
		t.Errorf("a surge proposal that fully restores the drained member projects 4:4 (within the tolerance) and must be admitted whole: got %+v", d)
	}
}

// A deliberate mid-roll scale-down of one member leaves the anchor at
// the rollout-start counts (anchor preservation is the snapshot
// contract), so the live fleet sits outside the tolerance. The gate holds
// every step that keeps or worsens the skew — including surges of the
// leading member — and admits only steps that restore the anchored
// ratio.
func TestEvaluateSurge_MidRollScaleDownHoldsUntilRatioRestored(t *testing.T) {
	t.Parallel()
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(25),
	}
	// Anchor 4:4; decoder deliberately halved to 2 live serving.
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 2,
		},
	}

	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, -1); d.AllowedSurgeDelta != 0 {
		t.Errorf("engine drain projects 3:2 (still outside the tolerance [0.75, 1.25]) and the baseline is already skewed, so it must be refused: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 1); d.AllowedSurgeDelta != 0 {
		t.Errorf("engine surge widens the skew (5:2) and the out-of-tolerance baseline disables the tiebreaker, so it must be refused: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 1); d.AllowedSurgeDelta != 0 {
		t.Errorf("a single decoder surge projects 4:3 = 1.33 (still outside the tolerance) and the below-original baseline disables the tiebreaker: got %+v", d)
	}
	if d := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 2); d.AllowedSurgeDelta != 2 {
		t.Errorf("a decoder surge restoring 4:4 lands back within the tolerance and must be admitted whole: got %+v", d)
	}
}

// An ObservedRatio whose Original map is present but EMPTY is the same
// "no snapshot yet" state as a missing ObservedRatio: the gate lets the
// step through and the next reconcile records the real anchor. Gating
// against an empty anchor would treat every member as absent and
// hold the first step of every rollout forever.
func TestCheckRatioGate_EmptyOriginalMapIsNoSnapshot(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{Replicas: 2, ServingReplicas: 2},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:          "0",
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:        v1beta1.CoordinationPolicyBlueGreen,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: map[v1beta1.ComponentType]int32{}},
				}},
			},
		},
	}
	pinActiveRun(isvc)
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Fatalf("empty Original map must read as no-snapshot-yet (allow, snapshot next pass); got denied: %s", reason)
	}
	if !strings.Contains(reason, "no ObservedRatio snapshot") {
		t.Errorf("reason should name the missing snapshot: %q", reason)
	}
}

// When a member is removed from the group, its stale anchor entry in
// ObservedRatio.Original must stop constraining the tolerance. The gate
// builds its state from the group's CURRENT membership; a departed
// member (which no longer reports serving pods) would otherwise read
// as a zero-serving peer and veto every step forever.
func TestCheckRatioGate_RemovedMemberStaleAnchorIgnored(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					// Router is no longer a member; its anchor entry below is stale.
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4},
				},
				v1beta1.DecoderComponent: {
					Lifecycle: &v1beta1.LifecycleStatus{Replicas: 2, ServingReplicas: 2},
				},
			},
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyBlueGreen,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 2,
							v1beta1.RouterComponent:  8,
						},
					},
				}},
			},
		},
	}
	pinActiveRun(isvc)
	// Engine drain projects 3:2 = 1.5, exactly the lower edge of the
	// 2.0 +/- 25% tolerance — allowed IF the stale router entry (which has no
	// serving pods) is excluded from the pairwise check.
	allowed, reason := CheckRatioGate(isvc, v1beta1.EngineComponent, 0)
	if !allowed {
		t.Fatalf("stale anchor entry for a removed member must not constrain the tolerance (engine drain 3:2 = 1.5 sits on the tolerance edge); got denied: %s", reason)
	}
}

func TestEvaluateSurge_LargeCountsIncludeTheToleranceEdge(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: int32Ptr(20)}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 300_000_000, dec: 300_000_000},
		Serving:  map[v1beta1.ComponentType]int32{eng: 359_999_999, dec: 300_000_000},
	}
	d := EvaluateSurge(pacing, state, eng, 2)
	if d.AllowedSurgeDelta != 1 || d.Reason != "within tolerance" {
		t.Fatalf("360 million engines reach the upper edge for 300 million decoders: %+v", d)
	}
}

// Each side's rollout progress depends on the ratio between the two sides.

// ratioModelSetting is one operator setting of the rule: the group's own
// tolerance, or maintainRatio left to the operator's default, and the
// prefill/decode rules beside it.
type ratioModelSetting struct {
	name      string
	tolerance *int32
	ratioRule bool
	defaults  GroupDefaults
}

// ratioModelSettings are the settings explored: a wide tolerance of
// 20; the chart's default; maintainRatio left to the operator's
// default of 5; the wide tolerance beside the chart's keepRatio
// setting; and maintainRatio with no tolerance anywhere, which disables
// the bound.
func ratioModelSettings() []ratioModelSetting {
	twenty, five := ptr.To(int32(20)), ptr.To(int32(5))
	return []ratioModelSetting{
		{name: "maintainRatio=20", tolerance: twenty},
		{name: "maintainRatio=5", tolerance: five},
		{name: "maintainRatio=default", ratioRule: true, defaults: GroupDefaults{RatioTolerancePercent: five}},
		{name: "maintainRatio=20/chart", tolerance: twenty, defaults: huntRules(true, five, v1beta1.DecoderComponent)},
		{name: "maintainRatio=none", ratioRule: true},
	}
}

// ratioModelConfig is one configuration of the pair at a reference shape,
// both sides at 10 percent, with one scale per side (by one or by half, up
// or down, on one side, both or the ratio) tried at every moment, one
// failure and the readings on.
func ratioModelConfig(family string, shape [2]int32, es, ds v1beta1.UpdateStrategyType, setting ratioModelSetting, protocol bool, router v1beta1.UpdateStrategyType) huntConfig {
	cfg := huntConfig{
		members: []huntMember{
			{comp: v1beta1.EngineComponent, desired: shape[0], strategy: es, budget: "10%"},
			{comp: v1beta1.DecoderComponent, desired: shape[1], strategy: ds, budget: "10%"},
		},
		defaults: setting.defaults, tolerance: setting.tolerance, ratioRule: setting.ratioRule, protocolChange: protocol, maxAttempts: 3,
		fails: 1, scales: 1, scaleDeltas: []int32{1, -1, 2, -2},
		probes: true, shareBound: true, ratioReadings: true,
	}
	if router != "" {
		cfg.members = append(cfg.members, huntMember{comp: v1beta1.RouterComponent, desired: 2, strategy: router, budget: "10%"})
	}
	cfg.name = family + ": " + cfg.String() + " " + setting.name
	return cfg
}

// withReferenceBehind starts the roll with the reference a resize left
// behind while the group was idle.
func withReferenceBehind(cfg huntConfig, engine, decoder int32) huntConfig {
	family, _, _ := strings.Cut(cfg.name, ": ")
	_, setting, _ := strings.Cut(cfg.name, cfg.String()+" ")
	cfg.referenceBehind = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: engine, v1beta1.DecoderComponent: decoder}
	cfg.name = family + ": " + cfg.String() + " " + setting
	return cfg
}

// ratioModelConfigs lists the configurations: the pairs the ratio rule
// reaches (one or both sides in place) at every reference shape under the
// wide tolerance, a few under the chart's default, the operator's
// default and no tolerance; the pairs the batch step governs; a protocol
// change beside the rule; the reference a resize left behind; a router
// beside the pair; and in full mode every pair, setting and shape, with
// and without a protocol change, two scales per side, and a seeded sample.
func ratioModelConfigs(full bool) []huntConfig {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	settings := ratioModelSettings()
	wide, chartDefault, operatorDefault := settings[0], settings[1], settings[2]
	rulePairs := [][2]v1beta1.UpdateStrategyType{{inPlace, inPlace}, {inPlace, recreate}, {surge, inPlace}, {recreate, inPlace}, {inPlace, surge}}
	stepPairs := [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}}
	var out []huntConfig
	if full {
		for _, shape := range batchModelShapes {
			for _, pair := range append(append([][2]v1beta1.UpdateStrategyType{}, rulePairs...), stepPairs...) {
				for _, setting := range settings {
					for _, protocol := range []bool{false, true} {
						cfg := ratioModelConfig("rule", shape, pair[0], pair[1], setting, protocol, "")
						cfg.scales = 2
						out = append(out, cfg)
					}
				}
			}
		}
	} else {
		for _, shape := range batchModelShapes {
			for _, pair := range rulePairs[:3] {
				out = append(out, ratioModelConfig("rule", shape, pair[0], pair[1], wide, false, ""))
			}
		}
		for _, shape := range [][2]int32{{12, 8}, {30, 10}, {12, 4}} {
			for _, pair := range rulePairs[3:] {
				out = append(out, ratioModelConfig("rule", shape, pair[0], pair[1], chartDefault, false, ""))
			}
		}
		for _, pair := range rulePairs[:3] {
			out = append(out, ratioModelConfig("protocol", [2]int32{12, 8}, pair[0], pair[1], wide, true, ""))
		}
		out = append(out, ratioModelConfig("protocol", [2]int32{30, 10}, surge, inPlace, wide, true, ""),
			ratioModelConfig("protocol", [2]int32{12, 4}, inPlace, surge, chartDefault, true, ""))
		for _, shape := range [][2]int32{{12, 8}, {30, 10}, {15, 15}} {
			for _, pair := range stepPairs[:2] {
				out = append(out, ratioModelConfig("step", shape, pair[0], pair[1], wide, false, ""))
			}
		}
		out = append(out,
			ratioModelConfig("chart", [2]int32{12, 8}, inPlace, recreate, settings[3], false, ""),
			ratioModelConfig("chart", [2]int32{12, 8}, recreate, recreate, settings[3], false, ""),
			ratioModelConfig("default", [2]int32{12, 8}, inPlace, recreate, operatorDefault, false, ""),
			ratioModelConfig("default", [2]int32{15, 15}, inPlace, inPlace, operatorDefault, false, ""),
			ratioModelConfig("none", [2]int32{12, 8}, inPlace, recreate, settings[4], false, ""),
		)
	}
	// The reference a resize left behind while the group was idle: a
	// resize from 15:15 to 30:10, a decoder doubled, a prefill side cut.
	behind := []struct {
		shape           [2]int32
		engine, decoder int32
		strategies      [2]v1beta1.UpdateStrategyType
	}{
		{[2]int32{30, 10}, 15, 15, [2]v1beta1.UpdateStrategyType{surge, inPlace}},
		{[2]int32{12, 8}, 12, 4, [2]v1beta1.UpdateStrategyType{inPlace, recreate}},
		{[2]int32{12, 8}, 16, 8, [2]v1beta1.UpdateStrategyType{recreate, recreate}},
	}
	for _, b := range behind {
		out = append(out, withReferenceBehind(ratioModelConfig("reference", b.shape, b.strategies[0], b.strategies[1], wide, false, ""), b.engine, b.decoder))
		if full {
			for _, pair := range append(append([][2]v1beta1.UpdateStrategyType{}, rulePairs...), stepPairs...) {
				for _, setting := range settings[:3] {
					out = append(out, withReferenceBehind(ratioModelConfig("reference", b.shape, pair[0], pair[1], setting, false, ""), b.engine, b.decoder))
				}
			}
		}
	}
	// A router beside the pair: left out of the batches when it steps
	// unlike the pairing members, so the band paces it alone.
	out = append(out,
		ratioModelConfig("router", [2]int32{12, 8}, recreate, recreate, wide, false, surge),
		ratioModelConfig("router", [2]int32{12, 8}, inPlace, inPlace, wide, false, recreate),
	)
	if !full {
		return out
	}
	for _, shape := range batchModelShapes {
		for _, pair := range [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {inPlace, inPlace}, {surge, surge}} {
			for _, router := range []v1beta1.UpdateStrategyType{recreate, surge} {
				out = append(out, ratioModelConfig("router", shape, pair[0], pair[1], wide, false, router))
			}
		}
	}
	rng := rand.New(rand.NewSource(20261103))
	allPairs := append(append([][2]v1beta1.UpdateStrategyType{}, rulePairs...), stepPairs...)
	for n := 0; n < 120; n++ {
		shape := batchModelShapes[rng.Intn(len(batchModelShapes))]
		pair := allPairs[rng.Intn(len(allPairs))]
		cfg := ratioModelConfig("sample", shape, pair[0], pair[1], settings[rng.Intn(len(settings))], rng.Intn(3) == 0, "")
		cfg.scales, cfg.fails = int8(1+rng.Intn(2)), int8(rng.Intn(3))
		if rng.Intn(4) == 0 {
			cfg.maxAttempts = 1
		}
		if rng.Intn(5) == 0 {
			cfg = gangs(cfg, []int32{2, 4}[rng.Intn(2)], []int32{2, 4}[rng.Intn(2)])
			cfg.losses, cfg.refills = 1, 1
		}
		out = append(out, cfg)
	}
	return out
}

// ratioModelFailing are the classes that name a bug: a hold with no way
// out or two gates waiting on each other, the ratio rule's among them; a
// budget exceeded; a lead past the allowance or a serving ratio outside the
// tolerance with no known cause; a reference the service pass wrote off the
// counts; the batch step's own failing classes; a read the gate could not
// make; a run cut short by the depth bound.
var ratioModelFailing = map[string]bool{
	"no-way-out": true, "ratio-rule": true, "ratio-rule-waits-on-the-pairing-gate": true, "budget": true, "ratio-excess": true, "serving-ratio-outside-tolerance": true, "reference": true,
	"classifier": true, "batch-promise": true, "ratio-promise": true, "runs-ahead-of-a-peer-coming-up": true,
	"starts-before-the-named-side": true, "stranded-replacement": true, "waits-on-held-instances": true, "read": true, "depth": true,
}

// ratioModelKnown are the classes that record a known reading of the current
// engine: each names what the operator sees and the test or decision that
// holds it. A finding of any other class fails as a reading to classify.
var ratioModelKnown = map[string]string{
	"version-mix-under-the-first-side":                      "the named first side moves first inside each batch, so it leads by its own step until the other side's part of the batch starts (the firstSide setting, by design)",
	"serving-ratio-one-step-outside-the-tolerance":          "the band admits one drain of a side no single step keeps inside the tolerance and says so on the service (RatioStepOutsideTolerance; TestRatioGate_ADecoderCutToOneTakesItsOneDrainOutsideTheTolerance)",
	"serving-ratio-under-an-in-place-patch":                 "an in-place patch takes its pod out of rotation while the band is waived for it (RatioGateBypassed), so the serving ratio drifts by the side's unavailability budget",
	"serving-ratio-drains-admitted-on-a-peer-patch-dip":     "the band reads the peer's live serving count, which the peer's own in-place patches lower, so it admits drains it would refuse at the peer's full count and the ratio stands outside the tolerance by up to the side's budget once the patches return",
	"serving-ratio-under-the-batch-step":                    "where the batch step governs the band is not consulted; the step keeps the ratio at batch boundaries, and a scale-down beside open attempts leaves the serving ratio outside the tolerance until they return (budget-after-scale)",
	"serving-ratio-before-the-status-counts-a-promoted-pod": "a rebuilt or patched Instance is promoted in one status write and its pods counted as serving in the next; the band reads the count in between",
	"serving-ratio-while-a-scale-up-comes-up":               "a scale-up's Instances serve nothing until they come up; the reference already asks for them",
	"serving-ratio-before-the-service-pass":                 "between a resize and the service pass the reference is the shape before the resize (TestRatioGate_AResizeReachesTheBandOneServicePassLater)",
	"serving-ratio-beside-a-failed-instance":                "a failed Instance serves nothing; the repair or the retry schedule owns it",
	"serving-ratio-while-a-failed-instance-is-rebuilt":      "the rebuild of a failed Instance is asked of no gate; its capacity was lost at the failure and comes back when it serves",
	"version-mix-by-batch-number":                           "under maintainRatio alone the batch step pairs batch numbers and plans no shares",
	"version-mix-from-a-scale-up":                           "a scale-up builds its Instances on the new version with no gate asked, so the scaled side's share drops and then jumps",
	"version-mix-from-a-scale-down":                         "a scale-down retires the highest indices whatever version they run, so the shares jump apart and close as the roll goes on",
	"version-mix-after-a-partition-change":                  "a partition change moves the movable count under the shares; the roll closes the gap from there",
	"version-mix-beside-a-held-side":                        "a side whose attempts failed or whose retries are spent is run past by the other side",
	"ratio-excess-in-protocol-change":                       "during a protocol change the pairing gate holds one side still and lets the other run ahead, by design",
	"progress-from-a-scale-up":                              "the batch step counts a scaled-up side's created Instances as starts",
	"batch-promise-after-scale":                             "a scale re-plans the batches from the new counts",
	"batch-promise-in-protocol-change":                      "the pairing waiver lets a side run ahead by design",
	"ratio-promise-after-scale":                             "a scale re-plans the planned batches from the new counts",
	"ratio-promise-in-protocol-change":                      "the pairing waiver lets a side run ahead of the planned batches by design",
	"budget-after-scale":                                    "attempts open above a budget a scale-down lowered finish before anything more opens",
	"waits-on-held-peer":                                    "the other side waits on a peer held on its spent retries",
	"held":                                                  "every side with Instances left is held on its spent retries, or with the named side's Held record",
	"stranded-replacement-after-scale":                      "a side scaled up builds its new Instances on the new cohort with no old pod to keep",
	"starts-before-the-named-side-in-protocol-change":       "the pairing waiver lets the other side go first by design",
}

// ratioModelRunner reads the ratio gate model's classes.
func ratioModelRunner() huntModelRunner {
	return huntModelRunner{fullEnv: "OME_RATIO_GATE_HUNT", onlyEnv: "OME_RATIO_GATE_HUNT_ONLY", failing: ratioModelFailing, known: ratioModelKnown}
}

// TestRatioGate_ReferenceShapesResizedUnderTheRatioRule drives the
// full gate stack over the reference prefill/decode shapes under
// maintainRatio while the operator scales either side, both or the ratio
// at every moment of the roll, with and without a protocol change, under
// every update strategy pair: no hold without a way out, no two gates
// waiting on each other, no budget exceeded, the reference following the
// spec, and every lead past the allowance or serving ratio outside the
// tolerance with a known cause.
func TestRatioGate_ReferenceShapesResizedUnderTheRatioRule(t *testing.T) {
	t.Parallel()
	runner := ratioModelRunner()
	runner.explore(t, ratioModelConfigs(runner.full()))
}

// findingClasses are the classes the explorer reads at a state.
func findingClasses(w *huntWorld, st *huntState) map[string]string {
	out := map[string]string{}
	for _, f := range w.check(st) {
		out[f.class] = f.message
	}
	return out
}

// TestRatioGate_TheLockstepHoldsTheLeadingSideAtItsAllowance records what
// the lockstep does at the start of a roll. 30 prefill patched in place
// beside 10 decode surging, both at 10 percent, maintainRatio at the
// chart's default tolerance of 5. The lockstep allowance for the prefill side
// is max(1, ceil(5 x 30 / 100)) = 2 of its Instances. The lockstep projects
// each patch it is asked about on the moves the side already has under
// way, so the prefill side's first pass opens 2 patches of its step of 3
// and holds the third with the lockstep's reason: 2 of 30 started against
// a decoder at 0 of 10, the allowance and no more. The explorer reads no
// lead past the allowance, and the roll finishes.
func TestRatioGate_TheLockstepHoldsTheLeadingSideAtItsAllowance(t *testing.T) {
	t.Parallel()
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	cfg := ratioModelConfig("lock", [2]int32{30, 10}, inPlace, surge, ratioModelSettings()[1], false, "")
	cfg.fails, cfg.scales = 0, 0
	w := newHuntWorld(t, cfg)
	st := w.initial()
	w.settle(st, w.order(0))
	if got := st.sides[0].count(huntOpenInPlace); got != 2 {
		t.Fatalf("the prefill side's first pass must open 2 patches, its allowance at tolerance 5, opened %d: %s", got, st)
	}
	if h := st.holds[0]; h == nil || h.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(h.reason, "outpace") {
		t.Fatalf("the prefill side's third patch must be held by the lockstep: hold = %s, state %s", h, st)
	}
	if got := st.sides[1].count(huntOpenSurge, huntPromoted); got != 0 {
		t.Fatalf("the decoder must have nothing started when the prefill side opens its patches, has %d: %s", got, st)
	}
	for class, msg := range findingClasses(w, st) {
		if class == "ratio-excess" || strings.HasPrefix(class, "lead-") {
			t.Fatalf("the explorer must read no lead past the allowance, read %s: %s", class, msg)
		}
	}
	if end := w.playOut(st); !end.complete() {
		t.Fatalf("the roll must finish: %s", end)
	}
}

// TestRatioGate_DrainsAdmittedWhileThePeerPatchesInPlaceLeaveTheRatioOutsideTheTolerance
// records a reading of the serving band beside an in-place peer. 30
// prefill under RecreatePod beside 10 decode patched in place, both at 10
// percent, maintainRatio at 5 (the band 2.85 to 3.15 around 3.0). The
// prefill side's first drain projects 29:10 and is admitted; the second
// projects 28:10, outside the band, and waits. The decoder's first patch
// takes its pod out of rotation (the band is waived for it, by design), so
// the decoder serves 9 and the band now reads the prefill side's second
// drain at 28:9, inside the band, and admits it; the third is held by the
// lockstep at the prefill side's allowance of two. When the patch returns,
// 28 prefill serve against 10 decode, 2.8 against 3.0, 6.7 percent off
// under a tolerance of five; only then does the band refuse the prefill
// side's third drain and name the skew, until the drains return. The band
// reads each start against the peer's live count, which the peer's own
// band-waived patch lowers. The explorer reports the picture as
// serving-ratio-drains-admitted-on-a-peer-patch-dip; this test fails the
// day the band reads the peer at the count its patch returns to.
func TestRatioGate_DrainsAdmittedWhileThePeerPatchesInPlaceLeaveTheRatioOutsideTheTolerance(t *testing.T) {
	t.Parallel()
	recreate, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyInPlaceIfPossible
	cfg := ratioModelConfig("lock", [2]int32{30, 10}, recreate, inPlace, ratioModelSettings()[1], false, "")
	cfg.fails, cfg.scales = 0, 0
	w := newHuntWorld(t, cfg)
	st := w.initial()
	w.settle(st, w.order(0))
	if drains, patches := st.sides[0].count(huntOpenDrain), st.sides[1].count(huntOpenInPlace); drains != 2 || patches != 1 {
		t.Fatalf("after the first passes 2 prefill drains must stand open beside the decoder's patch, got %d drains and %d patches: %s", drains, patches, st)
	}
	if h := st.holds[0]; h == nil || h.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(h.reason, "outpace") {
		t.Fatalf("the prefill side's third drain must be held by the lockstep at its allowance of two: hold = %s, state %s", h, st)
	}
	desired := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 30, v1beta1.DecoderComponent: 10}
	full := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 28, v1beta1.DecoderComponent: 10}
	if withinTolerance(desired, full, 5) {
		t.Fatalf("28 prefill against 10 decode must sit outside the tolerance of 5 around 3.0; the second drain is admitted only against the dipped decoder")
	}
	st = w.apply(st, huntMove{kind: "serve", side: 1, idx: 0})
	if got := st.sides[0].count(huntOpenDrain); got != 2 {
		t.Fatalf("the two prefill drains must still stand when the patch returns, got %d: %s", got, st)
	}
	serving := map[v1beta1.ComponentType]int32{
		v1beta1.EngineComponent:  w.replica(0, st.sides[0]).Status.ServingReplicas,
		v1beta1.DecoderComponent: w.replica(1, st.sides[1]).Status.ServingReplicas,
	}
	if serving[v1beta1.EngineComponent] != 28 || serving[v1beta1.DecoderComponent] != 10 || withinTolerance(desired, serving, 5) {
		t.Fatalf("28 prefill against 10 decode must serve, outside the tolerance, got %d:%d: %s", serving[v1beta1.EngineComponent], serving[v1beta1.DecoderComponent], st)
	}
	if h := st.holds[0]; h == nil || h.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(h.reason, "skew") {
		t.Fatalf("with the patch back the band must refuse the prefill side's third drain and name the skew: hold = %s, state %s", h, st)
	}
	if _, ok := findingClasses(w, st)["serving-ratio-drains-admitted-on-a-peer-patch-dip"]; !ok {
		t.Fatalf("the explorer must read the picture as serving-ratio-drains-admitted-on-a-peer-patch-dip: %s", st)
	}
	if end := w.playOut(st); !end.complete() {
		t.Fatalf("the roll must finish: %s", end)
	}
}

// TestRatioGate_AResizeReachesTheBandOneServicePassLater records how a
// resize reaches the ratio rule. 12 prefill patched in place beside 8
// decode under RecreatePod, both at 10 percent, maintainRatio at 20. The
// operator scales the decoder to 4 before the first pass. The replica's
// pass runs first: the decoder's drain is read against the recorded
// reference of 12:8 while 12 prefill serve beside 4 decode, so it holds
// on "drain would skew cross-Component serving ratio past tolerance". The
// service pass then rewrites the reference from the counts the specs ask
// for, 12:4, and the next pass admits the drain: 12:3 is 4.0 against 3.0,
// outside the tolerance but inside twice it, the one pod the band lets
// out. This test fails the day the reference stops following the spec or
// the lag grows past one service pass.
func TestRatioGate_AResizeReachesTheBandOneServicePassLater(t *testing.T) {
	t.Parallel()
	inPlace, recreate := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategyRecreatePod
	cfg := ratioModelConfig("lock", [2]int32{12, 8}, inPlace, recreate, ratioModelSettings()[0], false, "")
	cfg.fails, cfg.scales = 0, 1
	w := newHuntWorld(t, cfg)
	st := w.apply(w.initial(), huntMove{kind: "scale", side: 1, delta: -4})
	if ref := referenceRatioText(st.reference); ref != "12:8" {
		t.Fatalf("the recorded reference must still read 12:8 before the service pass, reads %s", ref)
	}
	want := "drain would skew cross-Component serving ratio past tolerance"
	if h := st.holds[1]; h == nil || h.gate != v1beta1.RolloutHoldGateRatio || h.reason != want {
		t.Fatalf("before the service pass the decoder's drain must hold on the band at the old reference, holds on %s: %s", h, st)
	}
	if !w.servicePassPending(st) {
		t.Fatalf("a service pass must be pending after the resize: %s", st)
	}
	st = w.apply(st, huntMove{kind: "service-pass"})
	if ref := referenceRatioText(st.reference); ref != "12:4" || st.referenceOff {
		t.Fatalf("the service pass must write the reference from the specs, 12:4, wrote %s", ref)
	}
	if got := st.sides[1].count(huntOpenDrain); got != 1 {
		t.Fatalf("after the service pass the decoder's drain must be admitted, %d open: %s", got, st)
	}
	if end := w.playOut(st); !end.complete() {
		t.Fatalf("the roll must finish: %s", end)
	}
}

// TestRatioGate_ADecoderCutToOneTakesItsOneDrainOutsideTheTolerance
// records the band's admission of the one step no step keeps inside the
// tolerance. 12 prefill patched in place beside 8 decode under
// RecreatePod, both at 10 percent, maintainRatio at 20. An autoscaler cuts
// the decoder to one Instance (admission refuses the shape on the service,
// the replica's scale subresource does not) and the service pass records
// 12:1. The decoder's one drain projects 12:0, which no tolerance admits;
// the band admits it as the side's one drain-first step and the service
// says so with RatioStepOutsideTolerance. This test fails the day a side
// of one holds for good again or the event stops naming the step.
func TestRatioGate_ADecoderCutToOneTakesItsOneDrainOutsideTheTolerance(t *testing.T) {
	t.Parallel()
	inPlace, recreate := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategyRecreatePod
	cfg := ratioModelConfig("lock", [2]int32{12, 8}, inPlace, recreate, ratioModelSettings()[0], false, "")
	cfg.fails, cfg.scales = 0, 1
	w := newHuntWorld(t, cfg)
	st := w.apply(w.initial(), huntMove{kind: "scale", side: 1, delta: -7})
	st = w.apply(st, huntMove{kind: "service-pass"})
	if ref := referenceRatioText(st.reference); ref != "12:1" {
		t.Fatalf("the service pass must record 12:1, recorded %s", ref)
	}
	if got := st.sides[1].count(huntOpenDrain); got != 1 {
		t.Fatalf("the decoder's one drain must be admitted, %d open: %s", got, st)
	}
	found := false
	for _, e := range st.events {
		if strings.Contains(e, EventReasonRatioStepOutsideTolerance) && strings.Contains(e, "decoder 0 of 1 serving after the drain; no single step fits tolerance 20 at 12:1; admitting one") {
			found = true
		}
	}
	if !found {
		t.Fatalf("the service must say the step runs outside the tolerance, events %q: %s", st.events, st)
	}
	if end := w.playOut(st); !end.complete() {
		t.Fatalf("the roll must finish: %s", end)
	}
}

// TestRatioGate_TheLockstepLetsASideFinishWhosePeerThePairingGatesHoldStill
// drives the picture where the drain gate keeps the decoder's last old pod
// for the prefill side and the lockstep reads the prefill as too far ahead
// of that decoder. 12 prefill patched in place
// beside 4 decode surging, both at a budget of one, maintainRatio at the
// chart's default tolerance of 5, a pairing-protocol change. The prefill
// side reaches 10 of 12 promoted and the decoder 3 of 4 with its last
// replacement serving beside its old pod. The drain gate keeps that old
// pod: the two old prefill Instances need a partner of the old cohort, and
// letting it go would leave the prefill side with 10 pairable Instances,
// below the 11 the drain gate keeps (12 less a maxUnavailable of 1). The
// lockstep reads promoted Instances, and 10 of 12 leads 3 of 4 by 8.3
// points, more than 5; but the decoder can move only once the prefill has,
// so the lockstep does not pace the prefill by it, as the batch step does
// not wait on a peer the pairing gates hold still: the two patches run
// beside the kept pod, the drain gate releases it once every old prefill
// has moved, and the decoder promotes its last Instance. The stop needs the
// smaller side's step, one Instance in its count, to be wider than the
// tolerance plus the larger side's maxUnavailable share, so at 10 percent
// the reference shapes never meet it; a resize that makes a side coarser
// (12:4 cut to 12:2 at tolerance 20, 12:8 grown to 18:4 at 5) does. The
// explorer fails the picture as ratio-rule-waits-on-the-pairing-gate.
func TestRatioGate_TheLockstepLetsASideFinishWhosePeerThePairingGatesHoldStill(t *testing.T) {
	t.Parallel()
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	cfg := ratioModelConfig("lock", [2]int32{12, 4}, inPlace, surge, ratioModelSettings()[1], true, "")
	cfg.fails, cfg.scales = 0, 0
	cfg.members[0].budget, cfg.members[1].budget = "1", "1"
	w := newHuntWorld(t, cfg)
	st := w.initial()
	w.settle(st, w.order(0))
	end := w.playOut(st)
	if !end.complete() {
		t.Fatalf("the roll must finish: a peer the pairing gates hold still does not pace the lockstep: %s", end)
	}
	if end.sides[0].count(huntPromoted) != 12 || end.sides[1].count(huntPromoted) != 4 {
		t.Fatalf("every Instance of both sides must promote, stands %s | %s", end.sides[0], end.sides[1])
	}
	if end.holds[0] != nil || end.holds[1] != nil {
		t.Fatalf("nothing holds once the roll is done: %s | %s", end.holds[0], end.holds[1])
	}
}

// Each accepted start counts toward the side's allowance for this pass.

// The lockstep half of the ratio rule projects every start it is asked
// about on the moves the side already has under way. The story: engine
// Instances patched in place beside decode Instances recreated, in one
// rollingUpdate group with maintainRatio and group budgets wide enough that
// only the ratio rule paces the pair; the engine's single-pod patches keep
// the batch step off, so the lockstep and the band decide. A side may stand
// ahead of its peer's share by the tolerance of its own count, rounded up
// to a whole Instance and at least one: 1 of 8 at tolerance 10, 2 at 20
// and at 25, 4 at 50. A start that would carry the side past that
// allowance is held with the lockstep's reason, whether the moves under
// way were started in an earlier pass or in this one (every start is
// written on its row before the next is consulted), and whatever the
// serving counters say. The side behind always proceeds.

// lockstepMember is one side of the story: its Instance count (8 when
// unset), how many Instances have landed on version 2, how many attempts
// are open on its rows, and the serving count its status carries (nil
// leaves the fixture's own).
type lockstepMember struct {
	count    int32
	promoted int32
	open     int32
	serving  *int32
}

func (m lockstepMember) desired() int32 {
	if m.count > 0 {
		return m.count
	}
	return 8
}

// lockstepPair builds the service and the replicas of the story at the
// given tolerance. The engine patches single pods in place and the decode
// side recreates; the group's budgets admit every Instance at once, so the
// ratio rule alone paces the pair.
func lockstepPair(t *testing.T, tolerance int32, engine, decode lockstepMember) (*v1beta1.InferenceService, client.Client) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: engine.desired(), strategy: v1beta1.UpdateStrategyInPlaceIfPossible, promoted: engine.promoted, inPlace: engine.open},
		dec: {desired: decode.desired(), strategy: v1beta1.UpdateStrategyRecreatePod, promoted: decode.promoted, inFlight: decode.open},
	}
	isvc := batchService(batchGroupFixture{tolerance: int32Ptr(tolerance), maxUnavailable: "100%", maxSurge: "100%"}, members)
	var objs []client.Object
	for comp, m := range members {
		ir := batchReplica(comp, m)
		serving := engine.serving
		if comp == dec {
			serving = decode.serving
		}
		if serving != nil {
			ir.Status.ServingReplicas = *serving
			ir.Status.ReadyReplicas = *serving
		}
		objs = append(objs, ir)
	}
	return isvc, fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
}

const (
	inPlaceLockstepReason = "in-place update would outpace peer new-revision rollout past tolerance"
	drainLockstepReason   = "drain would outpace peer new-revision rollout past tolerance"
)

// TestEvaluateUpdateGate_LockstepProjectsTheStartItAdmits asks the
// production decision site about one more start of a side, picture by
// picture. The side's progress after the start counts the Instances that
// have landed, the attempts open on its rows (the starts of this pass
// among them) and the start itself; the peer is credited only with what
// has landed, and the pods the dispatcher reports out of rotation this
// pass are the stale counters' correction, not a second count of the
// rows. A start that would carry the side past its allowance ahead of a
// still-rolling peer is held with the lockstep's reason, whatever the
// serving counts say; a start that lands exactly on the allowance is
// admitted.
func TestEvaluateUpdateGate_LockstepProjectsTheStartItAdmits(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	inPlace, recreate := workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyRecreatePod
	eight := int32Ptr(8)
	cases := []struct {
		name           string
		tolerance      int32
		engine, decode lockstepMember
		side           v1beta1.ComponentType
		mechanism      workloadtypes.UpdateStrategyType
		already        int32 // pods the dispatcher reports out of rotation this pass, beside the rows
		wantAllowed    bool
		wantReason     string
	}{
		{
			name:      "8:8 at 10, level at none: the engine's first patch is admitted although one Instance is wider than the tolerance",
			tolerance: 10, side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:8 at 10, one patch written on its row earlier in the pass and reported out of rotation: the second would stand two ahead of a decode side at none, past the allowance of one",
			tolerance: 10, engine: lockstepMember{open: 1, serving: eight},
			side: eng, mechanism: inPlace, already: 1,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
		{
			name:      "8:8 at 10, the next pass with two patches under way and nothing landed, the counters still carrying both pods as serving: a third patch is held",
			tolerance: 10, engine: lockstepMember{open: 2, serving: eight},
			side: eng, mechanism: inPlace,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
		{
			name:      "8:8 at 10, one patch landed and one under way beside a decode side at none: held",
			tolerance: 10, engine: lockstepMember{promoted: 1, open: 1},
			side: eng, mechanism: inPlace,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
		{
			name:      "8:8 at 10, one patch under way beside one decode Instance landed: level, so the engine's next patch is admitted",
			tolerance: 10, engine: lockstepMember{open: 1}, decode: lockstepMember{promoted: 1},
			side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:8 at 10, the engine behind a decode side two Instances ahead: its patch brings the pair back together and is admitted",
			tolerance: 10, decode: lockstepMember{promoted: 2},
			side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:8 at 10, the decode side's second drain of the same pass is held by the lockstep, not by the band: the drain written on its row already stands at the allowance",
			tolerance: 10, decode: lockstepMember{open: 1, serving: eight},
			side: dec, mechanism: recreate, already: 1,
			wantAllowed: false, wantReason: drainLockstepReason,
		},
		{
			name:      "8:8 at 10, the decode side with one drain under way, the counters one step behind, beside an engine at none: its next drain is held",
			tolerance: 10, decode: lockstepMember{open: 1, serving: eight},
			side: dec, mechanism: recreate,
			wantAllowed: false, wantReason: drainLockstepReason,
		},
		{
			name:      "8:8 at 10, the decode side behind an engine with two patches landed: its drain is admitted; the lockstep never holds the side behind",
			tolerance: 10, engine: lockstepMember{promoted: 2},
			side: dec, mechanism: recreate, wantAllowed: true,
		},
		{
			name:      "8:8 at 25, one patch under way beside a decode side at none: the second lands exactly on the allowance of two and is admitted",
			tolerance: 25, engine: lockstepMember{open: 1},
			side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:8 at 25, one patch written on its row this pass and reported out of rotation: one move, not two, so the second patch is admitted",
			tolerance: 25, engine: lockstepMember{open: 1, serving: eight},
			side: eng, mechanism: inPlace, already: 1, wantAllowed: true,
		},
		{
			name:      "8:8 at 25, two patches under way beside a decode side at none: a third would stand three ahead, past the allowance of two",
			tolerance: 25, engine: lockstepMember{open: 2},
			side: eng, mechanism: inPlace,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
		{
			name:      "8:4 at 50, three patches under way beside a decode side at none: the fourth lands on the engine's allowance of four and is admitted",
			tolerance: 50, engine: lockstepMember{open: 3}, decode: lockstepMember{count: 4},
			side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:4 at 50, four patches under way beside a decode side at none: a fifth would stand five ahead, past the allowance of four",
			tolerance: 50, engine: lockstepMember{open: 4}, decode: lockstepMember{count: 4},
			side: eng, mechanism: inPlace,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
		{
			name:      "8:4 at 50, five patches under way beside one decode Instance landed, two engine Instances' worth: the sixth lands four ahead and is admitted",
			tolerance: 50, engine: lockstepMember{open: 5}, decode: lockstepMember{count: 4, promoted: 1},
			side: eng, mechanism: inPlace, wantAllowed: true,
		},
		{
			name:      "8:4 at 50, six patches under way beside one decode Instance landed: the seventh would stand five ahead and is held",
			tolerance: 50, engine: lockstepMember{open: 6}, decode: lockstepMember{count: 4, promoted: 1},
			side: eng, mechanism: inPlace,
			wantAllowed: false, wantReason: inPlaceLockstepReason,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, c := lockstepPair(t, tc.tolerance, tc.engine, tc.decode)
			allowed, gate, reason := batchGate(t, isvc, c, tc.side, tc.mechanism, tc.already)
			if allowed != tc.wantAllowed {
				t.Fatalf("allowed=%v want %v (gate=%q reason=%q)", allowed, tc.wantAllowed, gate, reason)
			}
			if tc.wantAllowed {
				return
			}
			if gate != v1beta1.RolloutHoldGateRatio {
				t.Errorf("hold gate=%q want %q (reason=%q)", gate, v1beta1.RolloutHoldGateRatio, reason)
			}
			if reason != tc.wantReason {
				t.Errorf("hold reason=%q want %q", reason, tc.wantReason)
			}
		})
	}
}

// TestEvaluateUpdateGate_LockstepStopsAPassAtTheSidesAllowance drives the
// story's engine side through the gate the way the dispatcher does within
// one pass, with nothing of the decode side moving and the group's budgets
// out of the way: every admitted start is written on its row and reported
// out of rotation before the next is consulted. The pass admits exactly
// the engine's allowance of patches, the tolerance of its own count
// rounded up to a whole Instance and at least one, and holds the next with
// the lockstep's reason. At tolerance 5 and 10 one Instance of eight
// already exceeds the tolerance, so one patch is admitted; at 20 and at 25
// two; at 50 four.
func TestEvaluateUpdateGate_LockstepStopsAPassAtTheSidesAllowance(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	eight := int32Ptr(8)
	for _, tc := range []struct {
		tolerance  int32
		wantStarts int32
	}{{tolerance: 5, wantStarts: 1}, {tolerance: 10, wantStarts: 1}, {tolerance: 20, wantStarts: 2}, {tolerance: 25, wantStarts: 2}, {tolerance: 50, wantStarts: 4}} {
		var starts int32
		for {
			isvc, c := lockstepPair(t, tc.tolerance, lockstepMember{open: starts, serving: eight}, lockstepMember{})
			allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, eng, "", forwardTarget(isvc, eng), nil, GroupDefaults{},
				workloadtypes.UpdateStrategyInPlaceIfPossible, 0, starts)
			if allowed {
				starts++
				if starts > 8 {
					t.Fatalf("tolerance %d: the pass admitted more patches than the engine has Instances", tc.tolerance)
				}
				continue
			}
			if gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
				t.Errorf("tolerance %d: the pass must end on the lockstep's hold, ended on gate=%q reason=%q", tc.tolerance, gate, reason)
			}
			break
		}
		if starts != tc.wantStarts {
			t.Errorf("tolerance %d: the pass admitted %d engine patches beside a decode side at none, want %d", tc.tolerance, starts, tc.wantStarts)
		}
	}
}

// A peer that cannot move sets no limit on the other side's progress.

// The waiver is a reading of the ratio state: a held-still peer is left out
// of the lockstep's reference on both signs of a step and for an in-place
// patch, a peer named that the reference does not list changes nothing,
// and the band is unchanged.
func TestLockstepHold_APeerHeldStillPacesNothing(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(5))}
	ahead := func(heldStill v1beta1.ComponentType) RatioState {
		return RatioState{
			Original:      map[v1beta1.ComponentType]int32{eng: 12, dec: 4},
			NewPods:       map[v1beta1.ComponentType]int32{eng: 10, dec: 3},
			Serving:       map[v1beta1.ComponentType]int32{eng: 12, dec: 4},
			HeldStillPeer: heldStill,
		}
	}
	if held, reason := LockstepHold(pacing, ahead(""), eng); !held || !strings.Contains(reason, "outpace") {
		t.Fatalf("10 of 12 beside 3 of 4 at a tolerance of 5 stands past the allowance: held=%v reason=%q", held, reason)
	}
	if held, reason := LockstepHold(pacing, ahead(dec), eng); held {
		t.Fatalf("a decoder the pairing gates hold still paces nothing: %s", reason)
	}
	if held, _ := LockstepHold(pacing, ahead(rtr), eng); !held {
		t.Fatalf("a held-still peer the reference does not list changes nothing")
	}
	// Only the held-still peer leaves the reading: a third member of the
	// group that still rolls paces the Component as before.
	withRouter := ahead(dec)
	withRouter.Original[rtr], withRouter.NewPods[rtr], withRouter.Serving[rtr] = 2, 0, 2
	if held, reason := LockstepHold(pacing, withRouter, eng); !held || !strings.Contains(reason, "outpace") {
		t.Fatalf("a router at 0 of 2 still paces an engine at 10 of 12 while the decoder is held still: held=%v reason=%q", held, reason)
	}
	for _, delta := range []int32{+1, -1} {
		if d := EvaluateSurge(pacing, ahead(""), eng, delta); d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "outpace") {
			t.Fatalf("delta %+d: the lockstep must hold the engine beside a decoder it paces by: %+v", delta, d)
		}
		d := EvaluateSurge(pacing, ahead(dec), eng, delta)
		if strings.Contains(d.Reason, "outpace") {
			t.Fatalf("delta %+d: the lockstep must not hold the engine beside a decoder held still: %+v", delta, d)
		}
	}
	// With the lockstep waived the band decides: a drain from 12:4 to 11:4
	// is 8.3 points off the 3:1 reference, past the tolerance and inside
	// twice it, so the one drain is admitted; a second with one open is not.
	if d := EvaluateSurge(pacing, ahead(dec), eng, -1); d.AllowedSurgeDelta != -1 {
		t.Fatalf("the band's one-drain tiebreaker must still admit the drain: %+v", d)
	}
	open := ahead(dec)
	open.InFlightUnavail = map[v1beta1.ComponentType]int32{eng: 1}
	open.Serving[eng] = 11
	if d := EvaluateSurge(pacing, open, eng, -1); d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "would skew") {
		t.Fatalf("the band must still refuse a second drain beside an open one: %+v", d)
	}
}

// A peer can limit progress while pairing still permits it to move.

// ratioPairingISVC declares engine and decoder in one rollingUpdate group
// under maintainRatio at the given tolerance, with the reference the service
// pass recorded and the pairing protocol the spec names ("" leaves it unset).
func ratioPairingISVC(tolerance int32, original map[v1beta1.ComponentType]int32, protocol string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "prod"},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(tolerance)},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:          "0",
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:        v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: original},
				}},
			},
		},
	}
	if protocol != "" {
		isvc.Spec.Rollout.PairingProtocol = ptr.To(protocol)
	}
	return pinActiveRun(isvc)
}

// rolledRatioIR is rolledPairingIR with the promoted count the lockstep
// reads and, when kept names an Instance, that Instance's replacement
// serving beside its old pod at the Surge step.
func rolledRatioIR(comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, replicas, maxUnavailable, promoted, kept int) *v1beta1.InferenceReplica {
	ir := rolledPairingIR(comp, strategy, replicas, maxUnavailable, revisionsOf(promoted, replicas)...)
	ir.Status.UpdatedReplicas = int32(promoted)
	if kept >= 0 {
		ir.Status.InstanceStatuses[kept] = surgeReplacementServingRow(comp, int32(kept))
	}
	return ir
}

// allPairV2CRs are the three revisions of each side all on pair-v2: no
// pairing-protocol change is in flight.
func allPairV2CRs() []client.Object {
	var crs []client.Object
	for _, comp := range pairingComponents {
		for _, hash := range []string{"v1", "v2", "target"} {
			crs = append(crs, pairingCR("prod", "llama", comp, hash, "pair-v2"))
		}
	}
	return crs
}

// lockstepPicture is one picture of a pairing-protocol change under the
// ratio rule where the batch step is off for the pair (one side patches
// single pods in place and the batch-planning setting is off): the
// replicas, the side whose next start is asked about and how it moves.
type lockstepPicture struct {
	name      string
	tolerance int32
	original  map[v1beta1.ComponentType]int32
	crs       []client.Object
	engine    *v1beta1.InferenceReplica
	decoder   *v1beta1.InferenceReplica
	acting    v1beta1.ComponentType
	strategy  workloadtypes.UpdateStrategyType
}

func (p lockstepPicture) objects() []client.Object {
	return append(append([]client.Object{}, p.crs...), p.engine, p.decoder)
}

// The ratio rule's lockstep holds a side whose share on the new revision
// would stand more than its allowance ahead of a still-rolling peer. During
// a pairing-protocol change the pairing gates can hold that peer still: its
// last replacement serves beside an old pod the drain gate keeps for this
// side's old Instances, or every start it could open is held under this
// side's pairable minimum. Such a peer moves only once this side has, so a
// lockstep that waited on it would wait on this side's own move, and the
// two would hold each other for good. The lockstep does not pace a side by
// a peer the pairing gates hold still, as the batch step does not wait on
// one; the start is admitted, and the drain gate releases the kept pod once
// the old Instances have moved.
func TestEvaluateUpdateGate_TheLockstepWaivesAPeerThePairingGatesHoldStill(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	twelveFour := map[v1beta1.ComponentType]int32{eng: 12, dec: 4}
	pictures := []lockstepPicture{
		{
			name: "12 prefill patched in place at 10 of 12 beside 4 decode surging at 3 of 4, the last old pod kept beside its serving replacement", tolerance: 5, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, inPlace, 12, 1, 10, -1), decoder: rolledRatioIR(dec, surge, 4, 1, 3, 3),
			acting: eng, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible,
		},
		{
			name: "6 prefill patched in place at 4 of 6 beside 2 decode surging at 1 of 2, the last old pod kept beside its serving replacement", tolerance: 5, original: map[v1beta1.ComponentType]int32{eng: 6, dec: 2}, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, inPlace, 6, 1, 4, -1), decoder: rolledRatioIR(dec, surge, 2, 1, 1, 1),
			acting: eng, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible,
		},
		{
			name: "12 prefill surging at 10 of 12 beside 4 decode patched in place at 3 of 4 whose last patch the pairable minimum holds", tolerance: 5, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, surge, 12, 1, 10, -1), decoder: rolledRatioIR(dec, inPlace, 4, 1, 3, -1),
			acting: eng, strategy: workloadtypes.UpdateStrategySurgeThenDrain,
		},
	}
	for _, pic := range pictures {
		t.Run(pic.name, func(t *testing.T) {
			isvc := ratioPairingISVC(pic.tolerance, pic.original, "pair-v2")
			objs := pic.objects()
			gate := pairingGate(t, isvc, pic.acting, objs...)
			if v := gate.pairingVerdict("llama-"+string(pic.acting)+"-v1", pic.strategy, 0, 0); !v.allowed || !v.peerHeldStill {
				t.Fatalf("the picture must have the pairing gate admit the %s's start and read the %s held still: allowed=%v peerHeldStill=%v reason=%q", pic.acting, pairingPeer(pic.acting), v.allowed, v.peerHeldStill, v.reason)
			}
			if allowed, gate, reason := askStart(t, isvc, objs, pic.acting, pic.strategy); !allowed {
				t.Fatalf("the %s's next start must open while the pairing gates hold the %s still: held under %s: %s", pic.acting, pairingPeer(pic.acting), gate, reason)
			}
		})
	}

	t.Run("the band still reads the start: a drain no step keeps inside a tolerance of 2 is admitted as the one step outside it, and the service is told", func(t *testing.T) {
		// 12 prefill rebuilt one at a time at 10 of 12 beside 4 decode patched
		// in place at 3 of 4, the decoder's last patch held under the
		// prefill side's pairable minimum of 11. The lockstep leaves the
		// held-still decoder out; the band then reads the drain on its own:
		// 11 beside 4 is 8.3 points off the 3:1 reference, past twice the
		// tolerance of 2, so it is admitted as the one step no step keeps
		// inside the tolerance and RatioStepOutsideTolerance is raised.
		pic := lockstepPicture{
			tolerance: 2, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, v1beta1.UpdateStrategyRecreatePod, 12, 1, 10, -1), decoder: rolledRatioIR(dec, inPlace, 4, 1, 3, -1),
			acting: eng, strategy: workloadtypes.UpdateStrategyRecreatePod,
		}
		isvc := ratioPairingISVC(pic.tolerance, pic.original, "pair-v2")
		objs := pic.objects()
		if v := pairingGate(t, isvc, eng, objs...).pairingVerdict("llama-engine-v1", pic.strategy, 0, 0); !v.allowed || !v.peerHeldStill {
			t.Fatalf("the picture must have the pairing gate admit the drain and read the decoder held still: allowed=%v peerHeldStill=%v reason=%q", v.allowed, v.peerHeldStill, v.reason)
		}
		recorder := record.NewFakeRecorder(4)
		c := fakeclient.New(t, fakeclient.WithObjects(objs...))
		allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, eng, "llama-engine-v1", forwardTarget(isvc, eng), recorder, GroupDefaults{}, pic.strategy, 0, 0)
		if !allowed {
			t.Fatalf("the drain is the one step the band admits at the reference: held under %s: %s", gate, reason)
		}
		select {
		case event := <-recorder.Events:
			if !strings.Contains(event, EventReasonRatioStepOutsideTolerance) {
				t.Fatalf("the band must say the step runs outside the tolerance, got %q", event)
			}
		default:
			t.Fatalf("the waiver reaches the lockstep alone; the serving band must still read the drain and raise %s", EventReasonRatioStepOutsideTolerance)
		}
	})
}

// A peer the pairing gates do not hold still is moving on its own, and the
// lockstep holds the leading side for it as before: a surging peer whose
// last Instance has no attempt open yet, a peer patched in place whose last
// patch the pairable minimum admits, the same replacement picture outside
// a protocol change, where the drain gate does not keep the old pod, and a
// peer already on the target protocol on every Instance that has its own
// revision roll to run and no start of the old cohort left to hold.
func TestEvaluateUpdateGate_TheLockstepHoldsASideWhosePeerCanStillMove(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	twelveFour := map[v1beta1.ComponentType]int32{eng: 12, dec: 4}
	// A second push on the protocol the first change brought in: every
	// decoder serves pair-v2 on revision v2 and none is promoted to the
	// target revision, so the decoder has no attempt open and no start of
	// the old cohort for the pairing gate to hold.
	decoderOnTheProtocolBehindOnTheRevision := rolledPairingIR(dec, surge, 4, 1, "v2", "v2", "v2", "v2")
	pictures := []struct {
		lockstepPicture
		reason string
	}{
		{lockstepPicture{
			name: "the decoder's last Instance is old with no attempt open", tolerance: 5, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, inPlace, 12, 1, 10, -1), decoder: rolledRatioIR(dec, surge, 4, 1, 3, -1),
			acting: eng, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible,
		}, "in-place update would outpace peer new-revision rollout past tolerance"},
		{lockstepPicture{
			name: "the decoder's last patch is admitted under a pairable minimum of 10", tolerance: 5, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, surge, 12, 2, 10, -1), decoder: rolledRatioIR(dec, inPlace, 4, 1, 3, -1),
			acting: eng, strategy: workloadtypes.UpdateStrategySurgeThenDrain,
		}, "surge would outpace peer new-revision rollout past tolerance"},
		{lockstepPicture{
			name: "no protocol change: the decoder's old pod leaves on its own", tolerance: 5, original: twelveFour, crs: allPairV2CRs(),
			engine: rolledRatioIR(eng, inPlace, 12, 1, 10, -1), decoder: rolledRatioIR(dec, surge, 4, 1, 3, 3),
			acting: eng, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible,
		}, "in-place update would outpace peer new-revision rollout past tolerance"},
		{lockstepPicture{
			name: "the decoder already speaks the target protocol on every Instance and rolls to a newer revision of it", tolerance: 5, original: twelveFour, crs: threeCohortCRs("pair-v2"),
			engine: rolledRatioIR(eng, inPlace, 12, 1, 10, -1), decoder: decoderOnTheProtocolBehindOnTheRevision,
			acting: eng, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible,
		}, "in-place update would outpace peer new-revision rollout past tolerance"},
	}
	for _, pic := range pictures {
		t.Run(pic.name, func(t *testing.T) {
			isvc := ratioPairingISVC(pic.tolerance, pic.original, "pair-v2")
			objs := pic.objects()
			if v := pairingGate(t, isvc, pic.acting, objs...).pairingVerdict("llama-"+string(pic.acting)+"-v1", pic.strategy, 0, 0); !v.allowed || v.peerHeldStill {
				t.Fatalf("the picture must have the pairing gate admit the start and not read the peer held still: allowed=%v peerHeldStill=%v reason=%q", v.allowed, v.peerHeldStill, v.reason)
			}
			allowed, gate, reason := askStart(t, isvc, objs, pic.acting, pic.strategy)
			if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != pic.reason {
				t.Fatalf("the %s stands past its allowance ahead of a peer that can move, so the lockstep must hold it = (%v, %q, %q)", pic.acting, allowed, gate, reason)
			}
		})
	}

	t.Run("a router in the group still paces the side while the decoder is held still", func(t *testing.T) {
		// The first picture of the waiver with 2 routers rebuilt one at a
		// time in the same group, none moved yet: the decoder is left out of
		// the lockstep's reading, the router is not, and 10 of 12 beside 0 of
		// 2 is past the allowance.
		rtr := v1beta1.RouterComponent
		isvc := ratioPairingISVC(5, map[v1beta1.ComponentType]int32{eng: 12, dec: 4, rtr: 2}, "pair-v2")
		isvc.Spec.Rollout.Groups[0].Components = append(isvc.Spec.Rollout.Groups[0].Components, rtr)
		isvc.Status.RolloutCoordination.Groups[0].Components = append(isvc.Status.RolloutCoordination.Groups[0].Components, rtr)
		isvc = pinActiveRun(isvc)
		objs := append(threeCohortCRs("pair-v2"),
			pairingCR("prod", "llama", rtr, "v1", ""), pairingCR("prod", "llama", rtr, "target", ""),
			rolledRatioIR(eng, inPlace, 12, 1, 10, -1), rolledRatioIR(dec, surge, 4, 1, 3, 3),
			rolledRatioIR(rtr, v1beta1.UpdateStrategyRecreatePod, 2, 1, 0, -1))
		if v := pairingGate(t, isvc, eng, objs...).pairingVerdict("llama-engine-v1", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0); !v.allowed || !v.peerHeldStill {
			t.Fatalf("the picture must have the decoder held still: allowed=%v peerHeldStill=%v reason=%q", v.allowed, v.peerHeldStill, v.reason)
		}
		allowed, gate, reason := askStart(t, isvc, objs, eng, workloadtypes.UpdateStrategyInPlaceIfPossible)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "in-place update would outpace peer new-revision rollout past tolerance" {
			t.Fatalf("the router at 0 of 2 still paces the engine at 10 of 12 = (%v, %q, %q)", allowed, gate, reason)
		}
	})
}

// A partition can keep a peer from advancing to its next instance.

func TestEvaluateUpdateGate_TheLockstepHoldNamesAPeerPartitionThatRestsIt(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(10, 10)
	allowed, gate, reason := decoderStartAtPartition(t, engine, 7)
	if allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("the decoder's eighth start must hold under the ratio gate = (%v, %q, %q)", allowed, gate, reason)
	}
	for _, want := range []string{
		"in-place update would outpace peer new-revision rollout past tolerance",
		"The engine partition of 10 keeps 10 of 20 instances on the old version.",
		"Lower that partition to let more engine instances update.",
	} {
		if !strings.Contains(reason, want) {
			t.Errorf("the hold must name the partition that rests the peer (want %q): %s", want, reason)
		}
	}
}

func partitionedRatioEngine(updated int, partition int32) *v1beta1.InferenceReplica {
	engine := rolledRatioIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyInPlaceIfPossible, 20, 2, updated, -1)
	engine.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(partition)}
	for i := range engine.Status.InstanceStatuses {
		engine.Status.InstanceStatuses[i].Phase = v1beta1.OMENativeInstanceReady
	}
	return engine
}

func decoderStartAtPartition(t *testing.T, engine *v1beta1.InferenceReplica, updated int) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	decoder := rolledRatioIR(dec, v1beta1.UpdateStrategyInPlaceIfPossible, 10, 1, updated, -1)
	isvc := ratioPairingISVC(20, map[v1beta1.ComponentType]int32{eng: 20, dec: 10}, "pair-v2")
	return askStart(t, isvc, append(allPairV2CRs(), engine, decoder), dec, workloadtypes.UpdateStrategyInPlaceIfPossible)
}

func TestEvaluateUpdateGate_AnEngineCanFinishWithoutAPartitionEdit(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(9, 10)
	row := &engine.Status.InstanceStatuses[9]
	row.Phase = v1beta1.OMENativeInstanceUpdating
	row.TargetRevision = engine.Status.UpdateRevision
	row.Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepInPlace, TargetRevision: row.TargetRevision,
	}
	allowed, gate, reason := decoderStartAtPartition(t, engine, 6)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || strings.Contains(reason, "partition") {
		t.Errorf("decoder 7 must wait for the tenth engine update to finish: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderStartAtPartition(t, partitionedRatioEngine(10, 10), 6); !allowed {
		t.Errorf("decoder 7 must start once the tenth engine has updated: gate=%q reason=%q", gate, reason)
	}
}

func TestEvaluateUpdateGate_WaitsForTheLastEngineAfterAScaleUp(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(9, 11)
	engine.Status.InstanceStatuses = engine.Status.InstanceStatuses[:19]
	engine.Status.Replicas, engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 19, 19, 19
	allowed, gate, reason := decoderStartAtPartition(t, engine, 6)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || strings.Contains(reason, "partition") {
		t.Errorf("19 observed engines cannot show 11 kept on the old version beside 9 updated: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderStartAtPartition(t, partitionedRatioEngine(10, 11), 6); !allowed {
		t.Errorf("the twentieth engine on the new version must allow decoder 7: gate=%q reason=%q", gate, reason)
	}
}

func TestLockstepHold_NamesAPeerRestingAtItsPartition(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(20))}
	rested := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	want := "The engine partition of 10 keeps 10 of 20 instances on the old version. Lower that partition to let more engine instances update."
	if held, reason := LockstepHold(pacing, rested, dec); !held || !strings.HasSuffix(reason, want) {
		t.Fatalf("the decoder at 7 of 10 beside engines rested at 10 of 20 must hold on the named partition: held=%v reason=%q", held, reason)
	}
	for _, delta := range []int32{+1, -1} {
		d := EvaluateSurge(pacing, rested, dec, delta)
		if d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "outpace") || !strings.HasSuffix(d.Reason, want) {
			t.Fatalf("delta %+d: the surge and drain signs must name the rested peer too: %+v", delta, d)
		}
	}
	// No partition in the state: the generic reason stands word for word.
	bare := rested
	bare.Partition = nil
	if held, reason := LockstepHold(pacing, bare, dec); !held || reason != "in-place update would outpace peer new-revision rollout past tolerance" {
		t.Fatalf("with no partition read the generic reason must stand: held=%v reason=%q", held, reason)
	}
	// A partitioned peer still moving its share paces without being named:
	// the hold releases on its own when the peer lands.
	moving := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 5, dec: 7},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	if held, reason := LockstepHold(pacing, moving, dec); !held || reason != "in-place update would outpace peer new-revision rollout past tolerance" {
		t.Fatalf("a partitioned peer at 5 of 20 still moves, so the generic reason must stand: held=%v reason=%q", held, reason)
	}
	// A router at 0 of 4 still rolling beside the rested engines paces the
	// decoder too, so the hold names both waits and promises no release.
	mixed := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7, rtr: 0},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	held, reason := LockstepHold(pacing, mixed, dec)
	wantMixed := "in-place update would outpace peer new-revision rollout past tolerance. " + want +
		" This start also needs more router instances on the new version."
	if !held || reason != wantMixed {
		t.Fatalf("decoder 8 must wait for both the engines and routers. Got held=%v and reason %q, want %q.", held, reason, wantMixed)
	}
}

func TestLockstepHold_NamesEachPartitionWithItsOwnCount(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(20))}
	state := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7, rtr: 1},
		Partition: map[v1beta1.ComponentType]int32{eng: 10, rtr: 4},
	}
	held, reason := LockstepHold(pacing, state, dec)
	engineAt := strings.Index(reason, "The engine partition of 10 keeps 10 of 20")
	routerAt := strings.Index(reason, "The router partition of 4 keeps 3 of 4")
	if !held || engineAt < 0 || routerAt <= engineAt {
		t.Fatalf("both partitions must name their counts in order: held=%v reason=%q", held, reason)
	}
}

// Each start in the current pass counts once against its budget.

// passGateClient is the engine's replica as given, on a fake client the
// pass's gate entry reads live.
func passGateClient(t *testing.T, ir *v1beta1.InferenceReplica) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
}

// Four engines can rebuild two at a time. The first engine's row and the pass's
// counter describe the same start, leaving room for the second engine.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestCheckUnavailability_ThePassesOwnStartsAreCountedOnce(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{maxUnavailable: "2", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: ir.Status.UpdateRevision}
	inFlight := workloadtypes.InFlightStarts{Unavailable: 1, Instances: []int32{0}}
	t.Run("the-budget-gate-counts-the-pass-own-start-once", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = inFlight.Instances
		if allowed, reason := ctx.CheckUnavailability(inFlight.Unavailable); !allowed {
			t.Fatalf("held with %q, want the second start admitted: the pass's own start counts once", reason)
		}
	})
	t.Run("the-pass-entry-admits-the-second-start", func(t *testing.T) {
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, inFlight, nil)
		if !allowed {
			t.Fatalf("held under %q with %q, want the second start admitted", gate, reason)
		}
	})
	t.Run("one drain beside an engine that never served", func(t *testing.T) {
		replica := ir.DeepCopy()
		replica.Status.ServingReplicas--
		replica.Status.ReadyReplicas--
		replica.Status.InstanceStatuses[3] = v1beta1.OMENativeInstanceStatus{
			Index: 3, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: replica.Status.UpdateRevision,
			LastFailure: &v1beta1.InstanceTermination{Reason: "DeadlineExceeded"},
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationCreate, Step: workloadstatus.CreateStepCreatePods, TargetRevision: replica.Status.UpdateRevision,
			},
		}
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, replica), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, inFlight, nil)
		if !allowed {
			t.Fatalf("engine 0 took one of two drains and engine 3 never served, but a second drain was held under %q: %s", gate, reason)
		}
	})
	t.Run("a-counts-only-consult-counts-the-live-row-and-the-in-flight-start", func(t *testing.T) {
		allowed, reason := unavailableHold(t, isvc, ir, 1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: without the pass's Instances the gate reads the live row and the count", allowed, reason, want)
		}
	})
	t.Run("an-instance-the-pass-did-not-name-stays-counted", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = []int32{1}
		allowed, reason := ctx.CheckUnavailability(1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: engine 0's row is not the pass's Instance 1", allowed, reason, want)
		}
	})
	t.Run("an-unknown-instance-changes-nothing", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = []int32{7}
		allowed, reason := ctx.CheckUnavailability(1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: no row carries index 7", allowed, reason, want)
		}
	})
}

// One live surge and its entry in the pass's counter use one of two available slots.
//
// Cells: coordination/Surging/budget.surgeExhausted/before
func TestCheckSurge_ThePassesOwnSurgesAreCountedOnce(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{maxSurge: "2", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain})
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].PodCount, ir.Status.InstanceStatuses[0].ServingPodCount = 2, 1
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: ir.Status.UpdateRevision}
	inFlight := workloadtypes.InFlightStarts{Surge: 1, Instances: []int32{0}}
	t.Run("the-budget-gate-counts-the-pass-own-surge-once", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = inFlight.Instances
		if allowed, reason := ctx.CheckSurge(inFlight.Surge); !allowed {
			t.Fatalf("held with %q, want the second surge admitted: the pass's own surge counts once", reason)
		}
	})
	t.Run("the-pass-entry-admits-the-second-surge", func(t *testing.T) {
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategySurgeThenDrain, inFlight, nil)
		if !allowed {
			t.Fatalf("held under %q with %q, want the second surge admitted", gate, reason)
		}
	})
}

// TestRowsOutsideThePass_LeavesTheSameRowsWhenThePassOpenedNone holds the
// filter the budget gates read through: with no starts this pass every row
// stays, and with starts only the pass's own Instances leave.
func TestRowsOutsideThePass_LeavesTheSameRowsWhenThePassOpenedNone(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	rows := ir.Status.InstanceStatuses
	if got := (GateContext{}).rowsOutsideThePass(rows); len(got) != len(rows) {
		t.Fatalf("rows outside an empty pass = %d, want %d", len(got), len(rows))
	}
	var got []int32
	for _, row := range (GateContext{InFlightInstances: []int32{0, 2}}).rowsOutsideThePass(rows) {
		got = append(got, row.Index)
	}
	if !slices.Equal(got, []int32{1, 3}) {
		t.Fatalf("rows outside the pass = %v, want [1 3]", got)
	}
}

// Editing a scaling policy during a rollout changes the counts used for pacing.

// strategyPair is the update strategies of the engine and the decoder.
type strategyPair = [2]v1beta1.UpdateStrategyType

// policyModelFollowers are the sides a policy may size when the roll
// starts: the decoder, the engine, and none for a policy added mid-roll.
var policyModelFollowers = []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent, ""}

// policyModelName names a configuration by its family, its members and
// settings, its policy edits and the ratio rule's setting.
func policyModelName(family string, cfg huntConfig, setting ratioModelSetting) string {
	return fmt.Sprintf("%s: %s policyEdits=%d %s", family, cfg.String(), cfg.policyEdits, setting.name)
}

// policyModelConfig is one configuration of the pair at a reference
// shape, both sides at 10 percent, under a setting of the ratio rule, with
// the follower named (none for a policy added mid-roll), one policy edit
// and one scale of the anchor tried at every moment, one failure, and the
// ratio readings on.
func policyModelConfig(family string, shape [2]int32, es, ds v1beta1.UpdateStrategyType, setting ratioModelSetting, follower v1beta1.ComponentType) huntConfig {
	cfg := ratioModelConfig(family, shape, es, ds, setting, false, "")
	cfg.follower, cfg.policyEdits = follower, 1
	cfg.name = policyModelName(family, cfg, setting)
	return cfg
}

// policyModelGroupConfig is policyModelConfig with the group's
// maxUnavailable and maxSurge at one Instance. No side's own 10 percent
// at the reference shapes goes below one, and a side of twelve or more
// Instances stands above it, so that side's second drain or surge is the
// group's budget gate's alone to deny.
func policyModelGroupConfig(shape [2]int32, pair strategyPair, setting ratioModelSetting, follower v1beta1.ComponentType) huntConfig {
	cfg := policyModelConfig("group", shape, pair[0], pair[1], setting, follower)
	cfg.groupUnavail, cfg.groupSurge = "1", "1"
	cfg.name = policyModelName("group", cfg, setting)
	return cfg
}

// withTwoEditsAndScales gives a configuration the full mode's bounds, two
// policy edits and two scales of the anchor, and names it again.
func withTwoEditsAndScales(family string, cfg huntConfig, setting ratioModelSetting) huntConfig {
	cfg.scales, cfg.policyEdits = 2, 2
	cfg.name = policyModelName(family, cfg, setting)
	return cfg
}

// policyModelSettings are the settings explored: the wide tolerance;
// the wide tolerance beside the chart's keepRatio setting; the
// chart's default tolerance; maintainRatio left to the operator's default;
// and in full mode the chart's keepRatio setting alone, where the batch
// step plans the shares and the rule's own readings are off.
func policyModelSettings(full bool) []ratioModelSetting {
	settings := ratioModelSettings()
	out := []ratioModelSetting{settings[0], settings[3], settings[1], settings[2]}
	if full {
		out = append(out, ratioModelSetting{name: "chart", defaults: huntRules(true, ptr.To(int32(5)), v1beta1.DecoderComponent)})
	}
	return out
}

// policyModelPairs are the strategy pairs explored: the pairs the ratio
// rule reaches (one or both sides patched in place), then the pairs the
// batch step governs.
func policyModelPairs() []strategyPair {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	return []strategyPair{
		{inPlace, inPlace}, {inPlace, recreate}, {surge, inPlace}, {recreate, inPlace}, {inPlace, surge},
		{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate},
	}
}

// policyModelConfigs lists the configurations: in bounded mode the
// decoder following the engine at three reference shapes under four
// strategy pairs, with the wide tolerance alone and beside the
// chart's setting, the engine following the decoder, the square shape, a
// policy added mid-roll, and ten configurations with the group's budgets
// at one Instance; in full mode every reference shape, strategy pair,
// setting and follower with two edits and two scales, the same shapes and
// pairs with the group's budgets at one Instance, and a seeded sample with
// gangs, a protocol change and a router beside the pair.
func policyModelConfigs(full bool) []huntConfig {
	settings := policyModelSettings(full)
	if full {
		out := append(policyModelFullConfigs(settings), policyModelFullGroupConfigs(settings)...)
		return append(out, policyModelSample(settings)...)
	}
	return append(policyModelBoundedConfigs(settings), policyModelBoundedGroupConfigs(settings)...)
}

// policyModelBoundedConfigs are the configurations CI explores with each
// side's own budget alone.
func policyModelBoundedConfigs(settings []ratioModelSetting) []huntConfig {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	wide, chart := settings[0], settings[1]
	pairs := []strategyPair{{inPlace, inPlace}, {inPlace, recreate}, {recreate, recreate}, {surge, surge}}
	var out []huntConfig
	for _, shape := range [][2]int32{{12, 8}, {30, 10}, {12, 4}} {
		for _, pair := range pairs {
			for _, setting := range []ratioModelSetting{wide, chart} {
				out = append(out, policyModelConfig("policy", shape, pair[0], pair[1], setting, dec))
			}
		}
	}
	for _, pair := range pairs {
		out = append(out, policyModelConfig("policy", [2]int32{12, 8}, pair[0], pair[1], wide, eng))
	}
	for _, pair := range pairs[:1] {
		out = append(out, policyModelConfig("policy", [2]int32{15, 15}, pair[0], pair[1], wide, dec),
			policyModelConfig("policy", [2]int32{15, 15}, pair[0], pair[1], wide, eng))
	}
	out = append(out,
		policyModelConfig("policy", [2]int32{15, 15}, surge, surge, wide, dec),
		policyModelConfig("policy", [2]int32{15, 15}, surge, surge, wide, eng))
	for _, pair := range []strategyPair{{inPlace, recreate}, {recreate, recreate}} {
		for _, setting := range []ratioModelSetting{wide, chart} {
			out = append(out, policyModelConfig("added", [2]int32{12, 8}, pair[0], pair[1], setting, ""))
		}
	}
	return out
}

// policyModelBoundedGroupConfigs are the configurations CI explores with
// the group's budgets at one Instance: the pairs the rule reaches at the
// shapes whose patched or surging side has an own budget of two or three,
// the pairs the batch step governs, the chart's keepRatio setting beside
// the rule, and a policy added mid-roll.
func policyModelBoundedGroupConfigs(settings []ratioModelSetting) []huntConfig {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	wide, chart := settings[0], settings[1]
	return []huntConfig{
		policyModelGroupConfig([2]int32{30, 10}, strategyPair{inPlace, inPlace}, wide, dec),
		policyModelGroupConfig([2]int32{12, 4}, strategyPair{inPlace, inPlace}, wide, dec),
		policyModelGroupConfig([2]int32{12, 8}, strategyPair{inPlace, recreate}, wide, dec),
		policyModelGroupConfig([2]int32{30, 10}, strategyPair{surge, inPlace}, wide, dec),
		policyModelGroupConfig([2]int32{12, 4}, strategyPair{surge, inPlace}, wide, dec),
		policyModelGroupConfig([2]int32{15, 15}, strategyPair{inPlace, surge}, wide, eng),
		policyModelGroupConfig([2]int32{30, 10}, strategyPair{recreate, recreate}, wide, dec),
		policyModelGroupConfig([2]int32{12, 8}, strategyPair{surge, surge}, wide, dec),
		policyModelGroupConfig([2]int32{12, 8}, strategyPair{inPlace, recreate}, chart, dec),
		policyModelGroupConfig([2]int32{12, 8}, strategyPair{inPlace, recreate}, wide, ""),
	}
}

// policyModelFullConfigs are every reference shape, strategy pair,
// setting and follower, with two policy edits and two scales of the
// anchor.
func policyModelFullConfigs(settings []ratioModelSetting) []huntConfig {
	var out []huntConfig
	for _, shape := range batchModelShapes {
		for _, pair := range policyModelPairs() {
			out = append(out, policyModelFullConfigsOf(shape, pair, settings)...)
		}
	}
	return out
}

// policyModelFullConfigsOf is one shape and strategy pair under every
// setting and follower, with the full mode's bounds.
func policyModelFullConfigsOf(shape [2]int32, pair strategyPair, settings []ratioModelSetting) []huntConfig {
	var out []huntConfig
	for _, setting := range settings {
		for _, follower := range policyModelFollowers {
			out = append(out, withTwoEditsAndScales("policy", policyModelConfig("policy", shape, pair[0], pair[1], setting, follower), setting))
		}
	}
	return out
}

// policyModelFullGroupConfigs are every reference shape and strategy
// pair with the group's budgets at one Instance: under the wide
// tolerance with every follower, and under the chart's keepRatio setting
// beside the rule with the decoder following; the full mode's bounds.
func policyModelFullGroupConfigs(settings []ratioModelSetting) []huntConfig {
	wide, chart := settings[0], settings[1]
	var out []huntConfig
	for _, shape := range batchModelShapes {
		for _, pair := range policyModelPairs() {
			for _, follower := range policyModelFollowers {
				out = append(out, withTwoEditsAndScales("group", policyModelGroupConfig(shape, pair, wide, follower), wide))
			}
			out = append(out, withTwoEditsAndScales("group", policyModelGroupConfig(shape, pair, chart, v1beta1.DecoderComponent), chart))
		}
	}
	return out
}

// policyModelSample is a seeded sample over the whole space: a protocol
// change, a router beside the pair, gangs of two and four, one or two
// edits and scales, up to two failures and a retry schedule of one.
func policyModelSample(settings []ratioModelSetting) []huntConfig {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	pairs := policyModelPairs()
	routers := []v1beta1.UpdateStrategyType{"", recreate, surge}
	rng := rand.New(rand.NewSource(20261110))
	var out []huntConfig
	for n := 0; n < 120; n++ {
		shape := batchModelShapes[rng.Intn(len(batchModelShapes))]
		pair := pairs[rng.Intn(len(pairs))]
		setting := settings[rng.Intn(len(settings))]
		cfg := ratioModelConfig("sample", shape, pair[0], pair[1], setting, rng.Intn(3) == 0, routers[rng.Intn(len(routers))])
		cfg.follower, cfg.policyEdits = policyModelFollowers[rng.Intn(len(policyModelFollowers))], int8(1+rng.Intn(2))
		cfg.scales, cfg.fails = int8(1+rng.Intn(2)), int8(rng.Intn(3))
		if rng.Intn(4) == 0 {
			cfg.maxAttempts = 1
		}
		if rng.Intn(4) == 0 {
			cfg = gangs(cfg, []int32{2, 4}[rng.Intn(2)], []int32{2, 4}[rng.Intn(2)])
			cfg.losses, cfg.refills = 1, 1
		}
		cfg.name = policyModelName("sample", cfg, setting)
		out = append(out, cfg)
	}
	return out
}

// policyModelKnown are the classes that record a known reading of the
// engine beside the ratio gate model's: the coordinator's follower write
// is a scale the operator did not make, one service pass after the
// anchor's or after the policy edit, and is read as one (the batch-step
// events model's reading); a gang short of a worker that the roll rebuilt
// with no gate asked, among the sampled gangs, is the batch-step model's
// decided reading. A class taken from a sibling model must be a reading
// there, or a renamed key would become a known class with an empty
// reading that never fails.
func policyModelKnown(t *testing.T) map[string]string {
	t.Helper()
	out := maps.Clone(ratioModelKnown)
	take := func(from map[string]string, model string, classes ...string) {
		for _, class := range classes {
			text, ok := from[class]
			if !ok || text == "" {
				t.Fatalf("class %q is not a known reading of %s", class, model)
			}
			out[class] = text
		}
	}
	take(eventModelKnown(), "the batch-step events model", "version-mix-from-a-follower-scale")
	take(batchModelKnown, "the batch-step model", "batch-promise-after-a-rebuild", "ratio-promise-after-a-rebuild", "version-mix-after-a-rebuild")
	return out
}

// policyModelRunner reads the policy model's classes: the ratio gate
// model's failing classes and known readings, with the follower's write
// beside them.
func policyModelRunner(t *testing.T) huntModelRunner {
	return huntModelRunner{fullEnv: "OME_RATIO_POLICY_HUNT", onlyEnv: "OME_RATIO_POLICY_HUNT_ONLY", failing: ratioModelFailing, known: policyModelKnown(t)}
}

// TestRatioGate_ReferenceShapesUnderAScalingPolicyEditedMidRoll drives
// the full gate stack over the reference prefill/decode shapes
// under maintainRatio while a proportional scaling policy sizes one side
// from the other and the operator adds, edits or removes the policy and
// scales the anchor at every moment of the roll: no hold without a way
// out, no two gates waiting on each other, no side past its own budget
// and no group past its budget, the reference following the spec, and
// every lead past the allowance or serving ratio outside the tolerance
// with a known cause.
func TestRatioGate_ReferenceShapesUnderAScalingPolicyEditedMidRoll(t *testing.T) {
	t.Parallel()
	runner := policyModelRunner(t)
	runner.explore(t, policyModelConfigs(runner.full()))
}

// Ratio decisions account for lost serving capacity and newly requested replicas.

func TestEvaluateSurge_CapacityRecoveryLadders(t *testing.T) {
	t.Parallel()
	engine := v1beta1.EngineComponent
	decoder := v1beta1.DecoderComponent
	router := v1beta1.RouterComponent
	tolerance := int32(25)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tolerance,
	}
	tests := []struct {
		name     string
		original map[v1beta1.ComponentType]int32
		desired  map[v1beta1.ComponentType]int32
	}{
		{
			name: "symmetric",
			desired: map[v1beta1.ComponentType]int32{
				engine:  8,
				decoder: 8,
			},
		},
		{
			name: "asymmetric",
			desired: map[v1beta1.ComponentType]int32{
				engine:  8,
				decoder: 4,
			},
		},
		{
			name: "asymmetric indivisible steps",
			desired: map[v1beta1.ComponentType]int32{
				engine:  3,
				decoder: 2,
			},
		},
		{
			name: "three components",
			desired: map[v1beta1.ComponentType]int32{
				engine:  8,
				decoder: 4,
				router:  2,
			},
		},
		{
			name: "desired reshape differs from original anchor",
			original: map[v1beta1.ComponentType]int32{
				engine:  8,
				decoder: 8,
			},
			desired: map[v1beta1.ComponentType]int32{
				engine:  8,
				decoder: 4,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			original := tc.original
			if original == nil {
				original = tc.desired
			}
			components := make([]v1beta1.ComponentType, 0, len(tc.desired))
			state := RatioState{
				Original:         original,
				Current:          make(map[v1beta1.ComponentType]int32, len(tc.desired)),
				Desired:          make(map[v1beta1.ComponentType]int32, len(tc.desired)),
				NewPods:          make(map[v1beta1.ComponentType]int32, len(tc.desired)),
				Serving:          make(map[v1beta1.ComponentType]int32, len(tc.desired)),
				RecoveryEligible: make(map[v1beta1.ComponentType]bool, len(tc.desired)),
				InFlightSurge:    map[v1beta1.ComponentType]int32{},
			}
			var wantSteps int32
			for _, component := range []v1beta1.ComponentType{engine, decoder, router} {
				target, ok := tc.desired[component]
				if !ok {
					continue
				}
				components = append(components, component)
				state.Current[component] = target
				state.Desired[component] = target
				state.RecoveryEligible[component] = true
				wantSteps += target
			}
			var steps int32

			for steps < wantSteps {
				progressed := false
				for _, component := range components {
					state.RecoveryEligible[component] = state.Serving[component] < state.Desired[component]
					if !state.RecoveryEligible[component] {
						continue
					}
					decision := EvaluateSurge(pacing, state, component, 1)
					if decision.AllowedSurgeDelta == 0 {
						continue
					}
					if decision.AllowedSurgeDelta != 1 {
						t.Fatalf("recovery must advance one replica at a time: got %+v", decision)
					}
					state.Serving[component]++
					state.NewPods[component]++
					steps++
					progressed = true
					break
				}
				if !progressed {
					t.Fatalf("capacity recovery deadlocked after %d steps at serving=%v", steps, state.Serving)
				}
			}

			for _, component := range components {
				if state.Serving[component] != tc.desired[component] {
					t.Fatalf("recovery did not reach desired shape: serving=%v desired=%v", state.Serving, tc.desired)
				}
			}
		})
	}
}

func TestEvaluateSurge_CapacityRecoveryUsesDesiredRatio(t *testing.T) {
	t.Parallel()
	tolerance := int32(25)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tolerance,
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Current: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Desired: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 4,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  2,
			v1beta1.DecoderComponent: 2,
		},
		RecoveryEligible: map[v1beta1.ComponentType]bool{
			v1beta1.EngineComponent:  true,
			v1beta1.DecoderComponent: true,
		},
		InFlightSurge: map[v1beta1.ComponentType]int32{},
	}

	if decision := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 1); decision.AllowedSurgeDelta != 0 {
		t.Fatalf("decoder is ahead in the desired 8:4 ratio and must wait: %+v", decision)
	}
	if decision := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 1); decision.AllowedSurgeDelta != 1 {
		t.Fatalf("engine is behind in the desired 8:4 ratio and must advance: %+v", decision)
	}
}

func TestEvaluateSurge_CapacityDeficitPreservesStrictMultiDelta(t *testing.T) {
	t.Parallel()
	tolerance := int32(50)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tolerance,
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Current: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Desired: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		NewPods: map[v1beta1.ComponentType]int32{},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 4,
		},
		RecoveryEligible: map[v1beta1.ComponentType]bool{
			v1beta1.EngineComponent:  true,
			v1beta1.DecoderComponent: true,
		},
	}

	decision := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 2)
	if decision.AllowedSurgeDelta != 2 || decision.Reason != "within tolerance" {
		t.Fatalf("recovery fallback must preserve an ordinary in-band multi-surge decision: %+v", decision)
	}
}

func TestEvaluateSurge_CapacityRecoverySerializesAndKeepsDrainsStrict(t *testing.T) {
	t.Parallel()
	tolerance := int32(25)
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: &tolerance,
	}
	state := RatioState{
		Original: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Current: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Desired: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  8,
			v1beta1.DecoderComponent: 8,
		},
		Serving: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  0,
			v1beta1.DecoderComponent: 0,
		},
		RecoveryEligible: map[v1beta1.ComponentType]bool{
			v1beta1.EngineComponent:  true,
			v1beta1.DecoderComponent: true,
		},
		InFlightSurge: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent: 1,
		},
	}

	if decision := EvaluateSurge(pacing, state, v1beta1.EngineComponent, 4); decision.AllowedSurgeDelta != 0 {
		t.Fatalf("an active recovery surge must serialize later starts: %+v", decision)
	}
	if decision := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, 4); decision.AllowedSurgeDelta != 1 {
		t.Fatalf("an independent zero-serving peer must retain its one-pod bootstrap: %+v", decision)
	}
	if decision := EvaluateSurge(pacing, state, v1beta1.DecoderComponent, -1); decision.AllowedSurgeDelta != 0 {
		t.Fatalf("capacity recovery must not relax the strict drain path: %+v", decision)
	}
}

func mkZeroServingRatioFixture() *v1beta1.InferenceService {
	isvc := mkSymmetricRatioFixture(25)
	maxSurge := intstr.FromInt32(4)
	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxSurge = &maxSurge
	pinActiveRun(isvc) // re-pin so the recorded plan carries the surge budget the fixture declares
	isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original = map[v1beta1.ComponentType]int32{
		v1beta1.EngineComponent:  8,
		v1beta1.DecoderComponent: 8,
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 8, ServingReplicas: 0},
		},
		v1beta1.DecoderComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 8, ServingReplicas: 0},
		},
	}
	return isvc
}

// The pair is an engine beside a router, which the batch step does not
// govern, so the band's recovery ladder answers through the full stack.
func TestCheckRatio_CapacityRecoveryUsesAuthoritativeIRState(t *testing.T) {
	t.Parallel()
	isvc := withRouterForDecoder(mkZeroServingRatioFixture())
	failed := make([]v1beta1.OMENativeInstanceStatus, 8)
	for i := range failed {
		failed[i] = v1beta1.OMENativeInstanceStatus{
			Index: int32(i),
			Phase: v1beta1.OMENativeInstanceFailed,
		}
	}
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{
		v1beta1.EngineComponent: failed,
		v1beta1.RouterComponent: failed,
	})

	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Fatalf("an all-zero serving group with positive authoritative shape must start recovery: %s", reason)
	}
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, v1beta1.EngineComponent, "", forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 1, 0); allowed {
		t.Fatalf("same-wakeup surge accounting must prevent repeated bootstrap even with MaxSurge greater than one: %s", reason)
	}
}

func TestCheckRatio_CapacityRecoveryCountsPersistedSurge(t *testing.T) {
	t.Parallel()
	isvc := mkZeroServingRatioFixture()
	engineInstances := []v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate,
			Step: workloadtypes.UpdateStepSurge,
		},
	}}
	client := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{
		v1beta1.EngineComponent: engineInstances,
	})

	engineCtx := ResolveGateContext(context.Background(), client, isvc, v1beta1.EngineComponent)
	if allowed, reason := engineCtx.CheckRatio(0, 0, +1); allowed {
		t.Fatalf("persisted surge must prevent a second recovery bootstrap: %s", reason)
	}
	decoderCtx := ResolveGateContext(context.Background(), client, isvc, v1beta1.DecoderComponent)
	if allowed, reason := decoderCtx.CheckRatio(0, 0, +1); !allowed {
		t.Fatalf("a peer without an active surge must retain its bootstrap: %s", reason)
	}
}

func TestCheckRatio_CapacityRecoveryRequiresCompletePositiveObservation(t *testing.T) {
	t.Parallel()
	t.Run("missing member IR uses strict ratio path", func(t *testing.T) {
		isvc := mkZeroServingRatioFixture()
		delete(isvc.Status.Components, v1beta1.DecoderComponent)
		ctx := ResolveGateContext(context.Background(), fakeClientForISVC(isvc), isvc, v1beta1.EngineComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); allowed {
			t.Fatalf("missing member IR must not activate recovery relaxation: %s", reason)
		}
	})

	t.Run("missing member IR preserves nil-tolerance pass-through", func(t *testing.T) {
		isvc := mkZeroServingRatioFixture()
		isvc.Spec.Rollout.Groups[0].MaintainRatio.Tolerance = nil
		pinActiveRun(isvc) // re-pin: the tolerance edit must be part of the pinned plan
		delete(isvc.Status.Components, v1beta1.DecoderComponent)
		ctx := ResolveGateContext(context.Background(), fakeClientForISVC(isvc), isvc, v1beta1.EngineComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); !allowed || !strings.Contains(reason, "no ratio tolerance") {
			t.Fatalf("missing IR must preserve the strict path's nil-tolerance decision: allowed=%t reason=%q", allowed, reason)
		}
	})

	t.Run("non-positive member shape disables recovery", func(t *testing.T) {
		isvc := mkZeroServingRatioFixture()
		isvc.Status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 0, ServingReplicas: 0},
		}
		ctx := ResolveGateContext(context.Background(), fakeClientForISVC(isvc), isvc, v1beta1.EngineComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); allowed {
			t.Fatalf("an incompletely observed group must not use recovery relaxation: %s", reason)
		}
	})
}

func TestCheckRatio_CapacityRecoveryDistinguishesDeficitFromScaleDown(t *testing.T) {
	t.Parallel()
	t.Run("zero-serving positive shape bootstraps", func(t *testing.T) {
		isvc := mkSymmetricRatioFixture(25)
		isvc.Status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 0},
		}
		ctx := ResolveGateContext(context.Background(), fakeClientForISVC(isvc), isvc, v1beta1.DecoderComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); !allowed {
			t.Fatalf("zero serving below a positive authoritative shape must bootstrap: %s", reason)
		}
	})

	t.Run("fully serving smaller shape stays strict", func(t *testing.T) {
		isvc := mkSymmetricRatioFixture(25)
		isvc.Status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 2},
		}
		client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{
			v1beta1.DecoderComponent: ptr.To(int32(2)),
		}, nil)
		ctx := ResolveGateContext(context.Background(), client, isvc, v1beta1.DecoderComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); allowed {
			t.Fatalf("serving at desired scale with stale extra status Instances has no recovery deficit: %s", reason)
		}
	})

	t.Run("explicit zero desired shape does not recover", func(t *testing.T) {
		isvc := mkSymmetricRatioFixture(25)
		isvc.Status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 0},
		}
		client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{
			v1beta1.DecoderComponent: ptr.To(int32(0)),
		}, nil)
		ctx := ResolveGateContext(context.Background(), client, isvc, v1beta1.DecoderComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); allowed {
			t.Fatalf("scale-to-zero must not be mistaken for a serving deficit: %s", reason)
		}
	})

	t.Run("explicit zero desired shape keeps strict drains", func(t *testing.T) {
		isvc := mkSymmetricRatioFixture(25)
		client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{
			v1beta1.DecoderComponent: ptr.To(int32(0)),
		}, nil)
		ctx := ResolveGateContext(context.Background(), client, isvc, v1beta1.DecoderComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, -1); !allowed {
			t.Fatalf("scale-to-zero must keep the existing strict drain decision: %s", reason)
		}
	})

	t.Run("nil desired shape uses API default", func(t *testing.T) {
		isvc := mkZeroServingRatioFixture()
		client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{
			v1beta1.EngineComponent:  nil,
			v1beta1.DecoderComponent: nil,
		}, nil)
		ctx := ResolveGateContext(context.Background(), client, isvc, v1beta1.EngineComponent)
		if allowed, reason := ctx.CheckRatio(0, 0, +1); !allowed {
			t.Fatalf("omitted spec.replicas defaults to one and may recover its missing serving slot: %s", reason)
		}
	})
}

// mkScaleUpRatioState is the picture of a group scaled up while its roll
// settles, in the pass before the ISVC pass rewrites the reference to the
// new counts: 6 engines and 2 decoders behind 2 routers in one RatioBalanced
// group, every member SurgeThenDrain, scaled to 7 engines and 3 decoders. The
// new Instances do not serve yet, so the engine and the decoder each serve
// fewer pods than they desire and read as recovery-eligible, while each still
// serves its recorded count. The decoder has rolled 1 of its 3 desired
// Instances, the engine newE of its 7 and the routers newR of their 2.
func mkScaleUpRatioState(newE, newR int32) RatioState {
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	return RatioState{
		Original:         map[v1beta1.ComponentType]int32{eng: 6, dec: 2, rtr: 2},
		Current:          map[v1beta1.ComponentType]int32{eng: 7, dec: 3, rtr: 2},
		Desired:          map[v1beta1.ComponentType]int32{eng: 7, dec: 3, rtr: 2},
		Serving:          map[v1beta1.ComponentType]int32{eng: 6, dec: 2, rtr: 2},
		NewPods:          map[v1beta1.ComponentType]int32{eng: newE, dec: 1, rtr: newR},
		RecoveryEligible: map[v1beta1.ComponentType]bool{eng: true, dec: true},
		InFlightSurge:    map[v1beta1.ComponentType]int32{},
	}
}

// TestEvaluateSurge_ScaleUpKeepsLockstepArmed pins that the recovery
// fallback cannot disarm the new-revision lockstep. With the group scaled up
// mid-roll every member is short of its desired count, but none has lost a
// pod: each still serves its recorded count. The decoder's second surge (1 of
// 3 rolled, the engine at 0 of 7, a lead of 33 points at a tolerance of 10)
// is refused by the lockstep and stays refused through the fallback; the
// engine, behind, proceeds; once the engine is level the decoder's surge is
// admitted again, so the pair converges.
func TestEvaluateSurge_ScaleUpKeepsLockstepArmed(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(10),
	}
	const lockstepReason = "surge would outpace peer new-revision rollout past tolerance"

	if d := EvaluateSurge(pacing, mkScaleUpRatioState(0, 0), dec, 1); d.AllowedSurgeDelta != 0 || !d.SkewRejected || d.Reason != lockstepReason {
		t.Fatalf("decoder 1 of 3 against engine 0 of 7 at tol 10 must stay held by the lockstep: %+v", d)
	}
	if d := EvaluateSurge(pacing, mkScaleUpRatioState(1, 1), dec, 1); d.AllowedSurgeDelta != 0 || d.Reason != lockstepReason {
		t.Fatalf("decoder 1 of 3 against engine 1 of 7 (a lead of 19 points) must stay held: %+v", d)
	}
	if d := EvaluateSurge(pacing, mkScaleUpRatioState(0, 0), eng, 1); d.AllowedSurgeDelta != 1 {
		t.Fatalf("the engine, behind, must proceed: %+v", d)
	}
	if d := EvaluateSurge(pacing, mkScaleUpRatioState(3, 1), dec, 1); d.AllowedSurgeDelta != 1 {
		t.Fatalf("decoder 1 of 3 behind engine 3 of 7 and routers 1 of 2 must proceed again: %+v", d)
	}
	// The hold is the lockstep's, whatever the member's recovery standing:
	// a surge the fallback could otherwise serialize is refused the same way.
	state := mkScaleUpRatioState(0, 0)
	state.InFlightSurge[dec] = 1
	if d := EvaluateSurge(pacing, state, dec, 1); d.AllowedSurgeDelta != 0 || d.Reason != lockstepReason {
		t.Fatalf("an in-flight surge changes nothing about the lockstep's hold: %+v", d)
	}
}

// TestEvaluateSurge_LostServingPodRecovers pins what the fallback does: a
// member that lost a serving pod on the running revision refills
// it, with a level peer through the band's rejection and, below its anchor,
// even while the lockstep would hold it. The same lead at the anchor count
// stays held, so the anchor is the boundary.
func TestEvaluateSurge_LostServingPodRecovers(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := func(tol int32) v1beta1.CoordinationPacing {
		return v1beta1.CoordinationPacing{
			Type:                  v1beta1.CoordinationPacingRatioBalanced,
			RatioTolerancePercent: int32Ptr(tol),
		}
	}
	state := func(servingE, desiredE, newE int32) RatioState {
		return RatioState{
			Original:         map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
			Current:          map[v1beta1.ComponentType]int32{eng: 8, dec: 8},
			Desired:          map[v1beta1.ComponentType]int32{eng: desiredE, dec: 8},
			Serving:          map[v1beta1.ComponentType]int32{eng: servingE, dec: 8},
			NewPods:          map[v1beta1.ComponentType]int32{eng: newE, dec: 0},
			RecoveryEligible: map[v1beta1.ComponentType]bool{eng: servingE < desiredE},
			InFlightSurge:    map[v1beta1.ComponentType]int32{},
		}
	}
	const recoveryReason = "capacity recovery advances a lagging Component"

	// Four engine pods lost, nobody ahead: the band refuses 5:8 at tol 25 and
	// the fallback refills.
	if d := EvaluateSurge(pacing(25), state(4, 8, 0), eng, 1); d.AllowedSurgeDelta != 1 || d.Reason != recoveryReason {
		t.Fatalf("an engine at 4 of 8 serving with a level peer must recover: %+v", d)
	}
	// Two engine pods lost while the engine is 3 of 8 rolled against a
	// decoder at none: the lockstep would hold a lead of 37 points at tol 20,
	// but the engine serves below its anchor, so the refill goes through.
	if d := EvaluateSurge(pacing(20), state(6, 8, 3), eng, 1); d.AllowedSurgeDelta != 1 || d.Reason != recoveryReason {
		t.Fatalf("an engine below its anchor must keep recovering past the lockstep: %+v", d)
	}
	// Every recorded pod serving and one more desired (a scale-up the ISVC
	// pass has not yet written into the reference): nothing was lost, and 3
	// of 9 against none is still a lead of 33 points, so the lockstep holds.
	if d := EvaluateSurge(pacing(20), state(8, 9, 3), eng, 1); d.AllowedSurgeDelta != 0 || !d.SkewRejected {
		t.Fatalf("an engine at its recorded count that only desires more must stay held: %+v", d)
	}
}

// TestEvaluateSurge_ScaleUpWithNoRollingPeerSurgesFreely pins that the
// rule only bites while a peer is still rolling: a member alone in its group
// surges freely, and a member whose peer has finished its roll is admitted
// by the surge tiebreaker.
func TestEvaluateSurge_ScaleUpWithNoRollingPeerSurgesFreely(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(10),
	}
	alone := RatioState{
		Original:         map[v1beta1.ComponentType]int32{eng: 6},
		Current:          map[v1beta1.ComponentType]int32{eng: 7},
		Desired:          map[v1beta1.ComponentType]int32{eng: 7},
		Serving:          map[v1beta1.ComponentType]int32{eng: 6},
		NewPods:          map[v1beta1.ComponentType]int32{eng: 4},
		RecoveryEligible: map[v1beta1.ComponentType]bool{eng: true},
	}
	if d := EvaluateSurge(pacing, alone, eng, 1); d.AllowedSurgeDelta != 1 {
		t.Fatalf("a single-member group scaled up mid-roll must keep surging: %+v", d)
	}
	finished := mkScaleUpRatioState(6, 2)
	if d := EvaluateSurge(pacing, finished, dec, 1); d.AllowedSurgeDelta != 1 {
		t.Fatalf("peers fully rolled no longer pace the decoder: %+v", d)
	}
}

// mkScaleUpRatioFixture is the scale-up picture of mkScaleUpRatioState as the
// production gate reads it, on a pair the batch step does not govern: an
// engine beside a router with an anchor of 6:2, the two desiring 7 and 3
// with their new Instances not serving yet, the router 1 of 2 rolled and the
// engine at none.
func mkScaleUpRatioFixture() *v1beta1.InferenceService {
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	isvc := mkRatioProgressFixture(10, 6, 0, 2, 1)
	isvc.Status.Components[eng] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 7, ServingReplicas: 6, UpdatedReplicas: 0,
	}}
	isvc.Status.Components[rtr] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 3, ServingReplicas: 2, UpdatedReplicas: 1,
	}}
	return isvc
}

// TestEvaluateUpdateGate_ScaleUpKeepsLockstepArmed reads the scale-up picture
// through the production decision site, where recovery eligibility is derived
// from the authoritative InferenceReplica shape: the router's second surge
// is held on gate Ratio by the lockstep, the engine proceeds, and a router
// that really lost a pod is still refilled.
func TestEvaluateUpdateGate_ScaleUpKeepsLockstepArmed(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	isvc := mkScaleUpRatioFixture()
	client := fakeClientForISVC(isvc)
	allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, rtr, "", forwardTarget(isvc, rtr), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
		t.Fatalf("router 1 of 2 against engine 0 of 6 must be held on gate Ratio by the lockstep after the scale-up: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, isvc, eng, "", forwardTarget(isvc, eng), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Fatalf("the engine, behind, must proceed: %s", reason)
	}

	lost := mkScaleUpRatioFixture()
	lost.Status.Components[rtr] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 3, ServingReplicas: 1, UpdatedReplicas: 1,
	}}
	routerCtx := ResolveGateContext(context.Background(), fakeClientForISVC(lost), lost, rtr)
	if allowed, reason := routerCtx.CheckRatio(0, 0, +1); !allowed || !strings.Contains(reason, "capacity recovery") {
		t.Fatalf("a router that lost a serving pod below its anchor must still be refilled: allowed=%v reason=%q", allowed, reason)
	}
}

func TestEvaluateUpdateGate_WaitsForTheFirstReplacementBelowTheServingRange(t *testing.T) {
	t.Parallel()
	eng, router := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng:    {desired: 8, strategy: surge, surging: 1},
		router: {desired: 8, strategy: surge},
	}
	engine := batchReplica(eng, members[eng])
	for range 3 {
		oldPodGone(engine)
	}
	group := batchGroupFixture{components: []v1beta1.ComponentType{eng, router}, tolerance: ptr.To(int32(25))}
	isvc := batchService(group, members)
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(engine, batchReplica(router, members[router])).Build()
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(why, "1 replacement open") {
		t.Fatalf("only 5 engines serve beside 8 routers and one replacement is pending: allowed=%v gate=%q reason=%q", allowed, gate, why)
	}
}

// A resized group measures progress against its current replica counts.

// mkRatioPairFixture is a prefill/decode pair (engine beside decoder) in one
// rollingUpdate group under maintainRatio at the given tolerance, with the
// ratio reference an earlier pass recorded and each side's replica counters
// as the replica publishes them. The replica specs are supplied to the fake
// client by the caller, since the spec is what the reference follows.
func mkRatioPairFixture(tol int32, recorded map[v1beta1.ComponentType]int32, lifecycle map[v1beta1.ComponentType]v1beta1.LifecycleStatus) *v1beta1.InferenceService {
	components := map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	for c, l := range lifecycle {
		l := l
		components[c] = v1beta1.ComponentStatusSpec{Lifecycle: &l}
	}
	return pinActiveRun(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:          "0",
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:        v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: recorded},
				}},
			},
			Components: components,
		},
	})
}

// TestCheckRatio_ResizedDecodeSideIsFinishedAtItsNewCount is the reference
// shape: a prefill/decode service recorded at 15 prefill and 15 decode,
// both SurgeThenDrain at maxSurge 10 percent under maintainRatio tolerance
// 20, resized to 30 prefill and 10 decode and pushed to a new revision. All
// 10 decoders are on the new revision and the prefill side has 18 of 30.
// Read against the recorded 15:15, the lockstep would see the decoders at
// 10 of 15, never finished, and the prefill side at 18 of 15, so every
// prefill surge would be held with "surge would outpace peer new-revision
// rollout past tolerance" for good. The decode side is finished at its
// current count of 10, so it paces nobody; and once the ISVC pass has
// rewritten the reference to 30:10, the band admits the surge too.
//
// The ratio consult is asked directly; on a pair whose engine and decoder
// both step, the batch step takes its place in the gate stack.
func TestCheckRatio_ResizedDecodeSideIsFinishedAtItsNewCount(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	isvc := mkRatioPairFixture(20, map[v1beta1.ComponentType]int32{eng: 15, dec: 15}, map[v1beta1.ComponentType]v1beta1.LifecycleStatus{
		eng: {Replicas: 30, ServingReplicas: 30, UpdatedReplicas: 18},
		dec: {Replicas: 10, ServingReplicas: 10, UpdatedReplicas: 10},
	})
	client := fakeClientForISVCWithDesiredAndInstances(isvc, map[v1beta1.ComponentType]*int32{
		eng: int32Ptr(30), dec: int32Ptr(10),
	}, nil)

	// The pass between the resize and the reference rewrite: the lockstep
	// reads each side against its current desired count.
	gate := ResolveGateContext(context.Background(), client, isvc, eng)
	if _, reason := gate.CheckRatio(0, 0, +1); strings.Contains(reason, "outpace") {
		t.Fatalf("10 of 10 decoders are finished at the decode side's current count, so the lockstep must not hold the prefill surge: %s", reason)
	}
	if allowed, reason := gate.checkRatioLockstep(""); !allowed {
		t.Fatalf("the lockstep alone must not hold the prefill side either: %s", reason)
	}

	// The ISVC pass rewrites the reference to the counts the spec asks for.
	g := ratioGroup(eng, dec)
	obs, err := buildGroupObservation(context.Background(), client, isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	state := buildRatioState(isvc, g, obs, map[v1beta1.ComponentType]map[string]int32{})
	if state.Original[eng] != 30 || state.Original[dec] != 10 {
		t.Fatalf("the reference must follow the resize to 30:10; got %v", state.Original)
	}
	isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original = state.Original

	gate = ResolveGateContext(context.Background(), client, isvc, eng)
	if allowed, reason := gate.CheckRatio(0, 0, +1); !allowed {
		t.Fatalf("a prefill surge at 18 of 30 beside 10 of 10 decoders, reference 30:10 at tolerance 20, must be admitted: %s", reason)
	}
}

// TestCheckRatio_ScaledDownPairDrainsAgainstTheNewCounts is the band's half
// of the same rule: 8 prefill and 4 decode, both RecreatePod one at a time
// under maintainRatio tolerance 20, scaled to 7 and 3 at the first new pod.
// With the prefill side's first replacement still starting the fleet serves
// 6:3. Against the recorded 8:4 the decode side's first drain projects 6:2,
// three to one against two to one, 50 points off and past twice the
// tolerance, so it is refused for good. Against 7:3 the same drain is the
// one step the tiebreaker admits (three to one against 7:3's 2.33, within
// twice the tolerance), and the prefill side's next drain once its
// replacement serves projects 6:3, inside the band; so both sides finish.
//
// The ratio consult is asked directly; on a pair whose engine and decoder
// both step, the batch step takes its place in the gate stack.
func TestCheckRatio_ScaledDownPairDrainsAgainstTheNewCounts(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	firstNewPod := map[v1beta1.ComponentType]v1beta1.LifecycleStatus{
		eng: {Replicas: 7, ServingReplicas: 6, UpdatedReplicas: 0},
		dec: {Replicas: 3, ServingReplicas: 3, UpdatedReplicas: 0},
	}
	desired := map[v1beta1.ComponentType]*int32{eng: int32Ptr(7), dec: int32Ptr(3)}
	isvc := mkRatioPairFixture(20, map[v1beta1.ComponentType]int32{eng: 8, dec: 4}, firstNewPod)
	client := fakeClientForISVCWithDesiredAndInstances(isvc, desired, nil)

	if allowed, reason := ResolveGateContext(context.Background(), client, isvc, dec).CheckRatio(0, 0, -1); allowed || !strings.Contains(reason, "skew") {
		t.Fatalf("against the stale 8:4 the decode drain reads 6:2, 50 points off, and is refused: allowed=%v reason=%q", allowed, reason)
	}

	g := ratioGroup(eng, dec)
	obs, err := buildGroupObservation(context.Background(), client, isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	state := buildRatioState(isvc, g, obs, map[v1beta1.ComponentType]map[string]int32{})
	if state.Original[eng] != 7 || state.Original[dec] != 3 {
		t.Fatalf("the reference must follow the scale to 7:3; got %v", state.Original)
	}
	isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original = state.Original

	if allowed, reason := ResolveGateContext(context.Background(), client, isvc, dec).CheckRatio(0, 0, -1); !allowed {
		t.Fatalf("against 7:3 the decode side's first drain (6:3 to 6:2) must be admitted: %s", reason)
	}

	// The prefill replacement serves; its next drain projects 6:3 against 7:3.
	isvc.Status.Components[eng] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 7, ServingReplicas: 7, UpdatedReplicas: 1,
	}}
	client = fakeClientForISVCWithDesiredAndInstances(isvc, desired, nil)
	if allowed, reason := ResolveGateContext(context.Background(), client, isvc, eng).CheckRatio(0, 0, -1); !allowed {
		t.Fatalf("the prefill side's next drain at 7:3 serving must be admitted: %s", reason)
	}
}

// TestEvaluateSurge_PeerIsFinishedAtItsCurrentDesiredCount pins the
// lockstep's reading of a resized side in the pass before the reference is
// rewritten: progress is measured over each side's current desired count,
// a side whose new-revision Instances reach that count is finished and
// paces nobody, and a side resized above its start count is measured over
// the count it rolls toward. A caller that supplies no desired counts is
// measured over the reference it supplies.
func TestEvaluateSurge_PeerIsFinishedAtItsCurrentDesiredCount(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pacing := v1beta1.CoordinationPacing{
		Type:                  v1beta1.CoordinationPacingRatioBalanced,
		RatioTolerancePercent: int32Ptr(20),
	}
	resized := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 15, dec: 15},
		Current:  map[v1beta1.ComponentType]int32{eng: 30, dec: 10},
		Desired:  map[v1beta1.ComponentType]int32{eng: 30, dec: 10},
		Serving:  map[v1beta1.ComponentType]int32{eng: 30, dec: 10},
		NewPods:  map[v1beta1.ComponentType]int32{eng: 18, dec: 10},
	}
	if held, reason := LockstepHold(pacing, resized, eng); held {
		t.Fatalf("10 of 10 decoders are finished at the decode side's current count; the prefill side must not be held: %s", reason)
	}

	onReferenceOnly := resized
	onReferenceOnly.Desired = nil
	if held, _ := LockstepHold(pacing, onReferenceOnly, eng); !held {
		t.Fatalf("with no desired counts the lockstep reads the reference, where 10 of 15 decoders still trail 18 of 15 prefill")
	}

	rewritten := resized
	rewritten.Original = map[v1beta1.ComponentType]int32{eng: 30, dec: 10}
	if d := EvaluateSurge(pacing, rewritten, eng, 1); d.AllowedSurgeDelta != 1 || d.Reason != "within tolerance" {
		t.Fatalf("with the reference at 30:10 a prefill surge projects 31:10, inside the band: %+v", d)
	}

	grown := RatioState{
		Original: map[v1beta1.ComponentType]int32{eng: 4, dec: 2},
		Current:  map[v1beta1.ComponentType]int32{eng: 8, dec: 2},
		Desired:  map[v1beta1.ComponentType]int32{eng: 8, dec: 2},
		Serving:  map[v1beta1.ComponentType]int32{eng: 8, dec: 2},
		NewPods:  map[v1beta1.ComponentType]int32{eng: 4, dec: 1},
	}
	if held, reason := LockstepHold(pacing, grown, eng); held {
		t.Fatalf("4 of 8 prefill is level with 1 of 2 decode once the prefill side is measured over its new count: %s", reason)
	}
}

// A larger group still limits how far one side can advance.

// mkScaledUpReferenceFixture is the scale-up picture one service pass after
// the group's reference followed the new counts: 6 engines and 2 routers in
// one RatioBalanced group at tolerance 10, scaled to 7 engines and 3 routers
// while the roll settles. The reference reads 7:3, each side has its new
// Instance's row with a Create attempt open and no pod serving yet, so the
// engine serves 6 of 7 and the router 2 of 3. The router has rolled 1 of its
// 3, the engine 0 of its 7.
func mkScaledUpReferenceFixture() (*v1beta1.InferenceService, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus) {
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	isvc := mkRatioProgressFixture(10, 7, 0, 3, 1)
	isvc.Status.Components[eng] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 7, ServingReplicas: 6, UpdatedReplicas: 0,
	}}
	isvc.Status.Components[rtr] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 3, ServingReplicas: 2, UpdatedReplicas: 1,
	}}
	creating := func(index int32) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{
			Index: index, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, Step: "CreatePods", TargetRevision: "rev-2"},
		}
	}
	return isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{
		eng: {creating(6)},
		rtr: {creating(2)},
	}
}

// TestEvaluateUpdateGate_ScaleUpKeepsTheLockstepHoldOnceTheReferenceFollowsTheSpec
// reads the scale-up picture through the production decision site in the
// pass after the reference moved to the new counts, which is where the roll
// spends the whole time the new Instances take to come up. The router, 1 of
// 3 rolled against an engine at 0 of 7, leads by 33 points at a tolerance
// of 10: the lockstep holds its second surge, and a side that lost no pod
// keeps that hold while its new Instance is still being created, and still
// once it serves. The engine, behind, waits on the serving band only while
// the fleet is short of the counts the reference names (6:2 against 7:3)
// and proceeds once the new Instances serve. A router that lost a serving
// pod beside the one coming up is short of capacity and is still refilled.
func TestEvaluateUpdateGate_ScaleUpKeepsTheLockstepHoldOnceTheReferenceFollowsTheSpec(t *testing.T) {
	t.Parallel()
	eng, rtr := v1beta1.EngineComponent, v1beta1.RouterComponent
	isvc, rows := mkScaledUpReferenceFixture()
	client := fakeClientForISVCWithInstances(isvc, rows)
	allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, rtr, "", forwardTarget(isvc, rtr), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
		t.Fatalf("router 1 of 3 against engine 0 of 7 must stay held on gate Ratio by the lockstep while its new Instance comes up: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, isvc, eng, "", forwardTarget(isvc, eng), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "skew") {
		t.Fatalf("the engine at 6 of 7 serving beside a router at 2 of 3 must wait on the serving band until the new Instances serve: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}

	served, _ := mkScaledUpReferenceFixture()
	served.Status.Components[eng] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 7, ServingReplicas: 7, UpdatedReplicas: 0,
	}}
	served.Status.Components[rtr] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 3, ServingReplicas: 3, UpdatedReplicas: 1,
	}}
	client = fakeClientForISVC(served)
	if allowed, gate, reason := EvaluateUpdateGate(context.Background(), client, served, rtr, "", forwardTarget(served, rtr), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
		t.Fatalf("router 1 of 3 against engine 0 of 7 must stay held by the lockstep once the new Instances serve: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, _, reason := EvaluateUpdateGate(context.Background(), client, served, eng, "", forwardTarget(served, eng), nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !allowed {
		t.Fatalf("the engine, behind, must proceed once the new Instances serve: %s", reason)
	}

	lost, rows := mkScaledUpReferenceFixture()
	lost.Status.Components[rtr] = v1beta1.ComponentStatusSpec{Lifecycle: &v1beta1.LifecycleStatus{
		Replicas: 3, ServingReplicas: 1, UpdatedReplicas: 1,
	}}
	routerCtx := ResolveGateContext(context.Background(), fakeClientForISVCWithInstances(lost, rows), lost, rtr)
	if allowed, reason := routerCtx.CheckRatio(0, 0, +1); !allowed || !strings.Contains(reason, "capacity recovery") {
		t.Fatalf("a router that lost a serving pod beside its new Instance must still be refilled: allowed=%v reason=%q", allowed, reason)
	}
}

// A group limits how many extra instances may start.

// gangRollPhase is the phase the coordination pass computes for the fixture
// under the named policy: the old gangs' pods beside the promoted and the
// replacement gangs' pods, a failed gang with none.
func gangRollPhase(policy v1beta1.CoordinationPolicy, f gangRollFixture) v1beta1.CoordinationPhase {
	eng := v1beta1.EngineComponent
	ir := gangRollReplica(f)
	pods := map[string]int32{
		batchRevision(eng, "old"):    (f.desired - f.promoted - f.failed) * gangPods,
		batchRevision(eng, "target"): (f.promoted + f.open) * gangPods,
	}
	obs := GroupObservation{
		Group:      ResolvedGroup{Name: "0", Policy: policy, Components: []v1beta1.ComponentType{eng}},
		Components: map[v1beta1.ComponentType]ComponentObservation{eng: buildComponentObservation(&ir.Status, eng, pods, 0)},
	}
	return ComputeTransition(obs).Phase
}

func gangRollClient(t *testing.T, f gangRollFixture) client.Client {
	t.Helper()
	return fakeclient.New(t, fakeclient.WithObjects(gangRollReplica(f)))
}

// expectSurgeHeld asks the gate stack about one more engine surge with
// inFlight surges already taken this pass and requires the Budget hold with
// the given numbers.
func expectSurgeHeld(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32, want string) {
	t.Helper()
	allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategySurgeThenDrain, inFlight)
	if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(reason, want) {
		t.Errorf("surge with %d open this pass: allowed=%v gate=%q reason=%q, want the Budget hold %q", inFlight, allowed, gate, reason, want)
	}
}

// expectSurgeAdmitted is the admitted counterpart.
func expectSurgeAdmitted(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32) {
	t.Helper()
	if allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategySurgeThenDrain, inFlight); !allowed {
		t.Errorf("surge with %d open this pass: held under %q with %q, want it admitted", inFlight, gate, reason)
	}
}

// TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupSurgeBudget is the
// operator's story: 4 engine gangs of one leader and one worker under
// SurgeThenDrain, in a blueGreen group of the engine alone that names no
// budget, so the group's surge budget is a quarter of 4 rounded up, one gang.
// Version 2 is pushed. With no pair open the first surge is admitted and a
// second in the same pass is held. With one pair open the replica publishes
// 5 rows, and the next surge must still be held: the budget is a quarter of
// the 4 gangs the spec asks for, not of the 5 rows. With two pairs open (6
// rows) the next surge is held by the same budget of 1. Once the first old
// gang has left, the rows read 1, 2, 3 and 4 and the second pair opens at 5;
// the same hold applies. On 8 gangs the budget is 2 and the third surge is held
// while two pairs stand.
//
// Cells: coordination/Surging/budget.surgeExhausted/before, coordination/Shifting/budget.surgeExhausted/before
func TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupSurgeBudget(t *testing.T) {
	t.Parallel()
	isvc := gangRollService(v1beta1.CoordinationPolicyBlueGreen)
	t.Run("no-pair-open-4-rows", func(t *testing.T) {
		c := gangRollClient(t, gangRollFixture{desired: 4})
		expectSurgeAdmitted(t, isvc, c, 0)
		expectSurgeHeld(t, isvc, c, 1, "surge budget 1 exhausted (current 0, in-flight 1, would become 2)")
	})
	t.Run("one-pair-open-5-rows", func(t *testing.T) {
		c := gangRollClient(t, gangRollFixture{desired: 4, open: 1})
		expectSurgeHeld(t, isvc, c, 0, "surge budget 1 exhausted (current 1, in-flight 0, would become 2)")
	})
	t.Run("two-pairs-open-6-rows", func(t *testing.T) {
		c := gangRollClient(t, gangRollFixture{desired: 4, open: 2})
		expectSurgeHeld(t, isvc, c, 0, "surge budget 1 exhausted (current 2, in-flight 0, would become 3)")
	})
	t.Run("one-promoted-one-pair-open-5-rows", func(t *testing.T) {
		c := gangRollClient(t, gangRollFixture{desired: 4, promoted: 1, open: 1})
		expectSurgeHeld(t, isvc, c, 0, "surge budget 1 exhausted (current 1, in-flight 0, would become 2)")
	})
	t.Run("eight-gangs-two-pairs-open-10-rows", func(t *testing.T) {
		c := gangRollClient(t, gangRollFixture{desired: 8, open: 2})
		expectSurgeHeld(t, isvc, c, 0, "surge budget 2 exhausted (current 2, in-flight 0, would become 3)")
	})
}

// TestCheckSurge_PercentBudgetIsSizedByTheDesiredCountNotTheRows asks the
// surge budget gate alone, off the same replica: the quarter is scaled
// against the 4 gangs the spec asks for, so one open pair (5 rows) spends it,
// and a replica that records no desired count is sized by its rows.
func TestCheckSurge_PercentBudgetIsSizedByTheDesiredCountNotTheRows(t *testing.T) {
	t.Parallel()
	isvc := gangRollService(v1beta1.CoordinationPolicyBlueGreen)
	ask := func(t *testing.T, ir *v1beta1.InferenceReplica, inFlight int32) (bool, string) {
		t.Helper()
		c := fakeclient.New(t, fakeclient.WithObjects(ir))
		return ResolveGateContext(t.Context(), c, isvc, v1beta1.EngineComponent).CheckSurge(inFlight)
	}
	t.Run("one-pair-open-spends-the-quarter-of-four", func(t *testing.T) {
		allowed, reason := ask(t, gangRollReplica(gangRollFixture{desired: 4, open: 1}), 0)
		if allowed || !strings.Contains(reason, "surge budget 1 exhausted (current 1, in-flight 0, would become 2)") {
			t.Fatalf("allowed=%v reason=%q, want the budget of one spent by the open pair", allowed, reason)
		}
	})
	t.Run("no-desired-count-recorded-sizes-by-the-rows", func(t *testing.T) {
		ir := gangRollReplica(gangRollFixture{desired: 4, open: 1})
		ir.Spec.Replicas = nil
		if allowed, reason := ask(t, ir, 0); !allowed {
			t.Fatalf("held with %q, want the quarter of the 5 rows, 2, to admit the second surge", reason)
		}
	})
}

// TestEvaluateUpdateGate_SurgeBudgetHoldsWhateverPhaseTheGroupReads builds
// the pictures of the gang roll in which the group reads each rolling phase
// and Failed, checks the phase off the same replica the gate reads, and
// requires the budget hold on the next surge in every one: a pair open with
// nothing promoted (Surging), a promoted gang restarting beside an open pair
// (Waiting), a promoted gang beside an open pair under blueGreen (Shifting)
// and under rollingUpdate (ScalingDown), and a gang whose pods died beside an
// open pair (Failed).
//
// Cells: coordination/Surging/budget.surgeExhausted/before, coordination/Waiting/budget.surgeExhausted/before, coordination/Shifting/budget.surgeExhausted/before, coordination/ScalingDown/budget.surgeExhausted/before, coordination/Failed/budget.surgeExhausted/before
func TestEvaluateUpdateGate_SurgeBudgetHoldsWhateverPhaseTheGroupReads(t *testing.T) {
	t.Parallel()
	blueGreen, rolling := v1beta1.CoordinationPolicyBlueGreen, v1beta1.CoordinationPolicyRollingUpdate
	cases := []struct {
		name    string
		policy  v1beta1.CoordinationPolicy
		fixture gangRollFixture
		phase   v1beta1.CoordinationPhase
	}{
		{"Surging", blueGreen, gangRollFixture{desired: 4, open: 1}, v1beta1.CoordinationPhaseSurging},
		{"Waiting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1, promotedUnready: true}, v1beta1.CoordinationPhaseWaiting},
		{"Shifting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseShifting},
		{"ScalingDown", rolling, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseScalingDown},
		{"Failed", blueGreen, gangRollFixture{desired: 4, open: 1, failed: 1}, v1beta1.CoordinationPhaseFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := gangRollPhase(tc.policy, tc.fixture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			expectSurgeHeld(t, gangRollService(tc.policy), gangRollClient(t, tc.fixture), 0, "surge budget 1 exhausted (current 1, in-flight 0, would become 2)")
		})
	}
}

// A group limits how many instances may become unavailable.

func drainFirstGangClient(t *testing.T, f gangRollFixture, replacementServing bool) client.Client {
	t.Helper()
	return clientWithPublishedPods(t, drainFirstGangRoll(f, replacementServing))
}

func clientWithPublishedPods(t *testing.T, ir *v1beta1.InferenceReplica) client.Client {
	t.Helper()
	objects := []client.Object{ir}
	for _, row := range ir.Status.InstanceStatuses {
		version := row.RunningRevision
		if version == "" {
			version = row.TargetRevision
		}
		hash := query.RevisionHashFromControllerRevisionName(version)
		for i, pod := range budgetGangPods(row.Index, hash, row.PodCount, true) {
			if int32(i) >= row.ServingPodCount {
				testfixture.NodeLost(pod)
			}
			objects = append(objects, pod)
		}
	}
	return fakeclient.New(t, fakeclient.WithObjects(objects...))
}

// namedQuarterService is the service the gangs roll in when the group names
// its budget: a rollingUpdate group of the engine alone with maxUnavailable
// 25 percent and a run open. gangRollService is the group that names none
// and is read with the default quarter.
func namedQuarterService() *v1beta1.InferenceService {
	return batchService(batchGroupFixture{maxUnavailable: "25%", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
}

// expectDrainHeld asks the gate stack about taking one more engine gang out
// of rotation with inFlight gangs already taken this pass and requires the
// Budget hold with the given numbers.
func expectDrainHeld(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32, want string) {
	t.Helper()
	allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod, inFlight)
	if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(reason, want) {
		t.Errorf("drain with %d out this pass: allowed=%v gate=%q reason=%q, want the Budget hold %q", inFlight, allowed, gate, reason, want)
	}
}

// expectDrainAdmitted is the admitted counterpart.
func expectDrainAdmitted(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32) {
	t.Helper()
	if allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod, inFlight); !allowed {
		t.Errorf("drain with %d out this pass: held under %q with %q, want it admitted", inFlight, gate, reason)
	}
}

// TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupUnavailableBudget
// is the operator's story: 4 engine gangs of one leader and one worker in a
// blueGreen group of the engine alone that names no budget, so the group's
// unavailable budget is the default quarter of 4 rounded up, one gang.
// Version 2 was pushed under SurgeThenDrain, one gang's replacement stands
// beside its source, 5 rows for 4 gangs, and the operator changed the
// strategy to RecreatePod. With no pair open the first drain is admitted and
// a second in the same pass is held. With the pair open the same holds, and
// the hold names the budget of one, not a quarter of the 5 rows. Once the
// replacement gang serves beside its source the replica counts 5 serving,
// and a second drain in the same pass must still be held: otherwise two
// gangs leave rotation and 2 of the 4 serve once the pair's old gang goes.
// On 8 gangs with two pairs open the budget is 2.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before, coordination/Shifting/budget.unavailableExhausted/before
func TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupUnavailableBudget(t *testing.T) {
	t.Parallel()
	isvc := gangRollService(v1beta1.CoordinationPolicyBlueGreen)
	const heldAtOne = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	t.Run("no-pair-open-4-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-pair-open-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, open: 1}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-pair-open-replacement-serving-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, open: 1}, true)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-promoted-one-pair-open-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, promoted: 1, open: 1}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("eight-gangs-two-pairs-open-10-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 8, open: 2}, false)
		expectDrainAdmitted(t, isvc, c, 1)
		expectDrainHeld(t, isvc, c, 2, "unavailable budget 2 exhausted (current 0, in-flight 2, would become 3)")
	})
}

// TestCheckUnavailability_PercentBudgetIsSizedByTheDesiredCountNotTheRows
// asks the unavailable budget gate alone, off the same replica: the quarter
// is scaled against the 4 gangs the spec asks for, so with one pair open and
// its replacement serving (5 rows, 5 serving) the second drain of a pass is
// held, under the default quarter and under a named one alike, and a replica
// that records no desired count is sized by its rows.
func TestCheckUnavailability_PercentBudgetIsSizedByTheDesiredCountNotTheRows(t *testing.T) {
	t.Parallel()
	ask := func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, inFlight int32) (bool, string) {
		t.Helper()
		c := clientWithPublishedPods(t, ir)
		return ResolveGateContext(t.Context(), c, isvc, v1beta1.EngineComponent).CheckUnavailability(inFlight)
	}
	const secondHeld = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	t.Run("one-pair-open-holds-the-second-drain-of-a-pass", func(t *testing.T) {
		allowed, reason := ask(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true), 1)
		if allowed || !strings.Contains(reason, secondHeld) {
			t.Fatalf("allowed=%v reason=%q, want the budget of one spent by the first drain", allowed, reason)
		}
	})
	t.Run("a-named-quarter-reads-the-same", func(t *testing.T) {
		allowed, reason := ask(t, namedQuarterService(), drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true), 1)
		if allowed || !strings.Contains(reason, secondHeld) {
			t.Fatalf("allowed=%v reason=%q, want the named quarter of 4 to hold the second drain", allowed, reason)
		}
	})
	t.Run("no-desired-count-recorded-sizes-by-the-rows", func(t *testing.T) {
		ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true)
		ir.Spec.Replicas = nil
		if allowed, reason := ask(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), ir, 1); !allowed {
			t.Fatalf("held with %q, want the quarter of the 5 rows, 2, to admit the second drain", reason)
		}
	})
}

// TestEvaluateUpdateGate_UnavailableBudgetHoldsWhateverPhaseTheGroupReads
// builds the pictures of the gang roll in which the group reads each rolling
// phase and Failed, the pictures the surge budget is proved on, checks the
// phase off the same replica the gate reads, and requires the budget of one
// on the next drain in every one. Where the picture has a gang down already,
// a promoted gang restarting (Waiting) or a gang whose pods died (Failed),
// the first drain of the pass is held; elsewhere the second is.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before, coordination/Waiting/budget.unavailableExhausted/before, coordination/Shifting/budget.unavailableExhausted/before, coordination/ScalingDown/budget.unavailableExhausted/before, coordination/Failed/budget.unavailableExhausted/before
func TestEvaluateUpdateGate_UnavailableBudgetHoldsWhateverPhaseTheGroupReads(t *testing.T) {
	t.Parallel()
	blueGreen, rolling := v1beta1.CoordinationPolicyBlueGreen, v1beta1.CoordinationPolicyRollingUpdate
	const secondHeld = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	const firstHeld = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)"
	cases := []struct {
		name     string
		policy   v1beta1.CoordinationPolicy
		fixture  gangRollFixture
		phase    v1beta1.CoordinationPhase
		inFlight int32
		want     string
	}{
		{"Surging", blueGreen, gangRollFixture{desired: 4, open: 1}, v1beta1.CoordinationPhaseSurging, 1, secondHeld},
		{"Waiting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1, promotedUnready: true}, v1beta1.CoordinationPhaseWaiting, 0, firstHeld},
		{"Shifting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseShifting, 1, secondHeld},
		{"ScalingDown", rolling, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseScalingDown, 1, secondHeld},
		{"Failed", blueGreen, gangRollFixture{desired: 4, open: 1, failed: 1}, v1beta1.CoordinationPhaseFailed, 0, firstHeld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := gangRollPhase(tc.policy, tc.fixture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			expectDrainHeld(t, gangRollService(tc.policy), drainFirstGangClient(t, tc.fixture, false), tc.inFlight, tc.want)
		})
	}
}

// TestCheckUnavailability_AReplacementGangServingBesideItsSourceCountsOnce
// keeps a second gang in rotation while one is already down. 4 gangs with
// one allowed down: gang 1 is down and gang 0's replacement serves beside
// its source, so the replica counts 4 serving rows for the 4 gangs the spec
// asks for, though only 3 Instances serve. The budget counts the
// replacement once with its source, reads one Instance out, and holds the
// next drain naming the gang down. A promoted gang whose pods are
// restarting beside the serving pair reads the same.
//
// Cells: coordination/Failed/budget.unavailableExhausted/before, coordination/Waiting/budget.unavailableExhausted/before
func TestCheckUnavailability_AReplacementGangServingBesideItsSourceCountsOnce(t *testing.T) {
	t.Parallel()
	const firstHeld = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)"
	cases := []struct {
		name    string
		fixture gangRollFixture
		phase   v1beta1.CoordinationPhase
		want    string
	}{
		{"one-gang-down-beside-the-serving-pair", gangRollFixture{desired: 4, open: 1, failed: 1}, v1beta1.CoordinationPhaseFailed, firstHeld + "; counted as unavailable: Instance 1 Failed"},
		{"a-promoted-gang-restarting-beside-the-serving-pair", gangRollFixture{desired: 4, promoted: 1, open: 1, promotedUnready: true}, v1beta1.CoordinationPhaseWaiting, firstHeld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := gangRollPhase(v1beta1.CoordinationPolicyBlueGreen, tc.fixture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			expectDrainHeld(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), drainFirstGangClient(t, tc.fixture, true), 0, tc.want)
		})
	}
}

// Version one serves with two pods while version two needs three. Each
// gang reads against the width its own pods were rendered at.
func withWiderReplacement(t *testing.T, complete bool) (bool, string) {
	t.Helper()
	ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1, failed: 1}, complete)
	ir.Spec.Runners[1].Size++
	row := &ir.Status.InstanceStatuses[4]
	if complete {
		row.PodCount++
		row.ServingPodCount++
	} else {
		row.ServingPodCount = row.PodCount
	}
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
	ctx := ResolveGateContext(t.Context(), c, namedQuarterService(), v1beta1.EngineComponent)
	ctx.ComponentPods = func() ([]*corev1.Pod, error) {
		old := budgetGangPods(0, "old", 2, true)
		next := budgetGangPods(4, "target", 3, true)
		if !complete {
			next = next[:2]
		}
		return append(old, next...), nil
	}
	return ctx.CheckUnavailability(0)
}

func podWithGangWidth(index int32, hash string, size int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			query.LabelInstanceIdx: strconv.Itoa(int(index)), query.LabelRevisionHash: hash,
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{
			Name: query.InstancePodCountEnv, Value: strconv.Itoa(size),
		}}}}},
	}
}

func TestCheckUnavailability_AWiderReplacementCountsOnceWithItsSource(t *testing.T) {
	t.Parallel()
	allowed, why := withWiderReplacement(t, true)
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 Failed"
	if allowed || why != want {
		t.Fatalf("one of four gangs is down: allowed=%v reason=%q", allowed, why)
	}
}

func TestCheckUnavailability_AWiderReplacementWithOnlyPartOfItsGang(t *testing.T) {
	t.Parallel()
	allowed, why := withWiderReplacement(t, false)
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 Failed"
	if allowed || why != want {
		t.Fatalf("the replacement lacks a worker and one old gang is down: allowed=%v reason=%q", allowed, why)
	}
}

// crashLoopDecoderPods are the decoder's four single pods as the engine
// labels them under the service's replica prefix, every one Ready and
// serving; the kubelet restarted the runner of Instance 0, whose new run
// is Ready again for readyAgainFor.
func crashLoopDecoderPods(now time.Time, readyAgainFor time.Duration) []client.Object {
	objs := make([]client.Object, 0, 4)
	for idx := int32(0); idx < 4; idx++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: batchNamespace,
			Name:      fmt.Sprintf("%s-decoder-%d-default-0", batchServiceName, idx),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: batchServiceName,
				constants.OMEComponentLabel:           string(v1beta1.DecoderComponent),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                strconv.Itoa(int(idx)),
				query.LabelRunner:                     "default",
				query.LabelPodOrdinal:                 "0",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		}}
		readyAt := now.Add(-time.Hour)
		runner := corev1.ContainerStatus{Name: constants.MainContainerName, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAt)}}}
		if idx == 0 {
			readyAt = now.Add(-readyAgainFor)
			runner.RestartCount = 1
			runner.State.Running.StartedAt = metav1.NewTime(readyAt.Add(-2 * time.Second))
			runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Reason: "Error",
				StartedAt:  metav1.NewTime(now.Add(-time.Hour)),
				FinishedAt: metav1.NewTime(readyAt.Add(-3 * time.Second)),
			}}
		}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{runner}
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt)},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt)},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}
		objs = append(objs, pod)
	}
	return objs
}

// TestEvaluateUpdateGate_UnavailableBudgetCountsAnInstanceUpOnlyBetweenItsCrashes
// is the operator's story: 4 prefill and 4 decode Instances in one
// rollingUpdate group with the group's maxUnavailable 1 and each
// Component's own 2, under RecreatePod. One decode runner dies every 15 s
// and the kubelet restarts it, and the replica counts the Instance as
// serving whenever its pod is Ready at the status write. A push asks to
// take a serving decode Instance out of rotation while the crash-looping
// one is Ready again for 5 s of the 30 s window: that Instance is the one
// the group's budget allows down, so the start is held under Budget and
// the hold names it. A gate that read the published count of 4 serving
// would admit the start and leave 2 of the 4 decode Instances out while
// the group promised at most one. Once the pod
// has held Ready for the window the start is admitted. A row that records
// no entry into Ready reads the pod's own restart record the same way, and
// the window is the operator's grace for a pod the kubelet keeps restarting
// when minReadySeconds is unset.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestEvaluateUpdateGate_UnavailableBudgetCountsAnInstanceUpOnlyBetweenItsCrashes(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
	}
	if got := batchGroupPhase(members, v1beta1.EngineComponent, v1beta1.DecoderComponent); got != v1beta1.CoordinationPhaseSurging {
		t.Fatalf("group phase %q, want %q", got, v1beta1.CoordinationPhaseSurging)
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 restarted"
	cases := []struct {
		name            string
		readyAgainFor   time.Duration
		noReadyAnchor   bool
		minReadySeconds int32
		defaults        GroupDefaults
		want            string
	}{
		{name: "Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, minReadySeconds: 30,
			want: held + " since Ready, Ready again for less than the 30s window"},
		{name: "Ready again for the whole window", readyAgainFor: 40 * time.Second, minReadySeconds: 30},
		{name: "no record of when the Instance entered Ready", readyAgainFor: 5 * time.Second, noReadyAnchor: true, minReadySeconds: 30,
			want: held + ", with no record of when the Instance entered Ready, Ready again for less than the 30s window"},
		{name: "the window is the operator's grace", readyAgainFor: 5 * time.Second, defaults: GroupDefaults{ProvingGrace: time.Minute},
			want: held + " since Ready, Ready again for less than the 60s window"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			decoder.Spec.MinReadySeconds = tc.minReadySeconds
			for i := range decoder.Status.InstanceStatuses {
				if !tc.noReadyAnchor {
					decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
				}
			}
			objs := append([]client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder},
				crashLoopDecoderPods(now, tc.readyAgainFor)...)
			c := fakeclient.New(t, fakeclient.WithObjects(objs...))
			allowed, gate, reason := batchGateWith(t, isvc, c, v1beta1.DecoderComponent, workloadtypes.UpdateStrategyRecreatePod, 0, tc.defaults)
			if tc.want == "" {
				if !allowed {
					t.Fatalf("held under %q with %q, want the start admitted once the pod has held Ready for the window", gate, reason)
				}
				return
			}
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
		})
	}
}

// TestEvaluateUpdateGate_UnavailableBudgetReadsARolledInstancesFailureAgainstTheTargetsBirth
// is the operator's story: two engine gangs and a decoder roll in one
// rollingUpdate group with the group's maxUnavailable 1. One gang's leader
// on the old revision points at an image the cluster cannot pull; the
// repair that rebuilds it on that revision records the failure on its row. The push then rolls that gang
// first and its fresh set on the fixed revision comes up 21 s after the
// recorded failure, inside the operator's 10 min grace. The group's budget
// reads that failure against the target's birth, as the roll does: a death
// older than the target belongs to the set on the revision before, so
// the rolled gang serves and the healthy gang's start is admitted. A death
// recorded after the target was born is a rebuild still proving itself,
// and the start is held under Budget naming it.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestEvaluateUpdateGate_UnavailableBudgetReadsARolledInstancesFailureAgainstTheTargetsBirth(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 rebuilt after the failure recorded at"
	cases := []struct {
		name       string
		targetBorn time.Duration // relative to the recorded failure
		want       string
	}{
		{name: "the failure older than the target", targetBorn: 10 * time.Second},
		{name: "the failure after the target was born", targetBorn: -time.Minute, want: held},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			readyAgain := now.Add(-5 * time.Second)
			created := readyAgain.Add(-6 * time.Second)
			failedAt := created.Add(-21 * time.Second)
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			decoder.Spec.MinReadySeconds = 30
			for i := range decoder.Status.InstanceStatuses {
				decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
			}
			rolled := &decoder.Status.InstanceStatuses[0]
			rolled.ReadySince = &metav1.Time{Time: readyAgain}
			rolled.LastFailure = &v1beta1.InstanceTermination{PodName: "svc-decoder-0-default-0", ContainerName: constants.MainContainerName, Reason: "Error", Time: metav1.NewTime(failedAt)}
			objs := append([]client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder},
				crashLoopDecoderPods(now, 5*time.Second)...)
			fresh := objs[2].(*corev1.Pod)
			fresh.CreationTimestamp = metav1.NewTime(created)
			fresh.Status.ContainerStatuses[0].RestartCount = 0
			fresh.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			fresh.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(created)
			c := fakeclient.New(t, fakeclient.WithObjects(objs...))
			target := forwardTarget(isvc, v1beta1.DecoderComponent)
			target.CreationTimestamp = metav1.NewTime(failedAt.Add(tc.targetBorn))
			allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, v1beta1.DecoderComponent, "", target, nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
			if tc.want == "" {
				if !allowed {
					t.Fatalf("held under %q with %q, want the start admitted: the failure belongs to the set on the revision before", gate, reason)
				}
				return
			}
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
		})
	}
}

// TestEvaluateUpdateGate_UnavailableBudgetReadsTheHandedPods proves the gate
// reads the Component's own pods from the list the caller hands it, once per
// consult, and lists them through the reader only when no list is handed:
// a reader that holds no pods beside a handed list carrying the
// crash-looping decode Instance holds the start and names the Instance; the
// same pods in the reader and no list handed hold it too; a handed list that
// fails holds the start closed.
//
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestEvaluateUpdateGate_UnavailableBudgetReadsTheHandedPods(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	now := time.Now()
	decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
	decoder.Spec.MinReadySeconds = 30
	for i := range decoder.Status.InstanceStatuses {
		decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	replicas := []client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder}
	crashLooping := crashLoopDecoderPods(now, 5*time.Second)
	pods := make([]*corev1.Pod, 0, len(crashLooping))
	for _, obj := range crashLooping {
		pods = append(pods, obj.(*corev1.Pod))
	}
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 restarted since Ready"
	cases := []struct {
		name      string
		inReader  []client.Object
		handed    func() ([]*corev1.Pod, error)
		want      string
		wantReads int
	}{
		{name: "the handed list carries the crash-looping Instance, the reader holds no pods", inReader: replicas,
			handed: func() ([]*corev1.Pod, error) { return pods, nil }, want: held, wantReads: 1},
		{name: "no list handed, the reader holds the pods", inReader: append(append([]client.Object{}, replicas...), crashLooping...), want: held},
		{name: "the handed list fails", inReader: replicas,
			handed: func() ([]*corev1.Pod, error) { return nil, errors.New("pod list refused") },
			want:   "cannot list decoder pods, failing closed: pod list refused", wantReads: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fakeclient.New(t, fakeclient.WithObjects(tc.inReader...))
			reads := 0
			var source PodSource
			if tc.handed != nil {
				source = func() ([]*corev1.Pod, error) { reads++; return tc.handed() }
			}
			allowed, gate, reason := EvaluateUpdateGateWithPods(context.Background(), c, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0, source)
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
			if reads != tc.wantReads {
				t.Fatalf("the handed list was read %d time(s) in one consult, want %d", reads, tc.wantReads)
			}
		})
	}
}

func TestEvaluateUpdateGate_FirstRebuildKeepsTheOtherEnginesProtected(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		served      bool
		creating    bool
		anotherDown bool
		staleTotal  bool
		inFlight    int32
		wantAllow   bool
	}{
		{name: "the fourth engine never served", wantAllow: true},
		{name: "the new pods are starting", creating: true, wantAllow: true},
		{name: "another engine already drains", inFlight: 1},
		{name: "the fourth engine served before", served: true},
		{name: "a serving engine has since failed", anotherDown: true},
		{name: "the serving total includes an extra engine", anotherDown: true, staleTotal: true},
		{name: "the replacement starts while the serving total still includes a failed peer", creating: true, anotherDown: true, staleTotal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{
				v1beta1.EngineComponent:  {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod},
				v1beta1.DecoderComponent: {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod},
			}
			isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
			engine := batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent])
			engine.Status.ServingReplicas--
			engine.Status.ReadyReplicas--
			if tc.anotherDown {
				engine.Status.InstanceStatuses[1].ServingPodCount = 0
				engine.Status.InstanceStatuses[1].Phase = v1beta1.OMENativeInstanceFailed
				if !tc.staleTotal {
					engine.Status.ServingReplicas--
					engine.Status.ReadyReplicas--
				}
			}
			row := &engine.Status.InstanceStatuses[3]
			*row = v1beta1.OMENativeInstanceStatus{
				Index: 3, Incarnation: 2, Phase: v1beta1.OMENativeInstanceFailed, TargetRevision: engine.Status.UpdateRevision,
				Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: engine.Status.UpdateRevision},
			}
			if tc.served {
				ready := metav1.NewTime(time.Unix(1, 0))
				row.ReadySince = &ready
			}
			if tc.creating {
				row.Phase = v1beta1.OMENativeInstanceCreating
				row.Operation.Type = v1beta1.InstanceOperationCreate
				row.Operation.Step = workloadstatus.CreateStepCreatePods
				row.LastFailure = &v1beta1.InstanceTermination{Reason: "DeadlineExceeded"}
			}
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(engine, decoder).Build()
			allowed, gate, why := EvaluateUpdateGate(t.Context(), c, isvc, v1beta1.EngineComponent,
				batchRevision(v1beta1.EngineComponent, "old"), forwardTarget(isvc, v1beta1.EngineComponent), nil,
				GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, tc.inFlight)
			if allowed != tc.wantAllow || (!allowed && gate != v1beta1.RolloutHoldGateBudget) {
				t.Fatalf("allow=%t, gate=%s, reason=%s", allowed, gate, why)
			}
			if !allowed && !tc.staleTotal && strings.Contains(why, "Instance 3 Failed") != tc.served {
				t.Fatalf("the hold should name engine 3 only after it served: %s", why)
			}
		})
	}
}

// With four engines serving, a fifth still starting leaves the group room for one drain.
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestCheckUnavailability_ANeverServedInstanceHoldsNoSlot(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	fiveServing := func() *v1beta1.InferenceReplica {
		return batchReplica(eng, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
	}
	cases := []struct {
		name string
		ir   func() *v1beta1.InferenceReplica
		held string // An empty reason admits the start.
	}{
		{name: "the fifth row is still being created", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			row := &ir.Status.InstanceStatuses[4]
			row.Phase, row.RunningRevision, row.ServingPodCount = v1beta1.OMENativeInstanceCreating, "", 0
			row.Operation = &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods", TargetRevision: row.TargetRevision}
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4
			return ir
		}},
		{name: "the fifth row is not published yet", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			ir.Status.InstanceStatuses = ir.Status.InstanceStatuses[:4]
			ir.Status.Replicas, ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4, 4
			return ir
		}},
		{name: "the fifth gang's worker has not arrived", ir: func() *v1beta1.InferenceReplica {
			ir := drainFirstGangRoll(gangRollFixture{desired: 4}, false)
			ir.Spec.Replicas = ptr.To(int32(5))
			ir.Status.Replicas = 5
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
				Index: 4, Phase: v1beta1.OMENativeInstanceCreating, PodCount: 1, ServingPodCount: 1,
			})
			return ir
		}},
		{name: "the fifth Instance served and then failed", held: "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			row := &ir.Status.InstanceStatuses[4]
			row.Phase, row.ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4
			return ir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(tc.ir()).Build()
			allowed, reason := ResolveGateContext(t.Context(), c, isvc, eng).CheckUnavailability(0)
			switch {
			case tc.held == "" && !allowed:
				t.Fatalf("held with %q, want the first start admitted beside an Instance that never served", reason)
			case tc.held != "" && (allowed || !strings.Contains(reason, tc.held)):
				t.Fatalf("allowed=%v reason=%q, want %q", allowed, reason, tc.held)
			}
		})
	}
}

// The engine allows two outages. A group with room for only one lets the replacement take its retry first.
func TestEvaluateUpdateGate_TheGroupWaitsForTheReplacementRetry(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, creating: 1, backoff: 2},
		v1beta1.DecoderComponent: {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
	}
	engine := batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent])
	replacement := &engine.Status.InstanceStatuses[3]
	replacement.Phase = v1beta1.OMENativeInstanceFailed
	replacement.Operation.Type = v1beta1.InstanceOperationUpdate
	replacement.Operation.Step = workloadtypes.UpdateStepParked
	decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(engine, decoder).Build()
	for _, tc := range []struct {
		limit string
		allow bool
	}{{"1", false}, {"2", true}} {
		t.Run(tc.limit, func(t *testing.T) {
			isvc := batchService(batchGroupFixture{maxUnavailable: tc.limit}, members)
			allowed, gate, why := EvaluateUpdateGate(t.Context(), c, isvc, v1beta1.EngineComponent,
				batchRevision(v1beta1.EngineComponent, "old"), forwardTarget(isvc, v1beta1.EngineComponent), nil,
				GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
			if allowed != tc.allow {
				t.Fatalf("with a group allowance of %s, allow=%t, gate=%s, reason=%s", tc.limit, allowed, gate, why)
			}
			if !allowed && (gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(why, "instance 3 to start its replacement")) {
				t.Fatalf("expected the group to wait for engine 3 to claim its retry, got %s: %s", gate, why)
			}
		})
	}
}

// A moving engine and its replacement share one slot. Losing its only serving pod spends that slot.
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestCheckUnavailability_AMovesReplacementRowIsNoInstanceOfItsOwn(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	ask := func(ir *v1beta1.InferenceReplica) (bool, string) {
		c := clientWithPublishedPods(t, ir)
		return ResolveGateContext(t.Context(), c, isvc, eng).CheckUnavailability(0)
	}
	moving := func(sourceServing bool) *v1beta1.InferenceReplica {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 4, Phase: v1beta1.OMENativeInstanceCreating, PodCount: 1,
			Operation: &v1beta1.InstanceOperation{ID: "move-target", Type: v1beta1.InstanceOperationMigrate, Step: workloadtypes.MigrateStepCreateSurge, SurgeIndex: ptr.To(int32(1))}})
		ir.Status.Replicas = 5
		source := &ir.Status.InstanceStatuses[1]
		source.Phase = v1beta1.OMENativeInstanceMigrating
		source.Operation = &v1beta1.InstanceOperation{ID: "move", Type: v1beta1.InstanceOperationMigrate, Step: workloadtypes.MigrateStepCreateSurge, SurgeIndex: ptr.To(int32(4))}
		if !sourceServing {
			source.ServingPodCount = 0
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		}
		return ir
	}
	if allowed, reason := ask(moving(true)); !allowed {
		t.Fatalf("held with %q, want the first start admitted while the moving Instance serves beside its replacement", reason)
	}
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 migrating"
	if allowed, reason := ask(moving(false)); allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
	}
	t.Run("a serving move replacement cannot cover another engine's outage", func(t *testing.T) {
		ir := moving(true)
		ir.Status.InstanceStatuses[4].ServingPodCount = 1
		ir.Status.InstanceStatuses[3].Phase = v1beta1.OMENativeInstanceFailed
		ir.Status.InstanceStatuses[3].ServingPodCount = 0
		const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 3 Failed"
		if allowed, reason := ask(ir); allowed || reason != want {
			t.Fatalf("allowed=%v reason=%q, want %q", allowed, reason, want)
		}
		ir.Status.InstanceStatuses[1].ServingPodCount = 0
		ir.Status.ServingReplicas--
		if allowed, reason := ask(ir); allowed || reason != want {
			t.Fatalf("after the source stops, allowed=%v reason=%q, want only the failed engine named", allowed, reason)
		}
	})
	t.Run("only one pod remains after the move reports both serving", func(t *testing.T) {
		ir := moving(true)
		ir.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
		row := &ir.Status.InstanceStatuses[4]
		ir.Status.InstanceStatuses[1].Operation.RequestUUID = "move-a"
		row.Operation.RequestUUID = "move-a"
		row.Incarnation = 1
		row.ReadyPodCount, row.ServingPodCount, row.AvailablePodCount = 1, 1, 1
		ir.Status.ServingReplicas++
		ir.Status.ReadyReplicas++
		t.Run("source", func(t *testing.T) { checkDrainWithOneMovePod(t, isvc, ir, 1) })
		t.Run("copy", func(t *testing.T) { checkDrainWithOneMovePod(t, isvc, ir, 4) })
	})
}

func checkDrainWithOneMovePod(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, remaining int32) {
	t.Helper()
	hash := query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision)
	pod := budgetGangPods(remaining, hash, 1, true)[0]
	objects := []client.Object{ir, pod}
	for _, peer := range []int32{0, 2, 3} {
		objects = append(objects, budgetGangPods(peer, hash, 1, true)[0])
	}
	c := fakeclient.New(t, fakeclient.WithObjects(objects...))
	drain := func() (bool, v1beta1.RolloutHoldGate, string) {
		return batchGateAt(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod,
			0, GroupDefaults{}, ptr.To(int32(0)))
	}
	if allowed, _, reason := drain(); !allowed {
		t.Fatalf("pod %d serves but the drain of engine 0 was held: %s", remaining, reason)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(pod), pod); err != nil {
		t.Fatal(err)
	}
	testfixture.NodeLost(pod)
	if err := c.Status().Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	allowed, gate, reason := drain()
	if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(reason, "current 1, in-flight 0, would become 2") {
		t.Fatalf("pod %d failed readiness with its partner gone: drain of engine 0 allowed=%t, gate=%s, reason=%q", remaining, allowed, gate, reason)
	}
}

// Losing every pod of a stopped update spends the group's outage allowance.
func TestCheckUnavailability_AStoppedUpdateWithNoPodsSpendsTheGroupBudget(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses[3] = v1beta1.OMENativeInstanceStatus{
		Index: 3, Phase: v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision},
	}
	ir.Status.ServingReplicas = 3
	allowed, reason := unavailableHold(t, namedQuarterService(), ir, 0)
	if allowed || !strings.Contains(reason, "current 1") || !strings.Contains(reason, "Instance 3") {
		t.Fatalf("the fourth engine lost every pod of its stopped update: allowed=%v reason=%q", allowed, reason)
	}
}

func TestCheckUnavailability_FourServingEnginesFillTheGroupBesideAStoppedFifth(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index: 4, Phase: v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision},
	})
	allowed, why := unavailableHold(t, namedQuarterService(), ir, 0)
	if !allowed {
		t.Fatalf("all four requested engines serve beside a stopped fifth: %s", why)
	}
}

func TestCheckUnavailability_CountsTheStoppedEngineBesideAFirstRebuild(t *testing.T) {
	t.Parallel()
	engine := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "2", components: []v1beta1.ComponentType{engine}}, nil)
	for _, rebuilding := range []int32{0, 3} {
		ir := batchReplica(engine, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
		ir.Spec.Replicas = ptr.To(int32(4))
		ir.Status.ReadyReplicas, ir.Status.ServingReplicas = 2, 2
		rows := ir.Status.InstanceStatuses
		rows[4].Phase, rows[4].ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
		for _, index := range []int32{0, 3} {
			rows[index] = v1beta1.OMENativeInstanceStatus{
				Index: index, Phase: v1beta1.OMENativeInstanceFailed,
				Operation: &v1beta1.InstanceOperation{
					Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision,
				},
			}
		}
		rows[rebuilding].TargetRevision = ir.Status.UpdateRevision
		allowed, reason := unavailableHold(t, isvc, ir, 0)
		stopped := fmt.Sprintf("Instance %d has no live pod", 3-rebuilding)
		if allowed || !strings.Contains(reason, "current 2") || !strings.Contains(reason, stopped) {
			t.Errorf("with engine %d rebuilding, another drain got allow=%t and reason %q", rebuilding, allowed, reason)
		}
	}
}

// A recreate can clear the running revision. The time the engine entered Ready still shows it served.
// Cells: coordination/Surging/budget.unavailableExhausted/before
func TestCheckUnavailability_AnInstanceThatWasReadyOnceSpendsTheBudgetWithNoRevisionRecorded(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	recreating := func(readyOnce bool) *v1beta1.InferenceReplica {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		row := &ir.Status.InstanceStatuses[1]
		row.Phase, row.RunningRevision, row.TargetRevision = v1beta1.OMENativeInstanceUpdating, "", ir.Status.UpdateRevision
		row.PodCount, row.ServingPodCount = 0, 0
		if readyOnce {
			row.ReadySince = &metav1.Time{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		}
		row.Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: ir.Status.UpdateRevision}
		ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		return ir
	}
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 being updated"
	if allowed, reason := unavailableHold(t, isvc, recreating(true), 0); allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
	}
	if allowed, reason := unavailableHold(t, isvc, recreating(false), 0); !allowed {
		t.Fatalf("held with %q, want the first start admitted beside a first create being rebuilt, which never served", reason)
	}
}

// A scale-down can retire an unstarted engine below the index of a serving engine.
func TestCheckUnavailability_AScaleDownKeepsTheMovedEnginesProtected(t *testing.T) {
	t.Parallel()
	isvc := namedQuarterService()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Spec.Replicas = ptr.To(int32(4))
	rows := ir.Status.InstanceStatuses
	rows[1] = v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceDeleting,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationDelete, Step: workloadtypes.DeleteStepDrain}}
	rows[3].Phase = v1beta1.OMENativeInstanceFailed
	rows[3].ServingPodCount = 0
	ir.Status.ServingReplicas = 3
	allowed, reason := unavailableHold(t, isvc, ir, 0)
	if allowed || !strings.Contains(reason, "Instance 3 Failed") {
		t.Fatalf("three of four engines serve while engine 1 leaves: allowed=%v reason=%q", allowed, reason)
	}
}

// A moved engine can keep an index above the desired count. A retiring first start cannot cover its outage.
func TestCheckUnavailability_ANeverServedRowAboveTheCountCancelsNoOutage(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: "
	for _, phase := range []v1beta1.OMENativeInstancePhase{v1beta1.OMENativeInstanceDeleting, v1beta1.OMENativeInstanceCreating} {
		t.Run("Instance 3 Failed beside a never-served row 4 "+string(phase), func(t *testing.T) {
			ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
			down := &ir.Status.InstanceStatuses[3]
			down.Phase, down.ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
			extra := v1beta1.OMENativeInstanceStatus{Index: 4, Phase: phase, PodCount: 1}
			if phase == v1beta1.OMENativeInstanceDeleting {
				extra.Operation = &v1beta1.InstanceOperation{ID: "retire", Type: v1beta1.InstanceOperationDelete, Step: workloadtypes.DeleteStepDrain}
			} else {
				extra.Operation = &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods", TargetRevision: ir.Status.UpdateRevision}
			}
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, extra)
			ir.Status.Replicas = 5
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
			want := held + "Instance 3 Failed"
			if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
				t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
			}
		})
	}
	t.Run("an Instance a move left above the count is down", func(t *testing.T) {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		moved := ir.Status.InstanceStatuses[1]
		moved.Index, moved.Phase, moved.ServingPodCount = 4, v1beta1.OMENativeInstanceFailed, 0
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses[:1], ir.Status.InstanceStatuses[2:]...)
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, moved)
		ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		want := held + "Instance 4 Failed"
		if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
			t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
		}
	})
}

func TestCheckUnavailability_LastSourcePodLeftBeforeTheStatusWrite(t *testing.T) {
	t.Parallel()
	ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1, failed: 1}, true)
	ir.Spec.Runners[1].Size++
	// Two peers and the replacement serve with three pods each. The source
	// still reports its two old pods, although both have left.
	for _, index := range []int{2, 3, 4} {
		row := &ir.Status.InstanceStatuses[index]
		row.PodCount, row.ServingPodCount = 3, 3
		if index != 4 {
			row.RunningRevision = ir.Status.UpdateRevision
		}
	}
	saved := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Namespace: ir.Namespace, Name: ir.Status.CurrentRevision, Annotations: map[string]string{query.AnnotationWorkerSize: "1"},
	}}
	tests := []struct {
		name    string
		objects []client.Object
		reason  string
	}{
		{"recorded width", []client.Object{ir, saved}, "counted as unavailable: Instance 1 Failed"},
		{"width unavailable", []client.Object{ir}, "cannot determine how many pods served together"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(tc.objects...).Build()
			service := namedQuarterService()
			ctx := ResolveGateContext(t.Context(), c, service, v1beta1.EngineComponent)
			ctx.ComponentPods = func() ([]*corev1.Pod, error) {
				var live []*corev1.Pod
				member := passFleetMember{component: v1beta1.EngineComponent, instances: 5, workers: 2}
				for _, pod := range passFleetPods(service, ir, member) {
					index, _ := query.InstanceIdxFromLabels(pod)
					if index >= 2 {
						pod.Labels[query.LabelRevisionHash] = "target"
						pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: query.InstancePodCountEnv, Value: "3"}}
						live = append(live, pod)
					}
				}
				return live, nil
			}
			if allowed, reason := ctx.CheckUnavailability(0); allowed || !strings.Contains(reason, tc.reason) {
				t.Fatalf("three of four gangs serve: allowed=%v reason=%q", allowed, reason)
			}
		})
	}
}

// Four gangs share one allowed outage. Gang 0 has a replacement at index 4
// when the operator changes the next update to drain before creating pods.
func TestDrainWhileAGangHasAReplacement(t *testing.T) {
	t.Parallel()
	const (
		gone = iota
		workerUnready
		serving
	)
	for _, tc := range []struct {
		name          string
		copyPublished bool
		source, copy  int
		allow         bool
	}{
		{"source loses a worker as the copy starts", false, workerUnready, workerUnready, false},
		{"the source still serves", false, serving, workerUnready, true},
		{"the copy serves instead", true, workerUnready, serving, true},
		{"the source serves instead", true, serving, workerUnready, true},
		{"both lose a worker", true, workerUnready, workerUnready, false},
		{"the source disappears as the copy starts", false, gone, workerUnready, false},
		{"the copy serves after the source disappears", true, gone, serving, true},
		{"the source serves after the copy disappears", true, serving, gone, true},
		{"both disappear after serving", true, gone, gone, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, tc.copyPublished)
			decoder := batchReplica(v1beta1.DecoderComponent, batchMemberFixture{desired: 1, promoted: 1, strategy: v1beta1.UpdateStrategyInPlaceOnly})
			objects := []client.Object{ir, decoder}
			for _, row := range ir.Status.InstanceStatuses {
				hash, state := "old", serving
				switch row.Index {
				case 0:
					state = tc.source
				case 4:
					hash, state = "target", tc.copy
				}
				if state == gone {
					continue
				}
				for _, pod := range budgetGangPods(row.Index, hash, 2, state == serving) {
					objects = append(objects, pod)
				}
			}
			c := fakeclient.New(t, fakeclient.WithObjects(objects...))
			isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, nil)
			allowed, gate, why := batchGateAt(t, isvc, c, v1beta1.EngineComponent,
				workloadtypes.UpdateStrategyRecreatePod, 0, GroupDefaults{}, ptr.To(int32(1)))
			if allowed != tc.allow || (!allowed && (gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(why, "current 1, in-flight 0, would become 2"))) {
				t.Fatalf("drain of gang 1 allowed=%t, gate=%s, reason=%q", allowed, gate, why)
			}
		})
	}
}

func budgetGangPods(index int32, hash string, width int32, workerReady bool) []*corev1.Pod {
	var pods []*corev1.Pod
	for i := range width {
		runner, ordinal := workloadtypes.RunnerWorker, i-1
		if i == 0 {
			runner, ordinal = workloadtypes.RunnerLeader, 0
		}
		if width == 1 {
			runner = workloadtypes.RunnerDefault
		}
		pod := testfixture.ServingPod(query.PodName(batchServiceName, workloadtypes.ComponentEngine, index, runner, ordinal))
		pod.Namespace = batchNamespace
		pod.Labels = testfixture.PodLabels(batchServiceName, workloadtypes.ComponentEngine, index, runner, 1, ordinal)
		pod.Labels[query.LabelRevisionHash] = hash
		if width > 1 {
			pod.Spec.Containers = podWithGangWidth(index, hash, int(width)).Spec.Containers
		}
		if i > 0 && !workerReady {
			testfixture.NodeLost(pod)
		}
		pods = append(pods, pod)
	}
	return pods
}

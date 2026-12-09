package canary

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
)

func TestReconcile_NoCanaryIsNoop(t *testing.T) {
	isvc := &v1beta1.InferenceService{}
	res, err := Reconcile(context.Background(), ReconcileInputs{ISVC: isvc})
	if err != nil || res == nil || res.Active {
		t.Fatalf("no canary must be inactive noop: res=%+v err=%v", res, err)
	}
	if isvc.Status.Canary != nil {
		t.Fatal("no canary status should be written")
	}
}

func TestReconcile_CapacityGatePending(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	res, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 0}))
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("expected Pending while canary pods not ready, got %q", phaseOf(isvc))
	}
	if res.Partition != 2 { // desired 4 - newCount 2
		t.Fatalf("expected Partition 2, got %d", res.Partition)
	}
	if len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatal("no traffic should shift while gated")
	}
}

func TestReconcile_CapacityUsesReadyInstanceCount(t *testing.T) {
	for _, tc := range []struct {
		name           string
		step           int32
		readyPods      int32
		readyInstances int32
	}{
		{name: "half-capacity-instance-shortfall", step: 0, readyPods: 16, readyInstances: 3},
		// The final step stages every instance but the held stable one: 7 of 8.
		{name: "full-capacity-instance-shortfall", step: 1, readyPods: 16, readyInstances: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := canaryISVC(twoStep(), nil)
			isvc.Status.Canary = &v1beta1.CanaryStatus{
				CanaryRevisionHash: "new",
				StableRevisionHash: "old",
				CurrentStep:        tc.step,
			}
			in := baseInputs(isvc, map[string]int32{"new": tc.readyPods, "old": 8})
			in.DesiredReplicas = 8
			in.ReadyCanaryInstances = i32(tc.readyInstances)

			if _, err := Reconcile(context.Background(), in); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if phaseOf(isvc) != v1beta1.RolloutPhasePending {
				t.Fatalf("pods=%d instances=%d must not satisfy step %d, got %q", tc.readyPods, tc.readyInstances, tc.step, phaseOf(isvc))
			}
		})
	}
}

func TestReconcile_InitialConvergenceUsesReadyInstanceCount(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"new": 16, "old": 8})
	in.DesiredReplicas = 8
	in.ReadyCanaryInstances = i32(3)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary == nil {
		t.Fatal("three ready Instances must not look fully converged despite 16 ready pods")
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("initial step must wait for four ready Instances, got %q", phaseOf(isvc))
	}
}

// The replica's account of its Instances decides the gate over the pod
// view: eight Instances the replica reports serving on the canary revision
// fill a step that stages four, however many of their pods the pod list has
// caught up with, and the split serves under the step's pause.
func TestReconcile_ServingInstancesDecideOverTheReadyPodCount(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}
	in := baseInputs(isvc, map[string]int32{"new": 3, "old": 8})
	in.DesiredReplicas = 8
	in.ReadyCanaryInstances = i32(8)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("eight serving Instances over three Ready pods must open the step, got %q", got)
	}
}

func TestReconcile_CanaryingPaused(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2, "old": 2}))
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("expected Paused at a manual paused step, got %q", phaseOf(isvc))
	}
	tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(tr) != 2 {
		t.Fatalf("expected 50/50 split, got %+v", tr)
	}
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("should not advance without promote, step=%d", isvc.Status.Canary.CurrentStep)
	}
}

func TestReconcile_StepZeroResyncsReadyLiveTarget(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "old",
		CurrentStep:        0,
		StepEnteredTime:    &metav1.Time{Time: time.Unix(900, 0)},
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhasePending},
	}

	in := baseInputs(isvc, map[string]int32{"old": 2, "new": 2})
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if isvc.Status.Canary.CanaryRevisionHash != "new" {
		t.Fatalf("step 0 must identify the live target before traffic shifts, got %q", isvc.Status.Canary.CanaryRevisionHash)
	}
	if isvc.Status.Canary.StableRevisionHash != "old" {
		t.Fatalf("stable identity must remain old, got %q", isvc.Status.Canary.StableRevisionHash)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("ready target should enter the manual pause, got %q", phaseOf(isvc))
	}

	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("promoting Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("promotion of the published target must advance, got step %d", isvc.Status.Canary.CurrentStep)
	}
}

func TestReconcile_StepZeroResyncsReadyTargetBeforeRollback(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "old",
		StableRevisionHash: "old",
		CurrentStep:        0,
		StepEnteredTime:    &metav1.Time{Time: time.Unix(900, 0)},
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhasePending},
	}
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}

	in := baseInputs(isvc, map[string]int32{"old": 2, "new": 2})
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.RolledBack {
		t.Fatalf("rollback request must enter the rollback path, got %+v", res)
	}
	if got := isvc.Status.Canary.CanaryRevisionHash; got != "new" {
		t.Fatalf("rollback must bind to the live target, got canary hash %q", got)
	}
	if got := isvc.Status.Canary.RolledBackRevisionHash; got != "new" {
		t.Fatalf("rollback must reject the live target, got %q", got)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("ready target pods should be draining, got phase %q", phaseOf(isvc))
	}

	in.PerRevisionPods = map[string]int32{"old": 4}
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("held rollback Reconcile: %v", err)
	}
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("rollback must stay held after the target drains, phase=%q res=%+v", phaseOf(isvc), res)
	}
	if got := isvc.Status.Canary.RolledBackRevisionHash; got != "new" {
		t.Fatalf("held rollback must keep rejecting the live target, got %q", got)
	}
}

func TestReconcile_ManualPromoteAdvances(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2}))
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("promote should advance to step 1, got %d", isvc.Status.Canary.CurrentStep)
	}
	if isvc.Status.Canary.PromotedThrough != "new" {
		t.Fatalf("the advance must record the applied promote value in status, got %q", isvc.Status.Canary.PromotedThrough)
	}
}

func TestReconcile_StalePromoteDoesNotAdvance(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "someoldhash"}
	Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2}))
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("stale promote (wrong hash) must not advance, step=%d", isvc.Status.Canary.CurrentStep)
	}
}

func TestReconcile_AutoAdvance(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 30 * time.Minute}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, nil)
	// The pause is anchored to when the split FIRST serves, not to step entry. Seed
	// StepEnteredTime 40 min in the past (> the 30 min pause) to mimic a slow capacity
	// wait: the step was "entered" long ago, but traffic only shifts now — the soak
	// must still run from now, so the canary must NOT advance immediately.
	t0 := time.Unix(100000, 0)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: t0.Add(-40 * time.Minute)}}

	in := baseInputs(isvc, map[string]int32{"new": 2})
	in.Now = t0 // capacity met → split serves → pause re-anchored to t0, phase Paused
	Reconcile(context.Background(), in)
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("pause must anchor to the split serving, not the 40-min-old step entry; advanced too early, step=%d", isvc.Status.Canary.CurrentStep)
	}
	in.Now = t0.Add(10 * time.Minute) // before the pause elapses (from t0)
	Reconcile(context.Background(), in)
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("auto must not advance before the pause elapses, step=%d", isvc.Status.Canary.CurrentStep)
	}
	in.Now = t0.Add(31 * time.Minute) // after the pause elapses (from t0)
	Reconcile(context.Background(), in)
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("auto must advance after the pause elapses, step=%d", isvc.Status.Canary.CurrentStep)
	}
}

func TestReconcile_FinalStepCompletes(t *testing.T) {
	isvc := canaryISVC([]v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}, nil)
	// Mid-rollout at the final step (canary already initialized): pods fully on
	// the target, no drain delay → completes. Starting fresh with pods already
	// converged is the "already done" case, not a completion (see
	// TestReconcile_AlreadyConvergedNoRestart).
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}
	// The pass that moves traffic to 100% leaves the release to the next
	// pass, which counts the canary capacity again before completing.
	if res, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 4})); res.Complete || phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("expected Promoting on the traffic shift, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	res, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 4}))
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("expected Stable on completion, got %q", phaseOf(isvc))
	}
	if !res.Complete || res.Partition != 0 {
		t.Fatalf("expected complete + partition 0, got %+v", res)
	}
	// Status is KEPT at the done sentinel (CurrentStep == len(steps)), not cleared:
	// EffectivePartition maps that to partition 0 so the old revision drains. A
	// cleared (nil) status would re-default EffectivePartition to step 0 and hold
	// instances back on the old revision after completion.
	if isvc.Status.Canary == nil || int(isvc.Status.Canary.CurrentStep) != 1 {
		t.Fatalf("canary status should be marked done (CurrentStep=len(steps)=1), got %+v", isvc.Status.Canary)
	}
	// A subsequent reconcile of the finished canary is a no-op — no re-completion.
	res2, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 4}))
	if res2.Active || res2.Complete {
		t.Fatalf("finished canary must be a no-op on re-reconcile, got %+v", res2)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("finished canary should stay Stable, got %q", phaseOf(isvc))
	}
}

// TestReconcile_AlreadyConvergedNoRestart guards arming idempotency: the canary
// spec stays on the ISVC after a rollout, so a reconcile that sees no canary
// status alongside a component already fully on the target revision must NOT
// initialize a fresh canary — otherwise the rollout loops forever. A canary
// only starts when there is an actual revision change still to roll out.
func TestReconcile_AlreadyConvergedNoRestart(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	res, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 4}))
	if res.Active {
		t.Fatalf("converged component must not (re)start a canary, got %+v", res)
	}
	if isvc.Status.Canary != nil {
		t.Fatal("no canary status should be initialized when already converged")
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("converged component should report Stable, got %q", phaseOf(isvc))
	}
}

func TestReconcile_NewRunRearmsUnchangedPrimary(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		TargetID:           "target-1",
		CanaryRevisionHash: "router",
		CurrentStep:        2,
	}
	in := baseInputs(isvc, map[string]int32{"router": 4})
	in.CanaryRevisionHash = "router"
	in.StableRevisionHash = "router"
	in.TargetID = "target-2"
	in.SecondaryCapacityReady = false

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Active || isvc.Status.Canary.CurrentStep != 0 || isvc.Status.Canary.TargetID != "target-2" {
		t.Fatalf("new group run must re-arm unchanged primary: status=%+v result=%+v", isvc.Status.Canary, res)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("secondary capacity gate must hold the re-armed run, got %q", phaseOf(isvc))
	}
}

func TestReconcile_LegacyStatusAdoptsRunWithoutRestart(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "router", CurrentStep: 2}
	in := baseInputs(isvc, map[string]int32{"router": 4})
	in.CanaryRevisionHash = "router"
	in.TargetID = "target-1"

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Active || isvc.Status.Canary.CurrentStep != 2 || isvc.Status.Canary.TargetID != "target-1" {
		t.Fatalf("legacy status must adopt the run without restarting: status=%+v result=%+v", isvc.Status.Canary, res)
	}
}

// TestReconcile_UnknownTargetNoStart guards the IR-not-ready window: with no
// known target hash yet (empty), the canary must wait rather than initialize a
// state machine keyed on an empty revision.
func TestReconcile_UnknownTargetNoStart(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.CanaryRevisionHash = ""
	res, _ := Reconcile(context.Background(), in)
	if res.Active {
		t.Fatalf("unknown target must not start a canary, got %+v", res)
	}
	if isvc.Status.Canary != nil {
		t.Fatal("no canary status should be initialized before the target is known")
	}
}

func TestReconcile_FinalStepDrainWait(t *testing.T) {
	isvc := canaryISVC([]v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}, i32(60))
	// StepEnteredTime here is the step-entry time; the drain window is anchored to
	// the moment traffic shifts (the first capacity-met reconcile), NOT to this.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}

	in := baseInputs(isvc, map[string]int32{"new": 4})
	// Capacity met here → traffic shifts → drain window starts NOW (t=2000), even
	// though the step was "entered" at t=1000.
	in.Now = time.Unix(2000, 0)
	res, _ := Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Complete {
		t.Fatalf("expected Promoting (draining), got phase=%q complete=%v", phaseOf(isvc), res.Complete)
	}
	in.Now = time.Unix(2000, 0).Add(30 * time.Second) // within drain window (from t=2000)
	res, _ = Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Complete {
		t.Fatalf("expected still Promoting within the drain window, got phase=%q complete=%v", phaseOf(isvc), res.Complete)
	}
	in.Now = time.Unix(2000, 0).Add(61 * time.Second) // drain elapsed (from the traffic-shift moment)
	res, _ = Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable || !res.Complete {
		t.Fatalf("expected Stable + complete after drain, got phase=%q complete=%v", phaseOf(isvc), res.Complete)
	}
}

// TestReconcile_Rollback pins the rollback state machine: record the rejected
// revision, shift traffic to stable, RollingBack while the rejected pods drain →
// RolledBack (held), and re-arm only when a different target appears.
func TestReconcile_Rollback(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, ObservedTrafficWeight: 50}
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}

	// Mid-canary rollback: rejected ("new") pods still present → RollingBack,
	// 100% traffic to stable, the rejected hash recorded.
	res, _ := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2, "old": 2}))
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("expected RollingBack + RolledBack result, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	if isvc.Status.Canary.RolledBackRevisionHash != "new" {
		t.Fatalf("rejected revision should be recorded, got %+v", isvc.Status.Canary)
	}
	tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(tr) != 1 || tr[0].Percent != 100 {
		t.Fatalf("rollback must route 100%% to stable, got %+v", tr)
	}

	// Rejected pods drained → RolledBack (held on stable).
	res, _ = Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"old": 4}))
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("expected RolledBack (held) after drain, got phase=%q res=%+v", phaseOf(isvc), res)
	}

	// Clearing the annotation does NOT retry the rejected revision (still held).
	delete(isvc.Annotations, constants.RolloutRollbackAnnotation)
	in := baseInputs(isvc, map[string]int32{"old": 4})
	res, _ = Reconcile(context.Background(), in)
	if !res.RolledBack || isvc.Status.Canary.RolledBackRevisionHash != "new" {
		t.Fatalf("rejected revision must stay held until a new target appears, got %+v res=%+v", isvc.Status.Canary, res)
	}

	// A NEW target re-arms: fresh canary toward it (rejected hash cleared).
	in = baseInputs(isvc, map[string]int32{"old": 4})
	in.CanaryRevisionHash = "v3"
	Reconcile(context.Background(), in)
	if isvc.Status.Canary.RolledBackRevisionHash != "" || isvc.Status.Canary.CanaryRevisionHash != "v3" || isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("new target must re-arm a fresh canary toward v3, got %+v", isvc.Status.Canary)
	}
}

func TestReconcile_NewRunRearmsRollbackWithUnchangedPrimary(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		TargetID:               "target-1",
		CanaryRevisionHash:     "router",
		StableRevisionHash:     "router",
		RolledBackRevisionHash: "router",
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRolledBack)
	in := baseInputs(isvc, map[string]int32{"router": 4})
	in.CanaryRevisionHash = "router"
	in.StableRevisionHash = "router"
	in.TargetID = "target-2"
	in.SecondaryCapacityReady = false

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Active || isvc.Status.Canary.TargetID != "target-2" || isvc.Status.Canary.RolledBackRevisionHash != "" {
		t.Fatalf("new group run must clear the old rollback hold: status=%+v result=%+v", isvc.Status.Canary, res)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("secondary capacity gate must hold the re-armed run, got %q", phaseOf(isvc))
	}
}

func TestReconcile_UnchangedPrimaryRollbackCompletes(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	// The primary under test is the router, so its unit must be the one the
	// group drives — a plan is resolved per unit.
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.RouterComponent}
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		TargetID:               "target-1",
		CanaryRevisionHash:     "router",
		StableRevisionHash:     "router",
		RolledBackRevisionHash: "router",
	}
	in := baseInputs(isvc, map[string]int32{"router": 4})
	in.Component = v1beta1.RouterComponent
	in.CanaryRevisionHash = "router"
	in.StableRevisionHash = "router"
	in.TargetID = "target-1"

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	phase := isvc.Status.Components[v1beta1.RouterComponent].RolloutPhase
	if !res.RolledBack || phase != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("unchanged primary is already at its stable revision: phase=%q result=%+v", phase, res)
	}
}

// TestReconcile_SecondaryCapacityGate pins the PD gate: even when the primary's
// own canary pods are up, no traffic shifts until every secondary component's
// canary capacity is ready.
func TestReconcile_SecondaryCapacityGate(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"new": 2}) // primary capacity met
	in.SecondaryCapacityReady = false                  // a secondary's canary pods are not up
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("primary ready but a secondary not → Pending, got %q", phaseOf(isvc))
	}
	if len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatal("no traffic should shift until every component's canary capacity is up")
	}
}

// TestReconcile_CapacityGateFailsAfterTimeout pins the Failed escalation: a step
// whose canary pods never become Ready parks in Failed (stable still serving)
// after the ready-timeout instead of polling Pending forever.
func TestReconcile_CapacityGateFailsAfterTimeout(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}
	in := baseInputs(isvc, map[string]int32{"new": 0}) // canary pods never come up

	in.Now = time.Unix(1000, 0) // enter the capacity wait (anchors the timeout)
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("entering the capacity wait → Pending, got %q", phaseOf(isvc))
	}

	in.Now = time.Unix(1000, 0).Add(5 * time.Minute) // before the 15m default
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("before ready-timeout → Pending, got %q", phaseOf(isvc))
	}

	in.Now = time.Unix(1000, 0).Add(16 * time.Minute) // past the timeout
	res, _ := Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("after ready-timeout → Failed, got %q", phaseOf(isvc))
	}
	if res.RequeueAfter != failedRequeue {
		t.Fatalf("Failed should slow-requeue at %v, got %v", failedRequeue, res.RequeueAfter)
	}
	if len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatal("no traffic should have shifted (stable keeps serving while Failed)")
	}
}

// TestReconcile_DoneSentinelRestartsOnNewTarget pins the other half of the
// done-sentinel branch: a finished canary that sees a NEW target hash restarts
// the plan from step 0 against the new revision (a subsequent spec bump),
// carrying NONE of the finished canary's analysis state.
func TestReconcile_DoneSentinelRestartsOnNewTarget(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	// Finished canary on the previous target (done sentinel: CurrentStep == 2).
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "old-canary",
		CurrentStep:           2,
		ObservedTrafficWeight: 100,
		AnalysisFailedChecks:  2,
		LastEvaluationTime:    &metav1.Time{Time: time.Unix(900, 0)},
		MetricResults:         []v1beta1.AnalysisMetricResult{{Name: "err", Passed: false}},
	}
	in := baseInputs(isvc, map[string]int32{"v3": 0}) // new target v3, its pods not up yet
	in.CanaryRevisionHash = "v3"
	res, _ := Reconcile(context.Background(), in)
	if !res.Active {
		t.Fatalf("a new target after completion must restart the canary (Active), got %+v", res)
	}
	cs := isvc.Status.Canary
	if cs.CurrentStep != 0 || cs.CanaryRevisionHash != "v3" {
		t.Fatalf("restart should reset to step 0 + the new hash, got %+v", cs)
	}
	if cs.AnalysisFailedChecks != 0 || cs.LastEvaluationTime != nil || cs.MetricResults != nil {
		t.Fatalf("restart must not carry the prior canary's analysis state, got %+v", cs)
	}
}

// TestReconcile_RetargetResetsAnalysisState pins the mid-rollout retarget: a new
// target revision restarts the plan with a FULL status reset. Carrying the prior
// canary's failure budget / metric results over would let a stale
// AnalysisFailedChecks roll back the new (healthy) revision on its first breach.
func TestReconcile_RetargetResetsAnalysisState(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	t0 := time.Unix(100000, 0)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:           "new",
		CurrentStep:                  0,
		ObservedTrafficWeight:        50, // traffic shifted → retarget (not the step-0 re-sync)
		StepEnteredTime:              &metav1.Time{Time: t0.Add(-time.Hour)},
		AnalysisFailedChecks:         2,
		LastEvaluationTime:           &metav1.Time{Time: t0.Add(-time.Minute)},
		LastConclusiveEvaluationTime: &metav1.Time{Time: t0.Add(-time.Minute)},
		MetricResults:                []v1beta1.AnalysisMetricResult{{Name: "err", Passed: false}},
	}
	in := baseInputs(isvc, map[string]int32{"v3": 0, "new": 2, "old": 2})
	in.CanaryRevisionHash = "v3"
	in.Now = t0
	Reconcile(context.Background(), in)
	cs := isvc.Status.Canary
	if cs.CanaryRevisionHash != "v3" || cs.CurrentStep != 0 || cs.ObservedTrafficWeight != 0 {
		t.Fatalf("retarget must restart at step 0 toward v3, got %+v", cs)
	}
	if cs.AnalysisFailedChecks != 0 || cs.LastEvaluationTime != nil || cs.LastConclusiveEvaluationTime != nil || cs.MetricResults != nil {
		t.Fatalf("retarget must not carry prior-canary analysis state, got %+v", cs)
	}
}

func TestReconcile_ZeroTrafficStepRetargetResetsState(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 0, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, nil)
	t0 := time.Unix(100000, 0)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:           "first",
		StableRevisionHash:           "old",
		CurrentStep:                  0,
		ObservedTrafficWeight:        0,
		PromotedThrough:              "first",
		StepEnteredTime:              &metav1.Time{Time: t0.Add(-time.Hour)},
		AnalysisFailedChecks:         2,
		LastEvaluationTime:           &metav1.Time{Time: t0.Add(-time.Minute)},
		LastConclusiveEvaluationTime: &metav1.Time{Time: t0.Add(-time.Minute)},
		MetricResults:                []v1beta1.AnalysisMetricResult{{Name: "err", Passed: false}},
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePaused)

	in := baseInputs(isvc, map[string]int32{"second": 2, "first": 2, "old": 2})
	in.CanaryRevisionHash = "second"
	in.Now = t0
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	cs := isvc.Status.Canary
	if cs.CanaryRevisionHash != "second" || cs.CurrentStep != 0 || cs.ObservedTrafficWeight != 0 {
		t.Fatalf("zero-traffic retarget must restart step 0 toward second, got %+v", cs)
	}
	if cs.StableRevisionHash != "old" {
		t.Fatalf("zero-traffic retarget must preserve stable identity, got %q", cs.StableRevisionHash)
	}
	if cs.PromotedThrough != "" || cs.AnalysisFailedChecks != 0 || cs.LastEvaluationTime != nil ||
		cs.LastConclusiveEvaluationTime != nil || cs.MetricResults != nil {
		t.Fatalf("zero-traffic retarget must clear prior-target state, got %+v", cs)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("ready retarget should hold at the manual step, got %q", phaseOf(isvc))
	}

	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "second"}
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("promoting Reconcile: %v", err)
	}
	if cs.CurrentStep != 1 {
		t.Fatalf("promotion of the retargeted revision must advance, got step %d", cs.CurrentStep)
	}
}

// TestReconcile_PromoteConsumptionPersisted pins the durable promote sequence:
// the advancing pass records the promote in status, writes NO metadata itself
// (the annotation must outlive the pass, so a lost status flush re-applies
// the promote rather than losing it) and hands the key to the controller,
// which removes it after the flush; once the annotation is observed gone the
// record clears, re-arming manual promotion.
func TestReconcile_PromoteConsumptionPersisted(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Client = c
	// Pass 1: the promote advances one step in-memory and is recorded; the
	// apiserver metadata is untouched by the pass.
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("promote should advance one step, got %d", isvc.Status.Canary.CurrentStep)
	}
	if isvc.Status.Canary.PromotedThrough != "new" {
		t.Fatalf("the advance must record the applied promote, got %q", isvc.Status.Canary.PromotedThrough)
	}
	if _, present := storedAnnotations(t, c, isvc)[constants.RolloutPromoteAnnotation]; !present {
		t.Fatal("the advancing pass must not remove the annotation before the advance is durable")
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("the pass must hand the applied promote back for removal after the flush, got %v", res.Consume)
	}

	// The controller flushed the status and removed the annotation.
	flushed(t, c, isvc, res)
	if _, still := storedAnnotations(t, c, isvc)[constants.RolloutPromoteAnnotation]; still {
		t.Fatal("promote consumption must be persisted to the apiserver after the flush")
	}

	// Pass 2: the annotation is observed gone: the record clears and the step
	// still holds.
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("one promote must advance one step only, got %d", isvc.Status.Canary.CurrentStep)
	}
	if isvc.Status.Canary.PromotedThrough != "" {
		t.Fatalf("the record must clear once the annotation is observed gone, got %q", isvc.Status.Canary.PromotedThrough)
	}
}

// TestReconcile_PromoteSurvivesLostStatusWrite pins the lose-forever fix: the
// step advance rides the controller's deferred status write, which can be lost
// (conflict-retry exhaustion, or the process dying before the flush). Because
// the advancing pass leaves the annotation on the apiserver, replaying the
// reconcile from the pre-advance persisted state re-applies the promote
// instead of holding Paused forever.
func TestReconcile_PromoteSurvivesLostStatusWrite(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Client = c
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("promote should advance in-memory, got %d", isvc.Status.Canary.CurrentStep)
	}

	// The status flush never lands: rebuild the reconcile state from what IS
	// persisted — annotations from the apiserver, status from before the pass.
	stored := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "svc"}, stored); err != nil {
		t.Fatal(err)
	}
	replay := canaryISVC(threeStep(), nil)
	replay.Namespace = "ns"
	replay.Annotations = stored.Annotations
	runIn := baseInputs(replay, map[string]int32{"new": 2, "old": 2})
	runIn.Client = c
	if _, err := Reconcile(context.Background(), runIn); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if replay.Status.Canary == nil || replay.Status.Canary.CurrentStep != 1 {
		t.Fatalf("the promote must survive a lost status write and re-advance, got %+v", replay.Status.Canary)
	}
	if replay.Status.Canary.PromotedThrough != "new" {
		t.Fatalf("the replayed advance must record the promote, got %q", replay.Status.Canary.PromotedThrough)
	}
}

// TestReconcile_LingeringPromoteDoesNotDoubleAdvance pins the other half of the
// crash window: the advance persisted (step + PromotedThrough) but the
// annotation was never removed. The next reconcile must treat the lingering
// annotation as already applied — no second advance — and hand it back for
// removal again.
func TestReconcile_LingeringPromoteDoesNotDoubleAdvance(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		CurrentStep:        1,
		PromotedThrough:    "new",
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Client = c
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("a lingering applied promote must not advance again, got step %d", isvc.Status.Canary.CurrentStep)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("the lingering annotation must be handed back for removal, got %v", res.Consume)
	}
	flushed(t, c, isvc, res)
	if _, still := storedAnnotations(t, c, isvc)[constants.RolloutPromoteAnnotation]; still {
		t.Fatal("the lingering annotation must be removed on the apiserver after the flush")
	}
}

// TestReconcile_RepromoteAdvancesNextManualStep pins re-arming: once a
// promotion fully settles (annotation removed, record cleared), a fresh
// promote — necessarily carrying the SAME canary hash — must advance the next
// manual step rather than being mistaken for the previous promotion's leftover.
func TestReconcile_RepromoteAdvancesNextManualStep(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Client = c
	// Promote settles over three passes: advance, remove annotation, clear record.
	for i := 0; i < 3; i++ {
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatalf("Reconcile pass %d: %v", i, err)
		}
	}
	if isvc.Status.Canary.CurrentStep != 1 || isvc.Status.Canary.PromotedThrough != "" {
		t.Fatalf("promotion should be settled at step 1 with a cleared record, got %+v", isvc.Status.Canary)
	}

	// The operator promotes the next step with the same hash value.
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 2 {
		t.Fatalf("a fresh promote after settling must advance the next step, got %d", isvc.Status.Canary.CurrentStep)
	}
}

// TestReconcile_ConsumeFailureDoesNotAbort pins that annotation removal is
// the controller's post-flush step and best-effort: the pass itself never
// patches metadata, a failed removal leaves the durable advance undisturbed,
// and a later pass hands the still-visible annotation back again while the
// record keeps it inert.
func TestReconcile_ConsumeFailureDoesNotAbort(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		CurrentStep:        1,
		PromotedThrough:    "new",
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	base := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()
	patches := 0
	failing := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			patches++
			return errors.New("injected patch failure")
		},
	})

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Client = failing
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("the pass must not depend on a metadata write: %v", err)
	}
	if patches != 0 {
		t.Fatalf("the pass must not patch metadata itself, patched %d times", patches)
	}
	if !res.Active || isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("the durable advance must be undisturbed, got step %d res %+v", isvc.Status.Canary.CurrentStep, res)
	}
	if isvc.Status.Canary.PromotedThrough != "new" {
		t.Fatalf("the record must survive (it keeps the annotation inert), got %q", isvc.Status.Canary.PromotedThrough)
	}
	// The controller's removal fails: the annotation stays on the apiserver.
	if err := ConsumeAnnotations(context.Background(), failing, isvc, res.Consume); err == nil {
		t.Fatal("expected the injected patch failure")
	}
	if _, present := storedAnnotations(t, base, isvc)[constants.RolloutPromoteAnnotation]; !present {
		t.Fatal("a failed removal must leave the annotation for the next pass")
	}

	// A later pass sees it again, does not advance, and hands it back; a
	// healthy removal then lands.
	isvc.Annotations = storedAnnotations(t, base, isvc)
	in.Client = base
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("one promote must advance one step only, got %d", isvc.Status.Canary.CurrentStep)
	}
	flushed(t, base, isvc, res)
	if _, still := storedAnnotations(t, base, isvc)[constants.RolloutPromoteAnnotation]; still {
		t.Fatal("the retried removal must land on the apiserver")
	}
}

// TestReconcile_CompletionClearsPromotedThrough pins the completion end of the
// durable-promote lifecycle: a promote that advances into the final step is
// handed back and removed after that pass's flush, so by the pass that
// completes the canary the annotation is observed gone and the record clears
// with the completion instead of lingering as residue on a done canary.
func TestReconcile_CompletionClearsPromotedThrough(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		CurrentStep:        1,
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 4})
	in.Client = c
	// Pass 1: the promote advances into the final step and is recorded; the
	// controller removes it after the flush.
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 2 || isvc.Status.Canary.PromotedThrough != "new" {
		t.Fatalf("promote should advance into the final step recording the promote, got %+v", isvc.Status.Canary)
	}
	flushed(t, c, isvc, res)
	if _, still := storedAnnotations(t, c, isvc)[constants.RolloutPromoteAnnotation]; still {
		t.Fatal("the applied promote must be removed on the apiserver after the flush")
	}

	// Pass 2: the final step moves traffic to 100% (capacity already
	// converged) and the record, its annotation observed gone, clears with
	// it. Pass 3: the release counts the capacity again and completes.
	for pass := 2; pass <= 3; pass++ {
		res, err = Reconcile(context.Background(), in)
		if err != nil {
			t.Fatalf("Reconcile pass %d: %v", pass, err)
		}
		if isvc.Status.Canary.PromotedThrough != "" {
			t.Fatalf("pass %d must leave no durable promote record, got %q", pass, isvc.Status.Canary.PromotedThrough)
		}
	}
	if !res.Complete || isvc.Status.Canary.CurrentStep != 3 {
		t.Fatalf("expected completion, got res=%+v status=%+v", res, isvc.Status.Canary)
	}

	// Pass 4: the done sentinel holds — inactive, no residue reappears.
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Active || isvc.Status.Canary.PromotedThrough != "" {
		t.Fatalf("done canary must stay settled, got res=%+v record=%q", res, isvc.Status.Canary.PromotedThrough)
	}
}

// TestReconcile_DoneSentinelSettlesPromoteResidue pins residue convergence for
// an already-completed canary whose durable promote record survived completion
// (e.g. a status recorded before completion cleared it): the done sentinel must
// still hand the lingering annotation back for removal and clear the record
// once the annotation is observed gone — without re-activating the canary.
func TestReconcile_DoneSentinelSettlesPromoteResidue(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "new",
		CurrentStep:           3, // done sentinel
		ObservedTrafficWeight: 100,
		PromotedThrough:       "new",
	}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"new": 4})
	in.Client = c
	// Pass 1: the lingering annotation matches the record: handed back and
	// removed after the flush; the record waits for observed absence.
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Active || isvc.Status.Canary.CurrentStep != 3 {
		t.Fatalf("done canary must stay inactive at the sentinel, got res=%+v status=%+v", res, isvc.Status.Canary)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("the sentinel must hand the lingering annotation back for removal, got %v", res.Consume)
	}
	flushed(t, c, isvc, res)

	// Pass 2: the annotation is observed gone → the record clears.
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.PromotedThrough != "" {
		t.Fatalf("the record must clear once the annotation is observed gone, got %q", isvc.Status.Canary.PromotedThrough)
	}
	if isvc.Status.Canary.CurrentStep != 3 {
		t.Fatalf("settling residue must not re-activate the canary, got step %d", isvc.Status.Canary.CurrentStep)
	}
}

// TestReconcile_RollbackConsumptionPersistedOnRearm pins the rollback-annotation
// half of durable consumption: a re-arm toward a new target must remove
// ome.io/rollout-rollback on the apiserver — left in place, the reloaded
// annotation marks the fresh canary rolled back on its first pass.
func TestReconcile_RollbackConsumptionPersistedOnRearm(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace = "ns"
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", RolledBackRevisionHash: "new", AnalysisFailedChecks: 3}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(isvc).Build()

	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.Client = c
	in.CanaryRevisionHash = "v3"
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	cs := isvc.Status.Canary
	if cs.CanaryRevisionHash != "v3" || cs.RolledBackRevisionHash != "" || cs.AnalysisFailedChecks != 0 {
		t.Fatalf("re-arm must fully reset toward v3, got %+v", cs)
	}
	stored := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "svc"}, stored); err != nil {
		t.Fatal(err)
	}
	if _, still := stored.Annotations[constants.RolloutRollbackAnnotation]; still {
		t.Fatal("rollback consumption must be persisted to the apiserver, not just in-memory")
	}
}

// TestReconcile_CapacityDipAfterLongBakeIsNotFailed pins the capacity-gate
// anchor: the ready-timeout measures the CURRENT capacity wait, not time since
// step entry. A step that has been serving (baking) longer than the timeout
// keeps its hold on a capacity dip — its phase and its programmed weight — and
// parks only once the dip itself has lasted a full timeout.
func TestReconcile_CapacityDipAfterLongBakeIsNotFailed(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	t0 := time.Unix(100000, 0)
	// Step 0 has been serving (Paused) for 20 min — past the 15 min default timeout.
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "new",
		CurrentStep:           0,
		ObservedTrafficWeight: 50,
		StepEnteredTime:       &metav1.Time{Time: t0.Add(-20 * time.Minute)},
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePaused)

	in := baseInputs(isvc, map[string]int32{"new": 0, "old": 2}) // canary pods just dipped
	in.Now = t0
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("a capacity dip must not move a held step, got %q", phaseOf(isvc))
	}
	if w := isvc.Status.Canary.CapacityWaitSince; w == nil || !w.Time.Equal(t0) {
		t.Fatalf("the dip must record when the capacity wait began, got %v", w)
	}
	if !isvc.Status.Canary.StepEnteredTime.Time.Equal(t0.Add(-20 * time.Minute)) {
		t.Fatalf("a capacity dip must not touch the soak anchor, got %v", isvc.Status.Canary.StepEnteredTime)
	}
	// Still down a full ready-timeout after the dip → Failed.
	in.Now = t0.Add(16 * time.Minute)
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("capacity still down a full timeout after the dip → Failed, got %q", phaseOf(isvc))
	}
}

// TestReconcile_CapacityDipKeepsTheSoakAnchor pins that a timed soak keeps
// counting through a capacity dip: the step advances once the soak has
// elapsed and capacity is back, and the recorded wait clears with it.
func TestReconcile_CapacityDipKeepsTheSoakAnchor(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStepTimed(time.Hour), nil))
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves; the soak anchors here
	soak := isvc.Status.Canary.StepEnteredTime.Time

	in.PerRevisionPods = map[string]int32{"new": 1, "old": 2}
	in.Now = t0.Add(30 * time.Minute)
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused || isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("a dip must hold the step where it is, got phase=%q step=%d", phaseOf(isvc), isvc.Status.Canary.CurrentStep)
	}
	if !isvc.Status.Canary.StepEnteredTime.Time.Equal(soak) {
		t.Fatalf("a dip must not restart the soak, anchor moved to %v", isvc.Status.Canary.StepEnteredTime)
	}

	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	in.Now = t0.Add(61 * time.Minute)
	mustReconcile(t, isvc, in)
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("the soak elapsed and capacity is back: the step must advance, got %d", isvc.Status.Canary.CurrentStep)
	}
	if isvc.Status.Canary.CapacityWaitSince != nil {
		t.Fatalf("the recorded wait must clear once capacity is met, got %v", isvc.Status.Canary.CapacityWaitSince)
	}
}

// TestReconcile_NegativeStepClamped guards the unvalidated status subresource:
// an externally-written negative CurrentStep must clamp to 0, not panic the
// reconcile indexing plan.Steps.
func TestReconcile_NegativeStepClamped(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: -3}
	res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 0}))
	if err != nil || res == nil {
		t.Fatalf("negative step must not panic: res=%+v err=%v", res, err)
	}
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("negative step should clamp to 0, got %d", isvc.Status.Canary.CurrentStep)
	}
}

// TestReconcile_ReadyTimeoutAnnotationOverride pins that an operator-shortened
// ready-timeout actually changes when Failed is entered.
func TestReconcile_ReadyTimeoutAnnotationOverride(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Annotations = map[string]string{constants.RolloutReadyTimeoutAnnotation: "2m"}
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}
	in := baseInputs(isvc, map[string]int32{"new": 0}) // canary pods never come up

	in.Now = time.Unix(1000, 0) // enter the capacity wait (anchors the timeout)
	Reconcile(context.Background(), in)
	in.Now = time.Unix(1000, 0).Add(90 * time.Second) // < 2m
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("before the 2m override → Pending, got %q", phaseOf(isvc))
	}
	in.Now = time.Unix(1000, 0).Add(121 * time.Second) // > 2m (well before the 15m default)
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("after the 2m override → Failed, got %q", phaseOf(isvc))
	}
}

// TestReconcile_AnalysisFailedIsSticky pins the parked-terminal contract for the
// analysis path: once a step escalates to Failed (analysis stalled inconclusive
// past the ready-timeout), it stays Failed across reconciles — it does NOT
// oscillate back to Paused. The hold must not re-stamp StepEnteredTime (that
// would reset the stall clock the next pass reads as "not stalled," flipping to
// Paused, then re-failing a timeout later) nor re-sample. It re-arms only when a
// genuinely new target revision appears.
func TestReconcile_AnalysisFailedIsSticky(t *testing.T) {
	analysisStep := v1beta1.RolloutGroupStep{
		Capacity: intstr.FromString("50%"), Traffic: 50,
		Analysis: &v1beta1.RolloutAnalysis{
			Interval:     metav1.Duration{Duration: time.Minute},
			FailureLimit: 3,
			Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
		},
	}
	isvc := canaryISVC([]v1beta1.RolloutGroupStep{analysisStep, {Capacity: intstr.FromString("100%"), Traffic: 100}}, nil)

	t0 := time.Unix(100000, 0)
	// Seed the step already Canarying with both anchors 20 min in the past (> the
	// 15 min default ready-timeout) so the next inconclusive sample is past the
	// stall and escalates to Failed on this reconcile. Phase Canarying makes the
	// intermediate-step anchor skip its re-stamp, so the past anchors survive.
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:           "new",
		CurrentStep:                  0,
		StepEnteredTime:              &metav1.Time{Time: t0.Add(-20 * time.Minute)},
		LastConclusiveEvaluationTime: &metav1.Time{Time: t0.Add(-20 * time.Minute)},
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseCanarying)

	// First reconcile: inconclusive sample past the stall → Failed.
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Now = t0
	inconclusive := &countingSample{outcome: analysis.Inconclusive, at: t0}
	in.Sampler = inconclusive
	res, _ := Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("analysis stalled past the ready-timeout must escalate to Failed, got %q", phaseOf(isvc))
	}
	if res.RequeueAfter != failedRequeue {
		t.Fatalf("Failed should slow-requeue at %v, got %v", failedRequeue, res.RequeueAfter)
	}
	enteredAtFailure := isvc.Status.Canary.StepEnteredTime.Time

	// Second reconcile: same (unchanged) target, a later clock, and a sampler that
	// would PASS — under the oscillation bug the re-stamp + re-evaluate would flip
	// this to Paused (or advance). Sticky Failed must hold without re-sampling and
	// without re-stamping StepEnteredTime.
	in.Now = t0.Add(13 * time.Minute) // ready-timeout + stall would fire again on their cadence
	passing := &countingSample{outcome: analysis.Pass, at: in.Now}
	in.Sampler = passing
	res, _ = Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("Failed must be sticky, not oscillate to %q", phaseOf(isvc))
	}
	if res.RequeueAfter != failedRequeue {
		t.Fatalf("held Failed should keep the slow heartbeat %v, got %v", failedRequeue, res.RequeueAfter)
	}
	if !isvc.Status.Canary.StepEnteredTime.Time.Equal(enteredAtFailure) {
		t.Fatalf("StepEnteredTime must not be re-stamped while held Failed: was %v, now %v", enteredAtFailure, isvc.Status.Canary.StepEnteredTime.Time)
	}
	if passing.calls != 0 {
		t.Fatalf("held Failed must not re-sample analysis, got %d calls", passing.calls)
	}
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("held Failed must not advance the step, got %d", isvc.Status.Canary.CurrentStep)
	}

	// A NEW target re-arms a fresh canary (step 0, new hash) and leaves the parked
	// Failed phase behind.
	in.Now = t0.Add(20 * time.Minute)
	in.CanaryRevisionHash = "v3"
	in.PerRevisionPods = map[string]int32{"old": 4} // new target's pods not up yet
	in.Sampler = &countingSample{outcome: analysis.Pass, at: in.Now}
	Reconcile(context.Background(), in)
	if isvc.Status.Canary.CanaryRevisionHash != "v3" || isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("a new target must re-arm a fresh canary toward v3, got %+v", isvc.Status.Canary)
	}
	if phaseOf(isvc) == v1beta1.RolloutPhaseFailed {
		t.Fatal("re-armed canary must leave the parked Failed phase, still Failed")
	}
}

// TestReconcile_InitCapturesStableIdentity pins that first sight of a new
// canary persists which revision was stable at that moment — the rollback
// target must not depend on later, mutable observations.
func TestReconcile_InitCapturesStableIdentity(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 0, "old": 4}))
	if isvc.Status.Canary == nil || isvc.Status.Canary.StableRevisionHash != "old" {
		t.Fatalf("init must capture the stable revision identity, got %+v", isvc.Status.Canary)
	}
}

// TestReconcile_RetargetRollbackReturnsToOriginalStable pins the retarget
// contract: stable A → partial canary B → retarget C → rollback returns to A.
// The stable identity is the persisted status value, never re-inferred from
// live pods (B's pods outnumber A's here, so an inference would name B).
func TestReconcile_RetargetRollbackReturnsToOriginalStable(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)

	// Canary toward B initializes while A serves: stable identity A captured.
	inB := baseInputs(isvc, map[string]int32{"revB": 0, "revA": 4})
	inB.CanaryRevisionHash = "revB"
	inB.StableRevisionHash = "revA"
	Reconcile(context.Background(), inB)
	if got := isvc.Status.Canary.StableRevisionHash; got != "revA" {
		t.Fatalf("init must persist stable identity A, got %q", got)
	}

	// B partially rolls; the 50% split serves (traffic shifted).
	inB = baseInputs(isvc, map[string]int32{"revB": 2, "revA": 2})
	inB.CanaryRevisionHash = "revB"
	inB.StableRevisionHash = "revA"
	Reconcile(context.Background(), inB)
	if isvc.Status.Canary.ObservedTrafficWeight != 50 {
		t.Fatalf("setup: traffic should have shifted to the B split, got %+v", isvc.Status.Canary)
	}

	// Retarget to C mid-canary. The observed stable input names B (the
	// most-populated live non-canary revision) — the persisted A must win.
	inC := baseInputs(isvc, map[string]int32{"revC": 0, "revB": 3, "revA": 1})
	inC.CanaryRevisionHash = "revC"
	inC.StableRevisionHash = "revB"
	Reconcile(context.Background(), inC)
	cs := isvc.Status.Canary
	if cs.CanaryRevisionHash != "revC" || cs.CurrentStep != 0 {
		t.Fatalf("retarget must restart toward C, got %+v", cs)
	}
	if cs.StableRevisionHash != "revA" {
		t.Fatalf("retarget must preserve the original stable identity A, got %q", cs.StableRevisionHash)
	}

	// Rollback of C: traffic must return 100% to A, not to B.
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	inRB := baseInputs(isvc, map[string]int32{"revC": 2, "revB": 3, "revA": 1})
	inRB.CanaryRevisionHash = "revC"
	inRB.StableRevisionHash = "revB"
	res, _ := Reconcile(context.Background(), inRB)
	if !res.RolledBack || isvc.Status.Canary.RolledBackRevisionHash != "revC" {
		t.Fatalf("rollback must reject C, got res=%+v cs=%+v", res, isvc.Status.Canary)
	}
	tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	wantStable := coordination.PerRevisionServiceName("svc", v1beta1.EngineComponent, "revA")
	if len(tr) != 1 || tr[0].Percent != 100 || tr[0].RevisionName != wantStable {
		t.Fatalf("rollback must route 100%% to the original stable %s, got %+v", wantStable, tr)
	}
}

// TestReconcile_RollbackTargetSurvivesRestart pins the durability contract:
// the stable identity lives in the status subresource, so a rollback decided
// by a freshly restarted controller — holding only the persisted status and
// live observations, no in-memory history — still returns to the original
// stable revision.
func TestReconcile_RollbackTargetSurvivesRestart(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	// The status as re-read from the apiserver after a restart: mid-canary
	// toward C following an earlier A→B→C retarget.
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "revC",
		StableRevisionHash:    "revA",
		CurrentStep:           0,
		ObservedTrafficWeight: 50,
	}
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	in := baseInputs(isvc, map[string]int32{"revC": 2, "revB": 3, "revA": 1})
	in.CanaryRevisionHash = "revC"
	in.StableRevisionHash = "revB" // the live-pod inference names B; persisted A must win
	res, _ := Reconcile(context.Background(), in)
	if !res.RolledBack {
		t.Fatalf("expected rollback, got %+v", res)
	}
	tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	wantStable := coordination.PerRevisionServiceName("svc", v1beta1.EngineComponent, "revA")
	if len(tr) != 1 || tr[0].Percent != 100 || tr[0].RevisionName != wantStable {
		t.Fatalf("a restart must not lose the rollback target: want 100%% to %s, got %+v", wantStable, tr)
	}
}

// TestReconcile_CompleteClearsStableIdentity pins the identity lifecycle end:
// completion clears the persisted stable hash (the canary revision IS stable
// now), and a later canary re-armed from the done sentinel captures its own
// stable from what is serving at that point.
func TestReconcile_CompleteClearsStableIdentity(t *testing.T) {
	isvc := canaryISVC([]v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}, nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "revB",
		StableRevisionHash: "revA",
		CurrentStep:        0,
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	in := baseInputs(isvc, map[string]int32{"revB": 4})
	in.CanaryRevisionHash = "revB"
	in.StableRevisionHash = "" // A fully drained; nothing left to observe
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	res, _ := Reconcile(context.Background(), in)
	if !res.Complete {
		t.Fatalf("expected completion, got %+v", res)
	}
	if isvc.Status.Canary.StableRevisionHash != "" {
		t.Fatalf("completion must clear the stable identity, got %q", isvc.Status.Canary.StableRevisionHash)
	}

	// A new canary toward C re-arms from the done sentinel: its stable is B
	// (what serves now), captured from the observed stable revision.
	in2 := baseInputs(isvc, map[string]int32{"revC": 0, "revB": 4})
	in2.CanaryRevisionHash = "revC"
	in2.StableRevisionHash = "revB"
	Reconcile(context.Background(), in2)
	cs := isvc.Status.Canary
	if cs.CanaryRevisionHash != "revC" || cs.StableRevisionHash != "revB" {
		t.Fatalf("re-armed canary must capture B as its stable, got %+v", cs)
	}
}

// TestReconcile_GlobalPauseFreezesStepMachine pins the observe-only contract of
// ome.io/rollout-paused=true: an elapsed timed pause must not advance the step,
// no traffic intent is written, the phase is untouched, and a pending promote
// annotation is neither honored nor consumed while paused.
func TestReconcile_GlobalPauseFreezesStepMachine(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 30 * time.Minute}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, nil)
	t0 := time.Unix(100000, 0)
	entered := t0.Add(-40 * time.Minute) // timed pause elapsed long ago
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "new",
		CurrentStep:           0,
		ObservedTrafficWeight: 50,
		StepEnteredTime:       &metav1.Time{Time: entered},
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePaused)
	isvc.Annotations = map[string]string{
		constants.PausedRolloutAnnotation:  "true",
		constants.RolloutPromoteAnnotation: "new",
	}

	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Now = t0
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.Active {
		t.Fatalf("paused mid-flight canary must report Active, got %+v", res)
	}
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("paused canary must not advance (timed pause elapsed, promote pending), step=%d", isvc.Status.Canary.CurrentStep)
	}
	if !isvc.Status.Canary.StepEnteredTime.Time.Equal(entered) {
		t.Fatalf("paused canary must not touch StepEnteredTime: was %v, now %v", entered, isvc.Status.Canary.StepEnteredTime.Time)
	}
	if len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatal("paused canary must not write traffic intent")
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("paused canary must not change the phase, got %q", phaseOf(isvc))
	}
	if _, still := isvc.Annotations[constants.RolloutPromoteAnnotation]; !still {
		t.Fatal("paused canary must not consume the promote annotation")
	}
	if res.Partition != 2 { // step 0: 50% of 4 → 2 new, partition 2 (unchanged)
		t.Fatalf("paused canary must echo the current step's partition 2, got %d", res.Partition)
	}

	// Clearing the pause resumes the SAME step with its clocks intact: the timed
	// pause elapsed relative to the untouched StepEnteredTime, so the step
	// advances on the first unpaused pass.
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Canary.CurrentStep != 1 {
		t.Fatalf("resume must continue from the frozen step with timers intact, step=%d", isvc.Status.Canary.CurrentStep)
	}
}

// TestReconcile_GlobalPauseDoesNotArmRollback pins that a rollback command
// arriving while globally paused is deferred, not executed: no rollback state
// is armed and the annotation survives to be honored after the pause clears.
func TestReconcile_GlobalPauseDoesNotArmRollback(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, ObservedTrafficWeight: 50}
	isvc.Annotations = map[string]string{
		constants.PausedRolloutAnnotation:   "true",
		constants.RolloutRollbackAnnotation: "true",
	}
	res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2, "old": 2}))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RolledBack || isvc.Status.Canary.RolledBackRevisionHash != "" {
		t.Fatalf("paused canary must not arm a rollback, got res=%+v status=%+v", res, isvc.Status.Canary)
	}
	if _, still := isvc.Annotations[constants.RolloutRollbackAnnotation]; !still {
		t.Fatal("paused canary must not consume the rollback annotation")
	}
}

// TestReconcile_GlobalPausePreservesRollbackHold pins the other rollback
// direction: a rollback already in progress is neither cleared nor re-armed
// while paused — the result keeps echoing RolledBack so the controller leaves
// the IR's RollbackToRevision signal in place, and a new target revision
// appearing mid-pause does not start a fresh canary.
func TestReconcile_GlobalPausePreservesRollbackHold(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", RolledBackRevisionHash: "new", CurrentStep: 0}
	isvc.Annotations = map[string]string{
		constants.PausedRolloutAnnotation:   "true",
		constants.RolloutRollbackAnnotation: "true",
	}
	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.CanaryRevisionHash = "v3" // a new target that would normally re-arm
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.RolledBack {
		t.Fatalf("paused rollback hold must keep echoing RolledBack, got %+v", res)
	}
	if isvc.Status.Canary.RolledBackRevisionHash != "new" || isvc.Status.Canary.CanaryRevisionHash != "new" {
		t.Fatalf("paused rollback hold must not re-arm toward the new target, got %+v", isvc.Status.Canary)
	}
	if _, still := isvc.Annotations[constants.RolloutRollbackAnnotation]; !still {
		t.Fatal("paused rollback hold must not consume the rollback annotation")
	}
	if len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatal("paused rollback hold must not write traffic intent")
	}
}

// TestReconcile_GlobalPauseDoesNotStartCanary pins pause-before-start: a new
// target appearing while paused must not initialize the state machine (that
// would stamp step timers mid-pause); the canary starts once the pause clears.
func TestReconcile_GlobalPauseDoesNotStartCanary(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 0, "old": 4}))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Active {
		t.Fatalf("paused not-started canary must stay inactive, got %+v", res)
	}
	if isvc.Status.Canary != nil {
		t.Fatal("paused canary must not initialize status")
	}
}

// TestReconcile_RollbackFalseOrGarbageIgnored pins the boolean contract of
// ome.io/rollout-rollback: only "true" requests a rollback. "false" is
// documented as identical to absence, and any other value (reachable via
// direct writes that bypass admission) must not roll back production.
func TestReconcile_RollbackFalseOrGarbageIgnored(t *testing.T) {
	for _, value := range []string{"false", "yes", ""} {
		t.Run("value="+value, func(t *testing.T) {
			isvc := canaryISVC(twoStep(), nil)
			isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, ObservedTrafficWeight: 50}
			isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: value}
			res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2, "old": 2}))
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if res.RolledBack || isvc.Status.Canary.RolledBackRevisionHash != "" {
				t.Fatalf("rollback=%q must be treated as absent, got res=%+v status=%+v", value, res, isvc.Status.Canary)
			}
			if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
				t.Fatalf("canary should keep progressing normally (hold at the manual step), got %q", phaseOf(isvc))
			}
		})
	}
}

// TestReconcile_FinalStepManualPauseHoldsUntilPromote pins the final-step gate:
// a trailing bare Pause holds completion at 100% traffic until the operator
// promotes the exact canary hash, and the promote is consumed at completion.
func TestReconcile_FinalStepManualPauseHoldsUntilPromote(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := canaryISVC(steps, nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 1, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}

	in := baseInputs(isvc, map[string]int32{"new": 4})
	res, _ := Reconcile(context.Background(), in)
	if res.Complete || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("manual final step must hold (Paused) without a promote, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	if int(isvc.Status.Canary.CurrentStep) != 1 {
		t.Fatalf("held final step must not move, step=%d", isvc.Status.Canary.CurrentStep)
	}

	// A stale promote (wrong hash) must not complete the final step either.
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "someoldhash"}
	res, _ = Reconcile(context.Background(), in)
	if res.Complete {
		t.Fatalf("a stale promote must not complete the final step, got %+v", res)
	}

	// The matching promote completes, and is consumed at the completion edge.
	isvc.Annotations[constants.RolloutPromoteAnnotation] = "new"
	res, _ = Reconcile(context.Background(), in)
	if !res.Complete || phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("matching promote must complete the final step, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	if int(isvc.Status.Canary.CurrentStep) != len(steps) {
		t.Fatalf("completion must mark the done sentinel, step=%d", isvc.Status.Canary.CurrentStep)
	}
	if _, still := isvc.Annotations[constants.RolloutPromoteAnnotation]; still {
		t.Fatal("the promote that opened the final gate must be consumed on completion")
	}
}

// TestReconcile_FinalStepTimedPauseWaits pins the timed variant of the
// final-step gate: a trailing Pause with a Duration holds completion for that
// duration, anchored to the moment 100% traffic shifts (Promoting entry).
func TestReconcile_FinalStepTimedPauseWaits(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 10 * time.Minute}}},
	}
	isvc := canaryISVC(steps, nil)
	// Entered the final step long ago; the timed gate anchors to the traffic
	// shift (the first capacity-met pass), not to step entry.
	t0 := time.Unix(100000, 0)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 1, StepEnteredTime: &metav1.Time{Time: t0.Add(-time.Hour)}}

	in := baseInputs(isvc, map[string]int32{"new": 4})
	in.Now = t0 // traffic shifts here → the 10m window starts now
	res, _ := Reconcile(context.Background(), in)
	if res.Complete || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("timed final step must hold when the window starts, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	in.Now = t0.Add(5 * time.Minute)
	res, _ = Reconcile(context.Background(), in)
	if res.Complete {
		t.Fatalf("timed final step must hold within its window, got %+v", res)
	}
	in.Now = t0.Add(11 * time.Minute)
	res, _ = Reconcile(context.Background(), in)
	if !res.Complete || phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("timed final step must complete after its window, got phase=%q res=%+v", phaseOf(isvc), res)
	}
}

// TestReconcile_CapacityGateFailedIsSticky pins the same parked-terminal contract
// for the capacity-gate Failed path: a step whose canary pods never become Ready
// escalates to Failed after the ready-timeout and then STAYS Failed. While held
// Failed the hold returns before the Pending anchor, so StepEnteredTime is never
// re-stamped — this guards the sticky hold (same slow heartbeat, no re-stamp, no
// re-arm) rather than regressing it.
func TestReconcile_CapacityGateFailedIsSticky(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", CurrentStep: 0, StepEnteredTime: &metav1.Time{Time: time.Unix(1000, 0)}}
	in := baseInputs(isvc, map[string]int32{"new": 0}) // canary pods never come up

	in.Now = time.Unix(1000, 0) // enter the capacity wait (anchors the timeout)
	Reconcile(context.Background(), in)
	in.Now = time.Unix(1000, 0).Add(16 * time.Minute) // past the 15m default
	Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("capacity gate past the ready-timeout → Failed, got %q", phaseOf(isvc))
	}
	enteredAtFailure := isvc.Status.Canary.StepEnteredTime.Time

	// Later reconcile, same target, pods still down: must stay Failed, not flip to
	// Pending, and must not re-stamp the entry time.
	in.Now = time.Unix(1000, 0).Add(40 * time.Minute)
	res, _ := Reconcile(context.Background(), in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("capacity-gate Failed must be sticky, not oscillate to %q", phaseOf(isvc))
	}
	if res.RequeueAfter != failedRequeue {
		t.Fatalf("held Failed should keep the slow heartbeat %v, got %v", failedRequeue, res.RequeueAfter)
	}
	if !isvc.Status.Canary.StepEnteredTime.Time.Equal(enteredAtFailure) {
		t.Fatalf("StepEnteredTime must not be re-stamped while held Failed: was %v, now %v", enteredAtFailure, isvc.Status.Canary.StepEnteredTime.Time)
	}
}

// TestReconcile_NoRunNoStart pins the run license: a diverged target with no
// pinned rollout run must not initialize the step machine — opening a run is
// the run layer's job, and starting here would execute an unpinned plan.
func TestReconcile_NoRunNoStart(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2}) // target diverged, not converged
	in.RunActive = false
	res, err := Reconcile(context.Background(), in)
	if err != nil || res == nil || res.Active {
		t.Fatalf("no active run must hold inactive: res=%+v err=%v", res, err)
	}
	if isvc.Status.Canary != nil {
		t.Fatalf("no active run must not initialize CanaryStatus, got %+v", isvc.Status.Canary)
	}
}

// TestReconcile_RetargetRequiresRun pins the re-arm license: a new target hash
// resets the state machine only under a pinned run (the run layer closes and
// reopens the run on a retarget in the same pass); without one the persisted
// state holds as-is.
func TestReconcile_RetargetRequiresRun(t *testing.T) {
	mk := func() *v1beta1.InferenceService {
		isvc := canaryISVC(twoStep(), nil)
		isvc.Status.Canary = &v1beta1.CanaryStatus{
			CanaryRevisionHash: "new",
			StableRevisionHash: "old",
			CurrentStep:        1,
			StepEnteredTime:    &metav1.Time{Time: time.Unix(900, 0)},
		}
		return isvc
	}

	held := mk()
	in := baseInputs(held, map[string]int32{"v3": 0, "new": 2, "old": 2})
	in.CanaryRevisionHash = "v3"
	in.RunActive = false
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if cs := held.Status.Canary; cs.CanaryRevisionHash != "new" || cs.CurrentStep != 1 {
		t.Fatalf("retarget without a run must not reset the canary, got %+v", cs)
	}

	reset := mk()
	in = baseInputs(reset, map[string]int32{"v3": 0, "new": 2, "old": 2})
	in.CanaryRevisionHash = "v3"
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if cs := reset.Status.Canary; cs.CanaryRevisionHash != "v3" || cs.CurrentStep != 0 {
		t.Fatalf("retarget under a run must re-arm at step 0 toward v3, got %+v", cs)
	}
}

// TestReconcile_PreStepHoldBlocksTrafficUntilPromote pins the pre-step hold: a
// repin-clamped step keeps capacity converging but does not raise traffic until
// an explicit promote (value = the canary revision hash) releases it.
func TestReconcile_PreStepHoldBlocksTrafficUntilPromote(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		StableRevisionHash: "old",
		CurrentStep:        0,
		PreStepHold:        true,
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2}) // step-0 capacity satisfied

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("pre-step hold must pause, got %q", phaseOf(isvc))
	}
	if tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic; len(tr) != 0 {
		t.Fatalf("pre-step hold must not apply traffic, got %+v", tr)
	}
	if !res.Active || !isvc.Status.Canary.PreStepHold {
		t.Fatalf("hold must stay armed until promoted, got res=%+v cs=%+v", res, isvc.Status.Canary)
	}

	// A promote naming a different revision does not release the hold.
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "someotherhash"}
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !isvc.Status.Canary.PreStepHold || len(isvc.Status.Components[v1beta1.EngineComponent].Traffic) != 0 {
		t.Fatalf("mismatched promote must keep the hold, got %+v", isvc.Status.Canary)
	}

	// Promote with the canary hash: hold clears, the promote is consumed by the
	// release (so it cannot also advance the step), and traffic applies.
	isvc.Annotations[constants.RolloutPromoteAnnotation] = "new"
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("promoting Reconcile: %v", err)
	}
	if isvc.Status.Canary.PreStepHold {
		t.Fatal("promote with the canary hash must clear the hold")
	}
	if _, ok := isvc.Annotations[constants.RolloutPromoteAnnotation]; ok {
		t.Fatal("the releasing promote must be consumed")
	}
	if tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic; len(tr) != 2 {
		t.Fatalf("released hold must apply the step's split, got %+v", tr)
	}
	if isvc.Status.Canary.CurrentStep != 0 {
		t.Fatalf("the consumed promote must not double as a step advance, got step %d", isvc.Status.Canary.CurrentStep)
	}
}

// TestReconcile_PinnedPlanInertToSpecEdits pins the run-model inertness
// contract: while a run is open the engine indexes the PINNED steps, so a
// mid-run spec edit changes nothing until the next run.
func TestReconcile_PinnedPlanInertToSpecEdits(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	pinActiveRun(isvc)
	// Mid-run spec edit: shrink step 0 to 25% capacity / 10% traffic.
	isvc.Spec.Rollout.Groups[0].Canary.Steps = []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}

	res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 2, "old": 2}))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Pinned step 0 is 50% of 4 → newCount 2, partition 2. The edited spec
	// (25% → newCount 1) would report partition 3.
	if res.Partition != 2 {
		t.Fatalf("engine must index the pinned steps (partition 2), got %d", res.Partition)
	}
	var canaryPercent int32 = -1
	for _, tr := range isvc.Status.Components[v1beta1.EngineComponent].Traffic {
		if tr.RevisionName == coordination.PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "new") {
			canaryPercent = tr.Percent
		}
	}
	if canaryPercent != 50 {
		t.Fatalf("traffic must follow the pinned step (50), got %d", canaryPercent)
	}
	if p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4); !ok || p == nil || *p != 2 {
		t.Fatalf("EffectivePartition must read the pinned plan, got %v ok=%v", p, ok)
	}
}

// A router-only bounce opens a run and the engine unit is handed that run's
// TargetID; arming a full no-op ladder on a revision it already serves would
// burn its analysis budget and could reach a rollback for a rollout that
// never happened.
func TestReconcile_IdleUnitDoesNotArm(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "rnew", StableRevision: "rold"},
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "same", StableRevision: "same"},
	)
	in := baseInputs(isvc, map[string]int32{"same": 4})
	in.CanaryRevisionHash = "same"
	in.StableRevisionHash = "same"
	in.TargetID = "target-from-the-router-run"

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Active {
		t.Fatal("the engine unit did not retarget; it must sit the run out")
	}
	if isvc.Status.Canary != nil {
		t.Fatalf("no canary status should be written for an idle unit, got %+v", isvc.Status.Canary)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("an idle converged unit should read Stable, got %q", phaseOf(isvc))
	}
}

// The unit that DID retarget must still arm, in the same run.
func TestReconcile_RetargetedUnitStillArms(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "rsame", StableRevision: "rsame"},
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	)
	in := baseInputs(isvc, map[string]int32{"new": 0, "old": 4})
	in.TargetID = "engine-target"

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Active {
		t.Fatal("the engine retargeted; its canary must arm")
	}
	if isvc.Status.Canary == nil {
		t.Fatal("expected canary status for the retargeted unit")
	}
}

// Per-UNIT, not per-Component: a group whose primary is unchanged but whose
// secondary retargeted has real work. Guarding on the primary's hashes alone
// would skip it (regression guard for TestDispatch_SecondaryOnlyTargetStartsCanary).
func TestReconcile_SecondaryOnlyRetargetArms(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "same", StableRevision: "same"},
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "e-new", StableRevision: "e-old"},
	)
	in := baseInputs(isvc, map[string]int32{"same": 4})
	in.Component = v1beta1.RouterComponent
	in.CanaryRevisionHash = "same"
	in.StableRevisionHash = "same"
	in.TargetID = "pair-target"
	in.Group = &v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent},
	}

	if !unitRetargeted(in) {
		t.Fatal("a unit whose secondary retargeted must count as retargeted")
	}
}

// Missing information must never suppress a rollout.
func TestUnitRetargeted_ConservativeWhenUnknown(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, nil)

	if !unitRetargeted(in) {
		t.Error("no active run: must not suppress")
	}
	runWithTargets(isvc)
	if !unitRetargeted(in) {
		t.Error("run with no recorded targets: must not suppress")
	}
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "a", StableRevision: "a"})
	if !unitRetargeted(in) {
		t.Error("run recording no member of this unit: must not suppress")
	}
}

// A parked canary is recorded in status, not only in the phase: a status
// write that drops the phase must not resurrect the step machine, and a
// reset must leave neither the marker nor a terminal phase behind.
func TestReconcile_FailedIsRecordedInStatus(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"new": 0})
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	in.Now = in.Now.Add(in.DefaultReadyTimeout + time.Second)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Components[v1beta1.EngineComponent].Canary
	if cs == nil || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("expected a CapacityTimeout marker, got %+v", cs)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("phase %q, want Failed", phaseOf(isvc))
	}

	// A phase wipe (an external status write) does not un-park the canary.
	c := isvc.Status.Components[v1beta1.EngineComponent]
	c.RolloutPhase = ""
	isvc.Status.Components[v1beta1.EngineComponent] = c
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || res.RequeueAfter != failedRequeue {
		t.Fatalf("a Failed marker must keep the park: phase=%q res=%+v", phaseOf(isvc), res)
	}

	// A re-arm toward a new target clears both the marker and the phase.
	in.CanaryRevisionHash = "newer"
	in.TargetID = "t2"
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	cs = isvc.Status.Components[v1beta1.EngineComponent].Canary
	if cs.Failed != nil || phaseOf(isvc) == v1beta1.RolloutPhaseFailed {
		t.Fatalf("reset must clear the park: marker=%+v phase=%q", cs.Failed, phaseOf(isvc))
	}
}

// A rollback request ends a park: the rejected revision drains and the
// marker does not survive into the rollback hold.
func TestReconcile_RollbackEndsAFailedPark(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 3})
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	in.Now = in.Now.Add(in.DefaultReadyTimeout + time.Second)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("precondition: phase %q, want Failed", phaseOf(isvc))
	}
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Components[v1beta1.EngineComponent].Canary
	if !res.RolledBack || cs.RolledBackRevisionHash != "new" || cs.Failed != nil {
		t.Fatalf("rollback must end the park: res=%+v cs=%+v", res, cs)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("phase %q, want RollingBack while the rejected pods drain", phaseOf(isvc))
	}
}

// A pre-step-hold release applies the promote in status and hands the
// annotation back; a metadata write inside the decision would race the
// status flush.
func TestReconcile_PreStepHoldReleaseIsConsumedAfterTheFlush(t *testing.T) {
	patched := 0
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			patched++
			return nil
		},
	}).Build()
	isvc, in := fixturePreHold(t)
	in.Client = c
	evPromoteMatch(isvc, &in)
	res := mustReconcile(t, isvc, in)
	if patched != 0 {
		t.Fatalf("Reconcile must not patch metadata; patched %d times", patched)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("expected the promote key handed back for consumption, got %v", res.Consume)
	}
	cs := isvc.Status.Components[v1beta1.EngineComponent].Canary
	if cs.PreStepHold || cs.PromotedThrough != "new" {
		t.Fatalf("the release must record the applied promote: %+v", cs)
	}
}

// TestReconcile_CapacityShortOnTheWindowWakesAtItsRemainder: a canary pod
// crossing its minReadySeconds window raises no watch event, so a capacity
// gate short on the window alone wakes when the soonest pod clears it,
// unless the step cadence comes first.
func TestReconcile_CapacityShortOnTheWindowWakesAtItsRemainder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		windowWait time.Duration
		want       time.Duration
	}{
		{"the window clears before the cadence", 7 * time.Second, 7 * time.Second},
		{"the cadence comes first", 25 * time.Second, reconcileRequeue},
		{"nothing waits on a window", 0, reconcileRequeue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := canaryISVC(twoStep(), nil)
			in := baseInputs(isvc, map[string]int32{"new": 2})
			in.ReadyCanaryInstances = i32(0)
			in.CapacityWindowWait = tc.windowWait
			res, err := Reconcile(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			if phaseOf(isvc) != v1beta1.RolloutPhasePending {
				t.Fatalf("phase = %q, want Pending while no canary Instance has held Ready for the window", phaseOf(isvc))
			}
			if res.RequeueAfter != tc.want {
				t.Fatalf("RequeueAfter = %s, want %s", res.RequeueAfter, tc.want)
			}
		})
	}
}

// A step can wait for more capacity while instances keep becoming ready.

// This file drives a prefill/decode canary, with routers beside it, on a
// clock. The production code of one controller pass runs in the
// controller's order: the run layer (rolloutrun.Reconcile and BindRun), the
// partition the projector writes for each member (PartitionResolver), the
// coordination update gate asked before each start
// (coordination.EvaluateUpdateGate under the chart's prefill/decode
// settings, which moves the decoder's Instances of a batch first and the
// engines once they serve), and the canary dispatch (Dispatch) with its
// capacity gate and the step's ready timeout. The workload stand-in starts
// the admitted Instances toward the target under each member's strategy and
// budget. A start takes time to come up: a pod's start, the members of a
// gang coming up one after another, the gang scheduler's placement wait, a
// slow node under one Instance of each side; and the pass that reads an
// Instance Ready runs a little after it. The world moves the clock to the
// next moment the controller acts on, an Instance coming up or a deadline
// the record waits for. Between those moments the operator or the world
// may act: a pod is lost, a side's starts toward the new revision can get
// no capacity (an image that cannot be pulled) and get it back, the
// operator pauses, resumes, rolls back, promotes, or pushes a corrected
// revision at a stopped step.
//
// The model checks each stop against the wait start and the first time each
// instance served its target. It also checks stalled steps, member budgets
// and how far one side of a batch can advance before the other.

func newDeadlineReport() deadlineReport {
	return deadlineReport{findings: map[string]deadlineFinding{}, counts: map[string]int{}}
}

func deadlinePath(st *deadlineState) string {
	parts := make([]string, 0, len(st.path))
	for _, mv := range st.path {
		parts = append(parts, mv.String())
	}
	return strings.Join(parts, " -> ")
}

var deadlineStepNames = []string{"four-timed", "four-manual", "three-timed", "two-manual"}

// OME_CANARY_DEADLINE_HUNT=full explores more configurations and states.
// OME_CANARY_DEADLINE_HUNT_ONLY selects configurations by name.
func deadlineFullMode() bool { return os.Getenv(deadlineHuntEnv) == "full" }

// deadlineWorkers is how many configurations explore at once; the machine
// is shared, so the default stays small and the environment raises it.
func deadlineWorkers() int {
	if n, err := strconv.Atoi(os.Getenv(deadlineWorkersEnv)); err == nil && n > 0 {
		return n
	}
	return 4
}

// deadlineConfigs lists the configurations to explore. The bounded run
// takes the 8:8 shape under both strategies and one configuration per
// reference shape, the strategies, step lists, gangs and timings cycling,
// with the chart's 15 minute timeout on one of them; the full run takes
// every shape under both strategies, every step list and every timing with
// the gangs cycling, the chart's timeout on the 8:8 shape, and a seeded
// sample over the whole space.
func deadlineConfigs(full bool) []deadlineConfig {
	strategies := []v1beta1.UpdateStrategyType{v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain}
	gangs := deadlineGangs[:3]
	if full {
		gangs = deadlineGangs
	}
	var out []deadlineConfig
	if !full {
		for _, strategy := range strategies {
			out = append(out, deadlineConfigFor(deadlineShapes[0], gangs[0], strategy, "four-timed", deadlineCaseTimeout, deadlineTimings[0]))
		}
		for si, shape := range deadlineShapes[1:] {
			out = append(out, deadlineConfigFor(shape, gangs[si%len(gangs)], strategies[si%2], deadlineStepNames[si%len(deadlineStepNames)], deadlineCaseTimeout, deadlineTimings[si%len(deadlineTimings)]))
		}
		out = append(out, deadlineConfigFor(deadlineShapes[0], gangs[0], strategies[0], "four-timed", cellReadyTimeout, deadlineTimings[0]))
		return out
	}
	n := 0
	for _, shape := range deadlineShapes {
		for _, strategy := range strategies {
			for _, steps := range deadlineStepNames {
				for _, timing := range deadlineTimings {
					out = append(out, deadlineConfigFor(shape, gangs[n%len(gangs)], strategy, steps, deadlineCaseTimeout, timing))
					n++
				}
			}
		}
	}
	for _, strategy := range strategies {
		out = append(out, deadlineConfigFor(deadlineShapes[0], gangs[0], strategy, "four-timed", cellReadyTimeout, deadlineTimings[0]))
	}
	rng := rand.New(rand.NewSource(20261110))
	for i := 0; i < 40; i++ {
		timeout := deadlineCaseTimeout
		if rng.Intn(4) == 0 {
			timeout = cellReadyTimeout
		}
		out = append(out, deadlineConfigFor(deadlineShapes[rng.Intn(len(deadlineShapes))], gangs[rng.Intn(len(gangs))], strategies[rng.Intn(2)],
			deadlineStepNames[rng.Intn(len(deadlineStepNames))], timeout, deadlineTimings[rng.Intn(len(deadlineTimings))]))
	}
	return out
}

// These observations describe a missed start or a delay between components.
var deadlineKnownClasses = map[string]string{
	"no-capacity-stopped":                             "a member had no capacity for the ready timeout",
	"one-sided-version-beyond-a-batch-after-an-event": "a loss, a push or a blocked member interrupted a batch",
	"no-progress-inside-the-ready-timeout":            "starts are still coming up but no other instance first served inside the ready timeout",
}

var deadlineFailingClasses = map[string]bool{
	"capacity-stopped-before-the-deadline": true, "healthy-step-stopped-with-nothing-coming-up": true,
	"no-capacity-not-stopped": true, "no-capacity-stopped-late": true, "no-way-out": true, "budget-exceeded": true,
	"one-sided-version-beyond-a-batch": true, "unsettled": true, "depth": true, "model-error": true,
}

// deadlineReportedClass reports a reading that ends a run or names a hold
// with a way out; those are counted and not failed.
func deadlineReportedClass(class string) bool {
	return strings.HasPrefix(class, "end-") || strings.HasPrefix(class, "hold-") || strings.HasPrefix(class, "stop-")
}

// deadlineResult is one configuration's exploration as its worker left it;
// a panic inside the world is its failure.
type deadlineResult struct {
	rep              deadlineReport
	passes, dispatch int
	failure          string
}

// deadlineRunConfigs explores every configuration side by side, workers at
// a time, and returns the results in configuration order.
func deadlineRunConfigs(t *testing.T, configs []deadlineConfig, full bool) []deadlineResult {
	maxStates, maxDepth, runs := 24, 80, 1
	if full {
		maxStates, maxDepth, runs = 60, 120, 3
	}
	results := make([]deadlineResult, len(configs))
	scheme := canaryScheme(t)
	lanes := make(chan struct{}, deadlineWorkers())
	var wg sync.WaitGroup
	for n := range configs {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			lanes <- struct{}{}
			defer func() { <-lanes }()
			w := newDeadlineWorld(t, configs[n], scheme)
			res := deadlineResult{rep: newDeadlineReport()}
			func() {
				defer func() {
					if r := recover(); r != nil {
						res.failure = fmt.Sprint(r)
					}
				}()
				w.probe(&res.rep, 4*maxDepth, full)
				w.explore(&res.rep, maxStates, maxDepth, full)
				w.randomRuns(&res.rep, 1, runs, 4*maxDepth, full)
			}()
			res.passes, res.dispatch = w.passes, w.dispatches
			results[n] = res
		}(n)
	}
	wg.Wait()
	return results
}

// deadlineOnly keeps the configurations OME_CANARY_DEADLINE_HUNT_ONLY names.
func deadlineOnly(configs []deadlineConfig) []deadlineConfig {
	only := os.Getenv(deadlineOnlyEnv)
	if only == "" {
		return configs
	}
	var kept []deadlineConfig
	for _, cfg := range configs {
		for _, part := range strings.Split(only, ",") {
			if part != "" && strings.Contains(cfg.name, part) {
				kept = append(kept, cfg)
				break
			}
		}
	}
	return kept
}

// deadlineExplore explores every configuration, probes every event at every
// moment, and reports each reading with the shortest path to it.
func deadlineExplore(t *testing.T, configs []deadlineConfig) {
	t.Helper()
	defer debug.SetGCPercent(debug.SetGCPercent(400))
	full := deadlineFullMode()
	configs = deadlineOnly(configs)
	started := time.Now()
	results := deadlineRunConfigs(t, configs, full)
	totals, configsWith := map[string]int{}, map[string]int{}
	type example struct {
		cfg     deadlineConfig
		finding deadlineFinding
	}
	examples := map[string][]example{}
	var states, passes, dispatches, runs, probes int
	for n, cfg := range configs {
		res := results[n]
		rep := res.rep
		if res.failure != "" {
			rep.counts["model-error"]++
			rep.findings["model-error"] = deadlineFinding{class: "model-error", message: res.failure, state: &deadlineState{isvc: deadlineISVC(cfg)}}
		}
		states, passes, dispatches, runs, probes = states+rep.states, passes+res.passes, dispatches+res.dispatch, runs+rep.runs, probes+rep.probes
		var parts []string
		for class, c := range rep.counts {
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d probes, depth %d, %d passes: %s", n+1, len(configs), cfg.name, rep.states, rep.probes, rep.depth, res.passes, strings.Join(parts, " "))
		for class, c := range rep.counts {
			totals[class] += c
		}
		for class, f := range rep.findings {
			configsWith[class]++
			if len(examples[class]) < 6 {
				examples[class] = append(examples[class], example{cfg: cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d probes, %d runs, %d controller passes, %d canary dispatches, %s", len(configs), states, probes, runs, passes, dispatches, time.Since(started).Round(time.Second))
	for _, class := range classes {
		known, isKnown := deadlineKnownClasses[class]
		if isKnown {
			t.Logf("%s: %d states across %d configurations: %s", class, totals[class], configsWith[class], known)
		} else {
			t.Logf("%s: %d states across %d configurations", class, totals[class], configsWith[class])
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg.name, ex.finding.message, deadlinePath(ex.finding.state), ex.finding.state)
		}
		if isKnown {
			continue
		}
		if deadlineFailingClasses[class] || !deadlineReportedClass(class) {
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg.name, examples[class][0].finding.message)
		}
	}
}

// The model probes serial starts, blocked capacity, pod loss and operator actions
// under both rollout strategies, using each instance's first service to date progress.
func TestCanaryCapacityDeadline_StepsOnAClockHoldOnlyForWantOfCapacity(t *testing.T) {
	deadlineExplore(t, deadlineConfigs(deadlineFullMode()))
}

// Four serial starts can take longer than the ready timeout in total.
func TestCanaryCapacityDeadline_AStepOfFourSerialStartsCompletesWhenEachStartLandsInsideTheReadyTimeout(t *testing.T) {
	w := newDeadlineWorld(t, deadlineConfigFor(deadlineShapes[0], deadlineGangs[0], v1beta1.UpdateStrategyRecreatePod, "four-timed", deadlineCaseTimeout, deadlineTimings[0]), canaryScheme(t))
	st := w.playTo("staging-1")
	opened := st.now
	st = w.playUntil(st, func(st *deadlineState) bool {
		state := w.unit(st).state
		return state == rollout.CanaryStateFailed || state == rollout.CanaryStateServing
	})
	if u := w.unit(st); u.state != rollout.CanaryStateServing || u.record.CurrentStep != 1 || len(st.stops) != 0 {
		t.Fatalf("the second step stopped before its four starts served: %s", w.describe(st))
	}
	if elapsed := st.now.Sub(opened); elapsed <= deadlineCaseTimeout {
		t.Fatalf("the four starts took %s, want longer than %s", elapsed, deadlineCaseTimeout)
	}
	end := w.playUntil(st, w.finished)
	if r := end.isvc.Status.Rollout; r == nil || r.LastRun == nil || r.LastRun.Outcome != v1beta1.RolloutRunCompleted || len(end.stops) != 0 {
		t.Fatalf("the rollout did not complete: %s", w.describe(end))
	}
	t.Logf("four starts served in %s with a %s ready timeout", st.now.Sub(opened), deadlineCaseTimeout)
}

// When the first decoder cannot start, the second step must still time out.
func TestCanaryCapacityDeadline_AStepWhoseStartCanGetNoCapacityStopsInsideOneReadyTimeout(t *testing.T) {
	w := newDeadlineWorld(t, deadlineConfigFor(deadlineShapes[0], deadlineGangs[0], v1beta1.UpdateStrategySurgeThenDrain, "four-timed", deadlineCaseTimeout, deadlineTimings[0]), canaryScheme(t))
	st := w.playTo("staging-1")
	st = w.apply(st, deadlineMove{kind: "nocapacity", member: 1})
	st = w.playUntil(st, func(st *deadlineState) bool { return w.unit(st).state == rollout.CanaryStateFailed })
	if len(st.stops) != 1 || !st.stops[0].fault {
		t.Fatalf("the stop must be recorded under the fault; got %+v", st.stops)
	}
	stop := st.stops[0]
	if late := stop.at.Sub(stop.anchor()); late > deadlineCaseTimeout+w.cfg.timing.lag+2*time.Second {
		t.Fatalf("the blocked step took %s to stop after its last progress", late)
	}
	if stop.at.Sub(stop.since) < deadlineCaseTimeout {
		t.Fatalf("the stop must not land before one ready timeout has passed since the wait began; got %s", stop.at.Sub(stop.since))
	}
	t.Logf("%s; path: %s", w.readStopMessage(stop), deadlinePath(st))
}

// An eight-pod gang first serves and immediately loses a pod. The group keeps
// the time it first served while the gang rebuilds and the next decoder starts.
func TestCanaryCapacityDeadline_AStepKeepsItsDeadlineWhenTheInstanceThatLastCameUpIsLost(t *testing.T) {
	w := newDeadlineWorld(t, deadlineConfigFor(deadlineShapes[0], [2]int32{8, 8}, v1beta1.UpdateStrategyRecreatePod, "four-timed", deadlineCaseTimeout, deadlineTimings[0]), canaryScheme(t))
	st := w.playTo("staging-1")
	hash := w.unit(st).record.CanaryRevisionHash
	st = w.playUntil(st, func(st *deadlineState) bool { return st.members[0].servingOn(hash) == 2 })
	lost := -1
	for idx, r := range st.members[0].rows {
		if r.kind == deadlineRowServing && r.rev == hash && (lost < 0 || r.readySince.After(st.members[0].rows[lost].readySince)) {
			lost = idx
		}
	}
	if lost < 0 || !st.members[1].newestAdmission(hash).Equal(st.now) {
		t.Fatalf("the picture is wrong: the engine's Instance must have just served and the decoder's second start just opened; got %s", w.describe(st))
	}
	st = w.apply(st, deadlineMove{kind: "podloss", member: 0, idx: lost})
	st = w.playUntil(st, func(st *deadlineState) bool {
		u := w.unit(st)
		return u.state == rollout.CanaryStateFailed || u.state == rollout.CanaryStateServing
	})
	if u := w.unit(st); u.state != rollout.CanaryStateServing || len(st.stops) != 0 {
		t.Fatalf("the step must serve once the repair and the decoder's second Instance come up, with no stop recorded; got %s, stops %+v", w.describe(st), st.stops)
	}
	end := w.playUntil(st, func(st *deadlineState) bool { return w.finished(st) })
	if r := end.isvc.Status.Rollout; r == nil || r.LastRun == nil || r.LastRun.Outcome != v1beta1.RolloutRunCompleted || len(end.stops) != 0 {
		t.Fatalf("the canary must complete with no stop on the way; got %s, stops %+v", w.describe(end), end.stops)
	}
	t.Logf("the step served with its lost Instance rebuilt and the canary completed; path: %s", deadlinePath(end))
}

// The step sets the replica counts, traffic shares and progress reported for a unit.

// A retargeted-then-rolled-back canary can leave stragglers on an
// INTERMEDIATE revision (A -> partial B -> retarget C -> rollback): the
// revert-complete phase must wait for every non-stable revision to drain,
// because the run closes on RolledBack and the plan gate then holds any
// remaining reverts with no run left to open.
func TestReconcileRollback_HoldsForIntermediateStragglers(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{},
		},
	}
	cs := &v1beta1.CanaryStatus{
		StableRevisionHash:     "aaaaaaaa",
		CanaryRevisionHash:     "cccccccc",
		RolledBackRevisionHash: "cccccccc",
	}
	in := ReconcileInputs{
		ISVC:      isvc,
		Component: v1beta1.EngineComponent,
		// Rejected revision C fully drained, but a straggler from the
		// partially-rolled intermediate B still serves.
		PerRevisionPods: map[string]int32{"aaaaaaaa": 2, "bbbbbbbb": 1, "cccccccc": 0},
	}
	res := reconcileRollback(in, cs)
	if !res.RolledBack || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("intermediate straggler must hold RollingBack, got phase %q",
			isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}

	// Straggler reverted: only the stable revision serves — now RolledBack.
	in.PerRevisionPods = map[string]int32{"aaaaaaaa": 3, "bbbbbbbb": 0, "cccccccc": 0}
	res = reconcileRollback(in, cs)
	if !res.RolledBack || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("stable-only pods must complete the rollback, got phase %q",
			isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
}

// A member's straggler holds the unit the way the primary's does: the
// rejected revision drained everywhere, but a decoder pod still exists on a
// revision that is not the decoder's stable one.
func TestReconcileRollback_HoldsForMemberStragglers(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{},
		},
	}
	cs := &v1beta1.CanaryStatus{
		StableRevisionHash:     "aaaaaaaa",
		CanaryRevisionHash:     "cccccccc",
		RolledBackRevisionHash: "cccccccc",
	}
	in := ReconcileInputs{
		ISVC:            isvc,
		Component:       v1beta1.EngineComponent,
		PerRevisionPods: map[string]int32{"aaaaaaaa": 3},
		GroupTotalPerRevisionPods: map[v1beta1.ComponentType]map[string]int32{
			v1beta1.EngineComponent:  {"aaaaaaaa": 3},
			v1beta1.DecoderComponent: {"dddddddd": 2, "eeeeeeee": 1},
		},
		GroupStableRevisionHashes: map[v1beta1.ComponentType]string{
			v1beta1.EngineComponent:  "aaaaaaaa",
			v1beta1.DecoderComponent: "dddddddd",
		},
	}
	res := reconcileRollback(in, cs)
	if !res.RolledBack || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("a member straggler must hold RollingBack, got phase %q",
			isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	if res.RequeueAfter == 0 && !res.Requeue {
		t.Fatalf("a held rollback must requeue, got %+v", res)
	}

	// The straggler is gone: every member has only its stable revision.
	in.GroupTotalPerRevisionPods[v1beta1.DecoderComponent] = map[string]int32{"dddddddd": 3}
	res = reconcileRollback(in, cs)
	if !res.RolledBack || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("stable-only members must complete the rollback, got phase %q",
			isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
}

// The final step requires ready capacity before releasing the stable instance.

// A step's traffic never moves onto capacity the step has not observed Ready
// on the pods of its own pass, and the release of the held stable instance
// is read the same way: the pass that moves traffic to 100% ends there, and
// a later pass writes the done sentinel only on canary capacity it has
// itself counted. A cutover whose canary capacity vanished between the two
// holds in the drain with the stable instance still held, until the capacity
// is back or the ready timeout stops it with the traffic returned to that
// instance.

// twoInstanceManualCanary is the manual two-step canary on a two-instance
// Component, brought to its first step with the split serving: one instance
// held on the stable revision, one serving the canary.
func twoInstanceManualCanary(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"old": 2})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	if res := mustReconcile(t, isvc, in); res.Partition != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("staging must hold one stable instance, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	if res := mustReconcile(t, isvc, in); phaseOf(isvc) != v1beta1.RolloutPhasePaused || res.Partition != 1 {
		t.Fatalf("the split must serve under the manual hold, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, latest: true},
		"old": {percent: 50},
	})
	return isvc, in
}

// expectHeldAtFinalStep asserts a pass that holds the final step without
// releasing the stable instance: the step index and the held partition are
// unchanged, no sentinel is written, and the pass asks to come back.
func expectHeldAtFinalStep(t *testing.T, isvc *v1beta1.InferenceService, res *Result, phase v1beta1.RolloutPhase) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 {
		t.Fatalf("the hold must keep the final step, not write the sentinel; got step %d (status %+v)", cs.CurrentStep, cs)
	}
	if !res.Active || res.Complete || res.Partition != 1 {
		t.Fatalf("the hold must keep the stable instance held at partition 1, got %+v", res)
	}
	if res.RequeueAfter == 0 && !res.Requeue {
		t.Fatalf("the hold must ask to come back, got %+v", res)
	}
	if phaseOf(isvc) != phase {
		t.Fatalf("phase %q, want %q", phaseOf(isvc), phase)
	}
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(2)}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 1 {
		t.Fatalf("the projected partition must keep the stable instance, got %v", fmtPartition(p))
	}
}

// Promote consumed while the canary's only serving pod is gone: the step
// holds on capacity, the split it inherited rests on the stable instance
// while no canary pod serves, and the canary resumes once capacity is back.
// The resume moves traffic to 100% on the capacity the pass counted and
// leaves the release to a later pass with its own count.
func TestReconcile_PromoteConsumedWhileTheOnlyCanaryPodIsGone(t *testing.T) {
	isvc, in := twoInstanceManualCanary(t)
	promoteToFinalStep(t, isvc, in)

	// The only canary pod is gone when the final step first runs: the step
	// holds on capacity with the weight it inherited, and the split rests
	// on the stable instance until a canary pod serves.
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePending)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.ObservedTrafficWeight != 50 || cs.CapacityWaitSince == nil {
		t.Fatalf("the hold keeps the recorded weight and records the capacity wait, got weight %d wait %v", cs.ObservedTrafficWeight, cs.CapacityWaitSince)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	// Capacity is back: the step's traffic moves onto it. The pass that
	// moved it does not also release the stable instance.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")
	if cs.CapacityWaitSince != nil {
		t.Fatalf("capacity back clears the wait, got %v", cs.CapacityWaitSince)
	}

	// The next pass counts the capacity again and releases.
	in.Now = in.Now.Add(time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// The released instance rolls: the cutover is complete.
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// The cutover re-reads canary capacity before releasing the stable instance
// and holds when the pods are gone: the pass that moves traffic to 100% on a
// count the pod loss had not reached yet writes no sentinel, and the pass
// that finds the canary pod gone holds the drain with the stable instance
// still held until the capacity is back.
func TestReconcile_CutoverReReadsCapacityBeforeReleasingTheStableInstance(t *testing.T) {
	isvc, in := twoInstanceManualCanary(t)
	promoteToFinalStep(t, isvc, in)

	// The pass still counts the canary pod: traffic moves to 100%, the
	// stable instance stays held, no sentinel.
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// The pod is gone before the release: the cutover holds on capacity.
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CapacityWaitSince == nil {
		t.Fatal("the hold records the capacity wait")
	}
	waitSince := cs.CapacityWaitSince.Time

	// The wait keeps its anchor: a later pass of the hold neither re-stamps
	// it nor stops before the ready timeout has run from it.
	in.Now = in.Now.Add(in.DefaultReadyTimeout / 2)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	if cs.Failed != nil || !cs.CapacityWaitSince.Time.Equal(waitSince) {
		t.Fatalf("a drain's capacity wait keeps its anchor inside the timeout, got failed=%+v wait=%v", cs.Failed, cs.CapacityWaitSince)
	}

	// Capacity is back: the release reads it and the canary finishes.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	if cs.CapacityWaitSince != nil {
		t.Fatalf("the release clears the capacity wait, got %v", cs.CapacityWaitSince)
	}
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// heldFinalStep is the final step held on capacity after its traffic write
// landed: the two-instance manual canary promoted to the final step, 100%
// traffic moved onto the one canary instance, and that instance's only pod
// gone before the release. The stable instance is still held under it.
func heldFinalStep(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc, in := twoInstanceManualCanary(t)
	promoteToFinalStep(t, isvc, in)
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.CapacityWaitSince == nil {
		t.Fatal("the hold records the capacity wait")
	}
	return isvc, in
}

// A held final step whose capacity has not returned is left by the
// operator's rollback like any live step: the request is taken from the hold, the
// stable instance it returns to was never released, and the traffic goes
// back onto it while the rejected revision drains.
func TestReconcile_HeldFinalStepRollsBackOnRequest(t *testing.T) {
	isvc, in := heldFinalStep(t)

	// Inside the ready timeout the capacity has not come back: the hold
	// stands with the stable instance still held.
	in.Now = in.Now.Add(in.DefaultReadyTimeout / 2)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil {
		t.Fatalf("the hold does not stop, got %+v", cs.Failed)
	}

	// A replacement pod on the rejected revision is still coming up, which
	// the group view counts ready or not, so the revert drains first.
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent: {"new": 1, "old": 1},
	}
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	in.Now = in.Now.Add(time.Second)
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || cs.RolledBackRevisionHash != "new" || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the rollback must leave the hold and drain the rejected revision, got res=%+v phase=%q status=%+v", res, phaseOf(isvc), cs)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")

	// The rejected pod is gone: the revert is complete.
	in.GroupTotalPerRevisionPods[v1beta1.EngineComponent] = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	res = mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("the revert completes once nothing runs the rejected revision, got res=%+v phase=%q", res, phaseOf(isvc))
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
}

// A held final step is left by a new push like any live step: the unit
// starts again at step 0 toward the new target, keeps the pre-canary stable
// identity, and the split it owned returns to the stable revision.
func TestReconcile_HeldFinalStepStartsAgainOnANewPush(t *testing.T) {
	isvc, in := heldFinalStep(t)
	in.CanaryRevisionHash, in.TargetID = "newer", "t2"
	in.Now = in.Now.Add(time.Second)
	res := mustReconcile(t, isvc, in)
	expectUnitState(t, isvc, 2, rollout.CanaryStateStaging, "after the push")
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.CanaryRevisionHash != "newer" || cs.StableRevisionHash != "old" || cs.TargetID != "t2" {
		t.Fatalf("the fresh start runs the canary over toward the new target, got %+v", cs)
	}
	if !res.Active || res.Partition != 1 {
		t.Fatalf("the first step stages against the held stable instance, got %+v", res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
}

// The crash rules read the held final step like any live step: a canary pod
// that keeps dying stops the canary at the final step with the traffic back
// on the stable revision and the stable instance still held, and the stop
// keeps its exits: a rollback request, a new push, and a resume.
func TestReconcile_HeldFinalStepStopsOnACrashLoop(t *testing.T) {
	stopped := func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
		t.Helper()
		isvc, in := heldFinalStep(t)
		rec := record.NewFakeRecorder(8)
		in.Recorder = rec
		in.Crash = &CanaryCrash{Component: v1beta1.EngineComponent, PodName: "svc-engine-1", Detail: "container ome-container CrashLoopBackOff (exit 1)"}
		in.Now = in.Now.Add(time.Minute)
		res := mustReconcile(t, isvc, in)
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 {
			t.Fatalf("a crash loop stops the held final step, got phase=%q status=%+v", phaseOf(isvc), cs)
		}
		if !res.Active || res.Partition != in.DesiredReplicas || res.RequeueAfter != failedRequeue {
			t.Fatalf("the stop holds every Instance where it stands at a stopped canary's cadence, got %+v", res)
		}
		expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
		select {
		case ev := <-rec.Events:
			if !strings.Contains(ev, EventReasonCanaryPodCrashed) {
				t.Fatalf("the stop names the pod that keeps dying, got %q", ev)
			}
		default:
			t.Fatal("the stop must be announced")
		}
		in.Crash, in.Recorder = nil, nil
		return isvc, in
	}

	expectStopKeepsItsExits(t, stopped)
}

// expectStopKeepsItsExits runs the exits every stop at the final step keeps,
// each against a fresh stop from stopped: the stop holds with the stable
// instance, a rollback request ends it, a new push starts it again, a resume
// re-enters the steps at the final step the stop interrupted.
func expectStopKeepsItsExits(t *testing.T, stopped func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)) {
	t.Helper()
	t.Run("the stop holds with the stable instance", func(t *testing.T) {
		isvc, in := stopped(t)
		in.Now = in.Now.Add(time.Hour)
		res := mustReconcile(t, isvc, in)
		expectUnitState(t, isvc, 2, rollout.CanaryStateFailed, "an hour into the stop")
		if !res.Active || res.RequeueAfter != failedRequeue {
			t.Fatalf("the stop holds at its cadence, got %+v", res)
		}
		ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(2)}
		if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 2 {
			t.Fatalf("the stop holds every Instance where it stands (partition 2), got %v", fmtPartition(p))
		}
		expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
	})
	t.Run("a rollback request ends the stop", func(t *testing.T) {
		isvc, in := stopped(t)
		annotate(isvc, constants.RolloutRollbackAnnotation, "true")
		res := mustReconcile(t, isvc, in)
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if !res.RolledBack || cs.RolledBackRevisionHash != "new" || cs.Failed != nil {
			t.Fatalf("the rollback must end the stop and reject the canary revision, got res=%+v status=%+v", res, cs)
		}
		expectUnitState(t, isvc, 2, rollout.CanaryStateRolledBack, "after the rollback")
		expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
	})
	t.Run("a new push starts the canary again", func(t *testing.T) {
		isvc, in := stopped(t)
		in.CanaryRevisionHash, in.TargetID = "newer", "t2"
		mustReconcile(t, isvc, in)
		expectUnitState(t, isvc, 2, rollout.CanaryStateStaging, "after the push")
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if cs.CurrentStep != 0 || cs.CanaryRevisionHash != "newer" || cs.Failed != nil {
			t.Fatalf("the push starts the canary again at step 0, got %+v", cs)
		}
	})
	t.Run("a resume re-enters the steps at the final step", func(t *testing.T) {
		isvc, in := stopped(t)
		annotate(isvc, constants.RolloutResumeAnnotation, "new")
		res := mustReconcile(t, isvc, in)
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutResumeAnnotation || cs.CurrentStep != 1 || cs.Failed != nil {
			t.Fatalf("the resume continues at the final step the stop interrupted and is handed back, got res=%+v status=%+v", res, cs)
		}
		expectUnitState(t, isvc, 2, rollout.CanaryStateStaging, "after the resume")
	})
}

// The held final step is bounded by the ready timeout, measured from the
// capacity wait as the pre-shift wait is: once the canary capacity has not
// returned within it, the canary stops at Failed at the final step and the
// traffic goes back to the still-held stable instance.
func TestReconcile_HeldFinalStepTimesOutIntoAStop(t *testing.T) {
	isvc, in := twoInstanceManualCanary(t)
	promoteToFinalStep(t, isvc, in)
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	shifted := in.Now

	// The pod is gone ten minutes into the drain: the wait starts there.
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = shifted.Add(10 * time.Minute)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	waitSince := cs.CapacityWaitSince.Time

	// The timeout runs from the wait, not from the shift.
	in.Now = shifted.Add(in.DefaultReadyTimeout + time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	if cs.Failed != nil {
		t.Fatalf("the timeout is measured from the capacity wait, got %+v", cs.Failed)
	}
	in.Now = waitSince.Add(in.DefaultReadyTimeout)
	res := mustReconcile(t, isvc, in)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || !cs.Failed.Time.Time.Equal(in.Now) || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 {
		t.Fatalf("the hold must stop at the final step on the ready timeout, got phase=%q status=%+v", phaseOf(isvc), cs)
	}
	if !res.Active || res.Partition != in.DesiredReplicas || res.RequeueAfter != failedRequeue {
		t.Fatalf("the stop holds every Instance where it stands at a stopped canary's cadence, got %+v", res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")

	// The stop is not re-evaluated: capacity returning does not release it.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Minute)
	res = mustReconcile(t, isvc, in)
	expectUnitState(t, isvc, 2, rollout.CanaryStateFailed, "after the capacity returned")
	if !res.Active || res.RequeueAfter != failedRequeue || cs.CurrentStep != 1 {
		t.Fatalf("a stop is not re-evaluated, got res=%+v status=%+v", res, cs)
	}
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(2)}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 2 {
		t.Fatalf("the stop holds every Instance where it stands (partition 2), got %v", fmtPartition(p))
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
}

// Capacity back before the ready timeout releases as at any other time: the
// pass counts it, writes the sentinel and clears the wait.
func TestReconcile_HeldFinalStepReleasesWhenCapacityReturnsBeforeTheTimeout(t *testing.T) {
	isvc, in := heldFinalStep(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = cs.CapacityWaitSince.Time.Add(in.DefaultReadyTimeout - time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	if cs.Failed != nil || cs.CapacityWaitSince != nil {
		t.Fatalf("the release clears the wait and stops nothing, got failed=%+v wait=%v", cs.Failed, cs.CapacityWaitSince)
	}
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// The timeout stop at the final step keeps the exits every stop has.
func TestReconcile_HeldFinalStepTimeoutStopKeepsItsExits(t *testing.T) {
	expectStopKeepsItsExits(t, func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
		t.Helper()
		isvc, in := heldFinalStep(t)
		in.Now = in.Now.Add(in.DefaultReadyTimeout + time.Second)
		mustReconcile(t, isvc, in)
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || cs.CurrentStep != 1 {
			t.Fatalf("the hold must have stopped on the ready timeout, got %+v", cs)
		}
		expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
		return isvc, in
	})
}

// With no ready timeout configured anywhere the held final step waits as
// the pre-shift wait does: untimed, released by the capacity when it returns.
func TestReconcile_HeldFinalStepIsUntimedWithoutAReadyTimeout(t *testing.T) {
	isvc, in := twoInstanceManualCanary(t)
	in.DefaultReadyTimeout = 0
	promoteToFinalStep(t, isvc, in)
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	in.Now = in.Now.Add(24 * time.Hour)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil || cs.CapacityWaitSince == nil {
		t.Fatalf("an unconfigured timeout never stops the wait, got %+v", cs)
	}
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A second promote at the held final step changes nothing: an ungated final
// step has no gate left to open, so the promote is neither consumed nor
// recorded and stays live, and the release that reads the capacity back
// records it and hands it back.
func TestReconcile_SecondPromoteAtTheHeldFinalStepWaitsWithIt(t *testing.T) {
	isvc, in := heldFinalStep(t)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	in.Now = in.Now.Add(time.Second)
	res := mustReconcile(t, isvc, in)
	expectHeldAtFinalStep(t, isvc, res, v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if len(res.Consume) != 0 || cs.PromotedThrough != "" {
		t.Fatalf("a promote at the held final step stays live and unrecorded, got consume=%v record=%q", res.Consume, cs.PromotedThrough)
	}

	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	res = mustReconcile(t, isvc, in)
	expectReleased(t, isvc, res, 2)
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation || cs.PromotedThrough != "new" {
		t.Fatalf("the release records the live promote and hands it back, got consume=%v record=%q", res.Consume, cs.PromotedThrough)
	}
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
	if cs.PromotedThrough != "" {
		t.Fatalf("the done sentinel clears the record once the annotation is gone, got %q", cs.PromotedThrough)
	}
}

// heldFinalGate is a manual gate on the final step holding for the
// operator with 100% traffic moved and the canary's only pod gone under it:
// the two-instance canary with a manual hold on both steps, promoted once.
func heldFinalGate(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, map[string]int32{"old": 2})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // stages one instance
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	mustReconcile(t, isvc, in) // the split serves under the manual hold
	promoteToFinalStep(t, isvc, in)

	// 100% moves; the final gate holds the drain for the operator.
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePaused)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// The canary pod is gone under the held gate.
	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePaused)
	return isvc, in
}

// A manual gate on the final step opens onto counted capacity only: with
// the canary pod gone, the promote that opens the gate holds the release
// with the stable instance still held, and stays live until the release
// reads the capacity back and records it.
func TestReconcile_PromoteOpensAHeldFinalGateOnlyOntoCountedCapacity(t *testing.T) {
	isvc, in := heldFinalGate(t)

	// The promote opens the gate; the release still waits for the capacity
	// and the promote stays live for it.
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	in.Now = in.Now.Add(time.Second)
	res := mustReconcile(t, isvc, in)
	expectHeldAtFinalStep(t, isvc, res, v1beta1.RolloutPhasePromoting)
	if len(res.Consume) != 0 {
		t.Fatalf("the promote stays live until the release, got consume %v", res.Consume)
	}
	in.Now = in.Now.Add(in.DefaultReadyTimeout / 2)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil {
		t.Fatalf("the wait inside the ready timeout is not a stop, got %+v", cs.Failed)
	}

	// Capacity is back: the release reads it and records the promote.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	res = mustReconcile(t, isvc, in)
	expectReleased(t, isvc, res, 2)
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation || cs.PromotedThrough != "new" {
		t.Fatalf("the release records the promote and hands it back, got consume=%v record=%q", res.Consume, cs.PromotedThrough)
	}
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A held final gate is bounded the same way: the capacity wait under a gate
// still holding for the operator runs the ready timeout, and the stop
// returns the traffic to the held stable instance.
func TestReconcile_HeldFinalGateTimesOutIntoAStop(t *testing.T) {
	isvc, in := heldFinalGate(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	in.Now = cs.CapacityWaitSince.Time.Add(in.DefaultReadyTimeout)
	res := mustReconcile(t, isvc, in)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 {
		t.Fatalf("the held gate must stop on the ready timeout of its capacity wait, got phase=%q status=%+v", phaseOf(isvc), cs)
	}
	if !res.Active || res.Partition != in.DesiredReplicas || res.RequeueAfter != failedRequeue {
		t.Fatalf("the stop holds every Instance where it stands at a stopped canary's cadence, got %+v", res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
}

// twoInstanceTimedCanaryAtFinalStep brings a timed two-step canary on a
// two-instance Component through its soak to the final step, entered and
// staging with its capacity already up; finalPause gates the final step.
func twoInstanceTimedCanaryAtFinalStep(t *testing.T, finalPause *v1beta1.RolloutPause) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	soak := &metav1.Duration{Duration: 20 * time.Second}
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: soak}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: finalPause},
	}
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 1})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	in.Now = time.Unix(100000, 0)
	mustReconcile(t, isvc, in) // the split serves at 50% and soaks
	in.Now = in.Now.Add(25 * time.Second)
	if res := mustReconcile(t, isvc, in); !res.Stepped || rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CurrentStep != 1 {
		t.Fatalf("the soaked step must advance on its own, got %+v", res)
	}
	return isvc, in
}

// The timed canary's final step follows the same rule: the pass that
// moves traffic to 100% ends there, the release reads the capacity on a
// later pass, and a canary pod gone in between holds the release with the
// stable instance until the pod serves again.
func TestReconcile_TimedCanaryFinalStepReleasesOnItsOwnCount(t *testing.T) {
	isvc, in := twoInstanceTimedCanaryAtFinalStep(t, nil)
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	in.Now = in.Now.Add(in.DefaultReadyTimeout / 2)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil || cs.CapacityWaitSince == nil {
		t.Fatalf("the hold records its wait and does not stop inside the timeout, got %+v", cs)
	}

	// The pod serves again. The ungated final step has no soak to measure
	// from the restart, so the release reads the capacity at once.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.CanaryRestartedAt = in.Now
	in.Now = in.Now.Add(time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A timed gate on the final step opens onto counted capacity only: the soak
// that elapses while the canary pod is gone opens the gate, the release
// waits for the capacity, and the pod that comes back soaks a full window
// again before the release reads it.
func TestReconcile_TimedFinalGateReleasesOnlyOntoCountedCapacity(t *testing.T) {
	isvc, in := twoInstanceTimedCanaryAtFinalStep(t, &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 20 * time.Second}})
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePaused) // 100% moves, the gate soaks
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	in.PerRevisionPods = map[string]int32{"old": 1}
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePaused) // the gate holds first
	in.Now = in.Now.Add(30 * time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePromoting) // the gate opened, the release waits
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil {
		t.Fatalf("the wait does not stop, got %+v", cs.Failed)
	}

	// The pod serves again: the soak measures from its restart before the
	// gate opens again, and the release then reads the capacity.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.CanaryRestartedAt = in.Now
	in.Now = in.Now.Add(time.Second)
	expectHeldAtFinalStep(t, isvc, mustReconcile(t, isvc, in), v1beta1.RolloutPhasePaused)
	in.Now = in.Now.Add(25 * time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	in.PerRevisionPods = map[string]int32{"new": 2}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A rollback can return every instance while the final step is still running.

// A manual canary of the engine in a prefill/decode unit of 8 engines and 8
// decoders walks a four-step ladder with a manual gate at every step but
// the cutover. With no scale-down delay the final step shifts 100% on one
// pass and the next pass sets the done sentinel, which releases the last
// stable engine to roll. The operator who asks for a rollback at that
// moment sees the unit Promoting with every engine but one on the new
// version: the cutover has not landed, so the rollback is honored. Every
// engine returns to the stable revision, the rejected revision is recorded
// and the unit holds RolledBack, whether the released engine restarts in
// place or still serves, and whether or not a canary pod was killed once
// and restarted on the way.

// cutoverUnit is the unit of the story: the engine is pushed from "old" to
// "new" and the decoder is a member on its stable revision throughout.
type cutoverUnit struct {
	isvc *v1beta1.InferenceService
	in   ReconcileInputs
	rec  *record.FakeRecorder
}

func newCutoverUnit(t *testing.T) *cutoverUnit {
	t.Helper()
	isvc := canaryISVC(fourStepManual(), nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	)
	u := &cutoverUnit{isvc: isvc, in: baseInputs(isvc, nil), rec: record.NewFakeRecorder(64)}
	u.in.Recorder = u.rec
	u.in.TargetID = "t1"
	u.in.DesiredReplicas = 8
	u.in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {CanaryRevisionHash: "decold", StableRevisionHash: "decold", ReadyCanaryCapacity: 8, DesiredReplicas: 8},
	}
	u.in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "decold"}
	u.engines(map[string]int32{"old": 8}, nil)
	return u
}

// engines sets the engine's ready pods per revision and, in the group
// view, every engine pod per revision, ready or not; nil total means every
// engine pod is ready.
func (u *cutoverUnit) engines(ready, total map[string]int32) {
	if total == nil {
		total = ready
	}
	u.in.PerRevisionPods = ready
	u.in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent:  ready,
		v1beta1.DecoderComponent: {"decold": 8},
	}
	u.in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent:  total,
		v1beta1.DecoderComponent: {"decold": 8},
	}
}

func (u *cutoverUnit) pass(t *testing.T) *Result {
	t.Helper()
	return mustReconcile(t, u.isvc, u.in)
}

// promote opens the step's manual gate the way the controller applies the
// verb: the pass takes it and the controller removes it after the flush.
func (u *cutoverUnit) promote(t *testing.T) {
	t.Helper()
	annotate(u.isvc, constants.RolloutPromoteAnnotation, "new")
	u.pass(t)
	delete(u.isvc.Annotations, constants.RolloutPromoteAnnotation)
}

// recordString renders the fields of a record a failure message needs
// without formatting its nil time pointers.
func recordString(cs *v1beta1.CanaryStatus) string {
	if cs == nil {
		return "<nil>"
	}
	failed := ""
	if cs.Failed != nil {
		failed = string(cs.Failed.Reason)
	}
	return fmt.Sprintf("{step=%d canary=%s stable=%s rolledBack=%s weight=%d failed=%q}",
		cs.CurrentStep, cs.CanaryRevisionHash, cs.StableRevisionHash, cs.RolledBackRevisionHash, cs.ObservedTrafficWeight, failed)
}

func (u *cutoverUnit) record() *v1beta1.CanaryStatus {
	return rollout.CanaryStatusFor(&u.isvc.Status, v1beta1.EngineComponent)
}

func (u *cutoverUnit) state() rollout.CanaryState {
	return rollout.StateOf(u.record(), phaseOf(u.isvc), len(fourStepManual()))
}

// projectedPartition is the partition the controller projects onto the
// engine's replica from the record as it stands.
func (u *cutoverUnit) projectedPartition(t *testing.T) int32 {
	t.Helper()
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(8)}
	p := StepPartition(u.isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext))
	if p == nil {
		t.Fatal("the engine is a member of the canary group, so a partition is projected")
	}
	return *p
}

// expectServing asserts the step's split serves under its manual gate.
func (u *cutoverUnit) expectServing(t *testing.T, step int32, weight int32) {
	t.Helper()
	if u.state() != rollout.CanaryStateServing || u.record().CurrentStep != step || u.record().ObservedTrafficWeight != weight {
		t.Fatalf("step %d must serve %d%% under its gate, got state=%s record=%s", step, weight, u.state(), recordString(u.record()))
	}
}

// walkToTheCutover drives the ladder through its three manual gates and
// the 100% shift onto seven Ready engines, to the pass that sets the done
// sentinel: the unit is Promoting at partition 0 with the eighth engine
// released to roll, and the cutover has not landed.
func walkToTheCutover(t *testing.T) *cutoverUnit {
	t.Helper()
	u := newCutoverUnit(t)
	for i, stage := range []struct {
		newReady int32
		weight   int32
	}{{1, 10}, {3, 30}, {5, 60}} {
		u.engines(map[string]int32{"new": stage.newReady, "old": 8 - stage.newReady}, nil)
		u.pass(t)
		u.expectServing(t, int32(i), stage.weight)
		u.promote(t)
	}
	// The final step stages all but the held engine: seven Ready on the
	// canary revision and the eighth still serving the stable one. The pass
	// that finds them shifts 100% and opens the drain.
	u.engines(map[string]int32{"new": 7, "old": 1}, nil)
	res := u.pass(t)
	if u.state() != rollout.CanaryStateDraining || phaseOf(u.isvc) != v1beta1.RolloutPhasePromoting || res.Partition != 1 {
		t.Fatalf("the final step must shift 100%% and hold the last stable engine, got state=%s phase=%s res=%+v", u.state(), phaseOf(u.isvc), res)
	}
	expectSoleTarget(t, u.isvc, v1beta1.EngineComponent, "new")
	// No scale-down delay: the next pass sets the sentinel and releases the
	// held engine, which starts rolling. Nothing has landed yet.
	res = u.pass(t)
	cs := u.record()
	if int(cs.CurrentStep) != len(fourStepManual()) || phaseOf(u.isvc) != v1beta1.RolloutPhasePromoting || !res.Active || res.Complete {
		t.Fatalf("the sentinel must be set with the unit still Promoting, got record=%s phase=%s res=%+v", recordString(cs), phaseOf(u.isvc), res)
	}
	if u.projectedPartition(t) != 0 {
		t.Fatalf("the sentinel releases the held engine at partition 0, got %d", u.projectedPartition(t))
	}
	if cs.StableRevisionHash != "old" {
		t.Fatalf("the pre-canary identity is kept until the cutover lands, got %q", cs.StableRevisionHash)
	}
	eventsFrom(u.rec)
	return u
}

// requestRollback is the operator's rollback at the cutover: the request
// is read on the next pass.
func (u *cutoverUnit) requestRollback(t *testing.T) *Result {
	t.Helper()
	annotate(u.isvc, constants.RolloutRollbackAnnotation, "true")
	return u.pass(t)
}

// expectRevertStarted asserts the pass that takes the rollback at the
// cutover: the rejected revision is recorded on the record and its alias,
// the unit reads RollingBack, the controller is told to point every
// replica at its stable revision at partition 0, the record keeps the
// sentinel, and the request is left in place behind the recorded rejection.
// It returns the events the pass recorded.
func (u *cutoverUnit) expectRevertStarted(t *testing.T, res *Result) []string {
	t.Helper()
	cs := u.record()
	if cs.RolledBackRevisionHash != "new" || u.isvc.Status.Canary == nil || u.isvc.Status.Canary.RolledBackRevisionHash != "new" {
		t.Fatalf("the rollback at the cutover must record the rejected revision, got record=%s alias=%s", recordString(cs), recordString(u.isvc.Status.Canary))
	}
	if u.state() != rollout.CanaryStateRollingBack || phaseOf(u.isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the unit must read RollingBack, got state=%s phase=%s", u.state(), phaseOf(u.isvc))
	}
	if !res.Active || !res.RolledBack || res.Partition != 0 {
		t.Fatalf("the pass must signal the revert at partition 0, got %+v", res)
	}
	if res.RequeueAfter == 0 && !res.Requeue {
		t.Fatalf("a revert in flight must ask to come back, got %+v", res)
	}
	if int(cs.CurrentStep) != len(fourStepManual()) {
		t.Fatalf("the record keeps the sentinel beside the rejection, got step %d", cs.CurrentStep)
	}
	if len(res.Consume) != 0 || u.isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
		t.Fatalf("the recorded rejection keeps the request inert; it is not removed by the pass, got consume=%v annotations=%v", res.Consume, u.isvc.Annotations)
	}
	if u.projectedPartition(t) != 0 {
		t.Fatalf("a revert projects partition 0, got %d", u.projectedPartition(t))
	}
	if cs.Failed != nil {
		t.Fatalf("the operator's rollback is not a park, got %s", cs.Failed.Reason)
	}
	events := eventsFrom(u.rec)
	if hasEvent(events, EventReasonCanaryRollbackIgnored) {
		t.Fatalf("a rollback before the cutover lands is not ignored, got %v", events)
	}
	return events
}

// emptyStableWarnings is the subset of events that warn of a rollback
// toward a stable revision no pod runs.
func emptyStableWarnings(events []string) []string {
	var out []string
	for _, e := range events {
		if strings.Contains(e, EventReasonCanaryStableRevisionEmpty) {
			out = append(out, e)
		}
	}
	return out
}

// revertEngines returns the engines to the stable revision one at a time,
// as an in-place revert under maxUnavailable 1 does, and asserts the unit
// stays RollingBack with traffic on the stable revision until the last one
// is back, then reads RolledBack and records the stable revision as the one
// that owns the engine's traffic.
func (u *cutoverUnit) revertEngines(t *testing.T) {
	t.Helper()
	for back := int32(1); back < 8; back++ {
		u.engines(map[string]int32{"new": 8 - back, "old": back}, nil)
		res := u.pass(t)
		if u.state() != rollout.CanaryStateRollingBack || !res.RolledBack {
			t.Fatalf("%d of 8 engines back: the revert is still in flight, got state=%s res=%+v", back, u.state(), res)
		}
		expectSoleTarget(t, u.isvc, v1beta1.EngineComponent, "old")
	}
	u.engines(map[string]int32{"old": 8}, nil)
	res := u.pass(t)
	if u.state() != rollout.CanaryStateRolledBack || phaseOf(u.isvc) != v1beta1.RolloutPhaseRolledBack || !res.RolledBack || !res.Active {
		t.Fatalf("every engine back on the stable revision must read RolledBack, got state=%s phase=%s res=%+v", u.state(), phaseOf(u.isvc), res)
	}
	if got := query.RevisionFromName(u.isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision).Hash(); got != "old" {
		t.Fatalf("the completed revert records the stable revision as rolled out, got %q", got)
	}
	expectSoleTarget(t, u.isvc, v1beta1.EngineComponent, "old")
	expectSoleTarget(t, u.isvc, v1beta1.DecoderComponent, "decold")
	if u.record().RolledBackRevisionHash != "new" || u.isvc.Status.Canary.RolledBackRevisionHash != "new" {
		t.Fatalf("the hold keeps the rejected revision on record, got %s", recordString(u.record()))
	}
	// The hold stands on later passes, and once the run that presented
	// the rejected revision has closed.
	u.in.RunActive = false
	if res := u.pass(t); u.state() != rollout.CanaryStateRolledBack || !res.RolledBack {
		t.Fatalf("the settled hold stands without a run, got state=%s res=%+v", u.state(), res)
	}
}

func TestReconcile_ManualRollbackAtTheCutoverReturnsEveryEngine(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ready and total are the engine's pods at the moment of the
		// request: ready per revision, and every pod per revision.
		ready, total map[string]int32
		// restartedOnce: a canary pod was killed once after it was Ready and
		// the kubelet brought it back before the request.
		restartedOnce bool
		// stableServes: a stable engine serves when the request lands, so
		// the traffic moves onto it on the same pass.
		stableServes bool
		// warns: no pod of the stable revision exists, so the rollback warns
		// that it rebuilds the engines onto a revision none of them runs.
		warns bool
	}{
		{name: "the released engine restarts in place, its pod already on the canary revision", ready: map[string]int32{"new": 7}, total: map[string]int32{"new": 8}, warns: true},
		{name: "the released engine restarts in place, its pod still on the stable revision", ready: map[string]int32{"new": 7}, total: map[string]int32{"new": 7, "old": 1}},
		{name: "the held engine still serves at the sentinel", ready: map[string]int32{"new": 7, "old": 1}, stableServes: true},
		{name: "a canary pod was killed once and restarted on the way", ready: map[string]int32{"new": 7}, total: map[string]int32{"new": 8}, restartedOnce: true, warns: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := walkToTheCutover(t)
			if tc.restartedOnce {
				u.in.CanaryRestartedAt = u.in.Now
				u.in.Now = u.in.Now.Add(time.Minute)
			}
			u.engines(tc.ready, tc.total)
			u.pass(t) // the sentinel is re-read on the pods as they stand
			if phaseOf(u.isvc) != v1beta1.RolloutPhasePromoting {
				t.Fatalf("the cutover has not landed, got %s", phaseOf(u.isvc))
			}
			eventsFrom(u.rec)
			res := u.requestRollback(t)
			events := u.expectRevertStarted(t, res)
			if tc.stableServes {
				expectSoleTarget(t, u.isvc, v1beta1.EngineComponent, "old")
			} else {
				// No stable engine serves yet: the traffic stays where it
				// can be carried until the revert brings one back.
				expectSoleTarget(t, u.isvc, v1beta1.EngineComponent, "new")
			}
			if got := emptyStableWarnings(events); (len(got) == 1) != tc.warns {
				t.Fatalf("warn=%v about an empty stable revision, got %v", tc.warns, got)
			}

			// A pause during the revert keeps the rollback signal, so the
			// controller neither arms nor clears the replica's revert.
			annotate(u.isvc, constants.PausedRolloutAnnotation, "true")
			if res := u.pass(t); !res.Active || !res.RolledBack || u.state() != rollout.CanaryStateRollingBack {
				t.Fatalf("a paused revert keeps its signal, got state=%s res=%+v", u.state(), res)
			}
			delete(u.isvc.Annotations, constants.PausedRolloutAnnotation)

			u.revertEngines(t)
		})
	}
}

// A re-shown request after the revert began changes nothing: the recorded
// rejection is the record that the request was applied.
func TestReconcile_RollbackAtTheCutoverIsAppliedOnce(t *testing.T) {
	u := walkToTheCutover(t)
	u.engines(map[string]int32{"new": 7}, map[string]int32{"new": 8})
	u.pass(t)
	eventsFrom(u.rec)
	if got := emptyStableWarnings(u.expectRevertStarted(t, u.requestRollback(t))); len(got) != 1 {
		t.Fatalf("the request toward an empty stable revision warns once, got %v", got)
	}
	for pass := 0; pass < 3; pass++ {
		res := u.pass(t)
		if u.state() != rollout.CanaryStateRollingBack || !res.RolledBack || len(res.Consume) != 0 {
			t.Fatalf("pass %d: the re-shown request is inert behind the recorded rejection, got state=%s res=%+v", pass, u.state(), res)
		}
		if got := emptyTargetEvents(u.rec); len(got) != 0 {
			t.Fatalf("pass %d: the warning is recorded once, at the request, got %v", pass, got)
		}
	}
}

// Once the cutover has landed the unit reads Stable with its stable
// identity dropped: there is no revision to return to, and the request is
// removed with the warning that says so.
func TestReconcile_RollbackAfterTheCutoverLandedIsRefused(t *testing.T) {
	u := walkToTheCutover(t)
	u.engines(map[string]int32{"new": 8}, nil)
	if res := u.pass(t); !res.Complete || phaseOf(u.isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("every engine on the canary revision lands the cutover, got phase=%s res=%+v", phaseOf(u.isvc), res)
	}
	eventsFrom(u.rec)
	res := u.requestRollback(t)
	if res.RolledBack || u.record().RolledBackRevisionHash != "" || phaseOf(u.isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("a landed cutover has no canary to roll back, got record=%s res=%+v", recordString(u.record()), res)
	}
	if want := []string{constants.RolloutRollbackAnnotation}; fmt.Sprint(res.Consume) != fmt.Sprint(want) {
		t.Fatalf("the request is removed, got consume=%v", res.Consume)
	}
	if events := eventsFrom(u.rec); !hasEvent(events, EventReasonCanaryRollbackIgnored) {
		t.Fatalf("the refusal is said out loud, got %v", events)
	}
}

// The final step moves traffic before releasing the last stable instance.

// The final step keeps the last stable instance serving until the traffic
// shift lands and the drain window elapses: the stable revision carries the
// previous step's weight until the 100% write, so its capacity cannot go
// before the write, and the drain window is the wait between that write and
// the scale-down. The step stages every other instance, shifts onto the
// canary capacity that is Ready, the done sentinel releases the hold, and the
// unit reads Stable only once the released instance has rolled.
func TestReconcile_FinalStepHoldsTheLastStableInstanceThroughTheDrain(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), i32(60)))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // step 0 serves its split, manual hold
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in) // promoted to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)

	// The final step's partition keeps one instance on stable while the
	// stable revision still carries traffic.
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(4)}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 1 {
		t.Fatalf("final step must hold the last stable instance (partition 1) before traffic moves, got %v", fmtPartition(p))
	}

	// Three canary instances Ready is all the hold allows; that is the
	// step's capacity, and the 100% write moves onto it.
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	res := mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Complete {
		t.Fatalf("100%% traffic must move onto the Ready canary capacity, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")
	if res.Partition != 1 {
		t.Fatalf("the stable instance stays held through the drain window, got partition %d", res.Partition)
	}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 1 {
		t.Fatalf("projected partition must keep the stable instance through the drain, got %v", fmtPartition(p))
	}

	// Inside the drain window nothing is released.
	in.Now = in.Now.Add(30 * time.Second)
	if res := mustReconcile(t, isvc, in); res.Complete || res.Partition != 1 {
		t.Fatalf("drain window must keep the hold, got %+v", res)
	}

	// The window elapses: the sentinel releases the last instance to roll.
	// The unit is not Stable yet; that instance still serves the stable
	// revision.
	in.Now = in.Now.Add(31 * time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// The roll is in flight: the replacement is Ready while the stable
	// instance drains. Still not Stable.
	in.PerRevisionPods = map[string]int32{"new": 4, "old": 1}
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)

	// The stable instance is gone: the cutover is complete.
	in.PerRevisionPods = map[string]int32{"new": 4}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))

	// A finished canary is inert, and a canary pod lost after completion is
	// the workload's repair, not a return to Promoting.
	in.PerRevisionPods = map[string]int32{"new": 3}
	if res := mustReconcile(t, isvc, in); res.Active || phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("capacity lost after completion must leave the unit Stable and inactive, got phase=%q res=%+v", phaseOf(isvc), res)
	}
}

// The pass that releases the floor can also be the pass that completes: a
// unit whose every instance is already on the canary revision when the drain
// elapses has nothing left to roll.
func TestReconcile_DrainElapsedWithNothingHeldCompletesAtOnce(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), i32(60)))
	in := baseInputs(isvc, map[string]int32{"old": 1})
	in.TargetID = "t1"
	in.DesiredReplicas = 1
	mustReconcile(t, isvc, in) // a single instance stages in place
	in.PerRevisionPods = map[string]int32{"new": 1}
	mustReconcile(t, isvc, in) // step 0 serves, manual hold
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	if res := mustReconcile(t, isvc, in); res.Complete || phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("100%% traffic opens the drain window, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	in.Now = in.Now.Add(61 * time.Second)
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A two-member unit completes when every member has rolled: the primary on
// the canary revision alone does not make the unit Stable while a secondary
// still serves an instance on its stable revision or is short of its
// capacity.
func TestReconcile_CutoverCompletesWhenEverySecondaryHasRolled(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {CanaryRevisionHash: "dnew", StableRevisionHash: "dold", ReadyCanaryCapacity: 2, DesiredReplicas: 4},
	}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.DecoderComponent: {"dnew": 2, "dold": 2},
	}
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)

	// The primary rolled entirely; the decoder still holds its last stable
	// instance.
	in.PerRevisionPods = map[string]int32{"new": 4}
	in.Secondaries[v1beta1.DecoderComponent] = MemberRevisions{CanaryRevisionHash: "dnew", StableRevisionHash: "dold", ReadyCanaryCapacity: 3, DesiredReplicas: 4}
	in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent] = map[string]int32{"dnew": 3, "dold": 1}
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)

	// The decoder's replacement is Ready but its stable instance still serves.
	in.Secondaries[v1beta1.DecoderComponent] = MemberRevisions{CanaryRevisionHash: "dnew", StableRevisionHash: "dold", ReadyCanaryCapacity: 4, DesiredReplicas: 4}
	in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent] = map[string]int32{"dnew": 4, "dold": 1}
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)

	in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent] = map[string]int32{"dnew": 4}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
	if got := isvc.Status.Components[v1beta1.DecoderComponent].LatestRolledoutRevision; got == "" {
		t.Fatal("completion records the decoder's promoted revision")
	}
}

// A done sentinel with no pre-canary identity on record has nothing left to
// roll and reads Stable at once, whatever the pod set looks like.
func TestReconcile_DoneWithoutStableIdentityReadsStable(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	isvc.Status.Canary = &v1beta1.CanaryStatus{TargetID: "t1", CanaryRevisionHash: "new", CurrentStep: 2, ObservedTrafficWeight: 100}
	in := baseInputs(isvc, map[string]int32{"new": 3, "old": 1})
	in.TargetID = "t1"
	if res := mustReconcile(t, isvc, in); res.Active || phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("a done sentinel without a stable identity reads Stable, got phase=%q res=%+v", phaseOf(isvc), res)
	}
}

// A single-step plan cuts over the same way: all but one instance stage on
// the canary revision, traffic moves once they are Ready, the undelayed
// cutover releases the last stable instance on the next pass, on that
// pass's own capacity count, and the unit reads Stable once that instance
// has rolled.
func TestReconcile_SingleStepPlanStagesAllButTheLastInstance(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.TargetID = "t1"
	if res := mustReconcile(t, isvc, in); res.Partition != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("staging must hold one stable instance, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	if res := mustReconcile(t, isvc, in); res.Partition != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("100%% traffic moves with the stable instance still held, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 1)
	in.PerRevisionPods = map[string]int32{"new": 4}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// A Component with a single instance has nothing to hold back: it stages
// in place as its only slot, and the ladder runs as declared.
func TestReconcile_SingleInstanceComponentStagesInPlace(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"old": 1})
	in.DesiredReplicas = 1
	in.TargetID = "t1"
	if res := mustReconcile(t, isvc, in); res.Partition != 0 {
		t.Fatalf("a single instance rolls at step 0, got %+v", res)
	}
}

// An inline canary and a referenced canary make the same rollout decisions.

// The executor decides the same thing for a canary declared inline and for
// the same canary supplied through a policy reference, in every phase of a
// run's life and under every operator verb: it reads a resolved body, so
// nothing it decides can depend on the form the operator declared.

var executorVerbs = []struct {
	name  string
	apply func(isvc *v1beta1.InferenceService)
}{
	{"read", func(*v1beta1.InferenceService) {}},
	{"promote", func(isvc *v1beta1.InferenceService) { annotate(isvc, constants.RolloutPromoteAnnotation, "new") }},
	{"pause", func(isvc *v1beta1.InferenceService) { annotate(isvc, constants.PausedRolloutAnnotation, "true") }},
	{"rollback", func(isvc *v1beta1.InferenceService) { annotate(isvc, constants.RolloutRollbackAnnotation, "true") }},
	{"resume", func(isvc *v1beta1.InferenceService) { annotate(isvc, constants.RolloutResumeAnnotation, "new") }},
}

// executorDecision is what one pass decided and left behind.
type executorDecision struct {
	Result      Result
	State       rollout.CanaryState
	Component   v1beta1.ComponentStatusSpec
	Annotations map[string]string
}

func decide(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs) (executorDecision, string) {
	t.Helper()
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	d := executorDecision{
		Result:      *res,
		State:       rollout.StateOf(rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), phaseOf(isvc), len(twoStep())),
		Component:   isvc.Status.Components[v1beta1.EngineComponent],
		Annotations: isvc.Annotations,
	}
	raw, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return d, string(raw)
}

func TestReconcile_ReferencedCanaryDecidesLikeInline(t *testing.T) {
	for _, phase := range executorPhases {
		for _, verb := range executorVerbs {
			t.Run(phase.name+"/"+verb.name, func(t *testing.T) {
				decisions := map[string]executorDecision{}
				readings := map[string]string{}
				for _, f := range executorForms() {
					in := baseInputs(f.isvc, nil)
					phase.apply(t, f, &in)
					verb.apply(f.isvc)
					// The group is resolved through the effective view, the
					// same view the dispatcher selects groups from.
					in.Group = nil
					in.Policies = rollout.PoliciesOf(f.isvc.Namespace, f.policy)
					decisions[f.name], readings[f.name] = decide(t, f.isvc, in)
				}
				if readings["inline"] != readings["referenced"] {
					t.Fatalf("the referenced canary decided differently from its inline form\ninline:\n%s\nreferenced:\n%s", readings["inline"], readings["referenced"])
				}
				// The comparison is not vacuous: the inline form runs its steps.
				if !decisions["inline"].Result.Active {
					t.Fatalf("the inline form must drive its steps, got %+v", decisions["inline"].Result)
				}
			})
		}
	}
}

// A resume after a completed rollback clears the hold and consumes the verb
// on both forms; the inline form's behaviour is the reference.
func TestReconcile_ReferencedCanaryResumeAfterRollbackClearsTheHold(t *testing.T) {
	closed := executorPhases[len(executorPhases)-1]
	for _, f := range executorForms() {
		t.Run(f.name, func(t *testing.T) {
			in := baseInputs(f.isvc, nil)
			closed.apply(t, f, &in)
			annotate(f.isvc, constants.RolloutResumeAnnotation, "new")
			in.Group = nil
			in.Policies = rollout.PoliciesOf(f.isvc.Namespace, f.policy)
			d, _ := decide(t, f.isvc, in)
			if phaseOf(f.isvc) != v1beta1.RolloutPhasePending || d.Component.Canary == nil || d.Component.Canary.RolledBackRevisionHash != "" {
				t.Fatalf("resume must clear the RolledBack hold, got phase=%q canary=%+v", phaseOf(f.isvc), d.Component.Canary)
			}
			if len(d.Result.Consume) != 1 || d.Result.Consume[0] != constants.RolloutResumeAnnotation {
				t.Fatalf("resume must be consumed, got %+v", d.Result.Consume)
			}
		})
	}
}

// The final step reports how much capacity was missing when it timed out.

// eventWith reports whether one of the recorded events carries the reason
// and every fragment.
func eventWith(events []string, reason string, fragments ...string) bool {
	for _, ev := range events {
		if !strings.Contains(ev, reason) {
			continue
		}
		complete := true
		for _, f := range fragments {
			if !strings.Contains(ev, f) {
				complete = false
			}
		}
		if complete {
			return true
		}
	}
	return false
}

// Four engines, a two-step canary, the last step done: the release lets the
// one Instance kept on version 1 roll, and that Instance never comes back on
// version 2. The pass that projects the release clocks the cutover's wait.
// Inside the ready timeout the unit stays Promoting at partition 0; past it
// the unit stops Failed with the done mark kept, names the Instance, and
// leaves the traffic on version 2, the only revision with a serving pod.
//
// Cells: canary/Done/Rolling/timer.readyTimeout[clocked]/before, canary/Failed/pass.resync/before
func TestReconcile_CutoverStopsOnTheReadyTimeoutNamingTheInstance(t *testing.T) {
	isvc, in := fixtureDoneRolling(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	in.InstancesOffTarget = func() map[v1beta1.ComponentType][]string {
		return map[v1beta1.ComponentType][]string{v1beta1.EngineComponent: {"Instance 0 (Updating)"}}
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CapacityWaitSince != nil {
		t.Fatalf("the release pass clocks nothing, its projection lands on the next pass, got %v", cs.CapacityWaitSince)
	}

	// The pass that projects the release finds the Instance rolling and
	// clocks the wait.
	in.Now = in.Now.Add(in.Requeue)
	waitSince := in.Now
	res := mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Partition != 0 || cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(waitSince) {
		t.Fatalf("the first pass after the release clocks the wait and keeps partition 0, got phase=%q partition=%d clock=%v", phaseOf(isvc), res.Partition, cs.CapacityWaitSince)
	}

	in.Now = waitSince.Add(cellReadyTimeout - time.Minute)
	res = mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.Failed != nil || res.Partition != 0 {
		t.Fatalf("inside the ready timeout the cutover waits at partition 0, got phase=%q failed=%+v partition=%d", phaseOf(isvc), cs.Failed, res.Partition)
	}
	if cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(waitSince) {
		t.Fatalf("the wait keeps the clock the projection started at %v, got %v", waitSince, cs.CapacityWaitSince)
	}
	expectNoEvent(t, rec, EventReasonCanaryCutoverTimeout)

	in.Now = waitSince.Add(cellReadyTimeout + time.Second)
	res = mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("past the ready timeout the cutover stops Failed (CapacityTimeout), got phase=%q failed=%+v", phaseOf(isvc), cs.Failed)
	}
	if int(cs.CurrentStep) != len(isvc.Spec.Rollout.Groups[0].Canary.Steps) {
		t.Fatalf("the stop keeps the done mark, got step %d", cs.CurrentStep)
	}
	if res.Partition != in.DesiredReplicas || res.RequeueAfter != failedRequeue {
		t.Fatalf("the stop holds every Instance where it stands and waits at the stopped cadence, got %+v", res)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 100 {
		t.Fatalf("the traffic stays on the new revision, the only one with a serving pod, got %d%%", got)
	}
	events := drainEvents(rec)
	if !eventWith(events, EventReasonCanaryCutoverTimeout, "Warning", "after its last step", "3 of 4 engine Instances", "revision new", cellReadyTimeout.String(), "engine: Instance 0 (Updating)") {
		t.Fatalf("the stop names the Instance that never came back, got %v", events)
	}
	if !eventWith(events, EventReasonCanaryRollHeld, "Warning", "CapacityTimeout") {
		t.Fatalf("the stop reports the held roll, got %v", events)
	}

	// The next pass reads the stop: it stands, with no second report.
	res = mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || !res.Active || res.RequeueAfter != failedRequeue {
		t.Fatalf("the stop stands at the stopped cadence, got phase=%q result=%+v", phaseOf(isvc), res)
	}
	expectNoEvent(t, rec, EventReasonCanaryCutoverTimeout)
	expectNoEvent(t, rec, EventReasonCanaryRollHeld)
}

// With no ready timeout configured anywhere the cutover waits as long as it
// takes: nothing in the code bounds it, and nothing stops the unit.
func TestReconcile_CutoverWaitsWithNoReadyTimeoutConfigured(t *testing.T) {
	isvc, in := fixtureDoneRolling(t)
	in.DefaultReadyTimeout = 0
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	for _, d := range []time.Duration{in.Requeue, 24 * time.Hour} {
		in.Now = in.Now.Add(d)
		res := mustReconcile(t, isvc, in)
		if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.Failed != nil || !res.Active || res.Partition != 0 {
			t.Fatalf("with no ready timeout the cutover waits at partition 0, got phase=%q failed=%+v result=%+v", phaseOf(isvc), cs.Failed, res)
		}
		if res.RequeueAfter == 0 && !res.Requeue {
			t.Fatalf("the wait asks to come back, got %+v", res)
		}
	}
}

// A cutover that lands inside the ready timeout completes as before: the
// promoted revisions are recorded, the unit reads Stable, the wait's clock is
// dropped with the record, and no stop is reported.
func TestReconcile_CutoverCompletingInsideTheReadyTimeoutClearsItsWait(t *testing.T) {
	isvc, in := fixtureDoneRolling(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	in.Now = in.Now.Add(in.Requeue)
	mustReconcile(t, isvc, in) // the projection clocks the wait
	if cs.CapacityWaitSince == nil {
		t.Fatal("the pass after the release clocks the wait")
	}
	in.Now = in.Now.Add(cellReadyTimeout - time.Minute)
	in.PerRevisionPods = map[string]int32{"new": 4}
	res := mustReconcile(t, isvc, in)
	if !res.Complete || phaseOf(isvc) != v1beta1.RolloutPhaseStable || cs.Failed != nil {
		t.Fatalf("the cutover completes inside the timeout, got complete=%v phase=%q failed=%+v", res.Complete, phaseOf(isvc), cs.Failed)
	}
	if cs.CapacityWaitSince != nil {
		t.Fatalf("the completion drops the wait's clock, got %v", cs.CapacityWaitSince)
	}
	expectNoEvent(t, rec, EventReasonCanaryCutoverTimeout)
}

// On a prefill/decode unit the engine's cutover lands and the decoder's
// released Instance never comes back: the stop names the decoder's Instance
// and both members keep their traffic on the new revision.
func TestReconcile_PrefillDecodeCutoverStopNamesTheDecoderInstance(t *testing.T) {
	isvc, in := fixtureDoneRollingPD(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	evDecoderLastInstanceLeftShort(isvc, &in)
	in.InstancesOffTarget = func() map[v1beta1.ComponentType][]string {
		return map[v1beta1.ComponentType][]string{v1beta1.DecoderComponent: {"Instance 0 (Updating)"}}
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	in.Now = in.Now.Add(in.Requeue)
	mustReconcile(t, isvc, in) // the projection clocks the wait
	if cs.CapacityWaitSince == nil {
		t.Fatal("the pass after the release clocks the wait for the released Instances")
	}
	in.Now = cs.CapacityWaitSince.Time.Add(cellReadyTimeout + time.Second)
	res := mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || res.Partition != in.DesiredReplicas {
		t.Fatalf("the decoder's released Instance past the ready timeout stops the unit, got phase=%q failed=%+v result=%+v", phaseOf(isvc), cs.Failed, res)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 100 {
		t.Fatalf("the engine's traffic stays on the new revision, got %d%%", got)
	}
	if got := revisionPercent(isvc, v1beta1.DecoderComponent, "decnew"); got != 100 {
		t.Fatalf("the decoder's traffic stays on the new revision, got %d%%", got)
	}
	expectEvent(t, rec, EventReasonCanaryCutoverTimeout, "Warning", "4 of 4 engine Instances", "decoder: Instance 0 (Updating)")
}

// The final metric gate can release the remaining instances or trigger a rollback.

// finalGateUnit is two engines and two decoders in one canary group: a
// manual first step at 10 percent, then a final step gated on a metric
// with a five-minute pause and a one-minute sampling interval, inside a
// ten-minute drain window. It walks the unit to its open final gate: 100
// percent shifts at t+1m, a passing sample at t+2m is recorded under the
// pause, and a passing sample at t+6m opens the gate. It returns the unit,
// its inputs and the clock the walk started from.
func finalGateUnit(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, time.Time) {
	t.Helper()
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}, Analysis: analysisGate(nil)},
	}
	isvc := canaryISVC(steps, i32(600))
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
	)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 1})
	in.TargetID = "t1"
	in.DesiredReplicas = 2
	in.CanaryPairingProtocol, in.StablePairingProtocol = pdCanaryProtocol, pdStableProtocol
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: {
		CanaryRevisionHash: "decnew", StableRevisionHash: "decold",
		CanaryPairingProtocol: pdCanaryProtocol, StablePairingProtocol: pdStableProtocol,
		ReadyCanaryCapacity: 1, DesiredReplicas: 2,
	}}
	in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "decold"}
	decoderPods := map[string]int32{"decnew": 1, "decold": 1}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: decoderPods}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods, v1beta1.DecoderComponent: decoderPods}
	in.SecondaryCapacityReady = true
	in.Sampler = missingSample{}
	in.BundledPrometheusAddress = "http://prometheus.example.com:9090"
	start := in.Now

	mustReconcile(t, isvc, in) // the first step serves 10 percent under its manual pause
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	in.Now = start.Add(time.Minute)
	mustReconcile(t, isvc, in) // 100 percent shifts onto version 2; the gate holds with no sample
	in.Now = start.Add(2 * time.Minute)
	withSampler(analysis.Pass)(&in)
	mustReconcile(t, isvc, in) // a passing sample inside the pause is recorded; the gate holds
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("a passing sample inside the pause must hold the gate, phase %q", got)
	}
	in.Now = start.Add(6 * time.Minute)
	withSampler(analysis.Pass)(&in)
	mustReconcile(t, isvc, in) // the pause elapsed and the sample passed: the gate opens
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePromoting {
		t.Fatalf("a passing sample once the pause elapsed must open the gate, phase %q", got)
	}
	return isvc, in, start
}

func engineRecordOf(isvc *v1beta1.InferenceService) *v1beta1.CanaryStatus {
	return rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
}

// Cells: canary/Draining/analysis.unavailable[noFreshSample]/before, canary/Draining/timer.drainElapsed/before
func TestReconcile_APassedFinalGateStaysOpenAndReleasesWhenTheWindowEnds(t *testing.T) {
	isvc, in, start := finalGateUnit(t)

	// Ten seconds after the gate opened the pass finds no fresh sample.
	in.Now = start.Add(6*time.Minute + 10*time.Second)
	in.Sampler = missingSample{}
	mustReconcile(t, isvc, in)
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePromoting {
		t.Errorf("ten seconds after the gate passed, a pass with no fresh sample reads %q, want Promoting: a passed gate stays open", got)
	}
	if got := rollout.StateOf(engineRecordOf(isvc), phaseOf(isvc), 2); got != rollout.CanaryStateDraining {
		t.Errorf("state %q, want Draining", got)
	}

	// The window ends ten minutes after the shift; the pass still has no
	// fresh sample.
	in.Now = start.Add(11 * time.Minute)
	mustReconcile(t, isvc, in)
	cs := engineRecordOf(isvc)
	if cs.CurrentStep != 2 {
		t.Errorf("at the window's end with no fresh sample the record is at step %d, want 2: the release lands when the window ends", cs.CurrentStep)
	}
	if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != rollout.CanaryStateDone {
		t.Errorf("state %q, want Done", got)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePromoting {
		t.Errorf("phase %q, want Promoting through the cutover", got)
	}
}

// Cells: canary/Draining/analysis.sample[failAtLimit]/before
func TestReconcile_AnOpenFinalGateStillRollsBackOnABreachAtTheLimit(t *testing.T) {
	isvc, in, start := finalGateUnit(t)

	// Three breaches, one per sampling interval, reach the failure limit.
	for i, at := range []time.Duration{7 * time.Minute, 8 * time.Minute, 9 * time.Minute} {
		in.Now = start.Add(at)
		withSampler(analysis.Fail)(&in)
		res := mustReconcile(t, isvc, in)
		cs := engineRecordOf(isvc)
		if cs.AnalysisFailedChecks != int32(i+1) {
			t.Fatalf("after breach %d the record counts %d failing checks", i+1, cs.AnalysisFailedChecks)
		}
		if i < 2 {
			if cs.RolledBackRevisionHash != "" || res.RolledBack {
				t.Fatalf("breach %d is below the limit and must not roll back", i+1)
			}
			if cs.CurrentStep != 1 {
				t.Fatalf("breach %d must not release the held Instances, step %d", i+1, cs.CurrentStep)
			}
			continue
		}
		if cs.RolledBackRevisionHash != "new" || !res.RolledBack {
			t.Fatalf("the breach at the limit must roll back: rejected %q, rolledBack=%v", cs.RolledBackRevisionHash, res.RolledBack)
		}
		if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != rollout.CanaryStateRollingBack {
			t.Errorf("state %q, want RollingBack", got)
		}
	}
}

// A resumed group continues at a step that fits both members.

// fixtureFailedStableMissingAtTheFinalStep is a rollback requested at the
// final step of a two-step plan whose revert returned every Instance to the
// stable revision before that revision's ControllerRevision went missing:
// the stop holds the rejection at step 1 with nothing on the rejected
// revision, the picture the RolledBack hold would show with the revision
// retained.
func fixtureFailedStableMissingAtTheFinalStep(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDraining(t)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	mustReconcile(t, isvc, in) // the revert starts at the final step
	in.PerRevisionPods = map[string]int32{"old": 4}
	mustReconcile(t, isvc, in) // every Instance is back on the stable revision
	delete(isvc.Annotations, constants.RolloutRollbackAnnotation)
	parkFailed(in, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), v1beta1.CanaryFailureStableRevisionMissing)
	return isvc, in
}

// Rollback waits for stable capacity before returning traffic to it.

// A rollback moves traffic onto the stable revision only once that revision
// has serving capacity. With the held stable instance not Ready, the split
// that serves stays programmed while the revert brings stable capacity back;
// the first Ready stable instance takes the traffic.
func TestReconcile_RollbackWaitsForServingStableCapacity(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), i32(3600)))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in) // final step: 100% on the canary revision, draining
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// The held stable instance is not serving when the rollback lands.
	in.PerRevisionPods = map[string]int32{"new": 3}
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the revert proceeds, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "new")

	// One instance is back on stable and Ready: traffic moves onto it.
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
	if res := mustReconcile(t, isvc, in); !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the revert is still in flight, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "old")
}

// A secondary's rollback write follows the same rule on its own stable
// revision: a member whose stable revision has no serving capacity keeps its
// programmed split until it does. That split was written on the member's
// serving capacity alone, its target, because a stable revision with no
// serving pod carries no weight.
func TestReconcile_SecondaryRollbackWaitsForItsServingStableCapacity(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, bumpedDecoder())
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent:  {"new": 2, "old": 2},
		v1beta1.DecoderComponent: {"decnew": 2},
	}
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	if res := mustReconcile(t, isvc, in); !res.RolledBack {
		t.Fatalf("the request rolls the unit back, got %+v", res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"old": {percent: 100, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true},
	})
	in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent] = map[string]int32{"decnew": 1, "decold": 1}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decold": {percent: 100, protocol: pdStableProtocol},
	})
}

// A restarted canary pod must serve for a full pause before its step advances.

// A timed soak measures the canary serving, not the clock since the step
// began: a canary pod that dies once and comes back keeps the step, and the
// step moves only once a full soak has passed since that restart. A pod
// that dies again inside that soak is a crash loop, and the ladder parks at
// the step it was soaking, never at the next one. The stories below drive
// the eight-Instance engine of soakedLadder through a restart inside the
// first step's soak.

func TestReconcile_RestartInSoakHoldsTheStepForAFullSoak(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves at 10%; the soak anchors here
	expectHeldAt(t, isvc, 0, "the split serves")

	// Ten seconds in, the canary pod's runner dies and the kubelet restarts
	// it in place; this pass sees the pod down.
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.CanaryRestartedAt = t0.Add(10 * time.Second)
	in.Now = t0.Add(10 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "the pod is down")

	// The restarted runner serves again two seconds later.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 7}
	in.CanaryRestartedAt = t0.Add(12 * time.Second)
	in.Now = t0.Add(12 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "the pod is back")

	// The soak since the split first served has elapsed, but the restarted
	// pod has served for thirteen seconds: the step holds.
	in.Now = t0.Add(25 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "the soak since step entry elapsed")
	in.Now = t0.Add(31 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "one second short of a soak since the restart")

	// A full soak since the restart: the step advances to stage the next.
	in.Now = t0.Add(32 * time.Second)
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending || !res.Stepped {
		t.Fatalf("a full soak since the restart must advance, got step %d phase %q result %+v", cs.CurrentStep, phaseOf(isvc), res)
	}
}

// TestReconcile_RestartSeenAfterTheSoakElapsedHoldsTheAdvance: the restart
// happened after the soak had already elapsed, and the pass that would have
// advanced the step is the first to see it. The advance waits for a full
// soak since the restart all the same.
func TestReconcile_RestartSeenAfterTheSoakElapsedHoldsTheAdvance(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Now = t0
	mustReconcile(t, isvc, in)

	in.CanaryRestartedAt = t0.Add(22 * time.Second)
	in.Now = t0.Add(25 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "a restart after the soak elapsed")
	in.Now = t0.Add(41 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "one second short of a soak since the restart")

	in.Now = t0.Add(42 * time.Second)
	mustReconcile(t, isvc, in)
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.CurrentStep != 1 {
		t.Fatalf("a full soak since the restart must advance, got step %d", cs.CurrentStep)
	}
}

// TestReconcile_SecondDeathInsideTheRestartedSoakParksAtTheStep replays a
// canary whose runner exits shortly after it serves, every time: the first
// death keeps the step, the soak since the split first served elapses while
// the restarted pod is up, and the second death is read as the loop at the
// step that was soaking.
func TestReconcile_SecondDeathInsideTheRestartedSoakParksAtTheStep(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	rec := record.NewFakeRecorder(8)
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Recorder = rec
	in.Now = t0
	mustReconcile(t, isvc, in)

	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.CanaryRestartedAt = t0.Add(10 * time.Second)
	in.Now = t0.Add(10 * time.Second)
	mustReconcile(t, isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 7}
	in.CanaryRestartedAt = t0.Add(12 * time.Second)
	in.Now = t0.Add(25 * time.Second)
	mustReconcile(t, isvc, in)
	expectHeldAt(t, isvc, 0, "the soak since step entry elapsed with a restart inside it")

	// The restarted run dies too, sixteen seconds after it began.
	in.Crash = engineCrash()
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.CanaryRestartedAt = t0.Add(28 * time.Second)
	in.Now = t0.Add(28 * time.Second)
	mustReconcile(t, isvc, in)
	expectParkedOnCrash(t, isvc, in, rec, 0)

	// Every soak has elapsed and the pod is up between its deaths: the park
	// holds the step and the broken revision gets no traffic back.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 7}
	in.Now = t0.Add(90 * time.Second)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || weightOn(isvc, v1beta1.EngineComponent, "new") != 0 {
		t.Fatalf("a parked ladder must not move, got step %d phase %q traffic %+v", cs.CurrentStep, phaseOf(isvc), isvc.Status.Components[v1beta1.EngineComponent].Traffic)
	}
}

// A stopped group holds its instances until the operator resumes or rolls it back.

// fixtureFailedPD24 is fixtureStagingFinalPD24 stopped on the ready timeout
// of its capacity wait.
func fixtureFailedPD24(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStagingFinalPD24(t)
	evReadyTimeout(isvc, &in)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureDrainingHeldAnalysisPD24 is the final step at 100 percent behind
// its metric gate, both members staged whole (23 engines and 7 decoders on
// the canary revision beside the one held Instance each), baking for an
// hour with one passing sample consumed.
func fixtureDrainingHeldAnalysisPD24(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	gate := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}, Analysis: analysisGate(nil)}
	isvc, in := pd24Unit(gate, withSampler(analysis.Pass))
	mustReconcile(t, isvc, in)
	promotePD24(t, isvc, &in, 8, 16, 3, 5, true)
	promotePD24(t, isvc, &in, 15, 9, 5, 3, true)
	promotePD24(t, isvc, &in, 23, 1, 7, 1, true) // 100 percent on both members; the gate holds
	return isvc, in
}

// evEngineStablePodGonePD24: one of the engine's six stable pods leaves
// rotation while the unit is stopped.
func evEngineStablePodGonePD24(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 18, "old": 5}
	decoderOfEightServes(in, 6, 2, false)
}

// evEngineStablePodsGonePD24: all six of the engine's stable pods leave
// rotation while the unit is stopped and the decoder keeps its two.
func evEngineStablePodsGonePD24(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 18}
	decoderOfEightServes(in, 6, 2, false)
}

// evEngineReplicasUpPD24: the engine is scaled from 24 to 26 while the unit
// is stopped.
func evEngineReplicasUpPD24(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.DesiredReplicas = 26
}

// Each row checks one event in one canary state.

// The canary state × event grid, one row per authored cell. A row's id is
// canary/<State>/<event>; its fixture drives Reconcile into the state, its
// event is one input change, and its want is the decided outcome. A row
// that disagrees with the code is a finding about one or the other, never
// something to paper over in the fixture.
type cell struct {
	id      string
	fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)
	event   func(isvc *v1beta1.InferenceService, in *ReconcileInputs)
	want    cellWant
}

type cellWant struct {
	state        rollout.CanaryState
	phase        v1beta1.RolloutPhase // empty: not asserted
	step         int32
	active       bool
	rolledBk     bool
	complete     bool
	consume      []string                    // annotation keys the pass hands back for removal
	failedReason v1beta1.CanaryFailureReason // non-empty: the record's failure carries this reason
	noFailure    bool                        // the record carries no failure
}

// recordedFailure is the record's failure for a message, nil for no record.
func recordedFailure(cs *v1beta1.CanaryStatus) *v1beta1.CanaryFailure {
	if cs == nil {
		return nil
	}
	return cs.Failed
}

// fixtureStagingApplied is an intermediate step staging short of its
// capacity after a forced advance from the step before, with the force's
// value recorded in PromotedThrough and the annotation already taken.
func fixtureStagingApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(threeStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 0, "old": 4})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // arms and parks on the capacity gate
	isvc.Annotations = map[string]string{constants.RolloutPromoteForceAnnotation: "new"}
	mustReconcile(t, isvc, in) // the force advances to step 1, still short
	return isvc, in
}

// fixtureStagingFinalApplied is the final step staging short of its capacity
// after a forced advance from the first step: the force's value is recorded
// in PromotedThrough and the annotation already taken.
func fixtureStagingFinalApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStaging(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteForceAnnotation: "new"}
	mustReconcile(t, isvc, in) // the force advances to the final step, still short
	return isvc, in
}

// threeStepTimedSecond is threeStep with a timed soak on its second step.
func threeStepTimedSecond(d time.Duration) []v1beta1.RolloutGroupStep {
	steps := threeStep()
	steps[1].Pause = &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: d}}
	return steps
}

// servingApplied walks a three-step ladder to its second step serving under
// a promote whose value the record still carries: the promote advanced step
// 0, a lagging cache showed it again, and the pass that met the second
// step's capacity took the copy and kept PromotedThrough.
func servingApplied(t *testing.T, steps []v1beta1.RolloutGroupStep, prep func(*ReconcileInputs)) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	if prep != nil {
		prep(&in)
	}
	mustReconcile(t, isvc, in) // the first split serves under its manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to step 1
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the copy is taken again; the second split serves
	return isvc, in
}

func fixtureServingManualApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingApplied(t, threeStep(), nil)
}

func fixtureServingTimedApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingApplied(t, threeStepTimedSecond(time.Hour), nil)
}

// missingSample is a sampler with no fresh sample: every read kicks a query
// that has not landed.
type missingSample struct{}

func (missingSample) Get(SampleRequest, time.Time) (analysis.Result, time.Time, bool) {
	return analysis.Result{}, time.Time{}, false
}

func fixtureServingAnalysisRollback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollback))
}

func fixtureServingAnalysisRollbackOnStall(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall))
}

// fixtureServingAnalysisApplied is servingApplied with the second step
// analysis-gated inside its bake window.
func fixtureServingAnalysisApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	steps := threeStepTimedSecond(time.Hour)
	steps[1].Analysis = analysisGate(nil)
	return servingApplied(t, steps, withSampler(analysis.Pass))
}

// fixturePreHoldApplied is a pre-step hold on a step whose record still
// carries an applied promote: the clamp landed while a lagging cache showed
// the promote that advanced the step before, so the record kept it.
func fixturePreHoldApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManualApplied(t)
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).PreStepHold = true
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the copy is taken again; the hold stands
	return isvc, in
}

// drainingApplied walks a two-step ladder into its final step under a
// promote whose value the record still carries, as servingApplied does for
// an intermediate step; the final step shifts 100% on the last pass.
func drainingApplied(t *testing.T, steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(steps, scaleDownDelay))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in) // the copy is taken again; 100% shifts
	return isvc, in
}

func fixtureDrainingApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingApplied(t, twoStep(), i32(3600))
}

func fixtureDrainingHeldApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingApplied(t, twoStepHeldFinal(), nil)
}

// drainingShortApplied is fixtureDrainingApplied with a canary pod lost
// after d, the copy still showing so the record keeps the applied promote.
func drainingShortApplied(t *testing.T, d time.Duration) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDrainingApplied(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	in.Now = in.Now.Add(d)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureDrainingShortApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingShortApplied(t, 2*time.Hour)
}

func fixtureDrainingShortInWindowApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingShortApplied(t, time.Minute)
}

// heldFinal walks a ladder whose final step carries the given gate to 100%
// traffic behind that gate, inside a three-hour drain window.
func heldFinal(t *testing.T, gate v1beta1.RolloutGroupStep, prep func(*ReconcileInputs)) (*v1beta1.InferenceService, ReconcileInputs) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		gate,
	}
	isvc := pinActiveRun(canaryISVC(steps, i32(10800)))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	if prep != nil {
		prep(&in)
	}
	mustReconcile(t, isvc, in)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in) // 100% traffic, the final gate holds
	return isvc, in
}

// fixtureDrainingHeldTimed is the final step at 100% behind a one-hour soak.
func fixtureDrainingHeldTimed(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return heldFinal(t, v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}}, nil)
}

// drainingHeldAnalysis is the final step at 100% behind the metric gate,
// baking for an hour with one passing sample consumed.
func drainingHeldAnalysis(t *testing.T, policy *v1beta1.OnInconclusive) (*v1beta1.InferenceService, ReconcileInputs) {
	gate := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}, Analysis: analysisGate(policy)}
	return heldFinal(t, gate, withSampler(analysis.Pass))
}

func fixtureDrainingHeldAnalysis(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingHeldAnalysis(t, nil)
}

func fixtureDrainingHeldAnalysisRollback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingHeldAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollback))
}

func fixtureDrainingHeldAnalysisRollbackOnStall(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingHeldAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall))
}

// drainingOpenAnalysis is the final step at 100% with its metric gate
// passed: a passing sample consumed once the hour-long bake elapsed opened
// the gate two hours into the three-hour window, and the sampler still
// answers Pass.
func drainingOpenAnalysis(t *testing.T, policy *v1beta1.OnInconclusive) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := drainingHeldAnalysis(t, policy)
	evSample(analysis.Pass, 2*time.Hour)(isvc, &in)
	mustReconcile(t, isvc, in) // the bake elapsed and the sample passed: the gate opens
	return isvc, in
}

func fixtureDrainingOpenAnalysis(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysis(t, nil)
}

func fixtureDrainingOpenAnalysisRollback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollback))
}

func fixtureDrainingOpenAnalysisRollbackOnStall(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysis(t, onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall))
}

// drainingOpenAnalysisShort is drainingOpenAnalysis with a passing sample
// consumed after d and a canary pod lost a minute after it, read on a pass
// with no fresh sample: the drain is short with the wait clocked, the gate
// still open and its stall clock a minute old.
func drainingOpenAnalysisShort(t *testing.T, policy *v1beta1.OnInconclusive, d time.Duration) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := drainingOpenAnalysis(t, policy)
	evSample(analysis.Pass, d)(isvc, &in)
	mustReconcile(t, isvc, in) // a passing sample is recorded; the gate stays open
	in.Now = in.Now.Add(time.Minute)
	in.Sampler = missingSample{}
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
	mustReconcile(t, isvc, in) // the pod is lost: the drain is short
	return isvc, in
}

// The short drain inside its window: the sample two minutes after the gate
// opened and the loss a minute later, an hour before the window ends.
func fixtureDrainingOpenAnalysisShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShort(t, nil, 2*time.Minute)
}

func fixtureDrainingOpenAnalysisShortRollback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShort(t, onInconclusivePtr(v1beta1.OnInconclusiveRollback), 2*time.Minute)
}

func fixtureDrainingOpenAnalysisShortRollbackOnStall(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShort(t, onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall), 2*time.Minute)
}

// drainingOpenAnalysisShortElapsed is the short drain past its window: the
// sample 49 minutes after the gate opened, the loss a minute later, ten
// minutes before the window ends, and the window elapsed with the pod still
// lost, the wait eleven minutes old against the fifteen-minute ready timeout.
func drainingOpenAnalysisShortElapsed(t *testing.T, policy *v1beta1.OnInconclusive) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := drainingOpenAnalysisShort(t, policy, 49*time.Minute)
	in.Now = in.Now.Add(11 * time.Minute)
	mustReconcile(t, isvc, in) // the window elapsed; the release waits for the capacity
	return isvc, in
}

func fixtureDrainingOpenAnalysisShortElapsed(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShortElapsed(t, nil)
}

func fixtureDrainingOpenAnalysisShortElapsedRollback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShortElapsed(t, onInconclusivePtr(v1beta1.OnInconclusiveRollback))
}

func fixtureDrainingOpenAnalysisShortElapsedRollbackOnStall(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingOpenAnalysisShortElapsed(t, onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall))
}

// fixtureDoneRollingApplied is the done sentinel with the released instance
// still rolling, after a release that recorded a live promote: the record
// carries it and the annotation is taken.
func fixtureDoneRollingApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDraining(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	in.Now = in.Now.Add(2 * time.Hour)
	mustReconcile(t, isvc, in) // the release records the promote
	return isvc, in
}

// fixtureDoneApplied is the completed cutover whose record still carries
// the recorded promote, the copy having shown on every pass since.
func fixtureDoneApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDoneRollingApplied(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	in.PerRevisionPods = map[string]int32{"new": 4}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureRollingBackApplied is a revert in flight whose record still carries
// an applied promote from the step before the rollback.
func fixtureRollingBackApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManualApplied(t)
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureRolledBackApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureRollingBackApplied(t)
	in.PerRevisionPods = map[string]int32{"old": 4}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureFailedApplied is a park on the ready timeout whose record still
// carries an applied promote from the step before.
func fixtureFailedApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStagingApplied(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the copy is taken; the capacity wait is clocked
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	mustReconcile(t, isvc, in) // the copy is taken again; the wait outlives the timeout
	return isvc, in
}

// fixtureFailedStableMissingApplied is the stable-missing park whose record
// still carries an applied promote from the step before the rollback.
func fixtureFailedStableMissingApplied(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureRollingBackApplied(t)
	parkFailed(in, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), v1beta1.CanaryFailureStableRevisionMissing)
	delete(isvc.Annotations, constants.RolloutRollbackAnnotation)
	return isvc, in
}

// fixtureServingSecond is the second split of a three-step manual ladder
// serving under its hold: the first step's promote was applied and removed.
func fixtureServingSecond(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(threeStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // the first split serves under its manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to step 1
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	mustReconcile(t, isvc, in) // the record clears; the second split serves
	return isvc, in
}

// fixtureStagingFinalWindowed is fixtureStagingFinal under a drain window of
// an hour, so a release read inside the window can be told from one read
// with none.
func fixtureStagingFinalWindowed(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return stagingFinal(t, i32(3600))
}

// threeStepWidening is a manual ladder whose second step stages more canary
// capacity than its first: 2 of 4 Instances at 25 percent traffic, then 3 at
// 50, then the final step.
func threeStepWidening() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 25, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("75%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// fixtureStagingServing is an intermediate step short of its capacity while
// the canary pods of the step before still serve the held split: the first
// step served on two pods, the promote advanced to a step that stages three,
// and the capacity wait is clocked.
func fixtureStagingServing(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(threeStepWidening(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // the first split serves under its manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the wider step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	mustReconcile(t, isvc, in) // the record clears; the wider step clocks its wait on two of three
	return isvc, in
}

// fixtureRollingBackFromCutover is a revert begun at the done sentinel: the
// released stable instance was still rolling when the operator rolled back,
// so the record keeps the sentinel beside the rejection.
func fixtureRollingBackFromCutover(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDoneRolling(t)
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureRollingBackPD is a rollback in a two-member unit (engine primary,
// decoder secondary) with both members still serving their rejected
// revisions. The primary view carries the engine's ready pods; the group view
// carries every pod of both members, ready or not, and their stable identities.
func fixtureRollingBackPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "dec-new", StableRevision: "dec-old"},
	)
	in := baseInputs(isvc, nil)
	in.TargetID = "t1"
	in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "dec-old"}
	setGroupPods(&in, map[string]int32{"new": 2, "old": 2}, nil, map[string]int32{"dec-new": 2, "dec-old": 2})
	mustReconcile(t, isvc, in) // arms, gate met, split serving, manual hold
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureIdlePD is a prefill/decode unit with no record: the run names both
// members at their own revisions, so nothing starts.
func fixtureIdlePD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(twoStep(), nil, map[string]int32{"old": 4})
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	)
	in.CanaryRevisionHash, in.StableRevisionHash, in.TargetID = "old", "old", "t-idle"
	in.Secondaries[v1beta1.DecoderComponent] = MemberRevisions{CanaryRevisionHash: "decold", StableRevisionHash: "decold", CanaryPairingProtocol: pdStableProtocol, StablePairingProtocol: pdStableProtocol}
	return isvc, in
}

// fixtureStagingPD is the first step with the engine's two canary Instances
// serving and the decoder short: one of its two staged canary Instances
// serves, so the step waits on the decoder alone and the wait is clocked.
func fixtureStagingPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(twoStep(), nil, map[string]int32{"new": 2, "old": 2})
	decoderServes(&in, 1, 3, false)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureServingTimedPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingPD(t, twoStepTimed(time.Hour), nil, nil)
}

func fixtureServingAnalysisPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingPD(t, twoStepAnalysis(nil), nil, withSampler(analysis.Pass))
}

func fixturePreHoldPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManualPD(t)
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).PreStepHold = true
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureStagingFinalPD is the final step short on the decoder alone: the
// promote advanced the step, three engine Instances serve the canary
// revision, and two of the decoder's three staged Instances do.
func fixtureStagingFinalPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManualPD(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	decoderServes(&in, 2, 2, false)
	mustReconcile(t, isvc, in) // the record clears; the final step waits on the decoder
	return isvc, in
}

// drainingPD walks a prefill/decode unit into its final step at 100 percent
// under the given final step, both members staged whole.
func drainingPD(t *testing.T, steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := servingPD(t, steps, scaleDownDelay, nil)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	decoderServes(&in, 3, 1, true)
	mustReconcile(t, isvc, in) // 100% traffic on both members
	return isvc, in
}

func fixtureDrainingPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingPD(t, twoStep(), i32(3600))
}

func fixtureDrainingHeldPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingPD(t, twoStepHeldFinal(), nil)
}

// drainingShortPD is fixtureDrainingPD with a decoder canary Instance lost
// after d: the release waits on the decoder.
func drainingShortPD(t *testing.T, d time.Duration) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDrainingPD(t)
	in.Now = in.Now.Add(d)
	decoderServes(&in, 2, 1, false)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureDrainingShortInWindowPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingShortPD(t, time.Minute)
}

func fixtureDrainingShortPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingShortPD(t, 2*time.Hour)
}

func fixtureDoneRollingPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDrainingPD(t)
	in.Now = in.Now.Add(2 * time.Hour)
	mustReconcile(t, isvc, in) // the window elapsed: the released Instances roll
	return isvc, in
}

func fixtureDonePD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDoneRollingPD(t)
	in.PerRevisionPods = map[string]int32{"new": 4}
	decoderServes(&in, 4, 0, true)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureFailedPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStagingPD(t)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureFailedStableMissingPD is the stable-missing hold on the two-member
// unit, recorded the way Dispatch records it.
func fixtureFailedStableMissingPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureRollingBackPD(t)
	parkFailed(in, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), v1beta1.CanaryFailureStableRevisionMissing)
	delete(isvc.Annotations, constants.RolloutRollbackAnnotation)
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: {CanaryRevisionHash: "dec-new", StableRevisionHash: "dec-old"}}
	return isvc, in
}

// The decoder's capacity events, as the dispatch reads them off the
// decoder's replica. A dip leaves one canary Instance serving, so the unit's
// canary path still serves; a loss leaves none, and the whole unit's split
// rests on the stable revisions until a decoder canary pod serves again.
func evDecoderCapacityDropped(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 1, 2, false)
}

func evDecoderCapacityReached(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 2, 2, true)
}

// evDecoderDipThenBack: a decoder canary pod was lost for a pass and every
// staged decoder Instance serves again.
func evDecoderDipThenBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDecoderCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	evDecoderCapacityReached(isvc, in)
}

// evDecoderDipThenReadyTimeout: a decoder canary pod is lost and stays lost
// past the ready timeout, clocked from the dip.
func evDecoderDipThenReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDecoderCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// The decoder's capacity at the final step, which stages three of its four
// Instances.
func evDecoderDrainCapacityDropped(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 2, 1, false)
}
func evDecoderDrainCapacityDeeper(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 1, 1, false)
}
func evDecoderDrainCapacityReached(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 3, 1, true)
}
func evDecoderDrainDipThenBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDecoderDrainCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	evDecoderDrainCapacityReached(isvc, in)
}
func evDecoderDrainDipThenReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDecoderDrainCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evDecoderPodLostAfterCutover: a decoder pod is lost once the cutover
// landed on both members.
func evDecoderPodLostAfterCutover(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 3, 0, true)
}

// A step's split short again: a canary pod of the step is lost and being
// rebuilt while the split serves on the pods that are left. The capacity
// gate stands in front of the step's gate, so the operator's promote, an
// elapsed timed pause and a sample move nothing until the pod serves again;
// the drain behind a held final gate is exempt from that hold.

// dipped runs one pass over the fixture with a canary pod of the step lost,
// so the capacity wait is clocked and the split keeps its recorded weight.
func dipped(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	evCapacityDropped(isvc, &in)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureServingManualShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManual(t)
	return dipped(t, isvc, in)
}

func fixtureServingTimedShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingTimed(t)
	return dipped(t, isvc, in)
}

// firstPauseShortened rewrites the first step's timed pause to d in the spec
// and in the run's recorded copy of the plan, as a plan written with that
// pause would read; the step's clocks are left as they are.
func firstPauseShortened(isvc *v1beta1.InferenceService, d time.Duration) {
	isvc.Spec.Rollout.Groups[0].Canary.Steps[0].Pause.Duration = &metav1.Duration{Duration: d}
	isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps[0].Pause.Duration = &metav1.Duration{Duration: d}
}

// fixtureServingTimedBriefShort pauses five minutes, shorter than the ready
// timeout, so the pause can elapse under the loss before the wait stops the
// unit.
func fixtureServingTimedBriefShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingTimed(t)
	firstPauseShortened(isvc, 5*time.Minute)
	return dipped(t, isvc, in)
}

func fixtureServingAnalysisShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingAnalysis(t)
	return dipped(t, isvc, in)
}

// fixtureServingAnalysisBriefShort bakes five minutes, shorter than the
// ready timeout, so a passing sample past the bake can land under the loss.
func fixtureServingAnalysisBriefShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingAnalysis(t)
	firstPauseShortened(isvc, 5*time.Minute)
	return dipped(t, isvc, in)
}

// fixtureServingAnalysisOnlyPodShort is an analysis-gated 25 percent step
// of four engines whose one canary pod is lost and being rebuilt: no canary
// pod serves, the split rests on the stable revision, and the unit's pod
// view still carries the pod the rebuild replaces.
func fixtureServingAnalysisOnlyPodShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	steps := twoStepAnalysis(nil)
	steps[0].Capacity = intstr.FromString("25%")
	steps[0].Traffic = 25
	isvc, in := servingAnalysisOf(t, steps, map[string]int32{"new": 1, "old": 3})
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 3}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: {"new": 1, "old": 3}}
	mustReconcile(t, isvc, in) // the loss clocks the capacity wait
	return isvc, in
}

// fixtureServingAnalysisShortLate loses a canary pod five minutes after the
// gate's last conclusive sample, so the stall timeout elapses before the
// ready timeout of the loss.
func fixtureServingAnalysisShortLate(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingAnalysis(t)
	in.Now = in.Now.Add(5 * time.Minute)
	return dipped(t, isvc, in)
}

func fixtureServingAnalysisRollbackOnStallShortLate(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingAnalysisRollbackOnStall(t)
	in.Now = in.Now.Add(5 * time.Minute)
	return dipped(t, isvc, in)
}

func fixturePreHoldShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixturePreHold(t)
	return dipped(t, isvc, in)
}

// heldFinalShort walks a step list whose final step carries the given gate to
// 100% traffic behind that gate inside a three-hour window, then loses a
// canary pod behind the gate.
func heldFinalShort(t *testing.T, gate v1beta1.RolloutGroupStep, prep func(*ReconcileInputs)) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := heldFinal(t, gate, prep)
	evDrainingCapacityDropped(isvc, &in)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureDrainingHeldShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return heldFinalShort(t, v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}}, nil)
}

func fixtureDrainingHeldTimedBriefShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return heldFinalShort(t, v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}}, nil)
}

func fixtureDrainingHeldAnalysisBriefShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	gate := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}, Analysis: analysisGate(nil)}
	return heldFinalShort(t, gate, withSampler(analysis.Pass))
}

// fixtureServingManualPDShort is the prefill/decode split serving under its
// manual hold with a decoder canary pod lost.
func fixtureServingManualPDShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManualPD(t)
	evDecoderCapacityDropped(isvc, &in)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// evPromoteThenCapacityBack: the promote lands while the step's capacity is
// short, a pass holds it, and the lost pod serves again.
func evPromoteThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPromoteMatch(isvc, in)
	reconcileOnce(isvc, in)
	evCapacityReached(isvc, in)
}

func evDecoderPromoteThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPromoteMatch(isvc, in)
	reconcileOnce(isvc, in)
	evDecoderCapacityReached(isvc, in)
}

func evDrainingPromoteThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPromoteMatch(isvc, in)
	reconcileOnce(isvc, in)
	evDrainingCapacityReached(isvc, in)
}

// evPauseElapsedBrief: six minutes pass, past a five-minute timed pause and
// inside the ready timeout.
func evPauseElapsedBrief(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(6 * time.Minute)
}

func evPauseElapsedBriefThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPauseElapsedBrief(isvc, in)
	reconcileOnce(isvc, in)
	evCapacityReached(isvc, in)
}

// evPauseElapsedBriefThenRestartedPodBack: the timed pause elapsed under the
// loss, and the pod that died came back Ready two minutes before the pass,
// which moves the pause's anchor onto its readiness.
func evPauseElapsedBriefThenRestartedPodBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPauseElapsedBrief(isvc, in)
	reconcileOnce(isvc, in)
	in.CanaryRestartedAt = in.Now.Add(-2 * time.Minute)
	evCapacityReached(isvc, in)
}

// evSampleBakedBriefThenCapacityBack: a passing sample past the five-minute
// bake lands under the loss, a pass holds it, the lost pod serves again and
// the gate reads a passing sample on the next interval.
func evSampleBakedBriefThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evSample(analysis.Pass, 6*time.Minute)(isvc, in)
	reconcileOnce(isvc, in)
	evCapacityReached(isvc, in)
	withSampler(analysis.Pass)(in)
	in.Now = in.Now.Add(2 * time.Minute)
}

// setGroupPods writes the engine's ready pods (the primary view) and every
// pod of the engine and the decoder (the group view). A nil engineTotal means
// every engine pod is ready.
func setGroupPods(in *ReconcileInputs, engineReady, engineTotal, decoderTotal map[string]int32) {
	if engineTotal == nil {
		engineTotal = engineReady
	}
	in.PerRevisionPods = engineReady
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent:  engineTotal,
		v1beta1.DecoderComponent: decoderTotal,
	}
}

func evPromoteMatch(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	annotate(isvc, constants.RolloutPromoteAnnotation, in.CanaryRevisionHash)
}
func evPromoteStale(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.RolloutPromoteAnnotation, "stale")
}
func evForceMatch(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	annotate(isvc, constants.RolloutPromoteForceAnnotation, in.CanaryRevisionHash)
}
func evForceStale(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "stale")
}

// evForcePastReadyTimeout: the force lands once the capacity wait has already
// outlived the ready timeout.
func evForcePastReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evForceMatch(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evForceThenCapacity: the force opens the final step into its drain while
// the capacity is short, and the pass after counts the staged capacity up.
func evForceThenCapacity(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evForceMatch(isvc, in)
	reconcileOnce(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
}

func evResumeStale(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.RolloutResumeAnnotation, "old")
}

// evResumeOwnUntargeted names the unit's own stopped revision after the spec
// went back to the stable revision: the primary's replica reports the stable
// revision as its target again. evResumeOwnUntargetedRunClosed is the same
// value on a settled rollback, whose run has closed.
func evResumeOwnUntargeted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evResumeOwn(isvc, in)
	in.CanaryRevisionHash = "old"
}
func evResumeOwnUntargetedRunClosed(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRunLost(isvc, in)
	evResumeOwnUntargeted(isvc, in)
}
func evNewTarget(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.CanaryRevisionHash, in.TargetID = "newer", "t2"
	in.PerRevisionPods = map[string]int32{"old": 4}
}

// evNewTargetAtRunOpen presents the new target the way the controller does:
// the run layer reopens the run toward it and BindRun re-arms the unit before
// the executor's pass, so the pass sees the run's target as its own.
func evNewTargetAtRunOpen(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "newer", StableRevision: "old"},
	}
	g := rollout.CanaryGroup(isvc, rollout.Policies{})
	if err := BindRun(context.Background(), nil, isvc, g, RunOpen{}); err != nil {
		panic(err)
	}
	in.CanaryRevisionHash, in.TargetID = "newer", activeCanaryTargetID(isvc, g)
	in.PerRevisionPods = map[string]int32{"old": 4}
}

// The rejected revision is still draining when the new target appears.
func evNewTargetWhileDraining(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evNewTarget(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
}
func evNewTargetAtRunOpenWhileDraining(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evNewTargetAtRunOpen(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
}

// evOtherGroupRun: another group's retarget opened a fresh run for the whole
// service. The run layer pins a unit holding a rejected revision at its
// stable revision, so the unit's TargetID changes while its IR target is
// still the rejected revision and BindRun leaves it alone.
func evOtherGroupRun(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.RouterComponent, Revision: "rnew", StableRevision: "rold"},
		{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"},
	}
	in.TargetID = activeCanaryTargetID(isvc, rollout.CanaryGroup(isvc, rollout.Policies{}))
}

// evOtherUnitPush: another unit's push closed the run and a fresh run
// opened over the whole service. This unit is recorded at the target it
// already holds, so its target id does not change and BindRun keeps its
// record where it stands.
func evOtherUnitPush(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	reopenOverTheUnit(isvc, in, isvc.Status.Rollout.ActiveRun.DeepCopy())
}

// otherUnitPushNewSteps is evOtherUnitPush with this unit's step list edited
// in the same change: the run the push closed recorded the list the record
// ran under, the fresh run records steps, and the bind meets the kept record
// with the new list.
func otherUnitPushNewSteps(steps []v1beta1.RolloutGroupStep) func(*v1beta1.InferenceService, *ReconcileInputs) {
	return func(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
		closed := isvc.Status.Rollout.ActiveRun.DeepCopy()
		replaceRecordedSteps(isvc, steps)
		reopenOverTheUnit(isvc, in, closed)
	}
}

// reopenOverTheUnit closes the run as another unit's push does and opens a
// fresh one with this unit recorded at the target it already holds; closed
// is the run the push closed, handed to the bind with the open.
func reopenOverTheUnit(isvc *v1beta1.InferenceService, in *ReconcileInputs, closed *v1beta1.RolloutRun) {
	g := rollout.CanaryGroup(isvc, rollout.Policies{})
	run := isvc.Status.Rollout.ActiveRun
	run.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.RouterComponent, Revision: "rnew", StableRevision: "rold"},
		{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	}
	id := activeCanaryTargetID(isvc, g)
	// The id the first bind gave the record under the closed run.
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs != nil {
		cs.TargetID = id
	}
	run.RunID, run.OpenedAt = "reopened", metav1.NewTime(in.Now)
	if err := BindRun(context.Background(), nil, isvc, g, RunOpen{Closed: closed}); err != nil {
		panic(err)
	}
	in.TargetID = id
}

// otherGroupRunNewSteps is evOtherGroupRun with this unit's step list edited
// in the same change; the bind is handed the closed run and reads no record
// of a unit the fresh run records at its stable revision.
func otherGroupRunNewSteps(steps []v1beta1.RolloutGroupStep) func(*v1beta1.InferenceService, *ReconcileInputs) {
	return func(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
		closed := isvc.Status.Rollout.ActiveRun.DeepCopy()
		replaceRecordedSteps(isvc, steps)
		evOtherGroupRun(isvc, in)
		if err := BindRun(context.Background(), nil, isvc, rollout.CanaryGroup(isvc, rollout.Policies{}), RunOpen{Closed: closed}); err != nil {
			panic(err)
		}
	}
}
func evReplicasUp(_ *v1beta1.InferenceService, in *ReconcileInputs) { in.DesiredReplicas = 8 }
func evCapacityDropped(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 2}
}

func evDrainingCapacityDropped(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
}

// evDrainingCapacityDroppedPastTheWindow: the drain window has elapsed and a
// canary pod is gone when the release would be read.
func evDrainingCapacityDroppedPastTheWindow(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evClockElapsed(isvc, in)
	evDrainingCapacityDropped(isvc, in)
}

// evDrainingCapacityReached: every staged canary instance serves again.
func evDrainingCapacityReached(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
}

// evDrainingCapacityDroppedDeeper: a second canary pod is lost from a drain
// already short of one.
func evDrainingCapacityDroppedDeeper(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
}

// evDrainingCapacityBack: a canary pod of the drain was lost for a pass and
// every staged canary instance serves again.
func evDrainingCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDrainingCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	evDrainingCapacityReached(isvc, in)
}

// evDrainingDipThenReadyTimeout: a canary pod of the drain is lost and stays
// lost past the ready timeout, clocked from the dip.
func evDrainingDipThenReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDrainingCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evReplacementReady: the released instance's replacement is Ready on the
// canary revision while the stable instance it replaces still serves.
func evReplacementReady(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 4, "old": 1}
}

// evLastInstanceRolled: nothing serves the stable revision any more.
func evLastInstanceRolled(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 4}
}

// evLastInstanceLeftShort: the released Instance's old pod left before its
// replacement serves, as RecreatePod rolls it; nothing serves the stable
// revision and the target is one Instance short.
func evLastInstanceLeftShort(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3}
}

// evDecoderLastInstanceLeftShort: the engine's cutover landed and the
// decoder's released Instance is between its old pod and its replacement.
func evDecoderLastInstanceLeftShort(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 4}
	decoderServes(in, 3, 0, true)
}

// evDecoderLastInstanceRolled: every Instance of both members serves its
// target revision.
func evDecoderLastInstanceRolled(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 4}
	decoderServes(in, 4, 0, true)
}

// evCanaryPodLost: a canary pod is lost after the cutover completed.
func evCanaryPodLost(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3}
}

// evCutoverReadyTimeout: the pass after the release finds the released
// Instances rolling and clocks their wait; the ready timeout then elapses
// with them still off the new revision.
func evCutoverReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evCutoverUnpausePastReadyTimeout: the wait for the released Instances is
// clocked, the operator pauses, the ready timeout elapses under the pause
// and the pause is removed.
func evCutoverUnpausePastReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	reconcileOnce(isvc, in)
	evUnpausePastReadyTimeout(isvc, in)
}

// evCutoverPause: the wait for the released Instances is clocked, then the
// operator pauses; the pass under test is the paused one.
func evCutoverPause(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	reconcileOnce(isvc, in)
	evPause(isvc, in)
}
func evClockElapsed(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Hour)
}

// evRestartInSoak: the soak since the split first served has elapsed, but a
// canary pod died and came back half a soak ago.
func evRestartInSoak(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Hour)
	in.CanaryRestartedAt = in.Now.Add(-30 * time.Minute)
}

// evRestartSoaked: a canary pod died and came back inside the step, and has
// served a full soak since.
func evRestartSoaked(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Hour)
	in.CanaryRestartedAt = in.Now.Add(-61 * time.Minute)
}

// evPromoteAfterRestartInSoak: the operator promotes while the restarted
// canary pod is still inside its soak.
func evPromoteAfterRestartInSoak(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRestartInSoak(isvc, in)
	evPromoteMatch(isvc, in)
}

// evCanaryRestarted: a canary pod died and came back a minute into the
// step; the kubelet has it serving again.
func evCanaryRestarted(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.CanaryRestartedAt = in.Now
	in.Now = in.Now.Add(time.Minute)
}
func evRejectedPodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"old": 4}
}

// evPrimaryReverted: the engine is back on stable while a decoder pod still
// exists on the decoder's rejected revision; the group view counts it whether
// or not it is ready.
func evPrimaryReverted(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	setGroupPods(in, map[string]int32{"old": 4}, nil, map[string]int32{"dec-old": 3, "dec-new": 1})
}
func evGroupReverted(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	setGroupPods(in, map[string]int32{"old": 4}, nil, map[string]int32{"dec-old": 4})
}

// evPrimaryRejectedPodUnready: every ready engine pod is on stable, but an
// engine pod on the rejected revision still exists, not ready.
func evPrimaryRejectedPodUnready(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	setGroupPods(in, map[string]int32{"old": 4}, map[string]int32{"old": 4, "new": 1}, map[string]int32{"dec-old": 4})
}

// evMemberStableUnknown: the decoder still has a rejected pod but no stable
// identity on record, so it is sent no revert signal and is not waited on.
func evMemberStableUnknown(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPrimaryReverted(isvc, in)
	in.GroupStableRevisionHashes[v1beta1.DecoderComponent] = ""
}

// evDecoderCanaryCrashed: the decoder's canary pod is in a crash loop after
// its Instance served; the dispatch hands the first crash it found on any
// member to the pass.
func evDecoderCanaryCrashed(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Crash = &CanaryCrash{Component: v1beta1.DecoderComponent, PodName: "svc-decoder-1-default-0", Detail: "Error (exit 1)"}
}

// evCanaryPodDeleted: a canary pod is deleted by hand a minute into the
// step. The pass reads the pod on its way out, its runner stopped by the
// kubelet, and sees the dip.
func evCanaryPodDeleted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(time.Minute)
	in.Crash = deletedCanaryPodReading(isvc, in.Now)
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 2}
}
func evRunLost(_ *v1beta1.InferenceService, in *ReconcileInputs) { in.RunActive = false }
func evRunLostAfterSoak(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.RunActive = false
	in.Now = in.Now.Add(2 * time.Hour)
}
func evNothing(*v1beta1.InferenceService, *ReconcileInputs) {}

// evUnpause: the rollout was paused for a pass and the pause is cleared; the
// pass under test is the first one after it.
func evUnpause(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPause(isvc, in)
	if _, err := Reconcile(context.Background(), *in); err != nil {
		panic(err)
	}
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
}

// evResumeOtherUnit: the resume names the revision another unit's canary
// carries. The router gets its own canary group in the pinned plan and a
// record on that revision, so the engine's pass must leave the verb to it.
func evResumeOtherUnit(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	group := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: &v1beta1.GroupCanary{Steps: twoStep()}}
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, group)
	run := isvc.Status.Rollout.ActiveRun
	run.Plan.Groups = append(run.Plan.Groups, v1beta1.RolloutRunGroup{Source: v1beta1.RolloutPlanSourceInline, Group: group})
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.RouterComponent, &v1beta1.CanaryStatus{TargetID: "rt1", CanaryRevisionHash: "rnew", StableRevisionHash: "rold"})
	annotate(isvc, constants.RolloutResumeAnnotation, "rnew")
}

// evPlanDrift: the spec's ladder is edited under the pinned run; the pinned
// plan is what executes, so the edit changes nothing until a repin.
func evPlanDrift(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	isvc.Spec.Rollout.Groups[0].Canary.Steps[0].Traffic = 30
}

// evPromoteReshown / evForceReshown: the verb lands, the pass applies it, and
// a lagging cache shows the same value again on the next pass.
func evPromoteReshown(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPromoteMatch(isvc, in)
	reconcileOnce(isvc, in)
	evPromoteMatch(isvc, in)
}
func evForceReshown(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evForceMatch(isvc, in)
	reconcileOnce(isvc, in)
	evForceMatch(isvc, in)
}

// evRollbackReshown: the request lands and is applied; the controller has
// not removed it yet when the next pass reads it.
func evRollbackReshown(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRollback(isvc, in)
	reconcileOnce(isvc, in)
}

// evDoneRollingRollbackStableEmpty: the request lands at the sentinel while
// the released instance restarts in place, so no pod of the stable revision
// serves and the instance's replacement is not up yet.
func evDoneRollingRollbackStableEmpty(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3}
	evRollback(isvc, in)
}

// evRollbackAfterRestart: a canary pod died once and came back a minute
// before the operator rolls back; the kubelet has it serving again.
func evRollbackAfterRestart(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evCanaryRestarted(isvc, in)
	evRollback(isvc, in)
}

// evDrainingRollbackStableEmpty: the request lands in the drain while the
// held stable instance is gone.
func evDrainingRollbackStableEmpty(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2}
	evRollback(isvc, in)
}

// evRunAdopted: the run layer adopts the in-flight ladder, binding a record
// that carries no target id to the run's id without a reset.
func evRunAdopted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).TargetID = ""
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: in.CanaryRevisionHash, StableRevision: "old"},
	}
	g := rollout.CanaryGroup(isvc, rollout.Policies{})
	if err := BindRun(context.Background(), nil, isvc, g, RunOpen{Adopted: true}); err != nil {
		panic(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, g)
}

// Record shapes the controller repairs in place: a status missing a field,
// or one written by another writer.
func evRecordNoTargetID(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).TargetID = ""
}
func evRecordStableEqualsCanary(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	cs.StableRevisionHash = cs.CanaryRevisionHash
}
func evRecordNoStable(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StableRevisionHash = ""
}
func evRecordNegativeStep(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CurrentStep = -1
}
func evPhaseFailedNoMarker(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).Failed = nil
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseFailed)
}

// evCapacityBack: the split dipped for a pass and the count is back at the
// staged number.
func evCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
}

// evDipThenReadyTimeout: the split dipped and stays short past the ready
// timeout, clocked from the dip.
func evDipThenReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evCapacityDropped(isvc, in)
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evUnpauseAfterSoak: the pause outlasted the step's soak.
func evUnpauseAfterSoak(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPause(isvc, in)
	in.Now = in.Now.Add(2 * time.Hour)
	reconcileOnce(isvc, in)
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
}

// evUnpauseDeepPastReadyTimeout: the pause at its deeper depth, which
// holds the rebuild as well, outlasted the ready timeout of a capacity wait
// that began before it.
func evUnpauseDeepPastReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	annotate(isvc, constants.PausedRolloutAnnotation, constants.PausedRolloutFreezeValue)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	reconcileOnce(isvc, in)
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
}

// evUnpausePastReadyTimeoutThenCapacityBack: the first pass after the pause
// finds the pod still down, and the pod serves again on the next.
func evUnpausePastReadyTimeoutThenCapacityBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evUnpausePastReadyTimeout(isvc, in)
	reconcileOnce(isvc, in)
	evCapacityReached(isvc, in)
}

// evUnpausePastReadyTimeoutThenReadyTimeout: the pod stays down for a whole
// ready timeout after the pause ended.
func evUnpausePastReadyTimeoutThenReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evUnpausePastReadyTimeout(isvc, in)
	reconcileOnce(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}
func evReplicasDown(_ *v1beta1.InferenceService, in *ReconcileInputs) { in.DesiredReplicas = 2 }

// evSampleAtLimitStableEmpty: the breach at the limit lands while the stable
// revision runs no Instance under the held floor.
func evSampleAtLimitStableEmpty(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evSampleAtLimit(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 2}
}

// The three ways the gate cannot read: no sampler wired, a source that
// cannot be built, and no fresh sample.
func evNoSampler(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Minute)
	in.Sampler = nil
}
func evSourceError(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Minute)
	in.Prometheus = &v1beta1.AnalysisPrometheus{AuthRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "token"}, Key: "token"}}
}
func evNoFreshSample(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Minute)
	in.Sampler = missingSample{}
}

// evOpenDrainCapacityReached: every staged canary instance of a short drain
// serves again, on a pass with no fresh sample for its open metric gate.
func evOpenDrainCapacityReached(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evNoFreshSample(isvc, in)
	evDrainingCapacityReached(isvc, in)
}

// evShortDrainStalled: the open gate of a short drain inside its window
// reads an inconclusive sample past the stall timeout, which runs from the
// passing sample a minute before the loss, and before the capacity wait the
// loss clocked reaches the ready timeout.
func evShortDrainStalled(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evSample(analysis.Inconclusive, cellReadyTimeout-30*time.Second)(isvc, in)
}

// evShortElapsedDrainStalled is the same read on the short drain past its
// window, whose fixture is eleven minutes into the capacity wait and twelve
// past its last conclusive sample.
func evShortElapsedDrainStalled(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evSample(analysis.Inconclusive, 3*time.Minute+30*time.Second)(isvc, in)
}

// evDrainingCanaryPodDeleted: a canary pod of the drain is deleted by hand a
// minute in; evDrainingCanaryPodDeletedDeeper takes a second one from a
// drain already short.
func evDrainingCanaryPodDeleted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(time.Minute)
	in.Crash = deletedCanaryPodReading(isvc, in.Now)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
}
func evDrainingCanaryPodDeletedDeeper(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evDrainingCanaryPodDeleted(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
}

// evRetargetObserved: the pinned run retargets the unit and the dispatch
// observes the new target; evRetargetWithoutRun observes it with no run
// pinned.
func evRetargetObserved(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	}
	in.CanaryRevisionHash, in.TargetID = "new", "t1"
}
func evRetargetWithoutRun(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRetargetObserved(isvc, in)
	in.RunActive = false
}

// evTargetReverted: the run closed with nothing to roll because the spec
// returned to the stable revision, which every Instance already runs; the
// pass under test is the executor's on that close.
func evTargetReverted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	isvc.Status.Rollout.ActiveRun = nil
	in.RunActive = false
	in.TargetID = ""
	in.CanaryRevisionHash = "old"
	in.PerRevisionPods = map[string]int32{"old": 4}
}

// takenBackRun replaces the run with the one the run layer opens when the
// operator sets the spec back to the stable revision while an Instance still
// runs another: every member is recorded at its stable revision. The bind
// runs the way the controller runs it and leaves the record alone, since the
// run offers the unit no target; the pass under test reads the stable
// revision as the target the run names.
func takenBackRun(isvc *v1beta1.InferenceService, in *ReconcileInputs, targets ...v1beta1.RolloutRunTarget) {
	run := isvc.Status.Rollout.ActiveRun
	run.TargetRevisions = targets
	run.RunID, run.OpenedAt = "reopened", metav1.NewTime(in.Now)
	g := rollout.CanaryGroup(isvc, rollout.Policies{})
	if err := BindRun(context.Background(), nil, isvc, g, RunOpen{}); err != nil {
		panic(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, g)
	in.CanaryRevisionHash, in.StableRevisionHash = "old", "old"
	in.CanaryPairingProtocol = in.StablePairingProtocol
}

// evTargetTakenBack: the operator set the spec back to the stable revision
// while an Instance still runs the canary one; three Instances serve the
// stable revision and the trailing one's pod does not serve.
func evTargetTakenBack(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	takenBackRun(isvc, in, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	in.PerRevisionPods = map[string]int32{"old": 3}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods}
}

// evIdleTrailing: a unit with no record sits out the run that records it at
// its stable revision, after a push the operator took back; its phase read
// RollingBack on the last pass and a pod still runs the revision the run
// does not record.
func evIdleTrailing(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRollingBack)
	in.PerRevisionPods = map[string]int32{"old": 3, "new": 1}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods}
}

// evIdleLanded is the same unit once every pod runs the recorded revision.
func evIdleLanded(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRollingBack)
	in.PerRevisionPods = map[string]int32{"old": 4}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods}
}

// evTargetTakenBackStableNotServing is the same push back read while no pod
// of the stable revision serves yet: the Instance released at the cutover
// is still coming back and the rest serve the canary revision.
func evTargetTakenBackStableNotServing(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	takenBackRun(isvc, in, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	in.PerRevisionPods = map[string]int32{"new": 3}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods}
}

// evTargetTakenBackWhileDraining is the push back read while a rejected
// revision still drains.
func evTargetTakenBackWhileDraining(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	takenBackRun(isvc, in, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods}
}

// evTargetTakenBackPD is the push back on a prefill/decode unit: both
// members are recorded at their stable revisions, the engine's trailing
// Instance does not serve and the decoder is whole on its stable revision.
func evTargetTakenBackPD(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	takenBackRun(isvc, in,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	)
	in.PerRevisionPods = map[string]int32{"old": 3}
	in.Secondaries[v1beta1.DecoderComponent] = MemberRevisions{
		CanaryRevisionHash: "decold", StableRevisionHash: "decold",
		CanaryPairingProtocol: pdStableProtocol, StablePairingProtocol: pdStableProtocol,
		ReadyCanaryCapacity: 4, DesiredReplicas: 4,
	}
	decoderPods := map[string]int32{"decold": 4}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: decoderPods}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods, v1beta1.DecoderComponent: decoderPods}
}

// The verbs that reach a park with no run pinned.
func evResumeOwnRunLost(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRunLost(isvc, in)
	evResumeOwn(isvc, in)
}
func evRollbackRunLost(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evRunLost(isvc, in)
	evRollback(isvc, in)
}

// evDoneCanaryPodDeleted: a canary pod is deleted by hand after the cutover
// completed.
func evDoneCanaryPodDeleted(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(time.Minute)
	in.Crash = deletedCanaryPodReading(isvc, in.Now)
	in.PerRevisionPods = map[string]int32{"new": 3}
}

// evSampleAtLimitStableEmptyDraining: the breach at the limit lands at 100%
// while the held stable instance is gone.
func evSampleAtLimitStableEmptyDraining(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evSampleAtLimit(isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 3}
}

// evBakeElapsedNoSample: the bake window elapsed with no fresh sample to read
// it with.
func evBakeElapsedNoSample(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(2 * time.Hour)
	in.Sampler = missingSample{}
}

// finalStepOnly is a list of the final step alone, so a kept index lands on
// a step at 100 percent; finalStepHeldOnly is the same with a bare pause.
func finalStepOnly() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}
}

// longerSteps is a longer list whose step at the record's index carries no
// more traffic than the recorded weight, so the clamp sets no hold.
func longerSteps() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 0, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// longerTimedSteps is longerSteps with a timed wait on each step, so a timed
// step lands on a timed step at no more traffic.
func longerTimedSteps() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 25, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}},
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// tightenedAnalysisSteps keeps the metric gate on the first step at less
// traffic than the weight on record, so the clamp lowers the split and sets
// no hold.
func tightenedAnalysisSteps() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 25, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}, Analysis: analysisGate(nil)},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// evRepinShorter: the list is repinned to its final step alone, so the index
// clamps onto a step at the recorded weight; evRepinShorterHeld is the same
// with a bare pause on that step.
func evRepinShorter(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, finalStepOnly())
}
func evRepinShorterHeld(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, finalStepHeldOnly())
}

// evRepinLonger: a longer list whose step at the record's index carries no
// more traffic than the recorded weight, so the clamp sets no hold.
func evRepinLonger(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, longerSteps())
}

// evRepinRaise: the clamped step would raise traffic above the recorded
// weight, so the clamp sets the pre-step hold.
func evRepinRaise(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, finalStepOnly())
}

// evRepinLongerTimed: evRepinLonger with a timed wait on the clamped step,
// so a timed step clamps onto a timed step at no more traffic.
func evRepinLongerTimed(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, longerTimedSteps())
}

// evRepinTightenAnalysis: the step list is repinned with the metric gate
// kept on its first step at less traffic than the weight on record, so the
// clamp lowers the split and sets no hold.
func evRepinTightenAnalysis(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, tightenedAnalysisSteps())
}

// evRepinPastDone: a unit that finished under the old ladder is repinned
// onto a longer one; done stays done at the new ladder's length.
func evRepinPastDone(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	repinLadder(isvc, threeStep())
}

// evResumeReshownAcrossSecondPark: the resume lands and re-arms the park, the
// re-armed step's capacity wait outlives the ready timeout and parks the
// unit again, and a lagging cache then shows the same resume once more.
func evResumeReshownAcrossSecondPark(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evResumeOwn(isvc, in)
	reconcileOnce(isvc, in) // the resume starts the unit again at its step
	in.PerRevisionPods = map[string]int32{"old": 4}
	reconcileOnce(isvc, in) // the re-armed step clocks its capacity wait
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	reconcileOnce(isvc, in) // the wait outlives the timeout: a second park
	evResumeOwn(isvc, in)
}

// withOtherUnit adds a router unit to the plan, run and spec alike, carrying
// the given record and phase, so a cell observes the engine unit's pass
// beside another unit's canary.
func withOtherUnit(isvc *v1beta1.InferenceService, cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase) {
	g := unitGroup(v1beta1.RouterComponent)
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, g)
	if isvc.Status.Rollout != nil && isvc.Status.Rollout.ActiveRun != nil {
		isvc.Status.Rollout.ActiveRun.Plan.Groups = append(isvc.Status.Rollout.ActiveRun.Plan.Groups,
			v1beta1.RolloutRunGroup{Source: v1beta1.RolloutPlanSourceInline, Group: g})
	}
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.RouterComponent, cs)
	setPhase(isvc, v1beta1.RouterComponent, phase)
}

// evRollbackOtherUnitLive: the request arrives while the router unit serves
// a canary of its own.
func evRollbackOtherUnitLive(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	withOtherUnit(isvc, &v1beta1.CanaryStatus{CanaryRevisionHash: "r2", StableRevisionHash: "r1"}, v1beta1.RolloutPhaseCanarying)
	evRollback(isvc, in)
}

// evRollbackOtherUnitHolds: the visible request is the one the router unit
// applied; it holds its rollback.
func evRollbackOtherUnitHolds(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	withOtherUnit(isvc, &v1beta1.CanaryStatus{
		CanaryRevisionHash: "r2", StableRevisionHash: "r1", RolledBackRevisionHash: "r2", RollbackRequested: true,
	}, v1beta1.RolloutPhaseRolledBack)
	evRollback(isvc, in)
}

// evRollbackOtherUnitRejected: the router unit rolled back on its own
// (analysis); the request is fresh.
func evRollbackOtherUnitRejected(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	withOtherUnit(isvc, &v1beta1.CanaryStatus{
		CanaryRevisionHash: "r2", StableRevisionHash: "r1", RolledBackRevisionHash: "r2",
	}, v1beta1.RolloutPhaseRolledBack)
	evRollback(isvc, in)
}

func TestReconcileCells(t *testing.T) {
	const (
		idle        = rollout.CanaryStateIdle
		staging     = rollout.CanaryStateStaging
		serving     = rollout.CanaryStateServing
		preHold     = rollout.CanaryStatePreHold
		draining    = rollout.CanaryStateDraining
		done        = rollout.CanaryStateDone
		rollingBack = rollout.CanaryStateRollingBack
		rolledBack  = rollout.CanaryStateRolledBack
		failed      = rollout.CanaryStateFailed
	)
	cells := []cell{
		// pause: the executor observes and writes nothing.
		{"canary/Idle/pause", fixtureIdle, evPause, cellWant{state: idle}},
		{"canary/Staging/pause", fixtureStaging, evPause, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/pause", fixtureServingManual, evPause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/pause", fixturePreHold, evPause, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining/pause", fixtureDraining, evPause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/pause", fixtureDrainingShort, evPause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Failed[release]/pause", fixtureFailedAtTheRelease, evPause, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Done/pause", fixtureDone, evPause, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done[rolling]/pause", fixtureDoneRolling, evPause, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2}},
		{"canary/RollingBack/pause", fixtureRollingBack, evPause, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/pause", fixtureRolledBack, evPause, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/pause", fixtureFailed, evPause, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// promote
		{"canary/Idle/promote", fixtureIdle, evPromoteMatch, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Staging/promote", fixtureStaging, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/promote[match]", fixtureServingManual, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving/promote[stale]", fixtureServingManual, evPromoteStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/promote", fixtureServingTimed, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/PreHold/promote", fixturePreHold, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		// An ungated final step has no gate for a promote to open: the hold on capacity keeps
		// it live, unconsumed, for the release to record.
		{"canary/Draining[capacityShort]/promote", fixtureDrainingShort, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Done/promote", fixtureDone, evPromoteMatch, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/RolledBack/promote", fixtureRolledBack, evPromoteMatch, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/promote", fixtureFailed, evPromoteMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[release]/promote", fixtureFailedAtTheRelease, evPromoteMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		// A final gate short of its capacity is not reached by a promote: the capacity
		// gate in front of it holds, and the promote stays for the pass that meets it.
		{"canary/Staging[final]/promote", fixtureStagingFinal, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// promoteForce: a promote that also lifts the step's capacity wait. It applies
		// at every step of an armed ladder, capacity met or not; where the ladder is
		// held (a park, a rollback, a pause) it is consumed with the reason.
		{"canary/Idle/promoteForce", fixtureIdle, evForceMatch, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Staging/promoteForce", fixtureStaging, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Staging/promoteForce[stale]", fixtureStaging, evForceStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/promoteForce[match]", fixtureServingManual, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving/promoteForce[stale]", fixtureServingManual, evForceStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/promoteForce", fixtureServingTimed, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/PreHold/promoteForce", fixturePreHold, evForceMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		// An ungated final step keeps its drain open under the force: no clock, no
		// park, and the force stays live until the completion edge records it.
		{"canary/Draining/promoteForce", fixtureDraining, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/promoteForce", fixtureDrainingShort, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/promoteForce[pastTimeout]", fixtureDrainingShort, evForcePastReadyTimeout, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M]/promoteForce", fixtureDrainingHeld, evForceMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		// A forced final gate opens into its drain with no canary pod serving: the stable
		// revision carries everything, and the force stays live until the release.
		{"canary/Staging[final]/promoteForce", fixtureStagingFinal, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Done/promoteForce", fixtureDone, evForceMatch, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done[rolling]/promoteForce", fixtureDoneRolling, evForceMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/RollingBack/promoteForce", fixtureRollingBack, evForceMatch, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/RolledBack/promoteForce", fixtureRolledBack, evForceMatch, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Failed/promoteForce", fixtureFailed, evForceMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Failed[stableMissing]/promoteForce", fixtureFailedStableMissing, evForceMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Failed[release]/promoteForce", fixtureFailedAtTheRelease, evForceMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		// rollback
		{"canary/Idle/rollback", fixtureIdle, evRollback, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable, consume: []string{constants.RolloutRollbackAnnotation}}},
		{"canary/Staging/rollback", fixtureStaging, evRollback, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Serving/rollback", fixtureServingManual, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/PreHold/rollback", fixturePreHold, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Draining/rollback", fixtureDraining, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort]/rollback", fixtureDrainingShort, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Done/rollback", fixtureDone, evRollback, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, consume: []string{constants.RolloutRollbackAnnotation}}},
		// the released floor is still rolling, so the cutover has not landed: the operator's rollback
		// records the rejection and returns every member to its stable revision. The record keeps the
		// sentinel, and the request stays in place, inert behind the recorded rejection.
		{"canary/Done[rolling]/rollback", fixtureDoneRolling, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		{"canary/Done[rolling]/rollback[reshown]", fixtureDoneRolling, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		// the released instance restarts in place, so no pod of the stable revision serves: the
		// operator's rollback proceeds all the same, with the warning, and rebuilds every instance onto it
		{"canary/Done[rolling]/rollback[stableEmpty]", fixtureDoneRolling, evDoneRollingRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		// a canary pod that died once and came back on the way changes nothing about the rollback
		{"canary/Done[rolling]/rollback[restartOnce]", fixtureDoneRolling, evRollbackAfterRestart, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		// a revert begun at the sentinel runs like any other: a pause echoes it so the controller keeps
		// the replica's revert signal, a lost run is adopted around it, and it reads complete once no
		// pod of the rejected revision remains
		{"canary/RollingBack[cutover]/pause", fixtureRollingBackFromCutover, evPause, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		{"canary/RollingBack[cutover]/resync", fixtureRollingBackFromCutover, evNothing, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		{"canary/RollingBack[cutover]/runLost", fixtureRollingBackFromCutover, evRunLost, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 2, active: true, rolledBk: true}},
		{"canary/RollingBack[cutover]/rejectedPodsGone", fixtureRollingBackFromCutover, evRejectedPodsGone, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, step: 2, active: true, rolledBk: true}},
		{"canary/RolledBack/rollback", fixtureRolledBack, evRollback, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/rollback", fixtureFailed, evRollback, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// the park at the release still has canary pods to drain, so its rollback drains first
		{"canary/Failed[release]/rollback", fixtureFailedAtTheRelease, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		// A park for a missing stable revision already carries the rejection the
		// request asked for: the request is refused and handed back, the park unmoved.
		{"canary/Failed[stableMissing]/rollback", fixtureFailedStableMissing, evRollback, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutRollbackAnnotation}}},
		// rollback beside another unit: a request a unit holds, or one another
		// unit's canary can apply, is that unit's; a request no unit can act on
		// is removed; a unit rolled back on its own holds no request.
		{"canary/Idle/rollback[otherUnitLive]", fixtureIdle, evRollbackOtherUnitLive, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/rollback[otherUnitHolds]", fixtureIdle, evRollbackOtherUnitHolds, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/rollback[otherUnitRejected]", fixtureIdle, evRollbackOtherUnitRejected, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable, consume: []string{constants.RolloutRollbackAnnotation}}},
		{"canary/Staging/rollback[otherUnitHolds]", fixtureStaging, evRollbackOtherUnitHolds, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/rollback[otherUnitRejected]", fixtureStaging, evRollbackOtherUnitRejected, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Done/rollback[otherUnitLive]", fixtureDone, evRollbackOtherUnitLive, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/rollback[otherUnitHolds]", fixtureDone, evRollbackOtherUnitHolds, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		// resume: honored at a park it names; everywhere else, and for a hash
		// no canary carries, consumed and ignored.
		{"canary/Idle/resume", fixtureIdle, evResumeStale, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Staging/resume", fixtureStaging, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Staging/resume[stale]", fixtureStaging, evResumeStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving/resume", fixtureServingManual, evResumeOwn, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving/resume[stale]", fixtureServingManual, evResumeStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/PreHold/resume", fixturePreHold, evResumeOwn, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining/resume", fixtureDraining, evResumeOwn, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[capacityShort]/resume", fixtureDrainingShort, evResumeOwn, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Done/resume", fixtureDone, evResumeOwn, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Done/resume[stale]", fixtureDone, evResumeStale, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/RollingBack/resume", fixtureRollingBack, evResumeOwn, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/RolledBack/resume", fixtureRolledBack, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/RolledBack/resume[stale]", fixtureRolledBack, evResumeStale, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed/resume", fixtureFailed, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed/resume[stale]", fixtureFailed, evResumeStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing]/resume", fixtureFailedStableMissing, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		// resume[untargeted]: the value names the stopped revision, but the spec went
		// back to the stable revision and no member targets it; nothing is left to
		// re-enter, so the verb is refused and the hold stays.
		{"canary/RolledBack/resume[untargeted]", fixtureRolledBack, evResumeOwnUntargetedRunClosed, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed/resume[untargeted]", fixtureFailed, evResumeOwnUntargeted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing]/resume[untargeted]", fixtureFailedStableMissing, evResumeOwnUntargeted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[release]/resume", fixtureFailedAtTheRelease, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		// new target
		{"canary/Staging/newTarget", fixtureStaging, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/newTarget", fixtureServingManual, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/PreHold/newTarget", fixturePreHold, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining/newTarget", fixtureDraining, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[capacityShort]/newTarget", fixtureDrainingShort, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Done/newTarget", fixtureDone, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Done[rolling]/newTarget", fixtureDoneRolling, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/RollingBack/newTarget", fixtureRollingBack, evNewTargetWhileDraining, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/RollingBack/newTarget[runOpen]", fixtureRollingBack, evNewTargetAtRunOpenWhileDraining, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/RolledBack/newTarget", fixtureRolledBack, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/RolledBack/newTarget[runOpen]", fixtureRolledBack, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// A run another group opened offers the held unit no target: the hold stays.
		{"canary/RollingBack/newTarget[otherGroup]", fixtureRollingBack, evOtherGroupRun, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/newTarget[otherGroupHoldOrTighten]", fixtureRollingBack, otherGroupRunNewSteps(longerSteps()), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/newTarget[otherGroupRaise]", fixtureRollingBack, otherGroupRunNewSteps(finalStepOnly()), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/newTarget[otherGroup]", fixtureRolledBack, evOtherGroupRun, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/newTarget[otherGroupHoldOrTighten]", fixtureRolledBack, otherGroupRunNewSteps(longerSteps()), cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/newTarget[otherGroupRaise]", fixtureRolledBack, otherGroupRunNewSteps(finalStepOnly()), cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/newTarget", fixtureFailed, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Failed[stableMissing]/newTarget", fixtureFailedStableMissing, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Failed[release]/newTarget", fixtureFailedAtTheRelease, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// replicas: more capacity to stage holds the step where it is.
		{"canary/Serving/replicasUp", fixtureServingManual, evReplicasUp, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		// run lost: the canary holds where it is; even an elapsed soak does not advance it.
		// A revert keeps draining (the run layer adopts it in place) and a settled hold stays settled.
		{"canary/Serving/runLost", fixtureServingManual, evRunLost, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/runLost", fixtureServingTimed, evRunLostAfterSoak, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining[capacityShort]/runLost", fixtureDrainingShort, evRunLost, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/RollingBack/runLost", fixtureRollingBack, evRunLost, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/runLost", fixtureRolledBack, evRunLost, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// capacity reached
		{"canary/Staging/capacityReached", fixtureStaging, evCapacityReached, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Failed/capacityReached", fixtureFailed, evCapacityReached, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// the capacity a held release waited for is back: the pass reads it and releases
		{"canary/Draining[capacityShort]/capacityReached", fixtureDrainingShort, evDrainingCapacityReached, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		// inside the window the capacity back resumes the drain; a park is not re-evaluated by it
		{"canary/Draining[capacityShort,inWindow]/capacityReached", fixtureDrainingShortInWindow, evDrainingCapacityReached, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Failed[release]/capacityReached", fixtureFailedAtTheRelease, evDrainingCapacityReached, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		// capacity dropped: a serving split keeps its phase and weight; a drain runs on, and past
		// its window the release waits for the capacity with the stable instance still held.
		{"canary/Serving/capacityDropped", fixtureServingManual, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/capacityDropped", fixturePreHold, evCapacityDropped, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining/capacityDropped", fixtureDraining, evDrainingCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/capacityDropped[drainElapsed]", fixtureDraining, evDrainingCapacityDroppedPastTheWindow, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// a further canary pod lost while the capacity is already short deepens a wait that is
		// already clocked: the step and its clock stay, and the split follows the pods that serve
		{"canary/Staging/capacityDropped", fixtureStagingServing, evCapacityDropped, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/capacityDropped", fixtureStagingFinalServing, evCapacityDropped, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// One unavailable instance spends the allowance. The step explains the wait until its readiness timeout.
		{"canary/Staging/budgetSpent", fixtureStaging, evBudgetSpent, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/budgetSpent[again]", fixtureStagingBudgetHeld, evBudgetSpent, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/budgetSpent[admitted]", fixtureStagingBudgetHeld, evBudgetAdmitted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/budgetSpent[thenReadyTimeout]", fixtureStagingBudgetHeld, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Staging[final]/budgetSpent", fixtureStagingFinal, evBudgetSpent, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/capacityDropped", fixtureDrainingShortInWindow, evDrainingCapacityDroppedDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/capacityDropped", fixtureDrainingShort, evDrainingCapacityDroppedDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// a canary pod lost after the cutover completed is the workload's repair, not a canary state
		{"canary/Done/capacityDropped", fixtureDone, evCanaryPodLost, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		// canary crashed: a pod that served and keeps dying parks a live ladder at its step, whatever
		// the counts say now; a hold, a revert and a finished cutover are not moved by it.
		{"canary/Idle/canaryCrashed", fixtureIdle, evCanaryCrashed, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Staging/canaryCrashed", fixtureStaging, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving/canaryCrashed", fixtureServingManual, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[T]/canaryCrashed", fixtureServingTimed, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/PreHold/canaryCrashed", fixturePreHold, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Draining/canaryCrashed", fixtureDraining, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[capacityShort]/canaryCrashed", fixtureDrainingShort, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed[release]/canaryCrashed", fixtureFailedAtTheRelease, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Done/canaryCrashed", fixtureDone, evCanaryCrashed, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done[rolling]/canaryCrashed", fixtureDoneRolling, evCanaryCrashed, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/RollingBack/canaryCrashed", fixtureRollingBack, evCanaryCrashed, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/canaryCrashed", fixtureRolledBack, evCanaryCrashed, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/canaryCrashed", fixtureFailed, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// canary pod deleted: a pod on its way out is a loss, so the step keeps its phase and
		// weight like any dip, and a held split stays held.
		{"canary/Staging/canaryPodDeleted", fixtureStaging, evCanaryPodDeleted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/canaryPodDeleted", fixtureServingManual, evCanaryPodDeleted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/canaryPodDeleted", fixturePreHold, evCanaryPodDeleted, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		// rejected pods gone
		{"canary/RollingBack/rejectedPodsGone", fixtureRollingBack, evRejectedPodsGone, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// rejected pods gone in a two-member unit: the rollback completes for the group, not the primary
		// alone, and a rejected pod holds it for as long as it exists, ready or not.
		{"canary/RollingBack[PD]/resync", fixtureRollingBackPD, evNothing, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack[PD]/primaryReverted", fixtureRollingBackPD, evPrimaryReverted, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack[PD]/primaryRejectedPodUnready", fixtureRollingBackPD, evPrimaryRejectedPodUnready, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack[PD]/groupReverted", fixtureRollingBackPD, evGroupReverted, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RollingBack[PD]/memberStableUnknown", fixtureRollingBackPD, evMemberStableUnknown, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// ready timeout
		{"canary/Staging/readyTimeout", fixtureStaging, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// a held release's capacity wait runs the same ready timeout, from the wait, inside or past
		// the drain window: the park keeps the final step and the held stable instance, and returns
		// the traffic to it
		{"canary/Draining[capacityShort]/readyTimeout", fixtureDrainingShort, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/readyTimeout", fixtureDrainingShortInWindow, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		// pause elapsed
		{"canary/Serving[T]/pauseElapsed", fixtureServingTimed, evClockElapsed, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// a canary pod died and came back: a timed soak measures from the newest restart, so the
		// step moves only once the restarted pod has served a full soak; a manual hold is unmoved
		// by it, and a promote is the operator's decision on any gate.
		{"canary/Serving[T]/pauseElapsed[restartInSoak]", fixtureServingTimed, evRestartInSoak, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/pauseElapsed[restartSoaked]", fixtureServingTimed, evRestartSoaked, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[T]/promote[restartInSoak]", fixtureServingTimed, evPromoteAfterRestartInSoak, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving/canaryRestarted", fixtureServingManual, evCanaryRestarted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Staging/canaryRestarted", fixtureStaging, evCanaryRestarted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// a held final gate: the drain waits, the phase says so
		{"canary/Draining[M]/gateHolds", fixtureDrainingHeld, evNothing, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/promote", fixtureDrainingHeld, evPromoteMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		// drain elapsed: the done sentinel releases the held stable instance; the unit is not
		// Stable until that instance has rolled
		{"canary/Draining/drainElapsed", fixtureDraining, evClockElapsed, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		// the released instance rolls: the replacement serving is not enough while the stable
		// instance still serves; the pass that finds nothing on the stable revision completes
		{"canary/Done[rolling]/replacementReady", fixtureDoneRolling, evReplacementReady, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/lastInstanceRolled", fixtureDoneRolling, evLastInstanceRolled, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, active: true, complete: true}},
		// under RecreatePod the released Instance's old pod leaves first: nothing serves the stable
		// revision, the target is one Instance short, and the cutover waits for the replacement
		{"canary/Done[rolling]/lastInstanceRolled[short]", fixtureDoneRolling, evLastInstanceLeftShort, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling,pd]/lastInstanceRolled[short]", fixtureDoneRollingPD, evDecoderLastInstanceLeftShort, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling,pd]/lastInstanceRolled", fixtureDoneRollingPD, evDecoderLastInstanceRolled, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, active: true, complete: true}},
		// a final step forced open while short: no clock runs, the capacity coming up moves the
		// split onto the canary pods, and the release follows the window (at once with none)
		{"canary/Staging[final]/promoteForce[thenCapacity]", fixtureStagingFinal, evForceThenCapacity, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Staging[final,windowed]/promoteForce[thenCapacity]", fixtureStagingFinalWindowed, evForceThenCapacity, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// nothing changed
		{"canary/Staging/resync", fixtureStaging, evNothing, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/resync", fixtureServingManual, evNothing, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining/resync", fixtureDraining, evNothing, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/resync", fixtureDrainingShort, evNothing, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/resync", fixtureDrainingShortInWindow, evNothing, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Failed[release]/resync", fixtureFailedAtTheRelease, evNothing, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Done/resync", fixtureDone, evNothing, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done[rolling]/resync", fixtureDoneRolling, evNothing, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/RolledBack/resync", fixtureRolledBack, evNothing, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/resync", fixtureFailed, evNothing, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/resync", fixtureFailedStableMissing, evNothing, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// --- Idle: the pass has no record to act on; a verb no canary carries
		// is left in place, one another unit carries is left to it, and an
		// edit to the spec or the replica count arms nothing.
		{"canary/Idle/unpause", fixtureIdle, evUnpause, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/promote[stale]", fixtureIdle, evPromoteStale, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/promoteForce[stale]", fixtureIdle, evForceStale, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/resume[otherUnit]", fixtureIdle, evResumeOtherUnit, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/planDrift", fixtureIdle, evPlanDrift, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/replicasUp", fixtureIdle, evReplicasUp, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/replicasDown", fixtureIdle, evReplicasDown, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/resync", fixtureIdle, evNothing, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/resync[takenBackTrailing]", fixtureIdle, evIdleTrailing, cellWant{state: idle, phase: v1beta1.RolloutPhaseRollingBack}},
		{"canary/Idle/resync[takenBackLanded]", fixtureIdle, evIdleLanded, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Idle/newTarget", fixtureIdle, evRetargetObserved, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Idle/newTarget[runOpen]", fixtureIdle, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Idle/runLost", fixtureIdle, evRetargetWithoutRun, cellWant{state: idle}},
		// --- Staging: the capacity gate holds in front of everything the step
		// could do; the records of applied verbs keep their re-shown copies
		// inert, and an incomplete record shape is repaired in place.
		{"canary/Staging/unpause", fixtureStaging, evUnpause, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/promote[stale]", fixtureStaging, evPromoteStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/promote[applied]", fixtureStagingApplied, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Staging/promoteForce[applied]", fixtureStagingApplied, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Staging/promoteForce[reshown]", fixtureStaging, evForceReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Staging/rollback[reshown]", fixtureStaging, evRollbackReshown, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Staging/rollback[stableEmpty]", fixtureStaging, evRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Staging/resume[otherUnit]", fixtureStaging, evResumeOtherUnit, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/planDrift", fixtureStaging, evPlanDrift, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/runLost", fixtureStaging, evRunLost, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/runAdopted", fixtureStaging, evRunAdopted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/newTarget[runOpen]", fixtureStaging, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/newTarget[otherGroup]", fixtureStaging, evOtherUnitPush, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/newTarget[otherGroupHoldOrTighten]", fixtureStaging, otherUnitPushNewSteps(longerSteps()), cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/newTarget[otherGroupRaise]", fixtureStaging, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/replicasUp", fixtureStaging, evReplicasUp, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/replicasDown", fixtureStaging, evReplicasDown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// with two canary pods serving the step before, a scale-down to two stages one and the
		// step serves on the same pass
		{"canary/Staging/replicasDown[met]", fixtureStagingServing, evReplicasDown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Staging/record[noTargetID]", fixtureStaging, evRecordNoTargetID, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/record[stableEqualsCanary]", fixtureStaging, evRecordStableEqualsCanary, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/record[noStable]", fixtureStaging, evRecordNoStable, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/record[negativeStep]", fixtureStaging, evRecordNegativeStep, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/record[failedPhaseNoMarker]", fixtureStaging, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Staging/Final: the last step short of its capacity before it ever
		// served; no canary pod serves, so a rollback reads complete at once and
		// a gated final step opens into its held drain when the capacity lands.
		{"canary/Staging[final]/pause", fixtureStagingFinal, evPause, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/unpause", fixtureStagingFinal, evUnpause, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/promote[stale]", fixtureStagingFinal, evPromoteStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/promote[applied]", fixtureStagingFinalApplied, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Staging[final]/promoteForce[reshown]", fixtureStagingFinal, evForceReshown, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Staging[final]/promoteForce[stale]", fixtureStagingFinal, evForceStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/promoteForce[applied]", fixtureStagingFinalApplied, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Staging[final]/rollback", fixtureStagingFinal, evRollback, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, step: 1, active: true, rolledBk: true}},
		{"canary/Staging[final]/rollback[reshown]", fixtureStagingFinal, evRollbackReshown, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, step: 1, active: true, rolledBk: true}},
		{"canary/Staging[final]/resume", fixtureStagingFinal, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Staging[final]/resume[stale]", fixtureStagingFinal, evResumeStale, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Staging[final]/resume[otherUnit]", fixtureStagingFinal, evResumeOtherUnit, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/planDrift", fixtureStagingFinal, evPlanDrift, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/runLost", fixtureStagingFinal, evRunLost, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/runAdopted", fixtureStagingFinal, evRunAdopted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/newTarget", fixtureStagingFinal, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/newTarget[runOpen]", fixtureStagingFinal, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/newTarget[otherGroup]", fixtureStagingFinal, evOtherUnitPush, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/newTarget[otherGroupHoldOrTighten]", fixtureStagingFinal, otherUnitPushNewSteps(longerSteps()), cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/newTarget[otherGroupRaise]", fixtureStagingFinal, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/capacityReached", fixtureStagingFinal, evDrainingCapacityReached, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Staging[final]/replicasUp", fixtureStagingFinal, evReplicasUp, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/replicasDown", fixtureStagingFinal, evReplicasDown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/replicasDown[met]", fixtureStagingFinalServing, evReplicasDown, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Staging[final]/readyTimeout", fixtureStagingFinal, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Staging[final]/canaryCrashed", fixtureStagingFinal, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Staging[final]/canaryRestarted", fixtureStagingFinal, evCanaryRestarted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/canaryPodDeleted", fixtureStagingFinal, evCanaryPodDeleted, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/record[noTargetID]", fixtureStagingFinal, evRecordNoTargetID, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/record[stableEqualsCanary]", fixtureStagingFinal, evRecordStableEqualsCanary, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/record[noStable]", fixtureStagingFinal, evRecordNoStable, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/record[negativeStep]", fixtureStagingFinal, evRecordNegativeStep, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/record[failedPhaseNoMarker]", fixtureStagingFinal, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		{"canary/Staging[final]/resync", fixtureStagingFinal, evNothing, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// --- Serving/Manual: the split serves under a bare pause. The applied
		// promote's record keeps its copies inert, a dip keeps the phase and
		// parks only past the ready timeout, and the record is repaired in place.
		{"canary/Serving/unpause", fixtureServingManual, evUnpause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/promote[reshown]", fixtureServingManual, evPromoteReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving/promote[applied]", fixtureServingManualApplied, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving/promoteForce[reshown]", fixtureServingManual, evForceReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving/promoteForce[applied]", fixtureServingManualApplied, evForceMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving/rollback[reshown]", fixtureServingManual, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving/resume[otherUnit]", fixtureServingManual, evResumeOtherUnit, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/planDrift", fixtureServingManual, evPlanDrift, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/runAdopted", fixtureServingManual, evRunAdopted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/newTarget[runOpen]", fixtureServingManual, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/newTarget[otherGroup]", fixtureServingManual, evOtherUnitPush, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/newTarget[otherGroupHoldOrTighten]", fixtureServingManual, otherUnitPushNewSteps(longerSteps()), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/newTarget[otherGroupRaise]", fixtureServingManual, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/capacityReached", fixtureServingManual, evCapacityBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/replicasDown", fixtureServingManual, evReplicasDown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/readyTimeout", fixtureServingManual, evDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving/record[noTargetID]", fixtureServingManual, evRecordNoTargetID, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/record[stableEqualsCanary]", fixtureServingManual, evRecordStableEqualsCanary, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/record[noStable]", fixtureServingManual, evRecordNoStable, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/record[negativeStep]", fixtureServingManual, evRecordNegativeStep, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[second]/record[negativeStep]", fixtureServingSecond, evRecordNegativeStep, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Serving/record[failedPhaseNoMarker]", fixtureServingManual, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Serving/Timed: the same rows on the timed fixture, whose soak is
		// the one input that differs; the soak keeps counting under a pause.
		{"canary/Serving[T]/pause", fixtureServingTimed, evPause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/unpause", fixtureServingTimed, evUnpause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/unpause[soaked]", fixtureServingTimed, evUnpauseAfterSoak, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[T]/promote[reshown]", fixtureServingTimed, evPromoteReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[T]/promote[stale]", fixtureServingTimed, evPromoteStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/promote[applied]", fixtureServingTimedApplied, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[T]/promoteForce[reshown]", fixtureServingTimed, evForceReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[T]/promoteForce[stale]", fixtureServingTimed, evForceStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/promoteForce[applied]", fixtureServingTimedApplied, evForceMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[T]/rollback", fixtureServingTimed, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[T]/rollback[reshown]", fixtureServingTimed, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[T]/resume", fixtureServingTimed, evResumeOwn, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving[T]/resume[stale]", fixtureServingTimed, evResumeStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving[T]/resume[otherUnit]", fixtureServingTimed, evResumeOtherUnit, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/planDrift", fixtureServingTimed, evPlanDrift, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/runAdopted", fixtureServingTimed, evRunAdopted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/newTarget", fixtureServingTimed, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving[T]/newTarget[runOpen]", fixtureServingTimed, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving[T]/newTarget[otherGroup]", fixtureServingTimed, evOtherUnitPush, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/newTarget[otherGroupHoldOrTighten]", fixtureServingTimed, otherUnitPushNewSteps(longerTimedSteps()), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/newTarget[otherGroupRaise]", fixtureServingTimed, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/capacityReached", fixtureServingTimed, evCapacityBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/capacityDropped", fixtureServingTimed, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/replicasUp", fixtureServingTimed, evReplicasUp, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/replicasDown", fixtureServingTimed, evReplicasDown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/readyTimeout", fixtureServingTimed, evDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[T]/canaryRestarted", fixtureServingTimed, evCanaryRestarted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/canaryPodDeleted", fixtureServingTimed, evCanaryPodDeleted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/record[noTargetID]", fixtureServingTimed, evRecordNoTargetID, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/record[stableEqualsCanary]", fixtureServingTimed, evRecordStableEqualsCanary, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/record[noStable]", fixtureServingTimed, evRecordNoStable, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/record[negativeStep]", fixtureServingTimed, evRecordNegativeStep, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/record[failedPhaseNoMarker]", fixtureServingTimed, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		{"canary/Serving[T]/resync", fixtureServingTimed, evNothing, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		// --- Serving/Analysis: the split serves under the metric gate inside
		// its bake window. A promote overrides the gate; the gate itself holds,
		// advances, rolls back, parks or cannot read, as the sample says.
		{"canary/Serving[A]/pause", fixtureServingAnalysis, evPause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/unpause", fixtureServingAnalysis, evUnpause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/promote", fixtureServingAnalysis, evPromoteMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[A]/promote[reshown]", fixtureServingAnalysis, evPromoteReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[A]/promote[stale]", fixtureServingAnalysis, evPromoteStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/promote[applied]", fixtureServingAnalysisApplied, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[A]/promoteForce", fixtureServingAnalysis, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[A]/promoteForce[reshown]", fixtureServingAnalysis, evForceReshown, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[A]/promoteForce[stale]", fixtureServingAnalysis, evForceStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/promoteForce[applied]", fixtureServingAnalysisApplied, evForceMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[A]/rollback", fixtureServingAnalysis, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A]/rollback[reshown]", fixtureServingAnalysis, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A]/resume", fixtureServingAnalysis, evResumeOwn, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving[A]/resume[stale]", fixtureServingAnalysis, evResumeStale, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Serving[A]/resume[otherUnit]", fixtureServingAnalysis, evResumeOtherUnit, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/planDrift", fixtureServingAnalysis, evPlanDrift, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/runLost", fixtureServingAnalysis, evRunLost, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/runAdopted", fixtureServingAnalysis, evRunAdopted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/newTarget", fixtureServingAnalysis, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving[A]/newTarget[runOpen]", fixtureServingAnalysis, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving[A]/newTarget[otherGroup]", fixtureServingAnalysis, evOtherUnitPush, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/newTarget[otherGroupHoldOrTighten]", fixtureServingAnalysis, otherUnitPushNewSteps(tightenedAnalysisSteps()), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/newTarget[otherGroupRaise]", fixtureServingAnalysis, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/capacityReached", fixtureServingAnalysis, evCapacityBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/capacityDropped", fixtureServingAnalysis, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/replicasUp", fixtureServingAnalysis, evReplicasUp, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/replicasDown", fixtureServingAnalysis, evReplicasDown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/readyTimeout", fixtureServingAnalysis, evDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[A]/pauseElapsed", fixtureServingAnalysis, evBakeElapsedNoSample, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/sample[pass]", fixtureServingAnalysis, evSample(analysis.Pass, 2*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/sample[passBaked]", fixtureServingAnalysis, evSample(analysis.Pass, 2*time.Hour), cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[A]/sample[fail]", fixtureServingAnalysis, evSample(analysis.Fail, 2*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/sample[failAtLimit]", fixtureServingAnalysis, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A]/sample[failAtLimitStableEmpty]", fixtureServingAnalysis, evSampleAtLimitStableEmpty, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[A]/sample[inconclusive]", fixtureServingAnalysis, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/sample[inconclusiveRollbackPolicy]", fixtureServingAnalysisRollback, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A]/sample[stalled]", fixtureServingAnalysis, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[A]/sample[stalledRollbackOnStall]", fixtureServingAnalysisRollbackOnStall, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A]/unavailable[noSampler]", fixtureServingAnalysis, evNoSampler, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/unavailable[sourceError]", fixtureServingAnalysis, evSourceError, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/unavailable[noFreshSample]", fixtureServingAnalysis, evNoFreshSample, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/canaryCrashed", fixtureServingAnalysis, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[A]/canaryRestarted", fixtureServingAnalysis, evCanaryRestarted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/canaryPodDeleted", fixtureServingAnalysis, evCanaryPodDeleted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/record[noTargetID]", fixtureServingAnalysis, evRecordNoTargetID, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/record[stableEqualsCanary]", fixtureServingAnalysis, evRecordStableEqualsCanary, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/record[noStable]", fixtureServingAnalysis, evRecordNoStable, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/record[negativeStep]", fixtureServingAnalysis, evRecordNegativeStep, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/record[failedPhaseNoMarker]", fixtureServingAnalysis, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		{"canary/Serving[A]/resync", fixtureServingAnalysis, evNothing, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		// --- PreHold: the traffic raise waits for a promote naming the canary
		// revision. The release spends the verb, so a copy re-shown afterwards
		// is inert; another value, a dip or a lost run leave the hold standing.
		{"canary/PreHold/unpause", fixturePreHold, evUnpause, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/promote[reshown]", fixturePreHold, evPromoteReshown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/PreHold/promote[stale]", fixturePreHold, evPromoteStale, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/promote[applied]", fixturePreHoldApplied, evPromoteMatch, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/PreHold/promoteForce[reshown]", fixturePreHold, evForceReshown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/PreHold/promoteForce[stale]", fixturePreHold, evForceStale, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/promoteForce[applied]", fixturePreHoldApplied, evForceMatch, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/PreHold/rollback[reshown]", fixturePreHold, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/PreHold/resume[stale]", fixturePreHold, evResumeStale, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/PreHold/resume[otherUnit]", fixturePreHold, evResumeOtherUnit, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/planDrift", fixturePreHold, evPlanDrift, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/runLost", fixturePreHold, evRunLost, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/runAdopted", fixturePreHold, evRunAdopted, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/newTarget[runOpen]", fixturePreHold, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/PreHold/newTarget[otherGroup]", fixturePreHold, evOtherUnitPush, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/newTarget[otherGroupHoldOrTighten]", fixturePreHold, otherUnitPushNewSteps(longerSteps()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/newTarget[otherGroupRaise]", fixturePreHold, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/capacityReached", fixturePreHold, evCapacityBack, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/replicasUp", fixturePreHold, evReplicasUp, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/replicasDown", fixturePreHold, evReplicasDown, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/readyTimeout", fixturePreHold, evDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/PreHold/canaryRestarted", fixturePreHold, evCanaryRestarted, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/record[noTargetID]", fixturePreHold, evRecordNoTargetID, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/record[stableEqualsCanary]", fixturePreHold, evRecordStableEqualsCanary, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/record[noStable]", fixturePreHold, evRecordNoStable, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/record[negativeStep]", fixturePreHold, evRecordNegativeStep, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/record[failedPhaseNoMarker]", fixturePreHold, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		{"canary/PreHold/resync", fixturePreHold, evNothing, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		// --- Draining: the ungated final step at 100% inside its window. A
		// promote has no gate to open and stays live; an applied copy is taken;
		// a lost run, a spec edit, a restart or a replica change leave the
		// drain running, and a deleted pod is a dip inside it.
		{"canary/Draining/unpause", fixtureDraining, evUnpause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/promote", fixtureDraining, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/promote[stale]", fixtureDraining, evPromoteStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/promote[applied]", fixtureDrainingApplied, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Draining/promoteForce[stale]", fixtureDraining, evForceStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/promoteForce[applied]", fixtureDrainingApplied, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Draining/rollback[reshown]", fixtureDraining, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining/rollback[stableEmpty]", fixtureDraining, evDrainingRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining/resume[stale]", fixtureDraining, evResumeStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining/resume[otherUnit]", fixtureDraining, evResumeOtherUnit, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/planDrift", fixtureDraining, evPlanDrift, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/runLost", fixtureDraining, evRunLost, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/runAdopted", fixtureDraining, evRunAdopted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/newTarget[runOpen]", fixtureDraining, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining/newTarget[otherGroup]", fixtureDraining, evOtherUnitPush, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/newTarget[otherGroupHoldOrTighten]", fixtureDraining, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Draining/replicasUp", fixtureDraining, evReplicasUp, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/replicasDown", fixtureDraining, evReplicasDown, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/canaryRestarted", fixtureDraining, evCanaryRestarted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/canaryPodDeleted", fixtureDraining, evDrainingCanaryPodDeleted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/record[noTargetID]", fixtureDraining, evRecordNoTargetID, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/record[stableEqualsCanary]", fixtureDraining, evRecordStableEqualsCanary, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/record[noStable]", fixtureDraining, evRecordNoStable, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/record[negativeStep]", fixtureDraining, evRecordNegativeStep, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/record[failedPhaseNoMarker]", fixtureDraining, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Draining/Held: 100% behind a final gate. The gate opens on a
		// promote, an elapsed soak or a baked pass and the drain follows; a
		// window elapsing, a dip, a restart or a lost run leave the gate holding.
		{"canary/Draining[M]/pause", fixtureDrainingHeld, evPause, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/unpause", fixtureDrainingHeld, evUnpause, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/promote[reshown]", fixtureDrainingHeld, evPromoteReshown, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Draining[M]/promote[stale]", fixtureDrainingHeld, evPromoteStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/promote[applied]", fixtureDrainingHeldApplied, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Draining[M]/promoteForce[reshown]", fixtureDrainingHeld, evForceReshown, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Draining[M]/promoteForce[stale]", fixtureDrainingHeld, evForceStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/promoteForce[applied]", fixtureDrainingHeldApplied, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Draining[M]/rollback", fixtureDrainingHeld, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[M]/rollback[reshown]", fixtureDrainingHeld, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[M]/rollback[stableEmpty]", fixtureDrainingHeld, evDrainingRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[M]/resume", fixtureDrainingHeld, evResumeOwn, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[M]/resume[stale]", fixtureDrainingHeld, evResumeStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[M]/resume[otherUnit]", fixtureDrainingHeld, evResumeOtherUnit, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/planDrift", fixtureDrainingHeld, evPlanDrift, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/runLost", fixtureDrainingHeld, evRunLost, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/runAdopted", fixtureDrainingHeld, evRunAdopted, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/newTarget", fixtureDrainingHeld, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[M]/newTarget[runOpen]", fixtureDrainingHeld, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[M]/newTarget[otherGroup]", fixtureDrainingHeld, evOtherUnitPush, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/newTarget[otherGroupHoldOrTighten]", fixtureDrainingHeld, otherUnitPushNewSteps(finalStepHeldOnly()), cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 0, active: true}},
		{"canary/Draining[M]/capacityDropped", fixtureDrainingHeld, evDrainingCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		// a dip behind the held gate is clocked like any capacity wait: the capacity back clears
		// the clock and the gate keeps holding; a dip that outlives the ready timeout parks the
		// unit with the traffic handed back to the held stable instance
		{"canary/Draining[M]/capacityReached", fixtureDrainingHeld, evDrainingCapacityBack, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/readyTimeout", fixtureDrainingHeld, evDrainingDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[M]/replicasUp", fixtureDrainingHeld, evReplicasUp, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/replicasDown", fixtureDrainingHeld, evReplicasDown, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[T]/pauseElapsed", fixtureDrainingHeldTimed, evClockElapsed, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[T]/pauseElapsed[restartInSoak]", fixtureDrainingHeldTimed, evRestartInSoak, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[T]/pauseElapsed[restartSoaked]", fixtureDrainingHeldTimed, evRestartSoaked, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M]/drainElapsed", fixtureDrainingHeld, evClockElapsed, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/sample[pass]", fixtureDrainingHeldAnalysis, evSample(analysis.Pass, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/sample[passBaked]", fixtureDrainingHeldAnalysis, evSample(analysis.Pass, 2*time.Hour), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A]/sample[fail]", fixtureDrainingHeldAnalysis, evSample(analysis.Fail, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/sample[failAtLimit]", fixtureDrainingHeldAnalysis, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A]/sample[failAtLimitStableEmpty]", fixtureDrainingHeldAnalysis, evSampleAtLimitStableEmptyDraining, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A]/sample[inconclusive]", fixtureDrainingHeldAnalysis, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/sample[inconclusiveRollbackPolicy]", fixtureDrainingHeldAnalysisRollback, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A]/sample[stalled]", fixtureDrainingHeldAnalysis, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A]/sample[stalledRollbackOnStall]", fixtureDrainingHeldAnalysisRollbackOnStall, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A]/unavailable[noSampler]", fixtureDrainingHeldAnalysis, evNoSampler, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/unavailable[sourceError]", fixtureDrainingHeldAnalysis, evSourceError, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[A]/unavailable[noFreshSample]", fixtureDrainingHeldAnalysis, evNoFreshSample, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		// The final step's metric gate, once it has passed at 100 percent, stays
		// open through the drain window: a pass with nothing new to read, a
		// passing sample, a breach below the limit and an unreadable sample
		// under the default policy leave it open, and the release lands when
		// the window ends; only a breach at the limit, an unread sample under
		// the Rollback policy or a stall closes it.
		{"canary/Draining[A,open]/unavailable[noFreshSample]", fixtureDrainingOpenAnalysis, evNoFreshSample, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/unavailable[noSampler]", fixtureDrainingOpenAnalysis, evNoSampler, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/unavailable[sourceError]", fixtureDrainingOpenAnalysis, evSourceError, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[pass]", fixtureDrainingOpenAnalysis, evSample(analysis.Pass, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[fail]", fixtureDrainingOpenAnalysis, evSample(analysis.Fail, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[failAtLimit]", fixtureDrainingOpenAnalysis, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,open]/sample[failAtLimitStableEmpty]", fixtureDrainingOpenAnalysis, evSampleAtLimitStableEmptyDraining, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[inconclusive]", fixtureDrainingOpenAnalysis, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[inconclusiveRollbackPolicy]", fixtureDrainingOpenAnalysisRollback, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,open]/sample[stalled]", fixtureDrainingOpenAnalysis, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,open]/sample[stalledRollbackOnStall]", fixtureDrainingOpenAnalysisRollbackOnStall, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,open]/drainElapsed", fixtureDrainingOpenAnalysis, evBakeElapsedNoSample, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Draining[A,open]/resync", fixtureDrainingOpenAnalysis, evNothing, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,open]/canaryRestarted", fixtureDrainingOpenAnalysis, evCanaryRestarted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// The open gate of a short drain is read the same way, inside the window
		// and past it: the capacity coming back opens nothing and closes nothing,
		// and the release waits for the count taken with the capacity back.
		{"canary/Draining[A,short,open]/unavailable[noFreshSample]", fixtureDrainingOpenAnalysisShort, evNoFreshSample, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[pass]", fixtureDrainingOpenAnalysisShort, evSample(analysis.Pass, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[fail]", fixtureDrainingOpenAnalysisShort, evSample(analysis.Fail, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[failAtLimit]", fixtureDrainingOpenAnalysisShort, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,short,open]/sample[failAtLimitStableEmpty]", fixtureDrainingOpenAnalysisShort, evSampleAtLimitStableEmpty, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[inconclusive]", fixtureDrainingOpenAnalysisShort, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[inconclusiveRollbackPolicy]", fixtureDrainingOpenAnalysisShortRollback, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,short,open]/sample[stalled]", fixtureDrainingOpenAnalysisShort, evShortDrainStalled, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,short,open]/sample[stalledRollbackOnStall]", fixtureDrainingOpenAnalysisShortRollbackOnStall, evShortDrainStalled, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,short,open]/capacityReached", fixtureDrainingOpenAnalysisShort, evOpenDrainCapacityReached, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/unavailable[noFreshSample]", fixtureDrainingOpenAnalysisShortElapsed, evNoFreshSample, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[pass]", fixtureDrainingOpenAnalysisShortElapsed, evSample(analysis.Pass, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[fail]", fixtureDrainingOpenAnalysisShortElapsed, evSample(analysis.Fail, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[failAtLimit]", fixtureDrainingOpenAnalysisShortElapsed, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[failAtLimitStableEmpty]", fixtureDrainingOpenAnalysisShortElapsed, evSampleAtLimitStableEmpty, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[inconclusive]", fixtureDrainingOpenAnalysisShortElapsed, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[inconclusiveRollbackPolicy]", fixtureDrainingOpenAnalysisShortElapsedRollback, evSample(analysis.Inconclusive, 2*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[stalled]", fixtureDrainingOpenAnalysisShortElapsed, evShortElapsedDrainStalled, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[A,shortElapsed,open]/sample[stalledRollbackOnStall]", fixtureDrainingOpenAnalysisShortElapsedRollbackOnStall, evShortElapsedDrainStalled, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[A,shortElapsed,open]/capacityReached", fixtureDrainingOpenAnalysisShortElapsed, evOpenDrainCapacityReached, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Draining[M]/canaryCrashed", fixtureDrainingHeld, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[M]/canaryRestarted", fixtureDrainingHeld, evCanaryRestarted, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/canaryPodDeleted", fixtureDrainingHeld, evDrainingCanaryPodDeleted, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/record[noTargetID]", fixtureDrainingHeld, evRecordNoTargetID, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/record[stableEqualsCanary]", fixtureDrainingHeld, evRecordStableEqualsCanary, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/record[noStable]", fixtureDrainingHeld, evRecordNoStable, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/record[negativeStep]", fixtureDrainingHeld, evRecordNegativeStep, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/record[failedPhaseNoMarker]", fixtureDrainingHeld, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Draining/ShortInWindow: a canary pod lost inside the window. The
		// drain runs on under every verb that opens no gate; the release is not
		// read before the window elapses.
		{"canary/Draining[capacityShort,inWindow]/pause", fixtureDrainingShortInWindow, evPause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/unpause", fixtureDrainingShortInWindow, evUnpause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/promote", fixtureDrainingShortInWindow, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/promote[stale]", fixtureDrainingShortInWindow, evPromoteStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/promote[applied]", fixtureDrainingShortInWindowApplied, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Draining[capacityShort,inWindow]/promoteForce", fixtureDrainingShortInWindow, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/promoteForce[stale]", fixtureDrainingShortInWindow, evForceStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/promoteForce[applied]", fixtureDrainingShortInWindowApplied, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Draining[capacityShort,inWindow]/rollback", fixtureDrainingShortInWindow, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort,inWindow]/rollback[reshown]", fixtureDrainingShortInWindow, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort,inWindow]/rollback[stableEmpty]", fixtureDrainingShortInWindow, evDrainingRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort,inWindow]/resume", fixtureDrainingShortInWindow, evResumeOwn, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[capacityShort,inWindow]/resume[stale]", fixtureDrainingShortInWindow, evResumeStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[capacityShort,inWindow]/resume[otherUnit]", fixtureDrainingShortInWindow, evResumeOtherUnit, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/planDrift", fixtureDrainingShortInWindow, evPlanDrift, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/runLost", fixtureDrainingShortInWindow, evRunLost, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/runAdopted", fixtureDrainingShortInWindow, evRunAdopted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/newTarget", fixtureDrainingShortInWindow, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[capacityShort,inWindow]/newTarget[runOpen]", fixtureDrainingShortInWindow, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[capacityShort,inWindow]/newTarget[otherGroup]", fixtureDrainingShortInWindow, evOtherUnitPush, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/newTarget[otherGroupHoldOrTighten]", fixtureDrainingShortInWindow, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Draining[capacityShort,inWindow]/replicasUp", fixtureDrainingShortInWindow, evReplicasUp, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/replicasDown", fixtureDrainingShortInWindow, evReplicasDown, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/canaryCrashed", fixtureDrainingShortInWindow, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/canaryRestarted", fixtureDrainingShortInWindow, evCanaryRestarted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/canaryPodDeleted", fixtureDrainingShortInWindow, evDrainingCanaryPodDeletedDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/record[noTargetID]", fixtureDrainingShortInWindow, evRecordNoTargetID, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/record[stableEqualsCanary]", fixtureDrainingShortInWindow, evRecordStableEqualsCanary, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/record[noStable]", fixtureDrainingShortInWindow, evRecordNoStable, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/record[negativeStep]", fixtureDrainingShortInWindow, evRecordNegativeStep, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/record[failedPhaseNoMarker]", fixtureDrainingShortInWindow, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Draining/ShortElapsed: the window elapsed with a canary pod
		// missing; the release waits for the capacity with the stable instance
		// held, under the same verbs.
		{"canary/Draining[capacityShort]/unpause", fixtureDrainingShort, evUnpause, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/promote[stale]", fixtureDrainingShort, evPromoteStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/promote[applied]", fixtureDrainingShortApplied, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Draining[capacityShort]/promoteForce[stale]", fixtureDrainingShort, evForceStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/promoteForce[applied]", fixtureDrainingShortApplied, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Draining[capacityShort]/rollback[reshown]", fixtureDrainingShort, evRollbackReshown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort]/rollback[stableEmpty]", fixtureDrainingShort, evDrainingRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/Draining[capacityShort]/resume[stale]", fixtureDrainingShort, evResumeStale, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Draining[capacityShort]/resume[otherUnit]", fixtureDrainingShort, evResumeOtherUnit, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/planDrift", fixtureDrainingShort, evPlanDrift, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/runAdopted", fixtureDrainingShort, evRunAdopted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/newTarget[runOpen]", fixtureDrainingShort, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Draining[capacityShort]/newTarget[otherGroup]", fixtureDrainingShort, evOtherUnitPush, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/newTarget[otherGroupHoldOrTighten]", fixtureDrainingShort, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Draining[capacityShort]/replicasUp", fixtureDrainingShort, evReplicasUp, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// a scale-down whose staged count the two serving canary pods already meet passes the
		// capacity gate on the same pass: the elapsed window releases the held stable instance
		{"canary/Draining[capacityShort]/replicasDown", fixtureDrainingShort, evReplicasDown, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Draining[capacityShort]/canaryRestarted", fixtureDrainingShort, evCanaryRestarted, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/canaryPodDeleted", fixtureDrainingShort, evDrainingCanaryPodDeletedDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/record[noTargetID]", fixtureDrainingShort, evRecordNoTargetID, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/record[stableEqualsCanary]", fixtureDrainingShort, evRecordStableEqualsCanary, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/record[noStable]", fixtureDrainingShort, evRecordNoStable, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/record[negativeStep]", fixtureDrainingShort, evRecordNegativeStep, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/record[failedPhaseNoMarker]", fixtureDrainingShort, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Done/Rolling: the sentinel with the released instance rolling. A
		// done canary evaluates no gate, so verbs are left in place or consumed
		// with nothing to act on; the applied promote's copy is taken; the
		// cutover finishes with or without a run and waits out every dip.
		{"canary/Done[rolling]/unpause", fixtureDoneRolling, evUnpause, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/promote", fixtureDoneRolling, evPromoteMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/promote[stale]", fixtureDoneRolling, evPromoteStale, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/promote[applied]", fixtureDoneRollingApplied, evPromoteMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Done[rolling]/promoteForce[stale]", fixtureDoneRolling, evForceStale, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/promoteForce[applied]", fixtureDoneRollingApplied, evForceMatch, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Done[rolling]/resume", fixtureDoneRolling, evResumeOwn, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Done[rolling]/resume[stale]", fixtureDoneRolling, evResumeStale, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Done[rolling]/resume[otherUnit]", fixtureDoneRolling, evResumeOtherUnit, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/planDrift", fixtureDoneRolling, evPlanDrift, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/runLost", fixtureDoneRolling, evRunLost, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/newTarget[runOpen]", fixtureDoneRolling, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Done[rolling]/newTarget[otherGroup]", fixtureDoneRolling, evOtherUnitPush, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/newTarget[otherGroupPastDone]", fixtureDoneRolling, otherUnitPushNewSteps(threeStep()), cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 3, active: true}},
		{"canary/Done[rolling]/capacityDropped", fixtureDoneRolling, evDrainingCapacityDropped, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/replicasUp", fixtureDoneRolling, evReplicasUp, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/replicasDown", fixtureDoneRolling, evReplicasDown, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/canaryRestarted", fixtureDoneRolling, evCanaryRestarted, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/canaryPodDeleted", fixtureDoneRolling, evDrainingCanaryPodDeleted, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/record[noTargetID]", fixtureDoneRolling, evRecordNoTargetID, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/record[stableEqualsCanary]", fixtureDoneRolling, evRecordStableEqualsCanary, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/record[noStable]", fixtureDoneRolling, evRecordNoStable, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done[rolling]/record[negativeStep]", fixtureDoneRolling, evRecordNegativeStep, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling]/record[failedPhaseNoMarker]", fixtureDoneRolling, evPhaseFailedNoMarker, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true, noFailure: true}},
		// The released Instances' roll is clocked from the pass that projects the
		// release, like a step's capacity wait: past the ready timeout the cutover
		// stops Failed with the done mark kept. A pause stops that clock like a
		// step's: the first pass after the pause with the Instances still rolling
		// clocks the wait again, so a pause that outlasts the timeout stops nothing.
		{"canary/Done[rolling]/readyTimeout", fixtureDoneRolling, evCutoverReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 2, active: true}},
		{"canary/Done[rolling]/pause[clocked]", fixtureDoneRolling, evCutoverPause, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2}},
		{"canary/Done[rolling]/unpause[pastTimeout]", fixtureDoneRolling, evCutoverUnpausePastReadyTimeout, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		// --- Done: the completed cutover reads Stable and is inactive under
		// everything but a retarget; the applied promote's copy is still taken.
		{"canary/Done/unpause", fixtureDone, evUnpause, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/promote[stale]", fixtureDone, evPromoteStale, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/promote[applied]", fixtureDoneApplied, evPromoteMatch, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Done/promoteForce[stale]", fixtureDone, evForceStale, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/promoteForce[applied]", fixtureDoneApplied, evForceMatch, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Done/resume[otherUnit]", fixtureDone, evResumeOtherUnit, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/planDrift", fixtureDone, evPlanDrift, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/runLost", fixtureDone, evRunLost, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/newTarget[runOpen]", fixtureDone, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Done/newTarget[otherGroup]", fixtureDone, evOtherUnitPush, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/newTarget[otherGroupPastDone]", fixtureDone, otherUnitPushNewSteps(threeStep()), cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 3}},
		{"canary/Done/replicasUp", fixtureDone, evReplicasUp, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/replicasDown", fixtureDone, evReplicasDown, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/canaryRestarted", fixtureDone, evCanaryRestarted, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/canaryPodDeleted", fixtureDone, evDoneCanaryPodDeleted, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/record[noTargetID]", fixtureDone, evRecordNoTargetID, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/record[stableEqualsCanary]", fixtureDone, evRecordStableEqualsCanary, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/record[noStable]", fixtureDone, evRecordNoStable, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/record[negativeStep]", fixtureDone, evRecordNegativeStep, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Done/record[failedPhaseNoMarker]", fixtureDone, evPhaseFailedNoMarker, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2, noFailure: true}},
		// --- RollingBack: the revert drains. The hold reads no promote and
		// consumes no copy, a further request is inert, and the record is
		// adopted or repaired in place while the rejected pods leave.
		{"canary/RollingBack/unpause", fixtureRollingBack, evUnpause, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/promote", fixtureRollingBack, evPromoteMatch, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/promote[stale]", fixtureRollingBack, evPromoteStale, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/promote[applied]", fixtureRollingBackApplied, evPromoteMatch, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/RollingBack/promoteForce[stale]", fixtureRollingBack, evForceStale, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/promoteForce[applied]", fixtureRollingBackApplied, evForceMatch, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		{"canary/RollingBack/rollback", fixtureRollingBack, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/resume[stale]", fixtureRollingBack, evResumeStale, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/RollingBack/resume[otherUnit]", fixtureRollingBack, evResumeOtherUnit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/planDrift", fixtureRollingBack, evPlanDrift, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/runAdopted", fixtureRollingBack, evRunAdopted, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/replicasUp", fixtureRollingBack, evReplicasUp, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/replicasDown", fixtureRollingBack, evReplicasDown, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/canaryRestarted", fixtureRollingBack, evCanaryRestarted, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/record[noTargetID]", fixtureRollingBack, evRecordNoTargetID, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/record[stableEqualsCanary]", fixtureRollingBack, evRecordStableEqualsCanary, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/record[noStable]", fixtureRollingBack, evRecordNoStable, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/record[negativeStep]", fixtureRollingBack, evRecordNegativeStep, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/record[failedPhaseNoMarker]", fixtureRollingBack, evPhaseFailedNoMarker, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		// --- RolledBack: the settled hold. Nothing is read but a resume, a new
		// target or a run-open retarget; the record is adopted or repaired in
		// place and a lost phase is re-projected from the revert.
		{"canary/RolledBack/unpause", fixtureRolledBack, evUnpause, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/promote[stale]", fixtureRolledBack, evPromoteStale, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/promote[applied]", fixtureRolledBackApplied, evPromoteMatch, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, step: 1, active: true, rolledBk: true}},
		{"canary/RolledBack/promoteForce[stale]", fixtureRolledBack, evForceStale, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/promoteForce[applied]", fixtureRolledBackApplied, evForceMatch, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, step: 1, active: true, rolledBk: true}},
		{"canary/RolledBack/resume[otherUnit]", fixtureRolledBack, evResumeOtherUnit, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/planDrift", fixtureRolledBack, evPlanDrift, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/replicasUp", fixtureRolledBack, evReplicasUp, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/replicasDown", fixtureRolledBack, evReplicasDown, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/record[noTargetID]", fixtureRolledBack, evRecordNoTargetID, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/record[stableEqualsCanary]", fixtureRolledBack, evRecordStableEqualsCanary, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/record[noStable]", fixtureRolledBack, evRecordNoStable, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/record[negativeStep]", fixtureRolledBack, evRecordNegativeStep, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/record[failedPhaseNoMarker]", fixtureRolledBack, evPhaseFailedNoMarker, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// --- Failed: the park. Verbs with nothing to act on are left in place,
		// a rollback proceeds from the park with or without a run, a resume
		// without a run is rejected, and no count, dip, restart or record
		// repair moves the park.
		{"canary/Failed/unpause", fixtureFailed, evUnpause, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/promote[stale]", fixtureFailed, evPromoteStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/promote[applied]", fixtureFailedApplied, evPromoteMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed/promoteForce[stale]", fixtureFailed, evForceStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/promoteForce[applied]", fixtureFailedApplied, evForceMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed/rollback[reshown]", fixtureFailed, evRollbackReshown, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/rollback[stableEmpty]", fixtureFailed, evRollbackStableEmpty, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Failed/rollback[runLost]", fixtureFailed, evRollbackRunLost, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/resume[runLost]", fixtureFailed, evResumeOwnRunLost, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed/resume[otherUnit]", fixtureFailed, evResumeOtherUnit, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/planDrift", fixtureFailed, evPlanDrift, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/runLost", fixtureFailed, evRunLost, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/runAdopted", fixtureFailed, evRunAdopted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/newTarget[runOpen]", fixtureFailed, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Failed/newTarget[otherGroup]", fixtureFailed, evOtherUnitPush, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/newTarget[otherGroupHoldOrTighten]", fixtureFailed, otherUnitPushNewSteps(longerSteps()), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/newTarget[otherGroupRaise]", fixtureFailed, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/capacityDropped", fixtureFailed, evCapacityDropped, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/replicasUp", fixtureFailed, evReplicasUp, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/replicasDown", fixtureFailed, evReplicasDown, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/canaryRestarted", fixtureFailed, evCanaryRestarted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/canaryPodDeleted", fixtureFailed, evCanaryPodDeleted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/record[noTargetID]", fixtureFailed, evRecordNoTargetID, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/record[stableEqualsCanary]", fixtureFailed, evRecordStableEqualsCanary, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/record[noStable]", fixtureFailed, evRecordNoStable, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/record[negativeStep]", fixtureFailed, evRecordNegativeStep, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/record[failedPhaseNoMarker]", fixtureFailed, evPhaseFailedNoMarker, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, failedReason: v1beta1.CanaryFailurePhaseWritten}},
		// --- Failed/StableMissing: the park that carries a rejection it cannot
		// carry out. The pause echoes the rejection; everything else leaves the
		// park standing. A resume ends it with or without a run: clearing the
		// rejection is what lets the run layer take the record over.
		{"canary/Failed[stableMissing]/pause", fixtureFailedStableMissing, evPause, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, rolledBk: true}},
		{"canary/Failed[stableMissing]/unpause", fixtureFailedStableMissing, evUnpause, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/promote", fixtureFailedStableMissing, evPromoteMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/promote[stale]", fixtureFailedStableMissing, evPromoteStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/promote[applied]", fixtureFailedStableMissingApplied, evPromoteMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed[stableMissing]/promoteForce[stale]", fixtureFailedStableMissing, evForceStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/promoteForce[applied]", fixtureFailedStableMissingApplied, evForceMatch, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed[stableMissing]/resume[stale]", fixtureFailedStableMissing, evResumeStale, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing]/resume[runLost]", fixtureFailedStableMissing, evResumeOwnRunLost, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing]/resume[otherUnit]", fixtureFailedStableMissing, evResumeOtherUnit, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/planDrift", fixtureFailedStableMissing, evPlanDrift, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/runLost", fixtureFailedStableMissing, evRunLost, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/runAdopted", fixtureFailedStableMissing, evRunAdopted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/newTarget[runOpen]", fixtureFailedStableMissing, evNewTargetAtRunOpen, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Failed[stableMissing]/newTarget[otherGroup]", fixtureFailedStableMissing, evOtherUnitPush, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/newTarget[otherGroupHoldOrTighten]", fixtureFailedStableMissing, otherUnitPushNewSteps(longerSteps()), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/newTarget[otherGroupRaise]", fixtureFailedStableMissing, otherUnitPushNewSteps(finalStepOnly()), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/capacityReached", fixtureFailedStableMissing, evCapacityReached, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/capacityDropped", fixtureFailedStableMissing, evCapacityDropped, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/replicasUp", fixtureFailedStableMissing, evReplicasUp, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/replicasDown", fixtureFailedStableMissing, evReplicasDown, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/canaryCrashed", fixtureFailedStableMissing, evCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/canaryRestarted", fixtureFailedStableMissing, evCanaryRestarted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/canaryPodDeleted", fixtureFailedStableMissing, evCanaryPodDeleted, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/record[noTargetID]", fixtureFailedStableMissing, evRecordNoTargetID, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/record[stableEqualsCanary]", fixtureFailedStableMissing, evRecordStableEqualsCanary, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/record[noStable]", fixtureFailedStableMissing, evRecordNoStable, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/record[negativeStep]", fixtureFailedStableMissing, evRecordNegativeStep, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// --- Repins the fixtures above do not exercise, and a phase-only Failed
		// over a recorded rejection: a repin clamps the index under every
		// hold without moving it, done stays done, and the record with a
		// rejection and no marker reads as the revert, which the dispatch
		// parks again when the stable revision is still unretained.
		{"canary/Draining/repin[holdOrTighten]", fixtureDraining, evRepinShorter, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Draining[M]/repin[holdOrTighten]", fixtureDrainingHeld, evRepinShorterHeld, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 0, active: true}},
		{"canary/Draining[capacityShort,inWindow]/repin[holdOrTighten]", fixtureDrainingShortInWindow, evRepinShorter, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Draining[capacityShort]/repin[holdOrTighten]", fixtureDrainingShort, evRepinShorter, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 0, active: true}},
		{"canary/Done[rolling]/repin[pastDone]", fixtureDoneRolling, evRepinPastDone, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 3, active: true}},
		{"canary/Done/repin[pastDone]", fixtureDone, evRepinPastDone, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 3}},
		{"canary/RollingBack/repin[holdOrTighten]", fixtureRollingBack, evRepinLonger, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/repin[raise]", fixtureRollingBack, evRepinRaise, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/repin[holdOrTighten]", fixtureRolledBack, evRepinLonger, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/RolledBack/repin[raise]", fixtureRolledBack, evRepinRaise, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/repin[holdOrTighten]", fixtureFailed, evRepinLonger, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/repin[raise]", fixtureFailed, evRepinRaise, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/repin[holdOrTighten]", fixtureFailedStableMissing, evRepinLonger, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/repin[raise]", fixtureFailedStableMissing, evRepinRaise, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// --- Repins at the staging and serving states and under the pre-step
		// hold: a clamp onto a step at or below the weight on record sets
		// nothing and keeps the state, a clamp onto a step above it sets the
		// pre-step hold, and a hold already set stays.
		{"canary/Staging/repin[holdOrTighten]", fixtureStaging, evRepinLonger, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging/repin[raise]", fixtureStaging, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/repin[holdOrTighten]", fixtureStagingFinal, evRepinLonger, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final]/repin[raise]", fixtureStagingFinal, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving/repin[holdOrTighten]", fixtureServingManual, evRepinLonger, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/repin[raise]", fixtureServingManual, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/repin[holdOrTighten]", fixtureServingTimed, evRepinLongerTimed, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/repin[raise]", fixtureServingTimed, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/repin[holdOrTighten]", fixtureServingAnalysis, evRepinTightenAnalysis, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/repin[raise]", fixtureServingAnalysis, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/repin[holdOrTighten]", fixturePreHold, evRepinLonger, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/repin[raise]", fixturePreHold, evRepinRaise, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Failed[stableMissing]/record[failedPhaseNoMarker]", fixtureFailedStableMissing, evPhaseFailedNoMarker, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		// The decoder's capacity, on a prefill/decode unit: the step reads the
		// secondary's staged capacity beside the primary's at every state
		// that reads capacity, and a decoder canary revision with no serving
		// pod rests the whole unit's split on the stable revisions.
		// The decoder has pods on a revision the run does not record for it,
		// so the unit reads RollingBack with no record: those pods roll back.
		{"canary/Idle[pd]/capacityReached", fixtureIdlePD, evDecoderCapacityReached, cellWant{state: idle, phase: v1beta1.RolloutPhaseRollingBack}},
		{"canary/Staging[pd]/capacityReached", fixtureStagingPD, evDecoderCapacityReached, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Staging[pd]/capacityDropped", fixtureStagingPD, evDecoderCapacityLost, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[pd]/readyTimeout", fixtureStagingPD, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Staging[final,pd]/capacityReached", fixtureStagingFinalPD, evDecoderDrainCapacityReached, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Staging[final,pd]/capacityDropped", fixtureStagingFinalPD, evDecoderDrainCapacityDeeper, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[pd]/capacityDropped", fixtureServingManualPD, evDecoderCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd]/capacityDropped[allLost]", fixtureServingManualPD, evDecoderCapacityLost, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd]/capacityReached", fixtureServingManualPD, evDecoderDipThenBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd]/readyTimeout", fixtureServingManualPD, evDecoderDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[T,pd]/capacityDropped", fixtureServingTimedPD, evDecoderCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,pd]/capacityReached", fixtureServingTimedPD, evDecoderDipThenBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,pd]/capacityDropped", fixtureServingAnalysisPD, evDecoderCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,pd]/capacityReached", fixtureServingAnalysisPD, evDecoderDipThenBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold[pd]/capacityDropped", fixturePreHoldPD, evDecoderCapacityDropped, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold[pd]/capacityReached", fixturePreHoldPD, evDecoderDipThenBack, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining[pd]/capacityDropped", fixtureDrainingPD, evDecoderDrainCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M,pd]/capacityDropped", fixtureDrainingHeldPD, evDecoderDrainCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M,pd]/capacityReached", fixtureDrainingHeldPD, evDecoderDrainDipThenBack, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M,pd]/readyTimeout", fixtureDrainingHeldPD, evDecoderDrainDipThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow,pd]/capacityReached", fixtureDrainingShortInWindowPD, evDecoderDrainCapacityReached, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow,pd]/capacityDropped", fixtureDrainingShortInWindowPD, evDecoderDrainCapacityDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,pd]/capacityReached", fixtureDrainingShortPD, evDecoderDrainCapacityReached, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Draining[capacityShort,pd]/capacityDropped", fixtureDrainingShortPD, evDecoderDrainCapacityDeeper, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort,pd]/readyTimeout", fixtureDrainingShortPD, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Done[rolling,pd]/capacityDropped", fixtureDoneRollingPD, evDecoderDrainCapacityDropped, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Done[rolling,pd]/readyTimeout", fixtureDoneRollingPD, evCutoverReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 2, active: true}},
		{"canary/Done[pd]/capacityDropped", fixtureDonePD, evDecoderPodLostAfterCutover, cellWant{state: done, phase: v1beta1.RolloutPhaseStable, step: 2}},
		{"canary/Failed[pd]/capacityReached", fixtureFailedPD, evDecoderCapacityReached, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[pd]/capacityDropped", fixtureFailedPD, evDecoderCapacityLost, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing,pd]/capacityReached", fixtureFailedStableMissingPD, evDecoderCapacityReached, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing,pd]/capacityDropped", fixtureFailedStableMissingPD, evDecoderCapacityLost, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// A decoder canary pod's crash loop and restart, on a prefill/decode
		// unit: the executor stops Failed on a crash of any member and measures a
		// timed soak from the newest restart of any member's canary pod.
		{"canary/Staging[pd]/canaryCrashed", fixtureStagingPD, evDecoderCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[pd]/canaryCrashed", fixtureServingManualPD, evDecoderCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[T,pd]/canaryCrashed", fixtureServingTimedPD, evDecoderCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Draining[pd]/canaryCrashed", fixtureDrainingPD, evDecoderCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Done[rolling,pd]/canaryCrashed", fixtureDoneRollingPD, evDecoderCanaryCrashed, cellWant{state: done, phase: v1beta1.RolloutPhasePromoting, step: 2, active: true}},
		{"canary/Failed[pd]/canaryCrashed", fixtureFailedPD, evDecoderCanaryCrashed, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Serving[T,pd]/canaryRestarted", fixtureServingTimedPD, evCanaryRestarted, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,pd]/pauseElapsed[restartInSoak]", fixtureServingTimedPD, evRestartInSoak, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,pd]/pauseElapsed[restartSoaked]", fixtureServingTimedPD, evRestartSoaked, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// A resume leaves no record in status: a copy re-shown after the
		// re-armed ladder parks again re-arms it a second time.
		{"canary/Failed/resume[reshown]", fixtureFailed, evResumeReshownAcrossSecondPark, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing]/resume[reshown]", fixtureFailedStableMissing, evResumeReshownAcrossSecondPark, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/RolledBack/resume[reshown]", fixtureRolledBack, evResumeReshownAcrossSecondPark, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		// A canary pod of a serving step is lost and being rebuilt: the capacity gate holds in front
		// of the step's gate, so a promote, an elapsed timed pause or a sample moves nothing until
		// the pod serves again, and the pass that counts the capacity back takes the live promote
		// or the elapsed pause at once; a force clears the wait and advances. A pod that died and
		// came back moves the pause's anchor, so the step waits a full pause from its readiness.
		{"canary/Serving[short]/promote", fixtureServingManualShort, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/promote[thenCapacity]", fixtureServingManualShort, evPromoteThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[short]/promoteForce", fixtureServingManualShort, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[T,short]/promote", fixtureServingTimedShort, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,short]/promote[thenCapacity]", fixtureServingTimedShort, evPromoteThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[T,short]/promoteForce", fixtureServingTimedShort, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[T,short]/pauseElapsed", fixtureServingTimedBriefShort, evPauseElapsedBrief, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,short]/pauseElapsed[thenCapacity]", fixtureServingTimedBriefShort, evPauseElapsedBriefThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[T,short]/pauseElapsed[restartThenCapacity]", fixtureServingTimedBriefShort, evPauseElapsedBriefThenRestartedPodBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/promote", fixtureServingAnalysisShort, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/promote[thenCapacity]", fixtureServingAnalysisShort, evPromoteThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[A,short]/promoteForce", fixtureServingAnalysisShort, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		{"canary/Serving[A,short]/sample[passBaked]", fixtureServingAnalysisBriefShort, evSample(analysis.Pass, 6*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/sample[passBaked,thenCapacity]", fixtureServingAnalysisBriefShort, evSampleBakedBriefThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		// The metric gate is read for a retreat while the pod is being rebuilt: a breach below the
		// limit is counted, a breach at the failure limit rolls back, with one canary pod of two
		// left or with the step's only pod lost; a stall moves nothing, and under RollbackOnStall
		// it rolls back.
		{"canary/Serving[A,short]/sample[fail]", fixtureServingAnalysisShort, evSample(analysis.Fail, 2*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/sample[failAtLimit]", fixtureServingAnalysisShort, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A,onlyPod,short]/sample[failAtLimit]", fixtureServingAnalysisOnlyPodShort, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[A,short]/sample[stalled]", fixtureServingAnalysisShortLate, evSample(analysis.Inconclusive, 11*time.Minute), cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/sample[stalledRollbackOnStall]", fixtureServingAnalysisRollbackOnStallShortLate, evSample(analysis.Inconclusive, 11*time.Minute), cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/PreHold[short]/promote", fixturePreHoldShort, evPromoteMatch, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold[short]/promote[thenCapacity]", fixturePreHoldShort, evPromoteThenCapacityBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/PreHold[short]/promoteForce", fixturePreHoldShort, evForceMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		// Behind a held final gate the drain is exempt from the capacity hold: a promote, an
		// elapsed timed pause or a passing sample opens the gate with the pod still being rebuilt, and
		// the drain continues short with the wait still clocked (a force clears it); the release
		// waits for the capacity to come back. A breach at the limit under the same loss rolls back.
		{"canary/Draining[M,short]/promote", fixtureDrainingHeldShort, evPromoteMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M,short]/promote[thenCapacity]", fixtureDrainingHeldShort, evDrainingPromoteThenCapacityBack, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M,short]/promoteForce", fixtureDrainingHeldShort, evForceMatch, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[T,short]/pauseElapsed", fixtureDrainingHeldTimedBriefShort, evPauseElapsedBrief, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short]/sample[passBaked]", fixtureDrainingHeldAnalysisBriefShort, evSample(analysis.Pass, 6*time.Minute), cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[A,short]/sample[failAtLimit]", fixtureDrainingHeldAnalysisBriefShort, evSampleAtLimit, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 1, active: true, rolledBk: true}},
		// The other verbs under the loss keep their answers: a rollback moves the traffic onto the
		// stable revision, a new target starts the record over, and a scale-down the serving pods
		// meet clears the wait. A pause, at either depth, stops the capacity wait: no time spent
		// paused counts toward the ready timeout, the first pass after the pause with the pod still
		// down clocks the wait again, and a pod that stays down for a whole timeout after the pause
		// stops the unit then.
		{"canary/Serving[short]/rollback", fixtureServingManualShort, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/Serving[short]/newTarget", fixtureServingManualShort, evNewTarget, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Serving[short]/replicasDown[met]", fixtureServingManualShort, evReplicasDown, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/pause", fixtureServingManualShort, evPause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/unpause", fixtureServingManualShort, evUnpause, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/unpause[pastTimeout]", fixtureServingManualShort, evUnpausePastReadyTimeout, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/unpause[deep,pastTimeout]", fixtureServingManualShort, evUnpauseDeepPastReadyTimeout, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/unpause[pastTimeout,thenCapacity]", fixtureServingManualShort, evUnpausePastReadyTimeoutThenCapacityBack, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[short]/unpause[pastTimeout,thenReadyTimeout]", fixtureServingManualShort, evUnpausePastReadyTimeoutThenReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Staging/unpause[pastTimeout]", fixtureStaging, evUnpausePastReadyTimeout, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[final]/unpause[pastTimeout]", fixtureStagingFinal, evUnpausePastReadyTimeout, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[T,short]/unpause[pastTimeout]", fixtureServingTimedShort, evUnpausePastReadyTimeout, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,short]/unpause[pastTimeout]", fixtureServingAnalysisShort, evUnpausePastReadyTimeout, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold[short]/unpause[pastTimeout]", fixturePreHoldShort, evUnpausePastReadyTimeout, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining[M,short]/unpause[pastTimeout]", fixtureDrainingHeldShort, evUnpausePastReadyTimeout, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/unpause[pastTimeout]", fixtureDrainingShortInWindow, evUnpausePastReadyTimeout, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/unpause[pastTimeout]", fixtureDrainingShort, evUnpausePastReadyTimeout, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// The decoder's canary pod lost holds the whole unit the same way.
		{"canary/Serving[pd,short]/promote", fixtureServingManualPDShort, evPromoteMatch, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd,short]/promote[thenCapacity]", fixtureServingManualPDShort, evDecoderPromoteThenCapacityBack, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteAnnotation}}},
		{"canary/Serving[pd,short]/promoteForce", fixtureServingManualPDShort, evForceMatch, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutPromoteForceAnnotation}}},
		// A stable pod retired by the staging or lost: the split's weight stays the
		// step's whatever serves it, and a member whose stable revision has no
		// serving pod sends its whole split to its canary revision while the other
		// member keeps its own. Neither is decided yet; these rows record the
		// current behaviour.
		{"canary/Staging/stableGone", fixtureStaging, evStagingStablePodGone, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		{"canary/Staging[serving]/stableGone", fixtureStagingServing, evStablePodGone, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[serving]/stableGone[last]", fixtureStagingServing, evStablePodsGone, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final,serving]/stableGone", fixtureStagingFinalServing, evStablePodGone, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final,serving]/stableGone[last]", fixtureStagingFinalServing, evStablePodsGone, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final,pd]/stableGone", fixtureStagingFinalPD, evDecoderStablePodGoneShort, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final,pd]/stableGone[last]", fixtureStagingFinalPD, evEngineStablePodsGoneAtTheFinalStep, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Staging[final,pd12]/stableGone", fixtureStagingFinalPD12, evEngineStablePodGonePD12, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 3, active: true}},
		{"canary/Staging[final,pd12]/stableGone[last]", fixtureStagingFinalPD12, evEngineStablePodsGonePD12, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 3, active: true}},
		{"canary/Staging[final,pd12]/stableGone[decoderLast]", fixtureStagingFinalPD12, evDecoderStablePodsGonePD12, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 3, active: true}},
		{"canary/Serving/stableGone", fixtureServingManual, evStablePodGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving/stableGone[last]", fixtureServingManual, evStablePodsGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/stableGone", fixtureServingTimed, evStablePodGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T]/stableGone[last]", fixtureServingTimed, evStablePodsGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/stableGone", fixtureServingAnalysis, evStablePodGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A]/stableGone[last]", fixtureServingAnalysis, evStablePodsGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd]/stableGone[last]", fixtureServingManualPD, evEngineStablePodsGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[pd]/stableGone[decoderLast]", fixtureServingManualPD, evDecoderStablePodsGone, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/stableGone", fixturePreHold, evStablePodGone, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold/stableGone[last]", fixturePreHold, evStablePodsGone, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining[retiring]/stableGone", fixtureDrainingRetiring, evDrainStablePodGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining/stableGone[last]", fixtureDraining, evDrainStablePodsGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M,retiring]/stableGone", fixtureDrainingHeldRetiring, evDrainStablePodGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[M]/stableGone[last]", fixtureDrainingHeld, evDrainStablePodsGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		{"canary/Draining[capacityShort,inWindow]/stableGone[last]", fixtureDrainingShortInWindow, evStablePodsGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[capacityShort]/stableGone[last]", fixtureDrainingShort, evStablePodsGone, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/RollingBack/stableGone", fixtureRollingBack, evStablePodGone, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RollingBack/stableGone[last]", fixtureRollingBack, evStablePodsGone, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/stableGone", fixtureRolledBack, evRolledBackStablePodGone, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed/stableGone", fixtureFailed, evStagingStablePodGone, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed/stableGone[last]", fixtureFailedAtTheRelease, evStablePodsGone, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 1, active: true}},
		{"canary/Failed[stableMissing]/stableGone", fixtureFailedStableMissing, evStablePodGone, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		{"canary/Failed[stableMissing]/stableGone[last]", fixtureFailedStableMissing, evStablePodsGone, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
		// A canary pod lost while the operator's pause holds the unit: the paused pass
		// writes nothing, so the split stands as the step wrote it, and no clock
		// starts until the first pass after the pause, since no paused time counts
		// toward the ready timeout.
		{"canary/Serving[paused]/capacityDropped", fixtureServingManualPaused, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[T,paused]/capacityDropped", fixtureServingTimedPaused, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Serving[A,paused]/capacityDropped", fixtureServingAnalysisPaused, evCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/PreHold[paused]/capacityDropped", fixturePreHoldPaused, evCapacityDropped, cellWant{state: preHold, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Staging[final,paused]/capacityDropped", fixtureStagingFinalServingPaused, evCapacityDropped, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true}},
		{"canary/Serving[pd,paused]/capacityDropped", fixtureServingManualPDPaused, evDecoderCapacityDropped, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, active: true}},
		{"canary/Draining[paused]/capacityDropped", fixtureDrainingPaused, evDrainingCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Draining[M,paused]/capacityDropped", fixtureDrainingHeldPaused, evDrainingCapacityDropped, cellWant{state: draining, phase: v1beta1.RolloutPhasePaused, step: 1, active: true}},
		// A resume while the fleet already stands past the first step: the steps
		// continue at the step the stop interrupted, or at the first later step
		// whose staged count covers the fleet, here the final step, and the next
		// pass opens its drain.
		{"canary/Failed[fleetAhead]/resume", fixtureFailedFleetAhead, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[fleetAhead]/resume[nextPass]", fixtureFailedFleetAhead, evResumeOwnThenPass, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		{"canary/Failed[stableMissing,fleetAhead]/resume", fixtureFailedStableMissingFleetAhead, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 1, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing,fleetAhead]/resume[nextPass]", fixtureFailedStableMissingFleetAhead, evResumeOwnThenPass, cellWant{state: draining, phase: v1beta1.RolloutPhasePromoting, step: 1, active: true}},
		// A stop that holds a rejection is a rollback's end: a resume starts the
		// steps again at step 0 whatever step the rollback was requested at,
		// raised only to cover Instances still on the rejected revision; with
		// every Instance back on the stable revision the next pass stages the
		// first step's two of four under the stable revision's traffic.
		{"canary/Failed[stableMissing,final]/resume", fixtureFailedStableMissingAtTheFinalStep, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[stableMissing,final]/resume[nextPass]", fixtureFailedStableMissingAtTheFinalStep, evResumeOwnThenPass, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// A push landing before the cutover starts over toward it with the pre-canary
		// stable identity kept, so step 0's held split rests on the one version 1
		// pod of each member; left open, this row records the current
		// behaviour.
		{"canary/Draining[pd]/newTarget", fixtureDrainingPD, evNewTargetOverTheDrainPD, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, active: true}},
		// A stop holds the roll where it stands, on the reference shape of 24
		// engines and 8 decoders under 10/30/60/100: each member's partition is
		// its whole count, so no further Instance moves to the stopped
		// revision, and the split stays as the stop left it; a resume, a
		// rollback or a new revision ends the hold.
		{"canary/Staging[final,pd24]/readyTimeout", fixtureStagingFinalPD24, evReadyTimeout, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Draining[A,pd24]/sample[stalled]", fixtureDrainingHeldAnalysisPD24, evSample(analysis.Inconclusive, 20*time.Minute), cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Failed[pd24]/resync", fixtureFailedPD24, evNothing, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Failed[pd24]/stableGone", fixtureFailedPD24, evEngineStablePodGonePD24, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Failed[pd24]/stableGone[last]", fixtureFailedPD24, evEngineStablePodsGonePD24, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Failed[pd24]/replicasUp", fixtureFailedPD24, evEngineReplicasUpPD24, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, step: 3, active: true}},
		{"canary/Failed[pd24]/resume", fixtureFailedPD24, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 3, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[pd24]/rollback", fixtureFailedPD24, evRollback, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, step: 3, active: true, rolledBk: true}},
		// A resume continues at the step the stop interrupted, or at the first
		// later step whose staged count covers the Instances the fleet already
		// runs on the canary revision, on the reference shape of 24 engines and
		// 8 decoders under 10/30/60/100: the split stands as the stop left it
		// until the resumed step writes its own, and the steps before the
		// resumed one do not run again.
		{"canary/Failed[pd24,stepTwo]/resume", fixtureFailedPD24AtStepTwo, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 2, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[pd24,stepTwo]/resume[nextPass]", fixtureFailedPD24AtStepTwo, evResumeOwnThenPass, cellWant{state: serving, phase: v1beta1.RolloutPhasePaused, step: 2, active: true}},
		{"canary/Failed[pd24,stepTwo,short]/resume", fixtureFailedPD24ShortOfStepTwo, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 2, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[pd24,stepTwo,short]/resume[nextPass]", fixtureFailedPD24ShortOfStepTwo, evResumeOwnThenPass, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 2, active: true}},
		{"canary/Failed[pd24,scaledUp]/resume", fixtureFailedPD24ScaledUp, evResumeOwn, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 2, active: true, consume: []string{constants.RolloutResumeAnnotation}}},
		{"canary/Failed[pd24,scaledUp]/resume[nextPass]", fixtureFailedPD24ScaledUp, evResumeOwnThenPass, cellWant{state: staging, phase: v1beta1.RolloutPhasePending, step: 2, active: true}},
		// A push reverted with no run open and every Instance already on the
		// restored revision: the record names a roll that no longer exists and
		// ends, so the unit reads Stable with no record; a split a step wrote
		// moves onto the revision every Instance runs. A rejection hold stands.
		{"canary/Staging/newTarget[reverted]", fixtureStaging, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Staging[final]/newTarget[reverted]", fixtureStagingFinal, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving/newTarget[reverted]", fixtureServingManual, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving[T]/newTarget[reverted]", fixtureServingTimed, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving[A]/newTarget[reverted]", fixtureServingAnalysis, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/PreHold/newTarget[reverted]", fixturePreHold, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining/newTarget[reverted]", fixtureDraining, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[M]/newTarget[reverted]", fixtureDrainingHeld, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[capacityShort,inWindow]/newTarget[reverted]", fixtureDrainingShortInWindow, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[capacityShort]/newTarget[reverted]", fixtureDrainingShort, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Failed/newTarget[reverted]", fixtureFailed, evTargetReverted, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/RolledBack/newTarget[reverted]", fixtureRolledBack, evTargetReverted, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		// The operator set the spec back to the stable revision while an
		// Instance still runs the canary one: the run that opens for it
		// records the unit at its stable revision, so a record holding no
		// rejection ends on the executor's pass and the Instance rolls back
		// with no canary step; a unit holding a rejection keeps its hold.
		{"canary/Staging/newTarget[backToStable]", fixtureStaging, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Staging[final]/newTarget[backToStable]", fixtureStagingFinal, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving/newTarget[backToStable]", fixtureServingManual, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving[T]/newTarget[backToStable]", fixtureServingTimed, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving[A]/newTarget[backToStable]", fixtureServingAnalysis, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Serving[pd]/newTarget[backToStable]", fixtureServingManualPD, evTargetTakenBackPD, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/PreHold/newTarget[backToStable]", fixturePreHold, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining/newTarget[backToStable]", fixtureDraining, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[M]/newTarget[backToStable]", fixtureDrainingHeld, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[capacityShort,inWindow]/newTarget[backToStable]", fixtureDrainingShortInWindow, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Draining[capacityShort]/newTarget[backToStable]", fixtureDrainingShort, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Failed/newTarget[backToStable]", fixtureFailed, evTargetTakenBack, cellWant{state: idle, phase: v1beta1.RolloutPhaseStable}},
		{"canary/Failed[release]/newTarget[backToStable]", fixtureFailedAtTheRelease, evTargetTakenBackStableNotServing, cellWant{state: idle, phase: v1beta1.RolloutPhaseRollingBack}},
		{"canary/Done[rolling]/newTarget[backToStable]", fixtureDoneRolling, evTargetTakenBackStableNotServing, cellWant{state: idle, phase: v1beta1.RolloutPhaseRollingBack}},
		{"canary/Done/newTarget[backToStable]", fixtureDone, evTargetTakenBackStableNotServing, cellWant{state: idle, phase: v1beta1.RolloutPhaseRollingBack}},
		{"canary/RollingBack/newTarget[backToStable]", fixtureRollingBack, evTargetTakenBackWhileDraining, cellWant{state: rollingBack, phase: v1beta1.RolloutPhaseRollingBack, active: true, rolledBk: true}},
		{"canary/RolledBack/newTarget[backToStable]", fixtureRolledBack, evTargetTakenBack, cellWant{state: rolledBack, phase: v1beta1.RolloutPhaseRolledBack, active: true, rolledBk: true}},
		{"canary/Failed[stableMissing]/newTarget[backToStable]", fixtureFailedStableMissing, evTargetTakenBackWhileDraining, cellWant{state: failed, phase: v1beta1.RolloutPhaseFailed, active: true}},
	}
	for _, c := range cells {
		t.Run(c.id, func(t *testing.T) {
			isvc, in := c.fixture(t)
			c.event(isvc, &in)
			res := mustReconcile(t, isvc, in)
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			steps := len(isvc.Spec.Rollout.Groups[0].Canary.Steps)
			if got := rollout.StateOf(cs, phaseOf(isvc), steps); got != c.want.state {
				t.Errorf("state %q, want %q", got, c.want.state)
			}
			if c.want.phase != "" && phaseOf(isvc) != c.want.phase {
				t.Errorf("phase %q, want %q", phaseOf(isvc), c.want.phase)
			}
			if cs != nil && cs.CurrentStep != c.want.step {
				t.Errorf("step %d, want %d", cs.CurrentStep, c.want.step)
			}
			if c.want.failedReason != "" && (cs == nil || cs.Failed == nil || cs.Failed.Reason != c.want.failedReason) {
				t.Errorf("the record carries the failure reason %s, got %+v", c.want.failedReason, recordedFailure(cs))
			}
			if c.want.noFailure && cs != nil && cs.Failed != nil {
				t.Errorf("the record carries no failure, got %+v", cs.Failed)
			}
			if len(c.want.consume) > 0 || len(res.Consume) > 0 {
				got := append([]string(nil), res.Consume...)
				if len(got) != len(c.want.consume) {
					t.Errorf("consume %v, want %v", got, c.want.consume)
				} else {
					for i := range got {
						if got[i] != c.want.consume[i] {
							t.Errorf("consume %v, want %v", got, c.want.consume)
							break
						}
					}
				}
			}
			if res.Active != c.want.active || res.RolledBack != c.want.rolledBk || res.Complete != c.want.complete {
				t.Errorf("result active=%v rolledBack=%v complete=%v, want active=%v rolledBack=%v complete=%v",
					res.Active, res.RolledBack, res.Complete, c.want.active, c.want.rolledBk, c.want.complete)
			}
			// Whatever the cell decided, every weighted target it leaves behind
			// names a revision with a serving pod in the pass's own view.
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
			if also := cellAlso[c.id]; also != nil {
				also(t, isvc)
			}
			// RollingBack is a wait on the drain: the pass must ask to come back.
			if c.want.state == rollingBack && res.RequeueAfter == 0 && !res.Requeue {
				t.Errorf("RollingBack must requeue, got %+v", res)
			}
			// A released cutover still rolling is a wait on the workload, which moves no
			// annotation and no step: the pass must ask to come back, at partition 0.
			if c.want.state == done && c.want.active && !c.want.complete {
				if res.RequeueAfter == 0 && !res.Requeue {
					t.Errorf("a rolling Done must requeue, got %+v", res)
				}
				if res.Partition != 0 {
					t.Errorf("a rolling Done projects partition 0, got %d", res.Partition)
				}
			}
		})
	}
}

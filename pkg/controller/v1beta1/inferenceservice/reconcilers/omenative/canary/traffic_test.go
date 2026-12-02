package canary

import (
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The step sets the replica counts, traffic shares and progress reported for a unit.

func TestCanaryWeights(t *testing.T) {
	w := canaryWeights("new", "old", "proto-b", "proto-a", 10)
	if len(w) != 2 {
		t.Fatalf("want 2 weights, got %d", len(w))
	}
	// canary first (LatestRevision), then stable.
	if w[0].RevisionHash != "new" || w[0].Percent != 10 || !w[0].LatestRevision {
		t.Fatalf("canary weight wrong: %+v", w[0])
	}
	if w[1].RevisionHash != "old" || w[1].Percent != 90 {
		t.Fatalf("stable weight wrong: %+v", w[1])
	}
	if w[0].PairingProtocol != "proto-b" || w[1].PairingProtocol != "proto-a" {
		t.Fatalf("pairing protocols not carried per revision: %+v", w)
	}

	w = canaryWeights("same", "same", "proto", "proto", 10)
	if len(w) != 1 || w[0].RevisionHash != "same" || w[0].Percent != 100 {
		t.Fatalf("unchanged primary must remain a single 100%% route, got %+v", w)
	}
}

func TestApplyTraffic(t *testing.T) {
	isvc := &v1beta1.InferenceService{}
	isvc.Name = "svc"
	isvc.Status.Canary = &v1beta1.CanaryStatus{}

	// 10% to canary → both per-revision Services present.
	applyTraffic(isvc, v1beta1.EngineComponent, "new", "old", "proto-b", "proto-a", 10)
	tr := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(tr) != 2 {
		t.Fatalf("want 2 targets at 10%%, got %d (%+v)", len(tr), tr)
	}
	wantNew := coordination.PerRevisionServiceName("svc", v1beta1.EngineComponent, "new")
	wantOld := coordination.PerRevisionServiceName("svc", v1beta1.EngineComponent, "old")
	got := map[string]int32{}
	for _, x := range tr {
		got[x.RevisionName] = x.Percent
	}
	if got[wantNew] != 10 || got[wantOld] != 90 {
		t.Fatalf("weights wrong: %+v", got)
	}
	if isvc.Status.Canary.ObservedTrafficWeight != 10 {
		t.Fatalf("observed weight not recorded: %d", isvc.Status.Canary.ObservedTrafficWeight)
	}

	// 100% → only the canary Service (stable 0 is filtered out).
	applyTraffic(isvc, v1beta1.EngineComponent, "new", "old", "proto-b", "proto-a", 100)
	tr = isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(tr) != 1 || tr[0].RevisionName != wantNew || tr[0].Percent != 100 {
		t.Fatalf("at 100%% want only canary 100, got %+v", tr)
	}

	// 0% → only the stable Service.
	applyTraffic(isvc, v1beta1.EngineComponent, "new", "old", "proto-b", "proto-a", 0)
	tr = isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(tr) != 1 || tr[0].RevisionName != wantOld || tr[0].Percent != 100 {
		t.Fatalf("at 0%% want only stable 100, got %+v", tr)
	}
}

// A referenced role's traffic targets name per-revision Services under the
// replica's own prefix, which is where the Services exist; a projected role
// keeps the service name.
func TestApplyTraffic_ReferencedRoleNamesTheReplicaPrefix(t *testing.T) {
	isvc := &v1beta1.InferenceService{}
	isvc.Name = "svc"
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}}
	isvc.Status.Canary = &v1beta1.CanaryStatus{}

	applyTraffic(isvc, v1beta1.EngineComponent, "new", "old", "", "", 10)
	got := map[string]int32{}
	for _, x := range isvc.Status.Components[v1beta1.EngineComponent].Traffic {
		got[x.RevisionName] = x.Percent
	}
	if got["pool-a-engine-rev-new"] != 10 || got["pool-a-engine-rev-old"] != 90 {
		t.Fatalf("referenced engine targets must carry the replica prefix: %+v", got)
	}

	applyMemberTraffic(isvc, v1beta1.DecoderComponent, []coordination.RevisionWeight{{RevisionHash: "new", Percent: 100}})
	tr := isvc.Status.Components[v1beta1.DecoderComponent].Traffic
	if len(tr) != 1 || tr[0].RevisionName != "svc-decoder-rev-new" {
		t.Fatalf("projected decoder targets keep the service name: %+v", tr)
	}
}

// Traffic follows the revision that still has serving pods.

// A traffic target names a revision only while that revision has a serving
// pod. A canary step whose revision loses its last serving pod keeps its
// state and its soak, but the split it writes rests the canary's share on
// the stable revision until a pod of the canary revision serves again; the
// share returns on the pass that sees one, met capacity or not. The stories
// below lose every canary pod at each step of a ladder, on one member and
// across a two-member unit, and check every write against the pass's own
// pod view.

// fourStepLadder soaks a tenth, then three tenths, then six tenths of the
// traffic before the rest follows.
func fourStepLadder(soak time.Duration) []v1beta1.RolloutGroupStep {
	timed := func() *v1beta1.RolloutPause {
		return &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: soak}}
	}
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: timed()},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: timed()},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: timed()},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// expectStepKept asserts the step machine stands where it was: the step,
// the phase, the recorded weight and the soak anchor.
func expectStepKept(t *testing.T, isvc *v1beta1.InferenceService, step int32, phase v1beta1.RolloutPhase, weight int32, soak time.Time, when string) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != step || phaseOf(isvc) != phase || cs.ObservedTrafficWeight != weight {
		t.Fatalf("%s: the step must keep its state, got step %d phase %q weight %d, want step %d phase %q weight %d",
			when, cs.CurrentStep, phaseOf(isvc), cs.ObservedTrafficWeight, step, phase, weight)
	}
	if cs.StepEnteredTime == nil || !cs.StepEnteredTime.Time.Equal(soak) {
		t.Fatalf("%s: the soak anchor must stand at %v, got %v", when, soak, cs.StepEnteredTime)
	}
}

// soakAnchor is the moment the step's soak measures from.
func soakAnchor(isvc *v1beta1.InferenceService) time.Time {
	return rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepEnteredTime.Time
}

// The only canary pod of the first step dies under a restart policy that
// rebuilds its Instance: while the replacement boots the split rests on the
// stable revision, the step keeps its phase, weight and soak, and the share
// returns on the pass that sees the replacement serve.
func TestReconcile_SplitFallsBackWhileTheCanaryRevisionHasNoServingPod(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(fourStepLadder(20*time.Second), nil))
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves at 10%; the soak anchors here
	soak := soakAnchor(isvc)
	tenth := map[string]trafficWant{"new": {percent: 10, latest: true}, "old": {percent: 90}}
	expectTargets(t, isvc, v1beta1.EngineComponent, tenth)

	// Ten seconds in the pod dies; the policy rebuilds the Instance and the
	// replacement is not serving yet.
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.CanaryRestartedAt = t0.Add(10 * time.Second)
	in.Now = t0.Add(10 * time.Second)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 10, soak, "the pod is gone")
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince; w == nil || !w.Time.Equal(in.Now) {
		t.Fatalf("the loss must record when the capacity wait began, got %v", w)
	}

	// The replacement is still booting on the next pass: the fallback stands.
	in.Now = t0.Add(20 * time.Second)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 10, soak, "the replacement is booting")

	// The replacement serves: the share returns, and the step soaks it.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 7}
	in.CanaryRestartedAt = t0.Add(30 * time.Second)
	in.Now = t0.Add(30 * time.Second)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, tenth)
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 10, soak, "the replacement serves")
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince; w != nil {
		t.Fatalf("the capacity wait must clear once the step's capacity is back, got %v", w)
	}

	// The soak measures from the replacement serving: one second short
	// holds, a full soak advances under the standing share.
	in.Now = t0.Add(49 * time.Second)
	mustReconcile(t, isvc, in)
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 10, soak, "one second short of a soak since the replacement served")
	in.Now = t0.Add(50 * time.Second)
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending || !res.Stepped {
		t.Fatalf("a full soak since the replacement served must advance, got step %d phase %q result %+v", cs.CurrentStep, phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, tenth)
}

// A step whose capacity is more than one Instance loses every canary pod:
// the share returns on the pass that sees the first of them serve again,
// before the step's capacity is back, and the capacity wait keeps counting
// until it is.
func TestReconcile_ShareReturnsOnTheFirstServingCanaryPod(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStepTimed(time.Hour), nil))
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.Now = t0
	mustReconcile(t, isvc, in)
	soak := soakAnchor(isvc)
	half := map[string]trafficWant{"new": {percent: 50, latest: true}, "old": {percent: 50}}
	expectTargets(t, isvc, v1beta1.EngineComponent, half)

	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
	in.Now = t0.Add(time.Minute)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 50, soak, "every canary pod is gone")

	in.PerRevisionPods = map[string]int32{"new": 1, "old": 2}
	in.Now = t0.Add(2 * time.Minute)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, half)
	expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 50, soak, "one canary pod serves")
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince; w == nil {
		t.Fatal("one pod short of the step's capacity, the capacity wait must keep counting")
	}

	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	in.Now = t0.Add(3 * time.Minute)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, half)
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince; w != nil {
		t.Fatalf("the capacity wait must clear once the step's capacity is back, got %v", w)
	}
}

// A promote issued while the split rests on the stable revision waits for a
// canary pod, as any step move under a capacity wait does; the pass that
// sees one serve honors it, and the next step stages under the standing
// share. A loss while that step stages rests the standing share on the
// stable revision too, and the step's own gate writes its share once it
// passes.
func TestReconcile_PromoteDuringTheFallbackAdvancesOnceACanaryPodServes(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	half := map[string]trafficWant{"new": {percent: 50, latest: true}, "old": {percent: 50}}
	expectTargets(t, isvc, v1beta1.EngineComponent, half)

	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if len(res.Consume) != 0 || cs.CurrentStep != 0 || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("a promote waits out the capacity wait, got step %d phase %q consume %v", cs.CurrentStep, phaseOf(isvc), res.Consume)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	// The canary pods serve again: the promote lands and the final step
	// stages under the share the first step wrote back.
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	res = mustReconcile(t, isvc, in)
	cs = rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending || len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("the promote must advance once a canary pod serves, got step %d phase %q consume %v", cs.CurrentStep, phaseOf(isvc), res.Consume)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, half)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)

	// Every canary pod is lost while the final step stages.
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
	cs = rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending || cs.ObservedTrafficWeight != 50 {
		t.Fatalf("a loss between steps keeps the staging step and its recorded weight, got step %d phase %q weight %d", cs.CurrentStep, phaseOf(isvc), cs.ObservedTrafficWeight)
	}

	// The final step's capacity, all but the held floor, serves on the
	// target: the pass moves traffic onto it, and the next pass's own count
	// releases the floor with the target alone.
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in)
	cs = rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("the final step moves traffic before the release, got step %d phase %q", cs.CurrentStep, phaseOf(isvc))
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	res = mustReconcile(t, isvc, in)
	if cs.CurrentStep != 2 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Complete {
		t.Fatalf("the ungated final step cuts over and rolls the floor, got step %d phase %q result %+v", cs.CurrentStep, phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	in.PerRevisionPods = map[string]int32{"new": 4}
	if res = mustReconcile(t, isvc, in); !res.Complete || phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("the rolled floor completes the cutover, got phase %q result %+v", phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
}

// A rollback issued while the split rests on the stable revision lands as
// any rollback does: the stable revision owns the traffic, the rejected
// revision is recorded and gets nothing back when its pods return, and the
// unit holds RolledBack once nothing serves the rejected revision.
func TestReconcile_RollbackDuringTheFallbackHoldsOnStable(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	mustReconcile(t, isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if !res.RolledBack || cs.RolledBackRevisionHash != "new" {
		t.Fatalf("the request must roll the unit back, got result %+v status %+v", res, cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

	// The rebuilt canary pod serves again under the revert: it drains.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 2}
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack || weightOn(isvc, v1beta1.EngineComponent, "new") != 0 {
		t.Fatalf("a rejected revision gets no traffic back, got phase %q traffic %+v", phaseOf(isvc), isvc.Status.Components[v1beta1.EngineComponent].Traffic)
	}
	in.PerRevisionPods = map[string]int32{"old": 4}
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("the revert completes once nothing serves the rejected revision, got %q", phaseOf(isvc))
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
}

// A pre-step hold keeps its hold through the loss and the return of the
// canary pods: the split rests on the stable revision while none serves,
// returns to the held weight once one does, capacity met or not, and the
// promote that releases the hold raises it from there.
func TestReconcile_PreHoldSplitFollowsTheCanaryPods(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	mustReconcile(t, isvc, in)
	half := map[string]trafficWant{"new": {percent: 50, latest: true}, "old": {percent: 50}}
	expectTargets(t, isvc, v1beta1.EngineComponent, half)
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).PreStepHold = true
	mustReconcile(t, isvc, in)
	expectState := func(want rollout.CanaryState, when string) {
		t.Helper()
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != want {
			t.Fatalf("%s: state %q, want %q (phase %q, weight %d)", when, got, want, phaseOf(isvc), cs.ObservedTrafficWeight)
		}
	}
	expectState(rollout.CanaryStatePreHold, "the hold is set")

	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
	mustReconcile(t, isvc, in)
	expectState(rollout.CanaryStatePreHold, "every canary pod is gone")
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).ObservedTrafficWeight; w != 50 {
		t.Fatalf("the hold keeps its recorded weight, got %d", w)
	}

	// The pods return with the step's capacity met: the hold still waits,
	// and the split it holds is back on the canary revision.
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	mustReconcile(t, isvc, in)
	expectState(rollout.CanaryStatePreHold, "the pods are back")
	expectTargets(t, isvc, v1beta1.EngineComponent, half)

	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	expectState(rollout.CanaryStateServing, "the promote released the hold")
	expectTargets(t, isvc, v1beta1.EngineComponent, half)
}

// At every step of the ladder, the final one included, the loss of every
// canary pod rests the split on the stable revision while it serves, and
// the return of one pod restores the step's share; with nothing serving on
// either revision the split stands as programmed, there being no serving
// revision to move it to.
func TestReconcile_FallbackNeverRoutesToARevisionWithNoServingPodAtAnyStep(t *testing.T) {
	ladder := fourStepLadder(20 * time.Second)
	const replicas = 8
	for step := range ladder {
		t.Run(fmt.Sprintf("step %d at %d%%", step, ladder[step].Traffic), func(t *testing.T) {
			isvc := pinActiveRun(canaryISVC(fourStepLadder(20*time.Second), i32(3600)))
			in := baseInputs(isvc, nil)
			in.DesiredReplicas = replicas
			in.Now = time.Unix(100000, 0)
			// Walk the ladder to the step: each step serves its capacity,
			// and each earlier one soaks and moves on.
			var staged int32
			for i := 0; i <= step; i++ {
				staged = stepStagedCount(ladder[i], replicas)
				in.PerRevisionPods = map[string]int32{"new": staged, "old": replicas - staged}
				mustReconcile(t, isvc, in)
				if i < step {
					in.Now = in.Now.Add(21 * time.Second)
					mustReconcile(t, isvc, in)
				}
			}
			share := ladder[step].Traffic
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			if cs.CurrentStep != int32(step) || cs.ObservedTrafficWeight != share {
				t.Fatalf("the ladder must serve step %d at %d%%, got step %d weight %d phase %q", step, share, cs.CurrentStep, cs.ObservedTrafficWeight, phaseOf(isvc))
			}
			phase, soak := phaseOf(isvc), soakAnchor(isvc)
			served := map[string]trafficWant{"new": {percent: share, latest: true}}
			if share < 100 {
				served["old"] = trafficWant{percent: 100 - share}
			}
			expectTargets(t, isvc, v1beta1.EngineComponent, served)

			// Every canary pod is lost while the stable side serves.
			in.PerRevisionPods = map[string]int32{"new": 0, "old": replicas - staged}
			in.Now = in.Now.Add(5 * time.Second)
			mustReconcile(t, isvc, in)
			expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
			expectStepKept(t, isvc, int32(step), phase, share, soak, "every canary pod is lost")

			// Nothing serves on either revision: the split stands as programmed.
			in.PerRevisionPods = map[string]int32{"new": 0, "old": 0}
			in.Now = in.Now.Add(5 * time.Second)
			mustReconcile(t, isvc, in)
			expectTargets(t, isvc, v1beta1.EngineComponent, served)
			expectStepKept(t, isvc, int32(step), phase, share, soak, "nothing serves")

			// One canary pod serves again: the step's share returns.
			in.PerRevisionPods = map[string]int32{"new": 1, "old": replicas - staged}
			in.Now = in.Now.Add(5 * time.Second)
			mustReconcile(t, isvc, in)
			expectTargets(t, isvc, v1beta1.EngineComponent, served)
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
			expectStepKept(t, isvc, int32(step), phase, share, soak, "one canary pod serves")
		})
	}
}

// heldFinalStepWithFallback is the four-instance manual ladder at its final
// step with 100% traffic moved onto three canary instances and every canary
// pod gone before the release: the held stable instance is the one serving,
// and the split rests on it.
func heldFinalStepWithFallback(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // the split serves under the manual hold
	promoteToFinalStep(t, isvc, in)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	in.Now = in.Now.Add(time.Second)
	res := mustReconcile(t, isvc, in) // 100% moves; the release waits for its own count
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Partition != 1 {
		t.Fatalf("the pass that moves traffic holds the stable instance, got step %d phase %q result %+v", cs.CurrentStep, phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})

	in.PerRevisionPods = map[string]int32{"new": 0, "old": 1}
	in.Now = in.Now.Add(time.Second)
	res = mustReconcile(t, isvc, in)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Partition != 1 || cs.CapacityWaitSince == nil || cs.ObservedTrafficWeight != 100 {
		t.Fatalf("the drain holds the stable instance with its recorded weight and a capacity wait, got step %d phase %q result %+v status %+v", cs.CurrentStep, phaseOf(isvc), res, cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
	return isvc, in
}

// The held final step: the split rests on the held stable instance while no
// canary pod serves, returns to the canary revision on the first pod that
// does while the release still waits for the rest, and the release reads
// the full capacity on its own pass.
func TestReconcile_HeldFinalStepSplitRestsOnTheHeldStableInstance(t *testing.T) {
	isvc, in := heldFinalStepWithFallback(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)

	// The hold stands on the next pass with the split where it rests.
	in.Now = in.Now.Add(time.Minute)
	res := mustReconcile(t, isvc, in)
	if cs.CurrentStep != 1 || res.Partition != 1 || cs.Failed != nil {
		t.Fatalf("the hold stands inside the ready timeout, got step %d result %+v status %+v", cs.CurrentStep, res, cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	// One canary pod serves again: the split returns to the canary revision
	// while the release still waits for the other two.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Second)
	res = mustReconcile(t, isvc, in)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Partition != 1 || cs.CapacityWaitSince == nil {
		t.Fatalf("one pod short of the capacity keeps the hold, got step %d phase %q result %+v status %+v", cs.CurrentStep, phaseOf(isvc), res, cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

	// Every canary instance serves: the release reads the capacity.
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	in.Now = in.Now.Add(time.Second)
	expectReleased(t, isvc, mustReconcile(t, isvc, in), 2)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	in.PerRevisionPods = map[string]int32{"new": 4}
	expectStableAfterRoll(t, isvc, mustReconcile(t, isvc, in))
}

// The ready timeout parks the held final step while the split already rests
// on the held stable instance: the park's write and the fallback agree, the
// recorded weight reads nothing, and the park keeps that split whatever
// serves afterwards.
func TestReconcile_HeldFinalStepTimeoutParkAgreesWithTheFallback(t *testing.T) {
	isvc, in := heldFinalStepWithFallback(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	waitSince := cs.CapacityWaitSince.Time

	in.Now = waitSince.Add(in.DefaultReadyTimeout / 2)
	res := mustReconcile(t, isvc, in)
	if cs.Failed != nil || cs.CurrentStep != 1 || res.Partition != 1 || cs.ObservedTrafficWeight != 100 {
		t.Fatalf("the hold keeps its recorded weight inside the timeout, got result %+v status %+v", res, cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})

	in.Now = waitSince.Add(in.DefaultReadyTimeout)
	res = mustReconcile(t, isvc, in)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 {
		t.Fatalf("the hold must park at the final step on the ready timeout, got phase %q status %+v", phaseOf(isvc), cs)
	}
	if !res.Active || res.Partition != in.DesiredReplicas || res.RequeueAfter != failedRequeue {
		t.Fatalf("the stop holds every Instance where it stands at the parked cadence, got %+v", res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	if cs.ObservedTrafficWeight != 0 {
		t.Fatalf("the park records nothing on the canary revision, got %d", cs.ObservedTrafficWeight)
	}

	// A canary pod serving again does not move a park's split.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = in.Now.Add(time.Minute)
	mustReconcile(t, isvc, in)
	expectUnitState(t, isvc, 2, rollout.CanaryStateFailed, "after a canary pod returned")
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	if cs.ObservedTrafficWeight != 0 {
		t.Fatalf("a park is not re-evaluated, got weight %d", cs.ObservedTrafficWeight)
	}
}

// In a two-member unit the canary path runs through every member: the loss
// of one member's last canary pod rests every member's split on its stable
// revision, the primary's included, and the return of that pod restores
// every member's share.
func TestReconcile_UnitFallsBackWhenAnyMemberLosesItsCanaryPods(t *testing.T) {
	engineServes := map[string]int32{"new": 1, "old": 1}
	decoderServes := map[string]int32{"decnew": 1, "decold": 1}
	for _, tc := range []struct {
		name    string
		engine  map[string]int32
		decoder map[string]int32
	}{
		{"the decoder's canary pod", engineServes, map[string]int32{"decold": 1}},
		{"the engine's canary pod", map[string]int32{"old": 1}, decoderServes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := canaryISVC(twoStep(), nil)
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
			runWithTargets(isvc,
				v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
				v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
			)
			in := baseInputs(isvc, nil)
			in.DesiredReplicas = 2
			in.TargetID = "t1"
			in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "decold"}
			in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: pdMember("decnew", 1)}
			setPDReadyPods(&in, engineServes, decoderServes)
			mustReconcile(t, isvc, in)
			engineHalf := map[string]trafficWant{"new": {percent: 50, latest: true}, "old": {percent: 50}}
			decoderHalf := map[string]trafficWant{"decnew": {percent: 50, latest: true}, "decold": {percent: 50}}
			expectTargets(t, isvc, v1beta1.EngineComponent, engineHalf)
			expectTargets(t, isvc, v1beta1.DecoderComponent, decoderHalf)
			soak := soakAnchor(isvc)

			setPDReadyPods(&in, tc.engine, tc.decoder)
			in.Secondaries[v1beta1.DecoderComponent] = pdMember("decnew", tc.decoder["decnew"])
			in.SecondaryCapacityReady = tc.decoder["decnew"] > 0
			mustReconcile(t, isvc, in)
			expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
			expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100}})
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
			expectTrafficServes(t, isvc, v1beta1.DecoderComponent, in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent])
			expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 50, soak, "a member lost its canary pod")

			setPDReadyPods(&in, engineServes, decoderServes)
			in.Secondaries[v1beta1.DecoderComponent] = pdMember("decnew", 1)
			in.SecondaryCapacityReady = true
			mustReconcile(t, isvc, in)
			expectTargets(t, isvc, v1beta1.EngineComponent, engineHalf)
			expectTargets(t, isvc, v1beta1.DecoderComponent, decoderHalf)
			expectStepKept(t, isvc, 0, v1beta1.RolloutPhasePaused, 50, soak, "the pod serves again")
		})
	}
}

// The unit has one canary path and one stable side, and a side with no
// serving pod carries no weight. Everything while the canary path serves on
// every member and some member's stable side has no pod, whatever this
// member's own pods say. Otherwise the member's own pods decide: the step
// weight while both of its sides serve, nothing while the path is broken and
// its stable side serves, everything while its stable side has no pod and
// its target serves; with no pod view, no stable side, or nothing serving
// on either side the step weight stands.
func TestServedWeight(t *testing.T) {
	stableGone, canaryBroken, neither := sidesServing{canaryPath: true, stableGone: true}, sidesServing{}, sidesServing{stableGone: true}
	for _, tc := range []struct {
		name   string
		weight int32
		unit   sidesServing
		stable string
		pods   map[string]int32
		want   int32
	}{
		{"both sides serve on every member", 30, bothSidesServe, "old", map[string]int32{"new": 1, "old": 1}, 30},
		{"the canary path is broken on some member and this member's stable side serves", 30, canaryBroken, "old", map[string]int32{"old": 1}, 0},
		{"the canary path is broken and nothing serves on either side", 30, canaryBroken, "old", map[string]int32{"old": 0}, 30},
		{"the canary path is broken with no pod view", 30, canaryBroken, "old", nil, 30},
		{"the canary path is broken with no stable side", 30, canaryBroken, "", map[string]int32{"new": 0}, 30},
		{"a substitute for the stable revision carries the share", 30, canaryBroken, "mid", map[string]int32{"mid": 2}, 0},
		{"the final step falls back like any other", 100, canaryBroken, "old", map[string]int32{"old": 1}, 0},
		{"a step with no share has none to move", 0, canaryBroken, "old", map[string]int32{"old": 1}, 0},
		// The unit has one stable side: some member's stable side with no
		// serving pod moves every member's share onto its target while the
		// canary path serves on every member.
		{"the stable side is gone on some member and this member's own stable serves", 30, stableGone, "old", map[string]int32{"new": 1, "old": 1}, 100},
		{"the stable side is gone on this member", 30, stableGone, "old", map[string]int32{"new": 1, "old": 0}, 100},
		{"the stable side is gone on some member and this member has no pod view", 30, stableGone, "old", nil, 100},
		{"the stable side is gone on some member and this member has no stable side", 30, stableGone, "", map[string]int32{"new": 1}, 100},
		{"a step with no share hands it all to the canary revision while the stable side is gone", 0, stableGone, "old", map[string]int32{"new": 1, "old": 1}, 100},
		{"the path serves with no pod view", 30, bothSidesServe, "old", nil, 30},
		{"the path serves with no stable side", 30, bothSidesServe, "", map[string]int32{"new": 1}, 30},
		{"a substitute serving in the stable's place keeps the step's share", 30, bothSidesServe, "mid", map[string]int32{"new": 1, "mid": 1}, 30},
		// With the canary path broken on some member, a member whose own
		// stable side has no pod still hands everything to its serving
		// target: the only pods this member has are its target's.
		{"the path is broken elsewhere, this member's stable side has no pod and its target serves", 30, neither, "old", map[string]int32{"new": 1, "old": 0}, 100},
		{"a step with no share hands it all to the serving target while the path is broken elsewhere", 0, neither, "old", map[string]int32{"new": 7}, 100},
		{"the path is broken elsewhere and this member's stable side serves", 30, neither, "old", map[string]int32{"new": 1, "old": 1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := servedWeight(tc.weight, tc.unit, "new", tc.stable, tc.pods); got != tc.want {
				t.Fatalf("servedWeight = %d, want %d", got, tc.want)
			}
		})
	}
}

// The stable side serves while every member has a serving pod on its stable
// revision, or on the revision serving in its place: the primary's loss and
// a secondary's loss each break it; a member with no pod view, a member
// whose target is its stable revision and a member with no stable revision
// cannot.
func TestStableSideServes(t *testing.T) {
	decoder := bumpedDecoder()
	unit := func(engine map[string]int32, decoder MemberRevisions, decoderPods map[string]int32) ReconcileInputs {
		in := ReconcileInputs{CanaryRevisionHash: "new", StableRevisionHash: "old", PerRevisionPods: engine}
		if decoder.CanaryRevisionHash != "" {
			in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: decoder}
			in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: decoderPods}
		}
		return in
	}
	for _, tc := range []struct {
		name string
		in   ReconcileInputs
		want bool
	}{
		{"the primary's stable serves", unit(map[string]int32{"new": 1, "old": 1}, MemberRevisions{}, nil), true},
		{"the primary's stable has no pod", unit(map[string]int32{"new": 1}, MemberRevisions{}, nil), false},
		{"a revision serving in the primary's stable's place", unit(map[string]int32{"new": 1, "mid": 1}, MemberRevisions{}, nil), true},
		{"the primary has no pod view", unit(nil, MemberRevisions{}, nil), true},
		{"a primary whose target is its stable revision", ReconcileInputs{CanaryRevisionHash: "same", StableRevisionHash: "same", PerRevisionPods: map[string]int32{"other": 1}}, true},
		{"every member serves", unit(map[string]int32{"new": 1, "old": 1}, decoder, map[string]int32{"decnew": 1, "decold": 1}), true},
		{"a secondary's stable has no pod", unit(map[string]int32{"new": 1, "old": 1}, decoder, map[string]int32{"decnew": 1}), false},
		{"a secondary has no pod view", unit(map[string]int32{"new": 1, "old": 1}, decoder, nil), true},
		{"a secondary whose target is its stable revision, with no pod", unit(map[string]int32{"new": 1, "old": 1},
			MemberRevisions{CanaryRevisionHash: "decold", StableRevisionHash: "decold"}, map[string]int32{"decold": 0}), true},
		{"a secondary with no stable revision", unit(map[string]int32{"new": 1, "old": 1},
			MemberRevisions{CanaryRevisionHash: "decnew"}, map[string]int32{"decnew": 1}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := stableSideServes(tc.in); got != tc.want {
				t.Fatalf("stableSideServes = %v, want %v", got, tc.want)
			}
		})
	}
}

// The canary path serves while every bumped member has a serving pod on its
// target: the primary's loss and a secondary's loss each break it, an
// unbumped member and a member with no pod view cannot, and a member with
// no stable revision breaks it like any other once its target has no pod.
func TestCanaryPathServes(t *testing.T) {
	unit := func(engine map[string]int32, decoder MemberRevisions, decoderPods map[string]int32) ReconcileInputs {
		in := ReconcileInputs{CanaryRevisionHash: "new", StableRevisionHash: "old", PerRevisionPods: engine}
		if decoder.CanaryRevisionHash != "" {
			in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: decoder}
			in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: decoderPods}
		}
		return in
	}
	for _, tc := range []struct {
		name string
		in   ReconcileInputs
		want bool
	}{
		{"the primary's target serves", unit(map[string]int32{"new": 1, "old": 1}, MemberRevisions{}, nil), true},
		{"the primary's target has no pod", unit(map[string]int32{"old": 1}, MemberRevisions{}, nil), false},
		{"the primary has no pod view", unit(nil, MemberRevisions{}, nil), true},
		{"an unbumped primary", ReconcileInputs{CanaryRevisionHash: "same", StableRevisionHash: "same", PerRevisionPods: map[string]int32{"other": 1}}, true},
		{"every member serves", unit(map[string]int32{"new": 1, "old": 1}, bumpedDecoder(), map[string]int32{"decnew": 1, "decold": 1}), true},
		{"a secondary's target has no pod", unit(map[string]int32{"new": 1, "old": 1}, bumpedDecoder(), map[string]int32{"decold": 1}), false},
		{"a secondary has no pod view", unit(map[string]int32{"new": 1, "old": 1}, bumpedDecoder(), nil), true},
		{"an unbumped secondary with no pod", unit(map[string]int32{"new": 1, "old": 1},
			MemberRevisions{CanaryRevisionHash: "decold", StableRevisionHash: "decold"}, map[string]int32{"decold": 0}), true},
		{"a secondary with no stable revision and no target pod", unit(map[string]int32{"new": 1, "old": 1},
			MemberRevisions{CanaryRevisionHash: "decnew"}, map[string]int32{"decold": 1}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := canaryPathServes(tc.in); got != tc.want {
				t.Fatalf("canaryPathServes = %v, want %v", got, tc.want)
			}
		})
	}
}

// A bumped member whose unit's canary path is broken writes its share on
// its stable revision while that revision serves, and keeps it on its target
// while the stable revision has no pod; a member of a unit whose stable side
// is gone on some member hands its share to its target; an unbumped member
// and a member with no stable revision serve their target alone either way.
func TestMemberWeightsFallBack(t *testing.T) {
	bumped := bumpedDecoder()
	canaryBroken, stableGone := sidesServing{}, sidesServing{canaryPath: true, stableGone: true}
	if w := memberWeights(bumped, 30, canaryBroken, map[string]int32{"decold": 1}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 0 || w[1].RevisionHash != "decold" || w[1].Percent != 100 {
		t.Fatalf("a broken path rests the member's share on its serving stable revision, got %+v", w)
	}
	if w := memberWeights(bumped, 30, canaryBroken, map[string]int32{"decold": 0}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 30 || w[1].RevisionHash != "decold" || w[1].Percent != 70 {
		t.Fatalf("a stable revision with no pod leaves the member's share standing, got %+v", w)
	}
	if w := memberWeights(bumped, 30, canaryBroken, map[string]int32{"decmid": 1}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 0 || w[1].RevisionHash != "decmid" || w[1].Percent != 100 {
		t.Fatalf("a broken path rests the member's share on the revision serving in its stable's place, got %+v", w)
	}
	if w := memberWeights(bumped, 30, stableGone, map[string]int32{"decnew": 1, "decold": 0}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 100 || w[1].RevisionHash != "decold" || w[1].Percent != 0 {
		t.Fatalf("a stable revision with no pod while the target serves hands the member's share to the target, got %+v", w)
	}
	if w := memberWeights(bumped, 30, stableGone, map[string]int32{"decnew": 1, "decold": 1}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 100 || w[1].RevisionHash != "decold" || w[1].Percent != 0 {
		t.Fatalf("a unit whose stable side is gone on another member hands this member's share to its target too, got %+v", w)
	}
	if w := memberWeights(MemberRevisions{CanaryRevisionHash: "d", StableRevisionHash: "d"}, 30, canaryBroken, map[string]int32{"d": 1}); len(w) != 1 || w[0].Percent != 100 {
		t.Fatalf("an unbumped member serves its revision alone, got %+v", w)
	}
	if w := memberWeights(MemberRevisions{CanaryRevisionHash: "decnew"}, 30, canaryBroken, map[string]int32{"decold": 1}); len(w) != 1 || w[0].RevisionHash != "decnew" || w[0].Percent != 100 {
		t.Fatalf("a member with no stable revision has nothing to fall back to, got %+v", w)
	}
}

// Each member publishes traffic weights for its own revisions.

// Every member of a canary group publishes the ladder's weights on its own
// revisions: the primary's percents at each step, one 100% target on its
// promoted revision at completion and on its stable revision after a
// rollback, and one 100% target on its current revision when the bump left
// it untouched. Routing pairs engine and decoder targets by equal pairing
// protocol values, so a member with no targets has nothing to pair.

func TestReconcile_SecondaryTrafficFollowsTheLadder(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, bumpedDecoder())
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 50, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 50, protocol: pdStableProtocol},
	})

	// The promote advances to the final step, which stages before it shifts.
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("the final step waits for its capacity, got %q", phaseOf(isvc))
	}
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 50, protocol: pdStableProtocol},
	})

	in.PerRevisionPods = map[string]int32{"new": 4}
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	if res := mustReconcile(t, isvc, in); !res.Complete {
		t.Fatalf("the ungated final step completes at 100%%, got %+v", res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 100, protocol: pdCanaryProtocol, latest: true},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true},
	})
}

func TestReconcile_SecondaryTrafficReturnsToStableOnRollback(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, bumpedDecoder())
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	if res := mustReconcile(t, isvc, in); !res.RolledBack {
		t.Fatalf("the request rolls the unit back, got %+v", res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"old": {percent: 100, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decold": {percent: 100, protocol: pdStableProtocol},
	})
}

// A member with no stable revision has nothing to shift traffic from and is
// sent no revert: it serves its target alone through the ladder and through
// a rollback.
func TestReconcile_SecondaryWithoutStableServesItsTarget(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2},
		MemberRevisions{CanaryRevisionHash: "decnew", CanaryPairingProtocol: pdCanaryProtocol})
	mustReconcile(t, isvc, in)
	only := map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}}
	expectTargets(t, isvc, v1beta1.DecoderComponent, only)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.DecoderComponent, only)
}

func TestReconcile_UnbumpedSecondaryKeepsItsRevision(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, MemberRevisions{
		CanaryRevisionHash: "decold", StableRevisionHash: "decold",
		CanaryPairingProtocol: pdStableProtocol, StablePairingProtocol: pdStableProtocol,
	})
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 50, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decold": {percent: 100, protocol: pdStableProtocol, latest: true},
	})
}

// The remainder of a split rests on the stable revision while it serves; a
// stable revision whose instances rolled onto another revision hands the
// remainder to that revision, under no protocol; a pod loss with nothing
// serving in the stable's place, an unknown pod view, no stable identity and
// a single-revision pair all leave the stable revision where it is.
func TestServingStable(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stable       string
		canary       string
		pods         map[string]int32
		want         string
		wantProtocol string
	}{
		{"the stable revision serves", "old", "new", map[string]int32{"old": 1, "new": 1}, "old", "p-old"},
		{"another revision serves in the stable's place", "old", "newer", map[string]int32{"new": 2, "newer": 1}, "new", ""},
		{"the most-serving revision takes the remainder", "old", "newer", map[string]int32{"a": 1, "new": 2, "newer": 3}, "new", ""},
		{"ties go to the lowest hash", "old", "newer", map[string]int32{"b": 1, "a": 1}, "a", ""},
		{"nothing serves in the stable's place", "old", "new", map[string]int32{"new": 2, "old": 0}, "old", "p-old"},
		{"the pod view is unknown", "old", "new", nil, "old", "p-old"},
		{"no stable identity", "", "new", map[string]int32{"new": 1, "other": 1}, "", "p-old"},
		{"a single-revision pair", "same", "same", map[string]int32{"other": 1}, "same", "p-old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, protocol := servingStable(tc.stable, "p-old", tc.canary, tc.pods)
			if got != tc.want || protocol != tc.wantProtocol {
				t.Fatalf("servingStable = %q under %q, want %q under %q", got, protocol, tc.want, tc.wantProtocol)
			}
		})
	}
}

func TestMemberWeights(t *testing.T) {
	bumped := bumpedDecoder()
	if w := memberWeights(bumped, 30, bothSidesServe, nil); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 30 || !w[0].LatestRevision || w[0].PairingProtocol != pdCanaryProtocol ||
		w[1].RevisionHash != "decold" || w[1].Percent != 70 || w[1].LatestRevision || w[1].PairingProtocol != pdStableProtocol {
		t.Fatalf("a bumped member splits like the primary, got %+v", w)
	}
	if w := memberWeights(bumped, 30, bothSidesServe, map[string]int32{"decnew": 1, "decmid": 1}); len(w) != 2 ||
		w[0].RevisionHash != "decnew" || w[0].Percent != 30 ||
		w[1].RevisionHash != "decmid" || w[1].Percent != 70 || w[1].LatestRevision || w[1].PairingProtocol != "" {
		t.Fatalf("a member whose stable revision serves nothing splits onto the revision serving in its place, got %+v", w)
	}
	if w := memberWeights(MemberRevisions{CanaryRevisionHash: "d", StableRevisionHash: "d", CanaryPairingProtocol: "p"}, 30, bothSidesServe, nil); len(w) != 1 ||
		w[0].RevisionHash != "d" || w[0].Percent != 100 || !w[0].LatestRevision || w[0].PairingProtocol != "p" {
		t.Fatalf("an unbumped member serves its revision alone, got %+v", w)
	}
	if w := memberWeights(MemberRevisions{CanaryRevisionHash: "decnew"}, 30, bothSidesServe, nil); len(w) != 1 || w[0].RevisionHash != "decnew" || w[0].Percent != 100 {
		t.Fatalf("a member with no stable revision serves its target alone, got %+v", w)
	}
	if w := memberWeights(MemberRevisions{StableRevisionHash: "decold"}, 30, bothSidesServe, nil); w != nil {
		t.Fatalf("a member with no target has no weights, got %+v", w)
	}
	if w := stableAlone(memberSide{target: "decnew", stable: "decold", stableProtocol: pdStableProtocol}); len(w) != 1 || w[0].RevisionHash != "decold" || w[0].Percent != 100 || w[0].LatestRevision || w[0].PairingProtocol != pdStableProtocol {
		t.Fatalf("a rolled-back member returns to its stable revision, got %+v", w)
	}
	if w := stableAlone(memberSide{target: "decnew"}); w != nil {
		t.Fatalf("a member with no stable revision has nothing to return to, got %+v", w)
	}
}

// A new rollout target keeps traffic on serving revisions.

// A traffic target names a revision only while that revision has a serving
// pod. Two transitions can leave a split standing over pods that are gone: a
// re-target of a canary in flight, whose replaced canary is rebuilt under its
// weight while the new revision stages, and a re-target from the done
// sentinel, whose pre-canary stable has rolled onto the finished canary by
// the time the new step's remainder is written. The stories below walk the
// passes of each transition and check every write against the pass's own
// pod view.

// expectStaging asserts the pass left the unit staging its step at Pending.
func expectStaging(t *testing.T, isvc *v1beta1.InferenceService, steps int) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if got := rollout.StateOf(cs, phaseOf(isvc), steps); got != rollout.CanaryStateStaging {
		t.Fatalf("state %q, want %q (phase %q, status %+v)", got, rollout.CanaryStateStaging, phaseOf(isvc), cs)
	}
}

// twoReplicaSplit is the manual two-step canary on a two-replica Component
// at its first step: one instance held on the stable revision, one serving
// the canary, the split programmed under the manual hold.
func twoReplicaSplit(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 1})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, latest: true},
		"old": {percent: 50},
	})
	return isvc, in
}

// A re-target while the split serves: the replaced canary's weight returns
// to the stable revision on the pass that starts again, stays there while that
// canary's only pod is replaced and the new revision is not yet Ready, and
// the new step's gate restores the split on the revision that now serves.
func TestReconcile_RetargetMidSplitReturnsTrafficToStable(t *testing.T) {
	isvc, in := twoReplicaSplit(t)

	in.CanaryRevisionHash, in.TargetID = "newer", "t2"
	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, 2)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

	// The replaced canary's pod is rebuilt; its replacement is not Ready.
	in.PerRevisionPods = map[string]int32{"old": 1}
	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, 2)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

	// The new revision reaches the step's capacity.
	in.PerRevisionPods = map[string]int32{"old": 1, "newer": 1}
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("the restored split holds at the manual gate, got %q", phaseOf(isvc))
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"newer": {percent: 50, latest: true},
		"old":   {percent: 50},
	})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
}

// pdMember is the decoder's revision pair as the dispatcher resolves it for
// the traffic writer.
func pdMember(target string, readyCapacity int32) MemberRevisions {
	return MemberRevisions{CanaryRevisionHash: target, StableRevisionHash: "decold", ReadyCanaryCapacity: readyCapacity, DesiredReplicas: 2}
}

// setPDReadyPods writes the primary's and the group's ready pod views: the
// engine's ready pods are the primary view and the engine entry of the group
// view alike.
func setPDReadyPods(in *ReconcileInputs, engine, decoder map[string]int32) {
	in.PerRevisionPods = engine
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{
		v1beta1.EngineComponent:  engine,
		v1beta1.DecoderComponent: decoder,
	}
}

// The same re-target in a two-member unit: every member's replaced weight
// returns to its own stable revision, the whole unit waits for every
// member's new capacity, and the gate restores every member's split.
func TestReconcile_RetargetMidSplitReturnsEveryMemberToStable(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
	)
	in := baseInputs(isvc, nil)
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "decold"}
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: pdMember("decnew", 1)}
	setPDReadyPods(&in, map[string]int32{"new": 1, "old": 1}, map[string]int32{"decnew": 1, "decold": 1})
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 50, latest: true}, "old": {percent: 50}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 50, latest: true}, "decold": {percent: 50}})

	// Both members re-target; neither new revision has capacity yet.
	in.CanaryRevisionHash, in.TargetID = "newer", "t2"
	in.Secondaries[v1beta1.DecoderComponent] = pdMember("decnewer", 0)
	in.SecondaryCapacityReady = false
	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, 2)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100}})

	// The replaced pods of both members are rebuilt before anything new is Ready.
	setPDReadyPods(&in, map[string]int32{"old": 1}, map[string]int32{"decold": 1})
	mustReconcile(t, isvc, in)
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
	expectTrafficServes(t, isvc, v1beta1.DecoderComponent, in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent])

	// The engine's new pod is Ready first; the split waits for the decoder.
	setPDReadyPods(&in, map[string]int32{"old": 1, "newer": 1}, map[string]int32{"decold": 1})
	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, 2)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100}})

	// The decoder's new capacity is up: the split is restored on every member.
	setPDReadyPods(&in, map[string]int32{"old": 1, "newer": 1}, map[string]int32{"decold": 1, "decnewer": 1})
	in.Secondaries[v1beta1.DecoderComponent] = pdMember("decnewer", 1)
	in.SecondaryCapacityReady = true
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"newer": {percent: 50, latest: true}, "old": {percent: 50}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnewer": {percent: 50, latest: true}, "decold": {percent: 50}})
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
	expectTrafficServes(t, isvc, v1beta1.DecoderComponent, in.GroupReadyPerRevisionPods[v1beta1.DecoderComponent])
}

// doneRollingTwoReplicas drives the two-replica canary to its done sentinel:
// the final step shifted 100% onto the canary with no drain window, the
// kept stable instance is released and, still serving the pre-canary stable,
// has begun its roll.
func doneRollingTwoReplicas(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc, in := twoReplicaSplit(t)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 2 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting || res.Complete {
		t.Fatalf("the final step must set the done sentinel with the kept stable instance still rolling, got step %d phase %q res %+v", cs.CurrentStep, phaseOf(isvc), res)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	return isvc, in
}

// A re-target from the done sentinel: the released stable instance rolls onto the
// finished canary, so nothing serves the pre-canary stable the new canary
// still records as its rollback target. The new step's remainder is written
// on the revision that serves in that stable's place, and the identity the
// rollback returns to is left as it is.
func TestReconcile_RetargetAfterCutoverSplitsOnTheRevisionThatServes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		atRetarget    map[string]int32
		afterRetarget map[string]trafficWant
	}{
		{
			name:          "the kept stable instance has finished rolling when the target lands",
			atRetarget:    map[string]int32{"new": 2},
			afterRetarget: map[string]trafficWant{"new": {percent: 100}},
		},
		{
			name:          "the kept stable instance is still rolling when the target lands",
			atRetarget:    map[string]int32{"new": 1, "old": 1},
			afterRetarget: map[string]trafficWant{"old": {percent: 100}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, in := doneRollingTwoReplicas(t)

			in.CanaryRevisionHash, in.TargetID = "newer", "t2"
			in.PerRevisionPods = tc.atRetarget
			mustReconcile(t, isvc, in)
			expectStaging(t, isvc, 2)
			expectTargets(t, isvc, v1beta1.EngineComponent, tc.afterRetarget)
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

			// The kept stable instance's roll lands: nothing serves the pre-canary stable, so
			// the finished canary carries the whole remainder in its place.
			in.PerRevisionPods = map[string]int32{"new": 2}
			mustReconcile(t, isvc, in)
			expectStaging(t, isvc, 2)
			expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100}})
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)

			// The other instance rolls onto the new target and meets the step's capacity.
			in.PerRevisionPods = map[string]int32{"new": 1, "newer": 1}
			mustReconcile(t, isvc, in)
			if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
				t.Fatalf("the split holds at the manual gate, got %q", phaseOf(isvc))
			}
			expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
				"newer": {percent: 50, latest: true},
				"new":   {percent: 50},
			})
			expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
			if got := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StableRevisionHash; got != "old" {
				t.Fatalf("the traffic substitute must not rewrite the rollback identity, got %q", got)
			}
		})
	}
}

// A stopped group holds its instances until the operator resumes or rolls it back.

// splitAllOnCanaryBothMembers reads the cutover's split standing on both
// members: everything on the canary revision.
func splitAllOnCanaryBothMembers(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
}

// The first split sends traffic to the revision that can serve it.

// One of two engines serves version 2. When no version 1 pod serves,
// the first step sends all traffic to version 2 and warns once.
func TestFirstSplit_StableGoneAtOpenWarnsOnce(t *testing.T) {
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 0})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 100, latest: true},
	})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "Warning", "engine canary step 0",
		"no pod serves engine stable revision old, so its 90% share of the traffic goes to engine revision new (1 pod serving)",
		"the traffic returns to a stable revision when a pod of it serves again")

	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 100, latest: true},
	})
	expectNoEvents(t, rec)
}

func TestFirstSplit_IntermediateRevisionReturnsDuringTheSamePause(t *testing.T) {
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{
		Component: v1beta1.EngineComponent, Revision: "v3", StableRevision: "old",
	})
	in := baseInputs(isvc, map[string]int32{"v3": 1})
	in.CanaryRevisionHash, in.TargetID, in.DesiredReplicas = "v3", "t3", 2
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share of the traffic goes to engine revision v3")

	in.PerRevisionPods["v2"] = 1
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"v3": {percent: 10, latest: true},
		"v2": {percent: 90},
	})
	expectNoEvents(t, rec)

	delete(in.PerRevisionPods, "v2")
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"v3": {percent: 100, latest: true}})
	if events := eventsFrom(rec); len(events) != 0 {
		t.Fatalf("version 1 served no traffic between the two losses of version 2, got %v", events)
	}
}

func TestFirstSplit_TheEngineRouteComesFromThePreviousRun(t *testing.T) {
	t.Run("capacity ready", func(t *testing.T) {
		isvc, in, rec := inheritedEngineRoute(t)
		checkInheritedFirstSplit(t, isvc, in, rec)
	})
	t.Run("one of two required engines serves", func(t *testing.T) {
		isvc, in, rec := inheritedEngineRoute(t)
		in.DesiredReplicas = 20
		mustReconcile(t, isvc, in)
		expectStaging(t, isvc, len(fourSteps()))
		expectNoEvents(t, rec)
		in.PerRevisionPods["new"] = 2
		checkInheritedFirstSplit(t, isvc, in, rec)
	})
}

func checkInheritedFirstSplit(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs, rec *record.FakeRecorder) {
	t.Helper()
	mustReconcile(t, isvc, in)
	if cs := isvc.Status.Canary; cs == nil || cs.CurrentStep != 0 || cs.ObservedTrafficWeight != 10 || cs.TargetID != in.TargetID {
		t.Fatalf("expected the first 10 percent step on the fresh target, got %+v", cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true, protocol: pdCanaryProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, latest: true, protocol: pdCanaryProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "no pod serves engine stable revision old", "90% share")
	mustReconcile(t, isvc, in)
	expectNoEvents(t, rec)
}

func TestFirstSplit_AWaitCanAlreadyHaveReportedTheLoss(t *testing.T) {
	t.Run("capacity returns", func(t *testing.T) { checkWarningAfterWait(t, false) })
	t.Run("operator pauses and resumes", func(t *testing.T) { checkWarningAfterWait(t, true) })
	t.Run("the operator takes the push back", func(t *testing.T) { checkFirstSplitAfterWaitEnds(t, false) })
	t.Run("the operator removes the group", func(t *testing.T) { checkFirstSplitAfterWaitEnds(t, true) })
	t.Run("saved warning names with no canary record", func(t *testing.T) {
		isvc := canaryISVC(fourSteps(), nil)
		in := baseInputs(isvc, nil)
		in.DesiredReplicas = 20
		rec := record.NewFakeRecorder(16)
		in.Recorder = rec
		setFirstWaitWarnings(&isvc.Status, firstWaitKey(in.Component), string(in.Component))
		checkSplitWithLateStableRevision(t, isvc, in, rec)
	})
}

func checkWarningAfterWait(t *testing.T, pause bool) {
	t.Helper()
	isvc, in, rec := firstWaitWithAnEngineWarning(t)
	if pause {
		annotate(isvc, constants.PausedRolloutAnnotation, "true")
		mustReconcile(t, isvc, in)
		expectNoEvents(t, rec)
		delete(isvc.Annotations, constants.PausedRolloutAnnotation)
	}
	in.PerRevisionPods["new"] = 2
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	expectNoEvents(t, rec)
}

func firstWaitWithAnEngineWarning(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{
		Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old",
	})
	writeTraffic(isvc, v1beta1.EngineComponent, "new", "old", "", "", 0)
	in := baseInputs(isvc, map[string]int32{"new": 1})
	in.TargetID, in.DesiredReplicas = "t1", 20
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, len(fourSteps()))
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "100% share")
	return isvc, in, rec
}

func checkFirstSplitAfterWaitEnds(t *testing.T, removeGroup bool) {
	t.Helper()
	isvc, in, rec := firstWaitWithAnEngineWarning(t)
	if removeGroup {
		plan := isvc.Spec.Rollout
		isvc.Spec.Rollout, isvc.Status.Rollout = nil, nil
		ReleaseUndeclaredUnits(isvc, rollout.Policies{})
		isvc.Spec.Rollout = plan
	} else {
		openFirstWaitTestRun(t, isvc, &in, "old", "old")
		mustReconcile(t, isvc, in)
		expectOneEvent(t, rec, EventReasonCanaryTargetReverted)
	}
	if rollout.CanaryStatusFor(&isvc.Status, in.Component) != nil {
		t.Fatal("the engine still has a canary")
	}
	if members, ok := isvc.Status.Annotations[firstWaitKey(in.Component)]; ok {
		t.Errorf("the canary ended with warning members %q still on the service", members)
	}
	checkSplitWithLateStableRevision(t, isvc, in, rec)
}

func checkSplitWithLateStableRevision(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs, rec *record.FakeRecorder) {
	t.Helper()
	openFirstWaitTestRun(t, isvc, &in, "third", "")
	if rollout.CanaryStatusFor(&isvc.Status, in.Component) != nil {
		t.Fatal("the run must wait for the replica to identify the stable revision")
	}
	in.StableRevisionHash = "old"
	in.PerRevisionPods = map[string]int32{"third": 2}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, in.Component, map[string]trafficWant{"third": {percent: 100, latest: true}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share of the traffic goes to engine revision third")
}

func openFirstWaitTestRun(t *testing.T, isvc *v1beta1.InferenceService, in *ReconcileInputs, target, stable string) {
	t.Helper()
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: in.Component, Revision: target, StableRevision: stable})
	isvc.Status.Rollout.ActiveRun.RunID = "run-" + target
	group := &isvc.Spec.Rollout.Groups[0]
	if err := BindRun(t.Context(), nil, isvc, group, RunOpen{}); err != nil {
		t.Fatal(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, group)
	in.CanaryRevisionHash, in.StableRevisionHash = target, stable
}

// Traffic returns to the stable revision when its pods serve again.

// A split never names a revision with no serving pod while the other
// revision serves: the share of a stable revision whose pods are all lost
// goes to the revision that serves, under a revert and under a stop as at
// a step, with a Warning naming the member, and comes back with a Normal
// when a stable pod serves again. With nothing serving on either side the
// split stands: a loss with nothing to move onto is the workload's repair.
// The shape is 8 engines beside 8 decoders under a four-step canary.

// servingFirstStep walks the unit to its first split serving under the
// manual hold: one engine and one decoder on the canary revision beside
// seven on the stable one, 10 percent to the canary revision on both.
func servingFirstStep(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in, rec := eightByEight(fourSteps(), map[string]int32{"new": 1, "old": 7})
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 90, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 90, protocol: pdStableProtocol},
	})
	eventsFrom(rec)
	return isvc, in, rec
}

func engineState(isvc *v1beta1.InferenceService) rollout.CanaryState {
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	return rollout.StateOf(cs, phaseOf(isvc), len(isvc.Spec.Rollout.Groups[0].Canary.Steps))
}

func expectNoEvents(t *testing.T, rec *record.FakeRecorder) {
	t.Helper()
	if events := eventsFrom(rec); len(events) != 0 {
		t.Fatalf("a pass that changes nothing repeats nothing, got %v", events)
	}
}

// The operator rolls back at the first step and the revert writes 100
// percent onto version 1 while its pods serve. Then the node under every
// version 1 pod stops: no stable pod serves on either member while the
// rejected pods still do. The traffic follows the pods that serve, with one
// Warning naming both members; a pass that changes nothing repeats nothing;
// when the version 1 pods serve again the traffic is back on them with one
// Normal.
func TestRevert_RestsOnTheRejectedRevisionWhileNoStablePodServes(t *testing.T) {
	isvc, in, rec := servingFirstStep(t)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateRollingBack {
		t.Fatalf("state %q, want RollingBack", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	eventsFrom(rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 0}, map[string]int32{"new": 1, "old": 7})
	decoderOf(&in, 1, 0, true, map[string]int32{"decnew": 1, "decold": 7})
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateRollingBack {
		t.Fatalf("state %q, want RollingBack: the revert goes on", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "engine stable revision old", "decoder stable revision decold", "rollback")

	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectNoEvents(t, rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficBackOnStable, "engine stable revision old", "decoder stable revision decold")
}

// A revert that finds no pod serving on either side leaves the split as it
// stands: there is nothing to move the traffic onto.
func TestRevert_KeepsItsSplitWhileNothingServes(t *testing.T) {
	isvc, in, rec := servingFirstStep(t)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	mustReconcile(t, isvc, in)
	eventsFrom(rec)

	enginePods(&in, map[string]int32{}, map[string]int32{"new": 1, "old": 7})
	decoderOf(&in, 0, 0, false, map[string]int32{"decnew": 1, "decold": 7})
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateRollingBack {
		t.Fatalf("state %q, want RollingBack", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectNoEvents(t, rec)
}

// The canary engine pod is lost at the first step and stays lost past the
// ready timeout: the unit stops Failed with the traffic on version 1. The
// pod serving again gives the stopped canary nothing back. Then every
// version 1 pod is lost: the traffic goes to the pods that serve, with one
// Warning; when a version 1 pod serves again the traffic is back on it,
// the stop's resting place, with one Normal.
func TestStopped_TrafficFollowsTheServingPodsUnderTheStop(t *testing.T) {
	isvc, in, rec := servingFirstStep(t)
	enginePods(&in, map[string]int32{"new": 0, "old": 7}, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	in.Now = in.Now.Add(in.DefaultReadyTimeout + 1)
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateFailed {
		t.Fatalf("state %q, want Failed: the pod stayed lost past the ready timeout", got)
	}
	eventsFrom(rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectNoEvents(t, rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 0}, nil)
	decoderOf(&in, 1, 0, true, nil)
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateFailed {
		t.Fatalf("state %q, want Failed: the stop stands", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "engine stable revision old", "decoder stable revision decold", "stopped")

	mustReconcile(t, isvc, in)
	expectNoEvents(t, rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficBackOnStable, "engine stable revision old", "decoder stable revision decold")
}

// A capacity-ahead first step (every Instance but the held one on the
// canary revision at 0 percent) over a service whose last cutover left 100
// percent on version 1: seven engines serve version 2, the one held
// version 1 engine does not, and the decoder's canary Instances are still
// coming up. The engine's traffic goes to its seven serving pods, with one
// Warning, instead of naming version 1 with no pod behind it; the decoder,
// whose stable pods serve, keeps everything on them.
func TestCapacityAheadStep_EngineTrafficGoesToItsServingPodsWhileItsHeldStablePodIsDown(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("100%"), Traffic: 0, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc, in, rec := eightByEight(steps, map[string]int32{"new": 7, "old": 0})
	decoderOf(&in, 0, 8, false, nil)
	writeTraffic(isvc, v1beta1.EngineComponent, "", "old", "", pdStableProtocol, 0)
	writeTraffic(isvc, v1beta1.DecoderComponent, "", "decold", "", pdStableProtocol, 0)
	mustReconcile(t, isvc, in) // opens the record; the decoder is short, so the step waits
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateStaging {
		t.Fatalf("state %q, want Staging: the decoder's canary Instances are still coming up", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "engine stable revision old")
}

// A group sends the same traffic share to each member's stable revision.

// The stable side of a prefill/decode unit's split is one side for the
// whole unit, as the canary path is. 12 prefill and 8 decode under
// 10/30/60/100 are at the final step's staging with the step before having
// left 60 percent on version 2 and 40 on version 1 on both members.

// TestStableSide_OneMembersLastStablePodMovesTheWholeUnit: the engine's
// last version 1 pod is lost while the decoder still has one. Both members'
// splits move wholly onto version 2 on the pass that reads the loss, so no
// request is split between a version 2 engine and a version 1 decoder, and
// one Warning names the engine's loss and the decoder's share that went
// with it; a pass with nothing changed repeats nothing; the engine's
// version 1 pod serving again puts the 60/40 split back on both members
// with one Normal that speaks for the unit.
func TestStableSide_OneMembersLastStablePodMovesTheWholeUnit(t *testing.T) {
	isvc, in := fixtureStagingFinalPD12(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	splitStandsAtSixtyForty(t, isvc)

	evEngineStablePodsGonePD12(isvc, &in)
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "Warning", "engine canary step 3",
		"no pod serves engine stable revision old, so its 40% share of the traffic goes to engine revision new (9 pods serving)",
		"the unit has one stable side, so the decoder's 40% share on stable revision decold goes to decoder revision decnew (5 pods serving) with it",
		"serves on every member again")

	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectNoEvents(t, rec)

	in.PerRevisionPods = map[string]int32{"new": 9, "old": 1}
	decoderServesAt(&in, 5, 1, 8, false)
	mustReconcile(t, isvc, in)
	splitStandsAtSixtyForty(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficBackOnStable, "Normal", "engine canary step 3",
		"a pod serves the stable revision on every member again",
		"the 40% share of the traffic is back on engine stable revision old",
		"the 40% share of the traffic is back on decoder stable revision decold")
}

// TestStableSide_TheDecodersLastStablePodMovesTheEngineToo: the decoder's
// held version 1 pod is lost while the engine still has two; the engine's
// split follows the decoder's onto version 2 and the Warning names the
// decoder's loss first, then the engine's share that went with it.
func TestStableSide_TheDecodersLastStablePodMovesTheEngineToo(t *testing.T) {
	isvc, in := fixtureStagingFinalPD12(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	evDecoderStablePodsGonePD12(isvc, &in)
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "Warning",
		"no pod serves decoder stable revision decold, so its 40% share of the traffic goes to decoder revision decnew (5 pods serving)",
		"the unit has one stable side, so the engine's 40% share on stable revision old goes to engine revision new (9 pods serving) with it")
}

// TestStableSide_WithTheCanaryPathBrokenEachMemberRestsOnItsOwnPods: the
// engine has no version 1 pod and the decoder no version 2 pod, so no one
// version serves on both members and the unit cannot move together. Each
// member rests on the pods it has: the engine on version 2 alone, the
// decoder on version 1 alone. The Warning names the engine's own loss and
// no share that followed it.
func TestStableSide_WithTheCanaryPathBrokenEachMemberRestsOnItsOwnPods(t *testing.T) {
	isvc, in := fixtureStagingFinalPD12(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	in.PerRevisionPods = map[string]int32{"new": 9}
	decoderServesAt(&in, 0, 1, 8, false)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	events := eventsFrom(rec)
	if len(events) != 1 || !strings.Contains(events[0], EventReasonCanaryTrafficOffStable) || !strings.Contains(events[0], "no pod serves engine stable revision old") {
		t.Fatalf("want one Warning naming the engine's loss, got %v", events)
	}
	if strings.Contains(events[0], "one stable side") {
		t.Fatalf("no share followed the engine's loss while the canary path is broken, got %q", events[0])
	}
}

// TestStableSide_AStoppedUnitKeepsOneStableSideToo: 8 engines beside 8
// decoders stop Failed at the first step with the traffic on version 1.
// Then every version 1 engine pod is lost while the decoder keeps its seven
// and a version 2 pod serves on both members: the engine's traffic goes to
// its version 2 pod and the decoder's goes with it, so the stopped unit's
// requests stay within one version; the next pass holds it there; when a
// version 1 engine pod serves again both members return to version 1,
// where the stop rests them.
func TestStableSide_AStoppedUnitKeepsOneStableSideToo(t *testing.T) {
	isvc, in, rec := servingFirstStep(t)
	enginePods(&in, map[string]int32{"new": 0, "old": 7}, nil)
	mustReconcile(t, isvc, in)
	in.Now = in.Now.Add(in.DefaultReadyTimeout + 1)
	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateFailed {
		t.Fatalf("state %q, want Failed: the pod stayed lost past the ready timeout", got)
	}
	eventsFrom(rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 0}, nil)
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "stopped at step 0",
		"no pod serves engine stable revision old, so its 100% share of the traffic goes to engine revision new (1 pod serving)",
		"the unit has one stable side, so the decoder's 100% share on stable revision decold goes to decoder revision decnew (1 pod serving) with it")

	mustReconcile(t, isvc, in)
	if got := engineState(isvc); got != rollout.CanaryStateFailed {
		t.Fatalf("state %q, want Failed: the stop stands", got)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectNoEvents(t, rec)

	enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficBackOnStable, "stopped at step 0",
		"a pod serves the stable revision on every member again",
		"the 100% share of the traffic is back on engine stable revision old",
		"the 100% share of the traffic is back on decoder stable revision decold")
}

func TestFirstSplit_TheOldEngineAndDecoderBothHaveToServe(t *testing.T) {
	t.Run("both first warn at the split", func(t *testing.T) { checkPairedFirstSplit(t, false) })
	t.Run("the engine warned during the wait", func(t *testing.T) { checkPairedFirstSplit(t, true) })
}

func checkPairedFirstSplit(t *testing.T, engineWarned bool) {
	t.Helper()
	isvc, in, first := eightByEight(fourSteps(), map[string]int32{"new": 1})
	if engineWarned {
		writeTraffic(isvc, v1beta1.EngineComponent, "new", "old", pdCanaryProtocol, pdStableProtocol, 0)
	}
	decoderOf(&in, 0, 0, false, nil)
	mustReconcile(t, isvc, in)
	if engineWarned {
		expectOneEvent(t, first, EventReasonCanaryTrafficOffStable, "no pod serves engine stable revision old", "100% share")
	} else {
		expectNoEvents(t, first)
	}

	decoderOf(&in, 1, 0, true, nil)
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)

	recovery := record.NewFakeRecorder(16)
	in.Recorder = recovery
	if engineWarned {
		decoderOf(&in, 1, 7, true, nil)
	} else {
		enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	}
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectNoEvents(t, recovery)

	enginePods(&in, map[string]int32{"new": 1, "old": 7}, nil)
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 90, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 90, protocol: pdStableProtocol},
	})
	expectOneEvent(t, recovery, EventReasonCanaryTrafficBackOnStable, "the 90% share of the traffic is back on engine", "back on decoder")
	words := []string{"no pod serves decoder stable revision decold", "serves on every member again"}
	if !engineWarned {
		words = append(words, "no pod serves engine stable revision old")
	}
	expectOneEvent(t, first, EventReasonCanaryTrafficOffStable, words...)
}

func TestServingIntermediateEngineAllowsTheOldDecoderToTakeTraffic(t *testing.T) {
	isvc, in, rec := eightByEight(fourSteps(), map[string]int32{"new": 1})
	writeTraffic(isvc, v1beta1.EngineComponent, "new", "old", pdCanaryProtocol, pdStableProtocol, 0)
	decoderOf(&in, 0, 0, false, nil)
	mustReconcile(t, isvc, in)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "100% share")
	enginePods(&in, map[string]int32{"new": 1, "middle": 1}, nil)
	decoderOf(&in, 1, 0, true, nil)
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "decoder stable revision decold",
		"the traffic returns to a stable revision when a pod of it serves again")
	decoderOf(&in, 1, 7, true, nil)
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 10, protocol: pdCanaryProtocol, latest: true}, "middle": {percent: 90},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 10, protocol: pdCanaryProtocol, latest: true}, "decold": {percent: 90, protocol: pdStableProtocol},
	})
}

// When analysis stops a rollout, its step determines where traffic goes.

// A metric gate that cannot read health stops the unit once the stall has
// outlived the ready timeout. Where the stop lands decides the traffic. At
// the final step the drain had shifted everything onto the canary revision
// and kept one stable Instance of each member for exactly this case, so the
// stop hands the traffic back to it. At an earlier step the stable side
// still carries its share, so the stop leaves the step's split as it stands.

func init() {
	for id, reader := range map[string]func(t *testing.T, isvc *v1beta1.InferenceService){
		"canary/Draining[A]/sample[stalled]": splitReturnedToStable,
		"canary/Serving[A]/sample[stalled]":  splitStandsAtHalf,
	} {
		cellAlso[id] = reader
	}
}

// stallGate is a metric gate sampled every minute with a failure limit of
// three, under the default policy for a sample that cannot be read.
func stallGate() *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: time.Minute},
		FailureLimit: 3,
		Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
	}
}

// twoOfEachUnit is two engines beside two decoders in one canary group, the
// run recorded toward new/decnew over old/decold, one Instance of each
// member serving the canary revision beside one on the stable revision,
// under a ten-minute ready timeout.
func twoOfEachUnit(steps []v1beta1.RolloutGroupStep) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(steps, nil, map[string]int32{"new": 1, "old": 1})
	in.DesiredReplicas = 2
	in.DefaultReadyTimeout = 10 * time.Minute
	decoderServes(&in, 1, 1, true)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = 2
	in.Secondaries[v1beta1.DecoderComponent] = m
	return isvc, in
}

// sampleInconclusive dates one sample the gate cannot read d after the pass
// before.
func sampleInconclusive(in *ReconcileInputs, d time.Duration) {
	in.Now = in.Now.Add(d)
	withSampler(analysis.Inconclusive)(in)
}

// expectStoppedOnStall reads the stop a stall records: Failed with the
// reason AnalysisStalled at step, every Instance of the primary held where
// it stands.
func expectStoppedOnStall(t *testing.T, isvc *v1beta1.InferenceService, res *Result, step int32) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	state := rollout.StateOf(cs, phaseOf(isvc), len(isvc.Spec.Rollout.Groups[0].Canary.Steps))
	if state != rollout.CanaryStateFailed || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureAnalysisStalled {
		t.Fatalf("a stall past the ready timeout stops the unit Failed with AnalysisStalled, got state %q failed %+v", state, cs.Failed)
	}
	if cs.CurrentStep != step {
		t.Fatalf("the stop keeps the step the stall landed on: step %d, want %d", cs.CurrentStep, step)
	}
	if res.Partition != 2 {
		t.Fatalf("the stop holds every Instance where it stands: partition %d, want 2", res.Partition)
	}
}

// splitAtTenBothMembers reads the first step's split standing on both
// members: 10 to the canary revision, 90 to the stable one.
func splitAtTenBothMembers(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 90, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 90, protocol: pdStableProtocol},
	})
}

// splitReturnedToStable reads a one-member unit's traffic back on its stable
// revision alone after a stop from the drain.
func splitReturnedToStable(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
}

// Two engines and two decoders under a 10 percent first step held for a
// promote and a final step behind the metric gate. The promote shifts 100
// percent onto version 2 on both members and the gate keeps the one version
// 1 Instance of each. Every sample reads inconclusive. The one that lands
// eleven minutes after the shift stops the unit at the final step, and the
// stop hands both members' traffic back to their kept version 1 Instance.
func TestReconcile_StallAtTheFinalStepReturnsTrafficToTheKeptStableInstances(t *testing.T) {
	isvc, in := twoOfEachUnit([]v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}, Analysis: stallGate()},
	})
	mustReconcile(t, isvc, in) // the first split serves at 10 percent under the manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	withSampler(analysis.Inconclusive)(&in)
	mustReconcile(t, isvc, in) // 100 percent shifts and the gate holds on an unreadable sample
	sampleInconclusive(&in, time.Minute)
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("an unreadable sample inside the ready timeout holds the gate, got phase %q", phaseOf(isvc))
	}
	splitAllOnCanaryBothMembers(t, isvc)

	sampleInconclusive(&in, 10*time.Minute)
	res := mustReconcile(t, isvc, in)
	expectStoppedOnStall(t, isvc, res, 1)
	splitRestsOnStable(t, isvc)
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).ObservedTrafficWeight; w != 0 {
		t.Fatalf("the record carries the returned split: weight %d, want 0", w)
	}
}

// The same two engines and two decoders with the metric gate on the first
// step, serving 10 percent. Every sample reads inconclusive. The one that
// lands eleven minutes after the split first served stops the unit at step
// 0, where the stable side still carries 90 percent, so the stop leaves the
// step's split as it stands on both members.
func TestReconcile_StallAtAnEarlierStepKeepsTheStepSplit(t *testing.T) {
	isvc, in := twoOfEachUnit([]v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}, Analysis: stallGate()},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	})
	withSampler(analysis.Inconclusive)(&in)
	mustReconcile(t, isvc, in) // the split serves at 10 percent and the gate holds on an unreadable sample
	sampleInconclusive(&in, time.Minute)
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("an unreadable sample inside the ready timeout holds the gate, got phase %q", phaseOf(isvc))
	}
	splitAtTenBothMembers(t, isvc)

	sampleInconclusive(&in, 10*time.Minute)
	res := mustReconcile(t, isvc, in)
	expectStoppedOnStall(t, isvc, res, 0)
	splitAtTenBothMembers(t, isvc)
	if w := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).ObservedTrafficWeight; w != 10 {
		t.Fatalf("the record keeps the step's weight: weight %d, want 10", w)
	}
}

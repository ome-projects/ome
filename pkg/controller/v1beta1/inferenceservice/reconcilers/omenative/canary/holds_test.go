package canary

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The canary record determines how an externally written failure phase is handled.

// A rollout phase written Failed from outside the controller, with the
// record's failure reason empty, is read by where the record stands. A unit
// short of its last step keeps the stop: the reason PhaseWritten is recorded
// and the hold is reported once, so the operator sees why the roll holds.
// A unit at or past its done mark keeps finishing: the phase is projected
// from the record again (Promoting, then Stable), nothing is held and no
// partition is projected again. The grid rows of that write in
// TestReconcileCells read the recorded reason, or its absence, on every
// state; the tests here walk the two stories through whole passes.

// halfThenAll is the step list of the 2:2 shape: half of the capacity at 10
// percent of the traffic under a manual gate, then everything.
func halfThenAll() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// writeFailedPhase is the write under test, as a tool or a hand edit makes
// it: the primary's phase set to Failed with the record's failure reason
// empty.
func writeFailedPhase(isvc *v1beta1.InferenceService) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).Failed = nil
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseFailed)
}

// heldRollEvents drains the recorder and keeps the CanaryRollHeld events.
func heldRollEvents(rec *record.FakeRecorder) []string {
	var held []string
	for _, ev := range drainEvents(rec) {
		if strings.Contains(ev, EventReasonCanaryRollHeld) {
			held = append(held, ev)
		}
	}
	return held
}

// expectUnitState reads the unit's state and the primary's phase together.
func expectUnitReads(t *testing.T, isvc *v1beta1.InferenceService, steps int, state rollout.CanaryState, phase v1beta1.RolloutPhase) *v1beta1.CanaryStatus {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if got := rollout.StateOf(cs, phaseOf(isvc), steps); got != state || phaseOf(isvc) != phase {
		t.Fatalf("state %q phase %q, want %q %q (record %+v)", got, phaseOf(isvc), state, phase, cs)
	}
	return cs
}

// Four engines and four decoders at a 25 percent manual step serve 10
// percent on version 2; two minutes in, a phase written Failed with no
// failure reason stops the roll. The pass records the reason PhaseWritten at
// the write's time, reports the hold once with each member's count on
// version 2, keeps the split and holds every Instance where it stands; the
// pass after reports nothing again and comes back at the stopped cadence.
func TestApplyHolds_PhaseWrittenFailedInFlightIsRecordedAndReportedOnce(t *testing.T) {
	isvc, in, rec := pdUnitOf(quarterThenAll(), 4, 4, map[string]int32{"new": 1, "old": 3}, 1)
	mustReconcile(t, isvc, in) // the first step's split serves under its manual gate
	expectUnitReads(t, isvc, 2, rollout.CanaryStateServing, v1beta1.RolloutPhasePaused)
	drainEvents(rec)

	in.Now = in.Now.Add(2 * time.Minute)
	writeFailedPhase(isvc)
	res := mustReconcile(t, isvc, in)

	cs := expectUnitReads(t, isvc, 2, rollout.CanaryStateFailed, v1beta1.RolloutPhaseFailed)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailurePhaseWritten || cs.Failed.Time == nil || !cs.Failed.Time.Time.Equal(in.Now) {
		t.Fatalf("the stop records PhaseWritten at the write's pass, got %+v", cs.Failed)
	}
	if !res.Active {
		t.Errorf("the stop keeps the unit active, got %+v", res)
	}
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, 4, 4)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, 4, 4)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 90, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 10, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 90, protocol: pdStableProtocol},
	})
	held := heldRollEvents(rec)
	if len(held) != 1 {
		t.Fatalf("the stop is reported once, got %v", held)
	}
	for _, want := range []string{
		"engine canary stopped at step 0 (PhaseWritten)",
		"the roll is held where it stands",
		"engine 1 of 4 Instances on revision new, decoder 1 of 4 Instances on revision decnew",
		"the traffic split stays as written",
		constants.RolloutRollbackAnnotation, constants.RolloutResumeAnnotation,
	} {
		if !strings.Contains(held[0], want) {
			t.Errorf("the CanaryRollHeld event must say %q, got %q", want, held[0])
		}
	}

	in.Now = in.Now.Add(time.Minute)
	res = mustReconcile(t, isvc, in)
	cs = expectUnitReads(t, isvc, 2, rollout.CanaryStateFailed, v1beta1.RolloutPhaseFailed)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailurePhaseWritten {
		t.Errorf("the recorded reason stands, got %+v", cs.Failed)
	}
	if got := heldRollEvents(rec); len(got) != 0 {
		t.Errorf("a stopped unit reports nothing again, got %v", got)
	}
	if res.RequeueAfter != failedRequeue {
		t.Errorf("the stop comes back at the stopped cadence %s, got %s", failedRequeue, res.RequeueAfter)
	}
}

// releasedPDUnit walks two engines and two decoders through a two-step
// manual canary to its done mark: the first step serves at t+0, the promote
// at t+1m shifts everything to version 2, the ten-minute window elapses and
// at t+12m the held version 1 Instance of each member is released. The
// released Instances are still rolling when it returns.
func releasedPDUnit(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in, rec := pdUnitOf(halfThenAll(), 2, 2, map[string]int32{"new": 1, "old": 1}, 1)
	mustReconcile(t, isvc, in) // the first step's split serves under its manual gate
	in.Now = in.Now.Add(time.Minute)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	mustReconcile(t, isvc, in) // everything shifts to version 2; the window opens
	in.Now = in.Now.Add(11 * time.Minute)
	res := mustReconcile(t, isvc, in) // the window elapsed: the held Instances are released
	expectUnitReads(t, isvc, 2, rollout.CanaryStateDone, v1beta1.RolloutPhasePromoting)
	if res.Partition != 0 {
		t.Fatalf("the release projects partition 0, got %d", res.Partition)
	}
	drainEvents(rec)
	return isvc, in, rec
}

// completedPDUnit is releasedPDUnit once the released Instances rolled and
// the cutover completed at t+12m: every Instance serves version 2, the
// promoted revisions are recorded, the unit reads Stable and the run closed.
func completedPDUnit(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in, rec := releasedPDUnit(t)
	in.PerRevisionPods = map[string]int32{"new": 2}
	decoderOfServes(&in, 2, 2, 0, true)
	res := mustReconcile(t, isvc, in)
	expectUnitReads(t, isvc, 2, rollout.CanaryStateDone, v1beta1.RolloutPhaseStable)
	if !res.Complete {
		t.Fatalf("the pass that counts every Instance on version 2 completes, got %+v", res)
	}
	isvc.Status.Rollout.ActiveRun = nil
	in.RunActive = false
	in.TargetID = ""
	drainEvents(rec)
	return isvc, in, rec
}

// Two engines and two decoders finished their canary and the run closed at
// t+12m; at t+14m a phase written Failed with no failure reason lands. The
// done mark outranks the phase: the pass reads Stable again, records no
// failure, holds nothing, projects partition 0 as the release did and
// reports nothing.
func TestApplyHolds_PhaseWrittenFailedAfterTheCutoverKeepsTheUnitStable(t *testing.T) {
	isvc, in, rec := completedPDUnit(t)
	in.Now = in.Now.Add(2 * time.Minute)
	writeFailedPhase(isvc)
	res := mustReconcile(t, isvc, in)

	cs := expectUnitReads(t, isvc, 2, rollout.CanaryStateDone, v1beta1.RolloutPhaseStable)
	if cs.Failed != nil {
		t.Errorf("a finished unit records no failure, got %+v", cs.Failed)
	}
	if res.Active || res.Partition != 0 {
		t.Errorf("a finished unit is inactive at partition 0, got active=%v partition=%d", res.Active, res.Partition)
	}
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, 2, 0)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, 2, 0)
	expectAllTrafficOn(t, isvc, v1beta1.EngineComponent, "new")
	expectAllTrafficOn(t, isvc, v1beta1.DecoderComponent, "decnew")
	if held := heldRollEvents(rec); len(held) != 0 {
		t.Errorf("nothing is held on a finished unit, got %v", held)
	}
}

// Two engines and two decoders released their held version 1 Instances at
// t+12m and those Instances still roll when, at t+14m, a phase written
// Failed with no failure reason lands. The done mark outranks the phase: the
// pass keeps Promoting at partition 0, records no failure, keeps everything
// on version 2 and reports nothing; once the released Instances serve
// version 2 the cutover completes as if nothing had been written.
func TestApplyHolds_PhaseWrittenFailedWhileTheReleasedInstancesRollKeepsPromoting(t *testing.T) {
	isvc, in, rec := releasedPDUnit(t)
	in.Now = in.Now.Add(2 * time.Minute)
	writeFailedPhase(isvc)
	res := mustReconcile(t, isvc, in)

	cs := expectUnitReads(t, isvc, 2, rollout.CanaryStateDone, v1beta1.RolloutPhasePromoting)
	if cs.Failed != nil {
		t.Errorf("a finishing unit records no failure, got %+v", cs.Failed)
	}
	if !res.Active || res.Partition != 0 || (res.RequeueAfter == 0 && !res.Requeue) {
		t.Errorf("the cutover goes on at partition 0 and comes back, got %+v", res)
	}
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, 2, 0)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, 2, 0)
	expectAllTrafficOn(t, isvc, v1beta1.EngineComponent, "new")
	expectAllTrafficOn(t, isvc, v1beta1.DecoderComponent, "decnew")
	if held := heldRollEvents(rec); len(held) != 0 {
		t.Errorf("nothing is held while the released Instances roll, got %v", held)
	}

	in.Now = in.Now.Add(time.Minute)
	in.PerRevisionPods = map[string]int32{"new": 2}
	decoderOfServes(&in, 2, 2, 0, true)
	res = mustReconcile(t, isvc, in)
	expectUnitReads(t, isvc, 2, rollout.CanaryStateDone, v1beta1.RolloutPhaseStable)
	if !res.Complete {
		t.Errorf("the released Instances serving version 2 complete the cutover, got %+v", res)
	}
}

// A group explains why it waits when its rollout run is missing.

// A unit held with no run says why the run layer cannot take it over. The
// unit serves its first step under the manual pause when its run is lost;
// the run layer holds the plan because the inline body names a metric
// provider the cluster does not bind (RolloutPlanReady False,
// ProviderUnbound). The hold's event names that reason and the message, so
// the operator learns what to fix, and says that a rollback still applies
// under the hold while a promote waits for the plan. The unit itself holds
// as before: Serving at step 0, the split as written.
//
// Cells: canary/Serving/Manual/run.lost/before
func TestReconcile_RunLostUnderAPlanThatDoesNotComposeNamesThePlanError(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.RunActive = false
	isvc.Status.SetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition), &apis.Condition{
		Type:    apis.ConditionType(v1beta1.RolloutPlanReadyCondition),
		Status:  corev1.ConditionFalse,
		Reason:  v1beta1.RolloutPlanReasonProviderUnbound,
		Message: "groups[0]: metric provider \"unbound\" is not bound in this cluster",
	})
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec

	res := mustReconcile(t, isvc, in)
	if !res.Active || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhasePaused {
		t.Fatalf("the unit must hold where it is: %+v phase=%s", res, isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	event := strings.Join(drainEvents(rec), "\n")
	for _, want := range []string{EventReasonCanaryRunLost, "ProviderUnbound", "not bound in this cluster", "promote", "rollback"} {
		if !strings.Contains(event, want) {
			t.Fatalf("the hold's event must name %q, got %q", want, event)
		}
	}
}

// A unit held with no run while the plan composes names no plan error: the
// run layer takes the record over on its next pass.
func TestReconcile_RunLostUnderAPlanThatComposesNamesNoPlanError(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.RunActive = false
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	mustReconcile(t, isvc, in)
	event := strings.Join(drainEvents(rec), "\n")
	if !strings.Contains(event, EventReasonCanaryRunLost) || strings.Contains(event, "does not compose") {
		t.Fatalf("the hold's event must not name a plan error while the plan composes, got %q", event)
	}
}

func TestReconcile_AdoptedRunHoldsTheStepWithoutWarning(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.AdoptedRun = true
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs == nil || cs.CurrentStep != 0 {
		t.Fatalf("the adopted run must resume at step 0, got %+v", cs)
	}
	if !res.Active || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhasePaused {
		t.Fatalf("the unit must hold where it is: %+v phase=%s", res, isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	if event := strings.Join(drainEvents(rec), "\n"); strings.Contains(event, EventReasonCanaryRunLost) {
		t.Fatalf("the adopting pass must warn about nothing, got %q", event)
	}
	in.AdoptedRun = false
	mustReconcile(t, isvc, in)
	if got := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CurrentStep; got != 1 {
		t.Fatalf("the pending promotion moved to step %d on the next pass, want 1", got)
	}
}

func TestDispatchRecoveredRunNeedsBothServingPartners(t *testing.T) {
	f := newPDCanary(t, "paired-service", true)
	f.dispatch("both versions serve")
	if got := revisionPercent(f.isvc, v1beta1.EngineComponent, "engnew"); got != 50 {
		t.Fatalf("new engine receives %d percent before the decoder loss, want 50", got)
	}
	pod := canaryPod(f.ns, f.name, "decoder", "decnew", f.name+"-decoder-1")
	if err := f.c.Delete(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	f.deps.Adopted = true
	f.dispatch("recover the run with no new decoder")
	for _, side := range []struct {
		component v1beta1.ComponentType
		stable    string
	}{{v1beta1.EngineComponent, "engold"}, {v1beta1.DecoderComponent, "decold"}} {
		if got := revisionPercent(f.isvc, side.component, side.stable); got != 100 {
			t.Errorf("stable %s receives %d percent with no new decoder, want 100", side.component, got)
		}
	}
}

func TestRecoveredRunChecksTheCurrentStep(t *testing.T) {
	t.Run("a passing sample remains available on the next pass", func(t *testing.T) {
		service, in := fixtureServingAnalysis(t)
		in.Now = in.Now.Add(time.Hour)
		withSampler(analysis.Pass)(&in)
		in.AdoptedRun = true
		mustReconcile(t, service, in)
		cs := rollout.CanaryStatusFor(&service.Status, v1beta1.EngineComponent)
		if cs.CurrentStep != 0 {
			t.Fatalf("the new run opened at step %d, want 0", cs.CurrentStep)
		}
		in.AdoptedRun = false
		mustReconcile(t, service, in)
		if cs.CurrentStep != 1 {
			t.Fatalf("the available sample kept the rollout at step %d, want 1", cs.CurrentStep)
		}
	})
	t.Run("a failing sample can start a rollback", func(t *testing.T) {
		service, in := fixtureServingAnalysis(t)
		evSampleAtLimit(service, &in)
		in.AdoptedRun = true
		result := mustReconcile(t, service, in)
		if !result.RolledBack {
			t.Fatal("the failed check must start rollback while OME restores the run")
		}
	})
}

// A rejected group restarts only when its own target changes.

// A run opened by the router's retarget pins the engine unit at its stable
// revision in place of the revision it rejected. That pin changes the unit's
// TargetID but offers it no target: the engine's IR still points at the
// rejected revision, and the unit keeps its hold rather than re-arm toward it.
func TestReconcile_AnotherGroupsRunKeepsTheRejectedHold(t *testing.T) {
	cases := []struct {
		name  string
		phase v1beta1.RolloutPhase
		park  bool
		pods  map[string]int32
		state rollout.CanaryState
		// rolledBack is the revert signal the pass reports; a park reports none.
		rolledBack bool
	}{
		{name: "settled hold", phase: v1beta1.RolloutPhaseRolledBack, pods: map[string]int32{"old": 4}, state: rollout.CanaryStateRolledBack, rolledBack: true},
		{name: "revert in flight", phase: v1beta1.RolloutPhaseRollingBack, pods: map[string]int32{"new": 2, "old": 2}, state: rollout.CanaryStateRollingBack, rolledBack: true},
		{name: "parked without a stable revision", phase: v1beta1.RolloutPhaseFailed, park: true, pods: map[string]int32{"old": 4}, state: rollout.CanaryStateFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := twoUnitISVC()
			holdEngineRejected(isvc, tc.phase)
			if tc.park {
				rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing}
			}
			runWithTargets(isvc,
				v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "rnew", StableRevision: "rold"},
				v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"},
			)
			in := baseInputs(isvc, tc.pods)
			in.Group = rollout.CanaryGroupFor(isvc, rollout.Policies{}, v1beta1.EngineComponent)
			in.CanaryRevisionHash, in.StableRevisionHash = "new", "old"
			in.TargetID = activeCanaryTargetID(isvc, in.Group)
			if in.TargetID == "" || in.TargetID == "engine-new" {
				t.Fatalf("the fresh run must hand the unit a different target id, got %q", in.TargetID)
			}

			res, err := Reconcile(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			if cs.RolledBackRevisionHash != "new" || cs.CanaryRevisionHash != "new" {
				t.Fatalf("the hold on the rejected revision was dropped: %+v", cs)
			}
			if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != tc.state {
				t.Fatalf("state %q, want %q (phase %q, result %+v)", got, tc.state, phaseOf(isvc), res)
			}
			if res.RolledBack != tc.rolledBack {
				t.Fatalf("revert signal %v, want %v", res.RolledBack, tc.rolledBack)
			}
			if tc.park && cs.Failed == nil {
				t.Fatal("the park was lifted")
			}
		})
	}
}

// The same TargetID change made by the unit's own retarget is a new target:
// the run pins the unit at a revision other than its stable, and the hold
// re-arms toward it.
func TestReconcile_OwnRetargetRearmsTheRejectedHold(t *testing.T) {
	isvc := twoUnitISVC()
	holdEngineRejected(isvc, v1beta1.RolloutPhaseRolledBack)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "rold", StableRevision: "rold"},
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "v3", StableRevision: "old"},
	)
	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.Group = rollout.CanaryGroupFor(isvc, rollout.Policies{}, v1beta1.EngineComponent)
	in.CanaryRevisionHash, in.StableRevisionHash = "v3", "old"
	in.TargetID = activeCanaryTargetID(isvc, in.Group)

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.RolledBackRevisionHash != "" || cs.CanaryRevisionHash != "v3" || cs.StableRevisionHash != "old" || cs.CurrentStep != 0 {
		t.Fatalf("the unit's own retarget must arm a fresh canary at step 0, got %+v", cs)
	}
	if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != rollout.CanaryStateStaging || res.RolledBack {
		t.Fatalf("state %q rolledBack=%v, want Staging with no revert signal", got, res.RolledBack)
	}
}

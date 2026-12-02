package rolloutrun

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
)

// rejectedISVC is a canary unit whose steps rejected the new revision, with
// the primary reporting the given phase and no run recorded: the state a
// status loss leaves behind during or after the revert.
func rejectedISVC(t *testing.T, phase v1beta1.RolloutPhase) *v1beta1.InferenceService {
	t.Helper()
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: phase,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:     hashOf(t, newRev),
				RolledBackRevisionHash: hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
			},
		},
	}
	return isvc
}

// passOver runs one run-layer pass against the IR snapshot and carries the
// resulting status forward on isvc, the way the controller's flush does.
func passOver(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) Outcome {
	t.Helper()
	local := isvc.DeepCopy()
	local.ObjectMeta.ResourceVersion = ""
	out, err := Reconcile(context.Background(), testInputs(t, local, ir))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	isvc.Status = local.Status
	return out
}

// A run lost while a canary unit is rolling back is adopted in place. The
// revert is an update the plan gate admits only under a recorded run, and the
// rejected target opens no run of its own, so without adoption the rejected
// pods would never drain. The adopted run records the rejected revision, which
// is what lets it close RolledBack once the revert completes; the settled
// hold then opens nothing.
func TestRunLostWhileRollingBackIsAdopted(t *testing.T) {
	isvc := rejectedISVC(t, v1beta1.RolloutPhaseRollingBack)

	// The loss finds one Instance still on the rejected revision; the IR
	// names that revision as its spec target for the whole revert.
	draining := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, newRev),
	})
	out := passOver(t, isvc, draining)
	if !out.Opened || !out.Adopted {
		t.Fatalf("revert in flight with no run: got %+v, want an adopted open", out)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil {
		t.Fatal("no run recorded after the adopted open")
	}
	if engine := pinnedTargetFor(t, active, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
		t.Fatalf("adopted record = %+v, want the rejected revision %s over stable %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
	}
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.RolledBackRevisionHash != hashOf(t, newRev) || cs.CurrentStep != 0 {
		t.Fatalf("adoption touched the canary state: %+v", cs)
	}

	// The straggler rolls back under the adopted run, which stays recorded.
	reverting := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowRollingTo(1, newRev, oldRev),
	})
	if out := passOver(t, isvc, reverting); out.StateChanged || isvc.Status.Rollout.ActiveRun == nil || isvc.Status.Rollout.ActiveRun.RunID != active.RunID {
		t.Fatalf("the adopted run did not stay recorded through the revert: outcome %+v, rollout %+v", out, isvc.Status.Rollout)
	}

	// The rejected pods are gone: the executor reports RolledBack and the
	// run closes on it.
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseRolledBack
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	settled := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, oldRev),
	})
	passOver(t, isvc, settled)
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("run stayed open past the completed revert: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunRolledBack {
		t.Fatalf("lastRun = %+v, want RolledBack", last)
	}

	// The settled hold is terminal: nothing reopens toward the rejected
	// revision the IR still names as its target.
	for i := 0; i < 3; i++ {
		if out := passOver(t, isvc, settled); out.Opened || isvc.Status.Rollout.ActiveRun != nil {
			t.Fatalf("pass %d opened a run for a settled rollback: %+v", i, out)
		}
	}
}

// twoCanaryUnitISVC is a service of two canary groups, the router's first in
// plan order and the engine's second, with no run on record: the state a
// status loss leaves behind.
func twoCanaryUnitISVC(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	isvc := concurrentCanaryISVC(t)
	isvc.Status = v1beta1.InferenceServiceStatus{}
	return isvc
}

// Recovery keeps the engine's saved step and rollback version when only the
// second group is rolling. It reports that the existing rollout resumed.
func TestRunLostWhileOnlyTheSecondUnitIsMidFlightIsAdopted(t *testing.T) {
	engineNew := namedIR("llm-a-engine", oldRev, newRev)
	engineNew.Status.Replicas, engineNew.Status.UpdatedReplicas = 2, 0
	engineConverged := namedIR("llm-a-engine", newRev, newRev)
	engineConverged.Status.Replicas, engineConverged.Status.UpdatedReplicas = 2, 2
	for name, engine := range map[string]*v1beta1.InferenceReplica{"targets diverged": engineNew, "pods converged ahead of the steps": engineConverged} {
		t.Run(name, func(t *testing.T) {
			isvc := twoCanaryUnitISVC(t)
			setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
			router := namedIR("llm-a-router", routerStableRev, routerStableRev)
			router.Status.Replicas, router.Status.UpdatedReplicas = 2, 2

			out, events := passWith(t, isvc, nil, router, engine)
			if !out.Opened || !out.Adopted {
				t.Fatalf("second unit mid-flight with no run: got %+v, want an adopted open", out)
			}
			if !hasEvent(events, EventPlanRepinned) || hasEvent(events, EventRunOpened) {
				t.Fatalf("events = %v, want the takeover reported and no fresh open", events)
			}
			active := isvc.Status.Rollout.ActiveRun
			if active == nil {
				t.Fatal("no run recorded after the adopted open")
			}
			if engine := pinnedTargetFor(t, active, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
				t.Fatalf("adopted engine record = %+v, want target %s over stable %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
			}
			if router := pinnedTargetFor(t, active, v1beta1.RouterComponent); router.Revision != hashOf(t, routerStableRev) || router.StableRevision != hashOf(t, routerStableRev) {
				t.Fatalf("adopted router record = %+v, want the idle unit held at its own revision", router)
			}
			if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.CurrentStep != 0 || cs.CanaryRevisionHash != hashOf(t, newRev) {
				t.Fatalf("adoption touched the engine's record: %+v", cs)
			}
		})
	}
}

// A record that names only a stable identity is a leftover, not a roll in
// flight: the divergence opens a fresh run around it, and the unit is
// recorded from its replica, never from the stale identity.
func TestABareStableOnlyRecordDoesNotAdopt(t *testing.T) {
	isvc := isvcFixture(inlineCanary())
	setEngineUnit(isvc, "", &v1beta1.CanaryStatus{StableRevisionHash: "99999999"})

	out, events := passWith(t, isvc, nil, divergedIR(oldRev, newRev))
	if !out.Opened || out.Adopted {
		t.Fatalf("bare record with diverged targets: got %+v, want a fresh open", out)
	}
	if !hasEvent(events, EventRunOpened) || hasEvent(events, EventPlanRepinned) {
		t.Fatalf("events = %v, want a fresh open and no takeover", events)
	}
	if engine := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
		t.Fatalf("fresh record = %+v, want target %s over the replica's %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
	}
}

func TestRecoveryRecognizesTheRecordedGroupTarget(t *testing.T) {
	isvc := isvcFixture(inlineCanary())
	group := &isvc.Spec.Rollout.Groups[0]
	targetID := rollout.CanaryTargetID(group.Components, func(v1beta1.ComponentType) string { return hashOf(t, newRev) })
	setEngineUnit(isvc, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
		TargetID:              targetID,
		StableRevisionHash:    hashOf(t, oldRev),
		ObservedTrafficWeight: 10,
	})
	out := pass(t, isvc, irCounted(v1beta1.EngineComponent, newRev, newRev, 2, 2))
	if !out.Adopted {
		t.Fatal("both engines have updated, but the recorded group still serves version 2 at ten percent")
	}
}

// A settled rollback with no run and no closed-run record on file is the
// terminal hold, not a revert to adopt: every Instance rests on stable, so
// there is no update left for a run to admit.
func TestSettledRollbackWithoutRunOpensNothing(t *testing.T) {
	isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
	settled := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, oldRev),
	})
	for i := 0; i < 3; i++ {
		if out := passOver(t, isvc, settled); out.Opened || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("pass %d opened a run for a settled rollback: %+v", i, out)
		}
	}
	if cond := planReady(isvc); cond == nil || cond.Reason != v1beta1.RolloutPlanReasonNoRun {
		t.Fatalf("plan condition = %+v, want NoRun", cond)
	}
}

func TestRecoveredEngineKeepsOtherRouterVersionsSeparate(t *testing.T) {
	router, engine := v1beta1.RouterComponent, v1beta1.EngineComponent
	for _, revision := range []string{"", hashOf(t, routerNewRev)} {
		t.Run("router-target-"+revision, func(t *testing.T) {
			isvc := twoCanaryUnits(canaryBody(10, 100), canaryBody(10, 100))
			setEngineUnit(isvc, v1beta1.RolloutPhasePaused, midLadderRecord(t))
			setUnitRecord(isvc, router, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
				CanaryRevisionHash: revision,
				StableRevisionHash: hashOf(t, routerOldRev),
			})
			settled := irCounted(router, routerStableRev, routerStableRev, 2, 2)
			if out := pass(t, isvc, settled, irCounted(engine, oldRev, newRev, 2, 1)); !out.Opened {
				t.Fatal("the engine has a rollout to finish")
			}
			target := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, router)
			if target.StableRevision != hashOf(t, routerStableRev) {
				t.Fatalf("two routers serve %s, but the run records %s for rollback", routerStableRev, target.StableRevision)
			}
		})
	}
}

func TestRouterPushStartsAtTheFirstStepWhenTheEngineResumes(t *testing.T) {
	router, engine := v1beta1.RouterComponent, v1beta1.EngineComponent
	isvc := twoCanaryUnits(canaryBody(10, 60, 100), canaryBody(10, 100))
	group := &isvc.Spec.Rollout.Groups[0]
	group.Canary.Steps[0].Capacity = intstr.FromString("10%")
	group.Canary.Steps[1].Capacity = intstr.FromString("60%")
	setUnitRecord(isvc, router, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
		CanaryRevisionHash: hashOf(t, routerNewRev),
		StableRevisionHash: hashOf(t, routerOldRev),
		CurrentStep:        1,
	})
	setEngineUnit(isvc, v1beta1.RolloutPhasePaused, midLadderRecord(t))
	out := pass(t, isvc, irCounted(router, routerOldRev, routerStableRev, 10, 0), irCounted(engine, oldRev, newRev, 2, 1))
	if !out.Opened {
		t.Fatal("the two changes need a run")
	}
	for _, g := range rollout.CanaryGroups(isvc, out.Policies) {
		if err := canary.BindRun(t.Context(), nil, isvc, g, canary.RunOpen{Adopted: out.AdoptedGroup(g), Closed: out.Closed}); err != nil {
			t.Fatal(err)
		}
	}
	p := canary.StepPartition(isvc, out.Policies, router, 10)
	if p == nil {
		t.Fatal("the router has no partition")
	}
	if *p != 9 {
		t.Fatalf("the new router version can start on %d of ten instances, want one", 10-*p)
	}
}

func TestRecoveredRollbackBelongsToTheRejectedEngineVersion(t *testing.T) {
	isvc := twoCanaryUnits(canaryBody(10, 100), canaryBody(10, 100))
	record := midLadderRecord(t)
	record.RolledBackRevisionHash = hashOf(t, newRev)
	setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, record)
	out := pass(t, isvc, irCounted(v1beta1.RouterComponent, routerStableRev, routerStableRev, 2, 2),
		irCounted(v1beta1.EngineComponent, oldRev, thirdRev, 2, 0))
	if !out.Opened || out.Adopted {
		t.Fatalf("version 3 needs a new run after the engine rejected version 2: %+v", out)
	}
}

func TestLostRollbackChecksTheDecoderVersion(t *testing.T) {
	const nextDecoder = "example-decoder-ffffffff"
	for _, tc := range []struct {
		name        string
		version     string
		resumes     bool
		previousRun bool
	}{
		{"same decoder", decoderNewRev, true, false},
		{"new decoder", nextDecoder, false, false},
		{"new decoder with an earlier rollback", nextDecoder, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := irCounted(v1beta1.EngineComponent, oldRev, oldRev, 2, 2)
			isvc := lostDecoderRollback(t, engine)
			if tc.previousRun {
				isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
					Outcome: v1beta1.RolloutRunRolledBack,
					TargetRevisions: []v1beta1.RolloutRunTarget{
						{Component: v1beta1.EngineComponent, Revision: hashOf(t, oldRev)},
						{Component: v1beta1.DecoderComponent, Revision: hashOf(t, nextDecoder)},
					},
				}
			}
			out := pass(t, isvc, engine, decoderIR(decoderRev, tc.version, 2, 0))
			if !out.Opened || out.Adopted != tc.resumes {
				t.Fatalf("decoder %s needs an open run with recovery %t, got %+v", tc.version, tc.resumes, out)
			}
			requireTarget(t, requirePinned(t, isvc).TargetRevisions, v1beta1.DecoderComponent, hashOf(t, tc.version), hashOf(t, decoderRev))
		})
	}
}

func lostDecoderRollback(t *testing.T, engine *v1beta1.InferenceReplica) *v1beta1.InferenceService {
	t.Helper()
	group := pdCanaryGroup()
	isvc := isvcFixture(group)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	if out := pass(t, isvc, engine, decoderIR(decoderRev, decoderNewRev, 2, 1)); !out.Opened {
		t.Fatal("the first decoder update needs a run")
	}
	if err := canary.BindRun(t.Context(), nil, isvc, &group, canary.RunOpen{}); err != nil {
		t.Fatal(err)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs == nil || cs.TargetID == "" {
		t.Fatal("the group needs a recorded target before rollback")
	}
	cs.RolledBackRevisionHash = cs.CanaryRevisionHash
	setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, cs)
	isvc.Status.Rollout.ActiveRun = nil
	return isvc
}

func TestMissingReplicaKeepsASettledDecoderRollbackClosed(t *testing.T) {
	const encoderVersion = "example-encoder-11111111"
	group := pdCanaryGroup()
	group.Components = append(group.Components, v1beta1.EncoderComponent)
	isvc := isvcFixture(group)
	mode := constants.OMENative
	isvc.Spec.DeploymentMode = &mode
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Encoder = &v1beta1.EncoderSpec{}
	versions := map[v1beta1.ComponentType]string{
		v1beta1.EngineComponent:  hashOf(t, oldRev),
		v1beta1.DecoderComponent: hashOf(t, decoderNewRev),
		v1beta1.EncoderComponent: hashOf(t, encoderVersion),
	}
	setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, &v1beta1.CanaryStatus{
		CanaryRevisionHash:     hashOf(t, oldRev),
		StableRevisionHash:     hashOf(t, oldRev),
		RolledBackRevisionHash: hashOf(t, oldRev),
		TargetID:               rollout.CanaryTargetID(group.Components, func(c v1beta1.ComponentType) string { return versions[c] }),
	})
	engine := settledIR(oldRev)
	decoder := decoderIR(decoderRev, decoderNewRev, 2, 0)
	encoder := irCounted(v1beta1.EncoderComponent, encoderVersion, encoderVersion, 2, 2)
	nextEngine := divergedIR(oldRev, newRev)
	nextDecoder := decoderIR(decoderRev, "example-decoder-ffffffff", 2, 0)
	for _, tc := range []struct {
		name     string
		replicas []runtime.Object
		opens    bool
	}{
		{"encoder missing", []runtime.Object{engine, decoder}, false},
		{"engine missing", []runtime.Object{encoder, decoder}, false},
		{"all versions known", []runtime.Object{engine, decoder, encoder}, false},
		{"new engine while encoder is missing", []runtime.Object{nextEngine, decoder}, true},
		{"new decoder with all versions known", []runtime.Object{engine, nextDecoder, encoder}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := pass(t, isvc.DeepCopy(), tc.replicas...)
			if out.Opened != tc.opens || out.Adopted {
				t.Fatalf("opened %t, resumed %t, want fresh run %t", out.Opened, out.Adopted, tc.opens)
			}
		})
	}
}

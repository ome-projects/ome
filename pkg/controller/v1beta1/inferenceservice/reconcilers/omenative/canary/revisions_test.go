package canary

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// A canary-owned Component carries the same rolled-out revision fields a
// coordination-owned one does, published by the canary executor: the
// revision whose pods reached Ready leads while the canary is in flight, and
// a completed promotion or rollback records the revision that owns the
// member's traffic and the one it replaced.

// revisionWant is one member's expected rolled-out revision fields, by hash.
type revisionWant struct {
	ready, latest, previous string
}

func expectRevisions(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, want revisionWant) {
	t.Helper()
	name := func(hash string) string {
		if hash == "" {
			return ""
		}
		return coordination.PerRevisionServiceName(isvc.Name, comp, hash)
	}
	cs := isvc.Status.Components[comp]
	if cs.LatestReadyRevision != name(want.ready) || cs.LatestRolledoutRevision != name(want.latest) || cs.PreviousRolledoutRevision != name(want.previous) {
		t.Fatalf("%s revisions: ready %q latest %q previous %q, want ready %q latest %q previous %q",
			comp, cs.LatestReadyRevision, cs.LatestRolledoutRevision, cs.PreviousRolledoutRevision,
			name(want.ready), name(want.latest), name(want.previous))
	}
}

func TestDispatch_MembersRecordTheRolledOutRevisions(t *testing.T) {
	f := newPDCanary(t, "pdrev", true)
	f.dispatch("serve")
	// The split serves: each member's target has reached Ready, nothing has
	// completed.
	expectRevisions(t, f.isvc, v1beta1.EngineComponent, revisionWant{ready: "engnew"})
	expectRevisions(t, f.isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew"})

	annotate(f.isvc, constants.RolloutPromoteAnnotation, "engnew")
	f.dispatch("advance")
	f.movePod("engine", "engold", "engnew", "0")
	f.movePod("decoder", "decold", "decnew", "0")
	f.dispatch("shift") // 100% traffic moves; the release reads the next pass's count
	f.dispatch("cut over")
	if f.phase() != v1beta1.RolloutPhaseStable {
		t.Fatalf("the canary must complete, got %q", f.phase())
	}
	done := func() {
		t.Helper()
		expectRevisions(t, f.isvc, v1beta1.EngineComponent, revisionWant{ready: "engnew", latest: "engnew", previous: "engold"})
		expectRevisions(t, f.isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew", latest: "decnew", previous: "decold"})
	}
	done()
	// The done sentinel keeps the record.
	f.dispatch("done")
	done()
}

// After a completed promotion the run closes Completed, and the next run
// may record a member with no stable revision. A rollback then resolves each
// member's stable revision from its LatestRolledoutRevision: the secondary
// has no canary record of its own, and a completed run's record is not a
// rollback's to use.
func TestDispatch_RollbackStableResolvesFromTheRolledOutRevision(t *testing.T) {
	f := newPDCanary(t, "pdfb", true)
	f.dispatch("serve")
	annotate(f.isvc, constants.RolloutPromoteAnnotation, "engnew")
	f.dispatch("advance")
	f.movePod("engine", "engold", "engnew", "0")
	f.movePod("decoder", "decold", "decnew", "0")
	f.dispatch("shift") // 100% traffic moves; the release reads the next pass's count
	f.dispatch("cut over")
	if f.phase() != v1beta1.RolloutPhaseStable {
		t.Fatalf("the canary must complete, got %q", f.phase())
	}

	// The run closes, each IR promotes its current revision and names the
	// next target, and the fresh run records the targets with no stable revision.
	closed := f.isvc.Status.Rollout.ActiveRun
	f.isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
		Outcome:         v1beta1.RolloutRunCompleted,
		TargetRevisions: append([]v1beta1.RolloutRunTarget(nil), closed.TargetRevisions...),
	}
	reopenRun(f.isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "engnext"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decnext"})
	next := map[v1beta1.ComponentType][2]string{
		v1beta1.EngineComponent:  {"engnew", "engnext"},
		v1beta1.DecoderComponent: {"decnew", "decnext"},
	}
	for comp, pair := range next {
		key := types.NamespacedName{Namespace: f.ns, Name: f.name + "-" + string(comp)}
		updateIR(t, f.c, key, func(ir *v1beta1.InferenceReplica) {
			ir.Status.CurrentRevision = f.name + "-" + string(comp) + "-" + pair[0]
			ir.Status.UpdateRevision = f.name + "-" + string(comp) + "-" + pair[1]
		})
	}
	f.dispatch("start")
	if cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent); cs == nil || cs.CanaryRevisionHash != "engnext" || cs.CurrentStep != 0 {
		t.Fatalf("the new target must start a fresh canary, got %+v", cs)
	}
	if got := componentStableRevisionHash(f.isvc, v1beta1.DecoderComponent, v1beta1.EngineComponent); got != "decnew" {
		t.Fatalf("the decoder's stable revision = %q, want dNew from its LatestRolledoutRevision", got)
	}

	annotateStored(t, f.c, f.isvc, constants.RolloutRollbackAnnotation, "true")
	f.dispatch("roll back")
	if f.phase() != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("no member serves the rejected revision, got %q", f.phase())
	}
	for comp, pair := range next {
		got := &v1beta1.InferenceReplica{}
		if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.ns, Name: f.name + "-" + string(comp)}, got); err != nil {
			t.Fatal(err)
		}
		want := f.name + "-" + string(comp) + "-" + pair[0]
		if got.Spec.Pacing == nil || got.Spec.Pacing.RollbackToRevision == nil || *got.Spec.Pacing.RollbackToRevision != want {
			t.Fatalf("%s must roll back to its last promoted revision %q, got pacing=%+v", comp, want, got.Spec.Pacing)
		}
	}
	f.expectTraffic(v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 100, protocol: pdCanaryProtocol},
	})
	expectRevisions(t, f.isvc, v1beta1.EngineComponent, revisionWant{ready: "engnew", latest: "engnew", previous: "engold"})
	expectRevisions(t, f.isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew", latest: "decnew", previous: "decold"})
}

// pdReadyDecoder is a bumped decoder whose target has Ready capacity.
func pdReadyDecoder() MemberRevisions {
	m := bumpedDecoder()
	m.ReadyCanaryCapacity = 1
	return m
}

func TestReconcile_CompletionRecordsEveryMembersRevisions(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, pdReadyDecoder())
	mustReconcile(t, isvc, in)
	// In flight: each target has reached Ready; nothing owns the traffic yet.
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "new"})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew"})

	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 4}
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	if res := mustReconcile(t, isvc, in); !res.Complete {
		t.Fatalf("the ungated final step completes, got %+v", res)
	}
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "new", latest: "new", previous: "old"})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew", latest: "decnew", previous: "decold"})
}

// A target with no Ready capacity is not a ready revision yet.
func TestReconcile_UnreadyTargetPublishesNoReadyRevision(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"old": 4}, bumpedDecoder())
	mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("the step waits for its capacity, got %q", phaseOf(isvc))
	}
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{})
}

// A completed revert records the stable revision as the one that owns the
// traffic; the rejected revision, which never completed, is never demoted
// into PreviousRolledoutRevision, and the hold re-records nothing.
func TestReconcile_RollbackCompletionRecordsTheStableRevision(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, pdReadyDecoder())
	// The engine's record still names a revision the stable one replaced;
	// the decoder carries none.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: coordination.PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "older")},
	}
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	if res := mustReconcile(t, isvc, in); !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the rejected pods still serve, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "new", latest: "older"})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew"})

	in.PerRevisionPods = map[string]int32{"old": 4}
	if res := mustReconcile(t, isvc, in); !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("every member is back on stable, got phase=%q res=%+v", phaseOf(isvc), res)
	}
	reverted := func() {
		t.Helper()
		expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "old", latest: "old", previous: "older"})
		expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decold", latest: "decold"})
	}
	reverted()
	mustReconcile(t, isvc, in)
	reverted()
}

// A member that was not bumped records its one revision without demoting it.
func TestReconcile_UnbumpedMemberRecordsItsRevisionWithoutDemotion(t *testing.T) {
	isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, MemberRevisions{
		CanaryRevisionHash: "decold", StableRevisionHash: "decold", ReadyCanaryCapacity: 2,
	})
	mustReconcile(t, isvc, in)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 4}
	mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
	if res := mustReconcile(t, isvc, in); !res.Complete {
		t.Fatalf("the ungated final step completes, got %+v", res)
	}
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decold", latest: "decold"})
}

// Cells: revision/Empty/write.canarySettled/before, revision/Settled/write.canarySettled/before, revision/Behind/write.canarySettled/before, revision/Ahead/write.canarySettled/before
// An idle replica settles when it observes its generation, all pods run its target
// revision and at least one is Ready. Its old revision becomes previous if the target changed.
func TestRecordSettledRevisionsFollowsTheReplica(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a"}}
	g := &v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}}
	settled := func(hash string) observedCanaryRevisions {
		return observedCanaryRevisions{currentHash: hash, targetHash: hash, fromIR: true, statusFresh: true}
	}
	pods := func(engine, decoder string) map[v1beta1.ComponentType]map[string]int32 {
		return map[v1beta1.ComponentType]map[string]int32{
			v1beta1.EngineComponent:  {engine: 2},
			v1beta1.DecoderComponent: {decoder: 1},
		}
	}
	secondaries := map[v1beta1.ComponentType]observedCanaryRevisions{v1beta1.DecoderComponent: settled("dnew")}

	recordSettledRevisions(isvc, g, v1beta1.EngineComponent, settled("engnew"), secondaries, pods("engnew", "dnew"), pods("engnew", "dnew"))
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "engnew", latest: "engnew"})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "dnew", latest: "dnew"})

	recordSettledRevisions(isvc, g, v1beta1.EngineComponent, settled("engnew"), secondaries, pods("engnew", "dnew"), pods("engnew", "dnew"))
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "engnew", latest: "engnew"})

	recordSettledRevisions(isvc, g, v1beta1.EngineComponent, settled("engnext"), secondaries, pods("engnext", "dnew"), pods("engnext", "dnew"))
	expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "engnext", latest: "engnext", previous: "engnew"})
	expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "dnew", latest: "dnew"})

	for name, tc := range map[string]struct {
		observed     observedCanaryRevisions
		total, ready map[string]int32
	}{
		"a pod of another revision":  {settled("x"), map[string]int32{"x": 1, "y": 1}, map[string]int32{"x": 1}},
		"no Ready pod":               {settled("x"), map[string]int32{"x": 1}, map[string]int32{}},
		"a pair that disagrees":      {observedCanaryRevisions{currentHash: "x", targetHash: "y", fromIR: true, statusFresh: true}, map[string]int32{"x": 1}, map[string]int32{"x": 1}},
		"a status behind generation": {observedCanaryRevisions{currentHash: "x", targetHash: "x", fromIR: true}, map[string]int32{"x": 1}, map[string]int32{"x": 1}},
		"no replica observation":     {observedCanaryRevisions{currentHash: "x", targetHash: "x", statusFresh: true}, map[string]int32{"x": 1}, map[string]int32{"x": 1}},
	} {
		if got := settledRevision(tc.observed, tc.total, tc.ready); got != "" {
			t.Errorf("%s: settledRevision = %q, want nothing", name, got)
		}
	}
}

// A member whose run records no stable revision for it, a decoder created
// in the same change that put it in the canary group, starts with its unit
// on the primary's stable identity, is staged and shifted with it, and is
// sent no revert signal. A completed promotion records its target with
// nothing moved to previous; a completed revert records nothing on it, since
// it has no stable revision to own its traffic again, and the unit reads
// complete without waiting on it.
//
// Cells: revision/Pinned/NoStable/canary.armed/before, revision/Pinned/NoStable/write.canaryPromoted/before, revision/Pinned/NoStable/canary.cutoverCleared/before, revision/Pinned/NoStable/write.canaryRolledBack/before
func TestReconcile_AMemberWithNoStableRevisionIsRecordedByAPromotionAlone(t *testing.T) {
	newDecoder := func() MemberRevisions {
		return MemberRevisions{CanaryRevisionHash: "decnew", ReadyCanaryCapacity: 1, CanaryPairingProtocol: pdCanaryProtocol}
	}
	started := func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
		t.Helper()
		isvc, in := pdInputs(map[string]int32{"new": 2, "old": 2}, newDecoder())
		mustReconcile(t, isvc, in)
		if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs == nil || cs.StableRevisionHash != "old" || cs.CanaryRevisionHash != "new" {
			t.Fatalf("the unit must start on the primary's stable identity, got %+v", cs)
		}
		expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "new"})
		expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew"})
		return isvc, in
	}
	t.Run("a promotion records the target with nothing moved to previous", func(t *testing.T) {
		isvc, in := started(t)
		annotate(isvc, constants.RolloutPromoteAnnotation, "new")
		mustReconcile(t, isvc, in)
		delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
		in.PerRevisionPods = map[string]int32{"new": 4}
		mustReconcile(t, isvc, in) // 100% traffic moves; the release reads the next pass's count
		if res := mustReconcile(t, isvc, in); !res.Complete {
			t.Fatalf("the ungated final step completes, got %+v", res)
		}
		expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "new", latest: "new", previous: "old"})
		expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew", latest: "decnew"})
		if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.StableRevisionHash != "" {
			t.Fatalf("the cutover must drop the unit's stable identity, got %+v", cs)
		}
	})
	t.Run("a revert records nothing on it", func(t *testing.T) {
		isvc, in := started(t)
		annotate(isvc, constants.RolloutRollbackAnnotation, "true")
		if res := mustReconcile(t, isvc, in); !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
			t.Fatalf("the rejected engine pods still serve, got phase=%q res=%+v", phaseOf(isvc), res)
		}
		in.PerRevisionPods = map[string]int32{"old": 4}
		if res := mustReconcile(t, isvc, in); !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack {
			t.Fatalf("the revert must complete without the stable-less member, got phase=%q res=%+v", phaseOf(isvc), res)
		}
		expectRevisions(t, isvc, v1beta1.EngineComponent, revisionWant{ready: "old", latest: "old"})
		expectRevisions(t, isvc, v1beta1.DecoderComponent, revisionWant{ready: "decnew"})
	})
}

// An idle component records the revision its Ready pods serve.

// settledIR is an InferenceReplica whose current and target revision agree
// on hash, with its status observed at its generation.
func settledIR(ns, isvc string, comp v1beta1.ComponentType, hash string) *v1beta1.InferenceReplica {
	r := ir(ns, isvc, comp, hash)
	r.Status.CurrentRevision = r.Status.UpdateRevision
	r.Generation, r.Status.ObservedGeneration = 1, 1
	return r
}

// idleRecordFixture seeds a single-engine canary service with no canary
// open, its engine settled on "cur" with two Ready pods, and a rolled-out
// record still naming "stale".
func idleRecordFixture(t *testing.T, name string, objects ...client.Object) (*v1beta1.InferenceService, client.Client) {
	t.Helper()
	ns := "default"
	n2 := 2
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace, isvc.Name = ns, name
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: revisionServiceName(isvc, v1beta1.EngineComponent, "stale")},
	}
	objects = append(objects, isvc, settledIR(ns, name, v1beta1.EngineComponent, "cur"),
		canaryPod(ns, name, "engine", "cur", "cur-0"),
		canaryPod(ns, name, "engine", "cur", "cur-1"))
	c := fakeclient.New(t, fakeclient.WithObjects(objects...))
	return isvc, c
}

func dispatchOnce(t *testing.T, isvc *v1beta1.InferenceService, c client.Client) {
	t.Helper()
	deps := DispatchDeps{Client: c, Reader: c, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{})}
	if _, err := Dispatch(context.Background(), deps); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
}

// When an idle replica settles, the service saves its old revision as previous
// and its current revision as ready.
func TestDispatch_IdleMemberRecordFollowsItsInferenceReplica(t *testing.T) {
	isvc, c := idleRecordFixture(t, "idle-record")
	dispatchOnce(t, isvc, c)

	cs := isvc.Status.Components[v1beta1.EngineComponent]
	want := revisionServiceName(isvc, v1beta1.EngineComponent, "cur")
	if cs.LatestRolledoutRevision != want {
		t.Fatalf("LatestRolledoutRevision = %q, want %q (the revision the engine stands on)", cs.LatestRolledoutRevision, want)
	}
	if stale := revisionServiceName(isvc, v1beta1.EngineComponent, "stale"); cs.PreviousRolledoutRevision != stale {
		t.Fatalf("PreviousRolledoutRevision = %q, want the demoted %q", cs.PreviousRolledoutRevision, stale)
	}
	if cs.LatestReadyRevision != want {
		t.Fatalf("LatestReadyRevision = %q, want %q", cs.LatestReadyRevision, want)
	}
	if cs.Canary != nil {
		t.Fatalf("an idle unit must open no canary state, got %+v", cs.Canary)
	}
}

// A record already level with the InferenceReplica is left alone: the
// previous revision is not collapsed onto it.
func TestDispatch_IdleMemberRecordAlreadyLevelIsUnchanged(t *testing.T) {
	isvc, c := idleRecordFixture(t, "idle-level")
	cur := revisionServiceName(isvc, v1beta1.EngineComponent, "cur")
	isvc.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision:   cur,
		PreviousRolledoutRevision: revisionServiceName(isvc, v1beta1.EngineComponent, "older"),
	}
	dispatchOnce(t, isvc, c)

	cs := isvc.Status.Components[v1beta1.EngineComponent]
	if cs.LatestRolledoutRevision != cur || cs.PreviousRolledoutRevision != revisionServiceName(isvc, v1beta1.EngineComponent, "older") {
		t.Fatalf("a level record must not move, got latest=%q previous=%q", cs.LatestRolledoutRevision, cs.PreviousRolledoutRevision)
	}
}

// A member whose pods still span two revisions has not settled, and a member
// with no Ready pod on its revision owns no traffic yet: neither is recorded.
func TestDispatch_IdleMemberNotSettledKeepsItsRecord(t *testing.T) {
	ns := "default"
	cases := []struct {
		name string
		pods []client.Object
	}{{
		name: "a pod of another revision remains",
		pods: []client.Object{canaryPod(ns, "idle-mixed", "engine", "stale", "stale-2")},
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, c := idleRecordFixture(t, "idle-mixed", tc.pods...)
			dispatchOnce(t, isvc, c)
			if got, stale := isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision, revisionServiceName(isvc, v1beta1.EngineComponent, "stale"); got != stale {
				t.Fatalf("LatestRolledoutRevision = %q, want the untouched %q", got, stale)
			}
		})
	}
	t.Run("no pod is Ready", func(t *testing.T) {
		name := "idle-unready"
		n2 := 2
		isvc := canaryISVC(twoStep(), nil)
		isvc.Namespace, isvc.Name = ns, name
		isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
		stale := revisionServiceName(isvc, v1beta1.EngineComponent, "stale")
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {LatestRolledoutRevision: stale}}
		unready := canaryPod(ns, name, "engine", "cur", "cur-0")
		unready.Status.Conditions = nil
		c := fakeclient.New(t, fakeclient.WithObjects(
			isvc, settledIR(ns, name, v1beta1.EngineComponent, "cur"), unready))
		dispatchOnce(t, isvc, c)
		if got := isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision; got != stale {
			t.Fatalf("LatestRolledoutRevision = %q, want the untouched %q", got, stale)
		}
	})
}

// Every member of an idle unit follows its own InferenceReplica, the
// secondary through the pair the dispatcher observed for it.
func TestDispatch_IdlePairRecordsFollowBothInferenceReplicas(t *testing.T) {
	ns, name := "default", "idle-pair"
	n2 := 2
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace, isvc.Name = ns, name
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent:  {LatestRolledoutRevision: revisionServiceName(isvc, v1beta1.EngineComponent, "stale")},
		v1beta1.DecoderComponent: {LatestRolledoutRevision: revisionServiceName(isvc, v1beta1.DecoderComponent, "dstale")},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(
		isvc,
		settledIR(ns, name, v1beta1.EngineComponent, "cur"),
		settledIR(ns, name, v1beta1.DecoderComponent, "dcur"),
		canaryPod(ns, name, "engine", "cur", "cur-0"), canaryPod(ns, name, "engine", "cur", "cur-1"),
		canaryPod(ns, name, "decoder", "dcur", "dcur-0"), canaryPod(ns, name, "decoder", "dcur", "dcur-1"),
	))
	dispatchOnce(t, isvc, c)

	for comp, hash := range map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "cur", v1beta1.DecoderComponent: "dcur"} {
		if got, want := isvc.Status.Components[comp].LatestRolledoutRevision, revisionServiceName(isvc, comp, hash); got != want {
			t.Fatalf("%s LatestRolledoutRevision = %q, want %q", comp, got, want)
		}
	}
}

// Inside an open canary the record is the canary's: it names the stable
// revision the canary shifts traffic from until the promotion or the revert
// completes, even on a pass where every pod of the member runs the canary
// revision.
func TestDispatch_OpenCanaryKeepsTheMemberRecord(t *testing.T) {
	ns := "default"
	cases := []struct {
		name string
		pods []string
	}{
		{name: "pods split across the pair", pods: []string{"old", "old", "new", "new"}},
		{name: "every pod on the canary revision", pods: []string{"new", "new", "new", "new"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := "open-record"
			n4 := 4
			isvc := canaryISVC(twoStep(), nil)
			isvc.Namespace, isvc.Name = ns, name
			isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n4}}
			old := revisionServiceName(isvc, v1beta1.EngineComponent, "old")
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					LatestRolledoutRevision: old,
					RolloutPhase:            v1beta1.RolloutPhasePaused,
					Canary:                  &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", CurrentStep: 0, ObservedTrafficWeight: 50},
				},
			}
			pinActiveRun(isvc)
			isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			}
			engineIR := ir(ns, name, v1beta1.EngineComponent, "new")
			engineIR.Status.CurrentRevision = name + "-engine-old"
			objects := []client.Object{isvc, engineIR,
				canaryControllerRevision(ns, name, "engine", "old", 1),
				canaryControllerRevision(ns, name, "engine", "new", 2)}
			for i, hash := range tc.pods {
				objects = append(objects, canaryPod(ns, name, "engine", hash, hash+"-"+string(rune('0'+i))))
			}
			c := fakeclient.New(t, fakeclient.WithObjects(objects...))
			dispatchOnce(t, isvc, c)

			if got := isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision; got != old {
				t.Fatalf("LatestRolledoutRevision = %q, want the canary's %q", got, old)
			}
		})
	}
}

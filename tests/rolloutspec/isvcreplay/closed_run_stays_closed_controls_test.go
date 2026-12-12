package isvcreplay_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// TestClosedRunTickReadsTheServiceAndItsReplicas holds what the count
// hands the watch off one tick, on a view built by hand. The decode side
// is mid-rollout, so it is the one Component that moves. The engine's
// replica asks for three Instances on its revision, under a partition of 1
// that the operator wrote. The partition of 2 is a canary step's, which
// the service writes, so it is no ask of the operator. A share of zero is
// no share.
func TestClosedRunTickReadsTheServiceAndItsReplicas(t *testing.T) {
	three, own, step := int32(3), int32(1), int32(2)
	service := &v1beta1.InferenceService{}
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhaseStable, Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: "svc-engine-rev-new", Percent: 100}, {RevisionName: "svc-engine-rev-old", Percent: 0},
		}},
		v1beta1.DecoderComponent: {RolloutPhase: "Paused"},
	}
	replica := &v1beta1.InferenceReplica{}
	replica.Spec.Replicas = &three
	replica.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{Partition: &own}}}
	replica.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: &step}
	replica.Status.UpdateRevision = "svc-engine-new"
	got := closedRunTick(replay.TickView{Tick: 7, Service: service, Replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{
		v1beta1.EngineComponent: replica, v1beta1.DecoderComponent: nil,
	}})
	want := rolloutspec.RunTick{
		Tick: 7, Moving: []string{"decoder"},
		Asks:    map[string]rolloutspec.RunAsk{"engine": {Replicas: 3, Partition: 1, Revision: "svc-engine-new"}},
		Traffic: map[string]map[string]int32{"engine": {"svc-engine-rev-new": 100}, "decoder": {}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the count hands the watch\n%+v\nand the view shows\n%+v", got, want)
	}
}

// closedRunsShown reads the named walk for a run that does not stay
// closed, with each tick's view handed to the watch as shown returns it.
func closedRunsShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) closedRunRead {
	t.Helper()
	watch := &rolloutspec.ClosedRunWatch{}
	observeWalk(t, name, func(view replay.TickView) { watch.Observe(closedRunTick(shown(view))) })
	return closedRunReadOf(watch)
}

// Two engines finish a canary at tick 8 and their run closes at tick 9.
// Four more ticks cover a resync, a pause, a resume and an idle pass.
const closedRunWalk = "two-engines-completed-canary-paused-and-unpaused-stays-stable"

// oneRunOpenAgain is the control of "every tick". On tick 12 alone the
// watch is shown a second run open toward the revision of the closed run.
var oneRunOpenAgain = oneTickControl{
	walk: closedRunWalk, tick: 12,
	refused: "tick 12: a run is open toward [engine=46e64ada] again. The run toward them closed Completed at tick 9, " +
		"and the operator asked nothing else of them since",
}

// runOfNoWalk is the id of a run no walk opens.
const runOfNoWalk = "run-of-no-walk"

// lastRunOf is the record of the run that closed last, as the tick's
// status keeps it.
func lastRunOf(view replay.TickView) *v1beta1.RolloutRunRecord {
	if view.Service == nil || view.Service.Status.Rollout == nil {
		return nil
	}
	return view.Service.Status.Rollout.LastRun
}

// closedRunShownOpenAgain is a tick's view whose status shows a second run
// open toward the revisions of the run that closed last.
func closedRunShownOpenAgain(view replay.TickView) replay.TickView {
	last := lastRunOf(view)
	if last == nil {
		return view
	}
	now := metav1.NewTime(view.Now)
	service := view.Service.DeepCopy()
	service.Status.Rollout.ActiveRun = &v1beta1.RolloutRun{RunID: runOfNoWalk, OpenedAt: now, PinnedAt: now, TargetRevisions: last.TargetRevisions}
	view.Service = service
	return view
}

// closedRunShownClosedLater is a tick's view whose status shows the
// record of the last closed run with a close time one second later.
func closedRunShownClosedLater(view replay.TickView) replay.TickView {
	last := lastRunOf(view)
	if last == nil || last.ClosedAt == nil {
		return view
	}
	later := metav1.NewTime(last.ClosedAt.Add(time.Second))
	service := view.Service.DeepCopy()
	service.Status.Rollout.LastRun.ClosedAt = &later
	view.Service = service
	return view
}

// closedRunRefusesOneTick hands the count that walk with the second run
// shown open on the one tick, and returns what the count finds.
func closedRunRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneRunOpenAgain
	return closedRunsShown(t, control.walk, control.shownBroken(closedRunShownOpenAgain)).says()
}

// TestARunOpenAgainOnOneTickIsRefusedAtThatTick holds the count to that one
// tick. It must refuse the tick by its number and nothing else.
func TestARunOpenAgainOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneRunOpenAgain
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return closedRunsShown(t, control.walk, shown).says()
	}, closedRunShownOpenAgain)
}

// TestARecordWithALaterCloseTimeIsRefusedAtTheTickItChanges shows the watch the
// record of the closed run with a later close time from tick 12 on. The
// count must refuse tick 12, where the record changes, and say nothing of
// tick 13, where it reads as it did the tick before.
func TestARecordWithALaterCloseTimeIsRefusedAtTheTickItChanges(t *testing.T) {
	const from = 12
	got := closedRunsShown(t, closedRunWalk, func(view replay.TickView) replay.TickView {
		if view.Tick < from {
			return view
		}
		return closedRunShownClosedLater(view)
	}).says()
	want := "tick 12: the record of run svc-a-ab38ef34161f, which closed Completed at tick 9, changed: " +
		"its close time read 2024-01-01T00:00:21Z and now read 2024-01-01T00:00:22Z"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("with the close time of the record moved from tick %d on, the count must say exactly\n%s\nand it says:\n%s", from, want, strings.Join(got, "\n"))
	}
}

// walkWithNoClosedRun is a walk on which no run closes. Its canary group
// stops resolving while the service is idle, and no run opens over its
// three ticks. walkThatEndsOnItsClose is a walk whose run closes Completed
// on its last tick, so no tick is left to read against the close.
const (
	walkWithNoClosedRun    = "canary-group-stops-resolving-while-idle"
	walkThatEndsOnItsClose = "canary-finishes-its-cutover-with-no-run"
)

// A walk checks a closed run only if it observes the service again after the close.
// The four observations in the control include the operator's pause and resume.
func TestOnlyAWalkWithATickReadAgainstACloseGetsTheLine(t *testing.T) {
	for _, walk := range []struct {
		name          string
		closes, ticks int
		endsEarly     bool
	}{
		{name: closedRunWalk, closes: 1, ticks: 4},
		{name: walkThatEndsOnItsClose, closes: 1, endsEarly: true},
		{name: "new-pods-lose-readiness-at-each-rolling-phase", closes: 2, ticks: 2, endsEarly: true},
		{name: walkWithNoClosedRun},
	} {
		read := closedRunsShown(t, walk.name, tickAsRecorded)
		if read.Closes != walk.closes || read.Ticks != walk.ticks || read.holdsCloseReading() != (walk.ticks > 0 && !walk.endsEarly) ||
			read.endsBeforeATick() != walk.endsEarly || len(read.says()) > 0 {
			t.Errorf("%s: the count reads %d ticks against %d closes, ends before a tick: %v, and says %q. The walk has %d ticks after %d closes, and ends before a tick: %v",
				walk.name, read.Ticks, read.Closes, read.endsBeforeATick(), read.says(), walk.ticks, walk.closes, walk.endsEarly)
		}
	}
}

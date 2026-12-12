package replay_test

import (
	"context"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/rolloutrun"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A rollout run that closed stays closed. This is reading R,
// made on every walk of the lane, with no row per walk. The watch and its
// rules are rolloutspec.ClosedRunWatch. This file hands it each tick.
//
// This lane runs the replica controller and no service, so no walk here
// has a run of its own. The count stands a service in: one Component in
// one rolling group. After every pass the production run layer
// (rolloutrun.Reconcile) reads the replica as the engine left it, and
// decides whether a run opens or closes. The run and its record are what
// that code wrote. So the count holds the replica controller: once the
// replica has shown the run layer what closes a run, it shows it nothing
// that opens one again, until the walk asks something else of it.
//
// The stand-in publishes the replica the way the replica controller does:
//
//   - The revision to roll to is the one the pass rolled toward: the one
//     the spec renders, or the one a rollback names.
//   - The current revision is decided after every pass with the
//     controller's own rule, status.CurrentRevisionFor, from a controller
//     that has published nothing. The lane's driver publishes none.
//   - The Instances are the rows, and the ones on the roll's revision are
//     the rows status.RowOnRevision accepts. The count adds up both numbers
//     by its own copy of the controller's two rules. It does not read the
//     counters the pass published, so a change of the controller's counting
//     does not reach it.
//   - The partition is a canary step's, else the spec's own.
//
// What the walk asks of the replica is the count of its spec, the revision
// the pass rolls toward and the spec's own partition. A partition of a
// canary step is the service's to write, and asks nothing else.
//
// The count reads less than the service lane's count of the same name.
// The group is always a rolling group, so a canary's steps and a group
// that rests behind a partition close no run here. No service writes a
// traffic table, so no share is read. And the publication is the count's
// own: the controller's write of its status is in no walk of this lane. So
// a line of this count is never proof of the reading alone. Its limit is
// rolloutspec.HeldBesideAServiceWalk: the line holds the reading only
// beside a service walk that holds it.

// standInComponent is the one Component of the service the count stands in.
const standInComponent = v1beta1.EngineComponent

// closedRunRead is what the watch read off one walk: the findings as
// sentences, in tick order, the numbers behind them, and the first failure
// of the run layer on the stand-in service.
type closedRunRead struct {
	said []string
	rolloutspec.ClosedRunTally
	// unread is set when the walk ends with a close still waiting for its first tick.
	unread bool
	err    error
}

func (r closedRunRead) says() []string { return r.said }

// holdsCloseReading requires the run layer to finish and a tick to follow a
// Completed close. A close still being watched at the end needs its own tick.
func (r closedRunRead) holdsCloseReading() bool { return r.err == nil && r.Ticks > 0 && !r.unread }

// endsBeforeATick reports whether the run layer finished and one more tick
// is needed to check the final close.
func (r closedRunRead) endsBeforeATick() bool { return r.unread && r.err == nil }

// runStandIn is the service the count stands in for the one this lane does
// not run, with the replica the walk's engine drives. It is the reader the
// run layer reads the replica through.
type runStandIn struct {
	service *v1beta1.InferenceService
	replica *v1beta1.InferenceReplica
	// current is the current revision the replica controller would have
	// published after the tick before, and clearedFrom the revision it
	// cleared that publication from, when it did.
	current, clearedFrom string
	// gone marks the replica deleted: the run layer finds none.
	gone                   bool
	observeBeforePromotion bool
	watch                  rolloutspec.ClosedRunWatch
	err                    error
}

func newRunStandIn() *runStandIn {
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "stand-in", Generation: 1}}
	service.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{standInComponent}, RollingUpdate: &v1beta1.GroupRollingUpdate{},
	}}}
	replica := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Namespace: service.Namespace, Name: irprojector.RoleReplicaName(service, standInComponent), Generation: 1,
	}}
	return &runStandIn{service: service, replica: replica}
}

// A move of an already settled replica can follow a rollout that finished
// before the walk. Observe that first promotion so the move has a real
// completed run to check on every pass.
func standInForWalk(sc *replay.Scenario) *runStandIn {
	s := newRunStandIn()
	for _, tick := range sc.Timeline {
		for _, event := range tick.Events {
			if event.ID == "spec.migrateRequest" {
				s.observeBeforePromotion = true
				return s
			}
		}
	}
	return s
}

// Get hands the run layer the replica as the last publication left it.
func (s *runStandIn) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	replica, asked := obj.(*v1beta1.InferenceReplica)
	if !asked || s.gone || key != client.ObjectKeyFromObject(s.replica) {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "inferencereplicas"}, key.Name)
	}
	s.replica.DeepCopyInto(replica)
	return nil
}

// List finds nothing: the stand-in service names no policy.
func (s *runStandIn) List(context.Context, client.ObjectList, ...client.ListOption) error { return nil }

// publish writes the replica's status the way the replica controller
// publishes it, from one tick's rows and pods. A tick's view carries the
// rows and not the counters the pass published, so the two counters are
// counted here.
func (s *runStandIn) publish(view replay.TickView) {
	target, before := view.RollTarget, s.current
	s.current = status.CurrentRevisionFor(view.Rows, before, target, view.RetryBlocks, s.clearedFrom, status.PodRevisionsByInstance(view.Pods))
	s.clearedFrom = status.WithdrawnRevisionAfter(s.clearedFrom, before, s.current, target)
	on, moved := query.RevisionFromName(target), int32(0)
	for i := range view.Rows {
		if status.RowOnRevision(&view.Rows[i], on) {
			moved++
		}
	}
	count, partition := view.Spec.Replicas, view.Spec.Partition
	if view.Spec.StepPartition != nil {
		partition = view.Spec.StepPartition
	}
	s.gone = view.Spec.Teardown
	s.replica.Spec.Replicas = &count
	s.replica.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: partition}
	s.replica.Status.ObservedGeneration = s.replica.Generation
	s.replica.Status.CurrentRevision, s.replica.Status.UpdateRevision = s.current, target
	rows := v1beta1convert.InstanceStatusSliceFromWorkload(view.Rows)
	for i := range rows {
		if phase, ok := view.PublishedPhases[rows[i].Index]; ok {
			rows[i].Phase = v1beta1convert.InstancePhaseFromWorkload(phase)
		}
	}
	s.replica.Status.InstanceStatuses = rows
	s.replica.Status.Migrations = nil
	for _, record := range view.Migrations {
		s.replica.Status.Migrations = append(s.replica.Status.Migrations, v1beta1.MigrationStatus{
			RequestUUID: record.RequestUUID, SourceInstance: record.SourceInstance, SurgeInstance: record.SurgeInstance,
			Phase: v1beta1.MigrationPhase(record.Phase),
		})
	}
	s.replica.Status.Replicas, s.replica.Status.UpdatedReplicas = int32(len(view.Rows)), moved
}

// observe publishes the tick's replica, runs the run layer on the stand-in
// service and hands the watch the run that code left in the status.
func (s *runStandIn) observe(view replay.TickView) {
	if view.RollTarget == "" || s.err != nil {
		return
	}
	s.publish(view)
	in := rolloutrun.Inputs{Reader: s, ISVC: s.service, Now: view.Now}
	if s.observeBeforePromotion {
		s.observeBeforePromotion = false
		if err := s.openBeforeFirstPromotion(view, in); err != nil {
			s.err = fmt.Errorf("tick %d: opening the initial rollout: %w", view.Tick, err)
			return
		}
	}
	if _, err := rolloutrun.Reconcile(context.Background(), in); err != nil {
		s.err = fmt.Errorf("tick %d: the run layer failed on the stand-in service: %w", view.Tick, err)
		return
	}
	tick := rolloutspec.RunTick{Tick: view.Tick, Asks: map[string]rolloutspec.RunAsk{}}
	tick.Open, tick.Last = rolloutspec.RunsOf(s.service.Status.Rollout)
	if !view.Spec.Teardown {
		ask := rolloutspec.RunAsk{Replicas: view.Spec.Replicas, Revision: view.RollTarget}
		if view.Spec.Partition != nil {
			ask.Partition = *view.Spec.Partition
		}
		tick.Asks[string(standInComponent)] = ask
	}
	s.watch.Observe(tick)
}

// The replica can publish the target and its Ready rows before it
// publishes the current version. The next observation completes that run.
func (s *runStandIn) openBeforeFirstPromotion(view replay.TickView, in rolloutrun.Inputs) error {
	if s.gone || s.current != view.RollTarget || len(view.Rows) == 0 ||
		s.replica.Status.UpdatedReplicas != view.Spec.Replicas || s.replica.Status.Replicas != view.Spec.Replicas {
		return nil
	}
	s.replica.Status.CurrentRevision = ""
	_, err := rolloutrun.Reconcile(context.Background(), in)
	s.replica.Status.CurrentRevision = s.current
	return err
}

// read is what the stand-in's watch has read so far.
func (s *runStandIn) read() closedRunRead {
	return closedRunRead{said: s.watch.Says(), ClosedRunTally: s.watch.Tally, unread: s.watch.EndsBeforeATick(), err: s.err}
}

// closedRunKinds are the kinds of step behind a listed finding, by the key
// the list file names each with.
var closedRunKinds = map[string]string{
	"move-adds-a-row": "the walk moves an Instance, the replacement is a second row that runs no revision yet, and the run layer reads the replica as a roll still to do",
}

// reopenedRuns lists the walks whose recording shows a run that does not
// stay closed.
var reopenedRuns = &findingsList{File: "runs-open-again-after-they-closed.tsv", Kinds: closedRunKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "R closed-run-stays-closed", Probe: "TestNoWalkOpensAClosedRunAgain", By: "closedRunRead.says",
		Counts: "stands a service in for the one this lane does not run: one Component in one rolling group. After every pass it publishes " +
			"the replica and runs the production run layer (rolloutrun.Reconcile) on it. The current revision is the one " +
			"status.CurrentRevisionFor gives. The two counters are the test's own: it counts the rows by its own copy of the controller's " +
			"two rules, every row an Instance and a row on the roll's revision where status.RowOnRevision says so, and it does not read the " +
			"counters the pass published. When a move starts from settled rows, the test also observes their first promotion. " +
			"The starting rollout opens and closes before the move. Once the run layer closed a run Completed, it opens no other run toward the same revision until " +
			"the walk asks something else of the replica: another count, another revision or another partition of its own. A closed run's " +
			"record stays as written, and the run does not show as open again. A walk holds the reading when it checks a close and has no unread close " +
			"at the end. A walk ending on an unread close gets a no-tick-read line, which holds nothing even if the walk checked an earlier close. The " +
			"count reads no canary's steps and no group that rests behind a partition, and it reads no traffic. So the line never " +
			"answers alone: it holds the reading only beside a service walk that holds it.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldBesideAServiceWalk,
		Walks: func() []string {
			return reopenedRuns.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.runs.holdsCloseReading() }))
		},
		Unread: func() []string {
			return reopenedRuns.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.runs.endsBeforeATick() }))
		},
		Named: reopenedRuns.Names, Refuses: closedRunRefusesOneTick,
	})
}

// TestNoWalkOpensAClosedRunAgain reads every walk of the lane on every
// tick. A run that closed stays closed: the run layer, shown the replica
// as the engine left it, opens no run again toward the revision of a run
// it closed Completed, until the walk asks something else of the replica.
func TestNoWalkOpensAClosedRunAgain(t *testing.T) {
	// The count reads the replay itself. A walk whose replay stopped, or
	// whose trace left its golden, shows what the count found before its
	// subtest fails for that.
	scenarios, replays := loadScenarios(t), observedCorpus(t)
	for i, tc := range scenarios {
		r := replays[i]
		t.Run(tc.name, func(t *testing.T) {
			if r.runs.err != nil {
				t.Error(r.runs.err)
			}
			reopenedRuns.HoldWalk(t, tc.name, r.runs.says())
			if r.err != nil {
				t.Fatal(r.err)
			}
		})
	}
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	reopenedRuns.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	// spans counts the walks by the ticks read against a close: one, two, three or more.
	// unread counts walks still waiting for a tick after their final watched close.
	var spans [3]int
	unread := 0
	for _, r := range replays {
		if r.err == nil {
			sum.Add(r.runs.Numbers()...)
			if n := r.runs.Ticks; n > 0 {
				spans[min(n, 3)-1]++
			}
			if r.runs.endsBeforeATick() {
				unread++
			}
		}
	}
	t.Logf("closed runs stay closed: %d walks read, %d with a tick read against a Completed close and %d with none; "+
		"%d such closes are read on %d ticks; the reading of %d closes ends because the walk asks something else and of %d on a run toward another revision; "+
		"%d closed runs of any outcome are seen, and their records compared on %d ticks; %d walks are listed; "+
		"of the walks read, %d have one tick read, %d have two and %d have three or more; "+
		"%d walks end before a tick is read against the final close the count is watching",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[1], sum.Of[0], sum.Of[2], sum.Of[3], sum.Of[4], sum.Of[5], len(reopenedRuns.Names()), spans[0], spans[1], spans[2], unread)
	if sum.Of[0] == 0 || sum.Of[5] == 0 {
		t.Fatalf("the count read %d ticks against a Completed close and compared records on %d, so it reads nothing", sum.Of[0], sum.Of[5])
	}
}

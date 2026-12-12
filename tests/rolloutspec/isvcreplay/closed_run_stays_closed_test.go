package isvcreplay_test

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A rollout run that closed stays closed. This is reading R,
// made on every walk of the lane, with no row per walk. The watch and its
// rules are rolloutspec.ClosedRunWatch. This file hands it each tick.
//
// The run layer is the production one here, and it alone writes the run
// into the service's status. The count reads that status after every pass:
//
//   - The open run and the record of the last closed run are the status's
//     own (status.rollout). A run is known by its id.
//   - A Component is at rest when its rollout phase reads Stable, or when
//     it has none.
//   - What the operator asks of a Component is read off its replica: the
//     count its spec asks for, the revision its status names as the one to
//     roll to, and the partition of its own update strategy. A partition
//     that a canary step writes is the engine's, and is not read.
//   - A Component's traffic is the table the pass wrote, shares above zero.
//
// A move of the replica's generation is no sign of a change of the
// operator's. The engine moves that number itself when it writes a pause or
// a canary step onto the replica. The count reads on past such a write: a
// pause and a step ask nothing else of the Component.
//
// The replica controller does not run in this lane. A walk's events say
// what a replica publishes, so the count holds the run layer to the
// replicas a walk shows it. The Instance lane's count of the same name
// holds the replica controller.

// closedRunRead is what the watch read off one walk: the findings as
// sentences, in tick order, and the numbers behind them.
type closedRunRead struct {
	said []string
	rolloutspec.ClosedRunTally
	// unread is set when the walk ends with a close still waiting for its first tick.
	unread bool
}

func (r closedRunRead) says() []string { return r.said }

// holdsCloseReading requires a tick after a Completed close. If the walk
// ends watching another close, that close also needs its own tick.
func (r closedRunRead) holdsCloseReading() bool { return r.Ticks > 0 && !r.unread }

// endsBeforeATick reports whether one more tick is needed to check the final close.
func (r closedRunRead) endsBeforeATick() bool { return r.unread }

// closedRunReadOf is what a watch has read so far.
func closedRunReadOf(watch *rolloutspec.ClosedRunWatch) closedRunRead {
	return closedRunRead{said: watch.Says(), ClosedRunTally: watch.Tally, unread: watch.EndsBeforeATick()}
}

// closedRunTick is one tick's view as the watch reads it.
func closedRunTick(view replay.TickView) rolloutspec.RunTick {
	tick := rolloutspec.RunTick{Tick: view.Tick, Asks: map[string]rolloutspec.RunAsk{}, Traffic: map[string]map[string]int32{}}
	if view.Service == nil {
		return tick
	}
	tick.Open, tick.Last = rolloutspec.RunsOf(view.Service.Status.Rollout)
	for c, component := range view.Service.Status.Components {
		if component.RolloutPhase != "" && component.RolloutPhase != v1beta1.RolloutPhaseStable {
			tick.Moving = append(tick.Moving, string(c))
		}
		shares := map[string]int32{}
		for _, share := range sharesAboveZero(component.Traffic) {
			shares[share.RevisionName] = share.Percent
		}
		tick.Traffic[string(c)] = shares
	}
	for c, replica := range view.Replicas {
		if replica == nil {
			continue
		}
		ask := rolloutspec.RunAsk{Revision: replica.Status.UpdateRevision}
		if replica.Spec.Replicas != nil {
			ask.Replicas = *replica.Spec.Replicas
		}
		if partition := irprojector.EffectivePartition(replica.Spec.Lifecycle, nil); partition != nil {
			ask.Partition = *partition
		}
		tick.Asks[string(c)] = ask
	}
	return tick
}

// closedRunKinds are the kinds of step behind a listed finding, by the key
// the list file names each with.
var closedRunKinds = map[string]string{
	"step-list-edited":         "the operator edits the step list of a canary under a run, the run completes on the list it recorded, and a second run opens on the edited list and completes with no pod moved",
	"split-follows-ready-pods": "a pod loses readiness after the rollout closes at a partition, and traffic follows the pods that are Ready",
}

// reopenedRuns lists the walks whose recording shows a run that does not
// stay closed.
var reopenedRuns = &findingsList{File: "runs-open-again-after-they-closed.tsv", Kinds: closedRunKinds}

func init() {
	declareHeld(heldReading{
		Reading: "R closed-run-stays-closed", Probe: "TestNoWalkOpensAClosedRunAgain", By: "closedRunRead.says",
		Counts: "reads the run the service's status shows open and the record of its last closed run, on every tick. A closed run does not show " +
			"as open again, and its record stays as written while the status keeps it. Once a run closed Completed with every Component it " +
			"rolled at rest, no other run opens toward the same revisions and no share of a rolled Component's traffic moves, until the " +
			"operator asks something else of a rolled Component: another count, another revision, another partition of its own, or the " +
			"replica is gone. A walk holds the reading when it checks a close and has no unread close at the end. A walk ending on an unread " +
			"close gets a no-tick-read line, which holds nothing even if the walk checked an earlier close. The run layer is the production one. " +
			"The replica controller does not run in this lane, so the count holds the run layer to the replicas the walk shows it.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return reopenedRuns.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.runs.holdsCloseReading() }))
		},
		Unread: func() []string {
			return reopenedRuns.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.runs.endsBeforeATick() }))
		},
		Named: reopenedRuns.Names, Refuses: closedRunRefusesOneTick,
	})
}

// One walk repeats a close after the rollout finishes. The other repeats a
// close after a change of target and opens another run.
func TestAStalePassKeepsTheFirstCloseOfARun(t *testing.T) {
	for _, walk := range []string{"stale-read-misses-completed-close", "stale-read-misses-close"} {
		if got := closedRunsShown(t, walk, tickAsRecorded).says(); len(got) != 0 {
			t.Errorf("%s: the stale re-close must leave the recorded close alone, the count says:\n%s",
				walk, strings.Join(got, "\n"))
		}
	}
}

// TestNoWalkOpensAClosedRunAgain reads every walk of the lane on every
// tick. A run that closed stays closed: its record stays as written, it
// does not show as open again, and after a Completed close no run opens
// toward the same revisions until the operator asks something else.
func TestNoWalkOpensAClosedRunAgain(t *testing.T) {
	// The count reads the replay itself. A walk whose replay stopped, or
	// whose trace left its golden, shows what the count found before its
	// subtest fails for that.
	scenarios, replays := loadScenarios(t), observedCorpus(t)
	for i, tc := range scenarios {
		r := replays[i]
		t.Run(tc.name, func(t *testing.T) {
			reopenedRuns.HoldWalk(t, tc.name, r.runs.says())
			if r.err != nil {
				t.Fatal(r.err)
			}
		})
	}
	// The summary is read off the whole corpus, whichever walks a -run
	// pattern picked above.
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
		"%d such closes are read on %d ticks; the reading of %d closes ends because the operator asks something else and of %d on a run toward other revisions; "+
		"%d closed runs of any outcome are seen, and their records compared on %d ticks; %d walks are listed; "+
		"of the walks read, %d have one tick read, %d have two and %d have three or more; "+
		"%d walks end before a tick is read against the final close the count is watching",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[1], sum.Of[0], sum.Of[2], sum.Of[3], sum.Of[4], sum.Of[5], len(reopenedRuns.Names()), spans[0], spans[1], spans[2], unread)
	if sum.Of[0] == 0 || sum.Of[5] == 0 {
		t.Fatalf("the count read %d ticks against a Completed close and compared records on %d, so it reads nothing", sum.Of[0], sum.Of[5])
	}
}

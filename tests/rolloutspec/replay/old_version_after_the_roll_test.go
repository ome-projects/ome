package replay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// No old version is left once the roll says done. This is reading H, made
// on every walk of the lane with no row per walk. The rule, in one
// sentence: once a Component's status reports its roll done, every row and
// every standing pod of the Component is on the revision the roll went to.
//
// The words, as the count reads them off one tick's view:
//
//   - A roll says done when the status names the same revision as current
//     and as update. The lane's driver publishes no current revision. The
//     count decides it after every pass with the rule the replica
//     controller publishes it by, status.CurrentRevisionFor, over the
//     tick's rows, pods and retry record. It starts each walk as a
//     controller that has published nothing, so a walk says done for the
//     first time on the tick its rows earn it.
//   - The revision the roll goes to is the one the pass rolls toward: the
//     one the spec renders, or the one a rollback names.
//   - A row is read by the revision it records as running. A row that
//     records none has nothing running yet.
//   - A row whose attempt onto the roll's revision ended without serving
//     keeps the revision it last served in its record. The count leaves
//     such a row out and counts it apart. The rule: the row is Failed, or
//     its update stopped retrying, which the status shows as the step
//     "Parked", and the attempt aimed at the roll's revision. Its pods are
//     read like every other row's.
//   - A pod stands while no delete is in flight on it, and is read by its
//     revision label.
//
// The count waits for nothing before it fails. A tick's view is exact once
// the pass has run, so the count refuses a row or a pod on the first tick
// that shows it under a roll that says done.
//
// The count does not read three things. First, a roll that never says
// done. Second, rows that a partition or a canary step holds back: they
// keep the roll open. Third, the controller's own write of the current
// revision, which is in no walk of this lane.

// leftBehind is one row or pod that is off the roll's revision on a tick
// the roll says done.
type leftBehind struct {
	tick int
	// done is the hash of the revision the roll says done on, and what the
	// row or pod that is off it.
	done, what string
}

func (l leftBehind) String() string {
	return fmt.Sprintf("tick %d: the roll says done on %s, and %s", l.tick, l.done, l.what)
}

// The words by which a finding names a row and a pod. A declaration reads
// them to tell the two kinds of the reading apart.
const (
	rowLeftBehindWords = "records the revision"
	podLeftBehindWords = "carries the revision label"
)

// doneRead is what the watch read off one walk.
type doneRead struct {
	// refused are the rows and pods the rule refuses.
	refused []leftBehind
	// done counts the ticks on which the roll says done, and open the
	// ticks on which it does not. rows and pods count the rows and the
	// pods read on the ticks it says done. lagging counts the rows left
	// out because their attempt onto the roll's revision ended without
	// serving.
	done, open, rows, pods, lagging int
}

// says are the refused rows and pods as sentences, in tick order.
func (r doneRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// doneWatch reads one walk, tick by tick, for an old version left behind
// once the roll says done.
type doneWatch struct {
	// current is the current revision the replica controller would have
	// published after the tick before, and clearedFrom the revision it
	// cleared that publication from, when it did.
	current, clearedFrom string
	read                 doneRead
}

func (w *doneWatch) observe(view replay.TickView) {
	target := view.RollTarget
	if target == "" {
		return
	}
	before := w.current
	w.current = status.CurrentRevisionFor(view.Rows, before, target, view.RetryBlocks, w.clearedFrom, status.PodRevisionsByInstance(view.Pods))
	w.clearedFrom = status.WithdrawnRevisionAfter(w.clearedFrom, before, w.current, target)
	if w.current != target {
		w.read.open++
		return
	}
	w.read.done++
	want := query.RevisionFromName(target)
	for i := range view.Rows {
		w.readRow(view.Tick, &view.Rows[i], want)
	}
	for _, index := range slices.Sorted(maps.Keys(view.Pods)) {
		for _, pod := range standingPods(view.Pods[index]) {
			carried := query.RevisionFromPod(pod)
			if carried.IsZero() {
				continue
			}
			w.read.pods++
			if !carried.Same(want) {
				w.refuse(view.Tick, want, fmt.Sprintf("pod %s of Instance %d %s %s", pod.Name, index, podLeftBehindWords, carried.Hash()))
			}
		}
	}
}

// readRow reads one row on a tick the roll says done.
func (w *doneWatch) readRow(tick int, row *types.InstanceStatus, want query.RevisionID) {
	if row.RunningRevision == "" {
		return
	}
	w.read.rows++
	running := query.RevisionFromName(row.RunningRevision)
	switch {
	case running.Same(want):
	case attemptEndedToward(row, want):
		w.read.lagging++
	default:
		w.refuse(tick, want, fmt.Sprintf("the %s row of Instance %d %s %s", row.Phase, row.Index, rowLeftBehindWords, running.Hash()))
	}
}

func (w *doneWatch) refuse(tick int, want query.RevisionID, what string) {
	w.read.refused = append(w.read.refused, leftBehind{tick: tick, done: want.Hash(), what: what})
}

// attemptEndedToward reports a row whose attempt onto the revision ended
// without serving. The row holds no operation or an update, the attempt
// aimed at the revision, and the row is Failed or its update stands at the
// step "Parked", where it stopped retrying.
func attemptEndedToward(row *types.InstanceStatus, want query.RevisionID) bool {
	op := row.Operation
	if op != nil && op.Type != types.InstanceOperationUpdate {
		return false
	}
	toward := row.TargetRevision != "" && query.RevisionFromName(row.TargetRevision).Same(want)
	if op != nil && op.TargetRevision != "" && query.RevisionFromName(op.TargetRevision).Same(want) {
		toward = true
	}
	ended := row.Phase == types.InstancePhaseFailed || (op != nil && op.Step == types.UpdateStepParked)
	return toward && ended
}

// oldVersionKinds are the kinds of step behind a listed row or pod, by the
// key the list file names each with.
var oldVersionKinds = map[string]string{}

// oldVersions lists the walks whose recording shows a row or a pod off the
// roll's revision on a tick the roll says done.
var oldVersions = &findingsList{File: "old-version-after-the-roll-says-done.tsv", Kinds: oldVersionKinds}

// oldVersionReadings are the two kinds of reading H, each with the words
// its findings carry, what the count reads for it, and whether a walk gave
// it something to read.
var oldVersionReadings = []struct {
	reading, words, reads string
	asked                 func(r *observedReplay) bool
}{
	{
		reading: "H superseded-instance", words: rowLeftBehindWords,
		reads: "every row that records a running revision records that one. A row whose attempt onto it ended without serving is " +
			"left out",
		asked: func(r *observedReplay) bool { return r.done.rows > 0 },
	},
	{
		reading: "H superseded-pod", words: podLeftBehindWords,
		reads: "every standing pod with a revision label carries that one",
		asked: func(r *observedReplay) bool { return r.done.pods > 0 },
	},
}

func init() {
	for _, kind := range oldVersionReadings {
		heldReadings.Declare(heldReading{
			Reading: kind.reading, Probe: "TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone", By: "doneRead.says",
			Counts: "decides after every pass the current revision the replica controller would publish, with the controller's own " +
				"rule (status.CurrentRevisionFor) over the tick's rows, pods and retry record, from a controller that has published " +
				"nothing. On every tick on which that is the revision the pass rolls toward, the roll says done, and " + kind.reads +
				". A walk is listed when the count read one on such a tick. A roll that never says done is not read, and rows held " +
				"back by a partition or a canary step keep the roll open, so the count is no proof for a roll that rests behind a " +
				"partition. The controller's own write of the current revision is in no walk of the lane.",
			Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
			Walks:   func() []string { return oldVersions.HeldWithout(kind.words, walksAsked(kind.asked)) },
			Named:   func() []string { return oldVersions.NamesWith(kind.words) },
			Refuses: doneRefusesOneTick,
		})
	}
}

// TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone reads every walk of the
// lane on every tick. On a tick the roll says done, every row and every
// standing pod is on the revision the roll went to.
func TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		oldVersions.HoldWalk(t, tc.name, r.done.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	oldVersions.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.done.done, r.done.open, r.done.rows, r.done.pods, r.done.lagging)
		}
	}
	listed := []string{}
	for _, kind := range oldVersionReadings {
		listed = append(listed, fmt.Sprintf("%d for %s", len(oldVersions.NamesWith(kind.words)), kind.reading))
	}
	t.Logf("old version once the roll says done: %d walks read, %d on which the roll says done on some tick and %d on which it never does; "+
		"the roll says done on %d ticks and not on %d; on the ticks it says done %d rows and %d pods are read, "+
		"and %d rows are left out because their attempt onto the roll's revision ended without serving; walks listed with a finding: %s",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], sum.Of[2], sum.Of[3], sum.Of[4], strings.Join(listed, ", "))
	if sum.Of[2] == 0 || sum.Of[3] == 0 || sum.Of[1] == 0 {
		t.Fatalf("the count read %d rows and %d pods on ticks the roll says done, and the roll stood open on %d ticks, so it reads nothing",
			sum.Of[2], sum.Of[3], sum.Of[1])
	}
}

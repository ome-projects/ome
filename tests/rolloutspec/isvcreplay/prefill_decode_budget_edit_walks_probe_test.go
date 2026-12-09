package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// referenceShapeRules are the operator's settings a reference prefill/decode
// pair rolls under: the ratio rule on, which plans the two sides' batches
// together to the group's tolerance, and the decoder named as the side
// that moves first inside every batch.
var referenceShapeRules = coordination.GroupDefaults{PrefillDecode: coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent}}

// noGroupRules runs a pair with the ratio rule off: each side's in-place
// starts are admitted on its own budget and the gate records the waiver.
var noGroupRules = coordination.GroupDefaults{}

// The drift the engine leaves between batches on the walks that name one:
// a sentence per walk saying which pictures version 2 reads outside the
// group's tolerance and why. Two things produce it. The decode side is the
// named first side: it lands its whole batch before the prefill side
// starts, and in between the picture is one decode step past the plan's
// mark, which is outside the tolerance when the mark already sits at its
// edge or the tolerance is narrower than one step. And a side takes its
// whole own step inside one pass when the plan's next mark leaves room for
// fewer, because the gate reads the started count off the status and not
// off the starts the pass has already admitted.
const (
	driftTwelveEightTolFive        = "at tolerance 5 few whole-Instance pictures of a 12:8 pair sit within 5 points, the plan takes the batch with the least skew when none fits, and the decode side lands each batch first: between batches version 2 reads 8.3 points off at 2:2 and 4:2, 12.5 at 0:1 and 6:5, past the tolerance of 5, until both sides finish"
	driftTwelveEightTolFiveStepOne = "after the edit the prefill side steps one Instance at a time beside the decode's one; at tolerance 5 few whole-Instance pictures of a 12:8 pair sit within 5 points and the decode side lands first: between batches version 2 reads 8.3 points off at 2:2 and 5:4, 12.5 at 0:1 and 3:3, past the tolerance of 5, until both sides finish"
	driftTwelveEightTolTen         = "the plan's steps of two prefill and one decode leave few marks within 10 points on a 12:8 pair, and the decode side lands each batch before the prefill side starts: between batches version 2 reads 12.5 points off at 0:1 and 6:3, 16.7 at 8:4, past the tolerance of 10"
	driftTwelveEightTolTenStepOne  = "after the edit the prefill side steps one Instance at a time beside the decode's one, and the decode side lands first: between batches version 2 reads one decode step past the plan's mark, 12.5 points off at 0:1 and 3:3, 16.7 at 4:4 and 10:8, past the tolerance of 10"
	driftTwelveEightOvershoot      = "the plan's next mark leaves room for one prefill (9 of 12), but the prefill side takes two inside one pass because the gate does not count the starts the pass already admitted: version 2 reads 10:5, 20.8 points off, then 12:6, 25 points, past the tolerance of 20, until the slow decode side catches up"
	driftTwelveEightStepOne        = "after the edit the prefill side steps one Instance at a time beside the decode's one; the plan's marks sit at the tolerance's edge and the decode side lands first, so between batches version 2 reads one decode ahead: 20.8 points off at 2:3, 25 at 3:4 and 6:6, past the tolerance of 20"
	driftTwelveFourDecodeFirst     = "one decode Instance is a quarter of its side and the decode side lands each batch first, so between batches version 2 reads one decode ahead of the plan: 25 points off at 0:1 and 6:3, 33 at 2:2 and 8:4, past the tolerance of 20"
	driftTwelveFourStepOne         = "after the edit the prefill side steps one Instance at a time; one decode Instance is a quarter of its side and lands first, so between batches version 2 reads one decode ahead of the plan: 25 points off at 0:1, 3:2, 6:3 and 9:4, past the tolerance of 20"
	driftTwentyTenStepOne          = "after the edit both sides step one Instance at a time; the plan's marks sit near the tolerance's edge and the decode side lands first, so between batches version 2 reads one decode ahead: 25 points off at 3:4, 5:5 and 7:6, and so on to 15:10, past the tolerance of 20"
	driftSixteenEightStepOne       = "after the edit the prefill side steps one Instance at a time beside the decode's one on a 2:1 pair, and the decode side lands first, so between batches version 2 reads one decode ahead of the plan: 25 points off at 2:3 and 4:4, and so on to 12:8, past the tolerance of 20"
	driftThirtyTenStepOne          = "after the edit the prefill side steps one Instance at a time beside the decode's one on a 3:1 pair, and the decode side lands first, so between batches version 2 reads one decode ahead of the plan: 23.3 points off at 2:3 and 5:4, and so on to 23:10, past the tolerance of 20"
	driftTwentyFourEightStepOne    = "after the edit the prefill side steps one Instance at a time beside the decode's one on a 3:1 pair, and the decode side lands first, so between batches version 2 reads one decode ahead of the plan: 20.8 points off at 1:2 and 4:3, and so on to 19:8, past the tolerance of 20"
	driftTwentyFourEightStepTwo    = "after the edit the prefill side steps two Instances at a time beside the decode's one on a 3:1 pair, and the decode side lands first, so between batches version 2 reads one decode ahead of the plan: 20.8 points off at 4:3 and 10:5, 25 at 6:4 and 12:6, past the tolerance of 20"
	driftWithoutRatioRule          = "with the ratio rule off the in-place sides are paced by the new-revision lockstep alone, two prefill for each decode, and the decode side runs a batch behind: version 2 reads 10:5, 20.8 points off, past the tolerance of 20, until the prefill side finishes"
)

// inPlaceTen is a pair whose sides patch their pods in place at
// maxUnavailable 10 percent.
func inPlaceTen(tolerance int64, drift string) referenceShape {
	side := referenceShapeSide{strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromString("10%")}
	return referenceShape{
		sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: side, v1beta1.DecoderComponent: side},
		order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		tolerance:  tolerance,
		knownDrift: drift,
	}
}

// groupEdit is the group's budget a walk moves mid-roll and the value it
// moves to; the zero value is a walk that edits nothing.
type groupEdit struct {
	field, value string
}

// budgetEditWalk is one rolling walk of a reference prefill/decode pair
// read for four things: every start the stand-in stages was admitted by the
// production update gate, consulted under the walk's rules on the picture
// the previous tick left; both sides end on the new version with the run
// closed, the run opened once and kept through any group edit; each
// version's picture stays within the group's tolerance between batches or
// the walk names the drift, and the ratio watch's readings (N, P and T) are
// recorded; and the golden and the gate together record every event the walk
// owes and none it forbids.
type budgetEditWalk struct {
	name    string
	shape   referenceShape
	rules   coordination.GroupDefaults
	edit    groupEdit
	owes    []string
	forbids []string
}

// budgetEditWalks are the walks, registered by the rows files.
var budgetEditWalks []budgetEditWalk

// TestPrefillDecodeBudgetEditWalks replays each walk with the observer on,
// records after every pass the pods, the replicas, the group and the
// gate's answers under the walk's rules (the events the gate recorded on
// the answer's line), holds the record to golden/<scenario>.gates, and
// holds the walk to the four readings.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of budgetEditWalks, dealt out by position. Every run builds the list in
// the same order, so the n parts together replay every walk once. Each walk
// has a gate record of its own, so a part reads or writes only its own
// files.
func TestPrefillDecodeBudgetEditWalks(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	shard := scenarioShard(t)
	for i, walk := range budgetEditWalks {
		if !shard.Owns(i) {
			continue
		}
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		walk := walk
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			ticks, gateEvents, gateRecord, trace := replayBudgetEditWalk(t, tc, walk)
			holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, gateRecord)
			assertBudgetEditWalk(t, walk, ticks)
			assertWalkEvents(t, walk.owes, walk.forbids, recordedEventReasons(trace), gateEvents)
		})
	}
}

// replayBudgetEditWalk replays one walk with the observer on and returns
// the ticks it read, the count of each event reason the gate recorded, the
// gate record and the trace, which must equal the golden.
func replayBudgetEditWalk(t *testing.T, tc loaded, walk budgetEditWalk) ([]referenceShapeTick, map[string]int, string, string) {
	t.Helper()
	recorder := record.NewFakeRecorder(64)
	gateEvents := map[string]int{}
	var out strings.Builder
	var ticks []referenceShapeTick
	watch := newRatioWatch(tc.scenario)
	observe := func(view replay.TickView) {
		text, pt, fired := describeTickUnderRules(t, view, walk.shape, walk.rules, recorder)
		out.WriteString(text)
		ticks = append(ticks, pt)
		for _, reason := range fired {
			gateEvents[reason]++
		}
		// The ratio watch's readings (N, P and T) join the record: the
		// lane counts their classes as known, and the golden shows a
		// reading that appears or disappears.
		for _, f := range watch.Observe(view) {
			fmt.Fprintf(&out, "tick=%d ratio %s: %s\n", view.Tick, f.Class, f.Detail)
		}
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", walk.name)
	}
	return ticks, gateEvents, out.String(), trace
}

// holdGateRecord writes the gate record to its file under -update, else
// holds it to the file's content.
func holdGateRecord(t *testing.T, path, name, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		return
	}
	recorded, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", path, err)
	}
	if string(recorded) != got {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, path, recorded, got)
	}
}

// assertBudgetEditWalk holds one walk's record to the gate, the end and
// the drift reading.
func assertBudgetEditWalk(t *testing.T, walk budgetEditWalk, ticks []referenceShapeTick) {
	t.Helper()
	opened := 0
	var driftTicks []string
	for i := 1; i < len(ticks); i++ {
		prev, pt := ticks[i-1], ticks[i]
		if pt.runOpen && !prev.runOpen {
			opened++
		}
		assertStartsAdmitted(t, walk, prev, pt)
		if picture, off := driftBetweenBatches(walk, pt); off {
			driftTicks = append(driftTicks, picture)
		}
	}
	assertWalkEnd(t, walk, ticks[len(ticks)-1])
	if opened != 1 {
		t.Errorf("%s: the run opened %d times; the push opens it once and an edit keeps it", walk.name, opened)
	}
	assertDriftNamed(t, walk.name, walk.shape, driftTicks)
}

func init() {
	declareCountedBetweenBatches("TestPrefillDecodeBudgetEditWalks", func() []driftRow {
		rows := make([]driftRow, 0, len(budgetEditWalks))
		for _, walk := range budgetEditWalks {
			rows = append(rows, driftRow{walk: walk.name, knownDrift: walk.shape.knownDrift})
		}
		return rows
	})
}

// assertStartsAdmitted holds every start the scenario staged on tick pt to
// the gate's answers on the previous tick: admitted, in the order the gate
// was asked, with the run open.
func assertStartsAdmitted(t *testing.T, walk budgetEditWalk, prev, pt referenceShapeTick) {
	t.Helper()
	for _, c := range walk.shape.order {
		starts := startsOn(prev, pt, c)
		if starts == 0 {
			continue
		}
		if !prev.runOpen {
			t.Errorf("tick %d: %s started %d Instance(s) before the run was open", pt.tick, c, starts)
			continue
		}
		for k := int32(0); k < starts; k++ {
			v, ok := prev.answer(c, k)
			if !ok {
				t.Errorf("tick %d: %s started %d Instance(s) but the record of tick %d has no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
				continue
			}
			if !v.allowed {
				t.Errorf("tick %d: %s started %d Instance(s), but on tick %d the gate refused the start with %d already taken: gate=%s reason=%q", pt.tick, c, starts, prev.tick, k, v.gate, v.reason)
			}
		}
	}
}

// startsOn counts the Instances of side c that tick pt shows on the target
// or moving toward it which on the previous tick served their old version
// with no move open.
func startsOn(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
	var starts int32
	for index, row := range pt.rows[c] {
		before, existed := prev.rows[c][index]
		if !existed || before.toward || before.promoted || !before.serving {
			continue
		}
		if row.toward || row.promoted {
			starts++
		}
	}
	return starts
}

// driftBetweenBatches reads version 2's picture on a tick between batches
// (the run open, a side still rolling, nothing in flight on either side)
// against the fleet's ratio: the picture, and true when it lies outside
// the group's tolerance.
func driftBetweenBatches(walk budgetEditWalk, pt referenceShapeTick) (string, bool) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if !pt.runOpen || (pt.settled[eng] && pt.settled[dec]) || pt.desired[eng] <= 0 || pt.desired[dec] <= 0 || pt.open(eng) != 0 || pt.open(dec) != 0 {
		return "", false
	}
	num, den := skewPoints(int64(pt.promoted(eng)), int64(pt.desired[eng]), int64(pt.promoted(dec)), int64(pt.desired[dec]))
	if num <= walk.shape.tolerance*den {
		return "", false
	}
	return fmt.Sprintf("tick %d: version 2 runs %d of %d prefill and %d of %d decode (%.1f points)", pt.tick, pt.promoted(eng), pt.desired[eng], pt.promoted(dec), pt.desired[dec], float64(num)/float64(den)), true
}

// assertWalkEnd holds the last tick to the settled end: every Instance of
// both sides on the new version, each replica's current revision promoted,
// the run closed and the group Idle.
func assertWalkEnd(t *testing.T, walk budgetEditWalk, last referenceShapeTick) {
	t.Helper()
	for _, c := range walk.shape.order {
		for index, row := range last.rows[c] {
			if !row.promoted || row.toward {
				t.Errorf("%s: at the end %s Instance %d is not on the new version", walk.name, c, index)
			}
		}
		if !last.settled[c] {
			t.Errorf("%s: at the end the %s replica has not promoted its current revision", walk.name, c)
		}
	}
	if last.runOpen || !last.closed {
		t.Errorf("%s: at the end the run is still open", walk.name)
	}
	if last.phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("%s: at the end the group reads %s, not Idle", walk.name, last.phase)
	}
}

// assertWalkEvents holds the events a walk owes and forbids to what the
// pass recorded in the golden and what the gate recorded when consulted.
func assertWalkEvents(t *testing.T, owes, forbids []string, recorded, gateEvents map[string]int) {
	t.Helper()
	seen := map[string]int{}
	for reason, n := range recorded {
		seen[reason] += n
	}
	for reason, n := range gateEvents {
		seen[reason] += n
	}
	for _, term := range owes {
		reason, count := parseEventTerm(t, term)
		switch n := seen[reason]; {
		case n == 0:
			t.Errorf("no %s event is recorded by the pass or the gate (recorded: %s)", reason, recordedWords(seen))
		case count > 0 && n != count:
			t.Errorf("%s is recorded %d time(s); the reading expects exactly %d", reason, n, count)
		}
	}
	for _, term := range forbids {
		reason, _ := parseEventTerm(t, term)
		if n := seen[reason]; n > 0 {
			t.Errorf("%s is recorded %d time(s) where the reading forbids it", reason, n)
		}
	}
}

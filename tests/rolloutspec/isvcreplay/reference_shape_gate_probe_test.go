package isvcreplay_test

import (
	"context"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// referenceShapeWalk is one whole-service walk of a reference shape
// whose prefill and decode sides roll in one group: the sides with their
// strategy and budget and the group's tolerance.
type referenceShapeWalk struct {
	name  string
	shape referenceShape
}

// referenceShapeWalks are the grouped reference-shape walks the probe
// reads; a family's rows file appends them.
var referenceShapeWalks []referenceShapeWalk

// TestReferenceShapeWalksStartUnderTheGate reads two things off every
// grouped reference-shape walk. Every replacement the walk starts was
// admitted by the coordination gate on the previous tick's picture, in the
// order the gate was asked, with the Instances already taken counted; the
// gate is the batch step or the ratio band of the group, the group budget
// and the member's own, so a start the gate would have refused fails the
// walk. A tick on which a side's target revision moved (a revert, a
// second push) counts no starts: the rows did not start, the target moved
// under them. And the serving band holds between batches: on every tick on
// which each Instance of both sides serves, the prefill and decode pods
// serving stay within the group's tolerance of the ratio of the counts the
// spec asks for, so a scale moves the reference with it. While a batch is
// in flight a drain-first side serves fewer pods than its count by design,
// which the batch step answers for, and the band is not read.
func TestReferenceShapeWalksStartUnderTheGate(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range referenceShapeWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			rec := &referenceShapeRecord{
				t:     t,
				shape: walk.shape,
				band:  plainRatioBandWalk{name: walk.name, members: prefillDecodePair, tolerance: int32(walk.shape.tolerance)},
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: rec.observe})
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
			assertShapeStartsAdmitted(t, walk.shape, rec.ticks, rec.targets)
		})
	}
}

// referenceShapeRecord is what the probe keeps of a walk as it runs: the
// picture of every tick and each side's target revision on it. The serving
// band is read as the ticks pass.
type referenceShapeRecord struct {
	t       *testing.T
	shape   referenceShape
	band    plainRatioBandWalk
	ticks   []referenceShapeTick
	targets []map[v1beta1.ComponentType]string
}

// observe records the tick and reads the serving band when every Instance
// of both sides serves and both sides ask for at least one.
func (r *referenceShapeRecord) observe(view replay.TickView) {
	_, pt := describeReferenceShapeTick(r.t, view, r.shape)
	r.ticks = append(r.ticks, pt)
	r.targets = append(r.targets, targetRevisions(view, r.shape.order))
	if !everyRowServes(pt, r.band.members) {
		return
	}
	desired := desiredCounts(view, r.band.members)
	if desired[v1beta1.EngineComponent] == 0 || desired[v1beta1.DecoderComponent] == 0 {
		return
	}
	checkServingBand(r.t, view.Tick, r.band, desired, servingCountsOf(view, r.band.members))
}

// targetRevisions is each side's target revision on the tick.
func targetRevisions(view replay.TickView, order []v1beta1.ComponentType) map[v1beta1.ComponentType]string {
	target := map[v1beta1.ComponentType]string{}
	for _, c := range order {
		if ir := view.Replicas[c]; ir != nil {
			target[c] = ir.Status.UpdateRevision
		}
	}
	return target
}

// everyRowServes is whether each Instance of the members serves on the tick.
func everyRowServes(pt referenceShapeTick, members []v1beta1.ComponentType) bool {
	for _, c := range members {
		for _, row := range pt.rows[c] {
			if !row.serving {
				return false
			}
		}
	}
	return true
}

// desiredCounts is the count each member's spec asks for on the tick.
func desiredCounts(view replay.TickView, members []v1beta1.ComponentType) map[v1beta1.ComponentType]int32 {
	desired := map[v1beta1.ComponentType]int32{}
	for _, c := range members {
		if ir := view.Replicas[c]; ir != nil && ir.Spec.Replicas != nil {
			desired[c] = *ir.Spec.Replicas
		}
	}
	return desired
}

// assertShapeStartsAdmitted holds every start of the walk to the gate's answer
// on the tick before it: a grouped side starts only while the run is
// open, and the k-th start of a tick was admitted with k already taken.
// An Instance that was not serving when its replacement began is exempt,
// as the gate does not count it; a tick on which the side's target moved
// counts no starts.
func assertShapeStartsAdmitted(t *testing.T, shape referenceShape, ticks []referenceShapeTick, targets []map[v1beta1.ComponentType]string) {
	t.Helper()
	for i := 1; i < len(ticks); i++ {
		pt, prev := ticks[i], ticks[i-1]
		for _, c := range shape.order {
			if targets[i][c] != targets[i-1][c] {
				continue
			}
			if starts := startsOnTick(prev, pt, c); starts > 0 {
				assertStartsAnswered(t, prev, pt, c, starts)
			}
		}
	}
}

// startsOnTick counts the Instances of the side that served on the
// previous tick and began their replacement on this one.
func startsOnTick(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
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

// assertStartsAnswered holds the side's starts on the tick to the previous
// tick's record: the run was open, and the k-th start was admitted with k
// already taken.
func assertStartsAnswered(t *testing.T, prev, pt referenceShapeTick, c v1beta1.ComponentType, starts int32) {
	t.Helper()
	if !prev.runOpen && (c == v1beta1.EngineComponent || c == v1beta1.DecoderComponent) {
		t.Errorf("tick %d: %s started %d Instance(s) before the run was open", pt.tick, c, starts)
		return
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

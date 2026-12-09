package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// nodeFaultSide is one member of a node-fault walk as the gate reads it:
// its update strategy and the budget that strategy paces by.
type nodeFaultSide struct {
	strategy workloadtypes.UpdateStrategyType
	budget   string
}

// nodeFaultServiceWalk is one whole-service walk of a reference shape
// under a node-side loss: the sides the gate paces, the routers kept out
// of the push, whether the group keeps the sides' ratio, and whether a
// canary paces the roll (its steps stage Instances by partition, which
// the coordination gate does not answer for).
type nodeFaultServiceWalk struct {
	name     string
	engine   nodeFaultSide
	decoder  nodeFaultSide
	router   nodeFaultSide
	lockstep bool
	canary   bool
}

// nodeFaultServiceWalks are the walks the probe reads; a family's rows
// file appends them.
var nodeFaultServiceWalks []nodeFaultServiceWalk

func (w nodeFaultServiceWalk) shape() referenceShape {
	shape := referenceShape{sides: map[v1beta1.ComponentType]referenceShapeSide{}}
	for _, m := range []struct {
		c    v1beta1.ComponentType
		side nodeFaultSide
	}{{v1beta1.EngineComponent, w.engine}, {v1beta1.DecoderComponent, w.decoder}, {v1beta1.RouterComponent, w.router}} {
		if m.side.strategy == "" {
			continue
		}
		shape.sides[m.c] = referenceShapeSide{strategy: m.side.strategy, budget: intstr.Parse(m.side.budget)}
		shape.order = append(shape.order, m.c)
	}
	return shape
}

// TestNodeFaultServiceWalksReadTheRatioAndStartUnderTheGate replays each
// walk with two readers on. The lane's own ratio watch reads every tick on
// which both sides are pushed: P, each version's prefill:decode picture
// against the fleet line within the side's allowance, and N under a group
// that keeps the ratio, neither side's new-revision count leading the
// other past the tolerance plus one step, the Instance the loss took
// counted as the watch counts it, never while a canary partition stands,
// as the lane's own watch reads. On a tick with nothing pushed under a
// group that keeps the ratio, the one running version's serving picture
// is read against the same line, so a loss on the settled service and its
// rebuild stay within the band. And on a walk the coordination gate
// paces, every replacement the walk starts was admitted by the gate on
// the previous tick's picture with the starts already taken that tick
// counted, the gate being the group's batch step or ratio band and the
// member's own budget; an Instance that was not serving when its
// replacement began (the one the loss took) is exempt, as the gate does
// not count it.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of nodeFaultServiceWalks, dealt out by position. Every run builds the list
// in the same order, so the n parts together replay every row once.
func TestNodeFaultServiceWalksReadTheRatioAndStartUnderTheGate(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	shard := scenarioShard(t)
	for i, walk := range nodeFaultServiceWalks {
		if !shard.Owns(i) {
			continue
		}
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			r := &nodeFaultReader{t: t, walk: walk, shape: walk.shape(), watch: newRatioWatch(tc.scenario)}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: r.observe})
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
			if walk.decoder.strategy != "" && !walk.canary && r.read == 0 && r.band == 0 {
				t.Fatalf("%s: no tick had both sides pushed and none had neither; the walk drives no ratio reading", walk.name)
			}
			if !walk.canary {
				r.checkStarts()
			}
		})
	}
}

// nodeFaultReader reads one walk's ticks: the ratio on each tick as it
// goes, the starts against the gate once the walk is over.
type nodeFaultReader struct {
	t     *testing.T
	walk  nodeFaultServiceWalk
	shape referenceShape
	watch *ratioWatch
	// read counts the ticks read with both sides pushed, band the ticks
	// read with nothing pushed.
	read, band int
	ticks      []referenceShapeTick
	targets    []map[v1beta1.ComponentType]string
}

func (r *nodeFaultReader) observe(view replay.TickView) {
	_, pt := describeReferenceShapeTick(r.t, view, r.shape)
	r.ticks = append(r.ticks, pt)
	target := map[v1beta1.ComponentType]string{}
	for _, c := range r.shape.order {
		if ir := view.Replicas[c]; ir != nil {
			target[c] = ir.Status.UpdateRevision
		}
	}
	r.targets = append(r.targets, target)
	if tr, ok := r.watch.read(view); ok {
		r.readRatio(view.Tick, tr)
	}
}

// readRatio reads one tick's picture: the running version's serving
// picture when nothing is pushed, P and N when both sides are.
func (r *nodeFaultReader) readRatio(tick int, tr tickReading) {
	for _, finding := range r.ratioFindings(tick, tr) {
		r.t.Error(finding)
	}
}

// ratioFindings is readRatio's reading of one tick, returned as the
// sentences the probe fails with.
func (r *nodeFaultReader) ratioFindings(tick int, tr tickReading) []string {
	eng, dec := tr.sides[pairingSides[0]], tr.sides[pairingSides[1]]
	switch {
	case eng.desired == 0 || dec.desired == 0:
		return nil
	case !eng.pushed && !dec.pushed:
		if !tr.lockstep {
			return nil // a plain group holds no band on the settled service
		}
		r.band++
		over, side, allowance := pastTheLine(eng.serving["old"], dec.serving["old"], tr.sides, tr.tolerance, false)
		if over > float64(allowance)+1e-9 {
			return []string{fmt.Sprintf("tick %d: the running version serves %d prefill beside %d decode, %.1f over the line on the %s side against an allowance of %d", tick, eng.serving["old"], dec.serving["old"], over, side, allowance)}
		}
		return nil
	case !tr.applies:
		// one side pushed, a sequential group or a canary partition
		// standing: the lane's own watch reads nothing here either
		r.watch.reset()
		return nil
	}
	r.read++
	var findings []string
	if r.walk.lockstep && tr.tolerance != nil {
		for _, f := range r.watch.lockstepFindings(tr.sides, *tr.tolerance) {
			findings = append(findings, fmt.Sprintf("tick %d: %s: %s", tick, f.Class, f.Detail))
		}
	}
	for _, f := range r.watch.versionRatio(tick, tr.sides, tr.tolerance) {
		findings = append(findings, fmt.Sprintf("tick %d: %s: %s", tick, f.Class, f.Detail))
	}
	return findings
}

func init() {
	declareHeld(nodeFaultRatioHeld(readingRatioLockstep, invariantLockstep,
		"counts, per tick with both sides pushed under a group that keeps the ratio, each side's Instances started and finished on the new version, against the tolerance plus one step.",
		func(w nodeFaultServiceWalk) bool { return w.lockstep && !w.canary }))
	declareHeld(nodeFaultRatioHeld(readingVersionRatio, invariantVersionRatio,
		"counts, per version and tick with both sides pushed, the prefill and decode Instances started or serving, against the fleet's line and the side's allowance.",
		func(w nodeFaultServiceWalk) bool { return !w.canary }))
}

// nodeFaultRatioHeld is the declaration of one ratio reading of the
// node-fault probe over the rows reads names. A canary row is left out:
// the probe reads nothing while a canary step holds a partition. letter is
// the reading's letter in the ratio watch's finding classes.
func nodeFaultRatioHeld(reading, letter, counts string, reads func(nodeFaultServiceWalk) bool) heldReading {
	walks := func() []nodeFaultServiceWalk {
		var out []nodeFaultServiceWalk
		for _, walk := range nodeFaultServiceWalks {
			if walk.engine.strategy != "" && walk.decoder.strategy != "" && reads(walk) {
				out = append(out, walk)
			}
		}
		return out
	}
	return heldReading{
		Reading: reading, Probe: "TestNodeFaultServiceWalksReadTheRatioAndStartUnderTheGate", By: "readRatio",
		Counts: counts, Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			var out []string
			for _, walk := range walks() {
				out = append(out, walk.name)
			}
			return out
		},
		Refuses: func(t *testing.T) []string {
			for i, walk := range walks() {
				if i == controlWalks {
					break
				}
				if findings := nodeFaultFindingsWithThePrefillSideMoved(t, walk, letter); len(findings) > 0 {
					return findings
				}
			}
			return nil
		},
	}
}

// nodeFaultFindingsWithThePrefillSideMoved replays a row's walk and reads
// every tick with all prefill rows on the new version, and returns the
// findings of the reading whose letter is given.
func nodeFaultFindingsWithThePrefillSideMoved(t *testing.T, walk nodeFaultServiceWalk, letter string) []string {
	t.Helper()
	var findings []string
	r := &nodeFaultReader{t: t, walk: walk, shape: walk.shape(), watch: newRatioWatch(scenarioNamed(t, walk.name).scenario)}
	observeWalk(t, walk.name, func(view replay.TickView) {
		tr, ok := r.watch.read(withEveryRowMoved(view, v1beta1.EngineComponent))
		if !ok {
			return
		}
		for _, finding := range r.ratioFindings(view.Tick, tr) {
			if strings.Contains(finding, ": "+letter+"/") {
				findings = append(findings, finding)
			}
		}
	})
	return findings
}

// checkStarts holds every start of every tick to the gate's answer on the
// tick before, with the starts already taken that tick counted.
func (r *nodeFaultReader) checkStarts() {
	for i := 1; i < len(r.ticks); i++ {
		prev, pt := r.ticks[i-1], r.ticks[i]
		for _, c := range r.shape.order {
			if r.targets[i][c] != r.targets[i-1][c] {
				continue
			}
			starts := startsBetween(prev, pt, c)
			if starts == 0 {
				continue
			}
			if !prev.runOpen && c != v1beta1.RouterComponent {
				r.t.Errorf("tick %d: %s started %d Instance(s) before the run was open", pt.tick, c, starts)
				continue
			}
			r.checkAdmitted(prev, pt, c, starts)
		}
	}
}

func (r *nodeFaultReader) checkAdmitted(prev, pt referenceShapeTick, c v1beta1.ComponentType, starts int32) {
	for k := int32(0); k < starts; k++ {
		v, ok := prev.answer(c, k)
		switch {
		case !ok:
			r.t.Errorf("tick %d: %s started %d Instance(s) but tick %d records no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
		case !v.allowed:
			r.t.Errorf("tick %d: %s started %d Instance(s), but on tick %d the gate refused the start with %d already taken: gate=%s reason=%q", pt.tick, c, starts, prev.tick, k, v.gate, v.reason)
		}
	}
}

// startsBetween counts the Instances of c that were serving and untouched
// on the tick before and moved toward the target on this one.
func startsBetween(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
	var starts int32
	for index, row := range pt.rows[c] {
		before, existed := prev.rows[c][index]
		if existed && before.serving && !before.toward && !before.promoted && (row.toward || row.promoted) {
			starts++
		}
	}
	return starts
}

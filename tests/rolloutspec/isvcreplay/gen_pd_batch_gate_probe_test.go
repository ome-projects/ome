package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// Each walk declares its budgets and which side starts one pass later.
type genPdBatchGateWalk struct {
	name   string
	shape  referenceShape
	behind v1beta1.ComponentType
}

// The gate reads each walk with the budgets the walk declares.
var genPdBatchGateWalks []genPdBatchGateWalk

// Each fresh drain needs a decision from the previous pass. The two sides
// must also finish the rollout within their budgets and permitted ratio.
func TestGenPdBatchWalksStartUnderTheGate(t *testing.T) {
	for _, walk := range genPdBatchGateWalks {
		tc := scenarioNamed(t, walk.name)
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			ticks, gateRecord := replayGenPdBatchWalk(t, tc, walk)
			holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, gateRecord)
			assertGenPdBatchWalkStaged(t, walk, ticks)
		})
	}
}

func init() {
	declareCountedBetweenBatches("TestGenPdBatchWalksStartUnderTheGate", func() []driftRow {
		rows := make([]driftRow, 0, len(genPdBatchGateWalks))
		for _, walk := range genPdBatchGateWalks {
			rows = append(rows, driftRow{walk: walk.name, knownDrift: walk.shape.knownDrift})
		}
		return rows
	})
}

// The observer records the gate answers alongside the unmodified service trace.
func replayGenPdBatchWalk(t *testing.T, tc loaded, walk genPdBatchGateWalk) ([]walkTick, string) {
	t.Helper()
	var out strings.Builder
	var ticks []walkTick
	watch := newRatioWatch(tc.scenario)
	observe := func(view replay.TickView) {
		if len(ticks) == 0 {
			group := pairGroupOf(view, operatorDefaultTolerance(tc.scenario))
			if group.tolerance == nil || int64(*group.tolerance) != walk.shape.tolerance {
				t.Fatalf("%s: the row's tolerance of %d must match the rollout group", walk.name, walk.shape.tolerance)
			}
		}
		text, pt, _ := describeTickUnderRules(t, view, walk.shape, chartRules(), nil)
		out.WriteString(text)
		bt := walkTick{referenceShapeTick: pt, target: map[v1beta1.ComponentType]string{}}
		if view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil {
			bt.runID = view.Service.Status.Rollout.ActiveRun.RunID
		}
		for _, c := range walk.shape.order {
			if ir := view.Replicas[c]; ir != nil {
				bt.target[c] = ir.Status.UpdateRevision
			}
		}
		for _, f := range watch.Observe(view) {
			fmt.Fprintf(&out, "tick=%d ratio %s: %s\n", view.Tick, f.Class, f.Detail)
		}
		checkBatchServingNodes(t, view)
		ticks = append(ticks, bt)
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
	return ticks, out.String()
}

// Read the starts and waits between adjacent passes, then check both sides at the end.
func assertGenPdBatchWalkStaged(t *testing.T, walk genPdBatchGateWalk, ticks []walkTick) {
	t.Helper()
	w := budgetEditWalk{name: walk.name, shape: walk.shape}
	var counts walkCounts
	var driftTicks []string
	for i := 1; i < len(ticks); i++ {
		pt := ticks[i]
		if picture, off := driftBetweenBatches(w, pt.referenceShapeTick); off {
			driftTicks = append(driftTicks, picture)
		}
		for _, c := range walk.shape.order {
			readGenPdBatchSideStarts(t, walk, ticks, i, c, &counts)
		}
	}
	assertWalkEnd(t, w, ticks[len(ticks)-1].referenceShapeTick)
	assertDriftNamed(t, walk.name, walk.shape, driftTicks)
	if counts.admitted == 0 || counts.held == 0 {
		t.Errorf("%s: the scenario drives no admitted start or no hold (admitted %d, held %d)", walk.name, counts.admitted, counts.held)
	}
	t.Logf("%s: starts admitted %d, sides held %d", walk.name, counts.admitted, counts.held)
}

// A side can start each drain that the previous pass admitted. A side that
// waits must have a reason to wait.
func readGenPdBatchSideStarts(t *testing.T, walk genPdBatchGateWalk, ticks []walkTick, i int, c v1beta1.ComponentType, counts *walkCounts) {
	t.Helper()
	prev, pt := ticks[i-1], ticks[i]
	starts := genPdBatchDrains(prev, pt, c)
	if !prev.runOpen || prev.runID != pt.runID || prev.target[c] != pt.target[c] || prev.phase == v1beta1.CoordinationPhasePaused {
		if starts > 0 {
			t.Errorf("tick %d: %s began draining before the gate admitted this rollout and revision on tick %d (drains=%d)", pt.tick, c, prev.tick, starts)
		}
		return
	}
	for k := int32(0); k < starts; k++ {
		a, ok := prev.answer(c, k)
		if !ok {
			t.Errorf("tick %d: %s stages %d start(s) but the record of tick %d has no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
			continue
		}
		if !a.allowed {
			t.Errorf("tick %d: the next tick stages a start of %s (%d already taken) that the gate held under %s: %s", prev.tick, c, k, a.gate, a.reason)
		}
		counts.admitted++
	}
	if starts == 0 && prev.runOpen && leftToStart(prev.referenceShapeTick, pt.referenceShapeTick, c) > 0 {
		a, ok := prev.answer(c, 0)
		if genPdBatchAPassBehind(walk, ticks, i, c) && ok && a.allowed {
			return
		}
		if ok && a.allowed && genPdBatchWaitsAfterRollback(walk, ticks, i, c) {
			return
		}
		if ok && a.allowed {
			t.Errorf("tick %d: the gate admits a start of %s that the next tick does not stage; the walk is short of what the engine does", prev.tick, c)
		}
		counts.held++
	}
}

// A serving Instance starts work when its pod leaves or it first moves toward
// the same target. A replacement already starting can change target during rollback.
func genPdBatchDrains(prev, pt walkTick, c v1beta1.ComponentType) int32 {
	var drains int32
	sameTarget := prev.runID == pt.runID && prev.target[c] == pt.target[c]
	for index, row := range prev.rows[c] {
		if !row.serving {
			continue
		}
		next := pt.rows[c][index]
		started := sameTarget && !row.toward && !row.promoted && (next.toward || next.promoted)
		if started || !next.serving {
			drains++
		}
	}
	return drains
}

// The two controllers can act one pass apart on the same batch and revision.
func genPdBatchAPassBehind(walk genPdBatchGateWalk, ticks []walkTick, i int, c v1beta1.ComponentType) bool {
	if c != walk.behind || i+1 >= len(ticks) {
		return false
	}
	prev, pt, next := ticks[i-1], ticks[i], ticks[i+1]
	if next.runID != pt.runID || next.target[c] != pt.target[c] || startsOn(pt.referenceShapeTick, next.referenceShapeTick, c) == 0 {
		return false
	}
	for _, other := range walk.shape.order {
		if other != c && genPdBatchSideMoves(prev.referenceShapeTick, pt.referenceShapeTick, other) > 0 {
			return true
		}
	}
	return false
}

// On rollback the later controller can observe the original target one pass
// before it starts draining toward that revision.
func genPdBatchWaitsAfterRollback(walk genPdBatchGateWalk, ticks []walkTick, i int, c v1beta1.ComponentType) bool {
	if c != walk.behind || i < 2 || i+1 >= len(ticks) {
		return false
	}
	before, prev, pt, next := ticks[i-2], ticks[i-1], ticks[i], ticks[i+1]
	target := prev.target[c]
	return target != "" && target == ticks[0].target[c] && before.target[c] != target &&
		pt.target[c] == target && next.target[c] == target && next.runID == pt.runID &&
		genPdBatchDrains(pt, next, c) > 0
}

// A pod already starting can switch to the new target without draining another serving pod.
func genPdBatchSideMoves(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
	moves := startsOn(prev, pt, c)
	for index, row := range pt.rows[c] {
		before, existed := prev.rows[c][index]
		if !existed || before.serving || before.toward || before.promoted {
			continue
		}
		if row.toward || row.promoted {
			moves++
		}
	}
	return moves
}

func checkBatchServingNodes(t *testing.T, view replay.TickView) {
	t.Helper()
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if servingPod(pod) && pod.Spec.NodeName == "" {
				t.Fatalf("tick %d: serving pod %s needs an assigned node", view.Tick, pod.Name)
			}
		}
	}
}

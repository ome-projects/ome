package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// This group of 12 prefill and 8 decode Instances pauses after its first new decoder serves.
const pausedRollScenario = "prefill-decode-recreate-twelve-eight-paused-after-the-first-new-decoder"

// pausedRollShape is the shape the probe asks the gates about: both sides
// recreate one Instance at a time per budget slot, the prefill side two per
// pass and the decode side one.
var pausedRollShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod, declared: true, defaults: referenceShapeWalkRules,
	budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1},
	start:   "recreate-start", already: "pods-already-out",
}

// pausedTick is one tick's record with the pause gate's answer per side
// beside the update gate's: while the service is paused the update pass
// asks the pause gate first, and a start opens only when both answer yes.
type pausedTick struct {
	probeTick
	paused bool
	// finishes is the pause gate's answer per side: the side's next start
	// finishes the batch the group had begun.
	finishes map[v1beta1.ComponentType]bool
}

// describePausedTick renders the tick as describeTick does and, while the
// service is paused, adds the pause gate's answer for each side.
func describePausedTick(t *testing.T, view replay.TickView, shape probeShape) (string, pausedTick) {
	t.Helper()
	text, answers := describeTick(t, view, shape)
	pt := pausedTick{probeTick: probeTickOf(view, answers), finishes: map[v1beta1.ComponentType]bool{}}
	pt.paused, _ = constants.RolloutPauseState(view.Service.Annotations)
	if !pt.paused {
		return text, pt
	}
	var b strings.Builder
	b.WriteString(text)
	reads := probeReader(t, view, shape)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		open := coordination.EvaluatePauseGate(context.Background(), reads, view.Service, c, target, shape.defaults)
		pt.finishes[c] = open
		answer := "waits-for-the-unpause"
		if open {
			answer = "finishes-the-open-batch"
		}
		fmt.Fprintf(&b, "tick=%d pause %s next-start %s\n", view.Tick, c, answer)
	}
	return b.String(), pt
}

// Check each staged start against both gates on the preceding pass.
// The two prefill starts belong to the paused batch. Batch 2 waits for the resume.
//
// Cells: coordination/Paused/ratio.batchWait[firstSide]/before
func TestPrefillDecodePausedRollGateProbe(t *testing.T) {
	var tc loaded
	for _, sc := range loadScenarios(t) {
		if sc.name == pausedRollScenario {
			tc = sc
		}
	}
	if tc.scenario == nil {
		t.Fatalf("scenario %s is not in the corpus", pausedRollScenario)
	}
	var out strings.Builder
	var ticks []pausedTick
	observe := func(view replay.TickView) {
		checkRebuildingSide(t, view, stagedStarts(tc.scenario, view.Tick))
		text, pt := describePausedTick(t, view, pausedRollShape)
		out.WriteString(text)
		ticks = append(ticks, pt)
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
		t.Fatalf("the probe changed the trace of %s", pausedRollScenario)
	}
	holdPausedGateRecord(t, filepath.Join("golden", pausedRollScenario+".gates"), out.String())
	assertPausedWalk(t, tc.scenario, ticks)
}

func checkRebuildingSide(t *testing.T, view replay.TickView, starts map[v1beta1.ComponentType]int32) {
	t.Helper()
	for side, rebuilding := range starts {
		ir := view.Replicas[side]
		if ir == nil || ir.Spec.Replicas == nil {
			t.Fatalf("tick %d has no requested size for %s", view.Tick, side)
		}
		if strategy, ok := declaredStrategy(ir); !ok || strategy.Type != v1beta1.UpdateStrategyRecreatePod {
			t.Errorf("tick %d: the %s replica must use RecreatePod", view.Tick, side)
		}
		size := *ir.Spec.Replicas
		pods, serving := len(view.Pods[side]), ir.Status.ServingReplicas
		if pods != int(size) || serving != size-rebuilding {
			t.Errorf("tick %d: %s has %d pods and %d serving, want %d pods and %d serving during the rebuild",
				view.Tick, side, pods, serving, size, size-rebuilding)
		}
	}
}

// holdPausedGateRecord writes the gate record under -update, else holds
// the record to the file.
func holdPausedGateRecord(t *testing.T, gates, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(gates, []byte(got), 0o644); err != nil {
			t.Fatalf("write %s: %v", gates, err)
		}
		return
	}
	recorded, err := os.ReadFile(gates)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", gates, err)
	}
	if string(recorded) != got {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", pausedRollScenario, gates, recorded, got)
	}
}

// pausedWalkTally counts what the walk drove: starts the update gate
// admitted, sides it held, sides the pause gate held and starts the
// pause gate let through.
type pausedWalkTally struct {
	admitted, held, pauseHeld, pauseLet int
}

// Each staged start must pass both gates. A side with work left and nothing in flight needs a reason to wait.
func assertPausedWalk(t *testing.T, sc *replay.Scenario, ticks []pausedTick) {
	t.Helper()
	var tally pausedWalkTally
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		next := stagedStarts(sc, pt.tick+1)
		for _, c := range []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent} {
			if pt.started[c] >= pt.desired[c] {
				continue
			}
			assertStagedStartsAdmitted(t, pt, c, next[c], &tally)
			if next[c] == 0 && pt.open(c) == 0 {
				assertStillSideHeld(t, pt, c, &tally)
			}
		}
	}
	if tally.admitted == 0 || tally.held == 0 || tally.pauseHeld == 0 || tally.pauseLet == 0 {
		t.Fatalf("the scenario must drive admitted starts, holds of the update gate, holds of the pause gate and starts the pause lets through (admitted %d, held %d, pause held %d, pause let through %d)", tally.admitted, tally.held, tally.pauseHeld, tally.pauseLet)
	}
}

// assertStagedStartsAdmitted holds the n starts of c the next tick stages
// to the gates' answers on this one: the update gate admitted each, and
// under the pause the pause gate let it through.
func assertStagedStartsAdmitted(t *testing.T, pt pausedTick, c v1beta1.ComponentType, n int32, tally *pausedWalkTally) {
	t.Helper()
	for k := int32(0); k < n; k++ {
		a, ok := pt.answer(c, k)
		if !ok {
			t.Fatalf("tick %d: the %s side was not asked with %d already taken", pt.tick, c, k)
		}
		if !a.allowed {
			t.Errorf("tick %d: the next tick stages a start of %s (%d already taken) that the update gate held under %s: %s", pt.tick, c, k, a.gate, a.reason)
		}
		if pt.paused && !pt.finishes[c] {
			t.Errorf("tick %d: the next tick stages a start of %s under the pause that the pause gate held", pt.tick, c)
		}
		if pt.paused {
			tally.pauseLet++
		}
		tally.admitted++
	}
}

// assertStillSideHeld holds a side the scenario leaves still, with
// Instances left and nothing open, to a hold of one of the gates.
func assertStillSideHeld(t *testing.T, pt pausedTick, c v1beta1.ComponentType, tally *pausedWalkTally) {
	t.Helper()
	a, ok := pt.answer(c, 0)
	if !ok {
		t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
	}
	switch {
	case pt.paused && !pt.finishes[c]:
		tally.pauseHeld++
	case a.allowed:
		t.Errorf("tick %d: the gates admit a start of %s that the scenario does not stage; the walk is short of what the engine does", pt.tick, c)
	default:
		tally.held++
	}
}

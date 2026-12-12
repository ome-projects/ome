// Rows of the push-back table for walks that restore version 1 at
// different points of a roll, written from the walks' facts.

package isvcreplay_test

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const promotedPrefillRollback = "prefill-decode-two-two-rolling-surge-one-rolled-back-while-held-with-the-engine-promoted"

// Each walk restores version 1 at a different point. When a server already
// runs version 2, a new run brings it back.
var rollbackScenariosGenRollback = []rollbackScenario{
	{"prefill-decode-four-four-ungrouped-recreate-one-rolled-back-at-settling", workloadtypes.UpdateStrategyRecreatePod, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-recreate-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyRecreatePod, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-recreate-one-rolled-back-at-the-first-old-pod-draining", workloadtypes.UpdateStrategyRecreatePod, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-recreate-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyRecreatePod, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-recreate-one-rolled-back-while-held", workloadtypes.UpdateStrategyRecreatePod, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-in-place-one-rolled-back-at-settling", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-in-place-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-in-place-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-in-place-one-rolled-back-while-held", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-rolling-surge-one-rolled-back-at-settling", workloadtypes.UpdateStrategySurgeThenDrain, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-rolling-surge-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategySurgeThenDrain, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-rolling-surge-one-rolled-back-at-the-first-old-pod-draining", workloadtypes.UpdateStrategySurgeThenDrain, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-rolling-surge-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategySurgeThenDrain, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-rolling-surge-one-rolled-back-while-held", workloadtypes.UpdateStrategySurgeThenDrain, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-rolling-recreate-one-rolled-back-at-settling", workloadtypes.UpdateStrategyRecreatePod, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-recreate-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyRecreatePod, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-recreate-one-rolled-back-at-the-first-old-pod-draining", workloadtypes.UpdateStrategyRecreatePod, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-recreate-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyRecreatePod, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-recreate-one-rolled-back-while-held", workloadtypes.UpdateStrategyRecreatePod, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-in-place-one-rolled-back-at-settling", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-in-place-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-in-place-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-rolling-in-place-one-rolled-back-while-held", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"prefill-decode-two-two-rolling-surge-one-rolled-back-at-settling", workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-one-rolled-back-at-the-first-old-pod-draining", workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-one-rolled-back-while-held", workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{promotedPrefillRollback, workloadtypes.UpdateStrategySurgeThenDrain, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-one-rolled-back-at-settling", workloadtypes.UpdateStrategyRecreatePod, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyRecreatePod, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-one-rolled-back-at-the-first-old-pod-draining", workloadtypes.UpdateStrategyRecreatePod, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyRecreatePod, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-one-rolled-back-while-held", workloadtypes.UpdateStrategyRecreatePod, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-in-place-one-rolled-back-at-settling", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-in-place-one-rolled-back-at-the-first-new-pod", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-in-place-one-rolled-back-at-the-last-instance", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-in-place-one-rolled-back-while-held", workloadtypes.UpdateStrategyInPlaceIfPossible, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	rollbackScenarios = append(rollbackScenarios, rollbackScenariosGenRollback...)
}

// The operator restores the templates after seeing the decoder failure beside
// a prefill server that already serves the new version.
func TestDecoderFailureBeforePrefillRollback(t *testing.T) {
	views := operationViews(t, scenarioNamed(t, promotedPrefillRollback).scenario)
	decoder := v1beta1.DecoderComponent
	start := views[0].Replicas[decoder].Status.UpdateRevision
	for i := 1; i < len(views); i++ {
		before := views[i-1]
		if before.Replicas[decoder].Status.UpdateRevision == start || views[i].Replicas[decoder].Status.UpdateRevision != start {
			continue
		}
		checkFailedDecoderBeforeRollback(t, before, start)
		engine := v1beta1.EngineComponent
		target := before.Replicas[engine].Status.UpdateRevision
		row := memberRow(before, memberInstance{engine, 0})
		if row == nil || row.Operation != nil || row.RunningRevision != target || !instanceServesRevision(before.Pods[engine], 0, target) {
			t.Fatal("prefill server 0 must have finished moving to version 2 before the operator restores version 1")
		}
		return
	}
	t.Fatal("the decoder never moved back to its starting version")
}

func checkFailedDecoderBeforeRollback(t *testing.T, view replay.TickView, start string) {
	t.Helper()
	c := v1beta1.DecoderComponent
	ref := memberInstance{c, 0}
	ir := view.Replicas[c]
	replacement := startupPod(t, view, ref, ir.Status.UpdateRevision)
	if len(replacement.Status.ContainerStatuses) != 1 {
		t.Fatal("the new decoder pod must report its runner")
	}
	runner := replacement.Status.ContainerStatuses[0]
	if runner.State.Waiting == nil || runner.State.Waiting.Reason != "CrashLoopBackOff" || runner.RestartCount < 1 ||
		runner.LastTerminationState.Terminated == nil || runner.LastTerminationState.Terminated.ExitCode == 0 || servingPod(replacement) {
		t.Fatalf("the new decoder pod %s must have exited and restarted without serving: %+v", replacement.Name, runner)
	}
	row := memberRow(view, ref)
	if row == nil || row.Phase != v1beta1.OMENativeInstanceReady || row.LastFailure == nil ||
		row.LastFailure.PodName != replacement.Name || !instanceServesRevision(view.Pods[c], 0, start) {
		t.Fatalf("the original decoder must serve while its row names the failed replacement %s", replacement.Name)
	}
	blocks := ir.Status.RetryBlocks
	if len(blocks) != 1 || blocks[0].TargetRevision != ir.Status.UpdateRevision || blocks[0].State != v1beta1.RetryBlockHeld ||
		blocks[0].AttemptsStarted != 1 || blocks[0].Reason != runner.State.Waiting.Reason {
		t.Fatalf("the decoder must hold version 2 after its one failed attempt: %+v", blocks)
	}
}

func TestRestoredDecoderKeepsItsOwnRetryRecord(t *testing.T) {
	views := operationViews(t, scenarioNamed(t, promotedPrefillRollback).scenario)
	c := v1beta1.DecoderComponent
	start := views[0].Replicas[c].Status.UpdateRevision
	for _, view := range views {
		ir := view.Replicas[c]
		for _, b := range ir.Status.RetryBlocks {
			if b.TargetRevision == start {
				t.Fatalf("tick %d charges version 1 with %d failed attempts. Only the version 2 decoder failed.", view.Tick, b.AttemptsStarted)
			}
		}
	}
}

// A prefill that never started version 2 waits while the decoder's first
// version 2 attempt has failed and is held. The decoder's own next start
// still reads as admitted, since its ended attempt settled its own batch.
func TestFreshPrefillWaitsForTheFailedDecoder(t *testing.T) {
	views := operationViews(t, scenarioNamed(t, promotedPrefillRollback).scenario)
	at := slices.IndexFunc(rollbackScenarios, func(sc rollbackScenario) bool { return sc.name == promotedPrefillRollback })
	if at < 0 {
		t.Fatal("the prefill rollback has no budget")
	}
	shape := rollbackShapeOf(rollbackScenarios[at])
	byTick := map[int]replay.TickView{}
	for _, v := range views {
		byTick[v.Tick] = v
	}
	round := func(tick int) rollbackTick {
		t.Helper()
		view, ok := byTick[tick]
		if !ok {
			t.Fatalf("tick %d is not in the walk", tick)
		}
		_, rt := describeRollbackTick(t, view, shape)
		return rt
	}
	early, ok := round(7).answer(v1beta1.EngineComponent, 0)
	if !ok || early.allowed || !strings.Contains(early.reason, "waits for decoder batch 1 to serve (0 of 1 serving)") || strings.Contains(early.reason, "failed") {
		t.Errorf("tick 7: the fresh prefill waits on the open decoder batch with no failure counted, got allowed=%v reason=%q", early.allowed, early.reason)
	}
	held, ok := round(8).answer(v1beta1.EngineComponent, 0)
	if !ok || held.allowed || held.gate != v1beta1.RolloutHoldGateHeld ||
		!strings.Contains(held.reason, "waits for decoder batch 1 to serve (0 of 1 serving, 1 failed)") ||
		!strings.Contains(held.reason, "Deploy a corrected revision") {
		t.Errorf("tick 8: the fresh prefill waits on the failed decoder batch and names the way out, got allowed=%v gate=%s reason=%q", held.allowed, held.gate, held.reason)
	}
	next, ok := round(8).answer(v1beta1.DecoderComponent, 0)
	if !ok || !next.allowed {
		t.Errorf("tick 8: the decoder's own next start stays admitted, got allowed=%v gate=%s reason=%q", next.allowed, next.gate, next.reason)
	}
}

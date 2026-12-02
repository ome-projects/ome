package workload_test

import (
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type failedGangBehindAHeldGate struct {
	name     string
	strategy workloadtypes.UpdateStrategyType
	surge    int32
	unavail  int32
	admit    int
	rolling  []int32
}

// Three gangs serve version 1. Gang 0 loses its pods and exhausts its repair retries before the push.
// Its replacement must serve version 2 while the group's gate holds the healthy gangs on version 1.
func TestReconcile_FailedGangBeforeThePush_RollReplacesItWhileTheGateHoldsEveryStart(t *testing.T) {
	for _, tc := range []failedGangBehindAHeldGate{
		{name: "surge, every start held", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 2},
		{name: "surge, beside one admitted start", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 2, admit: 1, rolling: []int32{1}},
		{name: "surge, one slot", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 1, admit: 1},
		{name: "recreate, every start held", strategy: workloadtypes.UpdateStrategyRecreatePod, unavail: 2},
		{name: "recreate, beside one admitted start", strategy: workloadtypes.UpdateStrategyRecreatePod, unavail: 2, admit: 1, rolling: []int32{1}},
	} {
		t.Run(tc.name, func(t *testing.T) { runFailedGangBehindAHeldGate(t, tc) })
	}
}

func runFailedGangBehindAHeldGate(t *testing.T, tc failedGangBehindAHeldGate) {
	t.Helper()
	const replicas, failed = 3, int32(0)
	h := offTargetCrashHarness(t, true, tc.strategy, tc.surge, tc.unavail, workloadtypes.RestartPolicyRecreateInstance, replicas)
	h.retryPolicy = retryLadder(1, time.Minute)
	parkRepair(t, h, "CrashLoopBackOff", true)
	if !h.run(80, func() bool {
		return parkedRepair(h, failed) && h.retryPolicy.Exhausted(h.instance(failed).Operation.RetryCount)
	}) {
		t.Fatal("gang 0 did not exhaust its repair retries")
	}
	if row := h.instance(failed); row.ServingPodCount != 0 || h.instanceServes(failed) {
		t.Fatalf("gang 0 still serves after its last repair failed: %+v", row)
	}
	h.clearWedge()
	h.events = nil
	gate := &heldGate{admit: tc.admit}
	h.gate = gate.answer
	pushedAt := h.clk.Now()
	h.setTarget(h.revFixed, fixedImage)
	if tc.surge == 1 {
		requireFailedGangWaitsForPlan(t, h, failed)
	}
	h.step()
	row := h.instance(failed)
	if row == nil || row.Operation == nil || row.Operation.Type != workloadtypes.InstanceOperationUpdate {
		t.Fatalf("gang 0 did not start its update when the plan allowed it: row %+v, hold %+v", row, h.lastHold())
	}
	if h.verdict != nil {
		t.Fatalf("the pass reported a hold after starting gang 0: %+v", h.verdict)
	}
	for _, idx := range tc.rolling {
		if peer := h.instance(idx); peer == nil || peer.Phase != workloadtypes.InstancePhaseUpdating {
			t.Fatalf("gang %d did not start beside gang 0: %+v", idx, peer)
		}
	}
	replacement := failed
	if tc.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		if row.Operation.SurgeIndex == nil || *row.Operation.SurgeIndex < replicas {
			t.Fatalf("gang 0 has no replacement at a free index: %+v", row.Operation)
		}
		replacement = *row.Operation.SurgeIndex
	}
	checkPass := func() {
		requireHeldGangsUntouched(t, h, failed, tc.rolling)
		requirePodsAfterTheLossRunTheFix(t, h, pushedAt)
		rollStaysWithinBudget(t, h, tc.strategy, tc.surge, tc.unavail)
	}
	checkPass()
	if tc.surge == 1 {
		release := keepTheOpenSurgeUnready(t, h, failed)
		for range budgetWaitPasses {
			h.step()
			checkPass()
		}
		if gate.admit != 1 {
			t.Fatal("a healthy gang reached the group gate while gang 0 held the only surge slot")
		}
		gate.admit = 0
		release()
	}
	serves := func() bool {
		return (replacement == failed || h.instance(failed) == nil) &&
			h.untouchedOn(replacement, h.revFixed) && h.instanceServes(replacement)
	}
	if !h.runWithInvariant(80, serves, checkPass) {
		h.dumpState("group gate closed")
		t.Fatal("the replacement never served version 2 while the group held the healthy gangs")
	}
	gate.open = true
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		t.Fatal("the three gangs did not finish the rollout after the group gate opened")
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("the repair restarted during the rollout: %v", h.events)
	}
}

func requireFailedGangWaitsForPlan(t *testing.T, h *recoveryHarness, failed int32) {
	t.Helper()
	consults := 0
	h.planGate = unpinnedPlanGate(&consults)
	h.step()
	hold := h.verdict
	if consults == 0 || hold == nil || hold.Gate != workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan) || !parkedRepair(h, failed) {
		t.Fatalf("expected the rollout plan to hold the failed repair: row %+v, hold %+v", h.instance(failed), hold)
	}
	h.planGate = nil
}

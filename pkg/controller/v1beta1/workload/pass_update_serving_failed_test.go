package workload_test

import (
	"testing"

	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReconcile_ServingGangWaitsForTheGroupAfterAZeroCount(t *testing.T) {
	h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, workloadtypes.RestartPolicyNone, 1)
	if err := h.mutateInstance()(h.ctx, 0, func(row *workloadtypes.InstanceStatus) bool {
		row.Phase = workloadtypes.InstancePhaseFailed
		row.ServingPodCount = 0
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if !h.instanceServes(0) {
		t.Fatal("both old pods must be serving when the update arrives")
	}
	h.gate = (&heldGate{}).answer
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	if row := h.instance(0); row.Operation != nil {
		t.Fatalf("OME started %s on an instance whose two pods already serve: %+v", row.Operation.Type, row.Operation)
	}
	if hold := h.lastHold(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRatio {
		t.Fatalf("the serving gang must wait for its group: %+v", hold)
	}
}

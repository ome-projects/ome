package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// canaryWaitEnd is the end a canary step leaves when it stops at its ready
// timeout with the new pod it released still waiting and the cause in
// place: the rows the cause leaves, by index, over the row count the last
// tick holds. Every other row is Ready and serving with no operation open.
type canaryWaitEnd struct {
	name string
	rows int
	left map[int32]faultScaleRow
}

// canaryWaitEnds are the stopped canary steps with their new pod still
// waiting. A pod no node can place keeps the surge open with its wait
// named while the source keeps serving; a gang's replacement stands in a
// row of its own, Creating under the surge, with the wait and the failure
// on it, while the gang it would replace keeps the surge open with no wait. A config key still
// missing after the grace stops the attempt at Failed, naming
// CreateContainerConfigError, with the source still serving; a gang's
// failed replacement is taken down and its row keeps the failure.
var canaryWaitEnds = []canaryWaitEnd{
	{"eight-instances-canary-unplaceable-stays-waiting", 8, map[int32]faultScaleRow{
		7: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, waiting: "Unschedulable", serving: 1, pods: 2, failure: "Unschedulable", targeted: true},
	}},
	{"two-gangs-canary-unplaceable-stays-waiting", 3, map[int32]faultScaleRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, serving: 2, pods: 2, targeted: true},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, waiting: "Unschedulable", serving: 0, pods: 2, failure: "Unschedulable", targeted: true},
	}},
	{"eight-instances-canary-key-missing-stays-waiting", 8, map[int32]faultScaleRow{
		7: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "CreateContainerConfigError", targeted: true},
	}},
	{"two-gangs-canary-key-missing-stays-waiting", 2, map[int32]faultScaleRow{
		1: {phase: types.InstancePhaseReady, serving: 2, pods: 2, failure: "CreateContainerConfigError"},
	}},
}

// TestCanaryStopLeavesTheWaitStanding runs each walk with the observer on
// and reads its last tick: the row count the table names, the rows the
// cause leaves as the table says, every other row Ready and serving with
// no operation open, and no pod under an index without a row or still
// being deleted.
func TestCanaryStopLeavesTheWaitStanding(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range canaryWaitEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkCanaryWaitEnd(t, scenario, tc.rows, tc.left)
		})
	}
}

func checkCanaryWaitEnd(t *testing.T, scenario *replay.Scenario, rows int, left map[int32]faultScaleRow) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	checkRowsLeft(t, last, rows, left)
}

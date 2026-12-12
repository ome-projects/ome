package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// switchStoppedEnd is one switched push that a missing key stops after a
// surge has started beside the stopped step: the rows the key leaves, by
// index. Every other row ends Ready and serving on its own pods, with no
// operation open and no failure recorded.
type switchStoppedEnd struct {
	name string
	rows map[int32]switchStoppedRow
}

// switchStoppedRow is one row the key leaves: its phase, the operation it
// keeps open, the failure it records, the pods it holds and how many of
// them serve. A failed surge of a single pod leaves the replacement
// beside a pod that still serves, and a gang whose surge was given up
// serves on with the failure recorded. So the table counts the pods and
// the serving pods of each row, where the held-end table takes a row the
// cause leaves to serve nothing.
type switchStoppedRow struct {
	phase   types.InstancePhase
	op      types.InstanceOperationType
	failure string
	pods    int32
	serving int32
}

// switchStoppedEnds are the switched pushes held to that end; a family's
// rows file appends its walks from init.
var switchStoppedEnds []switchStoppedEnd

// TestSwitchStoppedEndsAsTheKeyLeavesIt runs each walk with the observer on
// and reads its last tick: the row count is the replica count, every row
// the table names reads as the table says, and every other row is Ready
// and serving with no operation open and no failure recorded.
func TestSwitchStoppedEndsAsTheKeyLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range switchStoppedEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkSwitchStoppedEnd(t, scenario, tc.rows)
		})
	}
}

// checkSwitchStoppedEnd runs one walk and holds the rows of its last tick
// to the table.
func checkSwitchStoppedEnd(t *testing.T, scenario *replay.Scenario, left map[int32]switchStoppedRow) {
	t.Helper()
	var last replay.TickView
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: func(view replay.TickView) { last = view }})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if len(last.Rows) != int(last.Spec.Replicas) {
		t.Fatalf("tick %d: %d rows, want the replica count %d:\n%+v", last.Tick, len(last.Rows), last.Spec.Replicas, last.Rows)
	}
	whole := last.Spec.PodsPerInstance
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		seen[row.Index] = true
		want, listed := left[row.Index]
		if !listed {
			want = switchStoppedRow{phase: types.InstancePhaseReady, pods: whole, serving: whole}
		}
		if got := switchStoppedRowOf(row); got != want {
			t.Errorf("tick %d: row %d reads %+v, want %+v", last.Tick, row.Index, got, want)
		}
	}
	for index := range left {
		if !seen[index] {
			t.Errorf("tick %d: no row at index %d, which the key leaves", last.Tick, index)
		}
	}
}

// switchStoppedRowOf reads a status row as the table writes one.
func switchStoppedRowOf(row types.InstanceStatus) switchStoppedRow {
	got := switchStoppedRow{phase: row.Phase, pods: row.PodCount, serving: row.ServingPodCount}
	if row.Operation != nil {
		got.op = row.Operation.Type
	}
	if row.LastFailure != nil {
		got.failure = row.LastFailure.Reason
	}
	return got
}

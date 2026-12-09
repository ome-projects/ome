package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// faultEditEnd is one runtime edit that a cause keeps from settling: the
// rows the cause leaves, by index, each with its phase, the operation it
// keeps open and the failure its row records. Every other row ends Ready
// and serving with no operation open.
type faultEditEnd struct {
	name string
	rows map[int32]faultEditRow
}

type faultEditRow struct {
	phase   types.InstancePhase
	op      types.InstanceOperationType
	failure string
}

// faultEditEnds are the runtime edits held to the end state the cause
// leaves them in: a config key the broken Instance's pods read and that
// stays away stops the repair's attempt at Failed on the edited revision,
// naming CreateContainerConfigError, while the roll's other starts stay
// held by the surge budget the broken Instance holds, so the healthy
// Instances keep serving the revision they ran.
var faultEditEnds = []faultEditEnd{
	{"four-instances-last-instance-waiting-on-a-missing-config-key-then-a-runtime-edit-while-its-pod-terminates-the-key-still-away", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-last-instance-waiting-on-a-missing-config-key-then-a-runtime-edit-while-its-rebuilt-pod-starts-the-key-still-away", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-last-gang-waiting-on-a-missing-config-key-then-a-runtime-edit-while-its-pod-terminates-the-key-still-away", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-last-gang-waiting-on-a-missing-config-key-then-a-runtime-edit-while-its-rebuilt-pod-starts-the-key-still-away", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
}

// TestFaultEditEndsAsTheCauseLeavesIt runs each edit with the observer on
// and reads its last tick: the row count is the replica count, the rows
// the cause leaves read as the table says with their pods present and
// none serving, and every other row is Ready and serving with no
// operation open.
func TestFaultEditEndsAsTheCauseLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range faultEditEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkFaultEditEnd(t, scenario, tc.rows)
		})
	}
}

func checkFaultEditEnd(t *testing.T, scenario *replay.Scenario, left map[int32]faultEditRow) {
	t.Helper()
	var last replay.TickView
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: func(view replay.TickView) { last = view }})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if len(last.Rows) != int(last.Spec.Replicas) {
		t.Fatalf("tick %d: %d rows, want the replica count %d:\n%+v", last.Tick, len(last.Rows), last.Spec.Replicas, last.Rows)
	}
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		seen[row.Index] = true
		want, listed := left[row.Index]
		if !listed {
			want = faultEditRow{phase: types.InstancePhaseReady}
		}
		checkFaultEditRow(t, last.Tick, row, want, listed, last.Spec.PodsPerInstance)
	}
	for index := range left {
		if !seen[index] {
			t.Errorf("tick %d: no row at index %d, which the cause leaves", last.Tick, index)
		}
	}
	for index, pods := range last.Pods {
		if !seen[index] && len(pods) != 0 {
			t.Errorf("tick %d: index %d has no row and still holds %d pod(s)", last.Tick, index, len(pods))
		}
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				t.Errorf("tick %d: pod %s is still being deleted", last.Tick, pod.Name)
			}
		}
	}
}

// checkFaultEditRow holds one row of the last tick to the state the table
// gives it: its phase, the operation it keeps open, its pods present with
// none serving when the cause leaves it, and the failure it records.
func checkFaultEditRow(t *testing.T, tick int, row types.InstanceStatus, want faultEditRow, left bool, podsPerInstance int32) {
	t.Helper()
	serving := podsPerInstance
	if left {
		serving = 0
	}
	if row.Phase != want.phase {
		t.Errorf("tick %d: row %d reads phase=%s, want %s", tick, row.Index, row.Phase, want.phase)
	}
	switch {
	case want.op == "" && row.Operation != nil:
		t.Errorf("tick %d: row %d keeps %s/%s open, want no operation", tick, row.Index, row.Operation.Type, row.Operation.Step)
	case want.op != "" && (row.Operation == nil || row.Operation.Type != want.op):
		t.Errorf("tick %d: row %d keeps %+v open, want %s", tick, row.Index, row.Operation, want.op)
	}
	if row.PodCount != podsPerInstance || row.ServingPodCount != serving {
		t.Errorf("tick %d: row %d publishes pods=%d serving=%d, want %d and %d", tick, row.Index, row.PodCount, row.ServingPodCount, podsPerInstance, serving)
	}
	switch {
	case want.failure == "" && row.LastFailure != nil:
		t.Errorf("tick %d: row %d records failure %s, want none", tick, row.Index, row.LastFailure.Reason)
	case want.failure != "" && (row.LastFailure == nil || row.LastFailure.Reason != want.failure):
		t.Errorf("tick %d: row %d records failure %+v, want %s", tick, row.Index, row.LastFailure, want.failure)
	}
}

package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// faultScaleRow is the end state of a row a cause leaves short of Ready
// and serving: its phase, the operation it keeps open and the wait that
// operation names, the pods of its set that serve, the pods it holds when
// that is not the full set (none at all, or a broken replacement beside
// the serving pod), the failure its row records and whether it still
// targets a pushed revision.
type faultScaleRow struct {
	phase    types.InstancePhase
	op       types.InstanceOperationType
	waiting  string
	serving  int32
	pods     int32
	noPod    bool
	failure  string
	targeted bool
}

// faultScaleEnd is one scale that a cause keeps from settling: the rows
// the cause leaves, by index. Every other row ends Ready and serving
// with no operation open.
type faultScaleEnd struct {
	name string
	rows map[int32]faultScaleRow
}

// faultScaleEnds are the scales held to the end state the cause leaves
// them in. A pod that lost readiness runs out of rotation under a Ready
// row, since no restart policy rebuilds a running pod. A config key
// still missing stops the repair's attempt and the new Instance's create
// at Failed, each naming CreateContainerConfigError. A taint on every
// node, or a quota with room for no further pod, holds the new
// Instance's create with its wait named and no row Failed.
var faultScaleEnds = []faultScaleEnd{
	{"four-instances-one-broken-by-readiness-lost-policy-none-scaled-up-to-five", map[int32]faultScaleRow{
		0: {phase: types.InstancePhaseReady},
	}},
	{"two-gangs-one-broken-by-readiness-lost-policy-none-scaled-up-to-three", map[int32]faultScaleRow{
		0: {phase: types.InstancePhaseReady},
	}},
	{"four-instances-one-broken-by-config-key-missing-scaled-up-to-five-new-instance-waits-on-the-key", map[int32]faultScaleRow{
		0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		4: {phase: types.InstancePhaseFailed, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-one-broken-by-config-key-missing-scaled-up-to-three-new-instance-waits-on-the-key", map[int32]faultScaleRow{
		0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		2: {phase: types.InstancePhaseFailed, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-scaled-up-to-five-new-pod-unplaceable-to-the-end", map[int32]faultScaleRow{
		4: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, waiting: "Unschedulable", failure: "Unschedulable"},
	}},
	{"two-gangs-scaled-up-to-three-new-pod-unplaceable-to-the-end", map[int32]faultScaleRow{
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, waiting: "Unschedulable", failure: "Unschedulable"},
	}},
	{"four-instances-scaled-up-to-five-under-a-full-quota-to-the-end", map[int32]faultScaleRow{
		4: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, waiting: "QuotaExceeded", noPod: true},
	}},
	{"two-gangs-scaled-up-to-three-under-a-full-quota-to-the-end", map[int32]faultScaleRow{
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, waiting: "QuotaExceeded", noPod: true},
	}},
}

// TestFaultScaleEndsAsTheCauseLeavesIt runs each scale with the observer
// on and reads its last tick: the row count is the new count, the rows
// the cause leaves read as the table says, and every other row is Ready
// and serving with no operation open.
func TestFaultScaleEndsAsTheCauseLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range faultScaleEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkFaultScaleEnd(t, scenario, tc.rows)
		})
	}
}

func checkFaultScaleEnd(t *testing.T, scenario *replay.Scenario, left map[int32]faultScaleRow) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	checkRowsLeft(t, last, int(last.Spec.Replicas), left)
}

// checkRowsLeft holds a last tick to the row count given and to the rows
// a cause leaves: each listed row as the table says, every other row Ready
// and serving with no operation open, and the pods settled.
func checkRowsLeft(t *testing.T, last replay.TickView, rows int, left map[int32]faultScaleRow) {
	t.Helper()
	podsPerInstance := last.Spec.PodsPerInstance
	if len(last.Rows) != rows {
		t.Fatalf("tick %d: %d rows, want %d:\n%+v", last.Tick, len(last.Rows), rows, last.Rows)
	}
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		want, listed := left[row.Index]
		seen[row.Index] = true
		if !listed {
			want = faultScaleRow{phase: types.InstancePhaseReady, serving: podsPerInstance}
		}
		checkFaultScaleRow(t, last.Tick, row, want, podsPerInstance)
	}
	for index := range left {
		if !seen[index] {
			t.Errorf("tick %d: no row at index %d, which the cause leaves", last.Tick, index)
		}
	}
	checkPodsSettled(t, last, seen)
}

// checkPodsSettled holds the last tick's pods to a settled end: no pod
// under an index without a row, and no pod still being deleted.
func checkPodsSettled(t *testing.T, last replay.TickView, rows map[int32]bool) {
	t.Helper()
	for index, pods := range last.Pods {
		if !rows[index] && len(pods) != 0 {
			t.Errorf("tick %d: index %d has no row and still holds %d pod(s)", last.Tick, index, len(pods))
		}
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				t.Errorf("tick %d: pod %s is still being deleted", last.Tick, pod.Name)
			}
		}
	}
}

// checkFaultScaleRow holds one row of the last tick to the state the table
// gives it: its phase, the operation it keeps open and the wait that
// operation names, its pod and serving counts, and the failure it records.
func checkFaultScaleRow(t *testing.T, tick int, row types.InstanceStatus, want faultScaleRow, podsPerInstance int32) {
	t.Helper()
	if row.Phase != want.phase {
		t.Errorf("tick %d: row %d reads phase=%s, want %s", tick, row.Index, row.Phase, want.phase)
	}
	checkRowOperation(t, tick, row, want.op, want.waiting)
	wantPods := podsPerInstance
	switch {
	case want.noPod:
		wantPods = 0
	case want.pods > 0:
		wantPods = want.pods
	}
	if row.PodCount != wantPods || row.ServingPodCount != want.serving {
		t.Errorf("tick %d: row %d publishes pods=%d serving=%d, want %d and %d", tick, row.Index, row.PodCount, row.ServingPodCount, wantPods, want.serving)
	}
	if targeted := row.TargetRevision != ""; targeted != want.targeted {
		t.Errorf("tick %d: row %d targets %q, want a target revision: %v", tick, row.Index, row.TargetRevision, want.targeted)
	}
	switch {
	case want.failure == "" && row.LastFailure != nil:
		t.Errorf("tick %d: row %d records failure %s, want none", tick, row.Index, row.LastFailure.Reason)
	case want.failure != "" && (row.LastFailure == nil || row.LastFailure.Reason != want.failure):
		t.Errorf("tick %d: row %d records failure %+v, want %s", tick, row.Index, row.LastFailure, want.failure)
	}
}

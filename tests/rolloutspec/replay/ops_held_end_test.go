package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// opsHeldRow is the end state of a row that a push onto a revision whose
// pods never serve leaves short of Ready and serving: its phase, the
// operation it keeps open and the wait that operation names, the pods
// standing in its set, how many of them serve, and the failure the row
// records.
type opsHeldRow struct {
	phase    types.InstancePhase
	op       types.InstanceOperationType
	waiting  string
	pods     int32
	serving  int32
	failure  string
	deleting int
}

// opsHeldEnd is one walk of such a push followed by a scale or a
// teardown: the rows standing at the end, and the ones the push leaves
// short of Ready by index. Every other row ends Ready and serving with no
// operation open; a torn-down service ends with no row.
type opsHeldEnd struct {
	name string
	rows int
	left map[int32]opsHeldRow
}

// Each walk records how a failed update leaves the original and newly requested instances.
// An admitted retry can still be waiting for its original pods to disappear.
var opsHeldEnds = []opsHeldEnd{
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-to-one", 1, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-up-to-four", 4, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "ImagePullBackOff"}, 3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 1, serving: 0, failure: "ImagePullBackOff"}}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-to-one", 1, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-up-to-four", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "ImagePullBackOff"}}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-to-one", 1, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-up-to-four", 4, map[int32]opsHeldRow{0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, pods: 1, failure: "ImagePullBackOff", deleting: 1}, 3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 1, serving: 0, failure: "ImagePullBackOff"}}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-to-one", 1, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-up-to-four", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 1, serving: 0, failure: "ImagePullBackOff"}}},
	{"three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-scaled-up-to-four", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "Error"}}},
	{"three-instances-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-scaled-up-to-four", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 1, serving: 0, failure: "Error"}}},
	{"three-instances-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-scaled-up-to-four", 4, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 1, failure: "DeadlineExceeded", deleting: 1}, 3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 1, serving: 0, failure: "CreateContainerConfigError"}}},
	{"three-instances-surge-to-a-pod-that-never-reports-ready-after-the-first-failed-attempt-scaled-down-to-two", 2, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-a-pod-that-never-reports-ready-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-surge-to-a-pod-that-never-reports-ready-after-the-first-failed-attempt-scaled-up-to-four", 4, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "ContainersNotReady"}, 3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 1, serving: 0, failure: "ContainersNotReady"}}},
	{"two-gangs-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-surge-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-down-to-one", 1, map[int32]opsHeldRow{0: {phase: types.InstancePhaseReady, pods: 2, serving: 2, failure: "ImagePullBackOff"}}},
	{"two-gangs-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-surge-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-up-to-three", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseReady, pods: 2, serving: 2, failure: "ImagePullBackOff"}}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-scaled-up-to-three", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, pods: 2, failure: "ImagePullBackOff", deleting: 2}, 2: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 2, serving: 0, failure: "ImagePullBackOff"}}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-scaled-up-to-three", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 2, serving: 0, failure: "ImagePullBackOff"}}},
	{"two-gangs-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-scaled-down-to-one", 1, map[int32]opsHeldRow{0: {phase: types.InstancePhaseReady, pods: 2, serving: 2, failure: "Error"}}},
	{"two-gangs-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-scaled-up-to-three", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseReady, pods: 2, serving: 2, failure: "Error"}}},
	{"two-gangs-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-carrying-a-runner-that-exits-after-ready-held-after-three-failed-attempts-scaled-up-to-three", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 2, serving: 0, failure: "Error"}}},
	{"two-gangs-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"two-gangs-recreate-carrying-a-missing-config-key-after-the-first-failed-attempt-scaled-up-to-three", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, failure: "DeadlineExceeded", deleting: 2}, 2: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "Held", pods: 2, serving: 0, failure: "CreateContainerConfigError"}}},
	{"two-gangs-surge-to-a-pod-that-never-reports-ready-after-the-first-failed-attempt-scaled-down-to-one", 1, map[int32]opsHeldRow{}},
	{"two-gangs-surge-to-a-pod-that-never-reports-ready-after-the-first-failed-attempt-deleted", 0, map[int32]opsHeldRow{}},
	{"three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts", 3, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "Error"}}},
	{"two-gangs-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseReady, pods: 2, serving: 2, failure: "Error"}}},
	{"two-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts", 2, map[int32]opsHeldRow{0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "Error"}}},
}

// The last tick must account for every pod, including those awaiting deletion.
// An instance without a listed failure must finish Ready and serving.
func TestOpsHeldEndsAsTheScheduleLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range opsHeldEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkOpsHeldEnd(t, scenario, tc)
		})
	}
}

func checkOpsHeldEnd(t *testing.T, scenario *replay.Scenario, want opsHeldEnd) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	podsPerInstance := last.Spec.PodsPerInstance
	if len(last.Rows) != want.rows {
		t.Fatalf("tick %d: %d rows, want %d:\n%+v", last.Tick, len(last.Rows), want.rows, last.Rows)
	}
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		seen[row.Index] = true
		exp, listed := want.left[row.Index]
		if !listed {
			exp = opsHeldRow{phase: types.InstancePhaseReady, pods: podsPerInstance, serving: podsPerInstance}
		}
		checkOpsHeldRow(t, last.Tick, row, exp)
		var deleting int
		for _, pod := range last.Pods[row.Index] {
			if pod.DeletionTimestamp != nil {
				deleting++
			}
		}
		if deleting != exp.deleting {
			t.Errorf("tick %d: instance %d has %d pods awaiting deletion, want %d", last.Tick, row.Index, deleting, exp.deleting)
		}
	}
	for index := range want.left {
		if !seen[index] {
			t.Errorf("tick %d: no row at index %d, which the push leaves", last.Tick, index)
		}
	}
	for index, pods := range last.Pods {
		if !seen[index] && len(pods) != 0 {
			t.Errorf("tick %d: index %d has no row and still holds %d pod(s)", last.Tick, index, len(pods))
		}
	}
}

// checkOpsHeldRow holds one row of the last tick to the state the table
// gives it: its phase, the operation it keeps open and the wait that
// operation names, its pod and serving counts, and the failure it records.
func checkOpsHeldRow(t *testing.T, tick int, row types.InstanceStatus, want opsHeldRow) {
	t.Helper()
	if row.Phase != want.phase {
		t.Errorf("tick %d: row %d reads phase=%s, want %s", tick, row.Index, row.Phase, want.phase)
	}
	checkRowOperation(t, tick, row, want.op, want.waiting)
	if row.PodCount != want.pods || row.ServingPodCount != want.serving {
		t.Errorf("tick %d: row %d publishes pods=%d serving=%d, want %d and %d", tick, row.Index, row.PodCount, row.ServingPodCount, want.pods, want.serving)
	}
	switch {
	case want.failure == "" && row.LastFailure != nil:
		t.Errorf("tick %d: row %d records failure %s, want none", tick, row.Index, row.LastFailure.Reason)
	case want.failure != "" && (row.LastFailure == nil || row.LastFailure.Reason != want.failure):
		t.Errorf("tick %d: row %d records failure %+v, want %s", tick, row.Index, row.LastFailure, want.failure)
	}
}

// checkRowOperation holds the operation a row keeps open, and the wait it
// names, to the ones an end table gives it; an empty op wants none open.
func checkRowOperation(t *testing.T, tick int, row types.InstanceStatus, op types.InstanceOperationType, waiting string) {
	t.Helper()
	switch {
	case op == "" && row.Operation != nil:
		t.Errorf("tick %d: row %d keeps %s/%s open, want no operation", tick, row.Index, row.Operation.Type, row.Operation.Step)
	case op != "" && row.Operation == nil:
		t.Errorf("tick %d: row %d keeps no operation open, want %s", tick, row.Index, op)
	case op != "" && (row.Operation.Type != op || row.Operation.Waiting != waiting):
		t.Errorf("tick %d: row %d keeps %s waiting on %q, want %s waiting on %q", tick, row.Index, row.Operation.Type, row.Operation.Waiting, op, waiting)
	}
}

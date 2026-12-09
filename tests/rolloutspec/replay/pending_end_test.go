package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// pendingRow is the end state of a row a standing cause leaves short of
// settled: its phase, the operation it keeps open with the step and the
// wait that operation names, the pods its set holds and the pods of them
// that serve, and the failure its row records.
type pendingRow struct {
	phase   types.InstancePhase
	op      types.InstanceOperationType
	step    string
	waiting string
	pods    int32
	serving int32
	failure string
}

// pendingEnd is one walk a cause keeps from settling: the rows the cause
// leaves, by index. Every other row ends Ready and serving with no
// operation open. A gang surge keeps its replacement's row at an index
// beyond the count until the surge completes.
type pendingEnd struct {
	name string
	rows map[int32]pendingRow
}

// pendingEnds are the walks held to the end a cause that is never removed
// leaves them at. A quota with no room holds the create with its wait
// named and no pod of the set, on a row that never reads Failed. A taint
// on every node, once the placement grace has passed, ends the attempt:
// the row names the scheduler's wait, no retry record is written against
// any revision, and what follows is the engine's: a fresh attempt that
// waits again (a push, a set-back, a runtime edit, a repair under
// RecreateInstanceOnPodRestart), a Failed row that nothing rebuilds (a
// settled service under restart policy None, whose refused pod stands),
// or a Failed surge the edited strategy no longer drives.
var pendingEnds = []pendingEnd{
	{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, step: "CreatePods", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuilt-pod-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseFailed, pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuild-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, step: "CreatePods", waiting: "QuotaExceeded", pods: 1, serving: 0},
	}},
	{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuilt-leader-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseFailed, pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-gang-rebuild-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-pod-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-pod-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-pod-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-surge-one-at-a-time-under-restart-policy-none-the-replacement-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "QuotaExceeded", pods: 1, serving: 1},
	}},
	{"four-instances-surge-one-at-a-time-under-restart-policy-none-the-replacement-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "Unschedulable", pods: 2, serving: 1, failure: "Unschedulable"},
	}},
	{"four-instances-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "QuotaExceeded", pods: 1, serving: 1},
	}},
	{"four-instances-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "Unschedulable", pods: 2, serving: 1, failure: "Unschedulable"},
	}},
	{"two-gangs-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-gang-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-gang-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-one-at-a-time-under-restart-policy-none-the-replacement-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-runtime-edit-surge-one-at-a-time-the-replacement-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "QuotaExceeded", pods: 1, serving: 1},
	}},
	{"four-instances-runtime-edit-surge-one-at-a-time-the-replacement-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "Unschedulable", pods: 2, serving: 1, failure: "Unschedulable"},
	}},
	{"two-gangs-runtime-edit-surge-one-at-a-time-the-replacement-gang-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-runtime-edit-surge-one-at-a-time-the-replacement-gang-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-recreate-one-at-a-time-set-back-while-the-rebuild-is-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-recreate-one-at-a-time-set-back-while-the-rebuilt-pod-is-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-recreate-one-at-a-time-set-back-while-the-gang-rebuild-is-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-recreate-one-at-a-time-set-back-while-the-rebuilt-gang-is-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-is-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "QuotaExceeded", pods: 1, serving: 1},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"four-instances-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-is-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseFailed, pods: 2, serving: 1, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-gang-is-refused-by-the-quota-to-the-end", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "QuotaExceeded", pods: 0, serving: 0},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-gang-is-unplaceable-past-the-placement-grace", map[int32]pendingRow{
		0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
}

// TestPendingCauseLeavesTheWaitAsRecorded runs each walk with the observer
// on and reads its last tick: the rows the cause leaves read as the table
// says, every other row is Ready and serving with no operation open, no
// pod is still being deleted, and no retry record was written.
func TestPendingCauseLeavesTheWaitAsRecorded(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range pendingEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkPendingEnd(t, scenario, tc.rows)
		})
	}
}

// checkPendingEnd runs one walk and holds the view of its last tick to the
// rows the table lists.
func checkPendingEnd(t *testing.T, scenario *replay.Scenario, left map[int32]pendingRow) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	podsPerInstance := last.Spec.PodsPerInstance
	beyond := 0
	for index := range left {
		if index >= last.Spec.Replicas {
			beyond++
		}
	}
	if len(last.Rows) != int(last.Spec.Replicas)+beyond {
		t.Fatalf("tick %d: %d rows, want the replica count %d and %d beyond it:\n%+v", last.Tick, len(last.Rows), last.Spec.Replicas, beyond, last.Rows)
	}
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		want, listed := left[row.Index]
		seen[row.Index] = true
		if !listed {
			want = pendingRow{phase: types.InstancePhaseReady, pods: podsPerInstance, serving: podsPerInstance}
		}
		checkPendingRow(t, last.Tick, row, want)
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
	if len(last.RetryBlocks) != 0 {
		t.Errorf("tick %d: %d retry record(s) written, want none: a wait on the cluster is never counted against a revision", last.Tick, len(last.RetryBlocks))
	}
}

// checkPendingRow holds one row of the last tick to the state the table
// gives it.
func checkPendingRow(t *testing.T, tick int, row types.InstanceStatus, want pendingRow) {
	t.Helper()
	if row.Phase != want.phase {
		t.Errorf("tick %d: row %d reads phase=%s, want %s", tick, row.Index, row.Phase, want.phase)
	}
	switch {
	case want.op == "" && row.Operation != nil:
		t.Errorf("tick %d: row %d keeps %s/%s open, want no operation", tick, row.Index, row.Operation.Type, row.Operation.Step)
	case want.op != "" && row.Operation == nil:
		t.Errorf("tick %d: row %d keeps no operation open, want %s/%s", tick, row.Index, want.op, want.step)
	case want.op != "" && (row.Operation.Type != want.op || string(row.Operation.Step) != want.step || row.Operation.Waiting != want.waiting):
		t.Errorf("tick %d: row %d keeps %s/%s waiting on %q, want %s/%s waiting on %q", tick, row.Index, row.Operation.Type, row.Operation.Step, row.Operation.Waiting, want.op, want.step, want.waiting)
	}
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

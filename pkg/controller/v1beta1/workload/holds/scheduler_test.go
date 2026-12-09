package holds

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const schedulerMessage = "0/3 nodes are available: 3 Insufficient nvidia.com/gpu"

// creatingRow is a single-pod Create attempt — the shape a first rollout
// presents while its pod waits for placement.
func creatingRow(waiting string) types.InstanceStatus {
	return types.InstanceStatus{
		Index:     0,
		Phase:     types.InstancePhaseCreating,
		PodCount:  1,
		Operation: operation("create-0", types.InstanceOperationCreate, "CreatePods", waiting),
	}
}

// TestScheduler_RecordsAndReleasesTheHold: a pod with no placement is
// queued on cluster capacity, so the hold is recorded with the
// scheduler's own message on LastFailure and released the moment the pod
// is placed. The row is never failed here — only the operator's grace
// does that, in the escalation pass.
//
// Cells: instance/Create/CreatePods/pod.unschedulable[source]/before
func TestScheduler_RecordsAndReleasesTheHold(t *testing.T) {
	since := metav1.NewTime(time.Now().Add(-5 * time.Minute))
	pod := fixture.UnschedulablePod("svc-a-engine-0-default-0", schedulerMessage, since.Time)

	t.Run("records the hold with the scheduler's message", func(t *testing.T) {
		store, in := newStore(creatingRow(""))
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{0: {pod}})
		if got := store.waiting(0); got != types.WaitingReasonUnschedulable {
			t.Errorf("waiting = %q, want %q", got, types.WaitingReasonUnschedulable)
		}
		lf := store.lastFailure(0)
		if lf == nil || lf.Message != schedulerMessage || lf.PodName != pod.Name {
			t.Errorf("lastFailure = %+v, want the scheduler's message on the unplaceable pod", lf)
		}
		if lf != nil && !lf.Time.Equal(&since) {
			t.Errorf("lastFailure.Time = %v, want the condition transition %v", lf.Time, since)
		}
	})

	t.Run("released once the pod is placed", func(t *testing.T) {
		store, in := newStore(creatingRow(types.WaitingReasonUnschedulable))
		placed := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: "ns"},
			Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
			}},
		}
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{0: {placed}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want the token released", got)
		}
	})

	t.Run("released once the pod is gone", func(t *testing.T) {
		store, in := newStore(creatingRow(types.WaitingReasonUnschedulable))
		apply(t, in, types.ComponentPlan{}, nil)
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want the token released", got)
		}
	})

	t.Run("edge-triggered across passes", func(t *testing.T) {
		store, in := newStore(creatingRow(""))
		pods := map[int32][]*corev1.Pod{0: {pod}}
		apply(t, in, types.ComponentPlan{}, pods)
		// Re-observe what the pass wrote, the way the next reconcile
		// does, and run twice more against an unchanged cluster.
		store.writes = 0
		apply(t, store.input(), types.ComponentPlan{}, pods)
		apply(t, store.input(), types.ComponentPlan{}, pods)
		if store.writes != 0 {
			t.Errorf("status writes on an unchanged hold = %d, want 0", store.writes)
		}
	})

	t.Run("a teardown row is left to DeleteBatch", func(t *testing.T) {
		row := creatingRow("")
		row.Phase = types.InstancePhaseDeleting
		row.Operation = operation("delete-0", types.InstanceOperationDelete, "Drain", "")
		store, in := newStore(row)
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{0: {pod}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none on a row DeleteBatch owns", got)
		}
	})

	t.Run("another authority keeps the row", func(t *testing.T) {
		store, in := newStore(refused(creatingRow(types.RejectionReasonQuotaExceeded)))
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{0: {pod}})
		if got := store.waiting(0); got != types.RejectionReasonQuotaExceeded {
			t.Errorf("waiting = %q, want the incumbent token kept", got)
		}
	})
}

// TestScheduler_HoldsTheRecreateWhoseReplacementHasNoPlacement: a roll
// that deleted an Instance's pod and cannot place the replacement — the
// room went to a higher-priority pod in between — waits on the scheduler
// exactly like a first create: the Update row reports the token with the
// scheduler's message in the pass that observes the pod.
//
// Cells: instance/Update/Drain/pod.unschedulable[source]/before
func TestScheduler_HoldsTheRecreateWhoseReplacementHasNoPlacement(t *testing.T) {
	since := metav1.NewTime(time.Now().Add(-time.Minute))
	pod := fixture.UnschedulablePod("svc-a-engine-1-default-0", schedulerMessage, since.Time)
	row := types.InstanceStatus{
		Index:           1,
		Phase:           types.InstancePhaseUpdating,
		PodCount:        1,
		RunningRevision: "svc-a-engine-aaaaaaaa",
		Operation:       operation("update-1", types.InstanceOperationUpdate, "Drain", ""),
	}
	store, in := newStore(row)
	apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{1: {pod}})
	if got := store.waiting(1); got != types.WaitingReasonUnschedulable {
		t.Errorf("waiting = %q, want %q on the recreate row", got, types.WaitingReasonUnschedulable)
	}
	lf := store.lastFailure(1)
	if lf == nil || lf.Message != schedulerMessage || lf.PodName != pod.Name {
		t.Errorf("lastFailure = %+v, want the scheduler's message on the unplaceable replacement", lf)
	}
}

func migrationReplacement() types.InstanceStatus {
	source := int32(0)
	return types.InstanceStatus{
		Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating,
		Operation: &types.InstanceOperation{
			ID: "operation-a", Type: types.InstanceOperationMigrate, Step: types.MigrateStepCreateSurge,
			RequestUUID: "move-a", SurgeIndex: &source,
		},
	}
}

func queuedPod() *corev1.Pod {
	return &corev1.Pod{Spec: corev1.PodSpec{
		SchedulingGates: []corev1.PodSchedulingGate{{Name: "example.com/admission"}},
	}}
}

func TestMigrationReplacementReportsSchedulingGateUntilAdmission(t *testing.T) {
	row := migrationReplacement()
	row.Operation.Waiting = types.WaitingReasonUnschedulable
	row.LastFailure = &types.InstanceTermination{Reason: types.WaitingReasonUnschedulable, PodName: "old-pod"}
	source := migrationReplacement()
	source.Index, source.Phase = 0, types.InstancePhaseMigrating
	source.Operation.SurgeIndex = &row.Index
	store, in := newStore(source, row)
	pod := queuedPod()
	pods := map[int32][]*corev1.Pod{1: {pod}}
	apply(t, in, types.ComponentPlan{}, pods)
	if got := store.waiting(1); got != corev1.PodReasonSchedulingGated || store.waiting(0) != "" {
		t.Fatalf("replacement wait = %q, source wait = %q", got, store.waiting(0))
	}
	if got := store.lastFailure(1); got == nil || *got != *row.LastFailure {
		t.Fatalf("replacement failure = %+v, want %+v", got, row.LastFailure)
	}
	in = store.input()
	in.MutateInstance = func(context.Context, int32, func(*types.InstanceStatus) bool) error {
		t.Fatal("an unchanged gate requested a fresh status read")
		return nil
	}
	apply(t, in, types.ComponentPlan{}, pods)
	pod.Spec.SchedulingGates = nil
	apply(t, store.input(), types.ComponentPlan{}, pods)
	if got := store.waiting(1); got != "" {
		t.Errorf("replacement wait after admission = %q", got)
	}
}

func TestMigrationGateYieldsToARefusedMember(t *testing.T) {
	store, in := newStore(migrationReplacement())
	pods := map[int32][]*corev1.Pod{1: {queuedPod()}}
	apply(t, in, types.ComponentPlan{}, pods)
	pods[1] = append(pods[1], fixture.UnschedulablePod("worker", schedulerMessage, time.Now()))
	apply(t, store.input(), types.ComponentPlan{}, pods)
	if got := store.waiting(1); got != types.WaitingReasonUnschedulable {
		t.Errorf("wait with a refused worker = %q, want the scheduler's refusal", got)
	}
}

func TestMigrationGateOnlyReportsTheCurrentReplacement(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*types.InstanceStatus, *corev1.Pod)
	}{
		{"source", func(row *types.InstanceStatus, _ *corev1.Pod) { row.Phase = types.InstancePhaseMigrating }},
		{"failed", func(row *types.InstanceStatus, _ *corev1.Pod) { row.Phase = types.InstancePhaseFailed }},
		{"create", func(row *types.InstanceStatus, _ *corev1.Pod) { row.Operation.Type = types.InstanceOperationCreate }},
		{"deleting pod", func(_ *types.InstanceStatus, pod *corev1.Pod) {
			now := metav1.Now()
			pod.DeletionTimestamp = &now
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row, pod := migrationReplacement(), queuedPod()
			tt.edit(&row, pod)
			store, in := newStore(row)
			apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{1: {pod}})
			if got := store.waiting(1); got != "" {
				t.Errorf("wait = %q, want none", got)
			}
		})
	}
}

func TestMigrationGateSkipsAReusedIndex(t *testing.T) {
	for _, waiting := range []string{"", corev1.PodReasonSchedulingGated} {
		row := migrationReplacement()
		row.Operation.Waiting = waiting
		store, in := newStore(row)
		store.rows[0].Operation.RequestUUID = "move-b"
		pod := queuedPod()
		if waiting != "" {
			pod.Spec.SchedulingGates = nil
		}
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{1: {pod}})
		if got := store.waiting(1); got != waiting {
			t.Errorf("new request wait = %q, want %q", got, waiting)
		}
	}
}

func TestMigrationGateKeepsANewerQuotaRefusal(t *testing.T) {
	for _, queued := range []bool{true, false} {
		replacement, pod := migrationReplacement(), queuedPod()
		if !queued {
			replacement.Operation.Waiting = corev1.PodReasonSchedulingGated
			pod.Spec.SchedulingGates = nil
		}

		store, in := newStore(replacement)
		store.rows[0] = refused(store.rows[0])
		store.rows[0].Operation.Waiting = types.RejectionReasonQuotaExceeded
		apply(t, in, types.ComponentPlan{}, map[int32][]*corev1.Pod{1: {pod}})
		if got := store.waiting(1); got != types.RejectionReasonQuotaExceeded || store.writes != 0 {
			t.Errorf("queued=%t, wait=%q, writes=%d, want QuotaExceeded and 0 writes", queued, got, store.writes)
		}
	}
}

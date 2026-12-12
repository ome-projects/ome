package escalation_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// expireFixture wires a ReconcileInput whose MutateInstance applies the
// callback to the local insts slice (mirroring the per-Instance status
// the adapter would persist) and whose WarnInstanceFailed records the
// last event + a fire count. ObservedState carries its own copy of
// insts (the pre-write observation the escalation pass iterates).
// Returns the input and pointers the test asserts on.
func expireFixture(insts []workloadtypes.InstanceStatus) (workloadtypes.ReconcileInput, *[]workloadtypes.InstanceStatus, *struct {
	idx    int32
	reason string
	count  int
}) {
	store := append([]workloadtypes.InstanceStatus(nil), insts...)
	var event struct {
		idx    int32
		reason string
		count  int
	}
	input := workloadtypes.ReconcileInput{
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range store {
				if store[i].Index == idx {
					mutate(&store[i])
					return nil
				}
			}
			return nil
		},
		WarnInstanceFailed: func(idx int32, _, reason string) {
			event.idx = idx
			event.reason = reason
			event.count++
		},
	}
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	return input, &store, &event
}

// runEscalationPass drives the workload escalation pass with
// pre-bucketed pods, mirroring how Reconcile invokes it at the end of
// the pass pipeline. Instances come from input.ObservedState; the
// stuck-pod grace from input.StuckPodGrace; the disposition config from
// input.Disposition + plan.MigrationMode; desired pod counts from
// plan.Instances.
func runEscalationPass(t *testing.T, deps workloadtypes.Deps, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, byIdx map[int32][]*corev1.Pod) error {
	t.Helper()
	return escalation.EscalateFromEvidenceForTest(context.Background(), deps, input, plan, nil, byIdx)
}

// singleInstancePlan returns a ComponentPlan whose desired pod count for
// instance idx is pods — the count (ComponentPlan.DesiredPodsFor) the pass
// derives disposable-vs-gang routing from.
func singleInstancePlan(idx, pods int32) workloadtypes.ComponentPlan {
	return workloadtypes.ComponentPlan{
		Instances: []workloadtypes.InstancePlan{{Index: idx, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: pods}}}},
	}
}

// TestExpireOperations_ExpiredDeadlineFailsInstance pins the gang-path
// contract: a gang-surge Instance (Update Operation with a SurgeIndex)
// whose Operation.Deadline is in the past flips to Phase=Failed via
// MutateInstance with the Operation PRESERVED (the Failed-with-Operation
// continuation is what routes the dispatcher into the gang abandon
// path), fires WarnInstanceFailed once, and records a DeadlineExceeded
// LastFailure. Single-pod Update / Create expiries take the deadline
// disposition instead — see the disposition tests.
//
// Cells: instance/Update/Surge/timer.operationDeadline/before
func TestExpireOperations_ExpiredDeadlineFailsInstance(t *testing.T) {
	now := time.Now()
	surgeIdx := int32(2)
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseUpdating,
		Operation: &workloadtypes.InstanceOperation{
			Type:       workloadtypes.InstanceOperationUpdate,
			Step:       "Surge",
			SurgeIndex: &surgeIdx,
			Deadline:   metav1.NewTime(now.Add(-1 * time.Minute)),
		},
	}}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := (*store)[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != escalation.DeadlineExceededReason {
		t.Errorf("LastFailure: got %+v want Reason=%s", got.LastFailure, escalation.DeadlineExceededReason)
	}
	// Operation preserved so operators see what was in flight AND the
	// gang abandon path can consume the continuation.
	if got.Operation == nil {
		t.Errorf("Operation should be preserved on the failed gang Instance")
	}
	if event.count != 1 {
		t.Errorf("event count: got %d want 1", event.count)
	}
}

// TestExpireOperations_DeadlineKeepsWorkloadCausedPodEvidence pins the
// evidence contract of the gang deadline stamp: when a blamed (surge
// bucket) pod shows a workload-caused waiting reason at the deadline,
// LastFailure records that pod's reason — the gang abandon charges the
// revision's retry ladder on it once the pods are gone — while pods
// without such a reason leave the bare DeadlineExceeded record.
func TestExpireOperations_DeadlineKeepsWorkloadCausedPodEvidence(t *testing.T) {
	now := time.Now()
	surgeIdx := int32(2)
	gangSurgeSource := func() []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index: 0,
			Phase: workloadtypes.InstancePhaseUpdating,
			Operation: &workloadtypes.InstanceOperation{
				Type:       workloadtypes.InstanceOperationUpdate,
				Step:       "Surge",
				SurgeIndex: &surgeIdx,
				Deadline:   metav1.NewTime(now.Add(-1 * time.Minute)),
			},
		}}
	}
	waiting := func(name, reason string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
			}}},
		}
	}

	t.Run("workload-caused surge pod outranks the timeout", func(t *testing.T) {
		input, store, event := expireFixture(gangSurgeSource())
		byIdx := map[int32][]*corev1.Pod{surgeIdx: {
			waiting("engine-2-leader-0", "ContainerCreating"),
			waiting("engine-2-worker-0", "ImagePullBackOff"),
		}}
		if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, byIdx); err != nil {
			t.Fatalf("escalation pass: %v", err)
		}
		got := (*store)[0]
		if got.Phase != workloadtypes.InstancePhaseFailed || got.Operation == nil {
			t.Fatalf("got (phase=%q, op=%+v) want (Failed, Operation preserved)", got.Phase, got.Operation)
		}
		if got.LastFailure == nil || got.LastFailure.Reason != "ImagePullBackOff" || got.LastFailure.PodName != "engine-2-worker-0" {
			t.Errorf("LastFailure: got %+v want Reason=ImagePullBackOff PodName=engine-2-worker-0", got.LastFailure)
		}
		if event.count != 1 {
			t.Errorf("event count: got %d want 1", event.count)
		}
	})

	t.Run("pods without a workload-caused reason keep DeadlineExceeded", func(t *testing.T) {
		input, store, _ := expireFixture(gangSurgeSource())
		byIdx := map[int32][]*corev1.Pod{surgeIdx: {
			waiting("engine-2-leader-0", "ContainerCreating"),
			waiting("engine-2-worker-0", "CrashLoopBackOff"),
		}}
		if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, byIdx); err != nil {
			t.Fatalf("escalation pass: %v", err)
		}
		got := (*store)[0]
		if got.LastFailure == nil || got.LastFailure.Reason != escalation.DeadlineExceededReason {
			t.Errorf("LastFailure: got %+v want Reason=%s", got.LastFailure, escalation.DeadlineExceededReason)
		}
	})
}

// TestExpireOperations_NotYetExpiredUntouched pins the negative case: a
// transient-phase Instance whose Deadline is still in the future is left
// alone (no Phase change, no event).
func TestExpireOperations_NotYetExpiredUntouched(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseUpdating,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationUpdate,
			Step:     "Surge",
			Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
		},
	}}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if (*store)[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (untouched)", (*store)[0].Phase)
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0 (not yet expired)", event.count)
	}
}

// TestExpireOperations_ZeroDeadlineNeverExpires pins that an unset
// (zero) Deadline is treated as "never expires" so an Instance whose
// per-op writer didn't stamp a deadline can't accidentally trip.
func TestExpireOperations_ZeroDeadlineNeverExpires(t *testing.T) {
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type: workloadtypes.InstanceOperationCreate,
			Step: "Create",
			// Deadline left as the metav1.Time zero value.
		},
	}}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if (*store)[0].Phase != workloadtypes.InstancePhaseCreating {
		t.Errorf("Phase: got %q want Creating (zero deadline never expires)", (*store)[0].Phase)
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0", event.count)
	}
}

// TestExpireOperations_AlreadyFailedNoOp pins idempotency: an already-
// Failed Instance must not re-fire the event even with an expired
// deadline still in front of it.
func TestExpireOperations_AlreadyFailedNoOp(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseFailed,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationUpdate,
			Deadline: metav1.NewTime(now.Add(-1 * time.Minute)),
		},
	}}
	mutated := false
	input := workloadtypes.ReconcileInput{
		MutateInstance: func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
			mutated = true
			return nil
		},
		WarnInstanceFailed: func(_ int32, _, _ string) {
			t.Errorf("WarnInstanceFailed must not fire on an already-Failed Instance")
		},
	}
	input.ObservedState.InstanceStatuses = insts

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if mutated {
		t.Errorf("MutateInstance must not be called for an already-Failed Instance")
	}
}

// TestExpireOperations_TerminalPhaseUntouched pins that Instances in
// terminal / non-recovery phases (Ready, Deleting) are skipped even with
// an expired deadline — the timeout only bounds in-flight transient ops.
func TestExpireOperations_TerminalPhaseUntouched(t *testing.T) {
	now := time.Now()
	expired := metav1.NewTime(now.Add(-1 * time.Minute))
	for _, phase := range []workloadtypes.InstancePhase{workloadtypes.InstancePhaseReady, workloadtypes.InstancePhaseDeleting} {
		insts := []workloadtypes.InstanceStatus{{
			Index:     0,
			Phase:     phase,
			Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationDelete, Deadline: expired},
		}}
		input, store, event := expireFixture(insts)
		if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
			t.Fatalf("escalation pass (%s): %v", phase, err)
		}
		if (*store)[0].Phase != phase {
			t.Errorf("phase %s: got %q want untouched", phase, (*store)[0].Phase)
		}
		if event.count != 0 {
			t.Errorf("phase %s: event count got %d want 0", phase, event.count)
		}
	}
}

// TestExpireOperations_MigratePairSkipped pins the migration-authority
// contract: instances carrying a Migrate Operation — the source
// (Phase=Migrating) AND the surge (Phase=Creating) — are skipped
// entirely even with an expired Operation.Deadline. Their fate belongs
// to the owner's status.migrations record, consumed by the dispatcher's
// migration-expiry pass; stamping the pair Failed here would mark a
// healthy serving source Failed while the record keeps driving the
// migration.
func TestExpireOperations_MigratePairSkipped(t *testing.T) {
	now := time.Now()
	expired := metav1.NewTime(now.Add(-1 * time.Minute))
	surgeIdx := int32(1)
	sourceIdx := int32(0)
	insts := []workloadtypes.InstanceStatus{
		{
			Index: 0,
			Phase: workloadtypes.InstancePhaseMigrating,
			Operation: &workloadtypes.InstanceOperation{
				Type:        workloadtypes.InstanceOperationMigrate,
				Step:        "CreateSurge",
				RequestUUID: "mig-1",
				SurgeIndex:  &surgeIdx,
				Deadline:    expired,
			},
		},
		{
			Index: 1,
			Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				Type:        workloadtypes.InstanceOperationMigrate,
				Step:        "CreateSurge",
				RequestUUID: "mig-1",
				SurgeIndex:  &sourceIdx,
				Deadline:    expired,
			},
		},
	}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if got := (*store)[0]; got.Phase != workloadtypes.InstancePhaseMigrating || got.Operation == nil {
		t.Errorf("migration source must be untouched; got phase=%q op=%+v", got.Phase, got.Operation)
	}
	if got := (*store)[1]; got.Phase != workloadtypes.InstancePhaseCreating || got.Operation == nil {
		t.Errorf("migration surge must be untouched; got phase=%q op=%+v", got.Phase, got.Operation)
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0 (Migrate pairs are entry-owned)", event.count)
	}
}

// TestExpireOperations_DeleteOperationSkipped pins Delete's ownership of
// terminal handling even when a stale observation carries a transient phase.
// DeleteBatch, rather than generic deadline escalation, decides when that
// durable operation is complete.
func TestExpireOperations_DeleteOperationSkipped(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseRestarting,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationDelete,
			Step:     "Drain",
			Deadline: metav1.NewTime(now.Add(-time.Minute)),
		},
	}}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := (*store)[0]
	if got.Phase != workloadtypes.InstancePhaseRestarting || got.Operation == nil || got.Operation.Type != workloadtypes.InstanceOperationDelete {
		t.Errorf("Delete operation must be untouched; got phase=%q op=%+v", got.Phase, got.Operation)
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0", event.count)
	}
}

// TestExpireOperations_NoOperationUntouched pins that an Instance with no
// in-flight Operation is skipped (nothing to time out).
func TestExpireOperations_NoOperationUntouched(t *testing.T) {
	insts := []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseUpdating}}
	input, store, event := expireFixture(insts)
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if (*store)[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (no operation)", (*store)[0].Phase)
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0", event.count)
	}
}

// Cells: instance/Update/Surge/spec.pauseTrue/before, instance/Update/Surge/spec.unpause/before
func TestReconcileGatedDeadlines_PausedHoldParksAndRearms(t *testing.T) {
	now := time.Now()
	held := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseUpdating,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationUpdate,
			Step:     workloadtypes.UpdateStepSurge,
			Waiting:  workloadtypes.WaitingReasonPaused,
			Deadline: metav1.NewTime(now.Add(3 * time.Minute)),
		},
	}}
	input, store, _ := expireFixture(held)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, held, nil, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines (held): %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Errorf("held deadline: got %v, want zero while admission holds the instance", (*store)[0].Operation.Deadline)
	}

	released := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseUpdating,
		Operation: &workloadtypes.InstanceOperation{
			Type: workloadtypes.InstanceOperationUpdate,
			Step: workloadtypes.UpdateStepSurge,
		},
	}}
	input, store, _ = expireFixture(released)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, released, nil, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines (released): %v", err)
	}
	d := (*store)[0].Operation.Deadline
	if d.IsZero() || !d.Time.After(now.Add(25*time.Minute)) {
		t.Errorf("released Deadline %v: want a full window from the unpause", d)
	}
}

// TestReconcileGatedDeadlines_ParksGatedInstance: while an Instance's pods
// are admission-gated, its Operation.Deadline is parked (zeroed → "never
// expires") so the gated wait cannot count against InstanceReadyTimeout.
// The Instance is NOT failed — it is queued, not stuck.
func TestReconcileGatedDeadlines_ParksGatedInstance(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationCreate,
			Deadline: metav1.NewTime(now.Add(-1 * time.Minute)), // already past
		},
	}}
	input, store, _ := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{0: true}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Errorf("gated Deadline: got %v want zero (parked)", (*store)[0].Operation.Deadline)
	}
	if (*store)[0].Phase != workloadtypes.InstancePhaseCreating {
		t.Errorf("Phase: got %q want Creating (paused, not failed)", (*store)[0].Phase)
	}
}

// TestReconcileGatedDeadlines_RestartsOnUngate: once the pods clear the
// gate, a parked (zero) Deadline is (re)started as now+timeout — i.e. the
// timeout is measured from admission, not from operation start.
func TestReconcileGatedDeadlines_RestartsOnUngate(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type: workloadtypes.InstanceOperationCreate,
			// Deadline zero: parked while previously gated.
		},
	}}
	input, store, _ := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	d := (*store)[0].Operation.Deadline
	if d.IsZero() {
		t.Fatalf("ungated Deadline: got zero want ~now+timeout")
	}
	if !d.Time.After(now.Add(25 * time.Minute)) {
		t.Errorf("restarted Deadline %v should be ~now+30m (measured from admission)", d.Time)
	}
}

// TestReconcileGatedDeadlines_UngatedNormalUntouched: an un-gated Instance
// with a live (non-zero) Deadline is left exactly as the per-op writer
// stamped it.
func TestReconcileGatedDeadlines_UngatedNormalUntouched(t *testing.T) {
	now := time.Now()
	orig := metav1.NewTime(now.Add(20 * time.Minute))
	insts := []workloadtypes.InstanceStatus{{
		Index:     0,
		Phase:     workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationCreate, Deadline: orig},
	}}
	input, store, _ := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.Equal(&orig) {
		t.Errorf("un-gated normal Deadline changed: got %v want %v (untouched)", (*store)[0].Operation.Deadline, orig)
	}
}

// TestReconcileGatedDeadlines_NonTransientUntouched: only transient ops
// (Creating/Updating/Restarting/Migrating) are subject to the clock; a
// Ready Instance is never touched even if its pods report gated.
func TestReconcileGatedDeadlines_NonTransientUntouched(t *testing.T) {
	now := time.Now()
	orig := metav1.NewTime(now.Add(5 * time.Minute))
	insts := []workloadtypes.InstanceStatus{{
		Index:     0,
		Phase:     workloadtypes.InstancePhaseReady,
		Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationCreate, Deadline: orig},
	}}
	input, store, _ := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{0: true}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.Equal(&orig) {
		t.Errorf("non-transient Deadline changed: got %v want untouched", (*store)[0].Operation.Deadline)
	}
}

// TestGatedInstance_NotFailedByDeadlineBackstop: a gated Instance long past
// its original deadline must survive the deadline backstop — pause (parks
// the clock) then expire (sees the parked zero, skips). Without the pause
// step the backstop would fail it.
func TestGatedInstance_NotFailedByDeadlineBackstop(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationCreate,
			Deadline: metav1.NewTime(now.Add(-1 * time.Hour)), // long past
		},
	}}
	input, store, event := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{0: true}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	// Rebuild the observation from the parked store, mirroring the fresh
	// status read the next reconcile's escalation pass consumes.
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), (*store)...)
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if (*store)[0].Phase == workloadtypes.InstancePhaseFailed {
		t.Errorf("gated Instance was failed by the deadline backstop; want alive (clock paused while gated)")
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0 (gated Instance must not be failed)", event.count)
	}
}

// TestReconcileGatedDeadlines_ParksQuotaBlockedInstance: a create the
// apiserver refused for lack of quota leaves no pod to carry a scheduling
// gate, so the wait is recorded on the Operation instead. The deadline
// parks on exactly the same terms — the instance is queued behind
// capacity, not stuck — and re-arms from the moment the block clears.
func TestReconcileGatedDeadlines_ParksQuotaBlockedInstance(t *testing.T) {
	now := time.Now()
	original := metav1.NewTime(now.Add(10 * time.Minute))
	refusedAt := metav1.NewTime(now)
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:              workloadtypes.InstanceOperationCreate,
			Deadline:          original,
			Waiting:           workloadtypes.RejectionReasonQuotaExceeded,
			CapacityRefusedAt: &refusedAt,
		},
	}}
	input, store, _ := expireFixture(insts)

	// No pod is gated — the Operation's waiting reason is the only signal.
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Fatalf("quota-blocked Deadline: got %v want zero (parked)", (*store)[0].Operation.Deadline)
	}
	if (*store)[0].Phase != workloadtypes.InstancePhaseCreating {
		t.Errorf("Phase: got %q want Creating (waiting on capacity, not failed)", (*store)[0].Phase)
	}

	// The block clears (a create succeeded, so the create path retired
	// the recorded refusal): the clock restarts from that moment, not
	// from the operation's original start.
	(*store)[0].Operation.Waiting = ""
	(*store)[0].Operation.CapacityRefusedAt = nil
	cleared := append([]workloadtypes.InstanceStatus(nil), (*store)...)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, cleared, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines after unblock: %v", err)
	}
	d := (*store)[0].Operation.Deadline
	if d.IsZero() || !d.Time.After(original.Time) {
		t.Errorf("re-armed Deadline: got %v want a fresh now+timeout (later than the original %v)", d, original)
	}
}

// TestReconcileGatedDeadlines_QuotaTokenAloneParks: the token is written
// from the record one pass after the refusal and outlives it by one pass
// once a create lands. Either carrier parks, so a row still reporting
// QuotaExceeded is not re-armed on the pass the record was retired.
func TestReconcileGatedDeadlines_QuotaTokenAloneParks(t *testing.T) {
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:    workloadtypes.InstanceOperationCreate,
			Waiting: workloadtypes.RejectionReasonQuotaExceeded,
		},
	}}
	input, store, _ := expireFixture(insts)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Errorf("Deadline: got %v want still parked while the row reports the wait", (*store)[0].Operation.Deadline)
	}
}

// TestReconcileGatedDeadlines_QuotaBlockedStaysParkedWhileBlocked: parking
// is edge-triggered, so a still-blocked instance is not rewritten every
// pass — a workload queued behind quota for hours must not churn status.
func TestReconcileGatedDeadlines_QuotaBlockedStaysParkedWhileBlocked(t *testing.T) {
	refusedAt := metav1.NewTime(time.Now())
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:              workloadtypes.InstanceOperationCreate,
			Waiting:           workloadtypes.RejectionReasonQuotaExceeded,
			CapacityRefusedAt: &refusedAt,
		},
	}}
	input, store, _ := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Errorf("already-parked Deadline: got %v want still zero (no re-arm while blocked)", (*store)[0].Operation.Deadline)
	}
}

// TestQuotaBlockedInstance_NotFailedByDeadlineBackstop is the
// capacity-blocked twin of TestGatedInstance_NotFailedByDeadlineBackstop:
// an instance whose creates admission refused for lack of quota is queued
// behind capacity, not stuck. Its deadline predates the park, so the
// escalation pass must skip it on the same terms it skips an
// admission-gated one — otherwise the BROAD path fails it in the window
// before (or after) the park lands.
func TestQuotaBlockedInstance_NotFailedByDeadlineBackstop(t *testing.T) {
	refusedAt := metav1.NewTime(time.Now())
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:              workloadtypes.InstanceOperationCreate,
			Deadline:          metav1.NewTime(now.Add(-1 * time.Hour)), // stamped before the block
			Waiting:           workloadtypes.RejectionReasonQuotaExceeded,
			CapacityRefusedAt: &refusedAt,
		},
	}}
	input, store, event := expireFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if (*store)[0].Phase == workloadtypes.InstancePhaseFailed {
		t.Errorf("quota-blocked Instance was failed by the deadline backstop; want alive (waiting on capacity)")
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0 (a capacity wait must not be reported as a failure)", event.count)
	}
}

// TestProvisioningHeldInstance_ParksAndSurvivesTheBackstop: a row whose
// pod is withheld until a provisioner readies its capacity has nothing
// wrong with it. Its clock parks while the row reports the wait, re-arms
// from the moment the wait ends, and the backstop skips a deadline
// stamped before the park landed.
func TestProvisioningHeldInstance_ParksAndSurvivesTheBackstop(t *testing.T) {
	now := time.Now()
	held := func(deadline metav1.Time) []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index: 0,
			Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				Type:     workloadtypes.InstanceOperationCreate,
				Deadline: deadline,
				Waiting:  workloadtypes.WaitingReasonCapacityProvisioning,
			},
		}}
	}

	t.Run("parks while held and re-arms on release", func(t *testing.T) {
		original := metav1.NewTime(now.Add(10 * time.Minute))
		insts := held(original)
		input, store, _ := expireFixture(insts)
		if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
			t.Fatalf("ReconcileGatedDeadlines: %v", err)
		}
		if !(*store)[0].Operation.Deadline.IsZero() {
			t.Fatalf("provisioning-held Deadline: got %v want zero (parked)", (*store)[0].Operation.Deadline)
		}

		(*store)[0].Operation.Waiting = ""
		released := append([]workloadtypes.InstanceStatus(nil), (*store)...)
		if err := escalation.ReconcileGatedDeadlines(context.Background(), input, released, map[int32]bool{}, 30*time.Minute); err != nil {
			t.Fatalf("ReconcileGatedDeadlines after release: %v", err)
		}
		d := (*store)[0].Operation.Deadline
		if d.IsZero() || !d.Time.After(original.Time) {
			t.Errorf("re-armed Deadline: got %v want a fresh now+timeout (later than the original %v)", d, original)
		}
	})

	t.Run("not failed by the backstop", func(t *testing.T) {
		insts := held(metav1.NewTime(now.Add(-1 * time.Hour)))
		input, store, event := expireFixture(insts)
		if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), nil); err != nil {
			t.Fatalf("escalation pass: %v", err)
		}
		if (*store)[0].Phase == workloadtypes.InstancePhaseFailed {
			t.Error("a provisioning-held Instance was failed by the deadline backstop; want alive")
		}
		if event.count != 0 {
			t.Errorf("event count: got %d want 0 (a capacity wait must not be reported as a failure)", event.count)
		}
	})
}

// TestGangSurgeSource_HeldWhileItsSurgeWaitsOnQuota is the reader side of
// the gang-surge wait. A gang surge creates its replacement pods under
// the SURGE index, so that row is where the quota token lands — but the
// governing operation and the deadline it is judged by live on the
// SOURCE. Both readers must follow Operation.SurgeIndex, exactly as they
// already follow it for an admission-gated surge bucket: otherwise the
// source's clock keeps running through a wait its own replacement is
// stuck in, and the backstop fails a rollout that is merely queued.
func TestGangSurgeSource_HeldWhileItsSurgeWaitsOnQuota(t *testing.T) {
	refusedAt := metav1.NewTime(time.Now())
	now := time.Now()
	surgeIndex := int32(2)
	insts := []workloadtypes.InstanceStatus{
		{
			Index: 0,
			Phase: workloadtypes.InstancePhaseUpdating,
			Operation: &workloadtypes.InstanceOperation{
				Type:       workloadtypes.InstanceOperationUpdate,
				Deadline:   metav1.NewTime(now.Add(-1 * time.Hour)), // stamped before the block
				SurgeIndex: &surgeIndex,
			},
		},
		{
			Index: surgeIndex,
			Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				Type:              workloadtypes.InstanceOperationUpdate,
				Waiting:           workloadtypes.RejectionReasonQuotaExceeded,
				CapacityRefusedAt: &refusedAt,
			},
		},
	}
	input, store, event := expireFixture(insts)

	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, insts, map[int32]bool{}, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if !(*store)[0].Operation.Deadline.IsZero() {
		t.Errorf("source deadline: got %v want parked while its surge waits on quota", (*store)[0].Operation.Deadline)
	}

	// Escalation must skip the source too, covering the window before the
	// park lands (or after a restart re-reads a pre-park deadline).
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 2), nil); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if (*store)[0].Phase == workloadtypes.InstancePhaseFailed {
		t.Errorf("source was failed by the deadline backstop; want alive (its surge is queued behind capacity)")
	}
	if event.count != 0 {
		t.Errorf("event count: got %d want 0", event.count)
	}
}

// A parked attempt holds no clock: its deadline stays parked whether or
// not another authority holds the row, so the pass that re-arms released
// deadlines leaves it alone.
//
// Cells: instance/Update/Parked/timer.operationDeadline/before
func TestReconcileGatedDeadlines_ParkedAttemptKeepsItsDeadlineParked(t *testing.T) {
	parked := []workloadtypes.InstanceStatus{{
		Index: 0,
		Phase: workloadtypes.InstancePhaseUpdating,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepParked,
			TargetRevision: "own-engine-newhash",
			Waiting:        string(workloadtypes.RolloutHoldGateRetryBlock),
		},
	}}
	input, store, _ := expireFixture(parked)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, parked, nil, 30*time.Minute); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if d := (*store)[0].Operation.Deadline; !d.IsZero() {
		t.Errorf("Deadline: got %v want parked (zero) for an attempt its ladder paces", d)
	}
}

// migrationClockFixture wires a ReconcileInput whose MutateMigration applies
// the callback to a local copy of the move records, as the adapter's status
// writer does, and counts the writes that landed. The clock is the input's.
type migrationClockFixture struct {
	input  workloadtypes.ReconcileInput
	store  []workloadtypes.MigrationRecord
	writes int
	clk    *clocktesting.FakeClock
}

func newMigrationClockFixture(now time.Time, records ...workloadtypes.MigrationRecord) *migrationClockFixture {
	f := &migrationClockFixture{store: append([]workloadtypes.MigrationRecord(nil), records...), clk: clocktesting.NewFakeClock(now)}
	f.input = workloadtypes.ReconcileInput{
		Clock: f.clk,
		MutateMigration: func(_ context.Context, uuid string, mutate func(*workloadtypes.MigrationRecord) bool) error {
			for i := range f.store {
				if f.store[i].RequestUUID != uuid {
					continue
				}
				fresh := f.store[i]
				if mutate(&fresh) {
					f.store[i] = fresh
					f.writes++
				}
				return nil
			}
			return nil
		},
	}
	return f
}

// reconcile runs the pause step over the records as the adapter last
// persisted them.
func (f *migrationClockFixture) reconcile(t *testing.T, paused bool, timeout time.Duration) {
	t.Helper()
	f.input.ObservedState.Migrations = append([]workloadtypes.MigrationRecord(nil), f.store...)
	if err := escalation.ReconcilePausedMigrationDeadlines(context.Background(), f.input, paused, timeout); err != nil {
		t.Fatalf("ReconcilePausedMigrationDeadlines(paused=%t): %v", paused, err)
	}
}

func (f *migrationClockFixture) record(t *testing.T, uuid string) workloadtypes.MigrationRecord {
	t.Helper()
	for _, rec := range f.store {
		if rec.RequestUUID == uuid {
			return rec
		}
	}
	t.Fatalf("no record %s", uuid)
	return workloadtypes.MigrationRecord{}
}

// A pause clears the deadline of every open move record, as it clears the
// deadlines of the move's two rows, and the first pass without the pause
// gives each of them a full window measured from that pass. A closed
// record and a relocation record are not touched, a paused pass that finds
// the clocks already cleared writes nothing, and a record that no pause
// held keeps the deadline the accept pass gave it.
//
// Cells: instance/Migrate/CreateSurge/spec.pauseTrue/before, instance/Migrate/CreateSurge/spec.unpause/before, instance/Migrate/SurgeTarget/spec.pauseTrue/before, instance/Migrate/SurgeTarget/spec.unpause/before
func TestReconcilePausedMigrationDeadlines_PauseClearsTheRecordsClockAndTheUnpauseStartsItAgain(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const window = 30 * time.Minute
	surge := int32(3)
	f := newMigrationClockFixture(now,
		workloadtypes.MigrationRecord{RequestUUID: "allocated-move", Trigger: workloadtypes.MigrationTriggerManual, Phase: workloadtypes.MigrationPhaseSurgePending, SourceInstance: 2, SurgeInstance: &surge, StartedAt: metav1.NewTime(now.Add(-10 * time.Second)), Deadline: metav1.NewTime(now.Add(window - 10*time.Second))},
		workloadtypes.MigrationRecord{RequestUUID: "fresh-request", Trigger: workloadtypes.MigrationTriggerManual, Phase: workloadtypes.MigrationPhaseAccepted, SourceInstance: 1, StartedAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(window))},
		workloadtypes.MigrationRecord{RequestUUID: "closed-move", Trigger: workloadtypes.MigrationTriggerManual, Phase: workloadtypes.MigrationPhaseCompleted, SourceInstance: 0, Deadline: metav1.NewTime(now.Add(-time.Hour))},
		workloadtypes.MigrationRecord{RequestUUID: "relocation", Trigger: workloadtypes.MigrationTriggerAuto, Phase: workloadtypes.MigrationPhaseRelocated, SourceInstance: 0, Deadline: metav1.NewTime(now.Add(window))},
	)

	// The pause lands: the two open records lose their deadlines.
	f.reconcile(t, true, window)
	for _, uuid := range []string{"allocated-move", "fresh-request"} {
		if d := f.record(t, uuid).Deadline; !d.IsZero() {
			t.Errorf("%s under the pause: deadline = %v, want none", uuid, d)
		}
	}
	if d := f.record(t, "closed-move").Deadline; d.IsZero() {
		t.Errorf("a closed record's deadline was cleared")
	}
	if d := f.record(t, "relocation").Deadline; d.IsZero() {
		t.Errorf("a relocation record's deadline was cleared")
	}
	if f.writes != 2 {
		t.Fatalf("the pause wrote %d record(s), want the 2 open ones", f.writes)
	}

	// Thirty-one minutes under the pause: nothing is written again.
	f.clk.Step(window + time.Minute)
	f.reconcile(t, true, window)
	if f.writes != 2 {
		t.Fatalf("a later paused pass wrote %d more record(s), want none", f.writes-2)
	}

	// The pause clears: both records get a full window from this pass.
	f.reconcile(t, false, window)
	want := f.clk.Now().Add(window)
	for _, uuid := range []string{"allocated-move", "fresh-request"} {
		if d := f.record(t, uuid).Deadline; !d.Time.Equal(want) {
			t.Errorf("%s after the pause: deadline = %v, want %v, a full window from the pass the pause clears", uuid, d.Time, want)
		}
	}
	if f.writes != 4 {
		t.Fatalf("the unpause wrote %d record(s) in all, want 4", f.writes)
	}

	// A later pass leaves the running clocks alone.
	f.clk.Step(time.Minute)
	f.reconcile(t, false, window)
	if f.writes != 4 {
		t.Fatalf("a pass with no pause wrote %d more record(s), want none", f.writes-4)
	}
	if d := f.record(t, "allocated-move").Deadline; !d.Time.Equal(want) {
		t.Errorf("a running clock was moved by a pass with no pause: %v, want %v", d.Time, want)
	}
}

// With no readiness window configured there is no clock to start again:
// the pause clears the deadline and it stays cleared after the pause,
// which reads as never expiring, as a row's zero deadline does.
func TestReconcilePausedMigrationDeadlines_NoWindowLeavesAClearedClockStanding(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	f := newMigrationClockFixture(now,
		workloadtypes.MigrationRecord{RequestUUID: "move", Trigger: workloadtypes.MigrationTriggerManual, Phase: workloadtypes.MigrationPhaseSurgePending, StartedAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(time.Hour))},
	)
	f.reconcile(t, true, 0)
	if d := f.record(t, "move").Deadline; !d.IsZero() {
		t.Fatalf("under the pause: deadline = %v, want none", d)
	}
	f.reconcile(t, false, 0)
	if d := f.record(t, "move").Deadline; !d.IsZero() {
		t.Fatalf("after the pause with no window configured: deadline = %v, want none", d)
	}
	if f.writes != 1 {
		t.Fatalf("writes = %d, want 1 (the clearing)", f.writes)
	}
}

type gatedDeadlineWrite struct {
	index    int32
	deadline metav1.Time
}

// gatedLockFixture runs ReconcileGatedDeadlines over rows with a fixed
// clock and records every deadline write in order. failOn makes the
// write for that row fail with the mapped error.
type gatedLockFixture struct {
	input  workloadtypes.ReconcileInput
	store  []workloadtypes.InstanceStatus
	writes []gatedDeadlineWrite
	failOn map[int32]error
}

func newGatedLockFixture(now time.Time, rows []workloadtypes.InstanceStatus, failOn map[int32]error) *gatedLockFixture {
	fixture := &gatedLockFixture{failOn: failOn}
	fixture.store = copyDeadlineRows(rows)
	fixture.input = workloadtypes.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateInstance: func(_ context.Context, index int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			if err, ok := fixture.failOn[index]; ok {
				return err
			}
			for i := range fixture.store {
				if fixture.store[i].Index != index {
					continue
				}
				if mutate(&fixture.store[i]) {
					fixture.writes = append(fixture.writes, gatedDeadlineWrite{index: index, deadline: fixture.store[i].Operation.Deadline})
				}
				return nil
			}
			return nil
		},
	}
	return fixture
}

// Each writer gets its own operation so changing a deadline leaves the example and its observation intact.
func copyDeadlineRows(rows []workloadtypes.InstanceStatus) []workloadtypes.InstanceStatus {
	copied := append([]workloadtypes.InstanceStatus(nil), rows...)
	for position, row := range rows {
		if row.Operation != nil {
			operation := *row.Operation
			copied[position].Operation = &operation
		}
	}
	return copied
}

// The shared clocks and deadlines the lock tables build on.
var (
	lockNow          = time.Unix(0, 0).UTC()
	lockWindow       = 30 * time.Minute
	lockStopped      = metav1.Time{}
	lockExpired      = metav1.NewTime(lockNow.Add(-time.Hour))
	lockRunning      = metav1.NewTime(lockNow.Add(20 * time.Minute))
	lockStarted      = metav1.NewTime(lockNow.Add(lockWindow))
	lockLiveHour     = metav1.NewTime(lockNow.Add(time.Hour))
	lockRefusedAt    = metav1.NewTime(lockNow.Add(-time.Minute))
	lockWriteRefused = errors.New("write refused")
)

const refusedHeldDeadline = "park deadline for held instance 0: write refused"

func lockOperation(waiting string, deadline metav1.Time, surge *int32, refused *metav1.Time) *workloadtypes.InstanceOperation {
	return &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationCreate, Waiting: waiting, Deadline: deadline, SurgeIndex: surge, CapacityRefusedAt: refused}
}

func lockRow(index int32, phase workloadtypes.InstancePhase, operation *workloadtypes.InstanceOperation) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{Index: index, Phase: phase, Operation: operation}
}

func lockRecord(request string, trigger workloadtypes.MigrationTrigger, phase workloadtypes.MigrationPhase, deadline metav1.Time) workloadtypes.MigrationRecord {
	return workloadtypes.MigrationRecord{RequestUUID: request, Trigger: trigger, Phase: phase, SourceInstance: 2, Deadline: deadline}
}

func lockSurgeIndex(value int32) *int32 {
	return &value
}

func lockClosedFresh(record workloadtypes.MigrationRecord) workloadtypes.MigrationRecord {
	record.Phase = workloadtypes.MigrationPhaseCompleted
	return record
}

func lockStoppedFresh(record workloadtypes.MigrationRecord) workloadtypes.MigrationRecord {
	record.Deadline = metav1.Time{}
	return record
}

func lockStartedFresh(record workloadtypes.MigrationRecord) workloadtypes.MigrationRecord {
	record.Deadline = lockLiveHour
	return record
}

// Advancing after each read makes two clock readings give different deadlines.
type deadlinePassClock struct {
	*clocktesting.FakeClock
	reads int
}

func (clock *deadlinePassClock) Now() time.Time {
	current := clock.FakeClock.Now()
	clock.reads++
	clock.Step(time.Second)
	return current
}

func TestReconcileGatedDeadlines_RestartsUseOneTime(t *testing.T) {
	rows := []workloadtypes.InstanceStatus{
		lockRow(7, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil)),
		lockRow(2, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil)),
	}
	fixture := newGatedLockFixture(lockNow, rows, nil)
	clock := &deadlinePassClock{FakeClock: clocktesting.NewFakeClock(lockNow)}
	fixture.input.Clock = clock
	if err := escalation.ReconcileGatedDeadlines(context.Background(), fixture.input, rows, nil, lockWindow); err != nil {
		t.Fatal(err)
	}
	if clock.reads != 1 {
		t.Errorf("read the clock %d times for two instances, want once", clock.reads)
	}
	checkGatedLockWrites(t, []gatedDeadlineWrite{{index: 7, deadline: lockStarted}, {index: 2, deadline: lockStarted}}, fixture.writes)
}

func TestReconcilePausedMigrationDeadlines_RestartsUseOneTime(t *testing.T) {
	records := []workloadtypes.MigrationRecord{
		lockRecord("second", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseAccepted, lockStopped),
		lockRecord("first", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockStopped),
	}
	fixture := newMigrationLockFixture(lockNow, records)
	clock := &deadlinePassClock{FakeClock: clocktesting.NewFakeClock(lockNow)}
	fixture.input.Clock = clock
	if err := escalation.ReconcilePausedMigrationDeadlines(context.Background(), fixture.input, false, lockWindow); err != nil {
		t.Fatal(err)
	}
	if clock.reads != 1 {
		t.Errorf("read the clock %d times for two moves, want once", clock.reads)
	}
	expected := map[string]metav1.Time{"first": lockStarted, "second": lockStarted}
	checkMigrationLockDeadlines(t, expected, fixture.store, "stored")
	checkMigrationLockDeadlines(t, expected, fixture.input.ObservedState.Migrations, "observed")
}

type gatedLockCase struct {
	name            string
	rows            []workloadtypes.InstanceStatus
	gated           map[int32]bool
	timeout         time.Duration
	failOn          map[int32]error
	wantError       string
	want            map[int32]metav1.Time
	wantNoOperation bool
	wantWrites      []gatedDeadlineWrite
}

var gatedLockCases = []gatedLockCase{
	{
		name:            "a row with no operation is left alone while gated",
		rows:            []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, nil)},
		gated:           map[int32]bool{0: true},
		timeout:         lockWindow,
		wantNoOperation: true,
	},
	{
		name:    "a Ready row keeps its deadline while gated",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseReady, lockOperation("", lockRunning, nil, nil))},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockRunning},
	},
	{
		name:    "a Failed row keeps its deadline while gated",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseFailed, lockOperation("", lockExpired, nil, nil))},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:    "a Deleting row keeps its deadline while gated",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseDeleting, lockOperation("", lockExpired, nil, nil))},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:    "a Pending row keeps its deadline while gated",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhasePending, lockOperation("", lockRunning, nil, nil))},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockRunning},
	},
	{
		name: "an update attempt the escalation pass stopped keeps a live deadline while gated",
		rows: []workloadtypes.InstanceStatus{{
			Index: 0,
			Phase: workloadtypes.InstancePhaseUpdating,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepParked,
				TargetRevision: "own-engine-newhash",
				Waiting:        string(workloadtypes.RolloutHoldGateRetryBlock),
				Deadline:       lockRunning,
			},
		}},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockRunning},
	},
	{
		name:    "a gate-held row with a stopped clock is not written again",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:   map[int32]bool{0: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockStopped},
	},
	{
		name:    "a released row with a stopped clock and no window keeps it stopped",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:   map[int32]bool{},
		timeout: 0,
		want:    map[int32]metav1.Time{0: lockStopped},
	},
	{
		name:    "a released row with a stopped clock and a negative window keeps it stopped",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:   map[int32]bool{},
		timeout: -time.Second,
		want:    map[int32]metav1.Time{0: lockStopped},
	},
	{
		// No write is attempted, so a failing writer is never
		// asked and the pass reports no error.
		name:    "a released row with a stopped clock and no window reports no error when writes fail",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:   map[int32]bool{},
		timeout: 0,
		failOn:  map[int32]error{0: lockWriteRefused},
		want:    map[int32]metav1.Time{0: lockStopped},
	},
	{
		name:       "an admission-unavailable wait stops the clock",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation(workloadtypes.RejectionReasonAdmissionUnavailable, lockExpired, nil, nil))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStopped},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStopped}},
	},
	{
		name:       "a node-unknown wait stops the clock",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation(workloadtypes.WaitingReasonNodeUnknown, lockExpired, nil, nil))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStopped},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStopped}},
	},
	{
		name:       "a recorded quota refusal without its token stops the clock",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, &lockRefusedAt))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStopped},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStopped}},
	},
	{
		name:       "a pod-group wait on the row itself stops the clock",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation(workloadtypes.WaitingReasonPodGroupTerminating, lockExpired, nil, nil))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStopped},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStopped}},
	},
	{
		name: "a gate entry for another row does not hold this row",
		rows: []workloadtypes.InstanceStatus{
			lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, nil)),
			lockRow(1, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil)),
		},
		gated:      map[int32]bool{7: true},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockExpired, 1: lockStarted},
		wantWrites: []gatedDeadlineWrite{{index: 1, deadline: lockStarted}},
	},
	{
		name:       "a gate entry set to false does not hold the row",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:      map[int32]bool{0: false},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStarted},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStarted}},
	},
	{
		name:    "a surge index with no row leaves a live deadline running",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseUpdating, lockOperation("", lockExpired, lockSurgeIndex(9), nil))},
		gated:   map[int32]bool{},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:       "a surge index with no row starts a stopped clock again",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseUpdating, lockOperation("", lockStopped, lockSurgeIndex(9), nil))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStarted},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStarted}},
	},
	{
		name: "a surge row with no wait leaves the source deadline running",
		rows: []workloadtypes.InstanceStatus{
			{Index: 0, Phase: workloadtypes.InstancePhaseUpdating, Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, SurgeIndex: lockSurgeIndex(1), Deadline: lockExpired}},
			lockRow(1, workloadtypes.InstancePhaseCreating, lockOperation("", lockRunning, nil, nil)),
		},
		gated:   map[int32]bool{},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired, 1: lockRunning},
	},
	{
		name: "a surge row with no operation starts the source clock again",
		rows: []workloadtypes.InstanceStatus{
			{Index: 0, Phase: workloadtypes.InstancePhaseUpdating, Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, SurgeIndex: lockSurgeIndex(1), Deadline: lockStopped}},
			lockRow(1, workloadtypes.InstancePhaseCreating, nil),
		},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStarted},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStarted}},
	},
	{
		name:       "a restart measures the window from the pass that clears the hold",
		rows:       []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:      map[int32]bool{},
		timeout:    lockWindow,
		want:       map[int32]metav1.Time{0: lockStarted},
		wantWrites: []gatedDeadlineWrite{{index: 0, deadline: lockStarted}},
	},
	{
		name:    "a wait the engine itself must answer keeps the clock running",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseUpdating, lockOperation(workloadtypes.WaitingReasonSourceUnrouted, lockExpired, nil, nil))},
		gated:   map[int32]bool{},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:    "a wait on a retired replacement keeps the clock running",
		rows:    []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseUpdating, lockOperation(workloadtypes.WaitingReasonRetiredReplacementTerminating, lockExpired, nil, nil))},
		gated:   map[int32]bool{},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:      "a refused write while held names the instance",
		rows:      []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, nil))},
		gated:     map[int32]bool{0: true},
		timeout:   lockWindow,
		failOn:    map[int32]error{0: lockWriteRefused},
		wantError: refusedHeldDeadline,
		want:      map[int32]metav1.Time{0: lockExpired},
	},
	{
		name:      "a refused write after the release names the instance",
		rows:      []workloadtypes.InstanceStatus{lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil))},
		gated:     map[int32]bool{},
		timeout:   lockWindow,
		failOn:    map[int32]error{0: lockWriteRefused},
		wantError: "restart deadline for released instance 0: write refused",
		want:      map[int32]metav1.Time{0: lockStopped},
	},
	{
		name: "a refused write stops the pass at that row",
		rows: []workloadtypes.InstanceStatus{
			lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, nil)),
			lockRow(1, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, nil)),
		},
		gated:     map[int32]bool{0: true, 1: true},
		timeout:   lockWindow,
		failOn:    map[int32]error{0: lockWriteRefused},
		wantError: refusedHeldDeadline,
		want:      map[int32]metav1.Time{0: lockExpired, 1: lockExpired},
	},
	{
		name: "one pass stops, starts and leaves each clock in row order",
		rows: []workloadtypes.InstanceStatus{
			lockRow(0, workloadtypes.InstancePhaseCreating, lockOperation("", lockExpired, nil, nil)),
			lockRow(1, workloadtypes.InstancePhaseCreating, lockOperation("", lockStopped, nil, nil)),
			lockRow(2, workloadtypes.InstancePhaseCreating, lockOperation("", lockRunning, nil, nil)),
			lockRow(3, workloadtypes.InstancePhaseReady, lockOperation("", lockRunning, nil, nil)),
		},
		gated:   map[int32]bool{0: true, 3: true},
		timeout: lockWindow,
		want:    map[int32]metav1.Time{0: lockStopped, 1: lockStarted, 2: lockRunning, 3: lockRunning},
		wantWrites: []gatedDeadlineWrite{
			{index: 0, deadline: lockStopped},
			{index: 1, deadline: lockStarted},
		},
	},
}

func runGatedLockCase(t *testing.T, now time.Time, testCase gatedLockCase, writeRefused error) {
	t.Helper()
	observed := copyDeadlineRows(testCase.rows)
	fixture := newGatedLockFixture(now, testCase.rows, testCase.failOn)
	err := escalation.ReconcileGatedDeadlines(context.Background(), fixture.input, observed, testCase.gated, testCase.timeout)
	checkGatedLockError(t, testCase, err, writeRefused)
	if difference := cmp.Diff(testCase.rows, observed); difference != "" {
		t.Errorf("deadline pass changed the observed instances (-before +after)\n%s", difference)
	}
	checkGatedLockDeadlines(t, testCase.want, fixture.store)
	if testCase.wantNoOperation && (len(fixture.store) != 1 || fixture.store[0].Operation != nil) {
		t.Errorf("the row must still carry no operation: %+v", fixture.store)
	}
	checkGatedLockWrites(t, testCase.wantWrites, fixture.writes)
}

func checkGatedLockError(t *testing.T, testCase gatedLockCase, err error, writeRefused error) {
	t.Helper()
	if testCase.wantError == "" {
		if err != nil {
			t.Fatalf("unexpected deadline error: %v", err)
		}
		return
	}
	if err == nil || err.Error() != testCase.wantError || !errors.Is(err, writeRefused) {
		t.Fatalf("error = %v, want %q wrapping the refused write", err, testCase.wantError)
	}
}

func checkGatedLockDeadlines(t *testing.T, want map[int32]metav1.Time, store []workloadtypes.InstanceStatus) {
	t.Helper()
	for index, wantDeadline := range want {
		var got metav1.Time
		found := false
		for i := range store {
			if store[i].Index == index && store[i].Operation != nil {
				got, found = store[i].Operation.Deadline, true
			}
		}
		if !found {
			t.Fatalf("row %d: the stored row carries no operation", index)
		}
		if !got.Equal(&wantDeadline) {
			t.Errorf("row %d deadline: got %v want %v", index, got, wantDeadline)
		}
	}
}

func checkGatedLockWrites(t *testing.T, want, got []gatedDeadlineWrite) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("writes: got %v want %v", got, want)
	}
	for i := range want {
		if got[i].index != want[i].index || !got[i].deadline.Equal(&want[i].deadline) {
			t.Errorf("write %d: got %+v want %+v", i, got[i], want[i])
		}
	}
}

func TestReconcileGatedDeadlines_LockRules(t *testing.T) {
	for _, testCase := range gatedLockCases {
		t.Run(testCase.name, func(t *testing.T) {
			runGatedLockCase(t, lockNow, testCase, lockWriteRefused)
		})
	}
}

func TestReconcileGatedDeadlines_WritesOnceDuringEachWait(t *testing.T) {
	for _, wait := range []struct {
		name    string
		reason  string
		gate    bool
		refusal *metav1.Time
		onSurge bool
	}{
		{name: "admission gate", gate: true},
		{name: "quota refusal time", refusal: &lockRefusedAt},
		{name: "quota", reason: workloadtypes.RejectionReasonQuotaExceeded},
		{name: "admission unavailable", reason: workloadtypes.RejectionReasonAdmissionUnavailable},
		{name: "unschedulable", reason: workloadtypes.WaitingReasonUnschedulable},
		{name: "pod group", reason: workloadtypes.WaitingReasonPodGroupTerminating},
		{name: "unknown node", reason: workloadtypes.WaitingReasonNodeUnknown},
		{name: "capacity provisioning", reason: workloadtypes.WaitingReasonCapacityProvisioning},
		{name: "pause", reason: workloadtypes.WaitingReasonPaused},
		{name: "replacement waiting for quota", onSurge: true},
	} {
		t.Run(wait.name, func(t *testing.T) {
			rows := []workloadtypes.InstanceStatus{lockRow(2, workloadtypes.InstancePhaseCreating,
				lockOperation(wait.reason, lockRunning, nil, wait.refusal))}
			if wait.onSurge {
				rows[0].Phase = workloadtypes.InstancePhaseUpdating
				rows[0].Operation.Type = workloadtypes.InstanceOperationUpdate
				rows[0].Operation.Step = workloadtypes.UpdateStepSurge
				rows[0].Operation.SurgeIndex = lockSurgeIndex(4)
				rows = append(rows, lockRow(4, workloadtypes.InstancePhaseCreating,
					lockOperation(workloadtypes.RejectionReasonQuotaExceeded, lockStopped, nil, nil)))
			}
			checkHeldDeadlineOnTwoPasses(t, rows, map[int32]bool{2: wait.gate})
		})
	}
}

func checkHeldDeadlineOnTwoPasses(t *testing.T, rows []workloadtypes.InstanceStatus, gated map[int32]bool) {
	t.Helper()
	fixture := newGatedLockFixture(lockNow, rows, nil)
	if err := escalation.ReconcileGatedDeadlines(context.Background(), fixture.input, rows, gated, lockWindow); err != nil {
		t.Fatal(err)
	}
	checkGatedLockWrites(t, []gatedDeadlineWrite{{index: 2, deadline: lockStopped}}, fixture.writes)
	fixture.input.MutateInstance = func(_ context.Context, index int32, _ func(*workloadtypes.InstanceStatus) bool) error {
		t.Fatalf("instance %d already waits with a stopped clock", index)
		return nil
	}
	if err := escalation.ReconcileGatedDeadlines(context.Background(), fixture.input, fixture.store, gated, lockWindow); err != nil {
		t.Fatal(err)
	}
}

// migrationLockFixture runs ReconcilePausedMigrationDeadlines over move
// records with a fixed clock and counts the writes that land. alterFresh
// swaps the fresh record a write decides on, and fail makes the write
// for that record fail.
type migrationLockFixture struct {
	input      workloadtypes.ReconcileInput
	store      []workloadtypes.MigrationRecord
	writes     int
	alterFresh func(workloadtypes.MigrationRecord) workloadtypes.MigrationRecord
	fail       map[string]error
}

func newMigrationLockFixture(now time.Time, records []workloadtypes.MigrationRecord) *migrationLockFixture {
	fixture := &migrationLockFixture{}
	fixture.store = append([]workloadtypes.MigrationRecord(nil), records...)
	fixture.input = workloadtypes.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateMigration: func(_ context.Context, request string, mutate func(*workloadtypes.MigrationRecord) bool) error {
			if err, ok := fixture.fail[request]; ok {
				return err
			}
			for i := range fixture.store {
				if fixture.store[i].RequestUUID != request {
					continue
				}
				if fixture.alterFresh != nil {
					fixture.store[i] = fixture.alterFresh(fixture.store[i])
				}
				fresh := fixture.store[i]
				if mutate(&fresh) {
					fixture.store[i] = fresh
					fixture.writes++
				}
				return nil
			}
			return nil
		},
	}
	fixture.input.ObservedState.Migrations = append([]workloadtypes.MigrationRecord(nil), records...)
	return fixture
}

type migrationLockCase struct {
	name         string
	records      []workloadtypes.MigrationRecord
	paused       bool
	timeout      time.Duration
	noWriter     bool
	alterFresh   func(workloadtypes.MigrationRecord) workloadtypes.MigrationRecord
	fail         map[string]error
	wantError    string
	wantStore    map[string]metav1.Time
	wantObserved map[string]metav1.Time
	wantWrites   int
}

var migrationLockCases = []migrationLockCase{
	{
		name:       "an Auto record with no deadline is left alone",
		records:    []workloadtypes.MigrationRecord{lockRecord("relocation", workloadtypes.MigrationTriggerAuto, workloadtypes.MigrationPhaseRelocated, lockStopped)},
		paused:     false,
		timeout:    lockWindow,
		wantStore:  map[string]metav1.Time{"relocation": lockStopped},
		wantWrites: 0,
	},
	{
		// Production never writes an open Auto record; the row
		// holds the trigger rule apart from the phase rule.
		name:       "an Auto record still open is left alone under a pause",
		records:    []workloadtypes.MigrationRecord{lockRecord("relocation", workloadtypes.MigrationTriggerAuto, workloadtypes.MigrationPhaseAccepted, lockLiveHour)},
		paused:     true,
		timeout:    lockWindow,
		wantStore:  map[string]metav1.Time{"relocation": lockLiveHour},
		wantWrites: 0,
	},
	{
		name:       "a manual record that failed keeps its deadline under a pause",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseFailed, lockLiveHour)},
		paused:     true,
		timeout:    lockWindow,
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites: 0,
	},
	{
		name:         "a closed manual record leaves the observed copy alone under a pause",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseCompleted, lockLiveHour)},
		paused:       true,
		timeout:      lockWindow,
		wantStore:    map[string]metav1.Time{"move-1": lockLiveHour},
		wantObserved: map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites:   0,
	},
	{
		name:       "a missing migration writer errors naming the record",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:     true,
		timeout:    lockWindow,
		noWriter:   true,
		wantError:  "ReconcilePausedMigrationDeadlines: MutateMigration not wired (uuid=move-1)",
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites: 0,
	},
	{
		name:         "a paused move with a stopped clock needs no writer",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseAccepted, lockStopped)},
		paused:       true,
		timeout:      lockWindow,
		noWriter:     true,
		wantStore:    map[string]metav1.Time{"move-1": lockStopped},
		wantObserved: map[string]metav1.Time{"move-1": lockStopped},
	},
	{
		name:       "a missing writer is fine when no record needs a write",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:     false,
		timeout:    lockWindow,
		noWriter:   true,
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites: 0,
	},
	{
		name:         "a record another pass closed is not written again",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:       true,
		timeout:      lockWindow,
		alterFresh:   lockClosedFresh,
		wantStore:    map[string]metav1.Time{"move-1": lockLiveHour},
		wantObserved: map[string]metav1.Time{"move-1": lockStopped},
		wantWrites:   0,
	},
	{
		name:         "a record another pass already stopped is not written again",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:       true,
		timeout:      lockWindow,
		alterFresh:   lockStoppedFresh,
		wantStore:    map[string]metav1.Time{"move-1": lockStopped},
		wantObserved: map[string]metav1.Time{"move-1": lockStopped},
		wantWrites:   0,
	},
	{
		name:         "a record another pass already started is not written again",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockStopped)},
		paused:       false,
		timeout:      lockWindow,
		alterFresh:   lockStartedFresh,
		wantStore:    map[string]metav1.Time{"move-1": lockLiveHour},
		wantObserved: map[string]metav1.Time{"move-1": lockStarted},
		wantWrites:   0,
	},
	{
		name:       "a refused migration write names the record",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:     true,
		timeout:    lockWindow,
		fail:       map[string]error{"move-1": lockWriteRefused},
		wantError:  "set the deadline of migration move-1 for the pause: write refused",
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites: 0,
	},
	{
		name: "a refused migration write stops the pass at that record",
		records: []workloadtypes.MigrationRecord{
			lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour),
			lockRecord("move-2", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseAccepted, lockLiveHour),
		},
		paused:     true,
		timeout:    lockWindow,
		fail:       map[string]error{"move-1": lockWriteRefused},
		wantError:  "set the deadline of migration move-1 for the pause: write refused",
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour, "move-2": lockLiveHour},
		wantWrites: 0,
	},
	{
		name: "only the move written before a refusal changes",
		records: []workloadtypes.MigrationRecord{
			lockRecord("first", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseAccepted, lockRunning),
			lockRecord("second", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockExpired),
			lockRecord("third", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseAccepted, lockLiveHour),
		},
		paused:       true,
		timeout:      lockWindow,
		fail:         map[string]error{"second": lockWriteRefused},
		wantError:    "set the deadline of migration second for the pause: write refused",
		wantStore:    map[string]metav1.Time{"first": lockStopped, "second": lockExpired, "third": lockLiveHour},
		wantObserved: map[string]metav1.Time{"first": lockStopped, "second": lockExpired, "third": lockLiveHour},
		wantWrites:   1,
	},
	{
		name:         "a write lands on the observed copy in the same pass",
		records:      []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:       true,
		timeout:      lockWindow,
		wantStore:    map[string]metav1.Time{"move-1": lockStopped},
		wantObserved: map[string]metav1.Time{"move-1": lockStopped},
		wantWrites:   1,
	},
	{
		name:       "an unpaused live deadline with no window keeps running",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockLiveHour)},
		paused:     false,
		timeout:    0,
		wantStore:  map[string]metav1.Time{"move-1": lockLiveHour},
		wantWrites: 0,
	},
	{
		name:       "a stopped clock with no window needs no writer after the pause",
		records:    []workloadtypes.MigrationRecord{lockRecord("move-1", workloadtypes.MigrationTriggerManual, workloadtypes.MigrationPhaseSurgePending, lockStopped)},
		paused:     false,
		timeout:    0,
		noWriter:   true,
		wantStore:  map[string]metav1.Time{"move-1": lockStopped},
		wantWrites: 0,
	},
}

func runMigrationLockCase(t *testing.T, now time.Time, testCase migrationLockCase, writeRefused error) {
	t.Helper()
	fixture := newMigrationLockFixture(now, testCase.records)
	fixture.alterFresh = testCase.alterFresh
	fixture.fail = testCase.fail
	if testCase.noWriter {
		fixture.input.MutateMigration = nil
	}
	err := escalation.ReconcilePausedMigrationDeadlines(context.Background(), fixture.input, testCase.paused, testCase.timeout)
	checkMigrationLockError(t, testCase, err, writeRefused)
	checkMigrationLockDeadlines(t, testCase.wantStore, fixture.store, "stored")
	checkMigrationLockDeadlines(t, testCase.wantObserved, fixture.input.ObservedState.Migrations, "observed")
	if fixture.writes != testCase.wantWrites {
		t.Errorf("writes: got %d want %d", fixture.writes, testCase.wantWrites)
	}
}

func checkMigrationLockError(t *testing.T, testCase migrationLockCase, err error, writeRefused error) {
	t.Helper()
	if testCase.wantError != "" {
		if err == nil || err.Error() != testCase.wantError {
			t.Fatalf("error: got %v want %q", err, testCase.wantError)
		}
	} else if err != nil {
		t.Fatalf("ReconcilePausedMigrationDeadlines: %v", err)
	}
	if testCase.wantError != "" && testCase.fail != nil && !errors.Is(err, writeRefused) {
		t.Fatalf("error: got %v want it to wrap the refused write", err)
	}
}

func checkMigrationLockDeadlines(t *testing.T, want map[string]metav1.Time, records []workloadtypes.MigrationRecord, where string) {
	t.Helper()
	for request, wantDeadline := range want {
		found := false
		for i := range records {
			if records[i].RequestUUID != request {
				continue
			}
			found = true
			if !records[i].Deadline.Equal(&wantDeadline) {
				t.Errorf("%s %s deadline: got %v want %v", where, request, records[i].Deadline, wantDeadline)
			}
		}
		if !found {
			t.Fatalf("%s record %s is missing", where, request)
		}
	}
}

func TestReconcilePausedMigrationDeadlines_LockRules(t *testing.T) {
	for _, testCase := range migrationLockCases {
		t.Run(testCase.name, func(t *testing.T) {
			runMigrationLockCase(t, lockNow, testCase, lockWriteRefused)
		})
	}
}

package status

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestStampStep_GuardedAndWireStable(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 123456789, time.UTC)
	expected := fixture.UpdatingRowAtSurge(3)
	persisted := cloneTerminalStatus(expected)
	persisted.Operation.StartedAt = metav1.NewTime(persisted.Operation.StartedAt.Truncate(time.Second))
	persisted.Operation.LastProgressAt = metav1.NewTime(persisted.Operation.LastProgressAt.Truncate(time.Second))
	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{3: persisted}}
	input := types.ReconcileInput{
		OwnerObject:                          &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
		Clock:                                clocktesting.NewFakeClock(now),
		ApplyInstanceMutationsWithRetryBlock: store.apply,
	}

	claimed, err := StampStep(context.Background(), input, &expected, types.UpdateStepSurgeDrain, true)
	if err != nil || !claimed {
		t.Fatalf("transition: claimed=%v err=%v", claimed, err)
	}
	if store.writes != 1 || store.statuses[3].Operation.Step != types.UpdateStepSurgeDrain {
		t.Fatalf("persisted transition: writes=%d row=%+v", store.writes, store.statuses[3])
	}
	if !store.statuses[3].Operation.LastProgressAt.Time.Equal(now) {
		t.Fatalf("LastProgressAt=%v want %v", store.statuses[3].Operation.LastProgressAt, now)
	}

	stale := fixture.UpdatingRowAtSurge(3)
	stale.Operation.ID = "stale-attempt"
	claimed, err = StampStep(context.Background(), input, &stale, types.UpdateStepSurgeDrainSettle, true)
	if err != nil || claimed || store.writes != 1 {
		t.Fatalf("stale transition: claimed=%v err=%v writes=%d", claimed, err, store.writes)
	}
}

// TestDemoteUnbacked_KeepsARowAnOperationClaimed pins the truth-pass write: Ready with no Operation
// demotes to Pending preserving everything else, and a row an operation
// claimed since selection is left untouched by the fresh-row guard.
func TestDemoteUnbacked_KeepsARowAnOperationClaimed(t *testing.T) {
	rows := map[int32]*types.InstanceStatus{
		0: {Index: 0, Incarnation: 3, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"},
		1: {Index: 1, Incarnation: 2, Phase: types.InstancePhaseReady,
			Operation: &types.InstanceOperation{ID: "u-1", Type: types.InstanceOperationUpdate}},
	}
	input := types.ReconcileInput{
		MutateInstance: func(_ context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
			mutate(rows[idx])
			return nil
		},
	}

	demoted, err := DemoteUnbacked(context.Background(), input, 0)
	if err != nil || !demoted {
		t.Fatalf("unbacked row: demoted=%v err=%v", demoted, err)
	}
	if rows[0].Phase != types.InstancePhasePending {
		t.Errorf("phase = %s, want Pending", rows[0].Phase)
	}
	if rows[0].Incarnation != 3 || rows[0].RunningRevision != "rev-a" {
		t.Errorf("the demotion rewrote more than the phase: %+v", rows[0])
	}

	demoted, err = DemoteUnbacked(context.Background(), input, 1)
	if err != nil || demoted {
		t.Fatalf("claimed row: demoted=%v err=%v", demoted, err)
	}
	if rows[1].Phase != types.InstancePhaseReady {
		t.Errorf("phase = %s, want the claiming operation's row untouched", rows[1].Phase)
	}
}

// The clearing stamp ends the attempt and records its cause; a slot the
// writer had to append is never resurrected, and an already-disposed row
// is left alone.
func TestStampFailed_NeverResurrectsAnEmptySlot(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	termination := &types.InstanceTermination{Reason: "OOMKilled", Time: metav1.NewTime(now)}

	w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseUpdating))
	if err := StampFailed(context.Background(), w.input(now), 0, termination); err != nil {
		t.Fatal(err)
	}
	got := w.rows[0]
	if got.Phase != types.InstancePhaseFailed || got.Operation != nil || got.LastFailure == nil {
		t.Fatalf("row = %+v, want Failed with no operation and a record", got)
	}
	if err := StampFailed(context.Background(), w.input(now), 0, termination); err != nil {
		t.Fatal(err)
	}
	if w.writes != 1 {
		t.Fatalf("writes = %d, want the second call to be a no-op", w.writes)
	}

	empty := newRowWriter()
	if err := StampFailed(context.Background(), empty.input(now), 9, termination); err != nil {
		t.Fatal(err)
	}
	if empty.writes != 0 {
		t.Fatal("a slot with no phase must not be resurrected")
	}
}

// The disposition's clearing stamp ends only the attempt the pass
// observed: a row that has no operation, or carries another attempt, by
// the time the write lands concluded or re-opened since the observation
// and is left exactly as it is.
func TestStampFailedEndingAttempt_EndsOnlyTheAttemptObserved(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	termination := &types.InstanceTermination{Reason: "DeadlineExceeded", Time: metav1.NewTime(now)}
	observed := types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, TargetRevision: "rev-b"}

	open := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a", Operation: &observed}
	w := newRowWriter(open)
	ended, err := StampFailedEndingAttempt(context.Background(), w.input(now), 0, observed, termination)
	if err != nil {
		t.Fatal(err)
	}
	if got := w.rows[0]; !ended || got.Phase != types.InstancePhaseFailed || got.Operation != nil || got.LastFailure == nil || got.LastFailure.Reason != "DeadlineExceeded" {
		t.Fatalf("row = %+v (ended=%v), want Failed with the operation cleared and the record on it", got, ended)
	}
	ended, err = StampFailedEndingAttempt(context.Background(), w.input(now), 0, observed, termination)
	if err != nil {
		t.Fatal(err)
	}
	if ended || w.writes != 1 {
		t.Fatalf("ended=%v writes=%d, want the second end to be a no-op", ended, w.writes)
	}

	promoted := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "rev-b"}
	reopened := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a",
		Operation: &types.InstanceOperation{ID: "update-0-2", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, TargetRevision: "rev-c"}}
	for name, fresh := range map[string]types.InstanceStatus{"promoted": promoted, "re-opened": reopened} {
		rw := newRowWriter(fresh)
		ended, err := StampFailedEndingAttempt(context.Background(), rw.input(now), 0, observed, termination)
		if err != nil {
			t.Fatal(err)
		}
		if got := rw.rows[0]; ended || rw.writes != 0 || got.Phase != fresh.Phase || got.LastFailure != nil {
			t.Fatalf("%s row = %+v (ended=%v), want it left alone: the attempt observed is not on it", name, got, ended)
		}
	}

	appended := newRowWriter()
	if ended, err := StampFailedEndingAttempt(context.Background(), appended.input(now), 9, observed, termination); err != nil || ended || appended.writes != 0 {
		t.Fatalf("ended=%v err=%v writes=%d, want a slot with no phase left unresurrected", ended, err, appended.writes)
	}
}

// The fresh-row read tells an attempt still on the row from one re-opened
// under another attempt and from one concluded with no attempt left, and
// writes nothing while it reads.
func TestAttemptStandingOnFreshRow_ReadsWithoutWriting(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	observed := types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-b"}
	for name, tc := range map[string]struct {
		row  types.InstanceStatus
		want AttemptStanding
	}{
		"on the row":  {row: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &observed}, want: AttemptOnRow},
		"re-opened":   {row: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &types.InstanceOperation{ID: "update-0-2", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-c"}}, want: AttemptReopened},
		"promoted":    {row: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "rev-b"}, want: AttemptConcluded},
		"appended":    {row: types.InstanceStatus{Index: 0}, want: AttemptConcluded},
		"other index": {row: types.InstanceStatus{Index: 3, Phase: types.InstancePhaseUpdating, Operation: &observed}, want: AttemptConcluded},
	} {
		w := newRowWriter(tc.row)
		got, err := AttemptStandingOnFreshRow(context.Background(), w.input(now), 0, observed)
		if err != nil {
			t.Fatal(err)
		}
		if got != tc.want || w.writes != 0 {
			t.Fatalf("%s: standing = %v writes = %d, want %v with nothing written", name, got, w.writes, tc.want)
		}
	}
}

// The deadline backstop keeps the Operation, because an operator reading
// the row wants to see what was in flight when the clock ran out.
func TestStampFailedKeepingOperation_KeepsTheOperationOnTheRow(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	termination := &types.InstanceTermination{Reason: "DeadlineExceeded", Time: now}
	mutate := StampFailedKeepingOperation(termination)

	row := fixture.RowWithOperation(0, types.InstancePhaseUpdating)
	if !mutate(&row) || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
		t.Fatalf("row = %+v, want Failed with the operation preserved", row)
	}
	if mutate(&row) {
		t.Fatal("an already-Failed row is a no-op")
	}
	concluded := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating}
	if mutate(&concluded) {
		t.Fatal("a row whose attempt already ended has nothing left to expire")
	}
	appended := types.InstanceStatus{Index: 0}
	if mutate(&appended) {
		t.Fatal("a slot with no phase must not be resurrected")
	}
}

// The stuck-pod stamp needs no operation: the wedged-pod recovery shape
// under a settled row has none, and the row still fails with the
// diagnostics on it.
func TestStampFailedOnStuckPod_NeedsNoOperation(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	termination := &types.InstanceTermination{PodName: "engine-0-default-0", Reason: "CrashLoopBackOff", Time: now}
	mutate := StampFailedOnStuckPod(termination, 0)

	settled := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	if !mutate(&settled) || settled.Phase != types.InstancePhaseFailed || settled.LastFailure == nil {
		t.Fatalf("row = %+v, want Failed with the record and no operation required", settled)
	}
	inFlight := fixture.RowWithOperation(0, types.InstancePhaseUpdating)
	if !mutate(&inFlight) || inFlight.Operation == nil {
		t.Fatalf("row = %+v, want the operation in flight preserved", inFlight)
	}
	if mutate(&inFlight) {
		t.Fatal("an already-Failed row is a no-op")
	}
	appended := types.InstanceStatus{Index: 0}
	if mutate(&appended) {
		t.Fatal("a slot with no phase must not be resurrected")
	}
	untouched := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, LastFailure: settled.LastFailure}
	if !StampFailedOnStuckPod(nil, 0)(&untouched) || untouched.LastFailure != settled.LastFailure {
		t.Fatal("a nil termination leaves LastFailure alone")
	}
}

// A row written Failed with its operation kept carries no deadline on the
// operation: a Failed row is outside every pass that reads the clock, so a
// time left there would be one nobody acts on, and a reader of the status
// would see it pass. The step, the retry count and the identity stay, as
// the repair's retry schedule reads them.
func TestFailedWithTheOperationKept_CarriesNoDeadline(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	termination := &types.InstanceTermination{PodName: "engine-0-default-0", Reason: "CreateContainerConfigError", Time: now}
	surgeIndex := int32(1)
	for name, row := range map[string]types.InstanceStatus{
		"repair": {Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, Operation: &types.InstanceOperation{
			ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain, RetryCount: 1,
			StartedAt: now, Deadline: metav1.NewTime(now.Add(90 * time.Second))}},
		"gang surge source": {Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b", Operation: &types.InstanceOperation{
			ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: "rev-b", SurgeIndex: &surgeIndex,
			StartedAt: now, Deadline: metav1.NewTime(now.Add(90 * time.Second))}},
	} {
		before := *row.Operation
		if !StampFailedOnStuckPod(termination, 0)(&row) || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
			t.Fatalf("%s: row = %+v, want Failed with the operation kept", name, row)
		}
		if !row.Operation.Deadline.IsZero() {
			t.Errorf("%s: deadline = %v, want none on a Failed row", name, row.Operation.Deadline)
		}
		if row.Operation.ID != before.ID || row.Operation.Step != before.Step || row.Operation.RetryCount != before.RetryCount ||
			row.Operation.Type != before.Type || row.LastFailure == nil || row.LastFailure.Reason != termination.Reason {
			t.Errorf("%s: operation = %+v, want %+v with the failure recorded", name, *row.Operation, before)
		}
	}
}

// A Failed write that keeps the operation leaves no deadline on it,
// whichever path ended the attempt: the deadline backstop, the gang form's
// ended attempt or the scheduler grace. A Failed row is outside every
// pass that reads the clock, so a time left there would be one nobody acts
// on. The identity, step and retry count stay for the pass that finishes
// the attempt.
func TestFailedWithTheAttemptEnded_CarriesNoDeadline(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	surgeIndex := int32(1)
	for name, tc := range map[string]struct {
		row         types.InstanceStatus
		termination *types.InstanceTermination
	}{
		"repair ended by the deadline backstop": {
			row: types.InstanceStatus{Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, Operation: &types.InstanceOperation{
				ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain, RetryCount: 1,
				StartedAt: now, Deadline: metav1.NewTime(now.Add(-time.Minute))}},
			termination: &types.InstanceTermination{PodName: "engine-0-default-0", Reason: "DeadlineExceeded", Time: now},
		},
		"gang surge source ended by its gang form": {
			row: types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b", Operation: &types.InstanceOperation{
				ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: "rev-b", SurgeIndex: &surgeIndex,
				StartedAt: now, Deadline: metav1.NewTime(now.Add(20 * time.Minute))}},
			termination: types.GangTermination("PodGroupOwnershipConflict", "owned by another controller", now),
		},
	} {
		row := tc.row
		before := *row.Operation
		if !StampFailedKeepingOperation(tc.termination)(&row) || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
			t.Fatalf("%s: row = %+v, want Failed with the operation kept", name, row)
		}
		if !row.Operation.Deadline.IsZero() {
			t.Errorf("%s: deadline = %v, want none on a Failed row", name, row.Operation.Deadline)
		}
		if row.Operation.ID != before.ID || row.Operation.Step != before.Step || row.Operation.RetryCount != before.RetryCount ||
			row.Operation.Type != before.Type || row.LastFailure == nil || row.LastFailure.Reason != tc.termination.Reason {
			t.Errorf("%s: operation = %+v, want %+v with the failure recorded", name, *row.Operation, before)
		}
	}
}

// A permanent apiserver rejection that keeps the row's operation (a surge
// replacement's row whose retirement delete was refused, a repair whose
// rebuild create was refused) leaves no deadline on it, as every Failed row
// with an operation: the attempt that starts again writes its own. The
// identity, step and retry count stay, the rejection is recorded, and the
// same rejection written again changes nothing.
func TestRejectedWriteKeepingTheOperation_CarriesNoDeadline(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	waitSince := metav1.NewTime(now.Add(-time.Minute))
	termination := &types.InstanceTermination{PodName: "engine-1-leader-0", Reason: types.RejectionReasonInvalidPodSpec, Message: "Pod \"engine-1-leader-0\" is invalid", Time: now}
	for name, seed := range map[string]types.InstanceStatus{
		"surge replacement row at its cleanup step": {Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating, TargetRevision: "rev-b", Operation: &types.InstanceOperation{
			ID: "gangsurgetarget-1-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTargetCleanup, TargetRevision: "rev-b",
			StartedAt: now, Deadline: metav1.NewTime(now.Add(30 * time.Minute)), PlacementWaitSince: &waitSince}},
		"repair whose rebuild create was refused": {Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, RunningRevision: "rev-a", Operation: &types.InstanceOperation{
			ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain, RetryCount: 1,
			StartedAt: now, Deadline: metav1.NewTime(now.Add(30 * time.Minute))}},
	} {
		row := seed
		before := *row.Operation
		input := types.ReconcileInput{MutateInstance: func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
			mutate(&row)
			return nil
		}}
		changed, err := StampRejected(context.Background(), input, row.Index, termination, true)
		if err != nil || !changed || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
			t.Fatalf("%s: changed=%t err=%v row=%+v, want Failed with the operation kept", name, changed, err, row)
		}
		if !row.Operation.Deadline.IsZero() {
			t.Errorf("%s: deadline = %v, want none on a Failed row", name, row.Operation.Deadline)
		}
		if row.Operation.PlacementWaitSince != nil {
			t.Errorf("%s: placement wait = %v, want none left on the ended attempt", name, row.Operation.PlacementWaitSince)
		}
		if row.Operation.ID != before.ID || row.Operation.Step != before.Step || row.Operation.RetryCount != before.RetryCount ||
			row.Operation.Type != before.Type || row.LastFailure == nil || row.LastFailure.Reason != termination.Reason {
			t.Errorf("%s: operation = %+v, want %+v with the rejection recorded", name, *row.Operation, before)
		}
		if again, err := StampRejected(context.Background(), input, row.Index, termination, true); err != nil || again {
			t.Errorf("%s: the same rejection written again: changed=%t err=%v, want no write", name, again, err)
		}
	}
}

// A Restart stamped over a Failed row that already carries a Restart is
// that repair's next attempt, so the new operation continues the spent
// one's retry count; a Restart opened on any other row starts at zero.
func TestStampRestarting_ContinuesASpentRepairsRetryCount(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	rows := map[int32]*types.InstanceStatus{
		0: {Index: 0, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a",
			Operation: &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain, RetryCount: 1}},
		1: {Index: 1, Incarnation: 2, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"},
		2: {Index: 2, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a",
			Operation: &types.InstanceOperation{ID: "update-2-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, RetryCount: 1}},
	}
	input := types.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateInstance: func(_ context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
			mutate(rows[idx])
			return nil
		},
	}
	for idx, want := range map[int32]int32{0: 2, 1: 0, 2: 0} {
		inc, err := StampRestarting(context.Background(), input, idx, "again", time.Hour, nil)
		if err != nil {
			t.Fatalf("row %d: %v", idx, err)
		}
		got := rows[idx]
		if inc != 3 || got.Incarnation != 3 || got.Phase != types.InstancePhaseRestarting || got.Operation == nil {
			t.Fatalf("row %d = %+v, want Restarting at incarnation 3", idx, got)
		}
		if got.Operation.RetryCount != want {
			t.Errorf("row %d: RetryCount = %d, want %d", idx, got.Operation.RetryCount, want)
		}
	}
}

// A repair can share its version's hold time. Its readiness window starts when the repair opens.
func TestStartRepairForRevision_OnlyTheMatchingHoldSetsTheStart(t *testing.T) {
	held := metav1.NewTime(time.Unix(0, 0).UTC())
	opened := held.Add(10 * time.Second)
	window := 5 * time.Second
	for _, tc := range []struct {
		name         string
		heldRevision string
		wantStart    time.Time
	}{
		{"running version stopped", "rev-a", held.Time},
		{"target version stopped", "rev-b", opened},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newRowWriter(types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: "rev-a", TargetRevision: "rev-b"})
			input := w.input(opened)
			input.NewRetryHolds = map[string]metav1.Time{tc.heldRevision: held}
			if _, err := StartRepairForRevision(t.Context(), input, 0, "pod failed", window, nil, ""); err != nil {
				t.Fatal(err)
			}
			op := w.rows[0].Operation
			if op == nil {
				t.Fatal("expected an open repair")
			}
			if !op.StartedAt.Time.Equal(tc.wantStart) {
				t.Errorf("repair start = %v, want %v", op.StartedAt.Time, tc.wantStart)
			}
			if !op.LastProgressAt.Time.Equal(opened) || !op.Deadline.Time.Equal(opened.Add(window)) {
				t.Errorf("last progress = %v, deadline = %v, want %v and %v", op.LastProgressAt.Time, op.Deadline.Time, opened, opened.Add(window))
			}
		})
	}
}

func TestStartRepairFromPods_SavesTheVersionWhenTheRepairOpens(t *testing.T) {
	held := metav1.NewTime(time.Unix(0, 0).UTC())
	opened := held.Add(time.Second)
	w := newRowWriter(types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"})
	input := w.input(opened)
	input.NewRetryHolds = map[string]metav1.Time{"rev-b": held}
	lost := func(nextSet int64) string {
		if nextSet != 2 {
			t.Fatalf("looking up pods for set %d, want the repair opening set 2", nextSet)
		}
		return "rev-b"
	}
	if _, err := StartRepairFromPods(t.Context(), input, 0, "pod failed", time.Minute, nil, "", lost); err != nil {
		t.Fatal(err)
	}
	row := w.rows[0]
	if w.writes != 1 || row.RunningRevision != "rev-b" || row.Operation == nil || !row.Operation.StartedAt.Equal(&held) {
		t.Fatalf("after %d writes, got %+v, want one write with version rev-b and start %v", w.writes, row, held)
	}
}

// TestStampRestartRevision_OnlyAnOpenRepairRecordsIt: the stamp moves the
// running revision of a Restarting row and leaves every other row as it
// is, so a repair that ended, or a row another pass owns, never has its
// revision moved under it; recording the revision the row already carries
// writes nothing.
func TestStampRestartRevision_OnlyAnOpenRepairRecordsIt(t *testing.T) {
	openRepair := func() *types.InstanceOperation {
		return &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain}
	}
	rows := map[int32]*types.InstanceStatus{
		0: {Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, RunningRevision: "rev-a", Operation: openRepair()},
		1: {Index: 1, Incarnation: 2, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"},
		2: {Index: 2, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", Operation: openRepair()},
		3: {Index: 3, Incarnation: 2, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a", TargetRevision: "rev-b",
			Operation: &types.InstanceOperation{ID: "update-3-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-b"}},
	}
	writes := 0
	input := types.ReconcileInput{
		MutateInstance: func(_ context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
			if mutate(rows[idx]) {
				writes++
			}
			return nil
		},
	}
	for idx, want := range map[int32]string{0: "rev-b", 1: "rev-a", 2: "rev-a", 3: "rev-a"} {
		if err := StampRestartRevision(context.Background(), input, idx, "rev-b"); err != nil {
			t.Fatalf("row %d: %v", idx, err)
		}
		if got := rows[idx].RunningRevision; got != want {
			t.Errorf("row %d: RunningRevision = %q, want %q", idx, got, want)
		}
	}
	if writes != 1 {
		t.Errorf("writes = %d, want 1: only the open repair's row is written", writes)
	}
	if err := StampRestartRevision(context.Background(), input, 0, "rev-b"); err != nil {
		t.Fatalf("second stamp: %v", err)
	}
	if writes != 1 {
		t.Errorf("writes = %d after stamping the revision the row already carries, want 1", writes)
	}
}

// The unpark write: a Failed, operation-free row returns to Ready with
// its anchor and record time kept and the note appended once; other rows stay.
//
// Cells: instance/Failed/pod.containersReady[source]/before
func TestUnparkServing_ReturnsAParkToReadyKeepingItsAnchor(t *testing.T) {
	readySince := metav1.NewTime(time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC))
	crashedAt := metav1.NewTime(readySince.Add(10 * time.Minute))
	record := func() *types.InstanceTermination {
		return &types.InstanceTermination{PodName: "p-0", ContainerName: "runner", Reason: "Error", Message: "back-off", Time: crashedAt}
	}
	rows := map[int32]*types.InstanceStatus{
		0: {Index: 0, Incarnation: 3, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", ReadySince: &readySince, LastFailure: record()},
		1: {Index: 1, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", ReadySince: &readySince, LastFailure: record(),
			Operation: &types.InstanceOperation{ID: "r-1", Type: types.InstanceOperationRestart}},
		2: {Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a", ReadySince: &readySince, LastFailure: record()},
		3: {Index: 3, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", ReadySince: &readySince},
		4: {Index: 4, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", ReadySince: &readySince, LastFailure: record()},
	}
	writes := 0
	input := types.ReconcileInput{
		MutateInstance: func(_ context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
			if mutate(rows[idx]) {
				writes++
			}
			return nil
		},
	}
	const note = "crash loop on a held revision"
	for idx := int32(0); idx < 4; idx++ {
		if err := UnparkServing(context.Background(), input, idx, note); err != nil {
			t.Fatalf("UnparkServing(%d): %v", idx, err)
		}
	}
	if writes != 1 {
		t.Fatalf("writes = %d, want the one park", writes)
	}
	got := rows[0]
	if got.Phase != types.InstancePhaseReady || got.Operation != nil || got.Incarnation != 3 || got.RunningRevision != "rev-a" {
		t.Fatalf("park after unpark = %+v, want Ready with everything else kept", got)
	}
	if got.ReadySince == nil || !got.ReadySince.Equal(&readySince) {
		t.Fatalf("ReadySince = %v, want the promotion %v kept", got.ReadySince, readySince)
	}
	if got.LastFailure == nil || !got.LastFailure.Time.Equal(&crashedAt) || got.LastFailure.Message != "back-off; "+note {
		t.Fatalf("record = %+v, want its time kept and the note appended", got.LastFailure)
	}
	if rows[1].Phase != types.InstancePhaseFailed || rows[2].Phase != types.InstancePhaseReady || rows[3].Phase != types.InstancePhaseFailed {
		t.Fatalf("rows an operation claims, already Ready, or without a record must be untouched: %+v %+v %+v", rows[1], rows[2], rows[3])
	}
	if err := UnparkServing(context.Background(), input, 4, ""); err != nil {
		t.Fatalf("UnparkServing(4): %v", err)
	}
	if rows[4].Phase != types.InstancePhaseReady || rows[4].LastFailure.Message != "back-off" {
		t.Fatalf("an unpark with no note = %+v, want Ready with the message as it was", rows[4])
	}
}

// The stuck-pod stamp is decided on the pass's observation and applied
// to the fresh row, and only a Restart bumps a row's incarnation: a
// blamed pod below the fresh row's incarnation is the set a repair
// claimed since the observation, and the stamp is withheld. A pod at the
// row's incarnation, a pod with no label, and a row that records no
// incarnation are stamped.
func TestStampFailedOnStuckPod_WithholdsFromAPodTheRepairReplaced(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	termination := &types.InstanceTermination{PodName: "engine-0-default-0", Reason: "CrashLoopBackOff", Time: now}
	claimed := func() types.InstanceStatus {
		return types.InstanceStatus{Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationRestart, Step: types.RestartStepDrain}}
	}
	row := claimed()
	if StampFailedOnStuckPod(termination, 1)(&row) || row.Phase != types.InstancePhaseRestarting || row.LastFailure != nil {
		t.Fatalf("row = %+v, want the repair's claim kept over a pod of the incarnation it replaces", row)
	}
	row = claimed()
	if !StampFailedOnStuckPod(termination, 2)(&row) || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
		t.Fatalf("row = %+v, want Failed with the operation preserved for a pod of the rebuild", row)
	}
	row = claimed()
	if !StampFailedOnStuckPod(termination, 0)(&row) || row.Phase != types.InstancePhaseFailed {
		t.Fatalf("row = %+v, want Failed for a pod that carries no incarnation", row)
	}
	unrecorded := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	if !StampFailedOnStuckPod(termination, 1)(&unrecorded) || unrecorded.Phase != types.InstancePhaseFailed {
		t.Fatalf("row = %+v, want Failed for a row that records no incarnation", unrecorded)
	}
}

// ApplyStamp runs the write through the single-row seam and reports
// whether it changed the row; the seam's own answer is not visible to
// the caller otherwise.
func TestApplyStamp_ReportsWhetherTheStampTook(t *testing.T) {
	rows := map[int32]*types.InstanceStatus{0: {Index: 0, Phase: types.InstancePhaseReady}}
	writes := 0
	input := types.ReconcileInput{MutateInstance: func(_ context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
		if mutate(rows[idx]) {
			writes++
		}
		return nil
	}}
	stamp := StampFailedOnStuckPod(&types.InstanceTermination{Reason: "CrashLoopBackOff"}, 0)
	committed, err := ApplyStamp(context.Background(), input, 0, stamp)
	if err != nil || !committed || writes != 1 {
		t.Fatalf("first apply: committed=%v err=%v writes=%d, want the stamp to take once", committed, err, writes)
	}
	committed, err = ApplyStamp(context.Background(), input, 0, stamp)
	if err != nil || committed || writes != 1 {
		t.Fatalf("second apply: committed=%v err=%v writes=%d, want a no-op on the Failed row", committed, err, writes)
	}
}

// The two Update entry stamps never continue an attempt parked after its
// disposition: a new attempt opens over it with its own identity and
// deadline, as it does over a Failed row, and the recreate bumps the
// incarnation so the parked set becomes the one it drains.
func TestUpdateEntryStamps_OpenANewAttemptOverAParkedOne(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	parked := func() types.InstanceStatus {
		return types.InstanceStatus{
			Index: 0, Incarnation: 2, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b",
			Operation: &types.InstanceOperation{
				ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: "rev-b",
				Waiting: string(types.RolloutHoldGateRetryBlock),
			},
		}
	}

	w := newRowWriter(parked())
	inc, err := StampRecreating(context.Background(), w.input(now), 0, "rev-b", "revision rev-a -> rev-b", types.UpdateStrategyRecreatePod, time.Hour, false)
	if err != nil {
		t.Fatal(err)
	}
	row := w.rows[0]
	if inc != 3 || row.Incarnation != 3 || row.Operation == nil || row.Operation.ID == "update-0-1" ||
		row.Operation.Waiting != "" || row.Operation.Deadline.IsZero() || row.Operation.Step != types.UpdateStepDrain {
		t.Fatalf("recreate over a parked attempt = incarnation %d row %+v, want a fresh attempt at a bumped incarnation", inc, row)
	}

	w = newRowWriter(parked())
	read := parked()
	if entry, err := StampUpdatingInPlace(context.Background(), w.input(now), 0, "rev-b", types.UpdateStrategyInPlaceIfPossible, time.Hour, &read); err != nil || !entry.Open || !entry.Began {
		t.Fatalf("in-place entry: %+v err=%v, want the attempt opened and reported as begun", entry, err)
	}
	row = w.rows[0]
	if row.Operation == nil || row.Operation.ID == "update-0-1" || row.Operation.Waiting != "" ||
		row.Operation.Deadline.IsZero() || row.Operation.Step != types.UpdateStepInPlace {
		t.Fatalf("in-place over a parked attempt = %+v, want a fresh attempt with its own deadline", row)
	}
}

// The in-place entry opens a new attempt only on a row that still reads as
// the pass's copy of it does. A pass that read the row mid-roll, or before
// its roll began, and finds it finished on the target opens nothing; so
// does a pass that finds the row taken by another operation, or opened
// toward another revision, since. A row already rolling toward the pass's
// target goes on whatever the copy reads, with nothing written. The entry
// reports a start as begun only from the write that takes a row no update
// owned into the roll: a pass behind that write goes on and reports no
// second start.
//
// Cells: instance/Update/InPlace/ctrl.staleRead/before, instance/Ready/ctrl.staleRead/before
func TestInPlaceEntry_OpensANewAttemptOnlyOnTheRowThePassRead(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	before := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"}
	midRoll := types.InstanceStatus{
		Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a", TargetRevision: "rev-b",
		Operation: &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, TargetRevision: "rev-b", Strategy: types.UpdateStrategyInPlaceIfPossible},
	}
	otherSlot := midRoll
	otherSlot.ActiveOrdinal = 1
	finished := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-b"}
	repaired := types.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, RunningRevision: "rev-a",
		Operation: &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain},
	}
	elsewhere := types.InstanceStatus{
		Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a", TargetRevision: "rev-c",
		Operation: &types.InstanceOperation{ID: "update-0-2", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, TargetRevision: "rev-c", Strategy: types.UpdateStrategyInPlaceIfPossible},
	}
	cases := []struct {
		name       string
		read, live types.InstanceStatus
		want       InPlaceEntry
		wantWrite  bool
	}{
		{name: "the row as the pass read it opens the attempt", read: before, live: before, want: InPlaceEntry{Open: true, Began: true}, wantWrite: true},
		{name: "a later pass of the attempt finds it open", read: midRoll, live: midRoll, want: InPlaceEntry{Open: true}},
		{name: "a pass behind the open attempt keeps the active pod in the live row", read: before, live: otherSlot, want: InPlaceEntry{Open: true, ActiveOrdinal: 1}},
		{name: "a row read mid-roll and finished since is left alone", read: midRoll, live: finished},
		{name: "a row read before its roll and finished since is left alone", read: before, live: finished},
		{name: "a row read before its roll and rolling toward the target since goes on with no second start", read: before, live: midRoll, want: InPlaceEntry{Open: true}},
		{name: "a row a repair took since is left alone", read: before, live: repaired},
		{name: "a row opened toward another revision since is left alone", read: before, live: elsewhere},
		{name: "a row read rolling toward another revision opens the attempt toward this one", read: elsewhere, live: elsewhere, want: InPlaceEntry{Open: true}, wantWrite: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newRowWriter(tc.live)
			entry, err := StampUpdatingInPlace(context.Background(), w.input(now), 0, "rev-b", types.UpdateStrategyInPlaceIfPossible, time.Hour, &tc.read)
			if err != nil || entry != tc.want || (w.writes == 1) != tc.wantWrite {
				t.Fatalf("entry=%+v err=%v writes=%d, want %+v and a write=%v", entry, err, w.writes, tc.want, tc.wantWrite)
			}
			if row := w.rows[0]; !tc.wantWrite && !Capture(&tc.live).Matches(row) {
				t.Fatalf("the live row moved to %+v; want it left as it was", row)
			}
		})
	}
}

// A refused in-place entry starts nothing on the target's RetryBlock. The
// row was left as it is and no attempt opened, so a block in Backoff that
// has come due stays in Backoff for the attempt a later pass opens.
func TestInPlaceEntry_ARefusedEntryStartsNoAttemptOnTheRetryBlock(t *testing.T) {
	const target = "rev-b"
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	read := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"}
	live := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target}
	due := metav1.NewTime(now.Add(-time.Second))
	failed := metav1.NewTime(now.Add(-time.Minute))
	block := types.RetryBlock{TargetRevision: target, State: types.RetryBlockBackoff, AttemptsStarted: 1,
		NextRetryAt: &due, FirstFailureAt: &failed, LastFailureAt: &failed}
	in := types.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateInstance: func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
			mutate(&live)
			return nil
		},
		MutateRetryBlock: func(_ context.Context, _ string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
			mutate(&block)
			return nil
		},
	}
	entry, err := StampUpdatingInPlace(context.Background(), in, 0, target, types.UpdateStrategyInPlaceIfPossible, time.Hour, &read)
	if err != nil || entry.Open {
		t.Fatalf("entry=%+v err=%v, want the entry refused", entry, err)
	}
	if block.State != types.RetryBlockBackoff {
		t.Fatalf("the refused entry moved the target's RetryBlock to %s, want it left in Backoff", block.State)
	}
}

// The parking stamp keeps the attempt on the row with the wait named and
// the clock parked, records the failure, and lands only on a row whose
// Update attempt is still the one observed - a row re-opened by another
// attempt since, at any revision, is left alone; the follow stamp moves
// the phase with the set and the wait with the ladder, and leaves every
// other row alone.
func TestParkedAttemptStamps_KeepTheAttemptAndFollowTheSet(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	termination := &types.InstanceTermination{PodName: "engine-0", Reason: "CrashLoopBackOff", Time: metav1.NewTime(now)}
	attempt := types.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b",
		Operation: &types.InstanceOperation{
			ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain,
			TargetRevision: "rev-b", Deadline: metav1.NewTime(now.Add(time.Hour)),
		},
	}

	w := newRowWriter(attempt)
	if _, err := StampFailedParkingAttempt(context.Background(), w.input(now), 0, *attempt.Operation, termination, string(types.RolloutHoldGateRetryBlock)); err != nil {
		t.Fatal(err)
	}
	row := w.rows[0]
	if row.Phase != types.InstancePhaseFailed || !types.OperationParked(row.Operation) || row.Operation.ID != "update-0-1" ||
		row.Operation.Step != types.UpdateStepParked || row.Operation.TargetRevision != "rev-b" ||
		!row.Operation.Deadline.IsZero() || row.LastFailure == nil || row.LastFailure.Reason != "CrashLoopBackOff" {
		t.Fatalf("parked row = %+v, want Failed with the attempt kept on the parked step, its clock parked and the failure recorded", row)
	}
	if _, err := StampFailedParkingAttempt(context.Background(), w.input(now), 0, *attempt.Operation, termination, string(types.RolloutHoldGateRetryBlock)); err != nil {
		t.Fatal(err)
	}
	if w.writes != 1 {
		t.Fatalf("writes = %d, want the second park to be a no-op", w.writes)
	}

	concluded := newRowWriter(types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady})
	if _, err := StampFailedParkingAttempt(context.Background(), concluded.input(now), 0, *attempt.Operation, termination, string(types.RolloutHoldGateRetryBlock)); err != nil {
		t.Fatal(err)
	}
	if concluded.writes != 0 {
		t.Fatal("a row whose attempt already ended has nothing to park")
	}

	for _, fresh := range []*types.InstanceOperation{
		{ID: "update-0-2", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-c", Deadline: metav1.NewTime(now.Add(time.Hour))},
		{ID: "update-0-2", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-b", Deadline: metav1.NewTime(now.Add(time.Hour))},
	} {
		reopened := attempt
		reopened.Operation = fresh
		rw := newRowWriter(reopened)
		if _, err := StampFailedParkingAttempt(context.Background(), rw.input(now), 0, *attempt.Operation, termination, string(types.RolloutHoldGateRetryBlock)); err != nil {
			t.Fatal(err)
		}
		if got := rw.rows[0]; rw.writes != 0 || got.Phase != types.InstancePhaseUpdating || got.Operation != fresh || got.LastFailure != nil {
			t.Fatalf("a row re-opened by attempt %s at %s = %+v, want it left alone: neither parked nor cleared", fresh.ID, fresh.TargetRevision, got)
		}
	}

	follow := FollowStoppedAttempt(true, string(types.RolloutHoldGateHeld))
	if !follow(&row) || row.Phase != types.InstancePhaseUpdating || row.Operation.Waiting != string(types.RolloutHoldGateHeld) {
		t.Fatalf("follow while serving = %+v, want Updating naming the hold", row)
	}
	if follow(&row) {
		t.Fatal("a row already where the set puts it is a no-op")
	}
	if !FollowStoppedAttempt(false, "")(&row) || row.Phase != types.InstancePhaseFailed || row.Operation.Waiting != string(types.RolloutHoldGateHeld) {
		t.Fatalf("follow while down = %+v, want Failed with the wait kept", row)
	}
	inFlight := fixture.RowWithOperation(0, types.InstancePhaseUpdating)
	if FollowStoppedAttempt(false, "")(&inFlight) || inFlight.Phase != types.InstancePhaseUpdating {
		t.Fatal("an attempt in flight is not followed")
	}

	waits := ParkedAttemptWaits(string(types.RolloutHoldGateBudget))
	if !waits(&row) || row.Operation.Waiting != string(types.RolloutHoldGateBudget) {
		t.Fatalf("the budget's denial must be named on the parked attempt, got %+v", row.Operation)
	}
	if waits(&row) || ParkedAttemptWaits("Unschedulable")(&row) || ParkedAttemptWaits(string(types.RolloutHoldGateBudget))(&inFlight) {
		t.Fatal("a wait already named, a token that is no gate, and an attempt in flight all write nothing")
	}
}

// TestEntryStamps_LadderFlipFollowsTheAttempt pins the RetryBlock half of
// the update entry stamps, which run again on every pass of their
// attempt: the pass that opens an attempt flips a due Backoff block to
// RetryInProgress, a later pass of an attempt opened once the block was
// due lands that flip if it is still owed, and a later pass of an attempt
// open since before the block's failure starts nothing on the ladder, so
// the block keeps counting that failure's wave.
func TestEntryStamps_LadderFlipFollowsTheAttempt(t *testing.T) {
	const target = "rev-b"
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	stamps := []struct {
		name  string
		step  string
		stamp func(in types.ReconcileInput, read *types.InstanceStatus) error
	}{
		{name: "surge", step: types.UpdateStepSurge, stamp: func(in types.ReconcileInput, _ *types.InstanceStatus) error {
			return StampSurging(context.Background(), in, 0, target, types.UpdateStrategySurgeThenDrain, time.Hour)
		}},
		{name: "recreate", step: types.UpdateStepDrain, stamp: func(in types.ReconcileInput, _ *types.InstanceStatus) error {
			_, err := StampRecreating(context.Background(), in, 0, target, "revision rev-a -> rev-b", types.UpdateStrategyRecreatePod, time.Hour, false)
			return err
		}},
		{name: "in-place", step: types.UpdateStepInPlace, stamp: func(in types.ReconcileInput, read *types.InstanceStatus) error {
			_, err := StampUpdatingInPlace(context.Background(), in, 0, target, types.UpdateStrategyInPlaceIfPossible, time.Hour, read)
			return err
		}},
	}
	cases := []struct {
		name string
		// openedAgo is how long before now the attempt in flight opened;
		// zero leaves the row Ready, so the stamp opens the attempt.
		openedAgo time.Duration
		// dueIn is when the Backoff block becomes due, relative to now.
		dueIn     time.Duration
		writeTook time.Duration
		wantFlip  bool
	}{
		{name: "the pass that opens the attempt flips the due block", dueIn: -time.Second, wantFlip: true},
		{name: "a new start leaves a future retry waiting", dueIn: time.Second},
		{name: "the retry becomes due while the instance write completes", dueIn: time.Second, writeTook: 2 * time.Second},
		{name: "an attempt opened once the block was due lands the owed flip", openedAgo: 5 * time.Second, dueIn: -10 * time.Second, wantFlip: true},
		{name: "an earlier start still belongs to the old attempt after the retry becomes due", openedAgo: 10 * time.Second, dueIn: -time.Second},
		{name: "an attempt open since before the failure leaves the block in Backoff", openedAgo: 10 * time.Minute, dueIn: 20 * time.Second},
	}
	for _, st := range stamps {
		for _, tc := range cases {
			t.Run(st.name+"/"+tc.name, func(t *testing.T) {
				row := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"}
				if tc.openedAgo > 0 {
					opened := metav1.NewTime(now.Add(-tc.openedAgo))
					row.Phase = types.InstancePhaseUpdating
					row.TargetRevision = target
					row.Operation = &types.InstanceOperation{
						ID: "update-0", Type: types.InstanceOperationUpdate, Step: st.step, TargetRevision: target,
						StartedAt: opened, LastProgressAt: opened, Deadline: metav1.NewTime(now.Add(time.Hour)),
					}
				}
				due := metav1.NewTime(now.Add(tc.dueIn))
				failed := metav1.NewTime(now.Add(-time.Minute))
				block := types.RetryBlock{TargetRevision: target, State: types.RetryBlockBackoff, AttemptsStarted: 1,
					NextRetryAt: &due, FirstFailureAt: &failed, LastFailureAt: &failed}
				clock := clocktesting.NewFakeClock(now)
				in := types.ReconcileInput{
					Clock: clock,
					MutateInstance: func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
						mutate(&row)
						clock.Step(tc.writeTook)
						return nil
					},
					MutateRetryBlock: func(_ context.Context, _ string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
						mutate(&block)
						return nil
					},
				}

				read := row
				if err := st.stamp(in, &read); err != nil {
					t.Fatalf("stamp: %v", err)
				}
				if flipped := block.State == types.RetryBlockRetryInProgress; flipped != tc.wantFlip {
					t.Fatalf("block state = %s, want flipped=%v", block.State, tc.wantFlip)
				}
				if block.AttemptsStarted != 1 {
					t.Fatalf("a stamp counts no failure, got AttemptsStarted=%d", block.AttemptsStarted)
				}
			})
		}
	}
}

// The stuck-pod stamp is decided on the pass's pod observation and applied
// to the fresh row, and it reads the row's phase and the blamed pod's
// incarnation alone: a row the restart pass promoted later in the same
// pass, Ready with the operation cleared at the incarnation the stuck pod
// carries, is stamped Failed like the Restarting row the observation
// showed. Only the deadline stamp withholds itself from a cleared
// operation.
//
// Cells: instance/Restart/Drain/pod.containersReady[source]/boundary@T-restart-stuck, instance/Restart/Drain/pod.containersReady[source]/boundary@T-restart-stuckgrace
func TestStampFailedOnStuckPod_LandsOnARowPromotedSinceTheObservation(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	termination := &types.InstanceTermination{PodName: "engine-0-default-0", Reason: "CrashLoopBackOff", Time: now}
	promoted := types.InstanceStatus{Index: 0, Incarnation: 2, Phase: types.InstancePhaseReady, ReadySince: &now}

	stuck := promoted
	if !StampFailedOnStuckPod(termination, 2)(&stuck) || stuck.Phase != types.InstancePhaseFailed || stuck.Operation != nil {
		t.Fatalf("row = %+v, want the promoted row stamped Failed with no operation: the stuck stamp does not read the cleared operation", stuck)
	}
	deadline := promoted
	if StampFailedKeepingOperation(termination)(&deadline) || deadline.Phase != types.InstancePhaseReady {
		t.Fatalf("row = %+v, want the deadline stamp withheld from a row whose operation the promote cleared", deadline)
	}
}

func TestReadyPromotions_RejectAnUnknownNamedRevision(t *testing.T) {
	for _, revision := range []string{"", "unnamed", "example-engine-"} {
		t.Run(revision, func(t *testing.T) {
			before := types.InstanceStatus{
				Index: 0, Phase: types.InstancePhaseRestarting, RunningRevision: "example-engine-v1",
				Operation: &types.InstanceOperation{ID: "restart-0", Type: types.InstanceOperationRestart},
			}
			row := Clone(before)
			if ReadyOnRevisionMutation(0, revision, time.Now()).Mutate(&row) || !reflect.DeepEqual(row, before) {
				t.Fatalf("unknown revision changed the row: %+v", row)
			}
			w := newRowWriter(before)
			if err := StampReadyOnRevision(context.Background(), w.input(time.Now()), 0, revision); !errors.Is(err, query.ErrRevisionUnknown) {
				t.Fatalf("StampReadyOnRevision error = %v, want unknown revision", err)
			}
			if err := StampReadyAtOrdinal(context.Background(), w.input(time.Now()), 0, revision, 1); !errors.Is(err, query.ErrRevisionUnknown) {
				t.Fatalf("StampReadyAtOrdinal error = %v, want unknown revision", err)
			}
			if w.writes != 0 || !reflect.DeepEqual(w.rows[0], before) {
				t.Fatalf("rejected promotion wrote status: %+v", w.rows[0])
			}
		})
	}
}

func TestEnterReady_UnknownRevisionLeavesLegacyReadyAndNewRowsUntouched(t *testing.T) {
	for _, phase := range []types.InstancePhase{types.InstancePhaseCreating, types.InstancePhaseRestarting, types.InstancePhaseReady} {
		t.Run(string(phase), func(t *testing.T) {
			before := types.InstanceStatus{Index: 0, Phase: phase}
			row := before
			if EnterReady(&row, time.Now()) || !reflect.DeepEqual(row, before) {
				t.Fatalf("unknown revision changed the row: %+v", row)
			}
		})
	}
}

// TestFailedWriteHelpers_RetireThePlacementWait: the helpers every Failed
// write that keeps the operation goes through retire the attempt's
// placement wait in that same write, so the attempt after it waits on its
// own clock; a row with nothing recorded is left alone.
func TestFailedWriteHelpers_RetireThePlacementWait(t *testing.T) {
	waiting := func() types.InstanceStatus {
		row := fixture.RowWithOperation(0, types.InstancePhaseUpdating)
		since := metav1.NewTime(time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC))
		row.Operation.PlacementWaitSince = &since
		return row
	}

	kept := waiting()
	if op := keepOperationWithoutDeadline(&kept); op.PlacementWaitSince != nil || !op.Deadline.IsZero() {
		t.Errorf("keepOperationWithoutDeadline: operation = %+v, want the deadline and the placement wait cleared", op)
	}

	cleared := waiting()
	if !clearPlacementWait(&cleared) || cleared.Operation.PlacementWaitSince != nil {
		t.Errorf("clearPlacementWait: operation = %+v, want the placement wait retired", cleared.Operation)
	}
	if clearPlacementWait(&cleared) {
		t.Error("clearPlacementWait reported a change on a row with nothing recorded")
	}
	if ClearPlacementWaitMutation()(&cleared) {
		t.Error("ClearPlacementWaitMutation reported a change on a row with nothing recorded")
	}
}

// EnterReady writes the Ready time at whole seconds, the precision the
// apiserver stores it with, so the row the pass holds is the row it reads
// back and the write that records a promotion stores the time as the status
// at rest does.
func TestEnterReady_WritesAWholeSecond(t *testing.T) {
	now := time.Date(2026, time.September, 21, 10, 11, 12, 845678901, time.UTC)
	row := &types.InstanceStatus{Phase: types.InstancePhaseCreating, RunningRevision: "rev-a"}
	if !EnterReady(row, now) {
		t.Fatal("EnterReady refused a row with a named running revision")
	}
	want := now.Truncate(time.Second)
	if row.ReadySince == nil || !row.ReadySince.Time.Equal(want) || row.ReadySince.Nanosecond() != 0 {
		t.Fatalf("ReadySince = %v, want %v with no sub-second part", row.ReadySince, want)
	}
}

// A pass that found a repair open on its copy of the rows goes on with
// it only while the live row still carries it: a row promoted, ended or
// taken by a roll since is read as not open and left as it is, and the
// read writes nothing in any case.
func TestResumeRestarting_LeavesARowThatMovedOnAlone(t *testing.T) {
	now := time.Date(2026, time.November, 10, 0, 0, 0, 0, time.UTC)
	openRepair := &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain}
	openRecreate := &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "rev-b"}
	cases := []struct {
		name string
		row  types.InstanceStatus
		open bool
	}{
		{"still open", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseRestarting, RunningRevision: "rev-a", Operation: openRepair}, true},
		{"promoted since", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"}, false},
		{"ended since", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseFailed, RunningRevision: "rev-a", Operation: openRepair}, false},
		{"taken by a roll", types.InstanceStatus{Index: 0, Incarnation: 4, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b", Operation: openRecreate}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newRowWriter(tc.row)
			set, open, err := ResumeRestarting(context.Background(), w.input(now), 0)
			if err != nil {
				t.Fatal(err)
			}
			if open != tc.open || set != tc.row.Incarnation {
				t.Errorf("open=%t set=%d, want open=%t set=%d", open, set, tc.open, tc.row.Incarnation)
			}
			if w.writes != 0 || w.rows[0].Phase != tc.row.Phase || w.rows[0].Incarnation != tc.row.Incarnation {
				t.Errorf("the read wrote: writes=%d row=%+v", w.writes, w.rows[0])
			}
		})
	}
}

// A pass that found a recreate open on its copy of the row goes on with
// it only while the live row still carries it: the same attempt toward
// the target goes on with nothing written, one toward another revision
// is retargeted at the next set number, and a row promoted or ended
// since is read as not open and left as it is. The first pass still
// opens the attempt on a Ready row.
func TestResumeRecreating_LeavesARowThatMovedOnAlone(t *testing.T) {
	now := time.Date(2026, time.November, 10, 0, 0, 0, 0, time.UTC)
	openRecreate := func(target string) *types.InstanceOperation {
		return &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: target}
	}
	cases := []struct {
		name   string
		row    types.InstanceStatus
		open   bool
		set    int64
		writes int
	}{
		{"still open", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-b", Operation: openRecreate("rev-b")}, true, 3, 0},
		{"open toward an older target", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseUpdating, TargetRevision: "rev-a", Operation: openRecreate("rev-a")}, true, 4, 1},
		{"promoted since", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseReady, RunningRevision: "rev-b"}, false, 3, 0},
		{"ended since", types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseFailed, TargetRevision: "rev-b", Operation: openRecreate("rev-b")}, false, 3, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newRowWriter(tc.row)
			set, open, err := ResumeRecreating(context.Background(), w.input(now), 0, "rev-b", "revision rev-a -> rev-b", types.UpdateStrategyRecreatePod, time.Hour, false)
			if err != nil {
				t.Fatal(err)
			}
			if open != tc.open || set != tc.set || w.writes != tc.writes {
				t.Errorf("open=%t set=%d writes=%d, want open=%t set=%d writes=%d; row=%+v", open, set, w.writes, tc.open, tc.set, tc.writes, w.rows[0])
			}
		})
	}
	w := newRowWriter(types.InstanceStatus{Index: 0, Incarnation: 3, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"})
	set, err := StampRecreating(context.Background(), w.input(now), 0, "rev-b", "revision rev-a -> rev-b", types.UpdateStrategyRecreatePod, time.Hour, false)
	if err != nil || set != 4 || w.writes != 1 || w.rows[0].Phase != types.InstancePhaseUpdating {
		t.Errorf("the first pass on a Ready row: set=%d err=%v writes=%d row=%+v, want the attempt opened at set 4", set, err, w.writes, w.rows[0])
	}
}

// A retry becomes due at its recorded time. A record without a retry time is due immediately.
func TestRetryBlockStartAttemptAt_MovesOnlyADueBackoff(t *testing.T) {
	due := time.Date(2026, time.November, 10, 12, 0, 0, 0, time.UTC)
	retryAt := metav1.NewTime(due)
	cases := []struct {
		name  string
		block types.RetryBlock
		at    time.Time
		moved bool
	}{
		{"before its retry time", types.RetryBlock{State: types.RetryBlockBackoff, AttemptsStarted: 2, NextRetryAt: &retryAt}, due.Add(-time.Minute), false},
		{"one second before", types.RetryBlock{State: types.RetryBlockBackoff, AttemptsStarted: 2, NextRetryAt: &retryAt}, due.Add(-time.Second), false},
		{"at its retry time", types.RetryBlock{State: types.RetryBlockBackoff, AttemptsStarted: 2, NextRetryAt: &retryAt}, due, true},
		{"after its retry time", types.RetryBlock{State: types.RetryBlockBackoff, AttemptsStarted: 2, NextRetryAt: &retryAt}, due.Add(time.Minute), true},
		{"no retry time", types.RetryBlock{State: types.RetryBlockBackoff, AttemptsStarted: 1}, due.Add(-time.Hour), true},
		{"already in progress", types.RetryBlock{State: types.RetryBlockRetryInProgress, AttemptsStarted: 2, NextRetryAt: &retryAt}, due.Add(time.Minute), false},
		{"held", types.RetryBlock{State: types.RetryBlockHeld, AttemptsStarted: 3}, due.Add(time.Minute), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			block := tc.block
			var got types.RetryBlockDisposition
			input := types.ReconcileInput{
				Clock: clocktesting.NewFakeClock(tc.at),
				MutateRetryBlock: func(_ context.Context, rev string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
					if rev != "rev-b" {
						t.Fatalf("retry write targeted %q, want rev-b", rev)
					}
					got = mutate(&block)
					return nil
				},
			}
			if err := RetryBlockAttemptStarted(t.Context(), input, "rev-b"); err != nil {
				t.Fatal(err)
			}
			want, change := tc.block, types.RetryBlockUnchanged
			if tc.moved {
				want.State, change = types.RetryBlockRetryInProgress, types.RetryBlockPersist
			}
			if got != change || !reflect.DeepEqual(block, want) {
				t.Fatalf("retry write = %v, %+v. Want %v, %+v", got, block, change, want)
			}
		})
	}
}

// A ready instance on the requested revision can keep its existing status.

// The reading a pass takes before it builds a Ready mutation: whether the
// mutation would leave the row as it is. It must agree with the mutation
// on every row and every revision, so the pass never drops a finish the
// writer would have committed and never tries one it would not.

const (
	unchangedRevisionA = "example-engine-0a1b2c3d"
	unchangedRevisionB = "example-engine-4e5f6a7b"
)

// readyUnchangedPictures are the rows the reading is asked about, with the
// revision asked and the answer.
func readyUnchangedPictures() []struct {
	name string
	row  *types.InstanceStatus
	rev  string
	want bool
} {
	now := metav1.NewTime(time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC))
	ready := func(rev string) *types.InstanceStatus {
		return &types.InstanceStatus{Index: 3, Phase: types.InstancePhaseReady, RunningRevision: rev, ReadySince: &now}
	}
	withOperation := ready(unchangedRevisionA)
	withOperation.Operation = &types.InstanceOperation{ID: "create-3", Type: types.InstanceOperationCreate}
	withTarget := ready(unchangedRevisionA)
	withTarget.TargetRevision = unchangedRevisionA
	return []struct {
		name string
		row  *types.InstanceStatus
		rev  string
		want bool
	}{
		{"Ready on the revision asked", ready(unchangedRevisionA), unchangedRevisionA, true},
		{"Ready on another revision", ready(unchangedRevisionA), unchangedRevisionB, false},
		{"Ready with an operation still open", withOperation, unchangedRevisionA, false},
		{"Ready still naming a target", withTarget, unchangedRevisionA, false},
		{"Creating on the revision asked", &types.InstanceStatus{Index: 3, Phase: types.InstancePhaseCreating, TargetRevision: unchangedRevisionA}, unchangedRevisionA, false},
		{"Failed on the revision asked", &types.InstanceStatus{Index: 3, Phase: types.InstancePhaseFailed, RunningRevision: unchangedRevisionA}, unchangedRevisionA, false},
		{"Pending on the revision asked", &types.InstanceStatus{Index: 3, Phase: types.InstancePhasePending, RunningRevision: unchangedRevisionA}, unchangedRevisionA, false},
		{"Restarting on the revision asked", &types.InstanceStatus{Index: 3, Phase: types.InstancePhaseRestarting, RunningRevision: unchangedRevisionA}, unchangedRevisionA, false},
		{"no row", nil, unchangedRevisionA, false},
		{"an empty row", &types.InstanceStatus{Index: 3}, unchangedRevisionA, false},
		{"no revision asked of a Ready row", ready(unchangedRevisionA), "", true},
		{"no revision asked of no row", nil, "", true},
		{"a revision with no hash asked", ready("unnamed"), "unnamed", true},
	}
}

// TestReadyOnRevisionUnchanged_OnEveryPicture holds the reading on each
// picture and holds it to the mutation: the mutation reports a change
// exactly when the reading says the row would change, and leaves the row
// as it was otherwise.
func TestReadyOnRevisionUnchanged_OnEveryPicture(t *testing.T) {
	now := time.Date(2026, time.January, 1, 12, 30, 0, 0, time.UTC)
	for _, pic := range readyUnchangedPictures() {
		t.Run(pic.name, func(t *testing.T) {
			if got := ReadyOnRevisionUnchanged(pic.row, pic.rev); got != pic.want {
				t.Fatalf("ReadyOnRevisionUnchanged(%+v, %q) = %t, want %t", pic.row, pic.rev, got, pic.want)
			}
			tried := types.InstanceStatus{Index: 3}
			if pic.row != nil {
				tried = Clone(*pic.row)
			}
			before := Clone(tried)
			changed := ReadyOnRevisionMutation(3, pic.rev, now).Mutate(&tried)
			if changed == pic.want {
				t.Fatalf("the mutation reported changed=%t where the reading said unchanged=%t", changed, pic.want)
			}
			if !changed && !reflect.DeepEqual(tried, before) {
				t.Fatalf("the mutation reported no change and left the row as %+v, was %+v", tried, before)
			}
		})
	}
}

// TestReadyOnRevisionUnchanged_AgreesWithTheMutationOnRandomRows holds the
// reading to the mutation over random rows and revisions: the mutation
// changes a row exactly when the reading says so, an unchanged row is left
// as it was, and a changed one reads Ready on the revision with no
// operation and no target afterwards.
func TestReadyOnRevisionUnchanged_AgreesWithTheMutationOnRandomRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 1106))
	now := time.Date(2026, time.January, 1, 12, 30, 0, 0, time.UTC)
	revisions := []string{"", unchangedRevisionA, unchangedRevisionB, "unnamed", "example-engine-"}
	var unchanged, changed, noRow int
	for draw := 0; draw < 250000; draw++ {
		rev := revisions[rng.IntN(len(revisions))]
		row := randomReadyUnchangedRow(rng, revisions)
		if row == nil {
			noRow++
		}
		want := ReadyOnRevisionUnchanged(row, rev)
		tried := types.InstanceStatus{Index: 3}
		if row != nil {
			tried = Clone(*row)
		}
		before := Clone(tried)
		got := ReadyOnRevisionMutation(3, rev, now).Mutate(&tried)
		if got == want {
			t.Fatalf("draw %d: row %+v rev %q: the mutation reported changed=%t where the reading said unchanged=%t", draw, row, rev, got, want)
		}
		if want {
			unchanged++
			if !reflect.DeepEqual(tried, before) {
				t.Fatalf("draw %d: an unchanged row was written: %+v, was %+v", draw, tried, before)
			}
			continue
		}
		changed++
		if tried.Phase != types.InstancePhaseReady || tried.RunningRevision != rev || tried.Operation != nil || tried.TargetRevision != "" {
			t.Fatalf("draw %d: a changed row reads %+v, want Ready on %q with no operation and no target", draw, tried, rev)
		}
	}
	t.Logf("250,000 draws: %d unchanged, %d changed, %d with no row", unchanged, changed, noRow)
}

// randomReadyUnchangedRow is nil one draw in eight, else a row in any
// phase, on any of the revisions or none, with or without an operation, a
// target and a Ready time.
func randomReadyUnchangedRow(rng *rand.Rand, revisions []string) *types.InstanceStatus {
	if rng.IntN(8) == 0 {
		return nil
	}
	phases := []types.InstancePhase{"", types.InstancePhasePending, types.InstancePhaseCreating, types.InstancePhaseReady, types.InstancePhaseUpdating,
		types.InstancePhaseRestarting, types.InstancePhaseMigrating, types.InstancePhaseFailed, types.InstancePhaseDeleting}
	row := &types.InstanceStatus{Index: int32(rng.IntN(5)), Incarnation: int64(rng.IntN(3)), Phase: phases[rng.IntN(len(phases))],
		RunningRevision: revisions[rng.IntN(len(revisions))], Admitted: rng.IntN(2) == 0}
	if rng.IntN(2) == 0 {
		row.TargetRevision = revisions[rng.IntN(len(revisions))]
	}
	if rng.IntN(2) == 0 {
		at := metav1.NewTime(time.Date(2026, time.January, 1, 11, rng.IntN(60), 0, 0, time.UTC))
		row.ReadySince = &at
	}
	if rng.IntN(3) == 0 {
		kinds := []types.InstanceOperationType{types.InstanceOperationCreate, types.InstanceOperationUpdate, types.InstanceOperationRestart, types.InstanceOperationMigrate, types.InstanceOperationDelete}
		row.Operation = &types.InstanceOperation{ID: fmt.Sprintf("op-%d", rng.IntN(100)), Type: kinds[rng.IntN(len(kinds))], TargetRevision: revisions[rng.IntN(len(revisions))]}
	}
	return row
}

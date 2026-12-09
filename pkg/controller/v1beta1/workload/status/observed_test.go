package status

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The waiting token is written only for an owner the authority may speak
// for, and only when its precedence rule takes the row.
func TestRecordWaiting_IncumbentTokenIsKeptUnlessOutranked(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	anyOwner := func(types.RowOwner) bool { return true }
	firstWriterWins := func(token, current string) bool { return current == "" || current == token }

	w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseUpdating))
	entered, held, err := RecordWaiting(context.Background(), w.input(now), 0, "Unschedulable", anyOwner, firstWriterWins, nil, nil)
	if err != nil || !entered || !held {
		t.Fatalf("mark = entered:%v held:%v err:%v", entered, held, err)
	}
	entered, held, err = RecordWaiting(context.Background(), w.input(now), 0, "Unschedulable", anyOwner, firstWriterWins, nil, nil)
	if err != nil || entered || !held {
		t.Fatalf("re-mark = entered:%v held:%v err:%v — the edge fires once, the hold stands", entered, held, err)
	}

	noOwner := func(types.RowOwner) bool { return false }
	_, held, err = RecordWaiting(context.Background(), w.input(now), 0, "QuotaExceeded", noOwner, firstWriterWins, nil, nil)
	if err != nil || held {
		t.Fatalf("an authority refused by its own owner rule must not hold: held=%v err=%v", held, err)
	}

	if err := ReleaseWaiting(context.Background(), w.input(now), 0, "QuotaExceeded", false); err != nil {
		t.Fatal(err)
	}
	if w.rows[0].Operation.Waiting != "Unschedulable" {
		t.Fatal("releasing another authority's token must leave the incumbent alone")
	}
	if err := ReleaseWaiting(context.Background(), w.input(now), 0, "Unschedulable", false); err != nil {
		t.Fatal(err)
	}
	if w.rows[0].Operation.Waiting != "" {
		t.Fatalf("waiting = %q, want released", w.rows[0].Operation.Waiting)
	}
}

// A wait's reading lands on a row whose record names no container: a
// row created waiting, or one whose record is an earlier wait. It never
// replaces a record that names a container: that record is the death of
// the set before the attempt, which the retry schedule reads to count the
// rebuilt set's death, while the wait is reported by the token. Observing
// the same wait again on either row writes nothing.
func TestRecordWaiting_WaitReadingNeverReplacesAnExitRecord(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	anyOwner := func(types.RowOwner) bool { return true }
	firstWriterWins := func(token, current string) bool { return current == "" || current == token }
	exitCode := int32(1)
	exit := &types.InstanceTermination{PodName: "engine-0", ContainerName: "main", Reason: "Error", ExitCode: &exitCode, Time: metav1.NewTime(now.Add(-time.Minute))}
	wait := &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Message: "0/4 nodes are available", Time: metav1.NewTime(now)}
	laterWait := &types.InstanceTermination{PodName: "engine-0", Reason: "NodeUnknown", Time: metav1.NewTime(now.Add(time.Minute))}

	// A record naming no container is replaced by the wait's reading.
	w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseRestarting))
	entered, held, err := RecordWaiting(context.Background(), w.input(now), 0, "Unschedulable", anyOwner, firstWriterWins, wait, nil)
	if err != nil || !entered || !held {
		t.Fatalf("mark = entered:%v held:%v err:%v", entered, held, err)
	}
	if got := w.rows[0].LastFailure; got == nil || got.Reason != "Unschedulable" {
		t.Fatalf("lastFailure = %+v, want the wait's reading on a row with no exit record", got)
	}
	writes := w.writes
	entered, held, err = RecordWaiting(context.Background(), w.input(now), 0, "Unschedulable", anyOwner, firstWriterWins, wait, nil)
	if err != nil || entered || !held || w.writes != writes {
		t.Fatalf("re-mark = entered:%v held:%v writes:%d err:%v — the same wait writes nothing", entered, held, w.writes-writes, err)
	}
	if _, _, err := RecordWaiting(context.Background(), w.input(now), 0, "NodeUnknown", anyOwner, func(string, string) bool { return true }, laterWait, nil); err != nil {
		t.Fatal(err)
	}
	if got := w.rows[0].LastFailure; got == nil || got.Reason != "NodeUnknown" {
		t.Fatalf("lastFailure = %+v, want a later wait's reading over an earlier wait's", got)
	}

	// A record naming a container stays beside the token.
	row := fixture.RowWithOperation(1, types.InstancePhaseRestarting)
	row.LastFailure = exit
	w = newRowWriter(row)
	entered, held, err = RecordWaiting(context.Background(), w.input(now), 1, "Unschedulable", anyOwner, firstWriterWins, wait, nil)
	if err != nil || !entered || !held {
		t.Fatalf("mark = entered:%v held:%v err:%v", entered, held, err)
	}
	if got := w.rows[1].Operation.Waiting; got != "Unschedulable" {
		t.Fatalf("waiting = %q, want the token recorded beside the exit record", got)
	}
	if got := w.rows[1].LastFailure; got == nil || got.ContainerName != "main" || got.Reason != "Error" || !got.Time.Equal(&exit.Time) {
		t.Fatalf("lastFailure = %+v, want the exit record kept as it was", got)
	}
	writes = w.writes
	entered, held, err = RecordWaiting(context.Background(), w.input(now), 1, "Unschedulable", anyOwner, firstWriterWins, wait, nil)
	if err != nil || entered || !held || w.writes != writes {
		t.Fatalf("re-mark = entered:%v held:%v writes:%d err:%v — the kept record is not rewritten pass after pass", entered, held, w.writes-writes, err)
	}
	if err := ReleaseWaiting(context.Background(), w.input(now), 1, "Unschedulable", false); err != nil {
		t.Fatal(err)
	}
	if got := w.rows[1].LastFailure; got == nil || got.ContainerName != "main" {
		t.Fatalf("lastFailure = %+v after the release, want the exit record still there for the retry schedule", got)
	}
}

// Evidence is compared by which pod is held, why, and since when — never
// by its message, which moves on every pass.
func TestSameEvidence_KeysOnTheMoment(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	recorded := &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Message: "3 nodes", Time: at}
	moved := &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Message: "7 nodes", Time: at}
	later := &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Time: metav1.NewTime(at.Add(time.Minute))}

	if !sameEvidence(recorded, moved) {
		t.Fatal("a changed message is the same hold")
	}
	if sameEvidence(recorded, later) {
		t.Fatal("a fresh moment is a fresh episode")
	}
	if !sameEvidence(nil, nil) {
		t.Fatal("no evidence to compare leaves the token to decide")
	}
	if sameEvidence(nil, recorded) {
		t.Fatal("an unrecorded hold is not the recorded one")
	}
}

// The refresh lands only on a Failed row still carrying the generic
// reason, and keeps the recorded time; a row that has since left Failed
// or named a concrete cause of its own keeps what it has.
func TestRecordRefreshedFailure_ReplacesOnlyTheGenericReasonInPlace(t *testing.T) {
	failedAt := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	const generic = "DeadlineExceeded"
	concrete := &types.InstanceTermination{PodName: "engine-0", ContainerName: "main", Reason: "CrashLoopBackOff", Time: metav1.NewTime(failedAt.Add(time.Hour))}
	refresh := RecordRefreshedFailure(concrete, generic)

	row := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseFailed, LastFailure: &types.InstanceTermination{Reason: generic, Time: failedAt}}
	if !refresh(&row) {
		t.Fatal("a Failed row on the generic reason must be refreshed")
	}
	if row.LastFailure.Reason != "CrashLoopBackOff" || row.LastFailure.PodName != "engine-0" || !row.LastFailure.Time.Equal(&failedAt) {
		t.Fatalf("LastFailure = %+v, want the concrete cause at the original time", row.LastFailure)
	}
	if refresh(&row) {
		t.Fatal("a concrete reason already on the record must not be replaced")
	}

	notFailed := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, LastFailure: &types.InstanceTermination{Reason: generic, Time: failedAt}}
	if refresh(&notFailed) {
		t.Fatal("a row that left Failed must keep what it has")
	}
	noRecord := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseFailed}
	if refresh(&noRecord) {
		t.Fatal("a row with no record has nothing to refresh")
	}
}

// The refusal carrier records the moment and nothing else, and both
// edges are idempotent.
func TestRecordCapacityRefusal_ReportsOnlyTheFirstRefusal(t *testing.T) {
	now := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseCreating))

	w.rows[0].Operation.Waiting = types.WaitingReasonUnschedulable
	recorded, incumbent, err := RecordCapacityRefusal(context.Background(), w.input(now), 0)
	if err != nil || !recorded {
		t.Fatalf("record = %v, %v", recorded, err)
	}
	if incumbent != types.WaitingReasonUnschedulable {
		t.Fatalf("incumbent = %q, want the token the row reported when the refusal landed", incumbent)
	}
	if at := w.rows[0].Operation.CapacityRefusedAt; at == nil || !at.Time.Equal(now) {
		t.Fatalf("refusedAt = %v, want %v", at, now)
	}
	recorded, _, err = RecordCapacityRefusal(context.Background(), w.input(now), 0)
	if err != nil || recorded {
		t.Fatalf("re-record = %v, %v — the edge fires once", recorded, err)
	}

	if err := ClearCapacityRefusal(context.Background(), w.input(now), 0); err != nil {
		t.Fatal(err)
	}
	if w.rows[0].Operation.CapacityRefusedAt != nil {
		t.Fatal("completion must retire the record")
	}
	before := w.writes
	if err := ClearCapacityRefusal(context.Background(), w.input(now), 0); err != nil {
		t.Fatal(err)
	}
	if w.writes != before {
		t.Fatal("clearing an absent record must write nothing")
	}
}

// The note writes: recorded once on a Ready, operation-free row, cleared
// exactly on a row of any phase with the record's time kept; others stay.
//
// Cells: instance/Ready/gate.deny[Held]/before
func TestCrashLoopNote_RecordedOnceAndCleared(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC))
	const note = "crash loop on a held revision"
	rows := map[int32]*types.InstanceStatus{
		0: {Index: 0, Phase: types.InstancePhaseReady, LastFailure: &types.InstanceTermination{PodName: "p-0", Reason: "Error", Message: "back-off", Time: at}},
		1: {Index: 1, Phase: types.InstancePhaseReady, LastFailure: &types.InstanceTermination{PodName: "p-1", Reason: "Error", Time: at}},
		2: {Index: 2, Phase: types.InstancePhaseFailed, LastFailure: &types.InstanceTermination{PodName: "p-2", Reason: "Error", Message: "back-off; " + note, Time: at}},
		3: {Index: 3, Phase: types.InstancePhaseReady, LastFailure: &types.InstanceTermination{PodName: "p-3", Reason: "Error", Message: "back-off", Time: at},
			Operation: &types.InstanceOperation{ID: "u-1", Type: types.InstanceOperationUpdate}},
		4: {Index: 4, Phase: types.InstancePhaseReady},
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
	ctx := context.Background()
	for _, idx := range []int32{0, 0, 1, 3, 4} {
		if err := RecordCrashLoopNote(ctx, input, idx, note); err != nil {
			t.Fatalf("RecordCrashLoopNote(%d): %v", idx, err)
		}
	}
	if writes != 2 {
		t.Fatalf("writes = %d, want one per row that takes the note", writes)
	}
	if rows[0].LastFailure.Message != "back-off; "+note || !FailureNoted(rows[0], note) {
		t.Fatalf("row 0 = %+v, want the note appended once", rows[0].LastFailure)
	}
	if rows[1].LastFailure.Message != note {
		t.Fatalf("row 1 = %+v, want the note as the whole message", rows[1].LastFailure)
	}
	if rows[3].LastFailure.Message != "back-off" || rows[4].LastFailure != nil {
		t.Fatalf("a row an operation claims, or with no record, must be untouched: %+v %+v", rows[3], rows[4])
	}

	writes = 0
	for _, idx := range []int32{0, 0, 1, 2, 3, 4} {
		if err := ClearCrashLoopNote(ctx, input, idx, note); err != nil {
			t.Fatalf("ClearCrashLoopNote(%d): %v", idx, err)
		}
	}
	if writes != 3 {
		t.Fatalf("writes = %d, want one per row that carried the note", writes)
	}
	for idx, want := range map[int32]string{0: "back-off", 1: "", 2: "back-off"} {
		if got := rows[idx].LastFailure; got.Message != want || !got.Time.Equal(&at) || FailureNoted(rows[idx], note) {
			t.Fatalf("row %d after the clear = %+v, want message %q with the time kept", idx, got, want)
		}
	}
	if rows[2].Phase != types.InstancePhaseFailed {
		t.Fatalf("the clear touches nothing but the message; row 2 = %+v", rows[2])
	}
}

// TestRecordWaiting_PlacementSince_RecordedOnceWithTheHold: a placement
// wait start rides on the hold's own write, is recorded once and kept
// after, and is recorded even when another authority holds the token,
// because the wait belongs to the attempt.
func TestRecordWaiting_PlacementSince_RecordedOnceWithTheHold(t *testing.T) {
	now := time.Date(2026, time.October, 22, 20, 15, 0, 0, time.UTC)
	anyOwner := func(types.RowOwner) bool { return true }
	firstWriterWins := func(token, current string) bool { return current == "" || current == token }
	start := metav1.NewTime(now.Add(-time.Minute))
	later := metav1.NewTime(now)

	w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseUpdating))
	if _, _, err := RecordWaiting(context.Background(), w.input(now), 0, "NodeUnknown", anyOwner, firstWriterWins, nil, &start); err != nil {
		t.Fatal(err)
	}
	if got := w.rows[0].Operation.PlacementWaitSince; got == nil || !got.Equal(&start) || w.writes != 1 {
		t.Fatalf("placement wait = %v after %d writes, want %v in the one write that records the hold", got, w.writes, start)
	}
	if _, _, err := RecordWaiting(context.Background(), w.input(now), 0, "NodeUnknown", anyOwner, firstWriterWins, nil, &later); err != nil {
		t.Fatal(err)
	}
	if got := w.rows[0].Operation.PlacementWaitSince; !got.Equal(&start) || w.writes != 1 {
		t.Fatalf("placement wait = %v after %d writes, want the first start kept and no write", got, w.writes)
	}

	held := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseUpdating))
	row := held.rows[0]
	row.Operation.Waiting = "QuotaExceeded"
	held.rows[0] = row
	_, isHeld, err := RecordWaiting(context.Background(), held.input(now), 0, "Unschedulable", anyOwner, firstWriterWins, nil, &start)
	if err != nil || isHeld {
		t.Fatalf("held = %v err = %v, want the incumbent token kept", isHeld, err)
	}
	if got := held.rows[0].Operation; got.Waiting != "QuotaExceeded" || got.PlacementWaitSince == nil || !got.PlacementWaitSince.Equal(&start) {
		t.Fatalf("operation = %+v, want the incumbent token kept and the start recorded", got)
	}
}

// TestReleaseWaiting_ClearPlacement_RetiresTheWaitInTheSameWrite: the
// release that ends a placement hold retires the attempt's placement wait
// in its own write once every pod runs on a node; a plain release leaves
// it.
func TestReleaseWaiting_ClearPlacement_RetiresTheWaitInTheSameWrite(t *testing.T) {
	now := time.Date(2026, time.October, 22, 20, 15, 0, 0, time.UTC)
	start := metav1.NewTime(now.Add(-time.Hour))
	seed := func() *rowWriter {
		w := newRowWriter(fixture.RowWithOperation(0, types.InstancePhaseUpdating))
		row := w.rows[0]
		row.Operation.Waiting = "Unschedulable"
		row.Operation.PlacementWaitSince = &start
		w.rows[0] = row
		return w
	}

	kept := seed()
	if err := ReleaseWaiting(context.Background(), kept.input(now), 0, "Unschedulable", false); err != nil {
		t.Fatal(err)
	}
	if got := kept.rows[0].Operation.PlacementWaitSince; got == nil {
		t.Fatal("a plain release retired the placement wait")
	}

	cleared := seed()
	if err := ReleaseWaiting(context.Background(), cleared.input(now), 0, "Unschedulable", true); err != nil {
		t.Fatal(err)
	}
	if got := cleared.rows[0].Operation; got.Waiting != "" || got.PlacementWaitSince != nil || cleared.writes != 1 {
		t.Fatalf("operation = %+v after %d writes, want the token and the placement wait retired in one write", got, cleared.writes)
	}
}

// waitingLockCase is one rule of the waiting write: the stored and observed
// rows, the report, and what the write must leave behind.
type waitingLockCase struct {
	name            string
	stored          types.InstanceStatus
	observed        *types.InstanceStatus
	observedMissing bool
	token           string
	mayOwn          func(types.RowOwner) bool
	takes           func(token, current string) bool
	reading         *types.InstanceTermination
	placementSince  *metav1.Time
	podWrite        *metav1.Condition
	wantEntered     bool
	wantHeld        bool
	wantWrites      int
	want            waitingWant
}

var waitingLockBase = time.Unix(0, 0).UTC()

var waitingLockWaitAt = metav1.NewTime(waitingLockBase)
var waitingLockExitAt = metav1.NewTime(waitingLockBase.Add(-time.Minute))

func waitReading() *types.InstanceTermination {
	return &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Message: "0 of 4 nodes have room", Time: waitingLockWaitAt}
}

func waitReadingWithNewMessage() *types.InstanceTermination {
	return &types.InstanceTermination{PodName: "engine-0", Reason: "Unschedulable", Message: "1 of 4 nodes have room", Time: waitingLockWaitAt}
}

func nodeReading() *types.InstanceTermination {
	return &types.InstanceTermination{PodName: "engine-0", Reason: "NodeUnknown", Message: "the node stopped reporting", Time: metav1.NewTime(waitingLockBase.Add(time.Minute))}
}

func admissionReading() *types.InstanceTermination {
	return &types.InstanceTermination{PodName: "engine-0", Reason: types.RejectionReasonAdmissionUnavailable, Message: "the webhook gave no answer", Time: waitingLockWaitAt}
}

func admissionReadingWithNewMessage() *types.InstanceTermination {
	return &types.InstanceTermination{PodName: "engine-0", Reason: types.RejectionReasonAdmissionUnavailable, Message: "the webhook still gives no answer", Time: waitingLockWaitAt}
}

func exitRecord() *types.InstanceTermination {
	code := int32(1)
	return &types.InstanceTermination{PodName: "engine-0", ContainerName: "main", Reason: "Error", ExitCode: &code, Message: "the container stopped with an error", Time: waitingLockExitAt}
}

func refusal(message string) metav1.Condition {
	return metav1.Condition{Type: types.InPlacePodWriteRefused, Status: metav1.ConditionTrue, Reason: "WriteRefused", Message: message, LastTransitionTime: waitingLockWaitAt}
}

func podWrite(message string) *metav1.Condition {
	written := refusal(message)
	return &written
}

func placeAt() *metav1.Time {
	at := metav1.NewTime(waitingLockBase.Add(-2 * time.Minute))
	return &at
}

func anyOwner(types.RowOwner) bool { return true }

func noOwner(types.RowOwner) bool { return false }

func takeAll(token, current string) bool { return true }

func firstWriterWins(token, current string) bool { return current == "" || current == token }

func waitingRow(waiting string) types.InstanceStatus {
	row := fixture.RowWithOperation(0, types.InstancePhaseUpdating)
	row.Operation.Waiting = waiting
	return row
}

func withFailure(row types.InstanceStatus, failure *types.InstanceTermination) types.InstanceStatus {
	row.LastFailure = failure
	return row
}

func withRefusal(row types.InstanceStatus, message string) types.InstanceStatus {
	row.Conditions = []metav1.Condition{refusal(message)}
	return row
}

func withPlacement(row types.InstanceStatus, since *metav1.Time) types.InstanceStatus {
	row.Operation.PlacementWaitSince = since
	return row
}

// A wait lands only on a row that can carry one and only when the
// precedence rule takes the token. A refused token still records the
// placement wait start, which belongs to the attempt.
func TestRecordWaitingWithPodWrite_LockEligibilityAndPrecedence(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:        "a row with no phase takes no wait",
			stored:      types.InstanceStatus{Index: 0, Operation: &types.InstanceOperation{ID: "operation-1", Type: types.InstanceOperationUpdate}},
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     waitReading(),
			wantHeld:    false,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{},
		},
		{
			name:        "a row with no operation takes no wait",
			stored:      types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating},
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     waitReading(),
			wantHeld:    false,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{noOperation: true},
		},
		{
			name:           "a row the authority may not speak for takes no wait",
			stored:         waitingRow(""),
			token:          types.WaitingReasonUnschedulable,
			mayOwn:         noOwner,
			takes:          takeAll,
			reading:        waitReading(),
			placementSince: placeAt(),
			wantHeld:       false,
			wantEntered:    false,
			wantWrites:     0,
			want:           waitingWant{},
		},
		{
			name:        "a token the precedence rule refuses writes nothing when no placement wait starts",
			stored:      waitingRow("QuotaExceeded"),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       firstWriterWins,
			reading:     waitReading(),
			wantHeld:    false,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: "QuotaExceeded"},
		},
		{
			name:           "a refused token still records the placement wait start",
			stored:         waitingRow("QuotaExceeded"),
			token:          types.WaitingReasonUnschedulable,
			mayOwn:         anyOwner,
			takes:          firstWriterWins,
			reading:        waitReading(),
			placementSince: placeAt(),
			wantHeld:       false,
			wantEntered:    false,
			wantWrites:     1,
			want:           waitingWant{waiting: "QuotaExceeded", placement: true},
		},
	}

	runWaitingLockCases(t, tests)
}

// A pod write for the current token waits when the stored request differs from the earlier read.
func TestRecordWaitingWithPodWrite_LockObservedRefusal(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:   "a pod write for the current token waits when the observed request differs from the stored one",
			stored: withFailure(withRefusal(waitingRow(types.RejectionReasonAdmissionUnavailable), "the first patch"), admissionReading()),
			observed: func() *types.InstanceStatus {
				row := withFailure(withRefusal(waitingRow(types.RejectionReasonAdmissionUnavailable), "the second patch"), admissionReading())
				return &row
			}(),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     admissionReading(),
			podWrite:    podWrite("the third patch"),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, failure: admissionReading(), refusalMessage: "the first patch", refusalSet: true},
		},
		{
			name:        "a pod write for the current token proceeds when the observed request matches the stored one",
			stored:      withFailure(withRefusal(waitingRow(types.RejectionReasonAdmissionUnavailable), "the first patch"), admissionReading()),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     admissionReadingWithNewMessage(),
			podWrite:    podWrite("the second patch"),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  1,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, failure: admissionReading(), refusalMessage: "the second patch", refusalSet: true},
		},
		{
			name:            "a pod write waits when the earlier read has no row but the stored row keeps a refusal",
			stored:          withRefusal(waitingRow(types.RejectionReasonAdmissionUnavailable), "the first patch"),
			observedMissing: true,
			token:           types.RejectionReasonAdmissionUnavailable,
			mayOwn:          anyOwner,
			takes:           takeAll,
			podWrite:        podWrite("the second patch"),
			wantHeld:        true,
			wantEntered:     false,
			wantWrites:      0,
			want:            waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, refusalMessage: "the first patch", refusalSet: true},
		},
		{
			name:   "a pod write for a new token proceeds even when the observed request differs from the stored one",
			stored: withRefusal(waitingRow(types.WaitingReasonUnschedulable), "the first patch"),
			observed: func() *types.InstanceStatus {
				row := withRefusal(waitingRow(types.WaitingReasonUnschedulable), "the second patch")
				return &row
			}(),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			podWrite:    podWrite("the third patch"),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, refusalMessage: "the third patch", refusalSet: true},
		},
	}

	runWaitingLockCases(t, tests)
}

// A fresh wait records the pod request beside the token; an unchanged wait rewrites nothing.
func TestRecordWaitingWithPodWrite_LockPodRequestBesideTheWait(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:        "a fresh wait records the pod request beside the token",
			stored:      waitingRow(""),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     admissionReading(),
			podWrite:    podWrite("the first patch"),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, failure: admissionReading(), refusalMessage: "the first patch", refusalSet: true},
		},
		{
			name:        "a fresh wait over an already recorded request records the token alone",
			stored:      withRefusal(waitingRow(""), "the first patch"),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			podWrite:    podWrite("the first patch"),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, refusalMessage: "the first patch", refusalSet: true},
		},
		{
			name:        "an unchanged wait with an unchanged request writes nothing",
			stored:      withFailure(withRefusal(waitingRow(types.WaitingReasonUnschedulable), "the first patch"), waitReading()),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     waitReading(),
			podWrite:    podWrite("the first patch"),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, failure: waitReading(), refusalMessage: "the first patch", refusalSet: true},
		},
	}

	runWaitingLockCases(t, tests)
}

// A new admission wait clears the stored request of the earlier write; other waits keep it.
func TestRecordWaitingWithPodWrite_LockAdmissionClearsTheEarlierRequest(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:        "a new admission wait clears the stored request of the earlier write",
			stored:      withRefusal(waitingRow(types.WaitingReasonUnschedulable), "the first patch"),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     admissionReading(),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, failure: admissionReading()},
		},
		{
			name:        "the same admission wait keeps the stored request",
			stored:      withFailure(withRefusal(waitingRow(types.RejectionReasonAdmissionUnavailable), "the first patch"), admissionReading()),
			token:       types.RejectionReasonAdmissionUnavailable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: types.RejectionReasonAdmissionUnavailable, failure: admissionReading(), refusalMessage: "the first patch", refusalSet: true},
		},
		{
			name:        "a non-admission wait keeps the stored request",
			stored:      withFailure(withRefusal(waitingRow(types.WaitingReasonUnschedulable), "the first patch"), waitReading()),
			token:       types.WaitingReasonNodeUnknown,
			mayOwn:      anyOwner,
			takes:       takeAll,
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonNodeUnknown, failure: waitReading(), refusalMessage: "the first patch", refusalSet: true},
		},
	}

	runWaitingLockCases(t, tests)
}

// A wait beside a container exit records the token and keeps the exit record.
func TestRecordWaitingWithPodWrite_LockExitRecordStays(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:        "a wait beside a container exit records the token and keeps the exit",
			stored:      withFailure(waitingRow(""), exitRecord()),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     waitReading(),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, failure: exitRecord()},
		},
		{
			name:        "the same wait beside a container exit writes nothing",
			stored:      withFailure(waitingRow(types.WaitingReasonUnschedulable), exitRecord()),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     waitReading(),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, failure: exitRecord()},
		},
	}

	runWaitingLockCases(t, tests)
}

// Each instance keeps its own refused request. Reads from the start of the pass keep their original values.
func TestRecordWaitingWithPodWriteUpdatesOnlyTheRequestedInstance(t *testing.T) {
	const token = types.RejectionReasonAdmissionUnavailable
	const pending = "drain the second pod"
	first := withRefusal(waitingRow(token), "drain the first pod")
	second := withRefusal(waitingRow(token), pending)
	second.Index = 1
	writer := newRowWriter(first, second)
	input := writer.input(waitingLockBase)

	request := podWrite("update the second pod")
	entered, held, writeError := RecordWaitingWithPodWrite(t.Context(), input, second.Index,
		token, anyOwner, takeAll, nil, nil, request)
	if writeError != nil || entered || !held || writer.writes != 1 {
		t.Fatalf("entered %v, held %v, writes %d, error %v, want false, true, 1, nil",
			entered, held, writer.writes, writeError)
	}
	if current := storedRefusal(writer.rows[second.Index]); current == nil || current.Message != request.Message {
		t.Fatalf("second instance holds %v, want %q", current, request.Message)
	}
	if other := storedRefusal(writer.rows[first.Index]); other == nil || other.Message != "drain the first pod" {
		t.Fatalf("first instance holds %v, want its original request", other)
	}
	if read := storedRefusal(*input.ObservedState.Instance(second.Index)); read == nil || read.Message != pending {
		t.Fatalf("earlier read holds %v, want %q", read, pending)
	}
}

// A wait reading replaces a record that names no container; no reading keeps the earlier one.
func TestRecordWaitingWithPodWrite_LockReadingReplacesTheRecord(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:        "a wait reading replaces a record that names no container",
			stored:      withFailure(waitingRow(types.WaitingReasonUnschedulable), waitReading()),
			token:       types.WaitingReasonNodeUnknown,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     nodeReading(),
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonNodeUnknown, failure: nodeReading()},
		},
		{
			name:        "a wait with no reading keeps the earlier record",
			stored:      withFailure(waitingRow(types.WaitingReasonUnschedulable), waitReading()),
			token:       types.WaitingReasonNodeUnknown,
			mayOwn:      anyOwner,
			takes:       takeAll,
			wantHeld:    true,
			wantEntered: true,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonNodeUnknown, failure: waitReading()},
		},
		{
			name:        "an exit reading over a wait record replaces it even for the same token",
			stored:      withFailure(waitingRow(types.WaitingReasonUnschedulable), waitReading()),
			token:       types.WaitingReasonUnschedulable,
			mayOwn:      anyOwner,
			takes:       takeAll,
			reading:     exitRecord(),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  1,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, failure: exitRecord()},
		},
	}

	runWaitingLockCases(t, tests)
}

// Two reports based on the same observation may replace a refused request only once.
func TestRecordWaitingWithPodWriteChecksEachReportAgainstTheEarlierRead(t *testing.T) {
	const token = types.RejectionReasonAdmissionUnavailable
	writer := newRowWriter(withRefusal(waitingRow(token), "drain the pod"))
	input := writer.input(waitingLockBase)
	for _, request := range []string{"update the template", "delete the pod"} {
		entered, held, writeError := RecordWaitingWithPodWrite(t.Context(), input, 0,
			token, anyOwner, takeAll, nil, nil, podWrite(request))
		if writeError != nil || entered || !held {
			t.Fatalf("report %q returned entered %v, held %v, error %v", request, entered, held, writeError)
		}
	}
	stored := storedRefusal(writer.rows[0])
	if writer.writes != 1 || stored == nil || stored.Message != "update the template" {
		t.Fatalf("after %d writes the row holds %v, want one write for the template update", writer.writes, stored)
	}
}

// The placement wait start is recorded once, even beside an unchanged wait or a refused token.
func TestRecordWaitingWithPodWrite_LockPlacementWaitStart(t *testing.T) {
	tests := []waitingLockCase{
		{
			name:           "an unchanged wait still records the placement wait start",
			stored:         withFailure(waitingRow(types.WaitingReasonUnschedulable), waitReading()),
			token:          types.WaitingReasonUnschedulable,
			mayOwn:         anyOwner,
			takes:          takeAll,
			reading:        waitReadingWithNewMessage(),
			placementSince: placeAt(),
			wantHeld:       true,
			wantEntered:    false,
			wantWrites:     1,
			want:           waitingWant{waiting: types.WaitingReasonUnschedulable, placement: true, failure: waitReading()},
		},
		{
			name:    "a later placement wait start never replaces the recorded one",
			stored:  withPlacement(withFailure(waitingRow(types.WaitingReasonUnschedulable), waitReading()), placeAt()),
			token:   types.WaitingReasonUnschedulable,
			mayOwn:  anyOwner,
			takes:   takeAll,
			reading: waitReading(),
			placementSince: func() *metav1.Time {
				at := metav1.NewTime(waitingLockBase)
				return &at
			}(),
			wantHeld:    true,
			wantEntered: false,
			wantWrites:  0,
			want:        waitingWant{waiting: types.WaitingReasonUnschedulable, placement: true, keepPlacement: placeAt(), failure: waitReading()},
		},
	}

	runWaitingLockCases(t, tests)
}

func runWaitingLockCases(t *testing.T, tests []waitingLockCase) {
	t.Helper()
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			writer := newRowWriter(testCase.stored)
			input := writer.input(waitingLockBase)
			switch {
			case testCase.observedMissing:
				input.ObservedState.InstanceStatuses = nil
			case testCase.observed != nil:
				input.ObservedState.InstanceStatuses = []types.InstanceStatus{*testCase.observed}
			}
			entered, held, writeError := RecordWaitingWithPodWrite(t.Context(), input, testCase.stored.Index,
				testCase.token, testCase.mayOwn, testCase.takes, testCase.reading, testCase.placementSince, testCase.podWrite)
			if writeError != nil {
				t.Fatal(writeError)
			}
			if entered != testCase.wantEntered || held != testCase.wantHeld || writer.writes != testCase.wantWrites {
				t.Fatalf("entered %v, held %v, writes %d, want %v, %v, %d",
					entered, held, writer.writes, testCase.wantEntered, testCase.wantHeld, testCase.wantWrites)
			}
			stored := writer.rows[testCase.stored.Index]
			testCase.want.check(t, stored, testCase.placementSince)
			checkWaitingCopies(t, stored, testCase.reading, testCase.placementSince, testCase.podWrite)
		})
	}
}

// waitingWant is the row a lock case expects after the waiting write:
// the token, whether the placement wait start is set, the LastFailure
// record, and the stored pod request by its message.
type waitingWant struct {
	waiting        string
	placement      bool
	keepPlacement  *metav1.Time
	failure        *types.InstanceTermination
	refusalMessage string
	refusalSet     bool
	noOperation    bool
}

func (want waitingWant) check(t *testing.T, got types.InstanceStatus, placementSince *metav1.Time) {
	t.Helper()
	if got.Operation == nil {
		if !want.noOperation {
			t.Fatalf("operation = nil, want waiting %q", want.waiting)
		}
		return
	}
	if want.noOperation {
		t.Fatalf("operation = %+v, want none", got.Operation)
	}
	if got.Operation.Waiting != want.waiting {
		t.Fatalf("waiting = %q, want %q", got.Operation.Waiting, want.waiting)
	}
	if placed := got.Operation.PlacementWaitSince != nil; placed != want.placement {
		t.Fatalf("placement wait set = %v, want %v", placed, want.placement)
	}
	placedWant := placementSince
	if want.keepPlacement != nil {
		placedWant = want.keepPlacement
	}
	if want.placement && placedWant != nil && !got.Operation.PlacementWaitSince.Equal(placedWant) {
		t.Fatalf("placement wait = %v, want %v", got.Operation.PlacementWaitSince, placedWant)
	}
	checkWaitingFailure(t, got.LastFailure, want.failure)
	refusal := storedRefusal(got)
	if !want.refusalSet {
		if refusal != nil {
			t.Fatalf("stored request = %+v, want none", refusal)
		}
		return
	}
	if refusal == nil {
		t.Fatalf("stored request = none, want message %q", want.refusalMessage)
	}
	if refusal.Message != want.refusalMessage || refusal.Status != metav1.ConditionTrue || refusal.Reason != "WriteRefused" {
		t.Fatalf("stored request = %+v, want message %q", refusal, want.refusalMessage)
	}
}

// storedRefusal is the pod request the row keeps, or nil when it keeps none.
func storedRefusal(row types.InstanceStatus) *metav1.Condition {
	for i := range row.Conditions {
		if row.Conditions[i].Type == types.InPlacePodWriteRefused {
			return &row.Conditions[i]
		}
	}
	return nil
}

func checkWaitingFailure(t *testing.T, got, want *types.InstanceTermination) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Fatalf("lastFailure = %+v, want none", got)
		}
		return
	}
	if got == nil {
		t.Fatalf("lastFailure = none, want %+v", want)
	}
	if got.PodName != want.PodName || got.ContainerName != want.ContainerName || got.Reason != want.Reason || got.Message != want.Message || !got.Time.Equal(&want.Time) {
		t.Fatalf("lastFailure = %+v, want %+v", got, want)
	}
	switch {
	case got.ExitCode == nil && want.ExitCode == nil:
	case got.ExitCode == nil || want.ExitCode == nil:
		t.Fatalf("lastFailure = %+v, want %+v", got, want)
	case *got.ExitCode != *want.ExitCode:
		t.Fatalf("lastFailure = %+v, want %+v", got, want)
	}
}

// The stored message and placement time must stay stable when the caller changes its inputs.
func checkWaitingCopies(t *testing.T, got types.InstanceStatus, reading *types.InstanceTermination, placementSince *metav1.Time, podWrite *metav1.Condition) {
	t.Helper()
	if reading != nil {
		before := ""
		if got.LastFailure != nil {
			before = got.LastFailure.Message
		}
		reading.Message = "changed after the write"
		if got.LastFailure != nil && got.LastFailure.Message != before {
			t.Fatalf("lastFailure follows the caller's reading, want the row's own copy")
		}
	}
	if placementSince != nil && got.Operation != nil && got.Operation.PlacementWaitSince != nil {
		before := *got.Operation.PlacementWaitSince
		placementSince.Time = placementSince.Add(2 * time.Hour)
		if !got.Operation.PlacementWaitSince.Equal(&before) {
			t.Fatalf("placement wait follows the caller's start, want the row's own copy")
		}
	}
	if podWrite != nil {
		podWrite.Message = "changed after the write"
		if refusal := storedRefusal(got); refusal != nil && refusal.Message == "changed after the write" {
			t.Fatalf("stored request follows the caller's request, want the row's own copy")
		}
	}
}

// A competing writer can save the same refused request or a different one before the retry.
func TestRecordWaitingWithPodWriteRetryKeepsTheNewerRequest(t *testing.T) {
	const token = types.RejectionReasonAdmissionUnavailable
	const requested = "drain the pod"
	for _, other := range []struct {
		name    string
		request string
		reading *types.InstanceTermination
	}{
		{"different request", "update the template", nil},
		{"same request", requested, admissionReading()},
	} {
		t.Run(other.name, func(t *testing.T) {
			observed := waitingRow("")
			stored := withFailure(withRefusal(waitingRow(token), other.request), other.reading)
			input := types.ReconcileInput{
				ObservedState: types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{observed}},
				MutateInstance: func(_ context.Context, _ int32, change func(*types.InstanceStatus) bool) error {
					proposal := Clone(observed)
					if !change(&proposal) {
						t.Fatal("the first attempt must propose the admission wait")
					}
					want := waitingWant{waiting: token, failure: other.reading, refusalSet: true, refusalMessage: requested}
					want.check(t, proposal, nil)
					// The proposed update conflicts. The second read sees what the other writer saved.
					retry := Clone(stored)
					if change(&retry) {
						t.Fatal("the retry proposed another status update")
					}
					return nil
				},
			}
			entered, held, writeError := RecordWaitingWithPodWrite(t.Context(), input, observed.Index,
				token, anyOwner, takeAll, other.reading, nil, podWrite(requested))
			if writeError != nil || entered || !held {
				t.Fatalf("entered %v, held %v, error %v, want false, true, nil", entered, held, writeError)
			}
		})
	}
}

func TestRecordWaitingWithPodWriteReturnsTheWriterError(t *testing.T) {
	for _, attempt := range []struct {
		name    string
		propose bool
		failure error
	}{
		{"read fails", false, types.ErrStatusOwnerGone},
		{"update fails", true, context.DeadlineExceeded},
	} {
		t.Run(attempt.name, func(t *testing.T) {
			row := waitingRow("")
			input := types.ReconcileInput{
				MutateInstance: func(_ context.Context, _ int32, change func(*types.InstanceStatus) bool) error {
					if attempt.propose && !change(&row) {
						t.Fatal("the status update must include the new wait")
					}
					return attempt.failure
				},
			}
			entered, held, writeError := RecordWaitingWithPodWrite(t.Context(), input, row.Index,
				types.RejectionReasonAdmissionUnavailable, anyOwner, takeAll, nil, nil, nil)
			if writeError != attempt.failure || entered != attempt.propose || held != attempt.propose {
				t.Fatalf("entered %v, held %v, error %v, want %v, %v, %v",
					entered, held, writeError, attempt.propose, attempt.propose, attempt.failure)
			}
		})
	}
}

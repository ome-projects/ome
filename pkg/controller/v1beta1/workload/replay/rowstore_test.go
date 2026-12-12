package replay_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// recordingSink captures the resolved writes a store reports, so a test
// asserts on the same stream a trace renders.
type recordingSink struct {
	rows      []replay.RowCommit
	blocks    []replay.RetryBlockCommit
	conflicts []replay.StatusConflict
}

func (s *recordingSink) RowCommitted(c replay.RowCommit) { s.rows = append(s.rows, c) }
func (s *recordingSink) StatusConflict(c replay.StatusConflict) {
	s.conflicts = append(s.conflicts, c)
}
func (s *recordingSink) RetryBlockCommitted(c replay.RetryBlockCommit) {
	s.blocks = append(s.blocks, c)
}

func setPhase(phase types.InstancePhase) func(*types.InstanceStatus) bool {
	return func(s *types.InstanceStatus) bool {
		if s.Phase == phase {
			return false
		}
		s.Phase = phase
		return true
	}
}

func TestRowStoreUpsertsAndReportsTheDiff(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore(nil, nil, sink)
	if err := store.MutateInstance(context.Background(), 0, setPhase(types.InstancePhaseCreating)); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	rows := store.Rows()
	if len(rows) != 1 || rows[0].Phase != types.InstancePhaseCreating {
		t.Fatalf("rows = %+v", rows)
	}
	if len(sink.rows) != 1 || sink.rows[0].Outcome != replay.PreconditionOK || sink.rows[0].Before != nil {
		t.Fatalf("commit = %+v", sink.rows)
	}
}

// TestRowStoreKeepsInsertionOrder pins the adapter's list shape: an
// existing slot keeps its position and a new index lands at the end, which
// is what an order-sensitive read in the engine sees.
func TestRowStoreKeepsInsertionOrder(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 5}, {Index: 2}}, nil, nil)
	if err := store.MutateInstance(context.Background(), 1, setPhase(types.InstancePhaseReady)); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	var got []int32
	for _, row := range store.Rows() {
		got = append(got, row.Index)
	}
	if len(got) != 3 || got[0] != 5 || got[1] != 2 || got[2] != 1 {
		t.Fatalf("order = %v, want [5 2 1]", got)
	}
}

func TestRowStoreReportsANoChangeMutation(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}}, nil, sink)
	if err := store.MutateInstance(context.Background(), 0, setPhase(types.InstancePhaseReady)); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	if len(sink.rows) != 1 || sink.rows[0].Outcome != replay.PreconditionNoChange {
		t.Fatalf("commit = %+v", sink.rows)
	}
}

// TestRowStorePreconditionDropsOnlyItsOwnMutation keeps the adapter's
// granularity: a per-mutation precondition is not a batch guard.
func TestRowStorePreconditionDropsOnlyItsOwnMutation(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}, {Index: 1}}, nil, sink)
	err := store.ApplyInstanceMutations(context.Background(), []types.InstanceMutation{
		{Index: 0, Precondition: func(*types.InstanceStatus) bool { return false }, Mutate: setPhase(types.InstancePhaseReady)},
		{Index: 1, Mutate: setPhase(types.InstancePhaseReady)},
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := store.Rows(); got[0].Phase != "" || got[1].Phase != types.InstancePhaseReady {
		t.Fatalf("rows = %+v", got)
	}
	if len(sink.rows) != 2 || sink.rows[0].Outcome != replay.PreconditionRejected || sink.rows[1].Outcome != replay.PreconditionOK {
		t.Fatalf("commits = %+v", sink.rows)
	}
}

// TestRowStoreBatchGuardRejectsEverything is the all-or-nothing contract a
// write-ahead mutation depends on.
func TestRowStoreBatchGuardRejectsEverything(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}, {Index: 1}}, nil, sink)
	err := store.ApplyInstanceMutations(context.Background(), []types.InstanceMutation{
		{Index: 0, BatchPrecondition: func(types.InstanceMutationSnapshot) bool { return false }, Mutate: setPhase(types.InstancePhaseReady)},
		{Index: 1, Mutate: setPhase(types.InstancePhaseReady)},
	})
	if !errors.Is(err, types.ErrStatusMutationPrecondition) {
		t.Fatalf("err = %v", err)
	}
	for _, row := range store.Rows() {
		if row.Phase != "" {
			t.Fatalf("a rejected batch wrote %+v", row)
		}
	}
	if len(sink.rows) != 2 {
		t.Fatalf("every mutation of a rejected batch is reported; got %+v", sink.rows)
	}
	for _, commit := range sink.rows {
		if commit.Outcome != replay.PreconditionBatchRejected {
			t.Fatalf("outcome = %q", commit.Outcome)
		}
	}
}

// TestRowStoreBatchGuardSeesTheOwner proves the guard is handed the owner
// identity a generation-skew check reads.
func TestRowStoreBatchGuardSeesTheOwner(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}}, nil, nil)
	store.SetOwner("owner-uid", 7)
	var seen types.InstanceMutationSnapshot
	err := store.ApplyInstanceMutations(context.Background(), []types.InstanceMutation{{
		Index: 0,
		BatchPrecondition: func(s types.InstanceMutationSnapshot) bool {
			seen = s
			return true
		},
		Mutate: setPhase(types.InstancePhaseReady),
	}})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if seen.OwnerUID != "owner-uid" || seen.OwnerGeneration != 7 || len(seen.Instances) != 1 {
		t.Fatalf("snapshot = %+v", seen)
	}
}

func TestRowStoreRejectsAnIllFormedBatch(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}}, nil, nil)
	onCommit := func(*types.InstanceStatus, *types.InstanceStatus) {}
	for name, muts := range map[string][]types.InstanceMutation{
		"remove and mutate": {{Index: 0, Remove: true, Mutate: setPhase(types.InstancePhaseReady)}},
		"neither":           {{Index: 0}},
		"duplicate onCommit": {
			{Index: 0, Mutate: setPhase(types.InstancePhaseReady), OnCommit: onCommit},
			{Index: 0, Mutate: setPhase(types.InstancePhaseFailed)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := store.ApplyInstanceMutations(context.Background(), muts); err == nil {
				t.Fatalf("an ill-formed batch must error rather than panic or silently drop")
			}
		})
	}
}

// TestRowStoreRemoveFiresOnCommitAfterTheWrite pins the ordering an
// external effect guarded by a removal depends on.
func TestRowStoreRemoveFiresOnCommitAfterTheWrite(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseDeleting}}, nil, nil)
	var before, after *types.InstanceStatus
	var rowsAtCommit int
	err := store.ApplyInstanceMutations(context.Background(), []types.InstanceMutation{{
		Index: 0, Remove: true,
		OnCommit: func(p, c *types.InstanceStatus) {
			before, after, rowsAtCommit = p, c, len(store.Rows())
		},
	}})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if before == nil || before.Phase != types.InstancePhaseDeleting || after != nil {
		t.Fatalf("callback saw before=%+v after=%+v", before, after)
	}
	if rowsAtCommit != 0 {
		t.Fatalf("OnCommit ran before the removal landed")
	}
}

func TestRowStoreRemoveInstanceReportsWhetherItExisted(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}}, nil, nil)
	removed, err := store.RemoveInstance(context.Background(), 0)
	if err != nil || !removed {
		t.Fatalf("got %v, %v", removed, err)
	}
	removed, err = store.RemoveInstance(context.Background(), 0)
	if err != nil || removed {
		t.Fatalf("a second removal must report no change; got %v, %v", removed, err)
	}
}

func TestRowStoreRetryBlockWrites(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore(nil, nil, sink)
	ctx := context.Background()

	if err := store.MutateRetryBlock(ctx, "rev-a", func(b *types.RetryBlock) types.RetryBlockDisposition {
		b.State = types.RetryBlockBackoff
		b.AttemptsStarted = 1
		return types.RetryBlockPersist
	}); err != nil {
		t.Fatalf("persist: %v", err)
	}
	if blocks := store.RetryBlocks(); len(blocks) != 1 || blocks[0].TargetRevision != "rev-a" || blocks[0].AttemptsStarted != 1 {
		t.Fatalf("blocks = %+v", blocks)
	}
	if err := store.MutateRetryBlock(ctx, "rev-a", func(*types.RetryBlock) types.RetryBlockDisposition {
		return types.RetryBlockUnchanged
	}); err != nil {
		t.Fatalf("unchanged: %v", err)
	}
	if len(sink.blocks) != 1 {
		t.Fatalf("an unchanged disposition must write nothing; got %+v", sink.blocks)
	}
	if err := store.MutateRetryBlock(ctx, "rev-a", func(*types.RetryBlock) types.RetryBlockDisposition {
		return types.RetryBlockRemove
	}); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if blocks := store.RetryBlocks(); len(blocks) != 0 {
		t.Fatalf("blocks = %+v", blocks)
	}
	if len(sink.blocks) != 2 || sink.blocks[1].Disposition != replay.RetryBlockRemoved {
		t.Fatalf("commits = %+v", sink.blocks)
	}
}

// TestRowStoreRetryBlockCommitsWithItsRows is the atomicity the seam
// promises: one write carries both sides.
func TestRowStoreRetryBlockCommitsWithItsRows(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0}}, nil, sink)
	err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(),
		[]types.InstanceMutation{{Index: 0, Mutate: setPhase(types.InstancePhaseUpdating)}},
		"rev-a",
		func(b *types.RetryBlock) types.RetryBlockDisposition {
			b.State = types.RetryBlockRetryInProgress
			return types.RetryBlockPersist
		})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(sink.rows) != 1 || len(sink.blocks) != 1 {
		t.Fatalf("rows=%+v blocks=%+v", sink.rows, sink.blocks)
	}
}

func TestRowStoreRowsAreIsolatedCopies(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}}, nil, nil)
	rows := store.Rows()
	rows[0].Phase = types.InstancePhaseFailed
	if store.Rows()[0].Phase != types.InstancePhaseReady {
		t.Fatalf("a caller mutated the store through its own copy")
	}
}

// TestRowStoreInstallWiresEverySeam keeps a new status callback from being
// silently left unbacked.
func TestRowStoreInstallWiresEverySeam(t *testing.T) {
	store := replay.NewRowStore(nil, nil, nil)
	input := types.ReconcileInput{}
	store.Install(&input)
	if input.MutateInstance == nil || input.RemoveInstance == nil ||
		input.ApplyInstanceMutations == nil || input.ApplyInstanceMutationsWithRetryBlock == nil ||
		input.MutateRetryBlock == nil {
		t.Fatalf("Install left a status seam unwired: %+v", input)
	}
}

func TestRowStoreEmptyBatchWritesNothing(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore(nil, nil, sink)
	if err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(), nil, "", nil); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(sink.rows) != 0 || len(sink.blocks) != 0 {
		t.Fatalf("an empty batch wrote %+v / %+v", sink.rows, sink.blocks)
	}
}

func TestRowStoreErrorNamesTheOffendingMutation(t *testing.T) {
	store := replay.NewRowStore(nil, nil, nil)
	err := store.ApplyInstanceMutations(context.Background(), []types.InstanceMutation{{Index: 3}})
	if err == nil || !strings.Contains(err.Error(), "index 3") {
		t.Fatalf("err = %v", err)
	}
}

// TestConflictRetriesLikeTheAdapter pins the store's stand-in for the
// adapter's conflict retry: a refused attempt is re-applied and commits,
// a refusal past the retry budget hands the conflict to the engine with
// nothing committed, and a conflict armed for a write the pass never
// made is reported rather than forgotten.
func TestConflictRetriesLikeTheAdapter(t *testing.T) {
	ctx := context.Background()
	sink := &recordingSink{}
	store := replay.NewRowStore(nil, nil, sink)
	store.BeginPass()
	store.ArmConflict(1, 2)
	if err := store.MutateInstance(ctx, 0, func(s *types.InstanceStatus) bool {
		s.Phase = types.InstancePhasePending
		return true
	}); err != nil {
		t.Fatalf("a refused write within the budget commits on retry: %v", err)
	}
	if len(sink.conflicts) != 2 || sink.conflicts[0] != (replay.StatusConflict{Write: 1, Attempt: 1, Attempts: retry.DefaultRetry.Steps}) ||
		sink.conflicts[1].Attempt != 2 {
		t.Fatalf("conflicts: %+v", sink.conflicts)
	}
	if rows := store.Rows(); len(rows) != 1 || rows[0].Phase != types.InstancePhasePending {
		t.Fatalf("the retried write must commit: %+v", rows)
	}
	if len(sink.rows) != 1 {
		t.Fatalf("one committed write recorded, got %d", len(sink.rows))
	}

	store.ArmConflict(2, retry.DefaultRetry.Steps)
	err := store.MutateInstance(ctx, 0, func(s *types.InstanceStatus) bool {
		s.Phase = types.InstancePhaseReady
		return true
	})
	if !apierrors.IsConflict(err) {
		t.Fatalf("a refusal past the budget hands the engine the conflict: %v", err)
	}
	if store.Rows()[0].Phase != types.InstancePhasePending || len(sink.rows) != 1 {
		t.Fatalf("nothing commits past the budget: rows=%+v commits=%d", store.Rows(), len(sink.rows))
	}
	if unfired := store.UnfiredConflicts(); len(unfired) != 0 {
		t.Fatalf("both conflicts fired: %v", unfired)
	}

	store.BeginPass()
	store.ArmConflict(3, 1)
	if unfired := store.UnfiredConflicts(); len(unfired) != 1 || unfired[0] != 3 {
		t.Fatalf("a conflict the pass never reached is reported: %v", unfired)
	}
	if unfired := store.UnfiredConflicts(); len(unfired) != 0 {
		t.Fatalf("reporting forgets the armed conflicts: %v", unfired)
	}
}

// TestRowStoreNumbersEachStatusWrite pins the batch number a commit
// carries: every status write of the pass has its own, a row commit and
// the retry-block commit of one write share it, a direct removal is a
// write of its own, and the numbering restarts with the pass.
func TestRowStoreNumbersEachStatusWrite(t *testing.T) {
	ctx := context.Background()
	sink := &recordingSink{}
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}}, nil, sink)
	store.BeginPass()
	if err := store.MutateInstance(ctx, 1, setPhase(types.InstancePhaseCreating)); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	charge := func(b *types.RetryBlock) types.RetryBlockDisposition {
		b.AttemptsStarted++
		return types.RetryBlockPersist
	}
	if err := store.ApplyInstanceMutationsWithRetryBlock(ctx, []types.InstanceMutation{{Index: 0, Mutate: setPhase(types.InstancePhaseDeleting)}}, "rev-b", charge); err != nil {
		t.Fatalf("apply with retry block: %v", err)
	}
	if _, err := store.RemoveInstance(ctx, 1); err != nil {
		t.Fatalf("remove: %v", err)
	}
	var got []int
	for _, c := range sink.rows {
		got = append(got, c.Batch)
	}
	if want := []int{1, 2, 3}; len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("row batches = %v, want %v", got, want)
	}
	if len(sink.blocks) != 1 || sink.blocks[0].Batch != 2 {
		t.Fatalf("retry-block commit = %+v, want batch 2", sink.blocks)
	}
	store.BeginPass()
	if err := store.MutateInstance(ctx, 0, setPhase(types.InstancePhaseReady)); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	if last := sink.rows[len(sink.rows)-1]; last.Batch != 1 {
		t.Fatalf("first commit of the next pass carries batch %d, want 1", last.Batch)
	}
}

// TestRowStorePurgeReportsEveryRemoval pins what the owner leaving the
// apiserver reports: one removal per row carrying the state it left from,
// one per retry block, all in one batch, and a store with nothing left. A
// second purge finds nothing and reports nothing.
func TestRowStorePurgeReportsEveryRemoval(t *testing.T) {
	sink := &recordingSink{}
	store := replay.NewRowStore(
		[]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}, {Index: 1, Phase: types.InstancePhaseCreating}},
		[]types.RetryBlock{{TargetRevision: "rev-b", State: types.RetryBlockBackoff, AttemptsStarted: 1}},
		sink)
	removed := store.Purge()
	if len(removed) != 2 || len(store.Rows()) != 0 || len(store.RetryBlocks()) != 0 {
		t.Fatalf("purge removed %d rows, store keeps %d rows and %d retry blocks; want 2 removed and nothing kept",
			len(removed), len(store.Rows()), len(store.RetryBlocks()))
	}
	if len(sink.rows) != 2 {
		t.Fatalf("row commits = %+v, want one removal per row", sink.rows)
	}
	wantPhase := []types.InstancePhase{types.InstancePhaseReady, types.InstancePhaseCreating}
	for i, c := range sink.rows {
		switch {
		case !c.Remove || c.Outcome != replay.PreconditionOK || c.After != nil:
			t.Fatalf("row commit %d = %+v, want a committed removal", i, c)
		case c.Before == nil || c.Before.Index != int32(i) || c.Before.Phase != wantPhase[i]:
			t.Fatalf("row commit %d before = %+v, want index %d in phase %s", i, c.Before, i, wantPhase[i])
		case c.Batch != sink.rows[0].Batch:
			t.Fatalf("row commit %d landed in batch %d, want the one batch %d the purge is", i, c.Batch, sink.rows[0].Batch)
		}
	}
	if len(sink.blocks) != 1 {
		t.Fatalf("retry block commits = %+v, want the one block's removal", sink.blocks)
	}
	block := sink.blocks[0]
	if block.Disposition != replay.RetryBlockRemoved || block.Before == nil || block.After != nil ||
		block.TargetRevision != "rev-b" || block.Batch != sink.rows[0].Batch {
		t.Fatalf("retry block commit = %+v, want rev-b removed in the purge's batch", block)
	}
	if again := store.Purge(); len(again) != 0 || len(sink.rows) != 2 || len(sink.blocks) != 1 {
		t.Fatalf("a second purge removed %d rows and reported %d row and %d block commits in all; want nothing new",
			len(again), len(sink.rows), len(sink.blocks))
	}
}

// orderedSink records row and retry block reports in one stream. Each
// report also names the stored state at the moment it arrived, so a test
// can state when a write became visible.
type orderedSink struct {
	store  *replay.RowStore
	events []string
}

func (sink *orderedSink) RowCommitted(report replay.RowCommit) {
	sink.events = append(sink.events, fmt.Sprintf(
		"row index=%d remove=%t outcome=%s before=%s after=%s batch=%d stored %s",
		report.Index, report.Remove, report.Outcome, rowText(report.Before), rowText(report.After), report.Batch, storedText(sink.store)))
}

func (sink *orderedSink) RetryBlockCommitted(report replay.RetryBlockCommit) {
	sink.events = append(sink.events, fmt.Sprintf(
		"block target=%s result=%s before=%s after=%s batch=%d stored %s",
		report.TargetRevision, report.Disposition, blockText(report.Before), blockText(report.After), report.Batch, storedText(sink.store)))
}

func (sink *orderedSink) StatusConflict(report replay.StatusConflict) {
	sink.events = append(sink.events, fmt.Sprintf("conflict write=%d attempt=%d attempts=%d", report.Write, report.Attempt, report.Attempts))
}

func rowText(row *types.InstanceStatus) string {
	if row == nil {
		return "none"
	}
	return fmt.Sprintf("%d:%s", row.Index, row.Phase)
}

func blockText(block *types.RetryBlock) string {
	if block == nil {
		return "none"
	}
	return fmt.Sprintf("%s:%s:%d", block.TargetRevision, block.State, block.AttemptsStarted)
}

func storedText(store *replay.RowStore) string {
	storedRows := store.Rows()
	rows := make([]string, 0, len(storedRows))
	for i := range storedRows {
		rows = append(rows, rowText(&storedRows[i]))
	}
	storedBlocks := store.RetryBlocks()
	blocks := make([]string, 0, len(storedBlocks))
	for i := range storedBlocks {
		blocks = append(blocks, blockText(&storedBlocks[i]))
	}
	return fmt.Sprintf("rows=[%s] blocks=[%s]", strings.Join(rows, " "), strings.Join(blocks, " "))
}

func requireEvents(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func newOrderedStore(rows []types.InstanceStatus, blocks []types.RetryBlock) (*replay.RowStore, *orderedSink) {
	sink := &orderedSink{}
	store := replay.NewRowStore(rows, blocks, sink)
	sink.store = store
	store.BeginPass()
	return store, sink
}

func recordingBatchCondition(event func(string), store *replay.RowStore, name string, result bool) func(types.InstanceMutationSnapshot) bool {
	return func(types.InstanceMutationSnapshot) bool {
		event("batch condition " + name + " stored " + storedText(store))
		return result
	}
}

func recordingCondition(event func(string), name string, result bool) func(*types.InstanceStatus) bool {
	return func(row *types.InstanceStatus) bool {
		event("condition " + name + " " + rowText(row))
		return result
	}
}

func recordingChange(event func(string), name string, phase types.InstancePhase, result bool) func(*types.InstanceStatus) bool {
	return func(row *types.InstanceStatus) bool {
		event("change " + name + " from " + rowText(row))
		row.Phase = phase
		return result
	}
}

func recordingCommit(event func(string), store *replay.RowStore, name string) func(*types.InstanceStatus, *types.InstanceStatus) {
	return func(before, after *types.InstanceStatus) {
		event("committed " + name + " " + rowText(before) + " to " + rowText(after) + " stored " + storedText(store))
	}
}

// TestRowStoreBatchReportsRefusedChangesBeforeCommittedChanges states the
// full order of one mixed batch. Conditions and changes run first, the
// retry record is decided next, refused and unchanged rows are reported
// before committed rows, and commit callbacks run last.
func TestRowStoreBatchReportsRefusedChangesBeforeCommittedChanges(t *testing.T) {
	store, sink := newOrderedStore(
		[]types.InstanceStatus{
			{Index: 0, Phase: types.InstancePhaseReady},
			{Index: 1, Phase: types.InstancePhaseCreating},
			{Index: 2, Phase: types.InstancePhasePending},
			{Index: 6, Phase: types.InstancePhaseDeleting},
		},
		[]types.RetryBlock{{TargetRevision: "rev-a", State: types.RetryBlockBackoff, AttemptsStarted: 1}},
	)
	event := func(text string) { sink.events = append(sink.events, text) }
	mutations := []types.InstanceMutation{
		{Index: 0, BatchPrecondition: recordingBatchCondition(event, store, "0", true),
			Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true), OnCommit: recordingCommit(event, store, "0")},
		{Index: 1, Precondition: recordingCondition(event, "1", false),
			Mutate: recordingChange(event, "1", types.InstancePhaseReady, true), OnCommit: recordingCommit(event, store, "1")},
		{Index: 3, Remove: true, Precondition: recordingCondition(event, "3", true), OnCommit: recordingCommit(event, store, "3")},
		{Index: 2, Remove: true, Precondition: recordingCondition(event, "2", true), OnCommit: recordingCommit(event, store, "2")},
		{Index: 4, Mutate: recordingChange(event, "4", types.InstancePhaseFailed, false), OnCommit: recordingCommit(event, store, "4")},
		{Index: 5, Mutate: recordingChange(event, "5", types.InstancePhaseCreating, true)},
		{Index: 6, Remove: true, Precondition: recordingCondition(event, "6", false), OnCommit: recordingCommit(event, store, "6")},
		{Index: 7, Precondition: recordingCondition(event, "7", false),
			Mutate: recordingChange(event, "7", types.InstancePhaseReady, true), OnCommit: recordingCommit(event, store, "7")},
	}
	err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(), mutations, "rev-a",
		func(block *types.RetryBlock) types.RetryBlockDisposition {
			event("retry record from " + blockText(block) + " stored " + storedText(store))
			block.AttemptsStarted = 2
			return types.RetryBlockPersist
		})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	oldState := "rows=[0:Ready 1:Creating 2:Pending 6:Deleting] blocks=[rev-a:Backoff:1]"
	rowsWritten := "rows=[0:Updating 1:Creating 6:Deleting 5:Creating] blocks=[rev-a:Backoff:1]"
	allWritten := "rows=[0:Updating 1:Creating 6:Deleting 5:Creating] blocks=[rev-a:Backoff:2]"
	requireEvents(t, sink.events, []string{
		"batch condition 0 stored " + oldState,
		"change 0 from 0:Ready",
		"condition 1 1:Creating",
		"condition 2 2:Pending",
		"change 4 from 4:",
		"change 5 from 5:",
		"condition 6 6:Deleting",
		"condition 7 7:",
		"retry record from rev-a:Backoff:1 stored " + oldState,
		"row index=1 remove=false outcome=rejected before=1:Creating after=none batch=1 stored " + rowsWritten,
		"row index=3 remove=true outcome=no-change before=none after=none batch=1 stored " + rowsWritten,
		"row index=4 remove=false outcome=no-change before=none after=none batch=1 stored " + rowsWritten,
		"row index=6 remove=true outcome=rejected before=6:Deleting after=none batch=1 stored " + rowsWritten,
		"row index=7 remove=false outcome=rejected before=none after=none batch=1 stored " + rowsWritten,
		"row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=1 stored " + rowsWritten,
		"row index=2 remove=true outcome=ok before=2:Pending after=none batch=1 stored " + rowsWritten,
		"row index=5 remove=false outcome=ok before=none after=5:Creating batch=1 stored " + rowsWritten,
		"block target=rev-a result=persist before=rev-a:Backoff:1 after=rev-a:Backoff:2 batch=1 stored " + allWritten,
		"committed 0 0:Ready to 0:Updating stored " + allWritten,
		"committed 2 2:Pending to none stored " + allWritten,
	})
	if got := storedText(store); got != allWritten {
		t.Fatalf("stored state = %s, want %s", got, allWritten)
	}
}

func recordingRetry(event func(string), store *replay.RowStore, state types.RetryBlockState, attempts int32,
	result types.RetryBlockDisposition) func(*types.RetryBlock) types.RetryBlockDisposition {
	return func(block *types.RetryBlock) types.RetryBlockDisposition {
		event("retry record from " + blockText(block) + " stored " + storedText(store))
		block.State = state
		block.AttemptsStarted = attempts
		return result
	}
}

// TestRowStoreBatchConditionRefusalStopsTheWholeBatch states that the
// first refused batch condition ends the attempt. Later conditions, row
// changes, the retry record and commit callbacks do not run.
func TestRowStoreBatchConditionRefusalStopsTheWholeBatch(t *testing.T) {
	store, sink := newOrderedStore(
		[]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}, {Index: 2, Phase: types.InstancePhaseCreating}},
		[]types.RetryBlock{{TargetRevision: "rev-a", State: types.RetryBlockBackoff, AttemptsStarted: 1}},
	)
	event := func(text string) { sink.events = append(sink.events, text) }
	mutations := []types.InstanceMutation{
		{Index: 0, BatchPrecondition: recordingBatchCondition(event, store, "0", true),
			Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true), OnCommit: recordingCommit(event, store, "0")},
		{Index: 9, Remove: true, BatchPrecondition: recordingBatchCondition(event, store, "9", false),
			OnCommit: recordingCommit(event, store, "9")},
		{Index: 2, BatchPrecondition: recordingBatchCondition(event, store, "2", true),
			Mutate: recordingChange(event, "2", types.InstancePhaseReady, true), OnCommit: recordingCommit(event, store, "2")},
	}
	err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(), mutations, "rev-a",
		recordingRetry(event, store, types.RetryBlockHeld, 2, types.RetryBlockPersist))
	if !errors.Is(err, types.ErrStatusMutationPrecondition) || err.Error() != "status mutation precondition failed" {
		t.Fatalf("err = %v, want the batch condition error", err)
	}
	stored := "rows=[0:Ready 2:Creating] blocks=[rev-a:Backoff:1]"
	requireEvents(t, sink.events, []string{
		"batch condition 0 stored " + stored,
		"batch condition 9 stored " + stored,
		"row index=0 remove=false outcome=batch-rejected before=0:Ready after=none batch=1 stored " + stored,
		"row index=9 remove=true outcome=batch-rejected before=none after=none batch=1 stored " + stored,
		"row index=2 remove=false outcome=batch-rejected before=2:Creating after=none batch=1 stored " + stored,
	})
	if got := storedText(store); got != stored {
		t.Fatalf("stored state = %s, want %s", got, stored)
	}
}

// TestRowStoreBatchConditionsShareOneSnapshot states that every batch
// condition receives the same snapshot map. A condition that writes to
// that map changes what later conditions see, but not the stored rows.
func TestRowStoreBatchConditionsShareOneSnapshot(t *testing.T) {
	store, sink := newOrderedStore(
		[]types.InstanceStatus{
			{Index: 0, Phase: types.InstancePhaseReady, NodesOccupied: []string{"node-a"}},
			{Index: 1, Phase: types.InstancePhaseCreating},
		}, nil)
	store.SetOwner("owner-uid", 7)
	event := func(text string) { sink.events = append(sink.events, text) }
	mutations := []types.InstanceMutation{
		{Index: 0, BatchPrecondition: func(snapshot types.InstanceMutationSnapshot) bool {
			row := snapshot.Instances[0]
			event(fmt.Sprintf("first condition owner=%s generation=%d rows=%d row=%s",
				snapshot.OwnerUID, snapshot.OwnerGeneration, len(snapshot.Instances), rowText(&row)))
			row.NodesOccupied[0] = "node-b"
			row.Phase = types.InstancePhaseFailed
			snapshot.Instances[0] = row
			delete(snapshot.Instances, 1)
			return true
		}, Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true)},
		{Index: 1, BatchPrecondition: func(snapshot types.InstanceMutationSnapshot) bool {
			row := snapshot.Instances[0]
			event(fmt.Sprintf("second condition rows=%d row=%s nodes=%v", len(snapshot.Instances), rowText(&row), row.NodesOccupied))
			return true
		}, Mutate: recordingChange(event, "1", types.InstancePhaseReady, true)},
	}
	if err := store.ApplyInstanceMutations(context.Background(), mutations); err != nil {
		t.Fatalf("apply: %v", err)
	}
	stored := "rows=[0:Updating 1:Ready] blocks=[]"
	requireEvents(t, sink.events, []string{
		"first condition owner=owner-uid generation=7 rows=2 row=0:Ready",
		"second condition rows=1 row=0:Failed nodes=[node-b]",
		"change 0 from 0:Ready",
		"change 1 from 1:Creating",
		"row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=1 stored " + stored,
		"row index=1 remove=false outcome=ok before=1:Creating after=1:Ready batch=1 stored " + stored,
	})
	if nodes := store.Rows()[0].NodesOccupied; !slices.Equal(nodes, []string{"node-a"}) {
		t.Fatalf("stored nodes = %v after the batch condition changed its copy, want [node-a]", nodes)
	}
}

type retryBatchCase struct {
	name         string
	rows         string
	target       string
	retryState   types.RetryBlockState
	retryCount   int32
	retryResult  types.RetryBlockDisposition
	retryPresent bool
	wantEvents   []string
	wantStored   string
}

func retryBatchCases() []retryBatchCase {
	old := "rows=[0:Ready] blocks=[rev-a:Backoff:1]"
	updated := "rows=[0:Updating] blocks=[rev-a:Backoff:1]"
	rejected := "row index=0 remove=false outcome=rejected before=0:Ready after=none batch=1 stored " + old
	missing := "row index=3 remove=true outcome=no-change before=none after=none batch=1 stored " + old
	accepted := "row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=1 stored " + updated
	committed := "committed 0 0:Ready to 0:Updating stored " + updated
	retry := "retry record from rev-a:Backoff:1 stored " + old
	return []retryBatchCase{
		{
			name: "no row commits and the retry record changes", rows: "refused", target: "rev-a",
			retryState: types.RetryBlockBackoff, retryCount: 2, retryResult: types.RetryBlockPersist, retryPresent: true,
			wantEvents: []string{"condition 0 0:Ready", retry, rejected, missing,
				"block target=rev-a result=persist before=rev-a:Backoff:1 after=rev-a:Backoff:2 batch=1 stored rows=[0:Ready] blocks=[rev-a:Backoff:2]"},
			wantStored: "rows=[0:Ready] blocks=[rev-a:Backoff:2]",
		},
		{
			name: "no row commits and the retry record is unchanged", rows: "refused", target: "rev-a",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockUnchanged, retryPresent: true,
			wantEvents: []string{"condition 0 0:Ready", retry, rejected, missing}, wantStored: old,
		},
		{
			name: "a row commits and the retry record is unchanged", rows: "accepted", target: "rev-a",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockUnchanged, retryPresent: true,
			wantEvents: []string{"change 0 from 0:Ready", retry, accepted, committed}, wantStored: updated,
		},
		{
			name: "a row commits and a missing retry record is removed", rows: "accepted", target: "rev-b",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockRemove, retryPresent: true,
			wantEvents: []string{"change 0 from 0:Ready", "retry record from rev-b::0 stored " + old, accepted, committed},
			wantStored: updated,
		},
		{
			name: "a row commits and an empty target skips the retry callback", rows: "accepted", target: "",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockPersist, retryPresent: true,
			wantEvents: []string{"change 0 from 0:Ready", accepted, committed}, wantStored: updated,
		},
		{
			name: "an empty batch discards an unknown retry result", rows: "none", target: "rev-a",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockDisposition(99), retryPresent: true,
			wantEvents: []string{retry}, wantStored: old,
		},
		{
			name: "an empty batch with an empty target skips the retry callback", rows: "none", target: "",
			retryState: types.RetryBlockHeld, retryCount: 9, retryResult: types.RetryBlockPersist, retryPresent: true,
			wantStored: old,
		},
		{name: "an empty batch with no retry callback writes nothing", rows: "none", wantStored: old},
	}
}

func retryBatchMutations(kind string, event func(string), store *replay.RowStore) []types.InstanceMutation {
	switch kind {
	case "refused":
		return []types.InstanceMutation{
			{Index: 0, Precondition: recordingCondition(event, "0", false),
				Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true), OnCommit: recordingCommit(event, store, "0")},
			{Index: 3, Remove: true, OnCommit: recordingCommit(event, store, "3")},
		}
	case "accepted":
		return []types.InstanceMutation{{Index: 0,
			Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true), OnCommit: recordingCommit(event, store, "0")}}
	default:
		return nil
	}
}

// TestRowStoreBatchRetryRecordOutcomes states each combination of row
// commits and a retry record that changes, stays, is missing or is skipped.
func TestRowStoreBatchRetryRecordOutcomes(t *testing.T) {
	for _, testCase := range retryBatchCases() {
		t.Run(testCase.name, func(t *testing.T) {
			store, sink := newOrderedStore(
				[]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}},
				[]types.RetryBlock{{TargetRevision: "rev-a", State: types.RetryBlockBackoff, AttemptsStarted: 1}},
			)
			event := func(text string) { sink.events = append(sink.events, text) }
			var retry func(*types.RetryBlock) types.RetryBlockDisposition
			if testCase.retryPresent {
				retry = recordingRetry(event, store, testCase.retryState, testCase.retryCount, testCase.retryResult)
			}
			err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(),
				retryBatchMutations(testCase.rows, event, store), testCase.target, retry)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			requireEvents(t, sink.events, testCase.wantEvents)
			if got := storedText(store); got != testCase.wantStored {
				t.Fatalf("stored state = %s, want %s", got, testCase.wantStored)
			}
		})
	}
}

type repeatedIndexCase struct {
	name       string
	kind       string
	wantEvents []string
	wantStored string
}

func repeatedIndexCases() []repeatedIndexCase {
	failed := "rows=[0:Failed 1:Creating] blocks=[]"
	updated := "rows=[0:Updating 1:Creating] blocks=[]"
	return []repeatedIndexCase{
		{
			name: "the second change sees the first change", kind: "change-change", wantStored: failed,
			wantEvents: []string{"change first from 0:Ready", "change second from 0:Updating",
				"row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=1 stored " + failed,
				"row index=0 remove=false outcome=ok before=0:Updating after=0:Failed batch=1 stored " + failed},
		},
		{
			name: "a removal then a creation puts the row at the end", kind: "remove-create",
			wantStored: "rows=[1:Creating 0:Pending] blocks=[]",
			wantEvents: []string{"change create from 0:",
				"row index=0 remove=true outcome=ok before=0:Ready after=none batch=1 stored rows=[1:Creating 0:Pending] blocks=[]",
				"row index=0 remove=false outcome=ok before=none after=0:Pending batch=1 stored rows=[1:Creating 0:Pending] blocks=[]"},
		},
		{
			name: "a creation then a removal reports both changes", kind: "create-remove",
			wantStored: "rows=[0:Ready 1:Creating] blocks=[]",
			wantEvents: []string{"change create from 2:",
				"row index=2 remove=false outcome=ok before=none after=2:Pending batch=1 stored rows=[0:Ready 1:Creating] blocks=[]",
				"row index=2 remove=true outcome=ok before=2:Pending after=none batch=1 stored rows=[0:Ready 1:Creating] blocks=[]"},
		},
		{
			name: "the second removal of one row changes nothing", kind: "remove-remove", wantStored: "rows=[1:Creating] blocks=[]",
			wantEvents: []string{
				"row index=0 remove=true outcome=no-change before=none after=none batch=1 stored rows=[1:Creating] blocks=[]",
				"row index=0 remove=true outcome=ok before=0:Ready after=none batch=1 stored rows=[1:Creating] blocks=[]"},
		},
		{
			name: "a refused change leaves the row for the next change", kind: "refused-accepted", wantStored: failed,
			wantEvents: []string{"condition first 0:Ready", "change second from 0:Ready",
				"row index=0 remove=false outcome=rejected before=0:Ready after=none batch=1 stored " + failed,
				"row index=0 remove=false outcome=ok before=0:Ready after=0:Failed batch=1 stored " + failed},
		},
		{
			name: "a later condition sees an accepted change", kind: "accepted-refused", wantStored: updated,
			wantEvents: []string{"change first from 0:Ready", "condition second 0:Updating",
				"row index=0 remove=false outcome=rejected before=0:Updating after=none batch=1 stored " + updated,
				"row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=1 stored " + updated},
		},
	}
}

func repeatedIndexMutations(kind string, event func(string)) []types.InstanceMutation {
	switch kind {
	case "change-change":
		return []types.InstanceMutation{
			{Index: 0, Mutate: recordingChange(event, "first", types.InstancePhaseUpdating, true)},
			{Index: 0, Mutate: recordingChange(event, "second", types.InstancePhaseFailed, true)},
		}
	case "remove-create":
		return []types.InstanceMutation{{Index: 0, Remove: true},
			{Index: 0, Mutate: recordingChange(event, "create", types.InstancePhasePending, true)}}
	case "create-remove":
		return []types.InstanceMutation{{Index: 2, Mutate: recordingChange(event, "create", types.InstancePhasePending, true)},
			{Index: 2, Remove: true}}
	case "remove-remove":
		return []types.InstanceMutation{{Index: 0, Remove: true}, {Index: 0, Remove: true}}
	case "refused-accepted":
		return []types.InstanceMutation{
			{Index: 0, Precondition: recordingCondition(event, "first", false),
				Mutate: recordingChange(event, "first", types.InstancePhaseUpdating, true)},
			{Index: 0, Mutate: recordingChange(event, "second", types.InstancePhaseFailed, true)},
		}
	default:
		return []types.InstanceMutation{
			{Index: 0, Mutate: recordingChange(event, "first", types.InstancePhaseUpdating, true)},
			{Index: 0, Precondition: recordingCondition(event, "second", false),
				Mutate: recordingChange(event, "second", types.InstancePhaseFailed, true)},
		}
	}
}

// TestRowStoreBatchAppliesRepeatedIndexesInOrder states that changes in
// one batch run against the working rows left by the changes before them.
func TestRowStoreBatchAppliesRepeatedIndexesInOrder(t *testing.T) {
	for _, testCase := range repeatedIndexCases() {
		t.Run(testCase.name, func(t *testing.T) {
			store, sink := newOrderedStore([]types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady}, {Index: 1, Phase: types.InstancePhaseCreating}}, nil)
			event := func(text string) { sink.events = append(sink.events, text) }
			if err := store.ApplyInstanceMutations(context.Background(), repeatedIndexMutations(testCase.kind, event)); err != nil {
				t.Fatalf("apply: %v", err)
			}
			requireEvents(t, sink.events, testCase.wantEvents)
			if got := storedText(store); got != testCase.wantStored {
				t.Fatalf("stored state = %s, want %s", got, testCase.wantStored)
			}
		})
	}
}

// TestRowStoreBatchWithoutASinkStillCommits states that reporting is
// optional. A refused batch and a committed batch with a retry record
// both run, and the commit callback sees the stored state.
func TestRowStoreBatchWithoutASinkStillCommits(t *testing.T) {
	store := replay.NewRowStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}}, nil, nil)
	store.BeginPass()
	var events []string
	event := func(text string) { events = append(events, text) }
	refused := []types.InstanceMutation{{Index: 0,
		BatchPrecondition: recordingBatchCondition(event, store, "0", false),
		Mutate:            recordingChange(event, "0", types.InstancePhaseUpdating, true),
		OnCommit:          recordingCommit(event, store, "0")}}
	if err := store.ApplyInstanceMutations(context.Background(), refused); !errors.Is(err, types.ErrStatusMutationPrecondition) {
		t.Fatalf("refused apply err = %v", err)
	}
	accepted := []types.InstanceMutation{{Index: 0,
		Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true), OnCommit: recordingCommit(event, store, "0")}}
	err := store.ApplyInstanceMutationsWithRetryBlock(context.Background(), accepted, "rev-a",
		recordingRetry(event, store, types.RetryBlockBackoff, 1, types.RetryBlockPersist))
	if err != nil {
		t.Fatalf("accepted apply: %v", err)
	}
	requireEvents(t, events, []string{
		"batch condition 0 stored rows=[0:Ready] blocks=[]",
		"change 0 from 0:Ready",
		"retry record from rev-a::0 stored rows=[0:Ready] blocks=[]",
		"committed 0 0:Ready to 0:Updating stored rows=[0:Updating] blocks=[rev-a:Backoff:1]",
	})
}

// TestRowStoreEmptyBatchNumbering states which empty calls count as a
// status write. No changes with no retry callback does not count, but a
// retry callback counts even when its target is empty and it never runs.
func TestRowStoreEmptyBatchNumbering(t *testing.T) {
	store, sink := newOrderedStore([]types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}}, nil)
	event := func(text string) { sink.events = append(sink.events, text) }
	callContext := context.Background()
	if err := store.ApplyInstanceMutationsWithRetryBlock(callContext, nil, "", nil); err != nil {
		t.Fatalf("empty apply: %v", err)
	}
	retry := recordingRetry(event, store, types.RetryBlockBackoff, 1, types.RetryBlockPersist)
	if err := store.ApplyInstanceMutationsWithRetryBlock(callContext, nil, "", retry); err != nil {
		t.Fatalf("empty target apply: %v", err)
	}
	mutations := []types.InstanceMutation{{Index: 0, Mutate: recordingChange(event, "0", types.InstancePhaseUpdating, true)}}
	if err := store.ApplyInstanceMutations(callContext, mutations); err != nil {
		t.Fatalf("accepted apply: %v", err)
	}
	requireEvents(t, sink.events, []string{
		"change 0 from 0:Ready",
		"row index=0 remove=false outcome=ok before=0:Ready after=0:Updating batch=2 stored rows=[0:Updating] blocks=[]",
	})
}

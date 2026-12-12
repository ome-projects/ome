package replay

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The owner resource a status conflict is reported against: the
// InferenceReplica whose status the store stands in for.
var (
	statusOwnerGroup    = v1beta1.SchemeGroupVersion.Group
	statusOwnerResource = "inferencereplicas"
)

// Precondition outcomes recorded against one buffered mutation.
const (
	// PreconditionOK marks a mutation that committed.
	PreconditionOK = "ok"
	// PreconditionRejected marks a mutation whose own precondition
	// refused the fresh row, so the mutation was dropped and the rest of
	// the batch still committed.
	PreconditionRejected = "rejected"
	// PreconditionBatchRejected marks every mutation of a batch whose
	// shared guard refused the fresh owner snapshot: nothing commits.
	PreconditionBatchRejected = "batch-rejected"
	// PreconditionNoChange marks a mutation whose callback reported no
	// change, so there was nothing to write.
	PreconditionNoChange = "no-change"
)

// RetryBlock dispositions recorded against one retry-block write.
const (
	RetryBlockPersisted = "persist"
	RetryBlockRemoved   = "remove"
)

// RowCommit is one buffered InstanceStatus mutation as the store resolved
// it. Before is nil when the row did not exist, After is nil when the row
// was removed, and Outcome is the precondition verdict. Batch numbers the
// status write of the pass the commit landed in, so the commits of one
// write carry one number and two writes never share one.
type RowCommit struct {
	Index   int32
	Remove  bool
	Outcome string
	Batch   int
	Before  *types.InstanceStatus
	After   *types.InstanceStatus
}

// RetryBlockCommit is one resolved retry-block write. Batch numbers the
// status write as it does on a RowCommit, so the row commits of the same
// write share it.
type RetryBlockCommit struct {
	TargetRevision string
	Disposition    string
	Batch          int
	Before         *types.RetryBlock
	After          *types.RetryBlock
}

// RowSink receives every resolved write in commit order, and every
// status write the apiserver answered with a conflict. The driver wires
// the trace recorder; a caller with no interest in the detail may leave
// it nil.
type RowSink interface {
	RowCommitted(RowCommit)
	RetryBlockCommitted(RetryBlockCommit)
	StatusConflict(StatusConflict)
}

// StatusConflict is one status write the apiserver answered 409: which
// write of the pass it was, which attempt of the adapter's conflict retry
// it refused, and how many attempts the retry allows.
type StatusConflict struct {
	Write    int
	Attempt  int
	Attempts int
}

// statusConflict is an armed 409: the write of the pass it answers and
// how many of that write's attempts it refuses.
type statusConflict struct {
	write     int
	remaining int
	fired     bool
}

// RowStore is the in-memory owner status the engine writes rows through.
// It reproduces the adapter's contract: one fresh snapshot per attempt,
// batch guards evaluated before any mutation, per-mutation preconditions
// that drop only their own mutation, and OnCommit callbacks fired with
// isolated before/after copies only after the write commits.
//
// Not safe for concurrent use; one store belongs to one replay run.
type RowStore struct {
	ownerUID        k8stypes.UID
	ownerGeneration int64
	rows            []types.InstanceStatus
	retryBlocks     []types.RetryBlock
	sink            RowSink
	// writes counts the status writes of the pass, which is how an armed
	// conflict names the write it answers.
	writes    int
	conflicts []*statusConflict
	// batches numbers every status write of the pass, the direct row
	// removals included, so a commit can name the write it landed in.
	batches int
}

// NewRowStore seeds a store from the rows an owner already persists.
func NewRowStore(rows []types.InstanceStatus, retryBlocks []types.RetryBlock, sink RowSink) *RowStore {
	return &RowStore{
		rows:        CloneRows(rows),
		retryBlocks: append([]types.RetryBlock(nil), retryBlocks...),
		sink:        sink,
	}
}

// SetOwner records the owner identity a batch guard reads.
func (s *RowStore) SetOwner(uid k8stypes.UID, generation int64) {
	s.ownerUID, s.ownerGeneration = uid, generation
}

// Rows returns an isolated copy of the persisted rows — the view the next
// reconcile observes. Order is the owner status list's own: existing slots
// keep their position and a new index lands at the end, which is what the
// adapter's status writer produces and what any order-sensitive read in
// the engine therefore sees.
func (s *RowStore) Rows() []types.InstanceStatus {
	return CloneRows(s.rows)
}

// RetryBlocks returns an isolated copy of the persisted retry blocks, in
// the same list order the owner status keeps them in.
func (s *RowStore) RetryBlocks() []types.RetryBlock {
	return append([]types.RetryBlock(nil), s.retryBlocks...)
}

// BeginPass resets the status-write count a conflict is armed against and
// the batch numbering the commits carry.
func (s *RowStore) BeginPass() {
	s.writes = 0
	s.batches = 0
}

// ArmConflict makes the apiserver answer the write-th status write of the
// pass with a conflict, count attempts in a row. The adapter's retry
// re-reads and re-applies after each; past its budget the write fails.
func (s *RowStore) ArmConflict(write, count int) {
	s.conflicts = append(s.conflicts, &statusConflict{write: write, remaining: count})
}

// UnfiredConflicts reports the writes armed this pass that no status
// write reached, and forgets every armed conflict: a conflict is the
// scenario's claim about one pass, and one that fired on nothing is a
// claim the pass did not bear out.
func (s *RowStore) UnfiredConflicts() []int {
	var unfired []int
	for _, c := range s.conflicts {
		if !c.fired {
			unfired = append(unfired, c.write)
		}
	}
	s.conflicts = nil
	return unfired
}

// conflictFor consumes one refusal armed for the write-th write, if any.
func (s *RowStore) conflictFor(write int) bool {
	for _, c := range s.conflicts {
		if c.write == write && c.remaining > 0 {
			c.remaining--
			c.fired = true
			return true
		}
	}
	return false
}

// Install wires the store onto every status seam of a ReconcileInput.
func (s *RowStore) Install(input *types.ReconcileInput) {
	input.MutateInstance = s.MutateInstance
	input.RemoveInstance = s.RemoveInstance
	input.ApplyInstanceMutations = s.ApplyInstanceMutations
	input.ApplyInstanceMutationsWithRetryBlock = s.ApplyInstanceMutationsWithRetryBlock
	input.MutateRetryBlock = s.MutateRetryBlock
	if owner := input.OwnerObject; owner != nil {
		s.SetOwner(owner.GetUID(), owner.GetGeneration())
	}
}

// MutateInstance applies one mutation to one row, upserting the slot.
func (s *RowStore) MutateInstance(ctx context.Context, idx int32, mutate func(*types.InstanceStatus) bool) error {
	return s.ApplyInstanceMutations(ctx, []types.InstanceMutation{{Index: idx, Mutate: mutate}})
}

// RemoveInstance drops one row, reporting whether it was there.
func (s *RowStore) RemoveInstance(_ context.Context, idx int32) (bool, error) {
	position := s.rowPosition(idx)
	if position < 0 {
		return false, nil
	}
	s.batches++
	before := CloneRow(s.rows[position])
	s.rows = append(s.rows[:position], s.rows[position+1:]...)
	s.emitRow(RowCommit{Index: idx, Remove: true, Outcome: PreconditionOK, Before: &before})
	return true, nil
}

// Purge is the owner object leaving the apiserver: every row and retry
// block goes with it in one delete. Each removal is reported through the
// sink as one batch, so a trace and an observer see the state every row
// left from, and the removed rows are returned for the record.
func (s *RowStore) Purge() []types.InstanceStatus {
	removed, blocks := s.rows, s.retryBlocks
	s.rows, s.retryBlocks = nil, nil
	if len(removed) == 0 && len(blocks) == 0 {
		return removed
	}
	s.batches++
	for i := range removed {
		before := CloneRow(removed[i])
		s.emitRow(RowCommit{Index: removed[i].Index, Remove: true, Outcome: PreconditionOK, Before: &before})
	}
	for i := range blocks {
		before := blocks[i]
		s.emitRetryBlock(RetryBlockCommit{TargetRevision: blocks[i].TargetRevision, Disposition: RetryBlockRemoved, Before: &before})
	}
	return removed
}

// ApplyInstanceMutations commits a batch with no retry-block write.
func (s *RowStore) ApplyInstanceMutations(ctx context.Context, muts []types.InstanceMutation) error {
	return s.ApplyInstanceMutationsWithRetryBlock(ctx, muts, "", nil)
}

// MutateRetryBlock commits a retry-block write with no row mutations.
func (s *RowStore) MutateRetryBlock(ctx context.Context, targetRevision string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
	return s.ApplyInstanceMutationsWithRetryBlock(ctx, nil, targetRevision, mutate)
}

// ApplyInstanceMutationsWithRetryBlock is the atomic seam: the complete
// batch is evaluated against one fresh snapshot and either every reported
// change lands in a single write or none does.
func (s *RowStore) ApplyInstanceMutationsWithRetryBlock(
	_ context.Context,
	muts []types.InstanceMutation,
	targetRevision string,
	mutateRetryBlock func(*types.RetryBlock) types.RetryBlockDisposition,
) error {
	if err := validateMutationBatch(muts); err != nil {
		return err
	}
	if len(muts) == 0 && mutateRetryBlock == nil {
		return nil
	}
	// The adapter persists under retry.RetryOnConflict: a refused attempt
	// re-reads the owner and re-applies the whole batch, and the budget
	// exhausted hands the conflict to the engine with nothing committed.
	s.writes++
	s.batches++
	attempts := retry.DefaultRetry.Steps
	for attempt := 1; attempt <= attempts; attempt++ {
		if !s.conflictFor(s.writes) {
			return s.applyBatch(muts, targetRevision, mutateRetryBlock)
		}
		if s.sink != nil {
			s.sink.StatusConflict(StatusConflict{Write: s.writes, Attempt: attempt, Attempts: attempts})
		}
	}
	return apierrors.NewConflict(schema.GroupResource{Group: statusOwnerGroup, Resource: statusOwnerResource}, string(s.ownerUID),
		errors.New("the object has been modified; please apply your changes to the latest version and try again"))
}

// applyBatch is one attempt to write a batch against a fresh copy of
// the rows. It checks the batch conditions, decides every change and
// the retry record, then stores and reports the result.
func (s *RowStore) applyBatch(
	mutations []types.InstanceMutation,
	targetRevision string,
	mutateRetryBlock func(*types.RetryBlock) types.RetryBlockDisposition,
) error {
	if err := s.checkBatchConditions(mutations); err != nil {
		return err
	}
	s.commitBatch(s.resolveBatch(mutations, targetRevision, mutateRetryBlock))
	return nil
}

// resolvedBatch is every decision of one batch attempt before the store
// changes. Rows that did not commit keep their reports apart from the
// rows that did, because the two groups are reported in that order.
type resolvedBatch struct {
	rows         batchRows
	notCommitted []RowCommit
	committed    []committedMutation
	block        RetryBlockCommit
	blockChanged bool
}

// committedMutation is one committed row change with the callback that
// runs after the whole batch is stored and reported.
type committedMutation struct {
	callback func(*types.InstanceStatus, *types.InstanceStatus)
	record   RowCommit
}

// checkBatchConditions runs each batch condition against one snapshot
// of the stored rows. The first refusal reports every change in the
// batch and returns the condition error, with nothing stored.
func (s *RowStore) checkBatchConditions(mutations []types.InstanceMutation) error {
	snapshot := s.batchSnapshot()
	for _, mutation := range mutations {
		if mutation.BatchPrecondition != nil && !mutation.BatchPrecondition(snapshot) {
			s.reportRefusedBatch(mutations)
			return types.ErrStatusMutationPrecondition
		}
	}
	return nil
}

// batchSnapshot is the owner and a copy of each stored row, keyed by
// row index. Every batch condition of one attempt receives this map.
func (s *RowStore) batchSnapshot() types.InstanceMutationSnapshot {
	snapshot := types.InstanceMutationSnapshot{
		OwnerUID:        s.ownerUID,
		OwnerGeneration: s.ownerGeneration,
		Instances:       make(map[int32]types.InstanceStatus, len(s.rows)),
	}
	for _, row := range s.rows {
		snapshot.Instances[row.Index] = CloneRow(row)
	}
	return snapshot
}

// reportRefusedBatch reports each change of a refused batch in batch
// order, with the stored row it named or no row when none is stored.
func (s *RowStore) reportRefusedBatch(mutations []types.InstanceMutation) {
	for _, rejected := range mutations {
		before := s.rowCopy(rejected.Index)
		s.emitRow(RowCommit{Index: rejected.Index, Remove: rejected.Remove, Outcome: PreconditionBatchRejected, Before: before})
	}
}

// Each mutation sees the working rows left by the preceding mutations.
// The retry callback runs before the store publishes those rows.
func (s *RowStore) resolveBatch(
	mutations []types.InstanceMutation,
	targetRevision string,
	mutateRetryBlock func(*types.RetryBlock) types.RetryBlockDisposition,
) resolvedBatch {
	batch := resolvedBatch{
		rows:      batchRows(CloneRows(s.rows)),
		committed: make([]committedMutation, 0, len(mutations)),
	}
	for _, mutation := range mutations {
		record, changed := batch.rows.applyMutation(mutation)
		if !changed {
			batch.notCommitted = append(batch.notCommitted, record)
			continue
		}
		batch.committed = append(batch.committed, committedMutation{callback: mutation.OnCommit, record: record})
	}
	batch.block, batch.blockChanged = s.resolveRetryBlock(targetRevision, mutateRetryBlock)
	return batch
}

// commitBatch stores a decided batch and reports it. Refused and
// unchanged rows are reported before committed rows, the retry record
// follows the rows, and commit callbacks run last.
func (s *RowStore) commitBatch(batch resolvedBatch) {
	if len(batch.committed) == 0 && !batch.blockChanged {
		s.emitRows(batch.notCommitted)
		return
	}
	s.rows = batch.rows
	s.emitRows(batch.notCommitted)
	for _, mutation := range batch.committed {
		s.emitRow(mutation.record)
	}
	if batch.blockChanged {
		s.applyRetryBlock(batch.block)
		s.emitRetryBlock(batch.block)
	}
	s.runCommitCallbacks(batch.committed)
}

func (s *RowStore) emitRows(records []RowCommit) {
	for _, record := range records {
		s.emitRow(record)
	}
}

// runCommitCallbacks calls each committed change back in batch order
// with the before and after rows from its report.
func (s *RowStore) runCommitCallbacks(committed []committedMutation) {
	for _, mutation := range committed {
		if mutation.callback != nil {
			mutation.callback(mutation.record.Before, mutation.record.After)
		}
	}
}

// batchRows is the rows of one batch attempt as its mutations rewrite
// them. The store adopts them only when the attempt commits.
type batchRows []types.InstanceStatus

func (rows *batchRows) applyMutation(mutation types.InstanceMutation) (RowCommit, bool) {
	if mutation.Remove {
		return rows.applyRemove(mutation)
	}
	return rows.applyMutate(mutation)
}

// applyRemove drops the row the mutation names and reports the record
// and whether the removal committed. A missing row is no change; a
// refused precondition drops only this mutation.
func (rows *batchRows) applyRemove(mutation types.InstanceMutation) (RowCommit, bool) {
	position := indexPosition(*rows, mutation.Index)
	if position < 0 {
		return RowCommit{Index: mutation.Index, Remove: true, Outcome: PreconditionNoChange}, false
	}
	before := CloneRow((*rows)[position])
	if mutation.Precondition != nil && !mutation.Precondition(&before) {
		return RowCommit{Index: mutation.Index, Remove: true, Outcome: PreconditionRejected, Before: &before}, false
	}
	*rows = append((*rows)[:position], (*rows)[position+1:]...)
	return RowCommit{Index: mutation.Index, Remove: true, Outcome: PreconditionOK, Before: &before}, true
}

// applyMutate upserts the row the mutation names through its callback
// and reports the record and whether the write committed. A refused
// precondition or a callback that changed nothing drops only this
// mutation.
func (rows *batchRows) applyMutate(mutation types.InstanceMutation) (RowCommit, bool) {
	position := indexPosition(*rows, mutation.Index)
	status := types.InstanceStatus{Index: mutation.Index}
	var before *types.InstanceStatus
	if position >= 0 {
		status = CloneRow((*rows)[position])
		copied := CloneRow(status)
		before = &copied
	}
	if mutation.Precondition != nil && !mutation.Precondition(&status) {
		return RowCommit{Index: mutation.Index, Outcome: PreconditionRejected, Before: before}, false
	}
	if !mutation.Mutate(&status) {
		return RowCommit{Index: mutation.Index, Outcome: PreconditionNoChange, Before: before}, false
	}
	if position >= 0 {
		(*rows)[position] = CloneRow(status)
	} else {
		*rows = append(*rows, CloneRow(status))
	}
	after := CloneRow(status)
	return RowCommit{Index: mutation.Index, Outcome: PreconditionOK, Before: before, After: &after}, true
}

// validateMutationBatch rejects a batch the adapter would reject. These
// are contract violations in the caller, not states the owner status can
// be in, so they surface as errors rather than as a dropped mutation: a
// mutation that sets neither Remove nor Mutate would otherwise dereference
// a nil callback, and an OnCommit on a duplicated index cannot name which
// of the two writes it reports.
func validateMutationBatch(muts []types.InstanceMutation) error {
	counts := make(map[int32]int, len(muts))
	for i := range muts {
		counts[muts[i].Index]++
	}
	for i := range muts {
		switch {
		case muts[i].Remove && muts[i].Mutate != nil:
			return fmt.Errorf("instance mutation %d for index %d sets both Remove and Mutate", i, muts[i].Index)
		case !muts[i].Remove && muts[i].Mutate == nil:
			return fmt.Errorf("instance mutation %d for index %d sets neither Remove nor Mutate", i, muts[i].Index)
		case muts[i].OnCommit != nil && counts[muts[i].Index] > 1:
			return fmt.Errorf("instance mutation %d for index %d uses OnCommit but the index appears %d times", i, muts[i].Index, counts[muts[i].Index])
		}
	}
	return nil
}

func (s *RowStore) resolveRetryBlock(targetRevision string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) (RetryBlockCommit, bool) {
	if mutate == nil || targetRevision == "" {
		return RetryBlockCommit{}, false
	}
	block := types.RetryBlock{TargetRevision: targetRevision}
	var before *types.RetryBlock
	if existing := types.FindRetryBlock(s.retryBlocks, targetRevision); existing != nil {
		block = *existing
		copied := *existing
		before = &copied
	}
	switch mutate(&block) {
	case types.RetryBlockPersist:
		after := block
		return RetryBlockCommit{TargetRevision: targetRevision, Disposition: RetryBlockPersisted, Before: before, After: &after}, true
	case types.RetryBlockRemove:
		if before == nil {
			return RetryBlockCommit{}, false
		}
		return RetryBlockCommit{TargetRevision: targetRevision, Disposition: RetryBlockRemoved, Before: before}, true
	default:
		return RetryBlockCommit{}, false
	}
}

func (s *RowStore) applyRetryBlock(commit RetryBlockCommit) {
	position := -1
	for i := range s.retryBlocks {
		if s.retryBlocks[i].TargetRevision == commit.TargetRevision {
			position = i
			break
		}
	}
	switch commit.Disposition {
	case RetryBlockRemoved:
		if position >= 0 {
			s.retryBlocks = append(s.retryBlocks[:position], s.retryBlocks[position+1:]...)
		}
	case RetryBlockPersisted:
		if position >= 0 {
			s.retryBlocks[position] = *commit.After
			return
		}
		s.retryBlocks = append(s.retryBlocks, *commit.After)
	}
}

func (s *RowStore) rowPosition(idx int32) int {
	return indexPosition(s.rows, idx)
}

// indexPosition is where the row of this Instance index sits in rows, or
// -1 when absent.
func indexPosition(rows []types.InstanceStatus, idx int32) int {
	for i := range rows {
		if rows[i].Index == idx {
			return i
		}
	}
	return -1
}

func (s *RowStore) rowCopy(idx int32) *types.InstanceStatus {
	position := s.rowPosition(idx)
	if position < 0 {
		return nil
	}
	copied := CloneRow(s.rows[position])
	return &copied
}

func (s *RowStore) emitRow(record RowCommit) {
	record.Batch = s.batches
	if s.sink != nil {
		s.sink.RowCommitted(record)
	}
}

func (s *RowStore) emitRetryBlock(record RetryBlockCommit) {
	record.Batch = s.batches
	if s.sink != nil {
		s.sink.RetryBlockCommitted(record)
	}
}

// CloneRows deep-copies a row slice through the CRD round-trip the
// adapter performs, so a mutation cannot alias a caller's memory.
func CloneRows(rows []types.InstanceStatus) []types.InstanceStatus {
	cloned := make([]types.InstanceStatus, len(rows))
	for i := range rows {
		cloned[i] = CloneRow(rows[i])
	}
	return cloned
}

// CloneRow deep-copies one row.
func CloneRow(row types.InstanceStatus) types.InstanceStatus {
	converted := v1beta1convert.InstanceStatusFromWorkload(row)
	return v1beta1convert.InstanceStatusToWorkload(*converted.DeepCopy())
}

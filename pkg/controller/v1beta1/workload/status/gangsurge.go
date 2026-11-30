package status

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The gang-surge stamps. A gang surge is the one update whose two rows
// are written together: the SOURCE carries the operation and its
// deadline, the TARGET index carries the marker that pins the surge slot
// in the plan. They commit in one batch so no pass can observe a claim
// with no marker behind it.

// stampGangSurging stamps the SOURCE row of a gang surge:
// Phase=Updating, Op{Update, Step=Surge, SurgeIndex=k}. Step=Surge is
// what makes surge accounting and the coordination surge gate count the
// operation against MaxSurge; the SurgeIndex pointer distinguishes a
// gang surge (a new index) from a single-pod surge (an ordinal toggle).
// Idempotent.
func stampGangSurging(ctx context.Context, input types.ReconcileInput, idx, surgeIdx int32, targetRev string, strategy types.UpdateStrategyType, timeout time.Duration) error {
	now := metav1.NewTime(input.Now())
	var opened metav1.Time
	err := input.MutateInstance(ctx, idx, func(s *types.InstanceStatus) bool {
		changed := stampGangSurgeSource(s, idx, surgeIdx, targetRev, strategy, timeout, now)
		opened = s.Operation.StartedAt
		return changed
	})
	if err != nil {
		return err
	}
	return entryStampAttemptStarted(ctx, input, targetRev, opened.Time)
}

// StampGangSurgeTarget stamps the TARGET index of a gang surge:
// Phase=Creating, Op{Update, Step=GangSurgeTarget}. The same attempt
// stampGangSurging already flipped the RetryBlock for, so there is no
// flip here — once per attempt, on the source side. The marker pins the
// index in the plan so the gang pass creates its PodGroup and scale-down
// will not delete it. Creates the row if absent. Idempotent.
func StampGangSurgeTarget(ctx context.Context, input types.ReconcileInput, surgeIdx int32, targetRev string, timeout time.Duration) error {
	now := metav1.NewTime(input.Now())
	return input.MutateInstance(ctx, surgeIdx, func(s *types.InstanceStatus) bool {
		return stampGangSurgeTarget(s, surgeIdx, targetRev, timeout, now)
	})
}

func stampGangSurgeSource(s *types.InstanceStatus, idx, surgeIdx int32, targetRev string, strategy types.UpdateStrategyType, timeout time.Duration, now metav1.Time) bool {
	if s.Phase == types.InstancePhaseUpdating && s.Operation != nil &&
		s.Operation.Type == types.InstanceOperationUpdate &&
		s.Operation.Step == types.UpdateStepSurge && s.Operation.SurgeIndex != nil &&
		*s.Operation.SurgeIndex == surgeIdx && s.TargetRevision == targetRev {
		return false
	}
	k := surgeIdx
	s.Phase = types.InstancePhaseUpdating
	s.TargetRevision = targetRev
	s.Operation = &types.InstanceOperation{
		ID:             fmt.Sprintf("gangsurge-%d-%d", idx, now.Unix()),
		Type:           types.InstanceOperationUpdate,
		Step:           types.UpdateStepSurge,
		SurgeIndex:     &k,
		TargetRevision: targetRev,
		Strategy:       strategy,
		StartedAt:      now,
		LastProgressAt: now,
		Deadline:       types.DeadlineAt(now, timeout),
	}
	return true
}

func stampGangSurgeTarget(s *types.InstanceStatus, surgeIdx int32, targetRev string, timeout time.Duration, now metav1.Time) bool {
	if GangSurgeTargetClaimMatches(s, targetRev) || !EmptyGangSurgeTargetSlot(s) {
		return false
	}
	claim := gangSurgeTargetRow(surgeIdx, targetRev, types.UpdateStepGangSurgeTarget, timeout, now)
	s.Incarnation = claim.Incarnation
	s.Phase = claim.Phase
	s.TargetRevision = claim.TargetRevision
	s.Operation = claim.Operation
	return true
}

// gangSurgeTargetRow is the row a gang surge's target index carries while
// the slot is claimed: first incarnation, Creating toward targetRevision,
// under an Update operation at step with the deadline timeout gives.
func gangSurgeTargetRow(surgeIdx int32, targetRevision, step string, timeout time.Duration, now metav1.Time) types.InstanceStatus {
	return types.InstanceStatus{
		Index:          surgeIdx,
		Incarnation:    1,
		Phase:          types.InstancePhaseCreating,
		TargetRevision: targetRevision,
		Operation: &types.InstanceOperation{
			ID:             fmt.Sprintf("gangsurgetarget-%d-%d", surgeIdx, now.Unix()),
			Type:           types.InstanceOperationUpdate,
			Step:           step,
			TargetRevision: targetRevision,
			StartedAt:      now,
			LastProgressAt: now,
			Deadline:       types.DeadlineAt(now, timeout),
		},
	}
}

// StartGangSurge commits the source claim and the target marker in one
// batch, fenced on the source identity the pass decided from. Reports
// whether this pass is the one that opened the surge.
func StartGangSurge(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	surgeIdx int32,
	targetRev string,
	strategy types.UpdateStrategyType,
	timeout time.Duration,
) (bool, error) {
	if source == nil {
		return false, nil
	}
	if input.ApplyInstanceMutationsWithRetryBlock == nil {
		if err := stampGangSurging(ctx, input, source.Index, surgeIdx, targetRev, strategy, timeout); err != nil {
			return false, err
		}
		if err := StampGangSurgeTarget(ctx, input, surgeIdx, targetRev, timeout); err != nil {
			return false, err
		}
		return true, nil
	}
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}

	now := metav1.NewTime(input.Now())
	sourceIdentity := Capture(source)
	desiredSource := Clone(*source)
	stampGangSurgeSource(&desiredSource, source.Index, surgeIdx, targetRev, strategy, timeout, now)
	desiredSourceIdentity := Capture(&desiredSource)
	desiredTarget := types.InstanceStatus{Index: surgeIdx}
	stampGangSurgeTarget(&desiredTarget, surgeIdx, targetRev, timeout, now)
	desiredTargetIdentity := Capture(&desiredTarget)
	sourceMutation := types.InstanceMutation{
		Index: source.Index,
		Mutate: func(status *types.InstanceStatus) bool {
			return stampGangSurgeSource(status, source.Index, surgeIdx, targetRev, strategy, timeout, now)
		},
		BatchPrecondition: write.guard(func(rows types.InstanceMutationSnapshot) bool {
			currentTarget, found := rows.Instances[surgeIdx]
			return sourceIdentity.holds(rows) && (!found || EmptyGangSurgeTargetSlot(&currentTarget))
		}),
		Postcondition: func(status *types.InstanceStatus) bool {
			return status != nil && desiredSourceIdentity.Matches(*status)
		},
		OnCommit: write.recordCommit,
	}
	targetMutation := types.InstanceMutation{
		Index: surgeIdx,
		Mutate: func(status *types.InstanceStatus) bool {
			return stampGangSurgeTarget(status, surgeIdx, targetRev, timeout, now)
		},
		Postcondition: func(status *types.InstanceStatus) bool {
			return status != nil && desiredTargetIdentity.Matches(*status)
		},
	}
	return write.commit(ctx, input, []types.InstanceMutation{sourceMutation, targetMutation}, targetRev, RetryBlockStartAttemptAt(desiredSource.Operation.StartedAt.Time))
}

// StampGangSurgeDrainStep moves a gang surge's SOURCE from Step=Surge to
// Step=SurgeDrain, fenced on both rows of the pair still being the pair
// the pass read: the source identity, and the target still carrying the
// live marker for the source's revision. Reports whether the source is
// on SurgeDrain afterwards — by this write or a previous one.
func StampGangSurgeDrainStep(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	target *types.InstanceStatus,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}

	targetIdentity := Capture(target)
	targetHolds := func(rows types.InstanceMutationSnapshot) bool {
		currentTarget := rows.Instances[target.Index]
		return targetIdentity.holds(rows) &&
			GangSurgeActiveTargetClaimMatches(&currentTarget, source.Operation.TargetRevision)
	}
	step := write.stepTransition(Capture(source), types.UpdateStepSurgeDrain, targetHolds, input.Now)
	return write.commit(ctx, input, []types.InstanceMutation{step}, "", nil)
}

// StampGangSurgeTargetReady is the gang surge's promote terminator: the
// TARGET goes Ready on targetRevision with its marker cleared, fenced on
// the source identity, the target identity and the live marker. Success
// at targetRevision also prunes its RetryBlock. Reports whether this
// pass promoted.
func StampGangSurgeTargetReady(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	target *types.InstanceStatus,
	targetRevision string,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}

	sourceIdentity := Capture(source)
	targetIdentity := Capture(target)
	mutation := ReadyOnRevisionMutation(target.Index, targetRevision, input.Now())
	mutation.BatchPrecondition = write.guard(func(rows types.InstanceMutationSnapshot) bool {
		currentTarget := rows.Instances[target.Index]
		return sourceIdentity.holds(rows) && targetIdentity.holds(rows) &&
			GangSurgeActiveTargetClaimMatches(&currentTarget, targetRevision)
	})
	mutation.Postcondition = func(row *types.InstanceStatus) bool {
		return promotedRow(row, target, targetRevision)
	}
	return write.promote(ctx, input, mutation, targetRevision)
}

// ResetGangSurgeSource releases a source claim whose target slot turned
// out to be occupied: the source goes back to Ready on its running
// revision, or to the fresh-start Failed shape when it never ran one, and
// the occupied target is not touched. The strong path
// guards both lifecycle identities in one authoritative snapshot;
// compatibility adapters confirm the target and source independently
// through their fresh mutation reads. Reports whether this pass reset.
func ResetGangSurgeSource(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	target *types.InstanceStatus,
) (bool, error) {
	sourceIdentity := Capture(source)
	targetIdentity := Capture(target)
	reset := stoppedSurgeSourceReset(source, source.RunningRevision, input.Now())

	if input.ApplyInstanceMutationsWithRetryBlock != nil {
		write, err := newGuardedWrite(input)
		if err != nil {
			return false, err
		}
		reset.BatchPrecondition = write.guard(func(rows types.InstanceMutationSnapshot) bool {
			return sourceIdentity.holds(rows) && targetIdentity.holds(rows)
		})
		reset.OnCommit = write.recordCommit
		return write.commit(ctx, input, []types.InstanceMutation{reset}, "", nil)
	}

	if input.MutateInstance == nil {
		return false, fmt.Errorf("gang surge target conflict requires a status mutation adapter")
	}
	targetMatched := false
	if err := input.MutateInstance(ctx, target.Index, func(current *types.InstanceStatus) bool {
		targetMatched = targetIdentity.Matches(*current)
		return false
	}); err != nil {
		return false, err
	}
	if !targetMatched {
		return false, nil
	}
	sourceMatched := false
	if err := input.MutateInstance(ctx, source.Index, func(current *types.InstanceStatus) bool {
		sourceMatched = sourceIdentity.Matches(*current)
		if !sourceMatched {
			return false
		}
		return reset.Mutate(current)
	}); err != nil {
		return false, err
	}
	return sourceMatched, nil
}

// StampGangSurgeTargetCleanupStep moves a gang surge's TARGET marker
// from its live step to Step=GangSurgeTargetCleanup: the slot is being
// collected, not claimed. Fenced on the source identity and the marker
// identity. Reports whether the marker is on the cleanup step afterwards
// — by this write or a previous one.
func StampGangSurgeTargetCleanupStep(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	marker *types.InstanceStatus,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}

	sourceIdentity := Capture(source)
	step := write.stepTransition(Capture(marker), types.UpdateStepGangSurgeTargetCleanup, sourceIdentity.holds, nil)
	return write.commit(ctx, input, []types.InstanceMutation{step}, "", nil)
}

// RestoreGangSurgeTargetCleanup closes the resumable gap between a
// source whose surge is being abandoned and the cleanup claim its
// target should carry: an absent slot gets the cleanup claim, a live
// claim is moved to the cleanup step, and an existing cleanup claim
// is confirmed. Fenced on the source identity. Reports whether the
// cleanup claim is in place afterwards.
func RestoreGangSurgeTargetCleanup(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	surgeIdx int32,
	targetRevision string,
	timeout time.Duration,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}
	claim, err := write.restoreGangSurgeSlot(ctx, input, gangSurgeSlotRestore{
		source:   source,
		surgeIdx: surgeIdx,
		revision: targetRevision,
		step:     types.UpdateStepGangSurgeTargetCleanup,
		timeout:  timeout,
		moveClaim: func(row *types.InstanceStatus) {
			row.Operation.Step = types.UpdateStepGangSurgeTargetCleanup
		},
		settled: func(row, _ *types.InstanceStatus) bool {
			return row != nil && row.Index == surgeIdx &&
				GangSurgeCleanupTargetClaimMatches(row, targetRevision)
		},
	})
	return claim != GangSurgeTargetMarkerUnclaimed, err
}

// ResetGangSurgeSourceAndRemoveMarker ends an abandoned gang surge in
// one batch: the SOURCE goes back to Ready on sourceRunningRev, or to the
// fresh-start Failed shape when it never ran a revision, and the
// TARGET's cleanup marker is removed, with the failed revision's
// RetryBlock disposition committed in the same write. Fenced on both
// identities, proved once before the adapter finalizes the surge index's
// own resources and again on the write. Reports whether this pass
// committed the reset.
func ResetGangSurgeSourceAndRemoveMarker(
	ctx context.Context,
	deps types.Deps,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	marker *types.InstanceStatus,
	surgeIdx int32,
	sourceRunningRev string,
	failedTargetRev string,
	failureReason string,
	cause types.FailureCause,
) (bool, error) {
	if source == nil {
		return false, nil
	}
	reset := stoppedSurgeSourceReset(source, sourceRunningRev, input.Now())
	var counted *countedFailure
	if input.MutateRetryBlock != nil && failedTargetRev != "" {
		failure := AttemptFailure{TargetRevision: failedTargetRev, Reason: failureReason, Cause: cause}
		counted = failure.counted(input, metav1.NewTime(input.Now()))
	}
	committed, err := endGangSurgePair(ctx, deps, input, source, marker, surgeIdx, sourceRunningRev, reset, counted.revision(), counted.write())
	if err == nil && committed {
		input.RetryHoldCommitted(failedTargetRev, counted.heldAttempts(), failureReason)
	}
	return committed, err
}

// stoppedSurgeSourceReset is the write that returns the source of a gang surge
// that stopped to runningRevision, with the postcondition that the row written
// is the source read, settled there: the same identity, Ready on the revision,
// or Failed with no operation when it ran none.
func stoppedSurgeSourceReset(source *types.InstanceStatus, runningRevision string, now time.Time) types.InstanceMutation {
	reset := AbandonedSurgeSourceMutation(source.Index, runningRevision, now)
	reset.Postcondition = func(row *types.InstanceStatus) bool {
		return row != nil && row.Index == source.Index &&
			row.Incarnation == source.Incarnation &&
			AbandonedSurgeSourceSettled(row, runningRevision) &&
			row.ActiveOrdinal == source.ActiveOrdinal
	}
	return reset
}

// HoldGangSurgeSourceAndRemoveMarker ends a gang surge whose pinned
// revision admits no further attempt, in one batch: the SOURCE is left
// Failed with no operation and termination recorded, on the revision it
// ran, and the TARGET's cleanup marker is removed. The ladder already
// holds, so no RetryBlock is written. Fenced like the reset. Reports
// whether this pass committed the hold.
func HoldGangSurgeSourceAndRemoveMarker(
	ctx context.Context,
	deps types.Deps,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	marker *types.InstanceStatus,
	surgeIdx int32,
	termination *types.InstanceTermination,
) (bool, error) {
	if source == nil {
		return false, nil
	}
	hold := FailedWithoutOperationMutation(source.Index, termination)
	hold.Postcondition = func(row *types.InstanceStatus) bool {
		return row != nil && row.Index == source.Index &&
			row.Incarnation == source.Incarnation &&
			row.Phase == types.InstancePhaseFailed && row.Operation == nil
	}
	return endGangSurgePair(ctx, deps, input, source, marker, surgeIdx, "", hold, "", nil)
}

// FailedWithoutOperationMutation ends the attempt a row carries where it
// stands: Phase Failed, the operation released, termination recorded. The
// revisions the row ran and converged toward are left as they were.
func FailedWithoutOperationMutation(idx int32, termination *types.InstanceTermination) types.InstanceMutation {
	return types.InstanceMutation{Index: idx, Mutate: func(s *types.InstanceStatus) bool {
		if s.Phase == types.InstancePhaseFailed && s.Operation == nil && sameFailureIdentity(s.LastFailure, termination) {
			return false
		}
		s.Phase = types.InstancePhaseFailed
		s.Operation = nil
		if termination != nil {
			captured := *termination
			s.LastFailure = &captured
		}
		return true
	}}
}

// OME checks both gangs before cleanup and again when it ends the old gang's
// operation, removes the pair record and applies the requested retry change.
func endGangSurgePair(
	ctx context.Context, deps types.Deps, input types.ReconcileInput,
	oldGang, pairRecord *types.InstanceStatus, newGangIndex int32,
	prunedRevision string, end types.InstanceMutation,
	retryRevision string, mutateRetryBlock func(*types.RetryBlock) types.RetryBlockDisposition,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil || pairRecord == nil {
		return false, err
	}
	guard := write.guard(sameGangSurgePair(Capture(oldGang), Capture(pairRecord), newGangIndex))
	if held, err := guardHolds(ctx, input, oldGang.Index, guard); !held {
		return false, err
	}
	if err := pruneOldGangRetry(ctx, input, prunedRevision); err != nil {
		return false, err
	}
	if complete, err := finalizeNewGangResources(ctx, input, newGangIndex); err != nil || !complete {
		return false, err
	}

	end.BatchPrecondition = guard
	end.OnCommit = func(_, _ *types.InstanceStatus) {
		write.committed = true
		deps.ExpectationsCache().Forget(input.Key.Namespace, input.Key.OwnerName, input.Key.Component, newGangIndex)
	}
	removeRecord := types.InstanceMutation{Index: newGangIndex, Remove: true}
	return write.commit(ctx, input, []types.InstanceMutation{end, removeRecord}, retryRevision, mutateRetryBlock)
}

// Each index must still identify the gang and operation the pass read.
// An old gang with no open operation can match.
func sameGangSurgePair(oldGang, pairRecord Identity, newGangIndex int32) func(types.InstanceMutationSnapshot) bool {
	return func(rows types.InstanceMutationSnapshot) bool {
		current, found := rows.Instances[newGangIndex]
		return oldGang.holds(rows) && found && pairRecord.Matches(current)
	}
}

// Only a retry record the pass saw for the old gang's revision can need pruning.
func pruneOldGangRetry(requestContext context.Context, input types.ReconcileInput, revision string) error {
	if revision == "" || types.FindRetryBlock(input.ObservedState.RetryBlocks, revision) == nil {
		return nil
	}
	return RetryBlockPruneOnPromote(requestContext, input, revision)
}

// The pair can end when the new gang's resources are gone or the adapter needs no cleanup.
func finalizeNewGangResources(requestContext context.Context, input types.ReconcileInput, newGangIndex int32) (bool, error) {
	if input.FinalizeInstanceResources == nil {
		return true, nil
	}
	return input.FinalizeInstanceResources(requestContext, newGangIndex)
}

// GangSurgeTargetMarker reports which marker state a target slot was
// found in.
type GangSurgeTargetMarker uint8

const (
	// GangSurgeTargetMarkerUnclaimed: no marker, and none written.
	GangSurgeTargetMarkerUnclaimed GangSurgeTargetMarker = iota
	// GangSurgeTargetMarkerActive: the live marker is already there.
	GangSurgeTargetMarkerActive
	// GangSurgeTargetMarkerRestored: this pass wrote the marker, so a
	// fresh reconcile must observe it before any external effect.
	GangSurgeTargetMarkerRestored
	// GangSurgeTargetMarkerCleanup: the marker is there, in its cleanup
	// step — the slot is being collected, not claimed.
	GangSurgeTargetMarkerCleanup
)

// RestoreGangSurgeTarget closes the resumable gap between the source's
// committed surge claim and its target claim. The result identifies the
// authoritative claim state. The strong path binds target creation to
// the exact source operation on every conflict retry.
func RestoreGangSurgeTarget(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	surgeIdx int32,
	targetRev string,
	timeout time.Duration,
) (GangSurgeTargetMarker, error) {
	if source == nil || source.Operation == nil {
		return GangSurgeTargetMarkerUnclaimed, nil
	}
	if input.ApplyInstanceMutationsWithRetryBlock == nil {
		if input.FinalizeInstanceResources != nil {
			return GangSurgeTargetMarkerUnclaimed, fmt.Errorf("gang surge target recovery requires the owner-aware atomic status adapter")
		}
		if err := StampGangSurgeTarget(ctx, input, surgeIdx, targetRev, timeout); err != nil {
			return GangSurgeTargetMarkerUnclaimed, err
		}
		return GangSurgeTargetMarkerRestored, nil
	}
	write, err := newGuardedWrite(input)
	if err != nil {
		return GangSurgeTargetMarkerUnclaimed, err
	}
	return write.restoreGangSurgeSlot(ctx, input, gangSurgeSlotRestore{
		source:   source,
		surgeIdx: surgeIdx,
		revision: targetRev,
		step:     types.UpdateStepGangSurgeTarget,
		timeout:  timeout,
		settled:  sameRestoredGangSurgeTarget,
	})
}

// gangSurgeSlotRestore names the form a pair's replacement row takes at
// the surge index: the claim at step for revision, under the source as
// the pass read it, with the deadline timeout gives. moveClaim is what
// the write does with the pair's claim found at the other step; nil
// leaves such a claim as it stands and counts it done. settled is the
// postcondition, asked with the row an empty slot is claimed with.
type gangSurgeSlotRestore struct {
	source    *types.InstanceStatus
	surgeIdx  int32
	revision  string
	step      string
	timeout   time.Duration
	moveClaim func(*types.InstanceStatus)
	settled   func(row, desired *types.InstanceStatus) bool
}

// A restore reports the pair's existing step or that this write restored the record.
func (w *guardedWrite) restoreGangSurgeSlot(ctx context.Context, input types.ReconcileInput, r gangSurgeSlotRestore) (GangSurgeTargetMarker, error) {
	slot := gangSurgeSlotWrite{
		request: r, write: w,
		desired: gangSurgeTargetRow(r.surgeIdx, r.revision, r.step, r.timeout, metav1.NewTime(input.Now())),
		oldGang: Capture(r.source),
	}
	mutation := types.InstanceMutation{
		Index:             r.surgeIdx,
		BatchPrecondition: w.guard(slot.canRestorePairRecord),
		Mutate:            slot.restorePairRecord,
		Postcondition:     func(row *types.InstanceStatus) bool { return r.settled(row, &slot.desired) },
		OnCommit: func(_, _ *types.InstanceStatus) {
			slot.result, w.committed = GangSurgeTargetMarkerRestored, true
		},
	}
	done, err := w.commit(ctx, input, []types.InstanceMutation{mutation}, "", nil)
	if err != nil || !done {
		return GangSurgeTargetMarkerUnclaimed, err
	}
	return slot.result, nil
}

// Each retry reads the old gang and the pair's record again before reporting a result.
type gangSurgeSlotWrite struct {
	request gangSurgeSlotRestore
	write   *guardedWrite
	desired types.InstanceStatus
	oldGang Identity
	result  GangSurgeTargetMarker
}

// The old gang must still match. The new gang's index must be absent or hold the pair's record.
func (s *gangSurgeSlotWrite) canRestorePairRecord(rows types.InstanceMutationSnapshot) bool {
	s.result = GangSurgeTargetMarkerUnclaimed
	if !s.oldGang.holds(rows) {
		return false
	}
	current, found := rows.Instances[s.request.surgeIdx]
	if !found {
		return true
	}
	claim := gangSurgeClaimOf(&current, s.request.revision)
	if claim == GangSurgeTargetMarkerUnclaimed {
		return false
	}
	s.confirmKeptRecord(claim)
	return true
}

// An empty row can take the record. The pair's own record can stay or change steps.
func (s *gangSurgeSlotWrite) restorePairRecord(row *types.InstanceStatus) bool {
	switch claim := gangSurgeClaimOf(row, s.request.revision); {
	case claim == GangSurgeTargetMarkerUnclaimed:
		return s.fillEmptySlot(row)
	case s.confirmKeptRecord(claim):
		return false
	default:
		s.request.moveClaim(row)
		return true
	}
}

// Another occupant keeps its row. An empty row gets its own copy for this write attempt.
func (s *gangSurgeSlotWrite) fillEmptySlot(row *types.InstanceStatus) bool {
	if !EmptyGangSurgeTargetSlot(row) {
		return false
	}
	*row = Clone(s.desired)
	return true
}

// A record at the requested step stays, as does the other step when the caller requests no move.
func (s *gangSurgeSlotWrite) confirmKeptRecord(claim GangSurgeTargetMarker) bool {
	if claim != gangSurgeClaimAt(s.request.step) && s.request.moveClaim != nil {
		return false
	}
	s.result, s.write.confirmed = claim, true
	return true
}

// gangSurgeClaimOf reports the pair's claim row carries for revision:
// the live claim, the cleanup claim, or Unclaimed for anything else.
func gangSurgeClaimOf(row *types.InstanceStatus, revision string) GangSurgeTargetMarker {
	switch {
	case GangSurgeActiveTargetClaimMatches(row, revision):
		return GangSurgeTargetMarkerActive
	case GangSurgeCleanupTargetClaimMatches(row, revision):
		return GangSurgeTargetMarkerCleanup
	}
	return GangSurgeTargetMarkerUnclaimed
}

// gangSurgeClaimAt is the claim a target row at step reads as.
func gangSurgeClaimAt(step string) GangSurgeTargetMarker {
	if step == types.UpdateStepGangSurgeTargetCleanup {
		return GangSurgeTargetMarkerCleanup
	}
	return GangSurgeTargetMarkerActive
}

// EmptyGangSurgeTargetSlot reports whether a slot carries nothing at all
// — the only shape a surge may claim.
func EmptyGangSurgeTargetSlot(status *types.InstanceStatus) bool {
	return status != nil && status.Incarnation == 0 && status.Phase == types.InstancePhaseEmpty &&
		status.RunningRevision == "" && status.TargetRevision == "" && status.Operation == nil &&
		status.PodCount == 0 && status.ServingPodCount == 0 && status.AvailablePodCount == 0 &&
		!status.Admitted && len(status.Conditions) == 0 && status.LastFailure == nil
}

// gangSurgeTargetMatches reports the live marker in full: the active
// claim, on a row still in Creating at the GangSurgeTarget step.
func gangSurgeTargetMatches(status *types.InstanceStatus, targetRevision string) bool {
	return GangSurgeActiveTargetClaimMatches(status, targetRevision) &&
		status.Phase == types.InstancePhaseCreating &&
		status.Operation.Step == types.UpdateStepGangSurgeTarget
}

// GangSurgeTargetClaimMatches reports either marker for targetRevision:
// the live claim or the cleanup one the collection leaves behind.
func GangSurgeTargetClaimMatches(status *types.InstanceStatus, targetRevision string) bool {
	return GangSurgeActiveTargetClaimMatches(status, targetRevision) ||
		GangSurgeCleanupTargetClaimMatches(status, targetRevision)
}

// GangSurgeActiveTargetClaimMatches reports the live target claim.
func GangSurgeActiveTargetClaimMatches(status *types.InstanceStatus, targetRevision string) bool {
	return gangSurgeTargetClaim(status, targetRevision, types.UpdateStepGangSurgeTarget)
}

// GangSurgeCleanupTargetClaimMatches reports the cleanup claim: the
// marker a collection of the surge slot is running under.
func GangSurgeCleanupTargetClaimMatches(status *types.InstanceStatus, targetRevision string) bool {
	return gangSurgeTargetClaim(status, targetRevision, types.UpdateStepGangSurgeTargetCleanup)
}

// gangSurgeTargetClaim reports a target slot's claim for targetRevision at
// step: an Update operation at that step toward targetRevision, on a row
// converging toward it.
func gangSurgeTargetClaim(status *types.InstanceStatus, targetRevision, step string) bool {
	return status != nil && status.TargetRevision == targetRevision && status.Operation != nil &&
		status.Operation.Type == types.InstanceOperationUpdate &&
		status.Operation.Step == step &&
		status.Operation.TargetRevision == targetRevision
}

func sameRestoredGangSurgeTarget(current, desired *types.InstanceStatus) bool {
	return current != nil && desired != nil && gangSurgeTargetMatches(current, desired.TargetRevision) &&
		current.Index == desired.Index && current.Incarnation == desired.Incarnation &&
		current.Operation.ID == desired.Operation.ID
}

// StampReplacementLost records on a gang surge SOURCE that its replacement
// gang lost members after the hand-over: Phase Failed with the operation
// kept and its deadline cleared (keepOperationWithoutDeadline), termination
// on LastFailure. The attempt that died is closed for the retry record to
// count; a later pass starts the next attempt under a deadline of its own,
// or holds the pair. A row already Failed on the same loss, or one with no
// operation left, is a no-op.
func StampReplacementLost(termination *types.InstanceTermination) func(*types.InstanceStatus) bool {
	return func(s *types.InstanceStatus) bool {
		if s.Phase == "" || s.Operation == nil {
			return false
		}
		changed := false
		if s.Phase != types.InstancePhaseFailed {
			s.Phase = types.InstancePhaseFailed
			keepOperationWithoutDeadline(s)
			changed = true
		}
		if termination != nil && (changed || !sameFailureIdentity(s.LastFailure, termination)) {
			captured := *termination
			s.LastFailure = &captured
			changed = true
		}
		return changed
	}
}

// RecordReplacementLost returns the loss saved on the instance. Cleanup can run
// again after more pods disappear and needs the count and time that ended the attempt.
func RecordReplacementLost(ctx context.Context, input types.ReconcileInput, idx int32, loss *types.InstanceTermination) (*types.InstanceTermination, bool, error) {
	writeLoss := StampReplacementLost(loss)
	var saved *types.InstanceTermination
	committed, err := ApplyStamp(ctx, input, idx, func(row *types.InstanceStatus) bool {
		changed := writeLoss(row)
		saved = row.LastFailure
		return changed
	})
	return saved, committed, err
}

// RearmGangSurgeRebuild starts replacing a lost gang member immediately because its loss already counted.
// The write checks the source's identity and clears the replacement's placement wait.
func RearmGangSurgeRebuild(
	ctx context.Context,
	input types.ReconcileInput,
	source, replacement *types.InstanceStatus,
	timeout time.Duration,
) (bool, error) {
	targetRevision, ok := gangSurgeRebuildTarget(source)
	if !ok {
		return false, nil
	}
	clears := endedAttemptWaitClear(replacement, targetRevision)
	rebuild := newGangSurgeRebuild(source, clears, input.Now(), timeout)
	if input.ApplyInstanceMutationsWithRetryBlock == nil {
		return rebuild.commitWithoutBatch(ctx, input)
	}
	return rebuild.commitInBatch(ctx, input)
}

// The operation records the revision to use when a replacement loses a member.
func gangSurgeRebuildTarget(source *types.InstanceStatus) (string, bool) {
	if source == nil || source.Operation == nil || source.Operation.TargetRevision == "" {
		return "", false
	}
	return source.Operation.TargetRevision, true
}

// Both writers use the same source identity, retry count and clock reading.
type gangSurgeRebuild struct {
	identity Identity
	retry    int32
	started  metav1.Time
	deadline metav1.Time
	target   string
	source   *types.InstanceStatus
	clears   []types.InstanceMutation
}

func newGangSurgeRebuild(source *types.InstanceStatus, clears []types.InstanceMutation, now time.Time, timeout time.Duration) gangSurgeRebuild {
	started := metav1.NewTime(now)
	return gangSurgeRebuild{
		identity: Capture(source),
		retry:    source.Operation.RetryCount + 1,
		started:  started,
		deadline: types.DeadlineAt(started, timeout),
		target:   source.Operation.TargetRevision,
		source:   source,
		clears:   clears,
	}
}

// A later pass may have started another operation on this source.
func (rebuild gangSurgeRebuild) openAttempt(row *types.InstanceStatus) bool {
	if !rebuild.identity.Matches(*row) {
		return false
	}
	row.Phase = types.InstancePhaseUpdating
	operation := *row.Operation
	operation.RetryCount = rebuild.retry
	operation.StartedAt = rebuild.started
	operation.LastProgressAt = rebuild.started
	operation.Deadline = rebuild.deadline
	row.Operation = &operation
	return true
}

// A failed wait write stops the rebuild. A replacement claimed by another operation keeps its wait.
func (rebuild gangSurgeRebuild) commitWithoutBatch(ctx context.Context, input types.ReconcileInput) (bool, error) {
	for _, clear := range rebuild.clears {
		if err := input.MutateInstance(ctx, clear.Index, clear.Mutate); err != nil {
			return false, err
		}
	}
	// The wait writer may refresh the rows the caller read in place.
	committed := false
	if err := input.MutateInstance(ctx, rebuild.source.Index, func(row *types.InstanceStatus) bool {
		committed = rebuild.openAttempt(row)
		return committed
	}); err != nil || !committed {
		return false, err
	}
	if input.MutateRetryBlock == nil {
		return true, nil
	}
	if err := input.MutateRetryBlock(ctx, rebuild.target, RetryBlockStartAttempt); err != nil {
		return true, fmt.Errorf("mark retry in progress (rev=%s): %w", rebuild.target, err)
	}
	return true, nil
}

// The source, replacement wait and retry record share one status write.
func (rebuild gangSurgeRebuild) commitInBatch(ctx context.Context, input types.ReconcileInput) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}
	mutation := types.InstanceMutation{
		Index:             rebuild.source.Index,
		Mutate:            rebuild.openAttempt,
		BatchPrecondition: write.guard(rebuild.identity.holds),
		Postcondition:     rebuild.matchesOpenedAttempt,
		OnCommit:          write.recordCommit,
	}
	return write.commit(ctx, input, append([]types.InstanceMutation{mutation}, rebuild.clears...), rebuild.target, RetryBlockStartAttempt)
}

func (rebuild gangSurgeRebuild) matchesOpenedAttempt(row *types.InstanceStatus) bool {
	return row != nil && row.Phase == types.InstancePhaseUpdating &&
		row.Operation != nil && row.Operation.RetryCount == rebuild.retry
}

// endedAttemptWaitClear is the mutation that retires the placement wait a
// gang surge replacement's row recorded for the attempt that ended, for
// the write that opens the next attempt to carry. It is empty when the
// row the pass read records none, so that write names no row it would
// leave unchanged. The row is cleared only while it still holds the
// pair's live claim on targetRevision.
func endedAttemptWaitClear(replacement *types.InstanceStatus, targetRevision string) []types.InstanceMutation {
	if replacement == nil || replacement.Operation == nil || replacement.Operation.PlacementWaitSince == nil {
		return nil
	}
	return []types.InstanceMutation{{
		Index: replacement.Index,
		Mutate: func(s *types.InstanceStatus) bool {
			return GangSurgeActiveTargetClaimMatches(s, targetRevision) && clearPlacementWait(s)
		},
		Postcondition: func(row *types.InstanceStatus) bool {
			return row != nil && (!GangSurgeActiveTargetClaimMatches(row, targetRevision) || row.Operation.PlacementWaitSince == nil)
		},
	}}
}

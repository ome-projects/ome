package status

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The migration stamps. A migration writes a PAIR of rows: the SOURCE
// goes to Migrating pinned to its surge, the SURGE is seeded Creating
// pinned back to its source, and both carry the request's UUID so every
// later write can prove it is acting on the pair it read. The pin is the
// only fact on the row; migration facts live on the owner's
// status.migrations record.

// MigrationRole picks which side of the migration pair a pin is written
// for — source goes to Phase=Migrating with sibling=surge; surge goes to
// Phase=Creating with sibling=source and Incarnation seeded.
type MigrationRole int

const (
	MigrationRoleSource MigrationRole = iota
	MigrationRoleSurge
)

// StampMigrationPin writes one side of the migration pair. revisionName
// is the revision the replacement renders when that is not the source's
// running revision; empty means the source's. Idempotent on (Phase,
// Operation.Type, RequestUUID).
func StampMigrationPin(ctx context.Context, input types.ReconcileInput, idx, siblingIdx int32, role MigrationRole, uuid, revisionName string, timeout time.Duration) error {
	mutation := MigrationPinMutation(input, idx, siblingIdx, role, uuid, revisionName, timeout)
	return input.MutateInstance(ctx, mutation.Index, mutation.Mutate)
}

// MigrationPinMutation is the migration pin as a mutation, for the pass
// that commits both sides of the pair in one batch. The Operation it
// writes is a pin — Type + RequestUUID (+ SurgeIndex for pair
// correlation) plus the timing fields the deadline machinery reads, and
// TargetRevision when the replacement renders a revision other than the
// source's running one (a move admitted while a roll could take the
// source builds on the roll's target); migration facts (FromNode, hints,
// reason) live on the owner's status.migrations record, not on the row.
func MigrationPinMutation(input types.ReconcileInput, idx, siblingIdx int32, role MigrationRole, uuid, revisionName string, timeout time.Duration) types.InstanceMutation {
	now := metav1.NewTime(input.Now())
	siblingPtr := siblingIdx
	wantPhase := types.InstancePhaseMigrating
	idSuffix := ""
	if role == MigrationRoleSurge {
		wantPhase = types.InstancePhaseCreating
		idSuffix = "-surge"
	}
	return types.InstanceMutation{Index: idx, Mutate: func(s *types.InstanceStatus) bool {
		if role == MigrationRoleSource && s.Phase == "" {
			// Fresh-empty slot from the append path: the source status
			// was removed out from under us — don't resurrect it. The
			// surge role legitimately seeds a fresh slot.
			return false
		}
		if s.Phase == wantPhase &&
			s.Operation != nil && s.Operation.Type == types.InstanceOperationMigrate &&
			s.Operation.RequestUUID == uuid {
			return false
		}
		if role == MigrationRoleSurge && s.Incarnation == 0 {
			s.Incarnation = 1
		}
		s.Phase = wantPhase
		s.Operation = &types.InstanceOperation{
			ID:             fmt.Sprintf("migrate-%s%s-%d", uuid, idSuffix, now.Unix()),
			Type:           types.InstanceOperationMigrate,
			Step:           types.MigrateStepCreateSurge,
			RequestUUID:    uuid,
			SurgeIndex:     &siblingPtr,
			TargetRevision: revisionName,
			StartedAt:      now,
			LastProgressAt: now,
			Deadline:       types.DeadlineAt(now, timeout),
		}
		return true
	}}
}

// StartMigration records a move on the source Instance and its replacement in one write.
// It checks the versions before writing. After an uncertain response, it confirms the move
// by checking that both rows still name the request and point to each other.
func StartMigration(
	ctx context.Context,
	input types.ReconcileInput,
	source, replacement *types.InstanceStatus,
	requestUUID string,
	replacementIndex int32,
	revisionName string,
	timeout time.Duration,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}
	sourceRow := migrationStartRow{source, func(row *types.InstanceStatus) bool {
		return MigrationSourceOwnsRemoval(row, requestUUID, replacementIndex)
	}}
	replacementRow := migrationStartRow{replacement, func(row *types.InstanceStatus) bool {
		return MigrationSurgeOwnsPromotion(row, requestUUID, source.Index)
	}}
	allowed := migrationStartAllowed(input, sourceRow, replacementRow, replacementIndex, revisionName)
	sourceMutation := MigrationPinMutation(input, source.Index, replacementIndex, MigrationRoleSource, requestUUID, revisionName, timeout)
	sourceMutation.BatchPrecondition = write.guard(func(rows types.InstanceMutationSnapshot) bool {
		write.confirmed = allowed(rows)
		return write.confirmed
	})
	sourceMutation.Postcondition = sourceRow.ownsMove
	replacementMutation := MigrationPinMutation(input, replacementIndex, source.Index, MigrationRoleSurge, requestUUID, revisionName, timeout)
	replacementMutation.Postcondition = replacementRow.ownsMove
	return write.commit(ctx, input, []types.InstanceMutation{sourceMutation, replacementMutation}, "", nil)
}

type migrationStartRow struct {
	read     *types.InstanceStatus
	ownsMove func(*types.InstanceStatus) bool
}

// expectedRevision keeps the version the pass saw on an existing move.
func (row migrationStartRow) expectedRevision(requested string) string {
	if row.ownsMove(row.read) {
		return row.read.Operation.TargetRevision
	}
	return requested
}

// matchesRead accepts the same row identity, or a missing row if it was also missing at the read.
func (row migrationStartRow) matchesRead(input types.ReconcileInput, index int32) func(types.InstanceMutationSnapshot) bool {
	guard, state := Guard(input, index, row.read)
	return func(rows types.InstanceMutationSnapshot) bool {
		return guard(rows) && (state.Matched || row.read == nil)
	}
}

func migrationStartAllowed(
	input types.ReconcileInput,
	source, replacement migrationStartRow,
	replacementIndex int32,
	revisionName string,
) func(types.InstanceMutationSnapshot) bool {
	sourceMatchesRead := source.matchesRead(input, source.read.Index)
	replacementMatchesRead := replacement.matchesRead(input, replacementIndex)
	sourceVersion := source.expectedRevision(revisionName)
	replacementVersion := replacement.expectedRevision(revisionName)
	return func(rows types.InstanceMutationSnapshot) bool {
		currentSource, sourceFound := rows.Instances[source.read.Index]
		currentReplacement, replacementFound := rows.Instances[replacementIndex]
		sourceOwnsMove := sourceFound && source.ownsMove(&currentSource)
		bothOwnMove := sourceOwnsMove && replacementFound && replacement.ownsMove(&currentReplacement)
		replacementAbsentAtBothReads := replacement.read == nil && !replacementFound

		// Another pass can record this move after the read. Check its versions before requiring unchanged rows.
		switch {
		case bothOwnMove:
			return currentSource.Operation.TargetRevision == sourceVersion &&
				currentReplacement.Operation.TargetRevision == replacementVersion
		case sourceOwnsMove && replacementAbsentAtBothReads:
			return currentSource.Operation.TargetRevision == sourceVersion
		default:
			return sourceMatchesRead(rows) && replacementMatchesRead(rows)
		}
	}
}

// SetMigrationRevision changes the version on one side of a move while both rows still
// belong to the attempts that requested the write. Both keep their original clocks.
func SetMigrationRevision(ctx context.Context, input types.ReconcileInput, row, peer *types.InstanceStatus, revisionName string) error {
	write, err := newGuardedWrite(input)
	if err != nil {
		return err
	}
	before, sibling := Capture(row), Capture(peer)
	after := before
	after.operation.fields.targetRevision = revisionName
	mutation := types.InstanceMutation{
		Index: row.Index,
		BatchPrecondition: write.guard(func(snapshot types.InstanceMutationSnapshot) bool {
			return snapshot.OwnerGeneration == input.OwnerObject.GetGeneration() && before.holds(snapshot) && sibling.holds(snapshot)
		}),
		Mutate: func(current *types.InstanceStatus) bool {
			op := *current.Operation
			op.TargetRevision = revisionName
			current.Operation = &op
			return true
		},
		Postcondition: func(current *types.InstanceStatus) bool { return current != nil && after.Matches(*current) },
	}
	_, err = write.commit(ctx, input, []types.InstanceMutation{mutation}, "", nil)
	return err
}

// StampMigrationSurgeReady is the migration's promote terminator: the
// surge goes Ready on targetRevision with its pin cleared, fenced on
// both sides of the pair still being the pair the pass read. Success at
// targetRevision also prunes its RetryBlock. Reports whether this pass
// promoted.
func StampMigrationSurgeReady(
	ctx context.Context,
	input types.ReconcileInput,
	source *types.InstanceStatus,
	surge *types.InstanceStatus,
	requestUUID string,
	targetRevision string,
) (bool, error) {
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}
	sourceGuard, sourceState := Guard(input, source.Index, source)
	surgeGuard, surgeState := Guard(input, surge.Index, surge)
	mutation := ReadyOnRevisionMutation(surge.Index, targetRevision, input.Now())
	mutation.BatchPrecondition = write.guard(func(rows types.InstanceMutationSnapshot) bool {
		if !sourceGuard(rows) || !sourceState.Matched ||
			!surgeGuard(rows) || !surgeState.Matched {
			return false
		}
		currentSource := rows.Instances[source.Index]
		currentSurge := rows.Instances[surge.Index]
		return MigrationSourceOwnsRemoval(&currentSource, requestUUID, surge.Index) &&
			MigrationSurgeOwnsPromotion(&currentSurge, requestUUID, source.Index)
	})
	mutation.Postcondition = func(row *types.InstanceStatus) bool {
		return promotedRow(row, surge, targetRevision) && MigrationPromotedSurgeMatches(row, targetRevision)
	}
	return write.promote(ctx, input, mutation, targetRevision)
}

// ClearMigrationPin drops the Migrate pin for uuid from the row at idx,
// leaving the rest of the status untouched. No-op when the slot is gone
// or the pin is absent, another type, or another request's.
func ClearMigrationPin(ctx context.Context, input types.ReconcileInput, idx int32, uuid string) error {
	return input.MutateInstance(ctx, idx, func(s *types.InstanceStatus) bool {
		if s.Phase == "" {
			return false
		}
		if s.Operation == nil || s.Operation.Type != types.InstanceOperationMigrate || s.Operation.RequestUUID != uuid {
			return false
		}
		s.Operation = nil
		return true
	})
}

// StampMigrationSourceRestored returns an expired migration's source to
// the phase its live pods justify — Ready when every pod is runtime-ready,
// Failed with the given record otherwise — and drops the request's pin
// in the same write. Whichever phase the row already reads is left as
// it is, so a repeated restore writes nothing. A fresh-empty slot is a
// source removed out from under the pass and is not resurrected.
func StampMigrationSourceRestored(ctx context.Context, input types.ReconcileInput, sourceIdx int32, uuid string, healthy bool, failureReason, failureMessage string) error {
	now := metav1.NewTime(input.Now())
	return input.MutateInstance(ctx, sourceIdx, func(s *types.InstanceStatus) bool {
		if s.Phase == "" {
			// Fresh-empty slot from the append path: the status was
			// deleted out from under us — don't resurrect.
			return false
		}
		changed := false
		if s.Operation != nil && s.Operation.Type == types.InstanceOperationMigrate && s.Operation.RequestUUID == uuid {
			s.Operation = nil
			changed = true
		}
		want := types.InstancePhaseReady
		if !healthy {
			want = types.InstancePhaseFailed
		}
		if s.Phase != want {
			s.Phase = want
			if !healthy {
				s.LastFailure = &types.InstanceTermination{
					Reason:  failureReason,
					Message: failureMessage,
					Time:    now,
				}
			}
			changed = true
		}
		return changed
	})
}

// MigrationSourceOwnsRemoval reports the source side of a live pair: a
// Migrating row on a recorded revision, pinned to requestUUID and to the
// surge at surgeIdx.
func MigrationSourceOwnsRemoval(row *types.InstanceStatus, requestUUID string, surgeIdx int32) bool {
	return row != nil && row.Phase == types.InstancePhaseMigrating &&
		row.RunningRevision != "" && row.TargetRevision == "" && row.Operation != nil &&
		row.Operation.Type == types.InstanceOperationMigrate &&
		row.Operation.RequestUUID == requestUUID &&
		row.Operation.SurgeIndex != nil && *row.Operation.SurgeIndex == surgeIdx
}

// MigrationSurgeOwnsPromotion reports the surge side of a live pair: a
// first-incarnation Creating row with no revision yet, pinned to
// requestUUID and back to the source at sourceIdx.
func MigrationSurgeOwnsPromotion(row *types.InstanceStatus, requestUUID string, sourceIdx int32) bool {
	return migrationSurgeInPhase(row, types.InstancePhaseCreating, requestUUID, sourceIdx)
}

// MigrationSurgeStoppedByPlacement identifies the replacement that the placement
// grace period marked Failed while the move still owned it.
func MigrationSurgeStoppedByPlacement(row *types.InstanceStatus, requestUUID string, sourceIdx int32) bool {
	return migrationSurgeInPhase(row, types.InstancePhaseFailed, requestUUID, sourceIdx)
}

func migrationSurgeInPhase(row *types.InstanceStatus, phase types.InstancePhase, requestUUID string, sourceIdx int32) bool {
	return row != nil && row.Incarnation == 1 && row.ActiveOrdinal == 0 &&
		row.Phase == phase && row.RunningRevision == "" &&
		row.TargetRevision == "" && row.Operation != nil &&
		row.Operation.Type == types.InstanceOperationMigrate &&
		row.Operation.RequestUUID == requestUUID &&
		row.Operation.SurgeIndex != nil && *row.Operation.SurgeIndex == sourceIdx
}

// ResumeMigrationSurge rechecks ownership on the fresh status before it restores
// Creating. The move keeps its operation and the failure that explains the delay.
func ResumeMigrationSurge(ctx context.Context, input types.ReconcileInput, surgeIdx int32, requestUUID string, sourceIdx int32) error {
	return input.MutateInstance(ctx, surgeIdx, func(s *types.InstanceStatus) bool {
		if !MigrationSurgeStoppedByPlacement(s, requestUUID, sourceIdx) {
			return false
		}
		s.Phase = types.InstancePhaseCreating
		return true
	})
}

// SetMigrationGateWait names or clears the queue wait only while the same
// move owns the replacement and no other hold has claimed its status.
func SetMigrationGateWait(ctx context.Context, input types.ReconcileInput, surge *types.InstanceStatus, gated bool) error {
	before, after := "", corev1.PodReasonSchedulingGated
	if !gated {
		before, after = after, before
	}
	owner := Capture(surge)
	return input.MutateInstance(ctx, surge.Index, func(s *types.InstanceStatus) bool {
		if !owner.Matches(*s) || s.Operation.Waiting != before {
			return false
		}
		op := *s.Operation
		op.Waiting = after
		s.Operation = &op
		return true
	})
}

// MigrationPromotedSurgeMatches reports a surge the promote terminator
// has already landed on: first incarnation, Ready on targetRevision,
// pin cleared.
func MigrationPromotedSurgeMatches(row *types.InstanceStatus, targetRevision string) bool {
	return row != nil && row.Incarnation == 1 && row.ActiveOrdinal == 0 &&
		row.Phase == types.InstancePhaseReady &&
		row.RunningRevision == targetRevision && row.TargetRevision == "" && row.Operation == nil
}

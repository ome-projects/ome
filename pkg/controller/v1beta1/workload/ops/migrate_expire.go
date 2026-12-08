package ops

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// migrationExpiredReason is the LastFailure.Reason stamped on a source
// Instance whose pods are observed unhealthy when its migration record
// expires. Distinct from the instance-op DeadlineExceeded reason: the
// timeout authority here is the record's Deadline, not an
// Operation.Deadline.
const migrationExpiredReason = "MigrationExpired"

// ExpireMigrations is the deadline consumer for Manual migration
// records: every non-terminal Manual record in ObservedState.Migrations
// whose Deadline has passed is consumed — not just the one the
// dispatcher would drive, so a queued record can never sit expired
// behind an executing one. Returns how many records reached a terminal
// phase this pass; the dispatcher requeues when > 0 so the next pass
// rebuilds plan + ObservedState from the post-expiry status.
//
// Precedence — a migration that is actually completing wins over
// expiry. Two carve-outs, both decided from live observation:
//
//   - Completed-tail crash window: the completion tail already promoted
//     the surge and removed the source status, but died before resource
//     finalization or the terminal record write. Expiry finishes that
//     idempotent tail and leaves the promoted surge untouched.
//   - Draining with the source fully drained AND the surge passing the
//     drive pass's full completion gates (runtime-ready + in-rotation +
//     Available — the SAME gates, via surgeTailGatesPassed): completion
//     is one idempotent drive tail away (delete drained source pods →
//     promote → remove → Completed), so the drive pass runs instead.
//     This cannot strand the record: the moment any of those
//     observations regresses — drain incomplete, or any surge gate the
//     drive itself would block on forever — the next expiry pass fires.
//
// Everything else past Deadline expires in one transition:
//
//  1. Clear the Migrate op on the surge (it KEEPS its status slot;
//     unpinned, the next pass's plan drops it and the bounded
//     scale-down pipeline tears it down — drain gate,
//     escalation, atomic status removal — no bespoke teardown).
//  2. Clear the source's Migrate op, remove the drive's source-drain
//     serving key from every live source pod (expiry must undo every
//     reversible mutation the drive made — the key's normal removal is
//     pod deletion, which an expired-but-kept source never gets), and
//     restore the source's Phase from OBSERVATION: live source pods
//     all runtime-ready → Ready (RunningRevision untouched); else
//     Failed with a LastFailure. Never a blind stamp. The source stays
//     in the plan (its index is within the replica budget) so it can
//     never become a scale-down extra.
//  3. Mirror a terminal Failed row into the audit ledger — a HARD
//     step: a mirror failure aborts the pass before the terminal
//     record write, so the still-non-terminal record retries next pass
//     until the mirror lands. Without the row, the status entry's
//     eventual trim would let the upgrade import re-synthesize the
//     UUID from its Started row as fresh Accepted work.
//  4. Terminal record write LAST — the crash anchor: a crash anywhere
//     above leaves the record non-terminal and the next pass re-runs
//     the idempotent steps. (Record-first would strand: a terminal
//     record with still-pinned ops has no consumer.) Because this pass
//     runs BEFORE the drive pass, the drive can never re-stamp ops
//     between a partial expiry and its retry.
//  5. Warning event naming the uuid + blocker + surge teardown.
//
// An Accepted record (surge never allocated — SurgeInstance nil or the
// legacy -1 sentinel) has no instance ops to clear and no surge to tear
// down: op stamps only ever happen after the allocation write, so the
// expiry is record + ledger + event only and the source is not touched.
// Its outcome names the wait the drive last recorded on it, when any.
//
// A fresh record waiting for a roll is not expiry work while the roll's
// surge replacements are in flight: its deadline stands still. When no
// surge replacement is in flight and that deadline is already behind the
// record, the pass starts the deadline again from now instead of closing
// the record, so a move is never charged the time it waited for the roll.
func ExpireMigrations(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan) (int, error) {
	now := input.Now()
	expired := 0
	for i := range input.ObservedState.Migrations {
		rec := &input.ObservedState.Migrations[i]
		if !isExpiredMigrationCandidate(rec, now, input.ObservedState.InstanceStatuses) {
			continue
		}
		if input.MutateMigration == nil {
			return expired, fmt.Errorf("ExpireMigrations: MutateMigration not wired (uuid=%s)", rec.RequestUUID)
		}
		move := migrationExpiry{dependencies: deps, input: input, plan: plan, record: rec}
		terminal, err := expireMigrationRecord(ctx, move)
		if err != nil {
			return expired, fmt.Errorf("ExpireMigrations: expire uuid=%s: %w", rec.RequestUUID, err)
		}
		if terminal {
			expired++
		}
	}
	return expired, nil
}

// isExpiredMigrationCandidate reports whether rec is an expiry
// candidate: a non-terminal Manual record whose Deadline has passed. A
// zero Deadline never expires (mirrors the instance-op rule), and a fresh
// record waiting for a roll's surge replacements has no running deadline.
// The rows are read only for a record whose deadline is behind it, so a
// pass with no due record scans none.
func isExpiredMigrationCandidate(rec *workload.MigrationRecord, now time.Time, statuses []workload.InstanceStatus) bool {
	if rec.Trigger != workload.MigrationTriggerManual || rec.Phase.Terminal() {
		return false
	}
	if rec.Deadline.IsZero() || !now.After(rec.Deadline.Time) {
		return false
	}
	return !MigrationWaitsForRoll(*rec, statuses)
}

// HasExpiredMigrationCandidate reports whether any record is an expiry
// candidate ExpireMigrations would consume. The dispatcher's decision
// layer consults this so the (pure) selection and the (effectful)
// consumption share one filter.
func HasExpiredMigrationCandidate(records []workload.MigrationRecord, statuses []workload.InstanceStatus, now time.Time) bool {
	for i := range records {
		if isExpiredMigrationCandidate(&records[i], now, statuses) {
			return true
		}
	}
	return false
}

// migrationExpiry is one move at its deadline, with everything expiry needs to close it or leave it open.
// The record points at the caller's record, so restarting a deadline updates that record too.
type migrationExpiry struct {
	dependencies workload.Deps
	input        workload.ReconcileInput
	plan         workload.ComponentPlan
	record       *workload.MigrationRecord
}

// expireMigrationRecord reports whether a move past its deadline closed. A move that waited
// for a roll can restart its deadline, and a move that finished draining can still complete.
func expireMigrationRecord(ctx context.Context, move migrationExpiry) (bool, error) {
	request := move.record.RequestUUID
	source := move.input.ObservedState.Instance(move.record.SourceInstance)
	allocated := move.record.SurgeAllocated()
	if allocated {
		replacement := move.input.ObservedState.Instance(*move.record.SurgeInstance)
		if source == nil && replacement != nil && replacement.Phase == workload.InstancePhaseReady {
			return completeMigrationAtExpiry(ctx, move, replacement)
		}
	} else if migrationWaitedForRoll(move.record) {
		return false, startMigrationDeadlineAfterRoll(ctx, move.input, move.record, move.plan.InstanceReadyTimeout)
	}

	if allocated && move.record.Phase == workload.MigrationPhaseDraining {
		ready, err := migrationTailReady(ctx, move.dependencies, move.input, move.plan, move.record.SourceInstance, *move.record.SurgeInstance)
		if err != nil || ready {
			return false, err
		}
	}
	return failExpiredMigration(ctx, move, request, allocated)
}

// completeMigrationAtExpiry records a completed move after source cleanup. OME never returns to a
// closed request, so it removes the source's leftover resources before it closes the request. The audit
// write precedes the status write so an interrupted pass can retry before publishing the event.
func completeMigrationAtExpiry(
	ctx context.Context, move migrationExpiry, replacement *workload.InstanceStatus,
) (bool, error) {
	request := move.record.RequestUUID
	confirmed, err := finalizeCompletedMigrationSource(ctx, move.dependencies, move.input, move.record, replacement)
	if err != nil || !confirmed {
		return false, err
	}
	message := fmt.Sprintf("migrated to instance=%d", *move.record.SurgeInstance)
	if err := mirrorTerminalMigrationLedger(ctx, move, audit.PhaseCompleted, "migrated"); err != nil {
		return false, err
	}
	if err := closeMigrationRecord(ctx, move.input, request, workload.MigrationPhaseCompleted, message); err != nil {
		return false, err
	}
	workload.RecordNormal(move.dependencies.Recorder, workload.EventTarget(move.input), workload.EventReasonMigrationCompleted,
		"OMENative migration uuid=%s complete: %s -> instance=%d (record closed at expiry after the completion tail)",
		request, workload.InstanceKey(move.plan.Component, move.record.SourceInstance), *move.record.SurgeInstance)
	return true, nil
}

// finalizeCompletedMigrationSource checks that the source is absent and the replacement
// still has the same Ready status, both before cleanup and after the source resources are gone.
func finalizeCompletedMigrationSource(
	ctx context.Context, deps workload.Deps, input workload.ReconcileInput,
	record *workload.MigrationRecord, replacement *workload.InstanceStatus,
) (bool, error) {
	confirmed, err := confirmMigrationCompletionPair(ctx, input, record.SourceInstance, replacement)
	if err != nil {
		return false, fmt.Errorf("confirm completed migration pair: %w", err)
	}
	if !confirmed {
		return false, nil
	}
	finalized, err := status.FinalizeAndRemove(ctx, deps, input, record.SourceInstance, nil)
	if err != nil {
		return false, fmt.Errorf("finalize completed migration source: %w", err)
	}
	if !finalized {
		return false, nil
	}
	confirmed, err = confirmMigrationCompletionPair(ctx, input, record.SourceInstance, replacement)
	if err != nil {
		return false, fmt.Errorf("recheck completed migration pair: %w", err)
	}
	return confirmed, nil
}

// failExpiredMigration records the cause before warning that the move expired.
// The warning names the replacement to remove when the move allocated one.
func failExpiredMigration(
	ctx context.Context, move migrationExpiry, request string, allocated bool,
) (bool, error) {
	blocker := migrationExpiryBlocker(ctx, move)
	if err := failMoveThroughRecord(ctx, move, blocker,
		migrationExpiredReason, "migration expired; source pods unhealthy"); err != nil {
		return false, err
	}
	if allocated {
		message := "OMENative migration uuid=%s expired: %s; tearing down surge instance=%d"
		if move.record.Phase == workload.MigrationPhaseSurgePending {
			message = "OMENative migration uuid=%s expired: %s. OME will remove replacement instance %d. Check its pod events before requesting another move."
		}
		workload.RecordWarning(move.dependencies.Recorder, workload.EventTarget(move.input), workload.EventReasonMigrationExpired,
			message, request, blocker, *move.record.SurgeInstance)
	} else {
		workload.RecordWarning(move.dependencies.Recorder, workload.EventTarget(move.input), workload.EventReasonMigrationExpired,
			"OMENative migration uuid=%s expired: %s", request, blocker)
	}
	return true, nil
}

// failMoveThroughRecord closes a move Failed THROUGH THE RECORD, the
// single terminal-failure path for a migration whose pair is already
// stamped:
//
//  1. the surge pin is cleared so the next pass's plan drops the index
//     and the bounded scale-down pipeline tears it down,
//  2. the source is restored from live observation with the drive's
//     drain hold released — never a direct Failed stamp,
//  3. the terminal audit row is mirrored (HARD: a mirror failure aborts
//     before the record write so the pass retries), and
//  4. the record's terminal write lands LAST, the crash anchor that
//     makes every step above re-runnable.
//
// The move record carries the full reason, including the names of replacement pods.
// sourceFailureReason / sourceFailureMessage describe the source only
// when observation finds it unhealthy. An Accepted record with no
// allocated surge has no pair to unwind, so only the ledger and the
// record are written.
func failMoveThroughRecord(
	ctx context.Context,
	move migrationExpiry,
	blocker, sourceFailureReason, sourceFailureMessage string,
) error {
	uuid := move.record.RequestUUID
	if move.record.SurgeAllocated() {
		if err := clearReplacementAndRestoreSource(ctx, move, uuid, sourceFailureReason, sourceFailureMessage); err != nil {
			return err
		}
	}
	// The shared history must fit in a ConfigMap even after many large groups expire.
	outcome := blocker
	if sourceFailureReason == migrationExpiredReason && move.record.Phase == workload.MigrationPhaseSurgePending {
		outcome = "move expired while waiting for the replacement"
	}
	if err := mirrorTerminalMigrationLedger(ctx, move, audit.PhaseFailed, outcome); err != nil {
		return err
	}
	return closeMigrationRecord(ctx, move.input, uuid, workload.MigrationPhaseFailed, blocker)
}

// clearReplacementAndRestoreSource clears the replacement first, then restores a source that still exists.
func clearReplacementAndRestoreSource(
	ctx context.Context, move migrationExpiry, uuid, sourceFailureReason, sourceFailureMessage string,
) error {
	if err := status.ClearMigrationPin(ctx, move.input, *move.record.SurgeInstance, uuid); err != nil {
		return fmt.Errorf("clear surge Migrate op (instance=%d): %w", *move.record.SurgeInstance, err)
	}
	if move.input.ObservedState.Instance(move.record.SourceInstance) == nil {
		return nil
	}
	if err := restoreSourceFromObservation(ctx, move.dependencies, move.input, move.plan, move.record.SourceInstance, uuid,
		sourceFailureReason, sourceFailureMessage); err != nil {
		return fmt.Errorf("restore source (instance=%d): %w", move.record.SourceInstance, err)
	}
	return nil
}

// failMigrationThroughRecord closes a failed move for a caller outside the expiry pass.
// It uses the same closing steps as expiry, in the same order.
func failMigrationThroughRecord(
	ctx context.Context,
	deps workload.Deps,
	input workload.ReconcileInput,
	plan workload.ComponentPlan,
	record *workload.MigrationRecord,
	blocker, sourceFailureReason, sourceFailureMessage string,
) error {
	move := migrationExpiry{dependencies: deps, input: input, plan: plan, record: record}
	return failMoveThroughRecord(ctx, move, blocker, sourceFailureReason, sourceFailureMessage)
}

// sourcePodPastSlack reports whether a source pod stands Terminating past
// its deletion deadline (query.DeletionDeadline) by more than the
// configured ForceDeletePolicy's OverdueSlack. Without a policy no pod reads
// so.
func sourcePodPastSlack(input workload.ReconcileInput, pod *corev1.Pod) bool {
	return input.ForceDelete != nil && pod.DeletionTimestamp != nil &&
		input.Now().After(query.DeletionDeadline(pod, input.DesiredSpec.Lifecycle).Add(input.ForceDelete.OverdueSlack))
}

// migrationTailReady reports whether expiry should leave this move open for normal completion.
func migrationTailReady(
	requestContext context.Context, dependencies workload.Deps, input workload.ReconcileInput,
	plan workload.ComponentPlan, sourceIndex, replacementIndex int32,
) (bool, error) {
	sourcePods, readError := query.LiveListPodsForInstance(requestContext, dependencies.Reader(), input.Key.Namespace, input.Key.OwnerName, plan.Component, sourceIndex)
	if readError != nil {
		return false, fmt.Errorf("list source pods: %w", readError)
	}
	// Once the source is gone, normal completion preserves the only remaining set of pods.
	if len(sourcePods) == 0 {
		return true, nil
	}
	if ready, readError := replacementReadyForMigration(requestContext, dependencies, input, plan, replacementIndex); readError != nil || !ready {
		return false, readError
	}
	return sourcePodsAllowMigrationToFinish(requestContext, dependencies, input, plan, sourcePods)
}

// Expiry and normal completion use the same routing and availability checks for the replacement.
func replacementReadyForMigration(
	requestContext context.Context, dependencies workload.Deps, input workload.ReconcileInput,
	plan workload.ComponentPlan, replacementIndex int32,
) (bool, error) {
	pods, readError := query.LiveListPodsForInstance(requestContext, dependencies.Reader(), input.Key.Namespace, input.Key.OwnerName, plan.Component, replacementIndex)
	if readError != nil {
		return false, fmt.Errorf("list surge pods: %w", readError)
	}
	if !query.AllPodsRuntimeReady(pods) {
		return false, nil
	}
	return surgeTailGatesPassed(requestContext, dependencies, input, plan, replacementIndex, pods)
}

func sourcePodsAllowMigrationToFinish(
	requestContext context.Context, dependencies workload.Deps, input workload.ReconcileInput,
	plan workload.ComponentPlan, pods []*corev1.Pod,
) (bool, error) {
	for _, pod := range pods {
		if ready, readError := sourcePodAllowsMigrationToFinish(requestContext, dependencies, input, plan, pod); readError != nil || !ready {
			return false, readError
		}
	}
	return true, nil
}

func sourcePodAllowsMigrationToFinish(
	requestContext context.Context, dependencies workload.Deps, input workload.ReconcileInput,
	plan workload.ComponentPlan, pod *corev1.Pod,
) (bool, error) {
	// A source pod that exceeds its configured deletion allowance makes the overdue move fail.
	// Without that policy, the pod's traffic decides whether normal completion can proceed.
	if sourcePodPastSlack(input, pod) {
		return false, nil
	}
	serviceName := drainServiceForPod(input, plan, pod)
	if serviceName == "" {
		return true, nil
	}
	drained, readError := drain.IsPodDrained(requestContext, dependencies.Reader(), input.Key.Namespace, serviceName, pod)
	if readError != nil {
		return false, fmt.Errorf("check drain on source pod %s: %w", pod.Name, readError)
	}
	return drained, nil
}

// restoreSourceFromObservation clears the source's Migrate pin,
// removes the drive's source-drain serving key from every live source
// pod, and sets the source's Phase from what actually runs: live
// source pods all runtime-ready → Ready (RunningRevision untouched —
// it served throughout); else Failed with a LastFailure carrying
// failureReason / failureMessage, so the source's own escalation
// machinery takes over. Never a blind stamp.
//
// The un-drain is unconditional — keyed on live pod state, not the
// record's phase, and applied whichever Phase the observation decides.
// Expiry must undo every reversible mutation the drive made: the
// drain key's normal removal is source-pod deletion at the end of a
// SUCCESSFUL migration, which an expired-but-kept source never gets.
// Without it a Draining-expired source (or one caught in the
// SurgeReady→Draining crash window, keys applied but phase not yet
// advanced) reads Ready while every pod carries serving=False —
// permanently out of the routed Service and invisible to the
// availability counters. A Failed-observed source is un-drained too,
// so a later recovery serves. The removal is idempotent (no-op when
// the key is absent) and tolerates deleted pods — this is a drain-hold
// release, not a promotion: the hold dies with the pod, and nothing
// downstream assumes the pod is in rotation.
func restoreSourceFromObservation(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan, sourceIdx int32, uuid, failureReason, failureMessage string) error {
	sourcePods, err := query.LiveListPodsForInstance(ctx, deps.Reader(), input.Key.Namespace, input.Key.OwnerName, plan.Component, sourceIdx)
	if err != nil {
		return fmt.Errorf("list source pods: %w", err)
	}
	for _, pod := range sourcePods {
		if err := podreadiness.RemoveNotReadyKeyIgnoreNotFound(ctx, deps.Client, deps.Reader(), pod, podreadiness.Message{UserAgent: podreadiness.WriterMigrateSourceDrain, Key: uuid}); err != nil {
			return fmt.Errorf("remove source-drain key from pod %s: %w", pod.Name, err)
		}
	}
	healthy := query.AllPodsRuntimeReady(sourcePods)
	return status.StampMigrationSourceRestored(ctx, input, sourceIdx, uuid, healthy, failureReason, failureMessage)
}

// closeMigrationRecord writes the record's terminal phase + outcome
// message + CompletedAt. Idempotent: an already-terminal record is
// untouched.
func closeMigrationRecord(ctx context.Context, input workload.ReconcileInput, uuid string, phase workload.MigrationPhase, message string) error {
	return input.MutateMigration(ctx, uuid, func(m *workload.MigrationRecord) bool {
		if m.Phase.Terminal() {
			return false
		}
		m.Phase = phase
		m.Message = message
		now := metav1.NewTime(input.Now())
		m.CompletedAt = &now
		return true
	})
}

// mirrorTerminalMigrationLedger upserts the terminal audit row for a move.
// A HARD step on the expiry path: callers return the error BEFORE the
// record's terminal write, so the still-non-terminal record simply
// retries next pass until the mirror lands (the crash-anchor ordering
// makes re-entry idempotent — same discipline as the drive path's
// terminal ledger writes). The row is what blocks the trim + upgrade
// import from resurrecting the UUID after the status entry ages out.
func mirrorTerminalMigrationLedger(ctx context.Context, move migrationExpiry, phase, outcome string) error {
	owner, ownerGVK := move.input.AuditOwner()
	ledger, err := audit.LoadLedgerForOwner(ctx, move.dependencies.Reader(), owner)
	if err != nil {
		return fmt.Errorf("load ledger for terminal mirror (uuid=%s): %w", move.record.RequestUUID, err)
	}
	request := &audit.MigrationRequest{
		SchemaVersion:   audit.SchemaV1,
		Component:       string(move.plan.Component),
		Instance:        move.record.SourceInstance,
		FromNode:        move.record.FromNode,
		HintTargetNodes: append([]string(nil), move.record.HintTargetNodes...),
		Reason:          move.record.Reason,
	}
	ledger.UpsertEntry(audit.NewTerminalEntry(*ledger.InFlightEntryOrSeed(move.record.RequestUUID, request, ledgerSurgeIndex(move.record)), phase, outcome))
	if err := audit.PersistLedgerForOwner(ctx, move.dependencies.Client, owner, ownerGVK, ledger); err != nil {
		return fmt.Errorf("persist terminal ledger mirror (uuid=%s): %w", move.record.RequestUUID, err)
	}
	return nil
}

// ledgerSurgeIndex is the surge index a terminal ledger row carries for
// rec: the allocated index, or the accept pass's unallocated sentinel
// (-1, since 0 is a valid Instance index) while no surge exists.
func ledgerSurgeIndex(rec *workload.MigrationRecord) int32 {
	if rec != nil && rec.SurgeInstance != nil {
		return *rec.SurgeInstance
	}
	return -1
}

// migrationExpiryBlocker describes the phase and the last wait OME can identify.
func migrationExpiryBlocker(ctx context.Context, move migrationExpiry) string {
	switch phase := move.record.Phase; phase {
	case workload.MigrationPhaseAccepted:
		if move.record.Message != "" {
			return "deadline exceeded in phase Accepted while " + move.record.Message
		}
		return "deadline exceeded in phase Accepted: surge never allocated"
	case workload.MigrationPhaseSurgePending:
		if move.record.SurgeAllocated() {
			clause, ok := surgePendingExpiryClause(ctx, move)
			if ok {
				return "deadline exceeded in phase SurgePending: " + clause
			}
		}
		return "deadline exceeded in phase SurgePending: surge pods never became ready"
	case workload.MigrationPhaseSurgeReady:
		return "deadline exceeded in phase SurgeReady: source drain never started"
	case workload.MigrationPhaseDraining:
		return "deadline exceeded in phase Draining: source drain incomplete"
	default:
		return fmt.Sprintf("deadline exceeded in phase %s", phase)
	}
}

// The replacement list explains the deadline. Only the reads needed to restore the source can delay expiry.
func surgePendingExpiryClause(ctx context.Context, move migrationExpiry) (string, bool) {
	surgePods, err := query.LiveListPodsForInstance(ctx, move.dependencies.Reader(), move.input.Key.Namespace, move.input.Key.OwnerName, move.plan.Component, *move.record.SurgeInstance)
	if err != nil {
		return fmt.Sprintf("OME could not read the replacement pods. Check the pod events for instance %d", *move.record.SurgeInstance), true
	}
	publishedPods, publishedAvailable := workload.AdapterPublished(move.input.ObservedState.Instance(*move.record.SurgeInstance))
	return migrationSurgeWaitMessage(publishedPods, publishedAvailable, surgePods, move.plan.MinReadySeconds, move.input.Now())
}

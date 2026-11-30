package escalation

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// DeadlineExceededReason is the LastFailure.Reason stamped when an
// Instance is failed because its in-flight Operation.Deadline elapsed
// and no blamed pod shows a workload-caused waiting reason (that reason
// is recorded instead — see Run). Distinct from the
// kubelet waiting-state reasons the stuck-pod escalator records so
// operators can tell a broad-timeout backstop ("gang never became
// Ready") from a terminal-state escalation ("pod stuck in
// CrashLoopBackOff").
const DeadlineExceededReason = "DeadlineExceeded"

// operationDeadlinePassed reports whether s is in a transient phase with
// an in-flight Operation whose Deadline lies in the past. A zero
// Deadline (the metav1.Time zero value) is treated as "never expires" so
// an unset field can't trip the timeout — see plan.go's
// ResolveInstanceReadyTimeout for where the deadline window comes from,
// and types.DeadlineAt for the unconfigured case that stamps the zero.
func operationDeadlinePassed(s *types.InstanceStatus, now time.Time) bool {
	if s == nil || s.Operation == nil {
		return false
	}
	if s.Operation.Deadline.IsZero() {
		return false
	}
	if !isTransientPhase(s.Phase) {
		return false
	}
	return now.After(s.Operation.Deadline.Time)
}

// isTransientPhase is types.TransientPhase under the name the deadline
// backstop's guards read by.
func isTransientPhase(p types.InstancePhase) bool {
	return types.TransientPhase(p)
}

// ReconcileGatedDeadlines stops the ready timeout during admission gates or external waits on an instance or its replacement.
// Releasing the instance starts a full configured window from the time of this pass.
func ReconcileGatedDeadlines(ctx context.Context, input types.ReconcileInput, instances []types.InstanceStatus, gated map[int32]bool, timeout time.Duration) error {
	now := input.Now()
	for i := range instances {
		if err := reconcileGatedDeadline(ctx, &input, &instances[i], instances, gated, now, timeout); err != nil {
			return err
		}
	}
	return nil
}

// reconcileGatedDeadline writes only when an instance needs its deadline stopped or started.
func reconcileGatedDeadline(passContext context.Context, input *types.ReconcileInput, row *types.InstanceStatus, instances []types.InstanceStatus, gated map[int32]bool, now time.Time, timeout time.Duration) error {
	if !instanceHasTimedOperation(row) {
		return nil
	}
	held := gated[row.Index] || instanceHeldExternally(row, instances)
	switch decideClockMove(held, row.Operation.Deadline.IsZero(), timeout) {
	case clockStop:
		if writeError := status.StampDeadline(passContext, *input, row.Index, metav1.Time{}); writeError != nil {
			return fmt.Errorf("park deadline for held instance %d: %w", row.Index, writeError)
		}
	case clockStart:
		if writeError := status.StampDeadline(passContext, *input, row.Index, types.DeadlineAt(metav1.NewTime(now), timeout)); writeError != nil {
			return fmt.Errorf("restart deadline for released instance %d: %w", row.Index, writeError)
		}
	}
	return nil
}

// instanceHasTimedOperation includes transient phases while an operation is open.
// An update attempt that escalation has stopped cannot gain a new deadline.
func instanceHasTimedOperation(row *types.InstanceStatus) bool {
	return row.Operation != nil && isTransientPhase(row.Phase) && types.StateOf(row) != types.StateUpdateParked
}

// clockMove describes the action for a deadline in this pass.
type clockMove int

const (
	clockKeep clockMove = iota
	clockStop
	clockStart
)

// decideClockMove stops a running deadline during a wait and starts a stopped deadline when the wait clears.
// A restart needs a positive readiness window.
func decideClockMove(waitCoversRow, deadlineStopped bool, window time.Duration) clockMove {
	switch {
	case waitCoversRow && !deadlineStopped:
		return clockStop
	case !waitCoversRow && deadlineStopped && window > 0:
		return clockStart
	default:
		return clockKeep
	}
}

// instanceHeldExternally checks for an external wait on the operation or the replacement that serves it.
func instanceHeldExternally(s *types.InstanceStatus, statuses []types.InstanceStatus) bool {
	if s == nil || s.Operation == nil {
		return false
	}
	if types.OperationExternallyHeld(s.Operation) {
		return true
	}
	return surgeRowHeld(s.Operation.SurgeIndex, statuses)
}

// surgeRowHeld reads the first instance with the replacement index, where the scheduler or admission wait is recorded.
func surgeRowHeld(surge *int32, statuses []types.InstanceStatus) bool {
	if surge == nil {
		return false
	}
	for i := range statuses {
		if statuses[i].Index == *surge {
			return types.OperationExternallyHeld(statuses[i].Operation)
		}
	}
	return false
}

// deadlineFailureMessage formats the operator-facing reason passed to
// WarnInstanceFailed. Names the operation type + step that timed out so
// `kubectl describe` points at what was in flight.
func deadlineFailureMessage(op *types.InstanceOperation) string {
	if op == nil {
		return DeadlineExceededReason
	}
	return fmt.Sprintf("%s: %s/%s exceeded InstanceReadyTimeout", DeadlineExceededReason, op.Type, op.Step)
}

// deadlineTermination is the LastFailure record for an elapsed Operation
// deadline with no more specific evidence: the DeadlineExceeded reason and
// the operator-facing message naming what was in flight.
func deadlineTermination(now time.Time, op *types.InstanceOperation) *types.InstanceTermination {
	return &types.InstanceTermination{
		Reason:  DeadlineExceededReason,
		Message: deadlineFailureMessage(op),
		Time:    metav1.NewTime(now),
	}
}

// ReconcilePausedMigrationDeadlines stops the deadlines of open manual moves while the component is paused.
// When the pause ends, each stopped clock gets a full configured window from the time of this pass.
func ReconcilePausedMigrationDeadlines(ctx context.Context, input types.ReconcileInput, paused bool, timeout time.Duration) error {
	now := metav1.NewTime(input.Now())
	for i := range input.ObservedState.Migrations {
		if err := reconcilePausedMigrationDeadline(ctx, &input, &input.ObservedState.Migrations[i], paused, timeout, now); err != nil {
			return err
		}
	}
	return nil
}

// reconcilePausedMigrationDeadline updates the observed deadline after the writer succeeds.
// Another writer may already have stopped or started the stored clock.
func reconcilePausedMigrationDeadline(passContext context.Context, input *types.ReconcileInput, record *types.MigrationRecord, paused bool, timeout time.Duration, now metav1.Time) error {
	if !isOpenManualMigration(record) {
		return nil
	}
	var next metav1.Time
	switch decideClockMove(paused, record.Deadline.IsZero(), timeout) {
	case clockStop:
		next = metav1.Time{}
	case clockStart:
		next = types.DeadlineAt(now, timeout)
	default:
		return nil
	}
	if input.MutateMigration == nil {
		return fmt.Errorf("ReconcilePausedMigrationDeadlines: MutateMigration not wired (uuid=%s)", record.RequestUUID)
	}
	if writeError := input.MutateMigration(passContext, record.RequestUUID, func(fresh *types.MigrationRecord) bool {
		if keepFreshMigrationDeadline(fresh, next) {
			return false
		}
		fresh.Deadline = next
		return true
	}); writeError != nil {
		return fmt.Errorf("set the deadline of migration %s for the pause: %w", record.RequestUUID, writeError)
	}
	record.Deadline = next
	return nil
}

// isOpenManualMigration identifies the operator-requested moves whose deadlines follow a component pause.
func isOpenManualMigration(record *types.MigrationRecord) bool {
	return record.Trigger == types.MigrationTriggerManual && !record.Phase.Terminal()
}

// keepFreshMigrationDeadline preserves a closed move or a clock already in the requested state.
// Another writer may have given a running clock a different deadline.
func keepFreshMigrationDeadline(fresh *types.MigrationRecord, next metav1.Time) bool {
	return fresh.Phase.Terminal() || fresh.Deadline.IsZero() == next.IsZero()
}

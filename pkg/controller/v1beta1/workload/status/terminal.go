package status

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The writes that end a row, or that a pass repeats while trying to end
// one: the removal itself, the bookkeeping a recycle leaves behind, and
// the announcement an overdue drain earns. All three are preconditioned
// on the identity the pass decided from, because all three are decided
// from a pass-start observation that a concurrent writer may have
// overtaken.

// FinalizeAndRemove removes the selected Instance row after its resources are gone.
// A guarded writer checks the owner and row before cleanup and again at removal.
func FinalizeAndRemove(
	ctx context.Context,
	deps types.Deps,
	input types.ReconcileInput,
	index int32,
	expected *types.InstanceStatus,
) (bool, error) {
	if expected != nil && expected.Index != index {
		return false, fmt.Errorf("terminal finalization identity index %d does not match target %d", expected.Index, index)
	}
	removal := instanceRemoval{input: &input, dependencies: &deps, index: index, expected: expected}
	if input.ApplyInstanceMutationsWithRetryBlock == nil && input.FinalizeInstanceResources == nil {
		return removal.removeDirectly(ctx)
	}
	write, err := newGuardedWrite(input)
	if err != nil {
		return false, err
	}
	if input.FinalizeInstanceResources != nil {
		return removal.finalizeThenRemove(ctx, write)
	}
	return removal.removeGuardedRow(ctx, write)
}

type instanceRemoval struct {
	input        *types.ReconcileInput
	dependencies *types.Deps
	index        int32
	expected     *types.InstanceStatus
}

// removeDirectly clears expectations when the adapter removes the row or finds it absent.
func (r *instanceRemoval) removeDirectly(ctx context.Context) (bool, error) {
	if r.input.RemoveInstance == nil {
		return false, fmt.Errorf("terminal lifecycle requires a status removal adapter")
	}
	if _, err := r.input.RemoveInstance(ctx, r.index); err != nil {
		return false, err
	}
	r.forgetExpectations()
	return true, nil
}

// finalizeThenRemove skips cleanup when a selected row has disappeared.
// When the caller selected an absent row, its resources may still need cleanup.
func (r *instanceRemoval) finalizeThenRemove(ctx context.Context, write *guardedWrite) (bool, error) {
	guard, state := Guard(*r.input, r.index, r.expected)
	if held, err := guardHolds(ctx, *r.input, r.index, guard); !held {
		return false, err
	}
	if state.Absent && r.expected != nil {
		r.forgetExpectations()
		return true, nil
	}
	if !state.Absent && !state.Matched {
		return false, nil
	}
	if complete, err := r.input.FinalizeInstanceResources(ctx, r.index); err != nil || !complete {
		return false, err
	}
	return r.removeGuardedRow(ctx, write)
}

// removeGuardedRow clears expectations when the write commits or confirms that the row is absent.
func (r *instanceRemoval) removeGuardedRow(ctx context.Context, write *guardedWrite) (bool, error) {
	guard, state := Guard(*r.input, r.index, r.expected)
	mutation := types.InstanceMutation{
		Index:  r.index,
		Remove: true,
		BatchPrecondition: write.guard(func(rows types.InstanceMutationSnapshot) bool {
			if !guard(rows) {
				return false
			}
			write.confirmed = state.Absent
			return true
		}),
		OnCommit: func(_, _ *types.InstanceStatus) {
			write.committed = true
			r.forgetExpectations()
		},
	}
	done, err := write.commit(ctx, *r.input, []types.InstanceMutation{mutation}, "", nil)
	if done && state.Absent {
		r.forgetExpectations()
	}
	return done, err
}

// forgetExpectations ends the wait for pod events belonging to this Instance.
func (r *instanceRemoval) forgetExpectations() {
	key := r.input.Key
	r.dependencies.ExpectationsCache().Forget(key.Namespace, key.OwnerName, key.Component, r.index)
}

// RecordRecycleAttempt is the bookkeeping a terminal-pod recycle leaves
// on the row before it deletes anything: the retry count the pacing
// ladder is indexed by, the progress stamp it is anchored on, and the
// dead pod's diagnostics. Written ahead of the deletes so a crash
// between the two can only delay the next recycle, never skip the
// pacing. Reports the recycle number the caller announces.
//
// The operation type is the precondition: a row whose attempt has been
// replaced since the pass read it is not the row this recycle belongs
// to.
//
// A record already naming this failure is kept, time included, when the
// dead pod is no newer than it: the same pod is seen again on every pass
// until its delete lands, while a same-name replacement starts afresh. A
// record naming a container that ran and ended is kept over a pod that
// never ran (containerExitOutranks).
func RecordRecycleAttempt(
	ctx context.Context,
	input types.ReconcileInput,
	idx int32,
	opType types.InstanceOperationType,
	now metav1.Time,
	termination *types.InstanceTermination,
	born metav1.Time,
) (int32, error) {
	var recycle int32
	err := input.MutateInstance(ctx, idx, func(s *types.InstanceStatus) bool {
		if s.Operation == nil || s.Operation.Type != opType {
			return false
		}
		op := *s.Operation
		op.RetryCount++
		op.LastProgressAt = now
		s.Operation = &op
		recycle = op.RetryCount
		if termination != nil && !sameDeadPodFailure(s.LastFailure, termination, born) &&
			!containerExitOutranks(s.LastFailure, termination) {
			captured := *termination
			s.LastFailure = &captured
		}
		return true
	})
	return recycle, err
}

// containerExitOutranks reports whether recorded names a container that
// ran and ended while fresh names none. The exit is the failure the
// attempt answers, and the rebuilt set's next death is read against it;
// a pod the kubelet refused or evicted before any container ran says
// nothing about why the set died, so its record does not replace it.
func containerExitOutranks(recorded, fresh *types.InstanceTermination) bool {
	return recorded != nil && recorded.ContainerName != "" && fresh.ContainerName == ""
}

// sameDeadPodFailure reports whether recorded already names the failure
// of a dead pod created at born: the same failure identity on a pod no
// newer than the record. A pod created after the record is a replacement.
func sameDeadPodFailure(recorded, fresh *types.InstanceTermination, born metav1.Time) bool {
	return sameFailureIdentity(recorded, fresh) && !born.After(recorded.Time.Time)
}

// AnnounceDrainOverdue is the announcement an overdue drain earns: the
// once-only marker that lets the caller emit its Warning exactly once
// per episode, and the record on LastFailure that readers of the status
// can aggregate. Nothing else moves — the phase must not, the row is on
// its way out.
//
// Eligibility is re-tested against the row the write lands on: the
// pass-start observation can be stale, and a row readmitted under a new
// delete operation has a fresh deadline and a fresh announcement due.
func AnnounceDrainOverdue(deadline metav1.Time, record *types.InstanceTermination) func(*types.InstanceStatus) bool {
	return func(s *types.InstanceStatus) bool {
		if s == nil || s.Operation == nil || s.Operation.Type != types.InstanceOperationDelete ||
			!s.Operation.Deadline.Equal(&deadline) {
			return false
		}
		if !markAnnounced(s, types.EventReasonDrainOverdue) {
			return false
		}
		if record != nil {
			captured := *record
			s.LastFailure = &captured
		}
		return true
	}
}

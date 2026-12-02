package status

import (
	"context"
	"fmt"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// SetReadinessWindow updates only the attempts whose replacement OME checked.
// When the adapter supports a batch, readers see both gang records in the same update.
func SetReadinessWindow(ctx context.Context, input types.ReconcileInput, record bool, indexes ...int32) error {
	var mutations []types.InstanceMutation
	for _, idx := range indexes {
		row := input.ObservedState.Instance(idx)
		if canChangeWindow(row, record) {
			mutations = append(mutations, windowMutation(row, record))
		}
	}
	if len(mutations) == 0 {
		return nil
	}
	if input.ApplyInstanceMutationsWithRetryBlock != nil || input.ApplyInstanceMutations != nil {
		mutations[0].BatchPrecondition = sameWindowRecords(input, indexes)
		var err error
		if input.ApplyInstanceMutationsWithRetryBlock != nil {
			err = Apply(ctx, input, mutations)
		} else {
			err = input.ApplyInstanceMutations(ctx, mutations)
		}
		if err != nil {
			return fmt.Errorf("update readiness wait on instances %v: %w", indexes, err)
		}
		return nil
	}
	for _, m := range mutations {
		if err := input.MutateInstance(ctx, m.Index, m.Mutate); err != nil {
			return fmt.Errorf("update readiness wait on instance %d: %w", m.Index, err)
		}
	}
	return nil
}

func canChangeWindow(row *types.InstanceStatus, record bool) bool {
	if row == nil || row.Phase == "" || row.Operation == nil {
		return false
	}
	op := row.Operation
	if !record {
		return types.OperationReadinessWindow(op)
	}
	return op.Waiting == "" && types.OwnerOfOperation(op) == types.OwnerUpdate &&
		(op.Step == types.UpdateStepSurge || op.Step == types.UpdateStepGangSurgeTarget)
}

func windowMutation(row *types.InstanceStatus, record bool) types.InstanceMutation {
	matches := sameWindowRow(row)
	return types.InstanceMutation{Index: row.Index, Mutate: func(fresh *types.InstanceStatus) bool {
		if !matches(fresh) || !canChangeWindow(fresh, record) {
			return false
		}
		op := *fresh.Operation
		op.Waiting = ""
		if record {
			op.Waiting = types.WaitingReasonReadinessWindow
		}
		fresh.Operation = &op
		return true
	}}
}

// Rows written without an operation ID identify the attempt by its start time.
func sameWindowRow(row *types.InstanceStatus) func(*types.InstanceStatus) bool {
	if row == nil {
		return func(fresh *types.InstanceStatus) bool { return fresh == nil }
	}
	id := Capture(row)
	var attempt types.InstanceOperation
	if row.Operation != nil {
		attempt = *row.Operation
	}
	return func(fresh *types.InstanceStatus) bool {
		return fresh != nil && id.Matches(*fresh) &&
			(fresh.Operation == nil || SameAttempt(attempt, *fresh.Operation))
	}
}

func sameWindowRecords(input types.ReconcileInput, indexes []int32) func(types.InstanceMutationSnapshot) bool {
	checks := make(map[int32]func(*types.InstanceStatus) bool, len(indexes))
	for _, idx := range indexes {
		checks[idx] = sameWindowRow(input.ObservedState.Instance(idx))
	}
	return func(rows types.InstanceMutationSnapshot) bool {
		if owner := input.OwnerObject; owner != nil && owner.GetUID() != "" && rows.OwnerUID != owner.GetUID() {
			return false
		}
		for idx, matches := range checks {
			var current *types.InstanceStatus
			if row, found := rows.Instances[idx]; found {
				current = &row
			}
			if !matches(current) {
				return false
			}
		}
		return true
	}
}

package holds

import (
	"context"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A surge reports the time its replacement still needs to stay Ready.
// An operator pause or a cluster problem takes precedence over this wait.
var readinessWindowHold = authority{
	token:  types.WaitingReasonReadinessWindow,
	mayOwn: updateOwnerOnly,
	report: reportReadinessWindow,
}

// Only a source awaiting drain and its replacement can still be waiting for readiness.
func reportReadinessWindow(_ context.Context, _ PassInput, row Row) (reading, error) {
	op := row.Status.Operation
	if !types.OperationReadinessWindow(op) {
		return reading{}, nil
	}
	if op.Type != types.InstanceOperationUpdate ||
		(op.Step != types.UpdateStepSurge && op.Step != types.UpdateStepGangSurgeTarget) {
		return reading{release: true}, nil
	}
	return reading{}, nil
}

// RecordReadinessWindow identifies the wait on a record that has no other reason.
func RecordReadinessWindow(ctx context.Context, input types.ReconcileInput, _ types.ComponentPlan, idx int32) error {
	return status.SetReadinessWindow(ctx, input, true, idx)
}

// ReleaseReadinessWindow clears the readiness wait when it ends.
func ReleaseReadinessWindow(ctx context.Context, input types.ReconcileInput, idx int32) error {
	return status.SetReadinessWindow(ctx, input, false, idx)
}

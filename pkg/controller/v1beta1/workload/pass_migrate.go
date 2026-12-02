package workload

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Finish or retry moves in their selected order before the rollout creates more pods.
func executeMigratePass(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, selection MigrationSelection) (res ctrl.Result, stop bool, err error) {
	if result, stop, err := checkMovesWaitingForPodDeletion(ctx, deps, input, plan, target, selection.Parked); stop || err != nil {
		return result, stop, err
	}
	if result, stop, err := advanceNextMove(ctx, deps, input, plan, target, selection.Head); stop || err != nil {
		return result, stop, err
	}
	return ctrl.Result{}, false, recordWaitForRollout(ctx, deps, input, selection.WaitingForRoll)
}

// Finishing a move changes which instances exist. Later operations need a fresh plan.
func checkMovesWaitingForPodDeletion(callContext context.Context, dependencies types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, moves []types.MigrationRecord) (ctrl.Result, bool, error) {
	waiting := false
	for _, move := range moves {
		done, accepted, err := driveMigration(callContext, dependencies, input, plan, target, move)
		if err != nil {
			return ctrl.Result{}, false, err
		}
		if done {
			return types.RequeueNow(), true, nil
		}
		waiting = waiting || accepted
	}
	if waiting {
		input.PassWake.Observe(workloadops.MigrateRequeueInterval(input))
	}
	return ctrl.Result{}, false, nil
}

// A move waiting to start lets the operation on its source continue.
func advanceNextMove(callContext context.Context, dependencies types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, move *types.MigrationRecord) (ctrl.Result, bool, error) {
	if move == nil {
		return ctrl.Result{}, false, nil
	}
	done, accepted, err := driveMigration(callContext, dependencies, input, plan, target, *move)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if done {
		return types.RequeueNow(), true, nil
	}
	if accepted {
		return types.PassRequeue(workloadops.MigrateRequeueInterval(input)), true, nil
	}
	return ctrl.Result{}, false, nil
}

func recordWaitForRollout(callContext context.Context, dependencies types.Deps, input types.ReconcileInput, move *types.MigrationRecord) error {
	if move == nil {
		return nil
	}
	if err := workloadops.RecordMigrationWaitForRoll(callContext, dependencies, input, move.RequestUUID); err != nil {
		return fmt.Errorf("workload.Reconcile: record the wait of migration %s for the roll: %w", move.RequestUUID, err)
	}
	return nil
}

// driveMigration runs one Migrate step for record, reconstructing the
// executor's request view from it — the annotation was consumed at
// accept time.
func driveMigration(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, record types.MigrationRecord) (done, accepted bool, err error) {
	request := &audit.MigrationRequest{
		SchemaVersion:   audit.SchemaV1,
		Component:       string(plan.Component),
		Instance:        record.SourceInstance,
		FromNode:        record.FromNode,
		HintTargetNodes: append([]string(nil), record.HintTargetNodes...),
		Reason:          record.Reason,
	}
	sourceIdx := record.SourceInstance
	done, accepted, err = workloadops.Migrate(ctx, deps, input, plan, target, sourceIdx, record.RequestUUID, request)
	if err != nil {
		return false, false, fmt.Errorf("workload.Reconcile: migrate instance %d: %w", sourceIdx, err)
	}
	return done, accepted, nil
}

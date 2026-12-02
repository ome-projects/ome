package holds

import (
	"context"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// schedulerHold is the scheduler's answer on a pod it cannot place. The
// workload is waiting on cluster capacity, not failing: the token stops
// the InstanceReadyTimeout clock, and only an operator-configured grace
// turns the wait into a terminal failure (escalation/scheduler.go).
//
// Recorded for EVERY operation type, Migrate included. A migration
// writes a deadline on both pair rows, and a replacement the scheduler
// cannot place must not spend it; the hold is scoped to the row whose OWN
// pod is unplaceable, so a serving source is never held for what becomes
// of its surge.
var schedulerHold = authority{
	token:  types.WaitingReasonUnschedulable,
	mayOwn: anyAttemptOwner,
	report: reportScheduler,
}

// reportScheduler reads the scheduler's answer off the row's own pods; a
// fully serving pod set retires the hold. A pod's PodScheduled time may be
// its creation behind a queue's gate, and then the wait carries no start of
// its own. heldSince dates the record, as for any hold with no time of its
// own, and decidePlacementWait starts the attempt's placement wait at the
// first pass that sees the refusal.
func reportScheduler(ctx context.Context, in PassInput, row Row) (reading, error) {
	own, _, err := in.rowPods(ctx, row)
	if err != nil {
		return reading{}, err
	}
	pod, message, since := types.FirstUnschedulablePod(own)
	if pod == nil {
		return reading{release: true}, nil
	}
	if evidence.UnschedulableSinceTheGate(pod, since) {
		stamped := heldSince(*row.Status, types.WaitingReasonUnschedulable, in.Input.Now())
		return unlessServing(ctx, in, row, func() reading {
			return reading{waiting: true, evidence: types.UnschedulableTermination(pod, message, stamped), startsWhenSeen: true}
		})
	}
	return unlessServing(ctx, in, row, func() reading {
		return reading{waiting: true, evidence: types.UnschedulableTermination(pod, message, since), waitSince: since}
	})
}

// A scheduling gate pauses the replacement's readiness clock. Report it when
// the move has no other wait, so the operator can see why the clock stopped.
func reportMigrationGate(ctx context.Context, in PassInput, row Row, readings []reading, holds Result) error {
	if row.Excluded || types.StateOf(row.Status) != types.StateMigrateSurgeTarget || len(holds.held[row.Status.Index]) != 0 {
		return nil
	}
	// The snapshot can still name a wait that this pass just released.
	waiting := row.Status.Operation.Waiting
	for i, r := range readings {
		if r.release && table[i].token == waiting {
			waiting = ""
			break
		}
	}
	gated, err := admissionGated(ctx, in, row)
	if err != nil {
		return err
	}
	if (gated && waiting == "") || (!gated && waiting == corev1.PodReasonSchedulingGated) {
		return status.SetMigrationGateWait(ctx, in.Input, row.Status, gated)
	}
	return nil
}

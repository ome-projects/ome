package replay

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A replica keeps the clock it published at admission until the operation ends.
func (d *driver) publishOperationClocks(ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus) error {
	timeout := d.instanceReadyTimeout(ir)
	m := d.members[ir.Spec.Component]
	if d.cfg.InstanceReadyTimeout == "" && timeout == 0 && (m == nil || !m.workloadResize) {
		return nil
	}
	prior, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		return err
	}
	previous := make(map[int32]*v1beta1.OMENativeInstanceStatus, len(prior))
	for i := range prior {
		previous[prior[i].Index] = &prior[i]
	}
	held := make(map[int32]bool)
	for i := range rows {
		if types.OperationExternallyHeld(v1beta1convert.InstanceOperationToWorkload(rows[i].Operation)) {
			held[rows[i].Index] = true
		}
	}
	now := metav1.NewTime(d.clock.Now())
	for i := range rows {
		op := rows[i].Operation
		if op == nil {
			continue
		}
		if op.Type == v1beta1.InstanceOperationUpdate && op.Step != types.UpdateStepGangSurgeTarget &&
			op.Strategy == "" && ir.Spec.Lifecycle != nil && ir.Spec.Lifecycle.UpdateStrategy != nil {
			op.Strategy = string(ir.Spec.Lifecycle.UpdateStrategy.Type)
		}
		paused := ir.Spec.Paused || held[rows[i].Index] || (op.SurgeIndex != nil && held[*op.SurgeIndex])
		publishOperationClock(&rows[i], previous[rows[i].Index], now, timeout, paused)
	}
	return nil
}

func publishOperationClock(row, prior *v1beta1.OMENativeInstanceStatus, now metav1.Time, timeout time.Duration, paused bool) {
	op := row.Operation
	same := sameOpenOperation(row, prior)
	if same {
		carryOperationClock(op, prior.Operation, now)
	}
	if op.StartedAt.IsZero() {
		op.StartedAt = now
	}
	if op.ID == "" {
		op.ID = operationIDAt(row, prior, op.StartedAt)
	}
	if op.LastProgressAt.IsZero() {
		op.LastProgressAt = op.StartedAt
	}
	switch {
	case paused || op.Step == types.UpdateStepParked || row.Phase == v1beta1.OMENativeInstanceFailed:
		op.Deadline = metav1.Time{}
	case op.Deadline.IsZero() && same:
		op.Deadline = types.DeadlineAt(now, timeout)
	case op.Deadline.IsZero():
		op.Deadline = types.DeadlineAt(op.StartedAt, timeout)
	}
}

// The pod or resize operation can already carry progress made during this pass.
func carryOperationClock(op, last *v1beta1.InstanceOperation, now metav1.Time) {
	op.ID, op.StartedAt, op.Strategy = last.ID, last.StartedAt, last.Strategy
	if op.LastProgressAt.After(last.LastProgressAt.Time) {
		if op.Deadline.IsZero() {
			op.Deadline = last.Deadline
		}
		return
	}
	op.LastProgressAt, op.Deadline = last.LastProgressAt, last.Deadline
	if last.Step != op.Step {
		op.LastProgressAt = now
	}
}

func sameOpenOperation(row, prior *v1beta1.OMENativeInstanceStatus) bool {
	if prior == nil || prior.Operation == nil || prior.Operation.ID == "" || prior.Incarnation != row.Incarnation {
		return false
	}
	op, last := row.Operation, prior.Operation
	return op.Type == last.Type && op.TargetRevision == last.TargetRevision &&
		(op.ID == "" || op.ID == last.ID) && (op.StartedAt.IsZero() || op.StartedAt.Equal(&last.StartedAt)) &&
		equality.Semantic.DeepEqual(op.SurgeIndex, last.SurgeIndex)
}

// A replacement Create names its revision because two Creates can start in the same second.
func operationIDAt(row, prior *v1beta1.OMENativeInstanceStatus, now metav1.Time) string {
	op := row.Operation
	if op.Type == v1beta1.InstanceOperationCreate && prior != nil && prior.Incarnation == row.Incarnation &&
		prior.Operation != nil && prior.Operation.Type == op.Type && prior.Operation.TargetRevision != op.TargetRevision {
		return fmt.Sprintf("create-%d-%d-%s", row.Index, now.Unix(), query.RevisionFromName(op.TargetRevision).Hash())
	}
	kind := strings.ToLower(string(op.Type))
	switch {
	case op.SurgeIndex != nil:
		kind = "gangsurge"
	case op.Step == types.UpdateStepGangSurgeTarget:
		kind = "gangsurgetarget"
	}
	return fmt.Sprintf("%s-%d-%d", kind, row.Index, now.Unix())
}

// RolloutConsult reads the replica's reason for waiting on a rollout or on pod placement.
const RolloutConsult = "member.rolloutConsult"

func validateRolloutConsult(ev TimelineEvent) error {
	if ev.Variant == "" && ev.Args.Index == nil && ev.Args.Component != "" {
		return nil
	}
	if (ev.Variant != "start" && ev.Variant != "drain" && ev.Variant != "placement") || ev.Args.Component == "" || ev.Args.Index == nil {
		return fmt.Errorf("replay: %s needs a component, an Instance index and a start, drain or placement reading", ev.Key())
	}
	return nil
}

// The replica checks its staged pods and the latest published status of its partners.
func applyRolloutConsult(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if err := validateRolloutConsult(ev); err != nil {
		return "", err
	}
	if ev.Variant == "placement" {
		return d.observeSchedulingWait(ctx, m, ev)
	}
	if m.consult != nil {
		return "", fmt.Errorf("replay: the %s replica already has a rollout consult to publish this tick", m.component)
	}
	m.consult = &ev
	return fmt.Sprintf("component=%s", m.component), nil
}

func (d *driver) publishRolloutConsult(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus) error {
	measure := d.measurePairingHolds && ir.Status.CurrentRevision != ir.Status.UpdateRevision
	if m.consult == nil && ir.Status.RolloutHold == nil && !measure {
		return nil
	}
	event := m.consult
	m.consult = nil
	if event != nil && event.Args.Index != nil {
		if err := d.checkConsultCandidate(ctx, m, ir, rows, *event); err != nil {
			return err
		}
	}
	published, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	if published.status.UpdateRevision != ir.Status.UpdateRevision {
		return fmt.Errorf("replay: replica pass for %s resolved %s, walk has %s", m.component, published.status.UpdateRevision, ir.Status.UpdateRevision)
	}
	observed := published.status.RolloutHold
	if event == nil && ir.Status.RolloutHold == nil && observed == nil {
		return nil
	}
	if observed != nil {
		d.trace.line("replica hold component=%s gate=%s target=%s since=%s reason=%s", m.component, observed.Gate, observed.Target, d.norm.atValue(observed.Since), observed.Reason)
	} else {
		d.trace.line("replica hold component=%s released", m.component)
	}
	if equality.Semantic.DeepEqual(ir.Status.RolloutHold, observed) {
		return nil
	}
	ir.Status.RolloutHold = observed
	return d.writeStandInStatus(ctx, ir)
}

func (d *driver) checkConsultCandidate(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, ev TimelineEvent) error {
	row := m.row(*ev.Args.Index)
	if row == nil || row.running == nil {
		return fmt.Errorf("replay: %s needs an Instance with a running revision", ev.Key())
	}
	if ev.Variant == "start" {
		target, err := d.rollTargetVersionFrom(ctx, m, ir, m.target)
		if err != nil {
			return err
		}
		if target == nil || row.phase != v1beta1.OMENativeInstanceReady || row.running == target || ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil {
			return fmt.Errorf("replay: %s needs a ready Instance and a new target", ev.Key())
		}
		revision, err := d.revisionName(ctx, m, target)
		if err != nil {
			return err
		}
		return checkStartPartition(ir, rows, revision, row.index)
	}
	index := row.index
	if row.replacement != nil {
		index = *row.replacement
	}
	p := m.podOn(index, row.target)
	if row.phase != v1beta1.OMENativeInstanceUpdating || row.target == row.running || row.recreate != nil || p == nil || !p.ready || !p.serving || p.terminating {
		return fmt.Errorf("replay: %s needs a serving surge replacement", ev.Key())
	}
	return nil
}

func checkStartPartition(ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, target string, index int32) error {
	partition := irprojector.IRPartition(ir)
	if partition <= 0 {
		return nil
	}
	observed := make([]*types.InstanceStatus, len(rows))
	for i := range rows {
		row := v1beta1convert.InstanceStatusToWorkload(rows[i])
		observed[i] = &row
	}
	if query.PartitionHeldIndices(&partition, observed, target)[index] {
		return fmt.Errorf("replay: the partition of %d keeps %s Instance %d on its current revision", partition, ir.Spec.Component, index)
	}
	return nil
}

package replay

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func recreatesPods(ir *v1beta1.InferenceReplica) bool {
	lc := ir.Spec.Lifecycle
	return lc != nil && lc.UpdateStrategy != nil && lc.UpdateStrategy.Type == v1beta1.UpdateStrategyRecreatePod
}

// Before deleting any old member, the replica takes every pod of the old set out of service.
func (m *member) drainBeforeRecreateDeletion(p podState, now time.Time) {
	row := m.row(p.index)
	if row == nil || row.recreate == nil || p.rebuilds >= row.rebuilds {
		return
	}
	for i := range m.pods {
		old := &m.pods[i]
		if old.index == row.index && old.rebuilds < row.rebuilds {
			setReadinessCondition(&old.serving, &old.servingAt, false, now)
		}
	}
}

type podDrainDelays struct {
	kubelet, endpoints time.Duration
}

func drainDelays(ev TimelineEvent) (podDrainDelays, error) {
	kubelet, err := ParseDuration("kubeletDelay", ev.Args.KubeletDelay)
	if err != nil {
		return podDrainDelays{}, err
	}
	endpoints, err := ParseDuration("endpointDelay", ev.Args.EndpointDelay)
	if err != nil {
		return podDrainDelays{}, err
	}
	if kubelet < 0 || endpoints < 0 {
		return podDrainDelays{}, fmt.Errorf("replay: a drain observation delay must be nonnegative")
	}
	return podDrainDelays{kubelet: kubelet, endpoints: endpoints}, nil
}

// A drain on the next tick needs an update for this Instance in the replica's preceding pass.
func (d *driver) checkRecreateStarts(ctx context.Context, tick Tick) error {
	for _, event := range tick.Events {
		if event.ID != "member.recreateStarted" || event.Args.Index == nil {
			continue
		}
		ir, err := d.replica(ctx, v1beta1.ComponentType(event.Args.Component))
		if err != nil {
			return err
		}
		m := d.members[ir.Spec.Component]
		version, err := d.rollTargetVersionFrom(ctx, m, ir, m.target)
		if err != nil {
			return err
		}
		target, err := d.revisionName(ctx, m, version)
		if err != nil {
			return err
		}
		if err := d.requireUpdateStep(ctx, ir, *event.Args.Index, target, types.UpdateStepDrain); err != nil {
			return fmt.Errorf("before tick %d: %w", tick.Tick, err)
		}
	}
	return nil
}

func applyRecreateStarted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if err := m.checkGangPass(ev); err != nil {
		return "", err
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the Instance to rebuild", ev.Key())
	}
	row := m.row(*ev.Args.Index)
	if row == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	version, err := d.rollTargetVersionFrom(ctx, m, ir, m.target)
	if err != nil {
		return "", err
	}
	if !recreatesPods(ir) {
		lifecycle := ir.Spec.Lifecycle
		if m.workers == 0 || lifecycle == nil || lifecycle.UpdateStrategy == nil || lifecycle.UpdateStrategy.Type != v1beta1.UpdateStrategyInPlaceIfPossible {
			return "", fmt.Errorf("replay: %s requires RecreatePod on the projected %s replica", ev.Key(), m.component)
		}
		target, err := d.revisionName(ctx, m, version)
		if err != nil {
			return "", err
		}
		if err := d.requireUpdateStep(ctx, ir, row.index, target, types.UpdateStepDrain); err != nil {
			return "", err
		}
	}
	switch {
	case row.recreate != nil && row.target == version:
		return "", fmt.Errorf("replay: %s: Instance %d is already draining for %s", ev.Key(), row.index, version)
	case row.running == nil || row.replaces != nil:
		return "", fmt.Errorf("replay: %s: Instance %d has no running revision to rebuild", ev.Key(), row.index)
	case row.running == version && row.recreate == nil:
		return "", fmt.Errorf("replay: %s: Instance %d already runs %s", ev.Key(), row.index, version)
	}
	delays, err := drainDelays(ev)
	if err != nil {
		return "", err
	}
	if err := m.checkReplacementStart(row, d.clock.Now()); err != nil {
		return "", err
	}
	if err := d.startRecreate(ctx, ir, m, row, version, delays); err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s index=%d revision=%s", m.component, row.index, row.target), nil
}

// A walk that observes the replica create a pod must also observe it admit the rebuild.
func (d *driver) checksRebuildAdmission(m *member) bool {
	return m.observesUnassignedPods || d.measurePairingHolds || d.runtime.hasRunnerFields(m.component)
}

// The replica writes the attempt before touching a pod. Its revision, clock
// and recreation count stay on the row until the replacement serves.
func (d *driver) startRecreate(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, row *rowState, version *memberVersion, delays podDrainDelays) error {
	if !m.target.projectedOn(ir) {
		return fmt.Errorf("replay: the %s replica has not received the template for %s", m.component, m.target)
	}
	running, err := d.revisionName(ctx, m, row.running)
	if err != nil {
		return err
	}
	target, err := d.revisionName(ctx, m, version)
	if err != nil {
		return err
	}
	if row.recreate == nil && row.running != nil && (d.checksRebuildAdmission(m) || !row.running.sameProbe(version)) {
		if err := d.requireUpdateStep(ctx, ir, row.index, target, types.UpdateStepDrain); err != nil {
			return err
		}
	}
	state := types.InstanceStatus{Incarnation: 1 + row.rebuilds}
	input := types.ReconcileInput{
		Clock: d.clock,
		MutateInstance: func(_ context.Context, _ int32, write func(*types.InstanceStatus) bool) error {
			write(&state)
			return nil
		},
	}
	reason := fmt.Sprintf("revision %s -> %s", running, target)
	count, err := status.StampRecreating(ctx, input, row.index, target, reason, types.UpdateStrategyRecreatePod, d.instanceReadyTimeout(ir), false)
	if err != nil {
		return err
	}
	row.rebuilds = count - 1
	row.recreate = v1beta1convert.InstanceOperationFromWorkload(state.Operation)
	row.phase = v1beta1.OMENativeInstanceUpdating
	row.target = version
	row.waiting = ""
	if m.drainOldPods(row, d.clock.Now(), delays) {
		return d.syncPods(ctx, m)
	}
	return nil
}

// A start can change the measured wait only after the replica admits that Instance.
func (d *driver) requireUpdateStep(ctx context.Context, ir *v1beta1.InferenceReplica, index int32, target, step string) error {
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	for _, row := range pass.rows {
		op := row.Operation
		if row.Index == index && op != nil && op.Type == v1beta1.InstanceOperationUpdate &&
			op.Step == step && op.TargetRevision == target {
			return nil
		}
	}
	return fmt.Errorf("replay: the replica did not admit %s for %s Instance %d on %s", step, ir.Spec.Component, index, target)
}

func (d *driver) checkPairingSurges(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, index *int32) error {
	if !d.measurePairingHolds || recreatesPods(ir) {
		return nil
	}
	target, err := d.revisionName(ctx, m, m.target)
	if err != nil {
		return err
	}
	for i := range m.rows {
		row := &m.rows[i]
		if (index != nil && *index != row.index) || row.running == nil || row.running == m.target || rowHasOpenAttempt(row) {
			continue
		}
		if err := d.requireUpdateStep(ctx, ir, row.index, target, types.UpdateStepSurge); err != nil {
			return err
		}
	}
	return nil
}

// The rebuilt set starts at ordinal zero. Every pod of the old set must
// leave before its replacement can take that name.
func (d *driver) createRebuiltPod(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, row *rowState, ev TimelineEvent) error {
	if m.workers == 0 && ev.Args.Ordinal != nil && *ev.Args.Ordinal != 0 {
		return fmt.Errorf("replay: %s: a single-pod recreate builds at ordinal 0, got %d", ev.Key(), *ev.Args.Ordinal)
	}
	version, err := d.rollTargetVersionFrom(ctx, m, ir, m.target)
	if err != nil {
		return err
	}
	for _, p := range m.pods {
		if p.index != row.index {
			continue
		}
		if !p.terminating && row.recreate != nil && row.target == version && p.rebuilds == row.rebuilds && p.version == row.target {
			continue
		}
		return fmt.Errorf("replay: %s: the old pod %s must leave before the replacement starts", ev.Key(), d.podName(m.component, p))
	}
	if row.recreate == nil || row.target != version {
		if d.checksRebuildAdmission(m) {
			return fmt.Errorf("replay: %s Instance %d needs an admitted rebuild before the replacement appears", m.component, row.index)
		}
		if err := d.startRecreate(ctx, ir, m, row, version, podDrainDelays{}); err != nil {
			return err
		}
	}
	row.phase = v1beta1.OMENativeInstanceUpdating
	row.waiting = ev.Args.Waiting
	if ev.Args.Unassigned {
		return d.observeRebuiltPod(ctx, ir, m, row)
	}
	return d.stageGangPods(m, row, row.target, ev)
}

// Open replacements follow the revision selected by the replica. Pods from
// an earlier attempt stay visible until the scenario removes them.
func (d *driver) turnOpenRecreates(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, version *memberVersion) error {
	if m.stale || !m.target.projectedOn(ir) {
		return nil
	}
	for i := range m.rows {
		row := &m.rows[i]
		if row.recreate == nil || row.target == version || row.phase != v1beta1.OMENativeInstanceUpdating {
			continue
		}
		if err := d.startRecreate(ctx, ir, m, row, version, podDrainDelays{}); err != nil {
			return err
		}
	}
	return nil
}

func recreateCandidates(rows []v1beta1.OMENativeInstanceStatus, target string, partition int32) (down []v1beta1.OMENativeInstanceStatus, staged bool) {
	for _, r := range rows {
		if r.RunningRevision == "" || r.RunningRevision == target || r.TargetRevision == target || r.Operation != nil && r.Operation.Type == v1beta1.InstanceOperationUpdate {
			continue
		}
		switch {
		case r.Index < partition && r.ServingPodCount == 0:
			down = append(down, r)
		case r.Index >= partition && r.ServingPodCount > 0:
			staged = true
		}
	}
	return down, staged
}

// A healthy instance selected for the step asks for room on the recorded plan.
// The replica names the old instances that prevent that start.
func (d *driver) recreateBudgetHold(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, target string) (*v1beta1.RolloutHold, error) {
	if !recreatesPods(ir) || ir.Spec.Replicas == nil || !m.target.projectedOn(ir) {
		return nil, nil
	}
	down, staged := recreateCandidates(rows, target, irprojector.IRPartition(ir))
	if !staged || len(down) == 0 {
		return nil, nil
	}
	parent, err := d.liveService(ctx)
	if err != nil {
		return nil, err
	}
	var hold *v1beta1.RolloutHold
	if allowed, gate, reason := coordination.EvaluateReplicaPlanGate(parent, ir); !allowed {
		hold = &v1beta1.RolloutHold{Gate: gate, Reason: reason, Target: target}
	} else {
		hold, err = d.recreateStartHold(ctx, m, ir, down, target)
		if err != nil || hold == nil {
			return nil, err
		}
	}
	hold.Since = metav1.NewTime(d.clock.Now())
	if prior := ir.Status.RolloutHold; prior != nil && prior.Gate == hold.Gate && prior.Target == target {
		hold.Since = prior.Since
	}
	return hold, nil
}

func (d *driver) recreateStartHold(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, target string) (*v1beta1.RolloutHold, error) {
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return nil, err
	}
	pods := make([]*corev1.Pod, 0, len(live.Items))
	for i := range live.Items {
		pods = append(pods, &live.Items[i])
	}
	byIndex := query.BucketPodsByInstanceIdx(pods)
	var beside []int32
	reasons := make(map[int32]string)
	for _, row := range rows {
		r := v1beta1convert.InstanceStatusToWorkload(row)
		// These old instances sit below the partition while a healthy peer waits to update.
		if down, _, reason := workloadops.InstanceNotServingOutsideRoll(&r, target, byIndex[row.Index], ir.Spec.MinReadySeconds, d.clock.Now(), true); down {
			beside = append(beside, row.Index)
			reasons[row.Index] = reason
		}
	}
	if len(beside) == 0 {
		return nil, nil
	}
	rolling := v1beta1convert.LifecycleSpecToWorkload(*ir.Spec.Lifecycle).UpdateStrategy.RollingUpdate
	budget := escalation.PerComponentMaxUnavailableBudget(rolling, *ir.Spec.Replicas)
	hold := workload.UnavailableStartHold(target, budget, 0, 0, nil, beside, reasons, nil)
	if hold == nil {
		return nil, nil
	}
	return &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGate(hold.Gate), Reason: hold.Reason, Target: hold.Target}, nil
}

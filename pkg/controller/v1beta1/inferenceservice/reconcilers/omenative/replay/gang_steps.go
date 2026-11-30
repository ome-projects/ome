package replay

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func (m *member) checkGangStep(ev TimelineEvent) error {
	if ev.Args.Index == nil {
		return fmt.Errorf("replay: %s needs an Instance index to identify one gang pod", ev.Key())
	}
	if err := m.checkGangPod(ptr.Deref(ev.Args.Runner, ""), ptr.Deref(ev.Args.Ordinal, 0)); err != nil {
		return fmt.Errorf("replay: %s: %w", ev.Key(), err)
	}
	return nil
}

func (ev TimelineEvent) gangStepDetail() string {
	if ev.Args.Runner == nil {
		return ""
	}
	return fmt.Sprintf(" index=%d runner=%s ordinal=%d", *ev.Args.Index, *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0))
}

// The API holds each requested name. Its first kubelet report supplies the container state.
func (m *member) observeGangStarts(row *rowState, pod podState, ev TimelineEvent) error {
	for _, wanted := range m.podSet(pod) {
		if ev.Args.Runner != nil && (wanted.role != *ev.Args.Runner || wanted.ordinal != ptr.Deref(ev.Args.Ordinal, 0)) {
			continue
		}
		i := m.gangPodIndex(row.index, wanted.role, wanted.ordinal)
		if i < 0 {
			return fmt.Errorf("the replica has not created the %s pod at ordinal %d for Instance %d", wanted.role, wanted.ordinal, row.index)
		}
		p := &m.pods[i]
		if !p.pendingStart {
			if ev.Args.Runner != nil {
				return fmt.Errorf("Instance %d of %s already has its %s pod at ordinal %d", row.index, m.component, p.role, p.ordinal)
			}
			continue
		}
		p.pendingStart = false
		p.runner.State = pod.runner.State
		if p.runner.State.Waiting == nil {
			p.startRunner(pod.created)
		}
	}
	return nil
}

func (m *member) startReplacementPods(row *rowState, ev TimelineEvent, now time.Time) error {
	pod := newUnreadyPod(row.index, 1, m.target, row.rebuilds, ev.Args.ContainerWaiting)
	pod.created = now
	if ev.Args.Runner == nil && !m.separateGangStarts {
		m.pods = append(m.pods, m.podSet(pod)...)
		return nil
	}
	return m.observeGangStarts(row, pod, ev)
}

func (m *member) podsForReady(ev TimelineEvent, version *memberVersion) ([]podState, error) {
	if ev.Args.Runner == nil && (ev.Args.Ordinal == nil || m.workers == 0) {
		return m.pods, nil
	}
	i, err := m.gangPodOnRevision(ev, version)
	if err != nil {
		return nil, err
	}
	if m.pods[i].pendingStart {
		return nil, fmt.Errorf("replay: %s: the %s pod at ordinal %d of Instance %d has not started", ev.Key(), m.pods[i].role, m.pods[i].ordinal, m.pods[i].index)
	}
	if m.pods[i].terminating {
		return nil, fmt.Errorf("replay: %s: the %s pod at ordinal %d of Instance %d is being deleted", ev.Key(), m.pods[i].role, m.pods[i].ordinal, m.pods[i].index)
	}
	return m.pods[i : i+1], nil
}

func (p *podState) markGangReady() {
	p.ready, p.serving = true, true
	p.pendingStart, p.probeReady = false, false
}

// The kubelet reports its probe before the replica decides whether to open the serving gate.
func (p *podState) reportGangProbe(now time.Time) {
	if !p.ready {
		p.startRunner(now)
		p.probeReady = true
	}
}

func (m *member) checkServingGates(pods []podState, ev TimelineEvent, version *memberVersion) error {
	if m.workers == 0 {
		return nil
	}
	for _, p := range pods {
		if p.version != version || (ev.Args.Index != nil && p.index != *ev.Args.Index) {
			continue
		}
		if p.pendingStart {
			return fmt.Errorf("replay: %s: the %s pod at ordinal %d of Instance %d has not started", ev.Key(), p.role, p.ordinal, p.index)
		}
		if ev.Args.ContainersOnly || p.serving {
			continue
		}
		if ev.Args.Runner == nil && !m.keepStatus && !m.separateGangStarts {
			count := m.instancePods(p.index)
			if count.total-count.deleting == 1+m.workers {
				continue
			}
		}
		return fmt.Errorf("replay: %s: Instance %d needs its full set of container probes before a fresh pod can report Ready", ev.Key(), p.index)
	}
	return nil
}

// A walk can report the arrival and readiness of each named pod separately.
func (s *Scenario) namesGangEvent(component, id string) bool {
	for _, tick := range s.Timeline {
		for _, event := range tick.Events {
			if event.ID == id && event.Args.Component == component && event.Args.Runner != nil {
				return true
			}
		}
	}
	return false
}

func (m *member) gangPodRequested(row *rowState, version *memberVersion, ev TimelineEvent) bool {
	if ev.Args.Runner == nil {
		return false
	}
	i := m.gangPodIndex(row.index, *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0))
	return i >= 0 && m.pods[i].version == version && m.pods[i].rebuilds == row.rebuilds
}

func (d *driver) checkGangStartAdmission(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, ev TimelineEvent) error {
	if err := m.checkGangStep(ev); err != nil {
		return err
	}
	if err := d.observeScale(ctx, m); err != nil {
		return err
	}
	row := m.row(*ev.Args.Index)
	if row == nil {
		return fmt.Errorf("replay: %s: the replica has no row %d", ev.Key(), *ev.Args.Index)
	}
	target := m.target
	if ev.Args.Replacement != nil && m.pendingTarget != nil {
		target = m.pendingTarget
	}
	version := target
	if ev.Args.Replacement == nil && row.refill != nil {
		version = row.running
	} else if ev.Args.Replacement == nil && (row.createAttempt() || row.replaces != nil) {
		version = row.target
	}
	if version == target && !version.projectedOn(ir) {
		return fmt.Errorf("replay: %s: the %s replica has not received the requested template", ev.Key(), m.component)
	}
	if ev.Args.Replacement == nil && m.gangPodRequested(row, version, ev) {
		return nil
	}
	if m.keepStatus {
		return fmt.Errorf("replay: %s: the replica has not run to request another pod", ev.Key())
	}
	if version == m.target && m.heldAttempts > 0 {
		return fmt.Errorf("replay: %s: the retry record holds new pod requests on %s", ev.Key(), version)
	}
	if ir.Spec.Paused {
		return fmt.Errorf("replay: %s: the replica has paused new pod requests", ev.Key())
	}
	if ev.Args.Replacement == nil {
		return d.checkGangCreatePod(ctx, m, row, version, ev)
	}
	return d.checkGangReplacement(ctx, m, ir, row, ev)
}

func (d *driver) checkGangReplacement(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, row *rowState, ev TimelineEvent) error {
	replacement := *ev.Args.Replacement
	if row.running == nil || row.running == m.target || row.phase != v1beta1.OMENativeInstanceReady {
		return fmt.Errorf("replay: Instance %d has no running update to start a replacement for", row.index)
	}
	rows, _, err := d.memberRows(ctx, m, nil)
	if err != nil {
		return err
	}
	observed := v1beta1convert.InstanceStatusSliceToWorkload(rows)
	if want := types.AllocateSurgeIndex(observed); want != replacement {
		return fmt.Errorf("replay: the workload selects replacement index %d, got %d", want, replacement)
	}
	if lc := ir.Spec.Lifecycle; lc != nil && lc.UpdateStrategy != nil {
		strategy := v1beta1convert.UpdateStrategyToWorkload(*lc.UpdateStrategy)
		if strategy.Type != "" && strategy.Type != types.UpdateStrategySurgeThenDrain {
			return fmt.Errorf("replay: the gang's strategy rebuilds at its own index")
		}
		limit := escalation.PerComponentMaxSurgeBudget(strategy.RollingUpdate, ptr.Deref(ir.Spec.Replicas, 0))
		if limit != escalation.BudgetNoLimit && escalation.CurrentSurgeInFlight(observed) >= limit {
			return fmt.Errorf("replay: the limit of %d extra Instances holds this replacement", limit)
		}
	}
	target, err := d.revisionName(ctx, m, m.target)
	if err != nil {
		return err
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	for _, source := range pass.rows {
		op := source.Operation
		if source.Index == row.index && op != nil && op.Type == v1beta1.InstanceOperationUpdate &&
			op.Step == types.UpdateStepSurge && op.TargetRevision == target && op.SurgeIndex != nil && *op.SurgeIndex == replacement {
			return d.observeGangReplacement(ctx, pass, m, replacement, m.target, target, ev)
		}
	}
	return fmt.Errorf("replay: the replica did not admit replacement %d for %s Instance %d", replacement, m.component, row.index)
}

// A Create in status can wait for capacity before the API accepts any of its pod names.
func (d *driver) checkGangCreatePod(ctx context.Context, m *member, row *rowState, version *memberVersion, ev TimelineEvent) error {
	if err := d.checkGangRefill(m, row, m.instancePods(row.index).total, 0); err != nil {
		return err
	}
	pass, err := d.consultResize(ctx, m)
	if err != nil {
		return err
	}
	revision, err := d.revisionName(ctx, m, version)
	if err != nil {
		return err
	}
	if row.replaces != nil {
		return d.observeGangReplacement(ctx, pass, m, row.index, version, revision, ev)
	}
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, d.workloadKey(m.component).Component, false)
	if err != nil {
		return err
	}
	for _, pod := range query.BucketPodsByInstanceIdx(pods)[row.index] {
		if pod.DeletionTimestamp == nil && !query.IsTerminalPod(pod) && query.RevisionFromName(revision).Same(query.RevisionFromPod(pod)) {
			m.addResizePods(row.index, version, []*corev1.Pod{pod})
		}
	}
	if !m.gangPodRequested(row, version, ev) {
		return fmt.Errorf("replay: the replica has not created the %s pod at ordinal %d for Instance %d", *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0), row.index)
	}
	if row.running == version && row.target == nil {
		for _, observed := range pass.rows {
			op := observed.Operation
			if observed.Index == row.index && op != nil && op.Type == v1beta1.InstanceOperationCreate && op.TargetRevision == revision {
				row.phase, row.refill = v1beta1.OMENativeInstanceCreating, op.DeepCopy()
				return nil
			}
		}
		return fmt.Errorf("replay: the replica did not open Create on the running revision of Instance %d", row.index)
	}
	return nil
}

// A grouped observation needs permission for every missing name that the replica has yet to request.
func (d *driver) checkGroupedGangStart(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, ev TimelineEvent) error {
	for i := range m.rows {
		row := &m.rows[i]
		if ev.Args.Index != nil && row.index != *ev.Args.Index {
			continue
		}
		for _, pod := range m.podSet(podState{index: row.index}) {
			if ev.Args.Replacement == nil && m.gangPodIndex(row.index, pod.role, pod.ordinal) >= 0 {
				continue
			}
			report := ev
			report.Args.Index, report.Args.Runner, report.Args.Ordinal = &row.index, &pod.role, &pod.ordinal
			if err := d.checkGangStartAdmission(ctx, m, ir, report); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *driver) observeGangReplacement(ctx context.Context, pass *replicaPass, m *member, index int32, version *memberVersion, revision string, ev TimelineEvent) error {
	if err := pass.advance(ctx); err != nil {
		return err
	}
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, d.workloadKey(m.component).Component, false)
	if err != nil {
		return err
	}
	target := query.RevisionFromName(revision)
	members := slices.DeleteFunc(query.BucketPodsByInstanceIdx(pods)[index], func(p *corev1.Pod) bool {
		return p.DeletionTimestamp != nil || query.IsTerminalPod(p) || !target.Same(query.RevisionFromPod(p))
	})
	m.addResizePods(index, version, members)
	if m.gangPodIndex(index, *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0)) < 0 {
		return fmt.Errorf("replay: the replica reserved Instance %d and has not created its %s pod at ordinal %d", index, *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0))
	}
	return nil
}

package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// observeScale follows the count the replica carries: a deferred shrink
// waits for the replica's own delete operation, and a resize with a held
// start or an unfinished deletion takes another pass at the same count.
func (d *driver) observeScale(ctx context.Context, m *member) error {
	if (m.observedScale == nil && m.pendingScaleDown == nil) || m.keepStatus || m.reprojected {
		return nil
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	if ir.Spec.Replicas == nil {
		return nil
	}
	if m.workloadResize && len(m.priorRetries) > 0 {
		pass, err := d.consultResize(ctx, m)
		if err != nil {
			return err
		}
		m.readResizeRetries(pass.status.RetryBlocks)
	}
	if m.pendingScaleDown != nil {
		if *ir.Spec.Replicas != *m.pendingScaleDown {
			return nil
		}
		return d.observeScaleDown(ctx, m, ir)
	}
	if *ir.Spec.Replicas == *m.observedScale && !m.resizePending {
		return nil
	}
	if err := d.resize(ctx, m, *ir.Spec.Replicas); err != nil {
		return err
	}
	m.observedScale = ir.Spec.Replicas
	return nil
}

// The workload commits a Delete before it touches a pod. Once that pod leaves,
// it closes the Delete before it plans another wave.
func (d *driver) resize(ctx context.Context, m *member, replicas int32) error {
	if m.workloadResize {
		deleting, err := d.advanceResizeDeletes(ctx, m)
		if deleting || err != nil {
			m.resizePending = deleting
			return err
		}
	}
	plan, err := d.plannedIndexes(ctx, m, replicas)
	if err != nil {
		return err
	}
	m.resizePending = m.retireResizeRows(plan)
	if m.resizePending {
		return nil
	}
	if m.workloadResize {
		return d.startResizeInstances(ctx, m, plan.ComponentPlan)
	}
	for _, inst := range plan.Instances {
		if m.row(inst.Index) != nil {
			continue
		}
		m.rows = append(m.rows, creatingRow(inst.Index, plan.createVersion))
	}
	return nil
}

func (d *driver) consultResize(ctx context.Context, m *member) (*replicaPass, error) {
	if _, err := d.ensureRevision(ctx, m, m.target); err != nil {
		return nil, err
	}
	if err := d.syncPods(ctx, m); err != nil {
		return nil, err
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return nil, err
	}
	return d.replicaConsult(ctx, ir)
}

// A missing slot gets the attempt and pods that the replica creates on this pass.
func (d *driver) startResizeInstances(ctx context.Context, m *member, plan types.ComponentPlan) error {
	missing := func(inst types.InstancePlan) bool { return m.row(inst.Index) == nil }
	if !slices.ContainsFunc(plan.Instances, missing) && !m.resizeGangNeedsPods() {
		return nil
	}
	pass, err := d.consultResize(ctx, m)
	if err != nil {
		return err
	}
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, plan.Component, false)
	if err != nil {
		return err
	}
	byIndex := query.BucketPodsByInstanceIdx(pods)
	for _, row := range pass.rows {
		if existing := m.row(row.Index); existing != nil {
			if err := m.observeResizeSurge(existing, row.Operation, byIndex); err != nil {
				return err
			}
			continue
		}
		if row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationCreate {
			continue
		}
		version, err := m.resolveVersion(row.Operation.TargetRevision)
		if err != nil {
			return err
		}
		m.rows = append(m.rows, creatingRow(row.Index, version))
		m.addResizePods(row.Index, version, byIndex[row.Index])
	}
	m.readResizeRetries(pass.status.RetryBlocks)
	m.resizePending = slices.ContainsFunc(plan.Instances, missing) || m.resizeGangNeedsPods()
	return nil
}

// The replica keeps retry records for the revisions it still uses on this pass.
func (m *member) readResizeRetries(records []v1beta1.RetryBlock) {
	m.priorRetries = slices.Clone(records)
	m.retryBlock = types.RetryBlock{}
	m.failedAttempts, m.heldAttempts = 0, 0
	if current := m.revisions[m.target]; current != nil {
		m.restoreRetryRecord(current.Name)
	}
	if m.failedAttempts == 0 {
		m.lastCountedFailure = recordedFailure{}
	}
}

func resizePodTemplate(pod *corev1.Pod) *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(pod.Labels), Annotations: maps.Clone(pod.Annotations)}, Spec: *pod.Spec.DeepCopy()}
}

// A gang reserves its replacement row before the workload creates the leader and workers.
func (m *member) resizeGangNeedsPods() bool {
	for _, row := range m.rows {
		if row.replaces == nil {
			continue
		}
		for _, wanted := range m.podSet(podState{index: row.index}) {
			i := m.gangPodIndex(row.index, wanted.role, wanted.ordinal)
			if i < 0 || m.pods[i].version != row.target {
				return true
			}
		}
	}
	return false
}

func (m *member) addResizePods(index int32, version *memberVersion, pods []*corev1.Pod) {
	for _, pod := range pods {
		role := pod.Labels[query.LabelRunner]
		ordinal, _ := query.PodOrdinalFromLabels(pod)
		if m.gangPodIndex(index, role, ordinal) >= 0 {
			continue
		}
		p := podState{index: index, role: role, ordinal: ordinal, version: version, admitted: resizePodTemplate(pod), pendingStart: m.separateGangStarts}
		if row := m.row(index); m.separateGangStarts && row != nil {
			p.rebuilds = row.rebuilds
		}
		m.pods = append(m.pods, p)
	}
}

// A single-pod replacement shares its row. A group gets a second row for its replacement.
func (m *member) observeResizeSurge(row *rowState, op *v1beta1.InstanceOperation, pods map[int32][]*corev1.Pod) error {
	if op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.Step != types.UpdateStepSurge {
		return nil
	}
	version, err := m.resolveVersion(op.TargetRevision)
	if err != nil {
		return err
	}
	if op.SurgeIndex != nil {
		source, replacement := row.index, *op.SurgeIndex
		row.phase, row.target, row.replacement = v1beta1.OMENativeInstanceUpdating, version, &replacement
		if m.row(replacement) == nil {
			m.rows = append(m.rows, rowState{index: replacement, phase: v1beta1.OMENativeInstanceCreating, target: version, replaces: &source})
		}
		m.addResizePods(replacement, version, pods[replacement])
		return nil
	}
	if m.workers > 0 || m.podOn(row.index, version) != nil {
		return nil
	}
	revision := query.RevisionFromName(op.TargetRevision)
	for _, pod := range pods[row.index] {
		if !revision.Same(query.RevisionFromPod(pod)) {
			continue
		}
		ordinal, _ := query.PodOrdinalFromLabels(pod)
		p := newUnreadyPod(row.index, ordinal, version, row.rebuilds, "")
		p.admitted, p.created = resizePodTemplate(pod), op.StartedAt.Time
		m.pods = append(m.pods, p)
		row.phase, row.target = v1beta1.OMENativeInstanceUpdating, version
		row.surge = &surgeWindow{target: version, started: op.StartedAt, deadline: op.Deadline}
	}
	return nil
}

// The replica checks the endpoints from the preceding publication before deleting a drained pod.
func (d *driver) advanceResizeDeletes(ctx context.Context, m *member) (bool, error) {
	deleting := make(map[int32]bool)
	for _, row := range m.rows {
		if row.phase == v1beta1.OMENativeInstanceDeleting {
			deleting[row.index] = true
		}
	}
	if len(deleting) == 0 {
		return false, nil
	}
	pass, err := d.consultResize(ctx, m)
	if err != nil {
		return false, err
	}
	retained, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(m.component), false)
	if err != nil {
		return false, err
	}
	if err := d.observeResizeDeletes(ctx, m, deleting, query.IndexPodsByName(retained)); err != nil {
		return false, err
	}
	for _, row := range pass.rows {
		delete(deleting, row.Index)
	}
	m.rows = slices.DeleteFunc(m.rows, func(row rowState) bool { return deleting[row.index] })
	return true, nil
}

func (d *driver) observeResizeDeletes(ctx context.Context, m *member, deleting map[int32]bool, retained map[string]*corev1.Pod) error {
	keep := m.pods[:0]
	for _, p := range m.pods {
		if !deleting[p.index] {
			keep = append(keep, p)
			continue
		}
		after := retained[d.podName(m.component, p)]
		switch {
		case p.terminating:
			p.serving = false
		case after != nil && after.DeletionTimestamp == nil:
			p.serving = podreadiness.IsServing(after)
		default:
			gone, err := d.deleteResizePod(ctx, m, &p)
			if err != nil {
				return err
			}
			if gone {
				continue
			}
			p.serving = false
		}
		keep = append(keep, p)
	}
	m.pods = keep
	return nil
}

// Kubernetes keeps a scheduled pod visible during the grace period on its template.
func (d *driver) deleteResizePod(ctx context.Context, m *member, p *podState) (bool, error) {
	pod, err := d.podAtDeletion(ctx, m, *p)
	if err != nil {
		return false, err
	}
	grace := ptr.Deref(pod.Spec.TerminationGracePeriodSeconds, int64(corev1.DefaultTerminationGracePeriodSeconds))
	if pod.Spec.NodeName == "" || query.IsTerminalPod(pod) || grace == 0 {
		return true, nil
	}
	if err := d.setPodDeletionDeadline(ctx, pod, grace); err != nil {
		return false, err
	}
	p.terminating = true
	return false, nil
}

func (m *member) retireResizeRows(plan resizePlan) bool {
	kept := m.rows[:0]
	pending := false
	for _, row := range m.rows {
		if plan.InstanceAt(row.index) != nil {
			kept = append(kept, row)
			continue
		}
		if !m.workloadResize {
			m.removePodsOf(row.index)
			continue
		}
		pending = true
		if !plan.waitForRebuild || !m.hasServingPod(row.index) {
			row.phase = v1beta1.OMENativeInstanceDeleting
			row.waiting = ""
			row.recreate = nil
		}
		kept = append(kept, row)
	}
	m.rows = kept
	return pending
}

func (m *member) resizeOperation(row rowState) *v1beta1.InstanceOperation {
	if m.workloadResize && row.phase == v1beta1.OMENativeInstanceDeleting {
		return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationDelete, Step: types.DeleteStepDrain}
	}
	return nil
}

type resizePlan struct {
	types.ComponentPlan
	createVersion  *memberVersion
	waitForRebuild bool
}

// The workload planner chooses which Instances survive, including when the indexes have gaps.
func (d *driver) plannedIndexes(ctx context.Context, m *member, replicas int32) (resizePlan, error) {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return resizePlan{}, err
	}
	specTarget := m.target
	if m.workloadResize && m.pendingTarget.projectedOn(ir) {
		specTarget = m.pendingTarget
	}
	rollTarget, err := d.rollTargetVersionFrom(ctx, m, ir, specTarget)
	if err != nil {
		return resizePlan{}, err
	}
	stable := d.stepStableVersion(m, ir, rollTarget)
	rollTargetName, err := d.revisionName(ctx, m, rollTarget)
	if err != nil {
		return resizePlan{}, err
	}
	target, err := d.revisionName(ctx, m, m.target)
	if err != nil {
		return resizePlan{}, err
	}
	rows, err := d.resizeRows(ctx, m, ir, target)
	if err != nil {
		return resizePlan{}, err
	}
	observed := types.WorkloadObservedState{
		RollTarget:       rollTargetName,
		InstanceStatuses: v1beta1convert.InstanceStatusSliceToWorkload(rows),
		RetryBlocks:      retryBlocksToWorkload(m.heldRecords(target)),
	}
	desired := types.WorkloadDesiredSpec{Replicas: replicas}
	plan, err := workload.BuildPlan(v1beta1convert.ComponentTypeToWorkload(m.component), desired, observed)
	if err != nil {
		return resizePlan{}, fmt.Errorf("replay: plan %s at %d replicas: %w", m.component, replicas, err)
	}
	if m.workloadResize && len(workload.ScaleDownExtras(observed.InstanceStatuses, plan)) != 0 {
		if err := d.rankResizeRows(ctx, m, specTarget, desired, observed, &plan); err != nil {
			return resizePlan{}, err
		}
	}
	result := resizePlan{ComponentPlan: plan, createVersion: rollTarget}
	if stable != nil {
		result.createVersion = stable
	}
	result.waitForRebuild = m.workloadResize && m.waitsForRebuild(plan, observed)
	return result, nil
}

// The workload chooses which rows to keep from the status stored before this pass.
func (d *driver) resizeRows(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, target string) ([]v1beta1.OMENativeInstanceStatus, error) {
	if m.workloadResize {
		rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
		if err != nil {
			return nil, err
		}
		return rows, nil
	}
	available, err := d.probeAvailability(ctx, m)
	if err != nil {
		return nil, err
	}
	rows, _, err := d.memberRows(ctx, m, available)
	return rows, err
}

// The replica chooses the serving groups to keep and checks that a compatible prefill and decoder can still serve.
func (d *driver) rankResizeRows(ctx context.Context, m *member, target *memberVersion, desired types.WorkloadDesiredSpec, observed types.WorkloadObservedState, plan *types.ComponentPlan) error {
	if err := d.syncPods(ctx, m); err != nil {
		return err
	}
	parent, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	revision, err := d.ensureRevision(ctx, m, target)
	if err != nil {
		return err
	}
	pods, err := d.podsForResizeRanking(ctx, m, observed.InstanceStatuses)
	if err != nil {
		return err
	}
	input := types.ReconcileInput{Key: d.workloadKey(m.component), DesiredSpec: desired, ObservedState: observed, AuthoritativePods: pods}
	defaults := coordination.GroupDefaults{RatioTolerancePercent: d.cfg.RatioTolerancePercent}
	if grace := d.cfg.PodFailureGrace; grace != nil {
		defaults.ProvingGrace = grace.Duration
	}
	input.DrainGate = func(pods []string) (bool, types.RolloutHoldGate, string) {
		allowed, gate, reason := coordination.EvaluatePairingDrain(ctx, d.cluster.cli, parent, m.component, revision, defaults, pods)
		return allowed, types.RolloutHoldGate(gate), reason
	}
	plan.Runners = m.runners()
	return workload.RankScaleDownInstances(ctx, types.Deps{Client: d.cluster.cli}, input, plan)
}

// Cluster changes precede selection. A rebuild starting on this pass supplies its pod changes afterwards.
func (d *driver) podsForResizeRanking(ctx context.Context, m *member, rows []types.InstanceStatus) (*types.ComponentPodSnapshot, error) {
	byIndex, err := d.podsByInstance(ctx, m)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		current := m.row(row.Index)
		if row.Phase == types.InstancePhaseReady && current != nil && (current.target != nil || current.recreate != nil) {
			byIndex[row.Index] = m.lastResizePods[row.Index]
		}
	}
	snapshot := &types.ComponentPodSnapshot{ByInstance: byIndex}
	for _, i := range slices.Sorted(maps.Keys(byIndex)) {
		snapshot.Pods = append(snapshot.Pods, byIndex[i]...)
	}
	return snapshot, nil
}

// A serving pod stays while a kept Instance rebuilds on a healthy revision.
func (m *member) waitsForRebuild(plan types.ComponentPlan, observed types.WorkloadObservedState) bool {
	for i := range observed.InstanceStatuses {
		row := &observed.InstanceStatuses[i]
		if plan.InstanceAt(row.Index) != nil && types.RebuildComingUp(row) &&
			!types.RowOnFailingRevision(row, observed.RetryBlocks) && !m.hasServingPod(row.Index) {
			return true
		}
	}
	return false
}

func (m *member) hasServingPod(index int32) bool {
	return slices.ContainsFunc(m.pods, func(p podState) bool { return p.index == index && p.serving })
}

// An unnamed release selects the active hold, or the sole earlier hold.
func (m *member) releaseResizeRevision(name string) (string, error) {
	var revision string
	version := m.target
	if name != "" {
		var err error
		version, err = m.resolveVersion(name)
		if err != nil {
			return "", err
		}
		if cr := m.revisions[version]; cr != nil {
			revision = cr.Name
		}
	}
	if version == m.target && m.heldAttempts > 0 {
		m.clearFailedAttempts()
		return fmt.Sprintf("component=%s revision=%s", m.component, m.target), nil
	}
	match := -1
	for i, record := range m.priorRetries {
		if record.State != v1beta1.RetryBlockHeld || (name != "" && record.TargetRevision != revision) {
			continue
		}
		if match >= 0 {
			return "", fmt.Errorf("replay: name the revision to release on %s", m.component)
		}
		match = i
	}
	if match < 0 {
		return "", fmt.Errorf("replay: %s has no matching Held record to release", m.component)
	}
	revision = m.priorRetries[match].TargetRevision
	m.priorRetries = slices.Delete(m.priorRetries, match, match+1)
	return fmt.Sprintf("component=%s revision=%s", m.component, revision), nil
}

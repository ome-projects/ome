package replay

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The replica publisher applies the planned width, the revision of a rebuild and the observed width after scale-down.
func (d *driver) componentCounts(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, observations []podCounts, target string, rollTarget *memberVersion, endpointsKnown bool) (workload.ComponentCounters, error) {
	var empty workload.ComponentCounters
	rollName, err := d.revisionName(ctx, m, rollTarget)
	if err != nil {
		return empty, err
	}
	desired := types.WorkloadDesiredSpec{
		Replicas: ptr.Deref(ir.Spec.Replicas, d.service.Components[string(m.component)].Replicas),
		MultiPod: m.workers > 0,
		Runners:  []types.Runner{{Name: types.RunnerWorker, Size: m.workers}},
	}
	engineRows := v1beta1convert.InstanceStatusSliceToWorkload(rows)
	plan, err := workload.BuildPlan(v1beta1convert.ComponentTypeToWorkload(m.component), desired, types.WorkloadObservedState{
		InstanceStatuses: engineRows, RollTarget: rollName, RetryBlocks: retryBlocksToWorkload(m.heldRecords(target)),
	})
	if err != nil {
		return empty, err
	}
	var counts workload.ComponentCounters
	var separate []types.InstanceStatus
	targetID := query.RevisionFromName(target)
	for i := range engineRows {
		row, observed := &engineRows[i], observations[i]
		inst := plan.InstanceAt(row.Index)
		if inst == nil || m.workers > 0 {
			separate = append(separate, *row)
			continue
		}
		width := inst.TotalPods()
		ready := status.InstanceMeetsThreshold(observed.total, observed.runnersReady, width)
		if ready {
			counts.ReadyReplicas++
		}
		if status.InstanceMeetsThreshold(observed.total, observed.serving, width) {
			counts.ServingReplicas++
		}
		if status.InstanceMeetsThreshold(observed.total, observed.available, width) {
			counts.AvailableReplicas++
		}
		if target != "" && status.RowOnRevision(row, targetID) {
			counts.UpdatedReplicas++
			if ready {
				counts.UpdatedReadyReplicas++
			}
		}
	}
	if len(separate) == 0 {
		return counts, nil
	}
	other, err := d.countObservedSets(ctx, m, ir, plan, separate, target, endpointsKnown)
	counts.ReadyReplicas += other.ReadyReplicas
	counts.AvailableReplicas += other.AvailableReplicas
	counts.ServingReplicas += other.ServingReplicas
	counts.UpdatedReplicas += other.UpdatedReplicas
	counts.UpdatedReadyReplicas += other.UpdatedReadyReplicas
	return counts, err
}

// For gangs and rows outside the plan, the replica publisher decides which pods can count together.
func (d *driver) countObservedSets(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, plan types.ComponentPlan, engineRows []types.InstanceStatus, target string, endpointsKnown bool) (workload.ComponentCounters, error) {
	var empty workload.ComponentCounters
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return empty, err
	}
	pods := make([]*corev1.Pod, 0, len(live.Items))
	listed := make(map[string]struct{}, len(live.Items))
	for i := range live.Items {
		pod := &live.Items[i]
		pods = append(pods, pod)
		if pod.DeletionTimestamp == nil {
			listed[pod.Name] = struct{}{}
		}
	}
	if endpointsKnown {
		name := query.HeadlessServiceName(ir.NamePrefix(), plan.Component)
		listed, err = status.AvailablePodSet(ctx, d.cluster.cli, ir.Namespace, name)
		if err != nil {
			return empty, err
		}
	}
	observed, err := workload.NewOwnedPublicationObservation(engineRows, workload.NewCachedSelectorPodObservation(pods, nil), listed,
		status.AvailabilityWindow{MinReadySeconds: ir.Spec.MinReadySeconds, Now: d.clock.Now()})
	if err != nil {
		return empty, err
	}
	_, counters, err := observed.TakeInlineV1Publication(plan, target)
	return counters, err
}

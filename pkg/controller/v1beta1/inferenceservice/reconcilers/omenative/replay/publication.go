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

// publicationCountRequest carries everything both counters read for one
// component. The target stands as a name for the replica publisher and
// as a revision for the single-pod rows.
type publicationCountRequest struct {
	member         *member
	replica        *v1beta1.InferenceReplica
	plan           types.ComponentPlan
	entries        []publicationCountEntry
	target         string
	targetRevision query.RevisionID
	endpointsKnown bool
}

type publicationCountEntry struct {
	row      types.InstanceStatus
	observed podCounts
}

// componentCounts counts one component from its paired rows. Single
// pods in the plan count directly, and every other row goes through
// the replica publisher.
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
	request := publicationCountRequest{
		member: m, replica: ir, plan: plan, target: target,
		targetRevision: query.RevisionFromName(target),
		entries:        pairPublicationRows(engineRows, observations),
		endpointsKnown: endpointsKnown,
	}
	return d.countPublicationRequest(ctx, request)
}

// pairPublicationRows pairs each row with the observation in the same
// place. Observations past the last row take no part.
func pairPublicationRows(rows []types.InstanceStatus, observations []podCounts) []publicationCountEntry {
	entries := make([]publicationCountEntry, len(rows))
	for i := range rows {
		entries[i] = publicationCountEntry{row: rows[i], observed: observations[i]}
	}
	return entries
}

// countPublicationRequest adds the publisher counts to the single-pod
// counts. A request with no publisher rows reads no pods.
func (d *driver) countPublicationRequest(ctx context.Context, request publicationCountRequest) (workload.ComponentCounters, error) {
	counts, publisherRows := request.singlePodCounts()
	if len(publisherRows) == 0 {
		return counts, nil
	}
	other, err := d.countObservedSets(ctx, request, publisherRows)
	return addPublicationCounters(counts, other), err
}

// singlePodCounts counts the single-pod rows the plan covers and hands
// back every other row, in row order, for the replica publisher.
func (request publicationCountRequest) singlePodCounts() (workload.ComponentCounters, []types.InstanceStatus) {
	var counts workload.ComponentCounters
	var publisherRows []types.InstanceStatus
	for i := range request.entries {
		entry := &request.entries[i]
		instance := request.plan.InstanceAt(entry.row.Index)
		if instance == nil || request.member.workers > 0 {
			publisherRows = append(publisherRows, entry.row)
			continue
		}
		counts = request.countSinglePodEntry(counts, entry, instance.TotalPods())
	}
	return counts, publisherRows
}

// countSinglePodEntry counts one row at the planned width. Ready,
// serving and available each read their own pod count, and a row on
// the target counts as updated.
func (request publicationCountRequest) countSinglePodEntry(counts workload.ComponentCounters, entry *publicationCountEntry, width int32) workload.ComponentCounters {
	observed := entry.observed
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
	if request.target != "" && status.RowOnRevision(&entry.row, request.targetRevision) {
		counts.UpdatedReplicas++
		if ready {
			counts.UpdatedReadyReplicas++
		}
	}
	return counts
}

// The replay takes its replica total from the status rows and the time of
// its next pass from the scenario. It adds the five counts shared by both paths.
func addPublicationCounters(counts, other workload.ComponentCounters) workload.ComponentCounters {
	counts.ReadyReplicas += other.ReadyReplicas
	counts.ServingReplicas += other.ServingReplicas
	counts.AvailableReplicas += other.AvailableReplicas
	counts.UpdatedReplicas += other.UpdatedReplicas
	counts.UpdatedReadyReplicas += other.UpdatedReadyReplicas
	return counts
}

// For gangs and rows outside the plan, the replica publisher decides
// which pods can count together. It applies the planned width, the
// revision of a rebuild and the observed width after scale-down.
func (d *driver) countObservedSets(ctx context.Context, request publicationCountRequest, rows []types.InstanceStatus) (workload.ComponentCounters, error) {
	var empty workload.ComponentCounters
	live, err := d.memberPods(ctx, request.member)
	if err != nil {
		return empty, err
	}
	pods, listed := publicationPodSet(live)
	if request.endpointsKnown {
		name := query.HeadlessServiceName(request.replica.NamePrefix(), request.plan.Component)
		listed, err = status.AvailablePodSet(ctx, d.cluster.cli, request.replica.Namespace, name)
		if err != nil {
			return empty, err
		}
	}
	observed, err := workload.NewOwnedPublicationObservation(rows, workload.NewCachedSelectorPodObservation(pods, nil), listed,
		status.AvailabilityWindow{MinReadySeconds: request.replica.Spec.MinReadySeconds, Now: d.clock.Now()})
	if err != nil {
		return empty, err
	}
	_, counters, err := observed.TakeInlineV1Publication(request.plan, request.target)
	return counters, err
}

// publicationPodSet hands back every pod the member lists and the
// names of the pods that are not being deleted.
func publicationPodSet(live *corev1.PodList) ([]*corev1.Pod, map[string]struct{}) {
	pods := make([]*corev1.Pod, 0, len(live.Items))
	listed := make(map[string]struct{}, len(live.Items))
	for i := range live.Items {
		pod := &live.Items[i]
		pods = append(pods, pod)
		if pod.DeletionTimestamp == nil {
			listed[pod.Name] = struct{}{}
		}
	}
	return pods, listed
}

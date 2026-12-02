package gang

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podgroup"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Only a changed placement needs a PodGroup write. A gang at rest keeps its existing record.
func (w *gangWrite) readRunningDomain(ctx context.Context) error {
	var stored string
	if w.found && w.existing != nil {
		if !podgroup.ControlledByUID(w.existing, w.input.OwnerObject.GetUID()) || w.existing.DeletionTimestamp != nil {
			return nil
		}
		stored = w.existing.Annotations[podgroup.AnnotationRunningDomain]
	}
	domain, err := w.runningDomain(ctx, stored)
	if err != nil || domain == stored {
		return err
	}
	desired, err := w.desiredGroup()
	if err != nil {
		return err
	}
	podgroup.SetRunningDomain(desired, domain)
	w.settled, w.settledKnown = false, true
	return nil
}

// A partial gang keeps its last complete placement while the rollout removes its pods.
func (w *gangWrite) runningDomain(ctx context.Context, stored string) (string, error) {
	if len(w.pods) < 2 || len(w.pods) != int(w.inst.TotalPods()) {
		return stored, nil
	}
	first := w.pods[0]
	build, ok := query.InstanceIncarnationFromLabels(first)
	servingBuild := w.runningRevisionBuild(first, stored)
	if servingBuild > 0 {
		build = servingBuild
	}
	if !ok || build <= 0 || !w.completeRunningSet(first, build, servingBuild > 0) {
		return stored, nil
	}
	plan := w.planForLivePods()
	_, recorded := plan.InstanceTopologyKeys[w.inst.Index]
	key, err := podgroup.LiveTopologyKey(plan.TopologyKeyForInstance(w.inst.Index), w.existing, w.input.Key.OwnerName, plan.Component, w.inst.Index, w.pods, recorded)
	if err != nil || key == "" {
		return "", err
	}
	return w.readDomainLabels(ctx, key, build, stored)
}

// A roll can finish before it deletes the old pods. Their replacement workers
// use the row's newer count while the whole gang still serves the same revision.
func (w *gangWrite) runningRevisionBuild(pod *corev1.Pod, stored string) int64 {
	row := w.input.ObservedState.Instance(w.inst.Index)
	if row == nil || !query.RevisionFromPod(pod).Same(query.RevisionFromName(row.RunningRevision)) {
		return 0
	}
	if row.Operation == nil && row.Phase == types.InstancePhaseReady {
		return row.Incarnation
	}
	if row.Phase == types.InstancePhaseUpdating && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate &&
		row.Operation.Step == types.UpdateStepDrain && row.TargetRevision != "" && row.RunningRevision != row.TargetRevision &&
		podgroup.ReadRunningDomain(stored).Build == row.Incarnation-1 {
		return row.Incarnation - 1
	}
	return 0
}

// Pod names identify the distinct runner slots in the list. Every slot must belong to this owner and version.
func (w *gangWrite) completeRunningSet(first *corev1.Pod, build int64, acceptsOlder bool) bool {
	revision := query.RevisionFromPod(first)
	for _, pod := range w.pods {
		if pod.Status.Phase != corev1.PodRunning || pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil ||
			!metav1.IsControlledBy(pod, w.input.OwnerObject) || !revision.Same(query.RevisionFromPod(pod)) {
			return false
		}
		n, ok := query.InstanceIncarnationFromLabels(pod)
		width, sized := query.RenderedGangWidth(pod)
		if !ok || n <= 0 || n > build || (!acceptsOlder && n != build) || !sized || width != w.inst.TotalPods() || !w.memberOfSet(pod) {
			return false
		}
	}
	return true
}

func (w *gangWrite) memberOfSet(pod *corev1.Pod) bool {
	ordinal, ok := query.PodOrdinalFromLabels(pod)
	for _, runner := range w.inst.Runners {
		if runner.Name == pod.Labels[query.LabelRunner] && ok && ordinal >= 0 && ordinal < runner.Size {
			return query.PodNameIs(pod.Name, w.input.Key.OwnerName, w.plan.Component, w.inst.Index, runner.Name, ordinal)
		}
	}
	return false
}

func (w *gangWrite) readDomainLabels(ctx context.Context, key string, build int64, stored string) (string, error) {
	if w.nodes == nil {
		w.nodes, _ = w.deps.NodePresence.(*query.NodeLookup)
		if w.nodes == nil {
			w.nodes = query.NewNodeLookup(w.deps.NodeReaders())
		}
	}
	record := podgroup.RunningDomain{Key: key, Members: w.inst.TotalPods(), Build: build}
	for i, pod := range w.pods {
		node, err := w.nodes.CachedNode(ctx, pod.Spec.NodeName)
		if err != nil {
			return "", err
		}
		if node == nil {
			return stored, nil
		}
		value, exists := node.Labels[key]
		if !exists || (i > 0 && value != record.Value) {
			return "", nil
		}
		record.Value = value
	}
	if record == podgroup.ReadRunningDomain(stored) {
		return stored, nil
	}
	return record.String(), nil
}

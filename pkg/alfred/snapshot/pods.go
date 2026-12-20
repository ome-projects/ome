package snapshot

import corev1 "k8s.io/api/core/v1"

// unboundPending reports whether a pod is pending, unassigned to a node, and
// not being deleted.
func unboundPending(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && pod.Status.Phase == corev1.PodPending && pod.DeletionTimestamp == nil
}

// WaitsForRoom reports whether a pod waits for room: pending on no node and
// not being deleted, held by no scheduling gate and nominated to no node, and
// tried by the scheduler, which found no node for it.
func WaitsForRoom(pod *corev1.Pod) bool {
	if !unboundPending(pod) || len(pod.Spec.SchedulingGates) != 0 || pod.Status.NominatedNodeName != "" {
		return false
	}
	return unschedulable(pod)
}

func requiredNodeAffinity(pod *corev1.Pod) *corev1.NodeSelector {
	a := pod.Spec.Affinity
	if a == nil || a.NodeAffinity == nil {
		return nil
	}
	return a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
}

// unschedulable reports that the scheduler tried the pod and found no node.
func unschedulable(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled {
			return cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable
		}
	}
	return false
}

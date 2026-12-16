package snapshot

import corev1 "k8s.io/api/core/v1"

// WaitsForRoom reports whether a pod waits for room: pending on no node and
// not being deleted, held by no scheduling gate and nominated to no node, and
// tried by the scheduler, which found no node for it.
func WaitsForRoom(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && pod.Status.Phase == corev1.PodPending && pod.DeletionTimestamp == nil &&
		len(pod.Spec.SchedulingGates) == 0 && pod.Status.NominatedNodeName == "" && unschedulable(pod)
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

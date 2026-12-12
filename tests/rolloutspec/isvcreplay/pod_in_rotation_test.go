package isvcreplay_test

import (
	corev1 "k8s.io/api/core/v1"
)

// pairChangeInRotation says the pod serves and is not being deleted.
func pairChangeInRotation(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && servingPod(pod)
}

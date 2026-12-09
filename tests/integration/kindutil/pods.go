package kindutil

import corev1 "k8s.io/api/core/v1"

// PodIsReady reports whether the kubelet has set the pod's Ready condition
// to True.
func PodIsReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

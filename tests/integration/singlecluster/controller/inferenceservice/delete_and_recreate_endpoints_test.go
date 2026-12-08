package inferenceservice

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func selectedCasePod(s *corev1.Service, p *corev1.Pod) bool {
	if p.Status.PodIP == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return false
	}
	for key, value := range s.Spec.Selector {
		if got, present := p.Labels[key]; !present || got != value {
			return false
		}
	}
	return true
}

func TestEndpointSelectorRequiresAnEmptyLabelToExist(t *testing.T) {
	svc := &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"route": ""}}}
	pod := &corev1.Pod{Status: corev1.PodStatus{PodIP: "192.0.2.1"}}
	require.False(t, selectedCasePod(svc, pod))
	pod.Labels = map[string]string{"route": ""}
	require.True(t, selectedCasePod(svc, pod))
}

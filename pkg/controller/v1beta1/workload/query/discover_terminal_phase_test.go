package query

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

// The presence rule and the serving predicate name the same phases. A pod
// that IsTerminalPod reads as absent never reads as serving, whatever
// conditions it still carries, and under every other phase a pod with
// Ready and the serving gate True serves.
func TestIsTerminalPod_NamesThePhasesThatServeNothing(t *testing.T) {
	for _, phase := range []corev1.PodPhase{"", corev1.PodPending, corev1.PodRunning, corev1.PodUnknown, corev1.PodFailed, corev1.PodSucceeded} {
		pod := &corev1.Pod{Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
			},
		}}
		terminal := IsTerminalPod(pod)
		if want := phase == corev1.PodFailed || phase == corev1.PodSucceeded; terminal != want {
			t.Errorf("phase %q: IsTerminalPod = %t, want %t", phase, terminal, want)
		}
		if serves := podreadiness.ReadyAndServing(pod); serves == terminal {
			t.Errorf("phase %q: ReadyAndServing = %t beside IsTerminalPod = %t, want exactly one of them true", phase, serves, terminal)
		}
	}
}

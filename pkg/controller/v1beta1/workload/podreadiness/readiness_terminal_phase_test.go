package podreadiness

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A status write that moves a pod's phase alone leaves PodReady and the
// serving gate True on a pod that runs no container again. Such a pod
// serves nothing and is never Available: the phase decides, whatever the
// conditions read, and no later instant makes the pod Available. Under
// every other phase, one the kubelet has not reported included, the
// conditions decide. The gate and PodReady are still read as written, for
// the writers that ask whether a gate write is owed.
func TestATerminalPodNeitherServesNorIsAvailable(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	servingPod := func(phase corev1.PodPhase, readyAt time.Time) *corev1.Pod {
		at := metav1.NewTime(readyAt)
		pod := newReadinessTestPod("p")
		pod.Status.Phase = phase
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: at},
			{Type: ConditionType, Status: corev1.ConditionTrue, LastTransitionTime: at},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: at},
		}
		return pod
	}
	tests := []struct {
		name   string
		phase  corev1.PodPhase
		serves bool
	}{
		{name: "Running", phase: corev1.PodRunning, serves: true},
		{name: "no phase reported", phase: "", serves: true},
		{name: "Pending", phase: corev1.PodPending, serves: true},
		{name: "Unknown", phase: corev1.PodUnknown, serves: true},
		{name: "Failed with Ready and the gate still True", phase: corev1.PodFailed},
		{name: "Succeeded with Ready and the gate still True", phase: corev1.PodSucceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := servingPod(tt.phase, now.Add(-time.Hour))
			if got := ReadyAndServing(pod); got != tt.serves {
				t.Errorf("ReadyAndServing = %v, want %v", got, tt.serves)
			}
			for _, window := range []int32{0, 10} {
				if available, wait := IsPodAvailable(pod, window, now); available != tt.serves || wait != 0 {
					t.Errorf("IsPodAvailable under a %ds window = (%v, %s), want (%v, 0s)", window, available, wait, tt.serves)
				}
			}
			if !IsPodReady(pod) || !IsServing(pod) {
				t.Errorf("IsPodReady = %v and IsServing = %v, want both true: each reads its condition alone", IsPodReady(pod), IsServing(pod))
			}

			// Ready for 4 of the 10 seconds: a pod that can still run waits
			// the 6 left, and a terminal pod waits for nothing.
			wantWait := time.Duration(0)
			if tt.serves {
				wantWait = 6 * time.Second
			}
			if available, wait := IsPodAvailable(servingPod(tt.phase, now.Add(-4*time.Second)), 10, now); available || wait != wantWait {
				t.Errorf("IsPodAvailable inside the window = (%v, %s), want (false, %s)", available, wait, wantWait)
			}
		})
	}
	if ReadyAndServing(nil) {
		t.Error("ReadyAndServing(nil) = true, want false")
	}
}

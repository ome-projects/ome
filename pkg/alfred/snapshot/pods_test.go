package snapshot

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestWaitsForRoom(t *testing.T) {
	waiting := func(edit func(*corev1.Pod)) *corev1.Pod {
		pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}}
		if edit != nil {
			edit(pod)
		}
		return pod
	}
	for _, tc := range []struct {
		name string
		edit func(*corev1.Pod)
		want bool
	}{
		{name: "found no node", want: true},
		{name: "bound", edit: func(p *corev1.Pod) { p.Spec.NodeName = "n1" }},
		{name: "running", edit: func(p *corev1.Pod) { p.Status.Phase = corev1.PodRunning }},
		{name: "being deleted", edit: func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{} }},
		{name: "gated", edit: func(p *corev1.Pod) { p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/quota"}} }},
		{name: "nominated", edit: func(p *corev1.Pod) { p.Status.NominatedNodeName = "n1" }},
		{name: "not yet tried", edit: func(p *corev1.Pod) { p.Status.Conditions = nil }},
		{name: "scheduled", edit: func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionTrue }},
		{name: "scheduler error", edit: func(p *corev1.Pod) { p.Status.Conditions[0].Reason = corev1.PodReasonSchedulerError }},
	} {
		if got := WaitsForRoom(waiting(tc.edit)); got != tc.want {
			t.Errorf("%s: WaitsForRoom = %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestAPendingPodRecordsWhetherItWaitsForRoom(t *testing.T) {
	if p := buildTestSnapshot(t).PendingPods[0]; !p.WaitsForRoom {
		t.Fatalf("pending pod the scheduler found no node for: %+v, want WaitsForRoom", p)
	}
}

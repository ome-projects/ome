package util

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/constants"
)

// A container waiting on an image pull is not ready, tick after tick.
func TestKubeletLeavesPullWaitingPodUnready(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "e0", Namespace: "team-a"},
		Spec: corev1.PodSpec{NodeName: "sim-node-a",
			Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "example.com/missing:none"}}},
		Status: corev1.PodStatus{Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{Name: constants.MainContainerName,
				Image: "example.com/missing:none",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}},
			Conditions: []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionFalse}}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).WithStatusSubresource(&corev1.Pod{}).Build()
	sim := NewPodKubeletSimulator(c, nil)
	sim.SetImageStatusMirror(true)
	for range 3 {
		sim.advance(context.Background(), pod)
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatal(err)
	}
	if HasCondition(got.Status.Conditions, corev1.ContainersReady, corev1.ConditionTrue) {
		t.Fatal("a pull-waiting pod read ContainersReady true")
	}
}

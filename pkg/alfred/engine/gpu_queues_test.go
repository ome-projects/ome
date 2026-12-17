package engine

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// The preflight's fresh observation records the queue of GPU pods
// exactly when the domain policy is told to request moves, as the observer's
// does, so the policy replay checks quota on what it reads.
func TestFreshObservationRecordsGPUQueuesWhenTheDomainPolicyRequestsMoves(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node1"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "queued", Labels: map[string]string{constants.KueueQueueLabelKey: "lq"}},
		Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
		}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(node, pod).Build()
	d := &Dispatcher{Reader: reader, Now: func() time.Time { return testNow }}
	on := true
	for name, requests := range map[string]bool{"the policy requests moves": true, "the policy only reports": false} {
		cfg := config.Default()
		cfg.Policies.DomainDefragmentation.Enabled = &on
		cfg.Policies.DomainDefragmentation.Execute = &requests
		snap, err := d.freshObservation(context.Background(), cfg)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		want := ""
		if requests {
			want = "lq"
		}
		if got := snap.Nodes["node1"].OtherOccupants[0].KueueQueue; got != want {
			t.Errorf("%s: recorded queue = %q, want %q", name, got, want)
		}
	}
}

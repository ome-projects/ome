package observer

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
)

// The observer records the queue of GPU pods exactly when the domain
// policy is told to request moves, since a move needs quota then.
func TestRunOnceRecordsGPUQueuesWhenTheDomainPolicyRequestsMoves(t *testing.T) {
	for name, tc := range map[string]struct {
		config string
		want   string
	}{
		"the policy requests moves": {"schemaVersion: 1\nmode: execute\npolicies:\n  domainDefragmentation:\n    enabled: true\n    execute: true\n    topologyKey: example.com/rack\n    gangSizes: [4]\n", "lq"},
		"the policy only reports":   {"schemaVersion: 1\npolicies:\n  domainDefragmentation:\n    enabled: true\n    topologyKey: example.com/rack\n    gangSizes: [4]\n", ""},
	} {
		loop, _ := newTestLoop(t)
		if _, err := loop.Store.Update([]byte(tc.config)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "queued", Labels: map[string]string{constants.KueueQueueLabelKey: "lq"}},
			Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
			}}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if err := loop.Reader.(client.Client).Create(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
		if err := loop.RunOnce(context.Background()); err != nil {
			t.Fatalf("%s: RunOnce: %v", name, err)
		}
		got := "pod not found"
		for _, p := range loop.Latest().Nodes["node1"].OtherOccupants {
			if p.Name == "queued" {
				got = p.KueueQueue
			}
		}
		if got != tc.want {
			t.Errorf("%s: recorded queue = %q, want %q", name, got, tc.want)
		}
	}
}

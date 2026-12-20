package observer

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
)

// The observer records the queue of GPU pods when the domain policy is told
// to request moves, independent of the global mode.
func TestRunOnceRecordsGPUQueuesWhenTheDomainPolicyRequestsMoves(t *testing.T) {
	const policy = `schemaVersion: 1
mode: %s
policies:
  domainDefragmentation:
    enabled: true
    execute: %t
    topologyKey: example.com/rack
`
	for _, tc := range []struct {
		mode    string
		execute bool
		want    string
	}{
		{"execute", true, "lq"},
		{"execute", false, ""},
		{"recommend-only", true, "lq"},
		{"recommend-only", false, ""},
	} {
		t.Run(fmt.Sprintf("mode=%s/execute=%t", tc.mode, tc.execute), func(t *testing.T) {
			loop, _ := newTestLoop(t)
			raw := fmt.Sprintf(policy, tc.mode, tc.execute)
			if _, err := loop.Store.Update([]byte(raw)); err != nil {
				t.Fatal(err)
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
				t.Fatalf("RunOnce: %v", err)
			}
			var got string
			found := false
			for _, p := range loop.Latest().Nodes["node1"].OtherOccupants {
				if p.Name == "queued" {
					got, found = p.KueueQueue, true
				}
			}
			if !found {
				t.Fatal("queued pod missing from node1")
			}
			if got != tc.want {
				t.Errorf("recorded queue = %q, want %q", got, tc.want)
			}
		})
	}
}

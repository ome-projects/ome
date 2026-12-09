package isvcreplay_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestRemovalCountsEachServingInstanceOnce(t *testing.T) {
	a, b := removalSamplePod("a"), removalSamplePod("b")
	b.Labels[query.LabelInstanceIdx] = "1"
	two := removalSample(1, a, b)
	side := v1beta1.EngineComponent
	budget := map[v1beta1.ComponentType]memberBudget{side: {ceiling: 2, minimum: 2}}
	gone := a.DeepCopy()
	now := metav1.Now()
	gone.DeletionTimestamp = &now
	for _, tc := range []struct {
		name  string
		later []replay.TickView
		bad   bool
	}{
		{"before deletion", []replay.TickView{removalSample(1, a)}, true},
		{"names share an index", []replay.TickView{removalSample(1, a, a.DeepCopy())}, true},
		{"only the removed Instance is absent", []replay.TickView{two, removalSample(2, b)}, false},
		{"another Instance is absent", []replay.TickView{two, removalSample(2, a)}, true},
		{"after return", []replay.TickView{two, removalSample(2, b), removalSample(3, a, b), removalSample(4, a)}, true},
		{"one pod is terminating", []replay.TickView{removalSample(1, a, b, gone)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := removalBudget(tc.later, budget, side, 0, 1, 2)
			if (err != nil) != tc.bad {
				t.Fatalf("unexpected budget reading: %v", err)
			}
		})
	}
}

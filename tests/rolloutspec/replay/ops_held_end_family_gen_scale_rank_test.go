package replay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Engine 2 survives the scale with its running pod outside rotation.
var opsHeldEndsGenScaleRank = []opsHeldEnd{
	{"gen-scale-rank-three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-with-two-out-of-rotation-scaled-down-to-two", 2, map[int32]opsHeldRow{
		2: {phase: types.InstancePhaseReady, pods: 1, serving: 0},
	}},
	{"gen-scale-rank-three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-with-two-out-of-rotation-scaled-down-to-two", 2, map[int32]opsHeldRow{
		2: {phase: types.InstancePhaseReady, pods: 1, serving: 0},
	}},
}

func init() {
	opsHeldEnds = append(opsHeldEnds, opsHeldEndsGenScaleRank...)
}

func TestScaleDownKeepsBothOriginalEnginePods(t *testing.T) {
	for _, tc := range opsHeldEndsGenScaleRank {
		t.Run(tc.name, func(t *testing.T) {
			original := map[int32]*corev1.Pod{}
			observeWalk(t, tc.name, func(view replay.TickView) {
				for _, index := range []int32{1, 2} {
					pods := view.Pods[index]
					if len(pods) != 1 {
						t.Fatalf("tick %d: engine %d has %d pods, want 1", view.Tick, index, len(pods))
					}
					if view.Tick == 1 {
						original[index] = pods[0].DeepCopy()
					}
					checkScaleRankSurvivor(t, view, index, original[index], pods[0])
				}
			})
		})
	}
}

func checkScaleRankSurvivor(t *testing.T, view replay.TickView, index int32, first, pod *corev1.Pod) {
	t.Helper()
	if pod.UID == "" || pod.UID != first.UID || pod.DeletionTimestamp != nil {
		t.Errorf("tick %d: engine %d must keep its original pod %s, saw %s", view.Tick, index, first.UID, pod.UID)
	}
	if !query.RevisionFromPod(first).Same(query.RevisionFromPod(pod)) {
		t.Errorf("tick %d: engine %d must keep its original revision", view.Tick, index)
	}
	if index == 1 && (!podreadiness.ReadyAndServing(pod) || view.Routed[pod.Name] == "") {
		t.Errorf("tick %d: engine %d must keep serving through its Service", view.Tick, index)
	}
}

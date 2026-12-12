package isvcreplay_test

import (
	"fmt"
	"maps"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestGangPressureDeletesOnePod(t *testing.T) {
	for _, tc := range []struct {
		name    string
		index   int32
		role    string
		ordinal int
		width   int
	}{
		{"gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-forming", 0, "leader", 0, 2},
		{"gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-draining", 1, "worker", 0, 8},
		{"gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-forming", 0, "worker", 6, 8},
		{"gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-draining", 1, "worker", 0, 2},
		{"gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-draining", 1, "leader", 0, 4},
		{"gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-forming", 0, "leader", 0, 4},
		{"gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-forming", 0, "worker", 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := fmt.Sprintf("svc-a-engine-%d-%s-%d", tc.index, tc.role, tc.ordinal)
			var before map[string]types.UID
			observeWalk(t, tc.name, func(v replay.TickView) {
				switch v.Tick {
				case 4:
					before = gangPodUIDs(v, tc.index)
					if len(before) != tc.width || before[want] == "" {
						t.Fatalf("before deletion, gang %d has %d pods and %s has UID %q", tc.index, len(before), want, before[want])
					}
				case 5:
					// Gang 0 refills during its open update. Gang 1 waits for its own turn.
					checkDeletedGangPod(t, want, before, gangPodUIDs(v, tc.index), tc.index == 0)
				}
			})
		})
	}
}

func gangPodUIDs(v replay.TickView, index int32) map[string]types.UID {
	result := map[string]types.UID{}
	for _, p := range query.BucketPodsByInstanceIdx(v.Pods[v1beta1.EngineComponent])[index] {
		result[p.Name] = p.UID
	}
	return result
}

func checkDeletedGangPod(t *testing.T, name string, before, after map[string]types.UID, refilled bool) {
	t.Helper()
	if (after[name] != "") != refilled {
		t.Errorf("pod %s has successor UID %q, expected a refill: %t", name, after[name], refilled)
	}
	if before[name] == after[name] {
		t.Errorf("deleted pod %s still has UID %q", name, before[name])
	}
	delete(before, name)
	delete(after, name)
	if !maps.Equal(before, after) {
		t.Errorf("deleting %s changed another pod from %v to %v", name, before, after)
	}
}

func TestGangPressureWaitsForPlacement(t *testing.T) {
	for _, tc := range []struct {
		name  string
		width int
	}{
		{"gen-gang-scheduler-pressure-2-gangs-of-8-cordon-waits", 8},
		{"gen-gang-scheduler-pressure-3-gangs-of-2-cordon-waits", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observeWalk(t, tc.name, func(v replay.TickView) {
				if v.Tick < 4 || v.Tick > 6 {
					return
				}
				gang := query.BucketPodsByInstanceIdx(v.Pods[v1beta1.EngineComponent])[0]
				if len(gang) != tc.width {
					t.Fatalf("tick %d has %d pods in gang 0, want %d", v.Tick, len(gang), tc.width)
				}
				for _, pod := range gang {
					checkKeptPodPlacement(t, v.Tick, pod, v.Tick < 6)
					if v.Tick == 6 && pod.Status.PodIP == "" {
						t.Errorf("tick %d: scheduled pod %s has no address after reporting Ready", v.Tick, pod.Name)
					}
					if v.Tick < 6 && len(pod.Status.ContainerStatuses) > 0 {
						t.Errorf("tick %d: unbound pod %s already has container status", v.Tick, pod.Name)
					}
				}
			})
		})
	}
}

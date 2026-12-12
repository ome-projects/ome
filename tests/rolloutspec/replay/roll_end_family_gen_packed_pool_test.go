package replay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

var rollEndScenariosGenPackedPool = []string{
	"three-instances-recreate-packed-pool-broken-running-fixed-policy-none",
	"three-instances-in-place-packed-pool-broken-running-fixed-policy-none",
}

// The good revision reaches the engine after the original runner exits and its pod leaves rotation.
func TestPackedPoolPushFollowsARunnerExit(t *testing.T) {
	for _, name := range rollEndScenariosGenPackedPool {
		t.Run(name, func(t *testing.T) {
			var first *corev1.Pod
			var firstTarget string
			var exited, pushed bool
			observeWalk(t, name, func(v replay.TickView) {
				if first == nil {
					first = packedPoolOriginalPods(t, v)[2]
					if first == nil || !podreadiness.IsPodReady(first) || v.Routed[first.Name] == "" {
						t.Fatal("engine 2 must start with a Ready pod in rotation")
					}
					firstTarget = v.RollTarget
					return
				}
				if v.RollTarget != firstTarget {
					if !exited {
						t.Fatalf("tick %d: the version changed before the runner of %s exited", v.Tick, first.Name)
					}
					pushed = true
					return
				}
				exited = exited || packedPoolSawRunnerExit(v, first)
			})
			if !pushed {
				t.Fatal("the engine never received the changed revision")
			}
		})
	}
}

func packedPoolSawRunnerExit(v replay.TickView, original *corev1.Pod) bool {
	for _, p := range v.Pods[2] {
		if p.UID == original.UID && v.Routed[p.Name] == "" && packedPoolRunnerExited(p) {
			return true
		}
	}
	return false
}

func packedPoolRunnerExited(p *corev1.Pod) bool {
	if len(p.Spec.Containers) == 0 {
		return false
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == p.Spec.Containers[0].Name && c.RestartCount > 0 && c.LastTerminationState.Terminated != nil {
			return true
		}
	}
	return false
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenPackedPool...)
	for _, name := range rollEndScenariosGenPackedPool {
		rollBudgetScenarios = append(rollBudgetScenarios, rollBudget{name, 3, 2})
		crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReading{
			scenario: name, forbids: []string{"RestartTriggered"},
		})
	}
}

// Each engine starts alone on a full node. A replacement can fit only after its original pod leaves.
func TestPackedPoolPodsUseTheirOriginalPlaces(t *testing.T) {
	scenarios := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		scenarios[tc.name] = tc.scenario
	}
	for _, walk := range rollEndScenariosGenPackedPool {
		t.Run(walk, func(t *testing.T) {
			scenario := scenarios[walk]
			if scenario == nil {
				t.Fatalf("missing walk %s", walk)
			}
			inPlace := scenario.Initial.Spec.Strategy == string(types.UpdateStrategyInPlaceIfPossible)
			var original map[int32]*corev1.Pod
			var last replay.TickView
			observeWalk(t, walk, func(v replay.TickView) {
				if original == nil {
					original = packedPoolOriginalPods(t, v)
				}
				checkPackedPoolPods(t, v, original, inPlace)
				last = v
			})
			for index, first := range original {
				pods := last.Pods[index]
				if len(pods) != 1 || pods[0].Spec.NodeName != first.Spec.NodeName {
					t.Fatalf("engine %d must finish on %s", index, first.Spec.NodeName)
				}
				if same := pods[0].UID == first.UID; same != inPlace {
					t.Errorf("engine %d started with UID %s and ended with %s under %s", index, first.UID, pods[0].UID, scenario.Initial.Spec.Strategy)
				}
			}
		})
	}
}

func packedPoolOriginalPods(t *testing.T, v replay.TickView) map[int32]*corev1.Pod {
	t.Helper()
	if len(v.Pods) != 3 {
		t.Fatalf("expected 3 engines, found %d", len(v.Pods))
	}
	original := map[int32]*corev1.Pod{}
	occupied := map[string]bool{}
	for index, pods := range v.Pods {
		if len(pods) != 1 {
			t.Fatalf("engine %d started with %d pods", index, len(pods))
		}
		p := pods[0]
		if p.UID == "" || p.Spec.NodeName == "" || occupied[p.Spec.NodeName] || p.Labels[query.LabelRevisionHash] == "" {
			t.Fatalf("engine %d needs a versioned pod with its own node and UID", index)
		}
		occupied[p.Spec.NodeName] = true
		original[index] = p.DeepCopy()
	}
	return original
}

func checkPackedPoolPods(t *testing.T, v replay.TickView, original map[int32]*corev1.Pod, inPlace bool) {
	t.Helper()
	for index, pods := range v.Pods {
		first := original[index]
		if first == nil || len(pods) > 1 {
			t.Fatalf("tick %d: engine %d has no spare place for %d pods", v.Tick, index, len(pods))
		}
		for _, pod := range pods {
			if node := pod.Spec.NodeName; node != "" && node != first.Spec.NodeName {
				t.Errorf("tick %d: engine %d bound to %s, its free place was on %s", v.Tick, index, node, first.Spec.NodeName)
			}
			if inPlace && pod.UID != first.UID {
				t.Errorf("tick %d: engine %d changed pod UID during an in-place update", v.Tick, index)
			}
		}
	}
	for _, write := range v.PodWrites {
		if write.Verb != "create" {
			continue
		}
		index, ok := query.InstanceIdxFromLabels(write.Pod)
		first := original[index]
		if !ok || first == nil || write.Pod.Labels[query.LabelRevisionHash] == first.Labels[query.LabelRevisionHash] {
			t.Errorf("tick %d: pod %s was created without a new revision for its engine", v.Tick, write.Pod.Name)
		}
	}
}

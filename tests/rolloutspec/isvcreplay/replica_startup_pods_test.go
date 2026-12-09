package isvcreplay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestOperationPodsStartOnANode(t *testing.T) {
	for _, name := range []string{"operation-starts", "pairing-hold", "sibling-failures"} {
		t.Run(name, func(t *testing.T) {
			sc := operationScenario(t, name)
			for _, v := range operationViews(t, sc) {
				for component, pods := range v.Pods {
					node := sc.Initial.Replicas[string(component)].NodeName
					for _, pod := range pods {
						if node == "" || pod.Spec.NodeName != node || podCondition(pod, corev1.PodScheduled) != corev1.ConditionTrue {
							t.Fatalf("tick %d pod %s should be scheduled on %q, got %q", v.Tick, pod.Name, node, pod.Spec.NodeName)
						}
					}
				}
			}
		})
	}
}

func TestWarmupKeepsTheOriginalInstancesAvailable(t *testing.T) {
	views := operationViews(t, operationScenario(t, "operation-starts"))
	for _, v := range views[3:6] {
		for c, ir := range v.Replicas {
			s := ir.Status
			if s.ReadyReplicas != s.Replicas || s.AvailableReplicas != s.Replicas || s.ServingReplicas != s.Replicas {
				t.Errorf("tick %d %s with its original pods has ready %d, available %d and serving %d of %d", v.Tick, c, s.ReadyReplicas, s.AvailableReplicas, s.ServingReplicas, s.Replicas)
			}
		}
	}
}

func TestRunnerReadyPreservesAnOpenServingGate(t *testing.T) {
	sc := operationScenario(t, "operation-starts")
	v := sc.Timeline[8].Events[2]
	v.Args.ContainersOnly = true
	sc.Timeline[9].Events = append(sc.Timeline[9].Events, v)
	views := operationViews(t, sc)
	last := views[len(views)-1]
	ref := memberInstance{v1beta1.EngineComponent, 0}
	target := last.Replicas[ref.component].Status.UpdateRevision
	if !servingPod(startupPod(t, last, ref, target)) {
		t.Fatalf("tick %d stopped routing to an engine whose runner stayed ready", last.Tick)
	}
}

func TestRecreateWalksCountReadyPodsOnNodes(t *testing.T) {
	for _, name := range []string{
		"prefill-decode-two-two-recreate-fault-takes-an-old-pod-with-no-order-then-rebuilt",
		"prefill-decode-two-two-recreate-ordered-loss-with-no-replacement",
		"sixteen-prefill-eight-decode-recreate-after-a-pause",
	} {
		t.Run(name, func(t *testing.T) {
			observeWalk(t, name, func(view replay.TickView) {
				for _, pods := range view.Pods {
					for _, pod := range pods {
						checkReadyPodHasNode(t, view.Tick, pod)
					}
				}
			})
		})
	}
}

func checkReadyPodHasNode(t *testing.T, tick int, pod *corev1.Pod) {
	t.Helper()
	if podCondition(pod, corev1.PodReady) != corev1.ConditionTrue {
		return
	}
	if pod.Spec.NodeName == "" || podCondition(pod, corev1.PodScheduled) != corev1.ConditionTrue {
		t.Fatalf("tick %d: pod %s became Ready before the scheduler placed it on a node", tick, pod.Name)
	}
}

func podCondition(pod *corev1.Pod, kind corev1.PodConditionType) corev1.ConditionStatus {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == kind {
			return cond.Status
		}
	}
	return corev1.ConditionUnknown
}

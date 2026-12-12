package replay_test

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestPdBatchPodReportsFollowControllerWrites(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		var component workloadtypes.ComponentType
		switch {
		case strings.HasPrefix(tc.name, "gen-pd-batch-prefill-"):
			component = workloadtypes.ComponentEngine
		case strings.HasPrefix(tc.name, "gen-pd-batch-decode-"):
			component = workloadtypes.ComponentDecoder
		default:
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			observe := func(v replay.TickView) {
				if v.Tick == 1 {
					checkBatchStartingPods(t, v, tc.scenario.Initial.Spec.Replicas)
				}
				if v.Tick < len(tc.scenario.Timeline) {
					checkBatchPodReports(t, v, tc.scenario.Timeline[v.Tick], component)
				}
			}
			if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func checkBatchStartingPods(t *testing.T, view replay.TickView, replicas int32) {
	t.Helper()
	for index := range replicas {
		pods := view.Pods[index]
		if len(pods) != 1 {
			t.Fatalf("Instance %d starts with %d pods, expected one", index, len(pods))
		}
		pod := pods[0]
		if pod.Spec.NodeName == "" || !conditionTrue(pod, corev1.PodReady) || view.Routed[pod.Name] == "" {
			t.Errorf("Instance %d must start with a Ready pod on a node in its version's Service", index)
		}
	}
}

// Each Instance in these drain-first walks has one pod. A report refers to
// the pod the controller left at that index on its preceding pass.
func checkBatchPodReports(t *testing.T, view replay.TickView, next replay.Tick, component workloadtypes.ComponentType) {
	t.Helper()
	for _, event := range next.Events {
		if event.Args.Pod == nil {
			continue
		}
		index := event.Args.Pod.Index
		pods := view.Pods[index]
		if len(pods) != 1 {
			t.Fatalf("tick %d: %s needs one pod at index %d, found %d", next.Tick, event.Key(), index, len(pods))
		}
		pod := pods[0]
		if got := pod.Labels[constants.OMEComponentLabel]; got != string(component) {
			t.Fatalf("tick %d: %s expects a %s pod at index %d, found %q", next.Tick, event.Key(), component, index, got)
		}
		if !batchPodCanReport(pod, event) {
			t.Errorf("tick %d: %s for %s has node %q, containersReady=%t, ready=%t, serving=%t, deleting=%t",
				next.Tick, event.Key(), pod.Name, pod.Spec.NodeName, conditionTrue(pod, corev1.ContainersReady),
				conditionTrue(pod, corev1.PodReady), conditionTrue(pod, query.ServingConditionType), pod.DeletionTimestamp != nil)
		}
	}
}

func batchPodCanReport(pod *corev1.Pod, event replay.TimelineEvent) bool {
	switch event.ID {
	case "pod.containersReady":
		return pod.Spec.NodeName != ""
	case "pod.ready":
		return pod.Spec.NodeName != "" && conditionTrue(pod, corev1.ContainersReady) && conditionTrue(pod, query.ServingConditionType)
	case "endpoint.rotationIn":
		return conditionTrue(pod, corev1.PodReady) && conditionTrue(pod, query.ServingConditionType)
	case "endpoint.rotationOut":
		// A version's Service publishes its first endpoint list before any
		// pod serves it. The drain waits for that list, so a walk can
		// stage it for a replacement that never served.
		if event.Args.PublishEmptySlice && !conditionTrue(pod, query.ServingConditionType) {
			return true
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == query.ServingConditionType {
				return condition.Status == corev1.ConditionFalse
			}
		}
		return false
	case "pod.deleted":
		return pod.DeletionTimestamp != nil
	}
	return true
}

// The gen-reference-shape family's rows of the table, written from the walks' facts.

package replay_test

import (
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// The walks of one engine side at reference size: every one plays to the
// end its header states, read by the roll end probe.
var rollEndScenariosGenReferenceShape = []string{
	"gen-reference-shape-twenty-four-recreate-ten-percent-annotation-push",
	"gen-reference-shape-twenty-four-in-place-ten-percent-annotation-push",
	"gen-reference-shape-twenty-four-in-place-to-surge-at-first-new-pod",
	"gen-reference-shape-four-gangs-recreate-one-annotation-push",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenReferenceShape...)
}

func TestReferenceShapePodsHaveNodesBeforeReadiness(t *testing.T) {
	for _, name := range rollEndScenariosGenReferenceShape {
		t.Run(name, func(t *testing.T) {
			observeWalk(t, name, func(view replay.TickView) {
				for _, pods := range view.Pods {
					for _, pod := range pods {
						if podreadiness.IsPodReady(pod) && pod.Spec.NodeName == "" {
							t.Errorf("tick %d: Ready pod %s has no node", view.Tick, pod.Name)
						}
					}
				}
			})
		})
	}
}

// The kubelet can report a pod Ready and its endpoint can return after OME opens its serving gate.
func TestReferenceShapePodsWaitForServing(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollEndScenariosGenReferenceShape, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			observeWalk(t, tc.name, func(view replay.TickView) {
				checkReferenceShapeVersionWrites(t, view)
				if view.Tick < len(tc.scenario.Timeline) {
					checkNextServingReports(t, view, tc.scenario.Timeline[view.Tick])
				}
			})
		})
	}
}

func checkReferenceShapeVersionWrites(t *testing.T, view replay.TickView) {
	t.Helper()
	for _, write := range view.PodWrites {
		pod := write.Pod
		if write.PreviousRevision != "" && write.PreviousRevision != pod.Labels[query.LabelRevisionHash] && podreadiness.IsPodReady(pod) {
			t.Errorf("tick %d changes the version of %s while the drained pod still reports Ready", view.Tick, pod.Name)
		}
	}
}

func checkNextServingReports(t *testing.T, view replay.TickView, next replay.Tick) {
	t.Helper()
	opts := replay.DefaultOptions()
	reportedReady := make(map[string]bool)
	for _, event := range next.Events {
		switch event.ID {
		case "pod.containersReady", "pod.ready", "endpoint.rotationIn", "endpoint.rotationOut":
		default:
			continue
		}
		ref := event.Args.Pod
		name := query.PodName(opts.OwnerName, opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
		if event.ID == "endpoint.rotationIn" && reportedReady[name] {
			continue
		}
		pod := query.IndexPodsByName(view.Pods[ref.Index])[name]
		if pod == nil || !batchPodCanReport(pod, event) {
			t.Errorf("tick %d reports %s for %s before its pod conditions permit it", next.Tick, event.ID, name)
			continue
		}
		if event.ID == "pod.ready" {
			reportedReady[name] = true
		}
	}
}

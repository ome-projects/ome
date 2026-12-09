package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const runtimeArgumentsWalk = "prefill-decode-three-three-rolling-group-runtime-args-edit-rolls-both-sides"

// A refused write leaves each settled instance on its running revision.
var settledEndScenariosGenRuntimeEdits = []string{
	"gen-runtime-edits-four-engines-in-place-stand-still-after-a-refused-edit",
	"gen-runtime-edits-four-engines-recreate-stand-still-after-a-refused-edit",
	"gen-runtime-edits-four-engines-surge-stand-still-after-a-refused-edit",
	"gen-runtime-edits-three-three-ratio-recreate-stand-still-after-a-refused-edit",
	"gen-runtime-edits-three-three-rolling-recreate-stand-still-after-a-refused-edit",
	"gen-runtime-edits-three-three-rolling-surge-stand-still-after-a-refused-edit",
	"gen-runtime-edits-three-three-sequential-in-place-stand-still-after-a-refused-edit",
	"gen-runtime-edits-three-three-sequential-recreate-stand-still-after-a-refused-edit",
	"gen-runtime-edits-two-gangs-in-place-stand-still-after-a-refused-edit",
	"gen-runtime-edits-two-gangs-recreate-stand-still-after-a-refused-edit",
	"gen-runtime-edits-two-gangs-surge-stand-still-after-a-refused-edit",
}

// Each side keeps two instances serving while it replaces one of its three pods.
func init() {
	settledEndScenarios = append(settledEndScenarios, runtimeArgumentsWalk)
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenRuntimeEdits...)
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudget{
		runtimeArgumentsWalk, map[v1beta1.ComponentType]memberBudget{
			v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2},
		},
	})
}

func TestPodsServingAfterARefusedEditHaveAddresses(t *testing.T) {
	for _, walk := range settledEndScenariosGenRuntimeEdits {
		t.Run(walk, func(t *testing.T) {
			observeWalk(t, walk, func(view replay.TickView) {
				listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
				for _, pods := range view.Pods {
					for _, pod := range pods {
						if pod.Spec.NodeName == "" || pod.Status.PodIP == "" {
							t.Errorf("tick %d: pod %s needs a node and an address to serve", view.Tick, pod.Name)
						}
						if query.RoutedRunner(pod) && !listed.Has(pod.UID) {
							t.Errorf("tick %d: pod %s has no Ready endpoint for its revision", view.Tick, pod.Name)
						}
					}
				}
			})
		})
	}
}

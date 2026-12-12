package replay_test

import (
	"context"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

var rollEndScenariosGenRatioLockstep = []string{
	"gen-ratio-lockstep-four-instances-in-place-annotation-push",
	"gen-ratio-lockstep-eight-instances-in-place-annotation-push",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenRatioLockstep...)
}

// Kubernetes can remove a pod's endpoint after OME takes that pod out of rotation.
func TestNoWalkRemovesAnAnnotationEndpointBeforeItsDrain(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollEndScenariosGenRatioLockstep, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			removed := map[int32]bool{}
			observe := func(view replay.TickView) {
				if view.Tick < len(tc.scenario.Timeline) {
					checkNextEndpointRemoval(t, tc.scenario.Timeline[view.Tick], view, removed)
				}
			}
			if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			if len(removed) != len(tc.scenario.Initial.Rows) {
				t.Errorf("%d Instances left rotation, want %d", len(removed), len(tc.scenario.Initial.Rows))
			}
		})
	}
}

func checkNextEndpointRemoval(t *testing.T, next replay.Tick, view replay.TickView, removed map[int32]bool) {
	t.Helper()
	for _, event := range next.Events {
		if event.ID != "endpoint.rotationOut" {
			continue
		}
		index := event.Args.Pod.Index
		pods := view.Pods[index]
		if removed[index] || len(pods) != 1 || !podreadiness.HeldNotServing(pods[0]) {
			t.Errorf("tick %d removes the endpoint of Instance %d without its preceding drain", next.Tick, index)
		}
		removed[index] = true
	}
}

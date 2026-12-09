package replay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestFailedGangReplacementKeepsItsHealthyPeersUntilRelease(t *testing.T) {
	const walk = "failed-gang-before-the-push-surges-while-the-gate-holds-every-start"
	observeWalk(t, walk, func(view replay.TickView) {
		var required []int32
		switch {
		case view.Tick == 1:
			required = []int32{0, 1, 2}
		case view.Tick < 13:
			required = []int32{1, 2}
		case view.Tick < 20:
			required = []int32{1, 2, 3}
		case view.Tick == 20:
			// Both new leaders are Ready. Their endpoints arrive on the next tick.
			required = []int32{3}
		default:
			required = []int32{0, 3, 4}
		}
		for _, index := range required {
			present := false
			for _, pod := range view.Pods[index] {
				if query.RoutedRunner(pod) && podServes(pod) && view.Routed[pod.Name] != "" {
					present = true
					break
				}
			}
			if !present {
				t.Errorf("tick %d has no serving leader in the endpoints for gang %d", view.Tick, index)
			}
		}
	})
}

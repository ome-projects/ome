package isvcreplay_test

import (
	"maps"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestBatchOrderReadsPublishedRouterHold(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-two-surging-routers-slow-decode"
	for _, tc := range []struct {
		name     string
		protocol bool
		gate     v1beta1.RolloutHoldGate
		reason   string
		want     bool
	}{
		{"batch", false, v1beta1.RolloutHoldGateRatio, "router batch 2 waits for engine batch 1", true},
		{"protocol edit", true, v1beta1.RolloutHoldGateRatio, "router batch 2 waits for engine batch 1", true},
		{"another gate", false, v1beta1.RolloutHoldGateBudget, "batch budget exhausted", false},
		{"another reason", false, v1beta1.RolloutHoldGateRatio, "waiting for serving capacity", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := batchOrderReplay(t, walk, func(w *batchOrderWatch) {
				w.protocol = tc.protocol
			}, func(view replay.TickView) replay.TickView {
				if view.Tick == 5 || view.Tick == 6 {
					view.Replicas = maps.Clone(view.Replicas)
					router := view.Replicas[v1beta1.RouterComponent].DeepCopy()
					router.Status.RolloutHold = &v1beta1.RolloutHold{
						Gate: tc.gate, Reason: tc.reason, Target: router.Status.UpdateRevision,
					}
					view.Replicas[v1beta1.RouterComponent] = router
				}
				return view
			})
			var ticks []int
			for _, f := range w.findings {
				if f.class == batchOrderOutsideHeld {
					ticks = append(ticks, f.tick)
				}
			}
			var want []int
			if tc.want {
				want = []int{5, 6}
			}
			if !slices.Equal(ticks, want) {
				t.Errorf("the independent router published %q on ticks 5 and 6, found it on %v, want %v", tc.reason, ticks, want)
			}
		})
	}
}

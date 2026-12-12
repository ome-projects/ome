package isvcreplay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// With no push, recovering either side must keep the serving version inside the group's tolerance.
func TestGenNodeFaultsIdleServingRatio(t *testing.T) {
	scenarios := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		scenarios[tc.name] = tc.scenario
	}
	for _, name := range []string{
		"gen-node-faults-fifteen-at-rest-decoder-first",
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-decoder-ready",
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-engine-ready",
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-ready-together",
		"gen-node-faults-fifteen-at-rest-decoder-only",
		"gen-node-faults-fifteen-at-rest-engine-first",
		"gen-node-faults-fifteen-at-rest-engine-loss-first-decoder-ready",
		"gen-node-faults-fifteen-at-rest-engine-loss-first-engine-ready",
		"gen-node-faults-fifteen-at-rest-engine-loss-first-ready-together",
		"gen-node-faults-fifteen-at-rest-together",
	} {
		t.Run(name, func(t *testing.T) {
			scenario := scenarios[name]
			if scenario == nil {
				t.Fatal("missing walk", name)
			}
			ratio := &nodeFaultReader{t: t, watch: newRatioWatch(scenario)}
			observe := func(view replay.TickView) { genNodeFaultsReadIdle(t, view, ratio) }
			if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			if ratio.band != len(scenario.Timeline) {
				t.Errorf("read the settled ratio on %d of %d ticks", ratio.band, len(scenario.Timeline))
			}
		})
	}
}

func genNodeFaultsReadIdle(t *testing.T, view replay.TickView, ratio *nodeFaultReader) {
	t.Helper()
	if _, reset := view.Service.Annotations[constants.ResetInstancesAnnotationKey]; reset {
		t.Errorf("tick %d: the idle service requested an Instance reset", view.Tick)
	}
	if view.Run.Opened {
		t.Errorf("tick %d: the idle service opened a rollout", view.Tick)
	}
	if reading, ok := ratio.watch.read(view); ok {
		ratio.readRatio(view.Tick, reading)
	}
}

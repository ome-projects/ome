package isvcreplay_test

import (
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// referenceShapeWalkRules are the operator's prefill/decode settings the
// reference walks run under: the ratio rule on at 20, the tolerance the
// reference groups name, and the decoder named as the side that moves
// first inside every batch.
var referenceShapeWalkRules = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(20)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// referenceShapeWalkScenarios are the whole-service timelines of the reference
// prefill/decode shapes under those settings, each staged as the walk the
// gate model produces: the decoder's half of every batch first, the
// prefill's once it serves. Each side's own budget is declared on its
// replica copy as the reference services declare it.
var referenceShapeWalkScenarios = []probedWalk{
	{
		name: "prefill-decode-recreate-eight-two-keep-ratio-decoder-first",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategyRecreatePod, declared: true, defaults: referenceShapeWalkRules,
			budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
			start:   "recreate-start", already: "pods-already-out",
		},
	},
	{
		name: "prefill-decode-recreate-six-two-keep-ratio-decoder-first",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategyRecreatePod, declared: true, defaults: referenceShapeWalkRules,
			budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
			start:   "recreate-start", already: "pods-already-out",
		},
	},
	{
		name: "prefill-decode-recreate-twenty-four-eight-keep-ratio-decoder-first",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategyRecreatePod, declared: true, defaults: referenceShapeWalkRules,
			budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1},
			start:   "recreate-start", already: "pods-already-out",
		},
	},
	{
		name: "prefill-decode-surge-thirty-ten-keep-ratio-decoder-first",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategySurgeThenDrain, declared: true, defaults: referenceShapeWalkRules,
			budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1},
			start:   "surge-start", already: "surges-already-open",
		},
	},
	{
		name: "prefill-decode-bluegreen-recreate-eight-eight-keep-ratio-decoder-first",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategyRecreatePod, declared: true, defaults: referenceShapeWalkRules,
			budgets: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2},
			start:   "recreate-start", already: "pods-already-out",
		},
	},
}

// TestPrefillDecodeReferenceShapeWalkGateProbe replays each reference walk
// with the observer on, records what the production update gate answers
// each side's next start after every pass, holds the record to
// golden/<scenario>.gates, and holds the gate to the staged walk: every
// start a tick stages was admitted on the pass before it, and a side the
// scenario leaves still while it has Instances left and nothing open was
// held, so the scenario drives every start the gate admits and no other.
func TestPrefillDecodeReferenceShapeWalkGateProbe(t *testing.T) {
	probeWalks(t, referenceShapeWalkScenarios, func(t *testing.T, tc loaded, ticks []probeTick) {
		assertStagedWalk(t, tc.scenario, ticks)
	})
}

// stagedStarts counts the starts a tick stages per side: one per
// member.surgePodCreated event.
func stagedStarts(sc *replay.Scenario, tick int) map[v1beta1.ComponentType]int32 {
	out := map[v1beta1.ComponentType]int32{}
	for _, tk := range sc.Timeline {
		if tk.Tick != tick {
			continue
		}
		for _, ev := range tk.Events {
			if ev.ID == "member.surgePodCreated" {
				out[v1beta1.ComponentType(ev.Args.Component)]++
			}
		}
	}
	return out
}

// assertStagedWalk holds the gate record to the staged walk. On every tick
// with the run recorded, for each side: every start the next tick stages was
// admitted with that many starts already taken this pass, and a side the
// next tick leaves still, with Instances left and no attempt open, was
// held. A tick after the last start is skipped once both sides are done.
func assertStagedWalk(t *testing.T, sc *replay.Scenario, ticks []probeTick) {
	t.Helper()
	admitted, held := 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		next := stagedStarts(sc, pt.tick+1)
		for _, c := range []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent} {
			if pt.started[c] >= pt.desired[c] {
				continue
			}
			n := next[c]
			for k := int32(0); k < n; k++ {
				a, ok := pt.answer(c, k)
				if !ok {
					t.Fatalf("tick %d: the %s side was not asked with %d already taken", pt.tick, c, k)
				}
				if !a.allowed {
					t.Errorf("tick %d: the next tick stages a start of %s (%d already taken) that the gate held under %s: %s", pt.tick, c, k, a.gate, a.reason)
				}
				admitted++
			}
			if n == 0 && pt.open(c) == 0 {
				a, ok := pt.answer(c, 0)
				if !ok {
					t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
				}
				if a.allowed {
					t.Errorf("tick %d: the gate admits a start of %s that the scenario does not stage; the walk is short of what the engine does", pt.tick, c)
				}
				held++
			}
		}
	}
	if admitted == 0 || held == 0 {
		t.Fatalf("the scenario drives no admitted start or no hold (admitted %d, held %d)", admitted, held)
	}
}

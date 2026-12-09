package isvcreplay_test

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// prefillDecodeCanaryStepsScenario is the whole-service 30:10 canary the
// gate probe reads: a 10 percent step staged, promoted to the final step,
// and rolled back there.
const prefillDecodeCanaryStepsScenario = "prefill-decode-canary-steps-move-the-decoder-first"

// canaryUnitShape is the 30:10 shape under RecreatePod at 10 percent on
// each side, 3 engines and 1 decoder a step, at the configured default
// tolerance of 5: the ratio rule on and the decoder named as the side that
// moves first inside every batch.
var canaryUnitShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
	defaults: coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	},
}

// TestPrefillDecodeCanaryGateProbe replays the 30:10 canary with the
// observer on, records what the production update gate answers each side's
// next start on every tick, holds the record to golden/<scenario>.gates,
// and holds the answers to the batch step with assertCanaryUnitWalk: a
// canary unit's two sides are batched inside a step and inside a revert, the
// decoder first.
func TestPrefillDecodeCanaryGateProbe(t *testing.T) {
	tc := scenarioNamed(t, prefillDecodeCanaryStepsScenario)
	assertCanaryUnitWalk(t, tc.name, recordGateProbe(t, tc, canaryUnitShape))
}

// assertCanaryUnitWalk holds the record to the batch step on a canary unit.
// At the first step (27 engines and 9 decoders held) the engines' start
// waits for the decoder's new Instance under the Ratio gate, is admitted
// once that Instance serves, and nothing more opens once the three engines
// of the batch have started. At the final step (one Instance held per side)
// the engines' second batch waits for the decoder's second. Under the
// rollback the revert is paced the same way: the engines' last batch waits
// for the decoder's last Instance to come back. Every picture must be seen.
// A tick on which a replica's status trails the spec it holds is left out:
// the gate reads such a side as not yet observed, and the record shows that
// pass as it is.
func assertCanaryUnitWalk(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	seen := map[string]int{}
	expect := func(pt probeTick, picture string, c v1beta1.ComponentType, held bool, wait string) {
		t.Helper()
		seen[picture]++
		answer, ok := pt.answer(c, 0)
		if !ok {
			t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
		}
		if answer.allowed == held {
			t.Errorf("tick %d (%s): %s allowed=%v gate=%s reason=%q; wanted held=%v", pt.tick, picture, c, answer.allowed, answer.gate, answer.reason, held)
			return
		}
		if held && (answer.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(answer.reason, wait)) {
			t.Errorf("tick %d (%s): %s held under gate %s with %q; wanted the Ratio gate with %q", pt.tick, picture, c, answer.gate, answer.reason, wait)
		}
	}
	for _, pt := range ticks {
		// A replica whose status trails its spec reads as not yet observed
		// to the other side for that pass; the pictures are read once both
		// statuses have caught up.
		if !pt.planRecorded || !pt.fresh[eng] || !pt.fresh[dec] {
			continue
		}
		reverting := pt.rollbackTo[eng] != ""
		switch {
		case reverting && pt.partition[eng] == 0 && pt.promoted[eng] == 3 && pt.promoted[dec] == 1:
			expect(pt, "revert", dec, false, "")
			expect(pt, "revert", eng, true, "engine batch 10 waits for decoder batch 10 to serve first (9 of 10 serving)")
		case pt.partition[eng] == 27 && pt.started[dec] == 0:
			expect(pt, "first step, nothing started", dec, false, "")
			expect(pt, "first step, nothing started", eng, true, "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving, 1 of 10 movable)")
		case pt.partition[eng] == 27 && pt.promoted[dec] == 1 && pt.started[eng] == 0:
			expect(pt, "first step, the decoder serves", eng, false, "")
		case pt.partition[eng] == 27 && pt.started[eng] == 3 && pt.promoted[eng] < 3:
			expect(pt, "first step, the engines' batch open", eng, true, "engine batch 2 waits for engine batch 1 to serve (0 of 3 serving, 3 of 30 movable)")
			expect(pt, "first step, the engines' batch open", dec, true, "decoder batch 2 waits for engine batch 1 to serve (0 of 3 serving, 3 of 30 movable)")
		case pt.partition[eng] == 1 && pt.promoted[eng] == 3 && pt.promoted[dec] == 1:
			expect(pt, "final step, nothing more started", dec, false, "")
			expect(pt, "final step, nothing more started", eng, true, "engine batch 2 waits for decoder batch 2 to serve first (1 of 2 serving, 9 of 10 movable)")
		}
	}
	for _, picture := range []string{"first step, nothing started", "first step, the decoder serves", "first step, the engines' batch open", "final step, nothing more started", "revert"} {
		if seen[picture] == 0 {
			t.Errorf("%s: the scenario no longer drives the picture %q", name, picture)
		}
	}
}

package isvcreplay_test

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The 6:2 surge timelines in which the last old decode pod is lost after
// the first new decoder serves and the Instance is rebuilt onto version 2
// at once, so the five old prefill have no old decode left: one with no
// ratio tolerance configured, one at the chart's tolerance of 5. Both run
// with keepRatio on and the decoder named as the first side; in the first
// keepRatio has no tolerance to plan to.

// partnerlessRules are the prefill/decode settings both scenarios run with.
var partnerlessRules = coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent}

// prefillDecodePartnerlessScenarios are the two timelines, each with the
// operator settings the gate runs with and whether the batch pacing stands
// after the loss.
var prefillDecodePartnerlessScenarios = []struct {
	name     string
	defaults coordination.GroupDefaults
	paced    bool
}{
	{
		name:     "prefill-decode-surge-six-two-no-tolerance-old-prefill-roll-at-their-budget",
		defaults: coordination.GroupDefaults{PrefillDecode: partnerlessRules},
	},
	{
		name:     "prefill-decode-surge-six-two-tolerance-five-old-prefill-keep-the-batch-pacing",
		defaults: coordination.GroupDefaults{RatioTolerancePercent: ptr.To(int32(5)), PrefillDecode: partnerlessRules},
		paced:    true,
	},
}

// sixTwoSurgeShape is 6 prefill beside 2 decode, both surging one at a time
// (10 percent of each side's count), the budgets declared on each replica
// copy, under the given operator settings.
func sixTwoSurgeShape(defaults coordination.GroupDefaults) probeShape {
	return probeShape{
		strategy: workloadtypes.UpdateStrategySurgeThenDrain,
		budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
		declared: true,
		start:    "surge-start",
		already:  "surges-already-open",
		defaults: defaults,
	}
}

// TestPrefillDecodePartnerlessSideGateProbe replays both scenarios with the
// observer on, holds each gate record to golden/<scenario>.gates, and holds
// the prefill side's answers after the loss to the rule with
// assertPartnerlessPrefill.
func TestPrefillDecodePartnerlessSideGateProbe(t *testing.T) {
	for _, sc := range prefillDecodePartnerlessScenarios {
		paced := sc.paced
		shape := sixTwoSurgeShape(sc.defaults)
		probeGateScenarios(t, []string{sc.name}, shape, func(t *testing.T, name string, ticks []probeTick) {
			assertPartnerlessPrefill(t, name, ticks, paced, shape.budgets[v1beta1.EngineComponent])
		})
	}
}

// assertPartnerlessPrefill reads every tick that shows both decoders on
// version 2 with prefill still to start. The prefill side's next start,
// asked with no surge of the wake-up open, is admitted whenever no prefill
// replacement is in flight; asked beside one, it is held by the batch step
// naming the prefill's own previous batch when the pacing stands, and by
// the surge budget, with no batch named, when the side is released; a
// released side is never answered with a batch at all, on any of the
// in-flight counts the record asks with, none up to its budget. The roll
// ends with every Instance on version 2.
func assertPartnerlessPrefill(t *testing.T, name string, ticks []probeTick, paced bool, budget int32) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	admitted, held := 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.promoted[dec] < 2 || pt.started[eng] >= 6 {
			continue
		}
		next, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		switch {
		case pt.open(eng) == 0:
			admitted++
			if !next.allowed {
				t.Errorf("tick %d: with no prefill replacement in flight the side's next start must be admitted; got gate=%s reason=%q", pt.tick, next.gate, next.reason)
			}
		case paced:
			held++
			if next.allowed || next.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(next.reason, "waits for engine batch") {
				t.Errorf("tick %d: beside an open prefill replacement the next start must wait for the prefill's own batch under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, next.allowed, next.gate, next.reason)
			}
		default:
			held++
			if next.allowed || next.gate != v1beta1.RolloutHoldGateBudget || strings.Contains(next.reason, "batch") {
				t.Errorf("tick %d: beside an open prefill replacement the next start must be the surge budget's to hold, with no batch named; got allowed=%v gate=%s reason=%q", pt.tick, next.allowed, next.gate, next.reason)
			}
		}
		if paced {
			continue
		}
		for inFlight := int32(0); inFlight <= budget; inFlight++ {
			if v, ok := pt.answer(eng, inFlight); ok && strings.Contains(v.reason, "batch") {
				t.Errorf("tick %d: the released prefill side is answered by the batch step: %q", pt.tick, v.reason)
			}
		}
	}
	if admitted == 0 || held == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (admitted %d, held %d)", name, admitted, held)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 6 || last.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 6 and decode %d of 2", name, last.promoted[eng], last.promoted[dec])
	}
}

package isvcreplay_test

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// prefillDecodeRatioToleranceScenarios are the timelines of a ratio group scaled
// to a shape no single step of one side keeps inside the tolerance: eight
// prefill pods patched in place beside a decode side scaled from four to
// two and recreated one at a time, under maintainRatio tolerance 20.
var prefillDecodeRatioToleranceScenarios = []string{
	"prefill-decode-ratio-decode-scaled-to-two-rolls-one-step-at-a-time",
}

// ratioToleranceShape is the pair this tree hands to the serving-ratio tolerance: the
// prefill side patches single pods in place, which the batch step does not
// count, so the decode side's drains are the tolerance's to admit. Both sides
// step one Instance at a time.
var ratioToleranceShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
	perSide:  map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{v1beta1.EngineComponent: workloadtypes.UpdateStrategyInPlaceIfPossible},
}

// TestPrefillDecodeRatioBandGateProbe replays the ratio-tolerance scenarios with
// the gate probe on, holds each trace to its golden and each gate record to
// golden/<scenario>.gates, and holds the answers to the tolerance's one-step rule
// with assertRatioToleranceAdmitsOneStep.
func TestPrefillDecodeRatioBandGateProbe(t *testing.T) {
	probeGateScenarios(t, prefillDecodeRatioToleranceScenarios, ratioToleranceShape, assertRatioToleranceAdmitsOneStep)
}

// assertRatioToleranceAdmitsOneStep holds the record to the tolerance's one-step rule
// on the two pictures the roll passes through with the prefill side held.
// Two prefill Instances on version 2 beside no decode Instance lead by 25
// points, past the tolerance, so the version check holds the prefill side; the
// decode side's first drain reads 8:1, 100 points off 8:2, past twice the
// tolerance, and is admitted as the one step no single step could keep
// inside the tolerance, announced on the service with the numbers, while a
// second decode pod in the same pass is refused. Six prefill Instances
// beside one decode Instance of two is the same picture for the decode
// side's last step. Both sides end on version 2 at 8:2.
func assertRatioToleranceAdmitsOneStep(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	want := coordination.EventReasonRatioStepOutsideTolerance + ": decoder 1 of 2 serving after the drain; no single step fits tolerance 20 at 8:2; admitting one"
	pictures := 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.open(eng) != 0 || pt.open(dec) != 0 {
			continue
		}
		first := pt.promoted[eng] == 2 && pt.promoted[dec] == 0
		last := pt.promoted[eng] == 6 && pt.promoted[dec] == 1
		if !first && !last {
			continue
		}
		pictures++
		if v, ok := pt.answer(eng, 0); !ok || v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, "outpace") {
			t.Errorf("tick %d: the prefill side at %d of 8 beside %d of 2 decode leads by 25 points and must wait under the Ratio gate; got %+v", pt.tick, pt.promoted[eng], pt.promoted[dec], v)
		}
		if v, ok := pt.answer(dec, 0); !ok || !v.allowed || !strings.Contains(v.event, want) {
			t.Errorf("tick %d: the decode side's drain is the one step the tolerance admits when none fits, announced with the numbers; got %+v", pt.tick, v)
		}
		if v, ok := pt.answer(dec, 1); !ok || v.allowed || v.gate != v1beta1.RolloutHoldGateRatio {
			t.Errorf("tick %d: a second decode pod in the same pass would empty the side and must be refused under the Ratio gate; got %+v", pt.tick, v)
		}
	}
	if pictures < 2 {
		t.Fatalf("%s: the timeline no longer drives both pictures of the prefill side held while the decode side takes its step (saw %d)", name, pictures)
	}
	end := ticks[len(ticks)-1]
	if end.promoted[eng] != 8 || end.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with both sides on version 2 at 8:2; got prefill %d of 8, decode %d of 2", name, end.promoted[eng], end.promoted[dec])
	}
}

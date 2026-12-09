package isvcreplay_test

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// prefillDecodeHeldScenarios are the surge timelines in which the side
// named to move first spends its retry schedule: three prefill pods beside
// three decode pods, the decoder named, the decode image unpullable.
var prefillDecodeHeldScenarios = []string{
	"prefill-decode-surge-decoder-first-held-decoder-holds-the-roll",
}

// prefillDecodeHeldScaledToOneScenarios are the held timelines in which
// the operator asks both sides for one Instance while the named side is
// Held. The scale-down removes each side's Instance whose attempt ended on
// the failing revision before a healthy one, so each side keeps one
// Instance that has started nothing. The decoder's record still reads
// Held, and the prefill side's first start must read Held with it.
var prefillDecodeHeldScaledToOneScenarios = []string{
	"prefill-decode-surge-decoder-first-held-decoder-scaled-to-one-stays-held",
}

// heldLeadingSideShape is the 3:3 surge shape at the group's maxSurge of 1
// with the ratio rule on at a tolerance of 5 and the decoder named to move
// first.
var heldLeadingSideShape = probeShape{
	strategy: workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	start:    "surge-start",
	already:  "surges-already-open",
	defaults: coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	},
}

// TestPrefillDecodeHeldLeadingSideGateProbe is TestPrefillDecodeSurgeGateProbe
// for the timelines in which the named first side is Held, held to the
// batch step with assertHeldLeadingSideHoldsTheRoll.
func TestPrefillDecodeHeldLeadingSideGateProbe(t *testing.T) {
	probeGateScenarios(t, prefillDecodeHeldScenarios, heldLeadingSideShape, assertHeldLeadingSideHoldsTheRoll)
}

// assertHeldLeadingSideHoldsTheRoll holds the record to the batch step on
// the pictures the held timeline passes through. While the decoder's
// attempt has ended with its schedule counting the failure and the
// engine's first attempt has ended too, the engine's retry waits for the
// decoder's batch 2 to serve first, under the Ratio gate. While the
// decoder's record is Held, that wait reads under the Held gate and names
// the decoder, its record and the two ways out; the group keeps the phase
// its rows compute, Surging while the old pods serve, a roll in flight and
// held, not Failed. The release removes the record, so the decoder's
// Instance starts again at once and the engine's retry waits for it by
// name. Then one new decoder serving leaves the engine waiting for the
// second, and two admit its retry.
func assertHeldLeadingSideHoldsTheRoll(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	const heldRecord = "held after 3 failed attempt(s): the replacement never served"
	waiting, held, released, oneServing, admitted := 0, 0, 0, 0, 0
	answerOf := func(pt probeTick) gateAnswer {
		v, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the engine side was not asked", pt.tick)
		}
		return v
	}
	for _, pt := range ticks {
		if !pt.planRecorded || pt.started[eng] != 1 || pt.ended[eng] != 1 {
			continue
		}
		v := answerOf(pt)
		switch {
		case pt.held[dec]:
			held++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateHeld ||
				!strings.HasPrefix(v.reason, "engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed), and the decoder is held: update to ") ||
				!strings.Contains(v.reason, heldRecord) ||
				!strings.HasSuffix(v.reason, "; a corrected revision, or a release of the held revision on the decoder, resumes both sides") {
				t.Errorf("tick %d: with the decoder Held the engine's retry must read Held with the decoder's record; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			if pt.groupPhase != v1beta1.CoordinationPhaseSurging {
				t.Errorf("tick %d: with the decoder Held the group keeps the phase its rows compute, Surging, not Failed; got phase=%s message=%q", pt.tick, pt.groupPhase, pt.groupMessage)
			}
		case pt.ended[dec] == 1 && pt.open(dec) == 0 && pt.promoted[dec] == 0 && pt.recorded[dec]:
			waiting++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != "engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed)" {
				t.Errorf("tick %d: with the decoder's attempt ended, its failure counted and its record not Held, the engine's retry waits for the decoder's batch 2 under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			if pt.groupPhase != v1beta1.CoordinationPhaseSurging {
				t.Errorf("tick %d: with the decoder's attempt ended the group reads Surging; got phase=%s message=%q", pt.tick, pt.groupPhase, pt.groupMessage)
			}
		case pt.ended[dec] == 1 && pt.open(dec) == 0 && pt.promoted[dec] == 0:
			released++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving; decoder Instance 0 starts again)" {
				t.Errorf("tick %d: with the decoder's record released its ended attempt starts again at once and the engine's retry waits for that Instance by name under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			if pt.groupPhase != v1beta1.CoordinationPhaseSurging {
				t.Errorf("tick %d: with the decoder's record released the group reads Surging; got phase=%s message=%q", pt.tick, pt.groupPhase, pt.groupMessage)
			}
		case pt.promoted[dec] == 1 && pt.open(dec) == 0:
			oneServing++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != "engine batch 2 waits for decoder batch 2 to serve first (1 of 2 serving)" {
				t.Errorf("tick %d: with one new decoder serving the engine's retry still waits for the second; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
		case pt.promoted[dec] == 2:
			admitted++
			if !v.allowed {
				t.Errorf("tick %d: with the decoder's batch 2 serving the engine's retry must be admitted; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		}
	}
	if waiting == 0 || held == 0 || released == 0 || oneServing == 0 || admitted == 0 {
		t.Fatalf("%s: the timeline no longer drives the picture (waiting %d, held %d, released %d, one serving %d, admitted %d)", name, waiting, held, released, oneServing, admitted)
	}
}

// TestPrefillDecodeHeldLeadingSideScaledToOneGateProbe is
// TestPrefillDecodeHeldLeadingSideGateProbe for the timelines in which the
// operator asks both sides for one Instance while the named first side is
// Held, held to the batch step with assertHeldLeadingSideScaledToOneStaysHeld.
func TestPrefillDecodeHeldLeadingSideScaledToOneGateProbe(t *testing.T) {
	probeGateScenarios(t, prefillDecodeHeldScaledToOneScenarios, heldLeadingSideShape, assertHeldLeadingSideScaledToOneStaysHeld)
}

// assertHeldLeadingSideScaledToOneStaysHeld holds the record to the batch
// step on the pictures the scaled held timeline passes through. While the
// decoder's record is Held at three Instances, the engine's retry reads
// Held with the decoder's record. Once both sides are asked for one, each
// side keeps an Instance that has started nothing, because the scale-down
// removed the Instance whose attempt ended first. The record belongs to
// the Component, so the decoder is still Held, and the engine's first
// start reads Held with the record and the two ways out, never a start of
// its own beside the held decoder; the group keeps reading Surging. The
// release removes the record, and the engine's start waits for the
// decoder's first batch to serve, never opening beside zero new decoders;
// the decoder's one Instance serving admits it. The ticks read are the
// ones in which no engine attempt is open and none has served.
func assertHeldLeadingSideScaledToOneStaysHeld(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	const heldRecord = "held after 3 failed attempt(s): the replacement never served"
	const waysOut = "; a corrected revision, or a release of the held revision on the decoder, resumes both sides"
	heldAtThree, heldAtOne, released, admitted := 0, 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.open(eng) != 0 || pt.promoted[eng] != 0 {
			continue
		}
		v, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the engine side was not asked", pt.tick)
		}
		switch {
		case pt.held[dec] && pt.desired[dec] == 3 && pt.ended[eng] == 1:
			heldAtThree++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateHeld ||
				!strings.HasPrefix(v.reason, "engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed), and the decoder is held: update to ") ||
				!strings.Contains(v.reason, heldRecord) || !strings.HasSuffix(v.reason, waysOut) {
				t.Errorf("tick %d: with the decoder Held at three the engine's retry must read Held with the decoder's record; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
		case pt.held[dec] && pt.desired[dec] == 1:
			heldAtOne++
			if pt.started[eng] != 0 || pt.started[dec] != 0 {
				t.Errorf("tick %d: the scale to one must remove each side's Instance whose attempt ended before a healthy one; got %d started on the engine and %d on the decoder", pt.tick, pt.started[eng], pt.started[dec])
			}
			if v.allowed || v.gate != v1beta1.RolloutHoldGateHeld ||
				!strings.HasPrefix(v.reason, "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving), and the decoder is held: update to ") ||
				!strings.Contains(v.reason, heldRecord) || !strings.HasSuffix(v.reason, waysOut) {
				t.Errorf("tick %d: with both sides at one and the decoder Held the engine's first start must read Held with the decoder's record, not open beside the held decoder; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			if pt.groupPhase != v1beta1.CoordinationPhaseSurging {
				t.Errorf("tick %d: with the decoder Held the group keeps the phase its rows compute, Surging, not Failed; got phase=%s message=%q", pt.tick, pt.groupPhase, pt.groupMessage)
			}
		case !pt.held[dec] && !pt.recorded[dec] && pt.desired[dec] == 1 && pt.started[dec] == 0:
			released++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)" {
				t.Errorf("tick %d: with the decoder's record released the engine's start waits for the decoder's first batch to serve, not open beside zero new decoders; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
		case !pt.held[dec] && pt.desired[dec] == 1 && pt.promoted[dec] == 1:
			admitted++
			if !v.allowed {
				t.Errorf("tick %d: with the decoder's one Instance serving the engine's start must be admitted; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		}
	}
	if heldAtThree == 0 || heldAtOne == 0 || released == 0 || admitted == 0 {
		t.Fatalf("%s: the timeline no longer drives the picture (held at three %d, held at one %d, released %d, admitted %d)", name, heldAtThree, heldAtOne, released, admitted)
	}
}

package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Six prefill patched in place beside two decoders that surge, under the
// operator's ratio rule at a tolerance of 5 with the batch-planning setting
// off, and a pairing-protocol change. The ratio rule's lockstep holds a side
// whose share on the new version would stand more than its allowance (one
// prefill Instance here) ahead of the other side's. The decoder's second
// surge serves pair-v2 beside its old pod, and the drain-time pairing gate
// keeps that old pod for the two prefill still on pair-v1: the decoder can
// move only once those prefill have. The prefill side stands four of six
// beside one of two decoders, past its allowance, so the lockstep read
// alone would hold its next patch, and the two sides would wait on each
// other for good. The lockstep does not pace a side by a peer the pairing
// gates hold still, as the batch step does not wait on one, so the two
// patches run beside the kept pod, the pod leaves once every prefill serves
// pair-v2, and the roll ends.
//
// The probe records what the production update gate answers each side's
// next start and what the production drain gate answers the old decode pod
// beside its serving replacement. It checks that
// every staged start was admitted on the tick before it and every old
// decode pod left rotation only after the drain gate allowed it; while a
// decode source pod is kept and the prefill side stands past its
// allowance, the prefill's patch is not held under the Ratio gate; while the
// decoder can still move, the same lead holds the prefill's patch under the
// Ratio gate and the decoder's surge is admitted; each kept decode pod is
// released on the first tick the prefill it waited for serves pair-v2; and
// the roll ends with both sides promoted.
const inPlacePrefillRatioRuleScenario = "prefill-decode-protocol-change-in-place-prefill-six-two-under-the-ratio-rule"

// inPlacePrefillRatioRuleShape is the scenario's shape: the prefill patched
// in place one at a time, the decoder surging one at a time with none
// allowed out of pairing, the group's own tolerance the only rule.
var inPlacePrefillRatioRuleShape = mixedShape{
	strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
		v1beta1.EngineComponent:  workloadtypes.UpdateStrategyInPlaceIfPossible,
		v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
	},
	steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
	defaults:    coordination.GroupDefaults{},
}

const lockstepOutpaceReason = "would outpace peer new-revision rollout past tolerance"

func TestPrefillDecodeProtocolChangeInPlacePrefillRatioRuleGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == inPlacePrefillRatioRuleScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", inPlacePrefillRatioRuleScenario)
	}
	shape := inPlacePrefillRatioRuleShape
	var out strings.Builder
	var ticks []pairingTick
	observe := func(view replay.TickView) {
		text, answers, drains := describeMixedTick(t, view, shape)
		out.WriteString(text)
		ticks = append(ticks, pairingTick{probeTick: probeTickOf(view, answers), drains: drains})
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", tc.name)
	}
	gates := filepath.Join("golden", tc.name+".gates")
	if *update {
		writeGatesRecord(t, gates, out.String())
	} else {
		holdGatesRecord(t, tc.name, gates, out.String())
	}
	assertRatioRuleWalkFollowsTheGates(t, ticks)
	assertPatchesRunBesideTheKeptDecode(t, ticks)
	assertTheLockstepHoldsThePrefillWhileTheDecoderCanMove(t, ticks)
	assertEachKeptDecodeIsReleasedOnceItsPrefillServe(t, ticks)
	assertRatioRuleRollComplete(t, ticks)
	t.Run("the ratio holds a second decoder replacement", func(t *testing.T) {
		assertSecondDecoderReplacementWaits(t, ticks)
	})
}

// Once prefill has caught up with the decoders on the new protocol, OME
// admits one decoder replacement even when one pod exceeds the tolerance.
func assertSecondDecoderReplacementWaits(t *testing.T, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	checked := 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.promoted[dec] == 0 || pt.open(dec) != 0 {
			continue
		}
		if int64(pt.promoted[eng])*int64(pt.desired[dec]) < int64(pt.promoted[dec])*int64(pt.desired[eng]) {
			continue
		}
		checked++
		if first, asked := pt.answer(dec, 0); !asked || !first.allowed {
			t.Errorf("tick %d: expected the first decoder replacement to start, got asked=%t answer=%+v", pt.tick, asked, first)
		}
		second, asked := pt.answer(dec, 1)
		if !asked || second.allowed || second.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(second.reason, "1 replacement open") {
			t.Errorf("tick %d: expected the ratio to hold a second decoder replacement, got asked=%t answer=%+v", pt.tick, asked, second)
		}
	}
	if checked == 0 {
		t.Fatal("the walk never caught up with the decoders while a rollout was active and a decoder replacement could start")
	}
}

// writeGatesRecord records the probe's gate answers at path.
func writeGatesRecord(t *testing.T, path, out string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// holdGatesRecord holds the probe's gate answers to the record at path.
func holdGatesRecord(t *testing.T, name, path, out string) {
	t.Helper()
	recorded, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", path, err)
	}
	if string(recorded) != out {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, path, recorded, out)
	}
}

// prefillLeadPastAllowance reports whether the prefill's next patch, read
// by the lockstep alone, would stand the prefill side past its allowance of
// one Instance ahead of the decoder's share: the projected progress (the
// Instances landed, the patches open, and the patch itself) scaled to the
// decoder's count, less the decoder's landed Instances scaled to the
// prefill's, in the integers the gate compares.
func prefillLeadPastAllowance(pt pairingTick) bool {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	afterStep := int64(pt.promoted[eng]) + int64(pt.open(eng)) + 1
	lead := afterStep*int64(pt.desired[dec]) - int64(pt.promoted[dec])*int64(pt.desired[eng])
	return lead > int64(pt.desired[dec])
}

// keptDecodeSource is the decoder Instance whose old pod the drain gate
// keeps beside its serving replacement on this tick under the Pairing gate,
// or -1 when none is kept.
func keptDecodeSource(pt pairingTick) int32 {
	for _, d := range pt.drains {
		if d.component == v1beta1.DecoderComponent && !d.allowed && d.gate == v1beta1.RolloutHoldGatePairing {
			return d.instance
		}
	}
	return -1
}

// assertRatioRuleWalkFollowsTheGates holds the staging to the gates' own
// answers: a start staged on a tick was admitted by the update gate on the
// tick before it, and a decoder Instance promoted on a tick had its old pod
// released by the drain gate on the tick before. The tick after a push is
// not read for starts, as the push restarts the counts.
func assertRatioRuleWalkFollowsTheGates(t *testing.T, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for i := 1; i < len(ticks); i++ {
		prev, cur := ticks[i-1], ticks[i]
		if !prev.planRecorded {
			continue
		}
		for _, c := range []v1beta1.ComponentType{eng, dec} {
			if fresh := cur.started[c] - prev.started[c]; fresh > 0 {
				for k := int32(0); k < fresh; k++ {
					v, asked := prev.answer(c, k)
					switch {
					case !asked:
						t.Errorf("tick %d: %d %s start(s) are staged but the probe asked the update gate about %d at tick %d", cur.tick, fresh, c, k, prev.tick)
					case !v.allowed:
						t.Errorf("tick %d: a %s start is staged that the update gate denied at tick %d (gate=%s reason=%q)", cur.tick, c, prev.tick, v.gate, v.reason)
					}
				}
			}
		}
		if cur.promoted[dec] <= prev.promoted[dec] {
			continue
		}
		released := false
		for _, d := range prev.drains {
			if d.component == dec && d.allowed {
				released = true
			}
		}
		if !released {
			t.Errorf("tick %d: a decoder Instance promoted, so its old pod left rotation, but the drain gate released no decode pod at tick %d: %+v", cur.tick, prev.tick, prev.drains)
		}
	}
}

// assertPatchesRunBesideTheKeptDecode holds the record to the rule under
// test: on every tick where the drain gate keeps a decode source pod and the
// prefill side, read by the lockstep alone, stands past its allowance ahead
// of the decoder with Instances left to patch, the prefill's next patch is
// not held under the Ratio gate; and on at least one such tick it is
// admitted outright, the tick before the patch the scenario stages beside
// the kept pod.
func assertPatchesRunBesideTheKeptDecode(t *testing.T, ticks []pairingTick) {
	t.Helper()
	eng := v1beta1.EngineComponent
	admitted := 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.promoted[eng] == pt.desired[eng] || keptDecodeSource(pt) < 0 || !prefillLeadPastAllowance(pt) {
			continue
		}
		patch, asked := pt.answer(eng, 0)
		if !asked {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		if patch.gate == v1beta1.RolloutHoldGateRatio {
			t.Errorf("tick %d: the decoder's old pod is kept by the pairing gate for the old prefill, so the decoder moves only once the prefill has; the ratio rule must not hold the prefill's patch for it; got gate=%s reason=%q", pt.tick, patch.gate, patch.reason)
			continue
		}
		if patch.allowed {
			admitted++
		}
	}
	if admitted == 0 {
		t.Fatalf("the scenario no longer drives the picture: on no tick was the prefill's patch admitted beside a kept decode source pod with the prefill past its allowance")
	}
}

// assertTheLockstepHoldsThePrefillWhileTheDecoderCanMove holds the record
// to the rule's other half: on a settled tick where the prefill side stands
// past its allowance and no decode source pod is kept (the decoder has a
// start of its own), the lockstep holds the prefill's patch with its own
// words and the decoder's surge is admitted.
func assertTheLockstepHoldsThePrefillWhileTheDecoderCanMove(t *testing.T, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	held := 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.promoted[eng] == pt.desired[eng] || keptDecodeSource(pt) >= 0 || pt.open(dec) > 0 || pt.open(eng) > 0 || !prefillLeadPastAllowance(pt) {
			continue
		}
		held++
		patch, asked := pt.answer(eng, 0)
		if !asked || patch.allowed || patch.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(patch.reason, lockstepOutpaceReason) {
			t.Errorf("tick %d: the decoder can still move, so the prefill's patch past its allowance must wait on the lockstep; got asked=%v allowed=%v gate=%s reason=%q", pt.tick, asked, patch.allowed, patch.gate, patch.reason)
		}
		if surge, asked := pt.answer(dec, 0); !asked || !surge.allowed {
			t.Errorf("tick %d: the decoder's surge is the start that lets the roll go on and must be admitted; got asked=%v gate=%s reason=%q", pt.tick, asked, surge.gate, surge.reason)
		}
	}
	if held == 0 {
		t.Fatalf("the scenario no longer drives the picture: no tick has the prefill past its allowance beside a decoder that can move")
	}
}

// assertEachKeptDecodeIsReleasedOnceItsPrefillServe holds the record to the
// drain gate's rule: the first source pod is kept while no prefill serves
// pair-v2 and released once one does; the second is kept while fewer
// prefill serve pair-v2 than the prefill side's pairable minimum (its count
// less its maxUnavailable) and released once that many do.
func assertEachKeptDecodeIsReleasedOnceItsPrefillServe(t *testing.T, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	kept, released := map[int32]int{}, map[int32]int{}
	for _, pt := range ticks {
		for _, d := range pt.drains {
			if d.component != dec {
				continue
			}
			serving := pt.promoted[eng]
			minimum := pt.desired[eng] - inPlacePrefillRatioRuleShape.unavailable[eng]
			waitsFor := map[int32]bool{0: serving == 0, 1: serving < minimum}[d.instance]
			switch {
			case waitsFor && (d.allowed || d.gate != v1beta1.RolloutHoldGatePairing):
				t.Errorf("tick %d: the prefill that decoder %d's old pod waits for do not serve pair-v2 yet (%d of %d), so the pod must stay under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, d.instance, serving, minimum, d.allowed, d.gate, d.reason)
			case waitsFor:
				kept[d.instance]++
			case !d.allowed:
				t.Errorf("tick %d: the prefill that decoder %d's old pod waited for serve pair-v2 (%d of %d), so the pod may leave; got gate=%s reason=%q", pt.tick, d.instance, serving, minimum, d.gate, d.reason)
			default:
				released[d.instance]++
			}
		}
	}
	for _, index := range []int32{0, 1} {
		if kept[index] == 0 || released[index] == 0 {
			t.Fatalf("the scenario no longer drives the pictures for decoder %d (kept %d, released %d)", index, kept[index], released[index])
		}
	}
}

// assertRatioRuleRollComplete holds the last tick to both sides promoted
// onto their update revision.
func assertRatioRuleRollComplete(t *testing.T, ticks []pairingTick) {
	t.Helper()
	last := ticks[len(ticks)-1]
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if last.promoted[c] != last.desired[c] {
			t.Errorf("the roll must end with every %s Instance promoted, got %d of %d", c, last.promoted[c], last.desired[c])
		}
	}
}

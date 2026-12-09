package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// recreateProtocolChangeScenario is the whole-service pairing-protocol
// change the gate probe reads under one rollingUpdate group with both
// sides rebuilt in place of their old pods: six prefill rebuilt three at a
// time beside two decode rebuilt one at a time.
const recreateProtocolChangeScenario = "prefill-decode-protocol-change-recreate-batches-keep-the-last-old-decode"

// TestPrefillDecodeProtocolChangeRecreateGateProbe replays the protocol
// change under a rollingUpdate group with the observer on, records what
// the production update gate answers a RecreatePod start of each side with
// 0 to its step of pods already out, holds the record to
// golden/<scenario>.gates, and holds the answers to the story with
// assertLastOldDecodeKeptUntilThePrefillBatchServes.
func TestPrefillDecodeProtocolChangeRecreateGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == recreateProtocolChangeScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", recreateProtocolChangeScenario)
	}
	var out strings.Builder
	var ticks []probeTick
	observe := func(view replay.TickView) {
		text, answers := describeTick(t, view, recreateShape)
		out.WriteString(text)
		ticks = append(ticks, probeTickOf(view, answers))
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
		if err := os.WriteFile(gates, []byte(out.String()), 0o644); err != nil {
			t.Fatalf("write %s: %v", gates, err)
		}
	} else {
		recorded, err := os.ReadFile(gates)
		if err != nil {
			t.Fatalf("read %s (run with -update to record it): %v", gates, err)
		}
		if string(recorded) != out.String() {
			t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", tc.name, gates, recorded, out.String())
		}
	}
	assertLastOldDecodeKeptUntilThePrefillBatchServes(t, tc.name, ticks)
}

// assertLastOldDecodeKeptUntilThePrefillBatchServes holds the record to
// the story. The decode side's second drain would take the last pair-v1
// decoder from the three old prefill and open decode batch 2, so it waits
// three times over: while decoder 0 is still starting, on prefill batch 1
// under the batch step; once decoder 0 has promoted on pair-v2 and no
// prefill speaks it, under the pairing gate, since draining the last
// pair-v1 decoder would leave no pairable pair; once the new prefill pods
// are Ready but not yet promoted, under the batch step again. The tick the
// first prefill batch promotes, the same drain is admitted, and the roll
// ends with both sides promoted.
func assertLastOldDecodeKeptUntilThePrefillBatchServes(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	const batchWait = "decoder batch 2 waits for engine batch 1 to serve"
	const noPair = "would leave no pairable serving engine+decoder pair"
	heldWhileTheDecoderStarts, keptByPairing, keptByBatchStep, released := 0, 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.started[dec] != 1 {
			continue
		}
		v, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		switch {
		case pt.promoted[dec] == 0:
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, batchWait) {
				t.Errorf("tick %d: while decoder 0 starts, its second drain must wait for prefill batch 1 under the batch step; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			heldWhileTheDecoderStarts++
		case pt.promoted[eng] < 3 && !v.allowed && v.gate == v1beta1.RolloutHoldGatePairing:
			if keptByBatchStep > 0 {
				t.Errorf("tick %d: the pairing gate holds the drain only while no pair-v2 prefill serves; got reason=%q after the batch step held it", pt.tick, v.reason)
			}
			if !strings.Contains(v.reason, noPair) {
				t.Errorf("tick %d: the pairing hold must name the pair the drain would break; got reason=%q", pt.tick, v.reason)
			}
			keptByPairing++
		case pt.promoted[eng] < 3 && !v.allowed && v.gate == v1beta1.RolloutHoldGateRatio:
			if keptByPairing == 0 {
				t.Errorf("tick %d: the batch step takes over only after the pairing gate held the drain; got reason=%q", pt.tick, v.reason)
			}
			if !strings.Contains(v.reason, batchWait) {
				t.Errorf("tick %d: the batch step must hold decode batch 2 on prefill batch 1; got reason=%q", pt.tick, v.reason)
			}
			keptByBatchStep++
		case pt.promoted[eng] < 3:
			t.Errorf("tick %d: the decode side's second drain must wait while no prefill of the first batch has promoted; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
		case !v.allowed:
			t.Errorf("tick %d: with prefill batch 1 promoted the decode side's second drain must be admitted; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
		default:
			released++
		}
	}
	if heldWhileTheDecoderStarts == 0 || keptByPairing == 0 || keptByBatchStep == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (held while the decoder starts %d, kept by the pairing gate %d, kept by the batch step %d, released %d)", name, heldWhileTheDecoderStarts, keptByPairing, keptByBatchStep, released)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 6 || last.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 6 and decode %d of 2", name, last.promoted[eng], last.promoted[dec])
	}
}

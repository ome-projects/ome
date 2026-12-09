package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// twelveEightRules are the operator settings the 12:8 scenarios run under:
// the ratio rule at the configured default tolerance of 10, and the decoder
// named as the side that moves first inside every batch.
var twelveEightRules = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(10)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// keepRatioBudgets are the 12:8 shape's own steps at 10 percent, declared
// on each side: 2 prefill and 1 decode.
var keepRatioBudgets = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}

// prefillDecodeKeepRatioScenarios are the whole-service 12:8 timelines the
// gate probe reads under the operator settings, one per update path.
var prefillDecodeKeepRatioScenarios = []probedWalk{
	{
		name: "prefill-decode-recreate-twelve-eight-keep-ratio-slow-decode",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategyRecreatePod, budgets: keepRatioBudgets, declared: true,
			start: "recreate-start", already: "pods-already-out", defaults: twelveEightRules,
		},
	},
	{
		name: "prefill-decode-surge-twelve-eight-keep-ratio-slow-decode",
		shape: probeShape{
			strategy: workloadtypes.UpdateStrategySurgeThenDrain, budgets: keepRatioBudgets, declared: true,
			start: "surge-start", already: "surges-already-open", defaults: twelveEightRules,
		},
	},
}

// TestPrefillDecodeKeepRatioGateProbe is TestPrefillDecodeRecreateGateProbe
// for the 12:8 shape under the ratio rule with the decoder named first, on
// the drain-first and the surge path: it replays each scenario with the
// observer on, records what the production update gate answers each side's
// next start, holds the record to golden/<scenario>.gates, and holds the
// answers to the rule with assertKeepRatioWalk.
func TestPrefillDecodeKeepRatioGateProbe(t *testing.T) {
	probeWalks(t, prefillDecodeKeepRatioScenarios, func(t *testing.T, tc loaded, ticks []probeTick) {
		assertKeepRatioWalk(t, tc.name, ticks)
	})
}

// probedWalk names one whole-service scenario and the shape the update gate
// is asked under while the scenario replays.
type probedWalk struct {
	name  string
	shape probeShape
}

// probeWalks replays each walk with the observer on and holds its trace to
// the scenario's golden. It records what the update gate answers each side's
// next start, holds the record to golden/<scenario>.gates, and hands the
// ticks it read to hold.
func probeWalks(t *testing.T, walks []probedWalk, hold func(t *testing.T, tc loaded, ticks []probeTick)) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range walks {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		shape := sc.shape
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []probeTick
			observe := func(view replay.TickView) {
				text, verdicts := describeTick(t, view, shape)
				out.WriteString(text)
				ticks = append(ticks, probeTickOf(view, verdicts))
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
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			gates := filepath.Join("golden", sc.name+".gates")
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
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", sc.name, gates, recorded, out.String())
				}
			}
			hold(t, tc, ticks)
		})
	}
}

// prefillMarks is the count of prefill Instances the ratio rule has started
// after each decode Instance serves, on the 12:8 shape at 10 percent: the
// prefill batches 2, 2, 1, 2, 1, 2, 1, 1 added up.
var prefillMarks = []int32{0, 2, 4, 5, 7, 8, 10, 11, 12}

// assertKeepRatioWalk holds the record to the ratio rule with the decoder
// named as the first side on the 12:8 shape. On every tick with the run
// pinned: the prefill side has never started past the mark of the decode
// Instances serving; while the decoder of a batch is still starting, the
// engine's next start is held under the Ratio gate with the reason naming
// the decoder; once that decoder serves and the plan has prefill left in
// the batch, the engine's next start is admitted; and while a prefill batch
// is in flight the decoder's next start waits for it, as every batch waits
// for the one before. Between batches the picture of started Instances
// sits within the tolerance of 10, 0.8 decode Instances, of the 3:2 line;
// inside a batch the decoder, the named side, leads by its step of one.
func assertKeepRatioWalk(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	heldForDecoder, admitted, decoderWaits := 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		ps, pp, ds, dp := pt.started[eng], pt.promoted[eng], pt.started[dec], pt.promoted[dec]
		if gap := float64(ps)/12 - float64(ds)/8; gap > 0.1251 || gap < -0.1251 {
			t.Errorf("tick %d: started picture %d:%d sits %.2f decode Instances off the 3:2 line; the named side may lead by its step of one", pt.tick, ps, ds, gap*8)
		}
		if ps > prefillMarks[dp] {
			t.Errorf("tick %d: %d prefill started with %d decode serving; the rule allows %d", pt.tick, ps, dp, prefillMarks[dp])
		}
		if ps == 12 && ds == 8 {
			continue
		}
		engine, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		decoder, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		switch {
		case ds > dp && ps == pp:
			// The decoder of this batch is starting and nothing of the
			// prefill side is in flight: the engine waits for it.
			heldForDecoder++
			if engine.allowed || engine.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(engine.reason, fmt.Sprintf("waits for decoder batch %d to serve first", ds)) {
				t.Errorf("tick %d: with decode %d starting the engine must wait for it under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, ds, engine.allowed, engine.gate, engine.reason)
			}
		case ds == dp && ps == pp && ps < prefillMarks[dp]:
			// The decoder of this batch serves and the plan has prefill left
			// in it: the engine's next start is admitted.
			admitted++
			if !engine.allowed {
				t.Errorf("tick %d: with %d decode serving and %d prefill started the engine's next start must be admitted; got gate=%s reason=%q", pt.tick, dp, ps, engine.gate, engine.reason)
			}
		case ds == dp && ps == prefillMarks[dp] && pp < ps:
			// The prefill batch is in flight: the decoder's next start waits
			// for it, and so does any further prefill start.
			decoderWaits++
			if decoder.allowed || !strings.Contains(decoder.reason, fmt.Sprintf("decoder batch %d waits for engine batch %d to serve", dp+1, dp)) {
				t.Errorf("tick %d: with prefill batch %d in flight the decoder's next start must wait for it; got allowed=%v gate=%s reason=%q", pt.tick, dp, decoder.allowed, decoder.gate, decoder.reason)
			}
			if engine.allowed || !strings.Contains(engine.reason, fmt.Sprintf("engine batch %d waits for engine batch %d to serve", dp+1, dp)) {
				t.Errorf("tick %d: with prefill batch %d in flight a further prefill start must wait for it; got allowed=%v gate=%s reason=%q", pt.tick, dp, engine.allowed, engine.gate, engine.reason)
			}
		}
	}
	if heldForDecoder == 0 || admitted == 0 || decoderWaits == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures the rule is held to (held for the decoder %d, admitted %d, decoder waits %d)", name, heldForDecoder, admitted, decoderWaits)
	}
}

// prefillDecodeKeepRatioResizeScenario is the 12:8 drain-first roll under
// the same rules with the prefill side scaled to 8 between two batches.
const prefillDecodeKeepRatioResizeScenario = "prefill-decode-recreate-twelve-eight-keep-ratio-prefill-scaled-to-eight"

// TestPrefillDecodeKeepRatioResizeGateProbe is the keep-ratio probe on the
// roll the operator resizes mid-way: it replays the scenario with the
// observer on, holds the gate record to golden/<scenario>.gates, and holds
// the answers after the resize to the plan made again from the new counts
// with assertKeepRatioResizeWalk.
func TestPrefillDecodeKeepRatioResizeGateProbe(t *testing.T) {
	var tc loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == prefillDecodeKeepRatioResizeScenario {
			tc = candidate
		}
	}
	if tc.scenario == nil {
		t.Fatalf("scenario %s is not in the corpus", prefillDecodeKeepRatioResizeScenario)
	}
	shape := probeShape{
		strategy: workloadtypes.UpdateStrategyRecreatePod, budgets: keepRatioBudgets, declared: true,
		start: "recreate-start", already: "pods-already-out", defaults: twelveEightRules,
	}
	var out strings.Builder
	var ticks []probeTick
	observe := func(view replay.TickView) {
		text, answers := describeTick(t, view, shape)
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
	assertKeepRatioResizeWalk(t, tc.name, ticks)
}

// assertKeepRatioResizeWalk holds the record to the plan made again from
// the resized counts. Up to the tick the prefill side is scaled to 8 the
// roll is the 12:8 walk. From that tick on the plan over 8:8 at a step of 1
// on each side reads one Instance of each per batch, so the 4 prefill
// already started are four batches: the prefill side's next start is held
// under the Ratio gate until the decode's fourth batch serves, the prefill
// side never has more Instances started than the decode side has serving
// once it moves again, and the roll ends with both sides on version 2 at
// 8:8.
func assertKeepRatioResizeWalk(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	resized := false
	heldForFourth, admitted := 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		if pt.desired[eng] == 8 {
			resized = true
		}
		if !resized {
			continue
		}
		ps, ds, dp := pt.started[eng], pt.started[dec], pt.promoted[dec]
		if ps > 4 && ps > dp {
			t.Errorf("tick %d: %d prefill started with %d decode serving; after the resize the prefill side never leads", pt.tick, ps, dp)
		}
		if ps == 8 && ds == 8 {
			continue
		}
		engine, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		switch {
		case dp < 4:
			heldForFourth++
			if engine.allowed || engine.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(engine.reason, "engine batch 5 waits for decoder batch 4 to serve") {
				t.Errorf("tick %d: with %d decode serving the prefill side must wait for the decode's fourth batch under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, dp, engine.allowed, engine.gate, engine.reason)
			}
		case dp > ps && ds == dp:
			// The decoder of the batch serves and the prefill side has not
			// taken its share: the next prefill start is admitted.
			admitted++
			if !engine.allowed {
				t.Errorf("tick %d: with %d decode serving and %d prefill started the prefill side's next start must be admitted; got gate=%s reason=%q", pt.tick, dp, ps, engine.gate, engine.reason)
			}
		}
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 8 || last.promoted[dec] != 8 || last.desired[eng] != 8 {
		t.Errorf("%s: the roll must end with 8 prefill and 8 decode on version 2, got prefill %d of %d and decode %d", name, last.promoted[eng], last.desired[eng], last.promoted[dec])
	}
	if !resized || heldForFourth == 0 || admitted == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures the plan is held to (resized %v, held for the fourth decode %d, admitted %d)", name, resized, heldForFourth, admitted)
	}
}

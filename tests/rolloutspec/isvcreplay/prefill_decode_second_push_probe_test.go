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

// prefillDecodeSecondPushScenarios are the recreate timelines in which a
// second push lands while one side's replica status still records the
// first: six prefill pods rolled three at a time beside two decode pods
// rolled one at a time, the decoder named to move first.
var prefillDecodeSecondPushScenarios = []string{
	"prefill-decode-second-push-waits-for-the-decoder-to-record-it",
}

// secondPushShape is the 6:2 recreate shape under the operator's ratio rule
// with the decoder named first; the group's maintainRatio tolerance of 20
// sizes the batches.
var secondPushShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
	defaults: coordination.GroupDefaults{PrefillDecode: coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent}},
}

// secondPushTick is one tick as the second-push assertion reads it: the
// probe's reading of the tick, and whether the decoder's status was written
// for the spec it holds.
type secondPushTick struct {
	probeTick
	decoderStatusBehind bool
}

// TestPrefillDecodeSecondPushGateProbe replays the second-push timelines
// with the gate probe on, holds each trace to its golden and each gate
// record to golden/<scenario>.gates, and holds the prefill side's answers
// to the batch step: while the decoder's status predates the push its
// promoted Instance of the previous push is not that side's first batch
// served, so the prefill side waits for the decoder's first batch of the
// new push, exactly as it does once the status records the push; it is
// admitted once the first new decoder serves the push.
func TestPrefillDecodeSecondPushGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range prefillDecodeSecondPushScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []secondPushTick
			observe := func(view replay.TickView) {
				text, answers := describeTick(t, view, secondPushShape)
				out.WriteString(text)
				tick := secondPushTick{probeTick: probeTickOf(view, answers)}
				if ir := view.Replicas[v1beta1.DecoderComponent]; ir != nil {
					tick.decoderStatusBehind = ir.Status.ObservedGeneration != ir.Generation
				}
				ticks = append(ticks, tick)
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
				t.Fatalf("the probe changed the trace of %s", name)
			}
			gates := filepath.Join("golden", name+".gates")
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
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, gates, recorded, out.String())
				}
			}
			assertSecondPushWaitsForTheDecoder(t, name, ticks)
		})
	}
}

// assertSecondPushWaitsForTheDecoder holds the record to the batch step
// across the second push. On every tick with a run open while the
// decoder's status predates the push, the prefill side's first start is
// held under the Ratio gate for the decoder's first batch, with the same
// words as on the tick the status records the push with nothing moved. On
// a tick the decoder serves the push with the prefill side unmoved, the
// prefill side's first start is admitted. Each picture must occur.
func assertSecondPushWaitsForTheDecoder(t *testing.T, name string, ticks []secondPushTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	const firstBatchWait = "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)"
	behind, recorded, admitted := 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		v, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		switch {
		case pt.decoderStatusBehind:
			behind++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != firstBatchWait {
				t.Errorf("tick %d: the decoder's status predates the push, so the prefill side's first batch must wait for the decoder's first batch of the push; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
		case pt.started[dec] == 0 && pt.started[eng] == 0:
			recorded++
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != firstBatchWait {
				t.Errorf("tick %d: the decoder's status records the push with nothing moved, so the prefill side waits for the decoder's first batch; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
		case pt.promoted[dec] == 1 && pt.started[eng] == 0 && pt.open(dec) == 0:
			admitted++
			if !v.allowed {
				t.Errorf("tick %d: the first new decoder serves the push, so the prefill side's first batch must open; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		}
	}
	if behind == 0 || recorded == 0 || admitted == 0 {
		t.Fatalf("%s: the timeline no longer drives every picture (status behind the push on %d ticks, recorded with nothing moved on %d, first new decoder serving on %d)", name, behind, recorded, admitted)
	}
}

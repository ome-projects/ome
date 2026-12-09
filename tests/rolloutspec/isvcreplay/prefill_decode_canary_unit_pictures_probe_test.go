package isvcreplay_test

import (
	"context"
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

// The two whole-service canaries whose gate records show where a per-version
// picture a cluster reads comes from: the 12:8 six-step canary rolled back at
// its third step, and the 30:10 two-step canary staging its first step.
const (
	twelveEightCanaryRevertScenario  = "prefill-decode-canary-twelve-eight-rolled-back-at-the-third-step-reverts-the-decoder-first"
	thirtyTenCanaryFirstStepScenario = "prefill-decode-canary-thirty-ten-first-step-stages-the-third-decoder-before-its-prefill"
)

// chartCanaryDefaults are the settings a canary unit is paced under here:
// the ratio rule on, the decoder named as the side that moves first inside
// every batch, and the configured default tolerance of 5.
var chartCanaryDefaults = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(5)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// twelveEightCanaryUnitShape is 12:8 under RecreatePod at 10 percent on each
// side, 2 engines and 1 decoder a step, under those settings.
var twelveEightCanaryUnitShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
	defaults: chartCanaryDefaults,
}

// TestPrefillDecodeCanaryUnitPicturesGateProbe replays the two canaries with
// the observer on, records what the production update gate answers each
// side's next start on every tick, holds each record to
// golden/<scenario>.gates, and holds the answers to the batch step on the
// pictures a cluster reads past the one-Instance line: a revert's first
// pass on 12:8, where the decoder's revert is admitted and the engines' are
// held so version 2 stands at 3 prefill beside 1 decode, and the third batch
// of the 30:10 first step, where the decoder's start is admitted and the
// engines' held so version 2 stands at 5 prefill beside 3 decode.
func TestPrefillDecodeCanaryUnitPicturesGateProbe(t *testing.T) {
	cases := []struct {
		scenario string
		shape    probeShape
		assert   func(*testing.T, string, []probeTick)
	}{
		{scenario: twelveEightCanaryRevertScenario, shape: twelveEightCanaryUnitShape, assert: assertTwelveEightRevertWalk},
		{scenario: thirtyTenCanaryFirstStepScenario, shape: canaryUnitShape, assert: assertThirtyTenFirstStepWalk},
	}
	for _, tc := range cases {
		t.Run(tc.scenario, func(t *testing.T) {
			parallelRow(t)
			ticks := recordGateProbe(t, scenarioNamed(t, tc.scenario), tc.shape)
			tc.assert(t, tc.scenario, ticks)
		})
	}
}

// recordGateProbe replays one scenario with the probe on for the shape,
// holds the trace to its golden and the gate record to
// golden/<scenario>.gates (written under -update), and returns the per-tick
// answers for the assertions a test lays over the record.
func recordGateProbe(t *testing.T, tc loaded, shape probeShape) []probeTick {
	t.Helper()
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
		return ticks
	}
	recorded, err := os.ReadFile(gates)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", gates, err)
	}
	if string(recorded) != out.String() {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", tc.name, gates, recorded, out.String())
	}
	return ticks
}

// expectAnswer holds one side's answer on a tick: admitted, or held under
// the Ratio gate with the given words.
func expectAnswer(t *testing.T, pt probeTick, picture string, c v1beta1.ComponentType, held bool, wait string) {
	t.Helper()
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

// bothFresh reports a tick on which a run is recorded and both replicas'
// status was written for the spec they hold. A replica whose status trails
// its spec reads as not yet observed to the other side for that pass; the
// pictures are read once both statuses have caught up.
func bothFresh(pt probeTick) bool {
	return pt.planRecorded && pt.fresh[v1beta1.EngineComponent] && pt.fresh[v1beta1.DecoderComponent]
}

// requirePictures fails when the scenario no longer drives a picture.
func requirePictures(t *testing.T, name string, seen map[string]int, pictures ...string) {
	t.Helper()
	for _, picture := range pictures {
		if seen[picture] == 0 {
			t.Errorf("%s: the scenario no longer drives the picture %q", name, picture)
		}
	}
}

// assertTwelveEightRevertWalk holds the 12:8 record to the batch step at the
// third step and under the rollback. At the 25 percent step (9 engines and 6
// decoders held) the engines' start waits for the second decoder and is
// admitted once it serves. Under the rollback, once partition 0 is projected
// with 3 engines and 2 decoders on version 2, the revert is paced like a
// step over the whole fleet in 3:2 batches, the decoder's first: the gate
// admits decoder batch 7, the first decoder back to version 1, and holds the
// engines' batch 7 until it serves. That pass is the one on which version 2
// reads 3 prefill beside 1 decode on a cluster.
func assertTwelveEightRevertWalk(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	seen := map[string]int{}
	for _, pt := range ticks {
		if !bothFresh(pt) {
			continue
		}
		reverting := pt.rollbackTo[eng] != ""
		switch {
		case reverting && pt.partition[eng] == 0 && pt.promoted[eng] == 3 && pt.promoted[dec] == 2:
			seen["revert"]++
			expectAnswer(t, pt, "revert", dec, false, "")
			expectAnswer(t, pt, "revert", eng, true, "engine batch 7 waits for decoder batch 7 to serve first (6 of 7 serving)")
		case !reverting && pt.partition[eng] == 9 && pt.started[dec] == 1:
			seen["third step, the decoder's turn"]++
			expectAnswer(t, pt, "third step, the decoder's turn", dec, false, "")
			expectAnswer(t, pt, "third step, the decoder's turn", eng, true, "engine batch 2 waits for decoder batch 2 to serve first (1 of 2 serving")
		case !reverting && pt.partition[eng] == 9 && pt.promoted[dec] == 2 && pt.started[eng] == 2:
			seen["third step, the engine's turn"]++
			expectAnswer(t, pt, "third step, the engine's turn", eng, false, "")
		}
	}
	requirePictures(t, name, seen, "third step, the decoder's turn", "third step, the engine's turn", "revert")
}

// assertThirtyTenFirstStepWalk holds the 30:10 record to the batch step at
// the first step (22 engines and 7 decoders held): the second batch's
// decoder is admitted once the first batch's three engines serve and the
// engines wait on it; the third batch's decoder is admitted once the second
// batch's two engines serve, the engines wait on it, and with that decoder
// started version 2 stands at 5 prefill beside 3 decode for its whole start,
// two passes at least, the reading's sustain.
func assertThirtyTenFirstStepWalk(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	seen := map[string]int{}
	for _, pt := range ticks {
		if !bothFresh(pt) || pt.partition[eng] != 22 {
			continue
		}
		switch {
		case pt.promoted[eng] == 3 && pt.promoted[dec] == 1 && pt.started[dec] == 1:
			seen["second batch, the decoder's turn"]++
			expectAnswer(t, pt, "second batch, the decoder's turn", dec, false, "")
			expectAnswer(t, pt, "second batch, the decoder's turn", eng, true, "engine batch 2 waits for decoder batch 2 to serve first (1 of 2 serving")
		case pt.promoted[eng] == 5 && pt.promoted[dec] == 2 && pt.started[dec] == 2:
			seen["third batch, the decoder's turn"]++
			expectAnswer(t, pt, "third batch, the decoder's turn", dec, false, "")
			expectAnswer(t, pt, "third batch, the decoder's turn", eng, true, "engine batch 3 waits for decoder batch 3 to serve first (2 of 3 serving")
		case pt.started[eng] == 5 && pt.promoted[eng] == 5 && pt.started[dec] == 3 && pt.promoted[dec] == 2:
			seen["five prefill beside three decode"]++
			expectAnswer(t, pt, "five prefill beside three decode", eng, true, "engine batch 3 waits for decoder batch 3 to serve first (2 of 3 serving")
		}
	}
	requirePictures(t, name, seen, "second batch, the decoder's turn", "third batch, the decoder's turn", "five prefill beside three decode")
	if seen["five prefill beside three decode"] < 2 {
		t.Errorf("%s: version 2 stood at 5 prefill beside 3 decode on %d pass(es); the reading needs two", name, seen["five prefill beside three decode"])
	}
}

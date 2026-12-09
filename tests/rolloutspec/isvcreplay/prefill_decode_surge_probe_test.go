package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// prefillDecodeSurgeScenarios are the whole-service prefill/decode surge
// timelines the gate probe reads: twelve prefill pods and eight decode pods,
// both SurgeThenDrain under the default budget, the prefill replacements
// Ready first.
var prefillDecodeSurgeScenarios = []string{
	"prefill-decode-surge-per-component-fast-prefill-slow-decode",
}

// surgeShape is the prefill/decode surge shape: each side steps by the
// group's default surge budget, a quarter of its count rounded up, which the
// replica copies leave to the group rather than declare as their own.
var surgeShape = probeShape{
	strategy: workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2},
	start:    "surge-start",
	already:  "surges-already-open",
}

// TestPrefillDecodeSurgeGateProbe is TestPrefillDecodeRecreateGateProbe for
// the surge shape: it replays the prefill/decode surge scenarios with the
// observer on, records what the production update gate answers a
// SurgeThenDrain start of each Component with zero to its step of surges
// already open in the wake-up, holds the record to golden/<scenario>.gates,
// and holds the answers to the batch step with assertSurgeBatchStep.
func TestPrefillDecodeSurgeGateProbe(t *testing.T) {
	probeGateScenarios(t, prefillDecodeSurgeScenarios, surgeShape, assertSurgeBatchStep)
}

// prefillDecodeFailedSurgeScenarios are the surge timelines in which a
// side's first surge never comes up: three prefill pods beside three decode
// pods pushed onto an image no pod can pull.
var prefillDecodeFailedSurgeScenarios = []string{
	"prefill-decode-surge-failed-first-surges-retry-until-held",
}

// failedSurgeShape is the 3:3 surge shape at the group's default budget: a
// quarter of three rounded up, one Instance per batch on each side.
var failedSurgeShape = probeShape{
	retryFailed: true,
	strategy:    workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:     map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	start:       "surge-start",
	already:     "surges-already-open",
}

// TestPrefillDecodeFailedSurgeGateProbe is TestPrefillDecodeSurgeGateProbe
// for the failed-surge timelines, held to the batch step with
// assertFailedInstancesCanRetryTogether.
func TestPrefillDecodeFailedSurgeGateProbe(t *testing.T) {
	probeGateScenarios(t, prefillDecodeFailedSurgeScenarios, failedSurgeShape, assertFailedInstancesCanRetryTogether)
}

// probeGateScenarios replays the named scenarios with the gate probe on,
// holds each trace to its golden and each gate record to
// golden/<scenario>.gates, and hands the ticks to the assertion.
func probeGateScenarios(t *testing.T, names []string, shape probeShape, assert func(*testing.T, string, []probeTick)) {
	t.Helper()
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range names {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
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
			assert(t, name, ticks)
		})
	}
}

// Either side can retry its failed first instance while its peer retries.
// A fresh start waits for the missing partner.
func assertFailedInstancesCanRetryTogether(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	bothEnded, prefillRetry, decodeRetry := 0, 0, 0
	expectAdmitted := func(pt probeTick, c v1beta1.ComponentType) {
		v, ok := pt.startAnswer(c, 0, true)
		if !ok {
			t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
		}
		if !v.allowed {
			t.Errorf("tick %d: the %s retry should be allowed, got gate=%s reason=%q", pt.tick, c, v.gate, v.reason)
		}
	}
	expectHold := func(pt probeTick, c v1beta1.ComponentType, want string) {
		v, ok := pt.answer(c, 0)
		if !ok {
			t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
		}
		if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, want) {
			t.Errorf("tick %d: the %s side's next surge must wait under the Ratio gate with %q; got allowed=%v gate=%s reason=%q", pt.tick, c, want, v.allowed, v.gate, v.reason)
		}
	}
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		switch {
		case pt.ended[eng] == 1 && pt.ended[dec] == 1 && pt.open(eng) == 0 && pt.open(dec) == 0:
			bothEnded++
			expectAdmitted(pt, eng)
			expectAdmitted(pt, dec)
			expectHold(pt, eng, "waits for decoder batch 1")
			expectHold(pt, dec, "waits for engine batch 1")
		case pt.open(eng) == 1 && pt.ended[dec] == 1:
			prefillRetry++
			expectAdmitted(pt, dec)
			expectHold(pt, eng, "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving, 1 failed)")
		case pt.open(dec) == 1 && pt.ended[eng] == 1:
			decodeRetry++
			expectAdmitted(pt, eng)
			expectHold(pt, dec, "decoder batch 2 waits for engine batch 1 to serve (0 of 1 serving, 1 failed)")
		}
	}
	if bothEnded == 0 || prefillRetry == 0 || decodeRetry == 0 {
		t.Fatalf("%s: the timeline no longer drives the picture (both ended %d, prefill retry open %d, decode retry open %d)", name, bothEnded, prefillRetry, decodeRetry)
	}
}

// assertSurgeBatchStep holds the record to the batch step on the pictures
// every surge scenario here passes through. Before anything starts, batch 0
// opens on both sides: the prefill side may take three surges in one
// wake-up and the decode side two, and the next one of either is the surge
// budget's to refuse. While three prefill Instances have started and fewer
// than two decode Instances serve on the target, a fourth prefill surge
// opens prefill batch 2, which waits for decode batch 1 under the Ratio
// gate; while two decode Instances have started and fewer than three
// prefill serve, a third decode surge waits for prefill batch 1 likewise.
func assertSurgeBatchStep(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	opening, prefillWindow, decodeWindow := 0, 0, 0
	expectHold := func(pt probeTick, c v1beta1.ComponentType, want string) {
		v, ok := pt.answer(c, 0)
		if !ok {
			t.Fatalf("tick %d: the %s side was not asked", pt.tick, c)
		}
		if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, want) {
			t.Errorf("tick %d: the %s side's next surge must wait under the Ratio gate with %q; got allowed=%v gate=%s reason=%q", pt.tick, c, want, v.allowed, v.gate, v.reason)
		}
	}
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		if pt.started[eng] == 0 && pt.started[dec] == 0 {
			opening++
			for c, step := range surgeShape.budgets {
				for inFlight := int32(0); inFlight <= step; inFlight++ {
					v, ok := pt.answer(c, inFlight)
					if !ok {
						t.Fatalf("tick %d: the %s side was not asked with %d surges open", pt.tick, c, inFlight)
					}
					if inFlight < step && !v.allowed {
						t.Errorf("tick %d: batch 0 opens on both sides, so the %s side's surge with %d open must be admitted; got gate=%s reason=%q", pt.tick, c, inFlight, v.gate, v.reason)
					}
					if inFlight == step && (v.allowed || v.gate != v1beta1.RolloutHoldGateBudget) {
						t.Errorf("tick %d: the %s side's surge past its step of %d is the surge budget's to refuse; got allowed=%v gate=%s reason=%q", pt.tick, c, step, v.allowed, v.gate, v.reason)
					}
				}
			}
		}
		if pt.started[eng] == 3 && pt.promoted[dec] < 2 {
			prefillWindow++
			expectHold(pt, eng, "engine batch 2 waits for decoder batch 1 to serve")
		}
		if pt.started[dec] == 2 && pt.promoted[eng] < 3 {
			decodeWindow++
			expectHold(pt, dec, "decoder batch 2 waits for engine batch 1 to serve")
		}
	}
	if opening == 0 {
		t.Fatalf("%s: no tick with the run's plan recorded shows both sides before their first surge", name)
	}
	if prefillWindow == 0 || decodeWindow == 0 {
		t.Fatalf("%s: no tick shows a first batch started while the other side's first batch is unserved (prefill window %d, decode window %d); the scenario no longer drives the picture", name, prefillWindow, decodeWindow)
	}
}

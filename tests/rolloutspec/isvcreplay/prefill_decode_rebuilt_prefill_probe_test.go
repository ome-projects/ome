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

// rebuiltPrefillScenario is the whole-service pairing-protocol change the
// gate probe reads with the two sides on different mechanisms: 8 prefill
// rebuilt one at a time beside 4 decode surging one at a time with none
// allowed out of pairing, with the ratio rule on at a tolerance of 5 and
// the decoder named to move first, each rebuilt prefill promoted one
// status write before its pod is counted as serving.
const rebuiltPrefillScenario = "prefill-decode-protocol-change-decoder-surge-waits-for-the-rebuilt-prefill"

// rebuiltPrefillShape is that shape as the probe asks the gates: the
// prefill side on RecreatePod with maxUnavailable 1, the decode side on
// SurgeThenDrain with maxSurge 1 and maxUnavailable 0, the ratio rule at a
// tolerance of 5 and the decoder named first.
var rebuiltPrefillShape = probeShape{
	strategy:    workloadtypes.UpdateStrategyRecreatePod,
	perSide:     map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain},
	budgets:     map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
	start:       "recreate-start",
	already:     "pods-already-out",
	defaults: coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	},
}

// rebuiltPrefillPlan is the plan the ratio rule makes for 8:4 at a
// tolerance of 5 with both sides stepping one: the count each side has
// started after every batch.
var rebuiltPrefillPlan = struct{ engine, decoder []int32 }{
	engine:  []int32{1, 2, 3, 4, 5, 6, 7, 8},
	decoder: []int32{1, 1, 2, 2, 3, 3, 4, 4},
}

// rebuiltTick is one tick as this probe reads it: the batch-step reading
// and the prefill Instances promoted onto version 2 whose pod is not yet
// counted as serving, the publication between a promote and its count.
type rebuiltTick struct {
	probeTick
	uncounted int32
}

// TestPrefillDecodeRebuiltPrefillGateProbe replays the scenario with the
// observer on, records what the production update gate answers each side's
// next start, holds the record to golden/<scenario>.gates, and holds the
// answers to the story with assertDecoderWaitsForThePrefillBatch.
func TestPrefillDecodeRebuiltPrefillGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == rebuiltPrefillScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", rebuiltPrefillScenario)
	}
	var out strings.Builder
	var ticks []rebuiltTick
	observe := func(view replay.TickView) {
		text, answers := describeTick(t, view, rebuiltPrefillShape)
		out.WriteString(text)
		tick := rebuiltTick{probeTick: probeTickOf(view, answers)}
		if ir := view.Replicas[v1beta1.EngineComponent]; ir != nil {
			for _, row := range ir.Status.InstanceStatuses {
				if row.RunningRevision == ir.Status.UpdateRevision && row.ServingPodCount == 0 {
					tick.uncounted++
				}
			}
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
	assertDecoderWaitsForThePrefillBatch(t, tc.name, ticks)
}

// nextBatch is the batch a side's next start belongs to, counted from one:
// the first batch whose mark its started count has not reached.
func nextBatch(marks []int32, started int32) int {
	for b, mark := range marks {
		if mark > started {
			return b + 1
		}
	}
	return len(marks) + 1
}

// assertDecoderWaitsForThePrefillBatch holds the record to the story. At
// every moment a rebuilt prefill is promoted but its pod not yet counted as
// serving, with no decode surge open, the decoder's next surge is admitted
// only when the prefill batch it waits on serves: denied under the Ratio
// gate, naming that batch and its serving count, while the batch has not,
// and admitted once it has. Both moments occur, and the roll ends with
// every Instance promoted.
func assertDecoderWaitsForThePrefillBatch(t *testing.T, name string, ticks []rebuiltTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	waited, opened := 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.uncounted == 0 || pt.open(dec) > 0 || pt.promoted[dec] == 4 {
			continue
		}
		v, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		batch := nextBatch(rebuiltPrefillPlan.decoder, pt.started[dec])
		need := rebuiltPrefillPlan.engine[batch-2]
		if pt.promoted[eng] >= need {
			opened++
			if !v.allowed {
				t.Errorf("tick %d: %d prefill serve version 2, so the decoder's surge of batch %d must open; got gate=%s reason=%q", pt.tick, pt.promoted[eng], batch, v.gate, v.reason)
			}
			continue
		}
		waited++
		want := fmt.Sprintf("decoder batch %d waits for engine batch %d to serve (%d of %d serving)", batch, batch-1, pt.promoted[eng], need)
		if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != want {
			t.Errorf("tick %d: a rebuilt prefill is promoted but not yet counted, and only %d of the %d prefill of batch %d serve; the decoder's surge must wait with %q; got allowed=%v gate=%s reason=%q", pt.tick, pt.promoted[eng], need, batch-1, want, v.allowed, v.gate, v.reason)
		}
	}
	if waited < 2 || opened < 1 {
		t.Fatalf("%s: the scenario no longer drives the pictures (waited %d, opened %d)", name, waited, opened)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 8 || last.promoted[dec] != 4 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 8 and decode %d of 4", name, last.promoted[eng], last.promoted[dec])
	}
}

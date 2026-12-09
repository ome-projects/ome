package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// partitionScenario is the whole-service 8 prefill beside 8 decode timeline
// with a partition of 2 on the prefill side, both sides rolled one Instance
// at a time under RecreatePod.
const partitionScenario = "prefill-decode-recreate-partition-holds-two-prefill"

// partitionShape is that scenario's shape for the gate probe: a step of one
// on each side, declared as each side's own maxUnavailable. The probe's
// replica copies carry the prefill side's partition as the projection
// stamped it, which is what the batch step reads.
var partitionShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
}

// TestPrefillDecodePartitionGateProbe is TestPrefillDecodeRecreateGateProbe
// for the partitioned shape: it replays the scenario with the observer on,
// records what the production update gate answers each side's next start,
// holds the record to golden/<scenario>.gates, and holds the answers to the
// batch step's reading of a partitioned member with
// assertPartitionedBatchStep.
func TestPrefillDecodePartitionGateProbe(t *testing.T) {
	var tc loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == partitionScenario {
			tc = candidate
		}
	}
	if tc.scenario == nil {
		t.Fatalf("scenario %s is not in the corpus", partitionScenario)
	}
	var out strings.Builder
	var ticks []probeTick
	observe := func(view replay.TickView) {
		text, verdicts := describeTick(t, view, partitionShape)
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
		t.Fatalf("the probe changed the trace of %s", partitionScenario)
	}
	gates := filepath.Join("golden", partitionScenario+".gates")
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
			t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", partitionScenario, gates, recorded, out.String())
		}
	}
	assertPartitionedBatchStep(t, ticks)
}

// assertPartitionedBatchStep holds the record to the batch step on a
// member whose partition holds 2 of its 8 Instances: its batches cover the
// 6 the roll may move. While a decode batch serves and the prefill batch
// beside it is still starting, the decode side's next start waits for it
// and the hold names the prefill side's movable count. Once the 6 movable
// prefill Instances serve, the prefill side is done: the decode side's
// seventh and eighth starts are admitted, nothing waits for a seventh
// prefill batch, and the roll reaches 8 of 8 decode beside 6 of 8 prefill.
func assertPartitionedBatchStep(t *testing.T, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	waits, admitted := 0, 0
	var last probeTick
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		last = pt
		ps, pp, ds, dp := pt.started[eng], pt.promoted[eng], pt.started[dec], pt.promoted[dec]
		if ps > 6 {
			t.Errorf("tick %d: %d prefill Instances started; the partition lets the roll move 6", pt.tick, ps)
		}
		decoder, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		switch {
		case ds == dp && pp < ds && ds <= 6:
			// The decode batch serves and the prefill batch beside it is
			// still starting: the decode side waits for it.
			waits++
			want := fmt.Sprintf("decoder batch %d waits for engine batch %d to serve (%d of %d serving, 6 of 8 movable)", ds+1, ds, pp, ds)
			if decoder.allowed || decoder.gate != v1beta1.RolloutHoldGateRatio || decoder.reason != want {
				t.Errorf("tick %d: the decode side's next start must wait for prefill batch %d under the Ratio gate with the reason %q; got allowed=%v gate=%s reason=%q", pt.tick, ds, want, decoder.allowed, decoder.gate, decoder.reason)
			}
		case pp == 6 && ds == dp && ds < 8:
			// The prefill side is done: the decode side's next start is
			// admitted without waiting for a seventh prefill batch.
			admitted++
			if !decoder.allowed {
				t.Errorf("tick %d: with the 6 movable prefill Instances serving and %d decode serving, the decode side's next start must be admitted; got gate=%s reason=%q", pt.tick, dp, decoder.gate, decoder.reason)
			}
		}
	}
	if waits == 0 || admitted == 0 {
		t.Fatalf("the scenario no longer drives the pictures the rule is held to (decode waits %d, admitted past the prefill side %d)", waits, admitted)
	}
	if last.promoted[dec] != 8 || last.promoted[eng] != 6 {
		t.Fatalf("the roll ended at %d of 8 decode beside %d of 8 prefill; want 8 and 6 with 2 prefill held", last.promoted[dec], last.promoted[eng])
	}
}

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

// scaledUpAtThePushScenario is the whole-service roll the gate probe reads
// with a scale-up landing right after the push: 6 prefill beside 2 decode
// behind 2 routers, every side surging one at a time in one rollingUpdate
// group at a tolerance of 10, scaled to 7 prefill and 3 decode before any
// replacement exists.
const scaledUpAtThePushScenario = "prefill-decode-surge-six-two-ratio-scaled-to-seven-three-at-the-push"

// scaledUpSurgeShape is that scenario's shape with the operator's settings:
// each side declares a maxSurge of 1 and no Instance out of rotation, the
// ratio rule is on at the configured default tolerance of 5 (the group's
// own 10 wins), and the decoder is named as the side that moves first.
var scaledUpSurgeShape = probeShape{
	strategy: workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1, v1beta1.RouterComponent: 1},
	declared: true,
	start:    "surge-start",
	already:  "surges-already-open",
	defaults: coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	},
}

// countsAtThePush are the Instance counts the push found on each side;
// the Instances a scale-up adds are not moves the roll admitted and are
// left out of the lead the operator reads.
var countsAtThePush = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 2}

// scaledUpTick is one tick as this probe reads it: the batch-step reading
// plus, per side, the Instances the push found that serve version 2.
type scaledUpTick struct {
	probeTick
	promotedAtThePush map[v1beta1.ComponentType]int32
}

// TestPrefillDecodeSurgeScaledUpGateProbe replays the scaled-up roll with
// the observer on, records what the production update gate answers each
// side's next start, holds the record to golden/<scenario>.gates, and holds
// the answers to the lockstep with assertScaleUpKeepsTheLockstep.
func TestPrefillDecodeSurgeScaledUpGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == scaledUpAtThePushScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", scaledUpAtThePushScenario)
	}
	shape := scaledUpSurgeShape
	var out strings.Builder
	var ticks []scaledUpTick
	observe := func(view replay.TickView) {
		text, answers := describeTick(t, view, shape)
		out.WriteString(text)
		pt := scaledUpTick{probeTick: probeTickOf(view, answers), promotedAtThePush: map[v1beta1.ComponentType]int32{}}
		for c, n := range countsAtThePush {
			ir := view.Replicas[c]
			if ir == nil {
				continue
			}
			for _, row := range ir.Status.InstanceStatuses {
				if row.Index < n && row.RunningRevision == ir.Status.UpdateRevision {
					pt.promotedAtThePush[c]++
				}
			}
		}
		ticks = append(ticks, pt)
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
	assertScaleUpKeepsTheLockstep(t, tc.name, ticks)
}

// assertScaleUpKeepsTheLockstep holds the record to the lockstep an operator
// reads on the Instances the push found. On every tick with the run
// pinned, the decode side's share of those Instances on version 2 leads the
// prefill side's by at most the tolerance of 10 points plus one decode step
// (one of two). After the scale the decode side's first replacement is held
// under the Ratio gate, naming the prefill batch it waits for, until three
// prefill Instances serve version 2 (the new one among them), and is
// admitted on the first tick they do; the prefill side's sixth start waits
// for the second decode replacement to serve first; and the roll ends with
// 7 prefill and 3 decode on version 2.
//
// The prefill side's own lead is reported, not held: the plan counts the
// Instance a scale-up adds as that side's progress, so with the decode
// side's new Instance already on version 2 the prefill side takes two of
// the Instances the push found before the decode side takes its first, a
// lead of 33 points against the tolerance and one prefill step of 17, for
// as long as the first decode replacement takes to serve. Whether a
// scale-up's Instances should count as progress is an open behaviour
// choice; the record keeps the picture visible until it is made.
func assertScaleUpKeepsTheLockstep(t *testing.T, name string, ticks []scaledUpTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	heldForPrefill, admitted, heldFirstSide := 0, 0, 0
	worstPrefillLead, worstPrefillLeadTick := 0.0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		decShare := float64(pt.promotedAtThePush[dec]) / float64(countsAtThePush[dec])
		engShare := float64(pt.promotedAtThePush[eng]) / float64(countsAtThePush[eng])
		if lead := decShare - engShare; lead > 0.10+0.5+1e-9 {
			t.Errorf("tick %d: the decode side has %d of 2 Instances the push found on version 2 while the prefill side has %d of 6, a lead of %.0f points against the tolerance of 10 plus one step of 50", pt.tick, pt.promotedAtThePush[dec], pt.promotedAtThePush[eng], lead*100)
		}
		if lead := engShare - decShare; lead > worstPrefillLead {
			worstPrefillLead, worstPrefillLeadTick = lead, pt.tick
		}
		if pt.desired[eng] != 7 {
			continue
		}
		decoder, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		engine, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		switch {
		case pt.promotedAtThePush[dec] == 0 && pt.open(dec) == 0 && pt.promoted[eng] < 3:
			heldForPrefill++
			if decoder.allowed || decoder.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(decoder.reason, "waits for engine batch") {
				t.Errorf("tick %d: with %d prefill on version 2 the decode side's first replacement must wait for the prefill batch under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, pt.promoted[eng], decoder.allowed, decoder.gate, decoder.reason)
			}
		case pt.promotedAtThePush[dec] == 0 && pt.open(dec) == 0 && pt.promoted[eng] == 3 && pt.open(eng) == 0:
			admitted++
			if !decoder.allowed {
				t.Errorf("tick %d: with three prefill on version 2 the decode side's first replacement must be admitted; got gate=%s reason=%q", pt.tick, decoder.gate, decoder.reason)
			}
		}
		if pt.promoted[eng] == 5 && pt.open(eng) == 0 && pt.promoted[dec] == 2 && pt.open(dec) == 0 {
			heldFirstSide++
			if engine.allowed || engine.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(engine.reason, "waits for decoder batch 6 to serve first") {
				t.Errorf("tick %d: with five prefill and two decode on version 2 the prefill side's next start must wait for the second decode replacement to serve first; got allowed=%v gate=%s reason=%q", pt.tick, engine.allowed, engine.gate, engine.reason)
			}
			if !decoder.allowed {
				t.Errorf("tick %d: with five prefill on version 2 the decode side's second replacement must be admitted; got gate=%s reason=%q", pt.tick, decoder.gate, decoder.reason)
			}
		}
	}
	t.Logf("%s: on the Instances the push found the prefill side's worst lead over the decode side is %.0f points, at tick %d", name, worstPrefillLead*100, worstPrefillLeadTick)
	if heldForPrefill == 0 || admitted == 0 || heldFirstSide == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (decode held for the prefill batch %d, admitted at three prefill %d, prefill held for the decode's second replacement %d)", name, heldForPrefill, admitted, heldFirstSide)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 7 || last.promoted[dec] != 3 || last.desired[eng] != 7 || last.desired[dec] != 3 {
		t.Errorf("%s: the roll must end with 7 prefill and 3 decode on version 2, got prefill %d of %d and decode %d of %d", name, last.promoted[eng], last.desired[eng], last.promoted[dec], last.desired[dec])
	}
}

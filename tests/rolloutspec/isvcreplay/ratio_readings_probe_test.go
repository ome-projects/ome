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
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// toleranceTwentyRules are the operator settings the ratio-reading walks run
// under: the ratio rule at a tolerance of 20 and the decoder named as the
// side that moves first inside every batch.
var toleranceTwentyRules = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(20)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// ratioReadingWalk is one scenario written for the three readings: its
// shape as the gate reads it, each side's count and step, and whether it
// changes the pairing protocol, which puts the drain gate on the record.
type ratioReadingWalk struct {
	name           string
	shape          mixedShape
	counts         map[v1beta1.ComponentType]int32
	protocolChange bool
}

// ratioReadingWalks are the three walks: a 12:8 pair rebuilt three and two
// at a time with a slow decoder, an 8:8 pair patched in place two at a
// time with a slow decoder, and a 12:8 pair surging through a protocol
// change, all at a tolerance of 20 with the decoder first.
var ratioReadingWalks = []ratioReadingWalk{
	{
		name: "prefill-decode-recreate-twelve-eight-ratio-tolerance-twenty-slow-decode",
		shape: mixedShape{
			strategies:  sameStrategy(workloadtypes.UpdateStrategyRecreatePod),
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2},
			defaults:    toleranceTwentyRules,
		},
		counts: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 12, v1beta1.DecoderComponent: 8},
	},
	{
		name: "prefill-decode-in-place-eight-eight-ratio-tolerance-twenty-slow-decode",
		shape: mixedShape{
			strategies:  sameStrategy(workloadtypes.UpdateStrategyInPlaceIfPossible),
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2},
			defaults:    toleranceTwentyRules,
		},
		counts: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 8, v1beta1.DecoderComponent: 8},
	},
	{
		name: "prefill-decode-surge-twelve-eight-protocol-change-ratio-tolerance-twenty",
		shape: mixedShape{
			strategies:  sameStrategy(workloadtypes.UpdateStrategySurgeThenDrain),
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 0, v1beta1.DecoderComponent: 0},
			defaults:    toleranceTwentyRules,
		},
		counts:         map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 12, v1beta1.DecoderComponent: 8},
		protocolChange: true,
	},
}

func sameStrategy(s workloadtypes.UpdateStrategyType) map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType {
	return map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{v1beta1.EngineComponent: s, v1beta1.DecoderComponent: s}
}

// servingPodFact is one serving pod as the drain check reads it: its side,
// Instance, protocol and whether it runs the side's target revision.
type servingPodFact struct {
	name     string
	side     v1beta1.ComponentType
	index    int32
	protocol string
	onTarget bool
}

// ratioProbeTick is one tick as the ratio-reading probe reads it: the
// batch-step reading, the drain gate's answers, the readings' own picture
// and the serving pods.
type ratioProbeTick struct {
	probeTick
	drains  []drainAnswer
	reading tickReading
	serving []servingPodFact
}

// TestRatioReadingsGateProbe replays the three walks with the observer on,
// records what the production update gate answers each side's next start
// and, on the protocol change, what the drain gate answers every old pod
// beside a serving replacement, holds the record to golden/<scenario>.gates,
// and holds the answers to the readings: no admitted start puts the started
// picture past N's bound or P's allowance, no admitted drain leaves a
// serving Instance without a partner on its protocol, and the walk is the
// decoder-first one the scenario stages.
func TestRatioReadingsGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range ratioReadingWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		walk := walk
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []ratioProbeTick
			watch := newRatioWatch(tc.scenario)
			observe := func(view replay.TickView) {
				text, answers, drains := describeMixedTick(t, view, walk.shape)
				out.WriteString(text)
				reading, _ := watch.read(view)
				ticks = append(ticks, ratioProbeTick{probeTick: probeTickOf(view, answers), drains: drains, reading: reading, serving: servingPodFacts(view)})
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
				t.Fatalf("the probe changed the trace of %s", walk.name)
			}
			gates := filepath.Join("golden", walk.name+".gates")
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
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", walk.name, gates, recorded, out.String())
				}
			}
			assertAdmittedStartsKeepTheReadings(t, walk.name, ticks)
			assertDecoderFirstBatches(t, walk, ticks)
			if walk.protocolChange {
				assertAdmittedDrainsKeepAPartner(t, walk.name, ticks)
			}
		})
	}
}

// servingPodFacts lists the serving pods of both sides.
func servingPodFacts(view replay.TickView) []servingPodFact {
	var out []servingPodFact
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		target := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
		for _, pod := range view.Pods[c] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || !servingPod(pod) {
				continue
			}
			out = append(out, servingPodFact{
				name: pod.Name, side: c, index: index,
				protocol: pod.Labels[query.LabelPairingProtocol],
				onTarget: pod.Labels[query.LabelRevisionHash] == target,
			})
		}
	}
	return out
}

// assertAdmittedStartsKeepTheReadings holds every start the gate admits to
// N and P: with one more Instance of that side started, the started lead
// stays within the tolerance plus one step and the new version stays within
// its allowance of the fleet line.
func assertAdmittedStartsKeepTheReadings(t *testing.T, name string, ticks []ratioProbeTick) {
	t.Helper()
	admitted := 0
	for _, pt := range ticks {
		if !pt.planRecorded || !pt.reading.applies {
			continue
		}
		for _, c := range pairingSides {
			answer, ok := pt.answer(c, 0)
			if !ok || !answer.allowed {
				continue
			}
			admitted++
			after := map[v1beta1.ComponentType]sideReading{}
			for side, s := range pt.reading.sides {
				after[side] = s
			}
			next := after[c]
			next.started++
			after[c] = next
			if pt.reading.lockstep {
				lead, bound := leadPastBound(after[c], after[pairingPeerOf(c)], *pt.reading.tolerance, "started")
				if lead > bound+1e-9 {
					t.Errorf("tick %d: the gate admits a %s start that puts its started lead at %.1f points, past the tolerance plus one step (%.1f)", pt.tick, c, lead*100, bound*100)
				}
			}
			over, side, allowance := pastTheLine(after[v1beta1.EngineComponent].started, after[v1beta1.DecoderComponent].started, after, pt.reading.tolerance, true)
			if over > float64(allowance)+1e-9 {
				t.Errorf("tick %d: the gate admits a %s start that puts the new version %.1f %s Instances past the line, over the allowance of %d", pt.tick, c, over, sideWords[side], allowance)
			}
		}
	}
	if admitted == 0 {
		t.Fatalf("%s: the gate admitted no start with the plan recorded; the scenario no longer drives the readings", name)
	}
}

// assertDecoderFirstBatches holds the record to the decoder-first walk of
// proportional batches. A decode batch has served when its Instances are
// promoted, or when their replacements serve beside old pods the pairing
// gate keeps, which the batch step does not wait on. The prefill side never
// starts past the mark of the decode batches served; while a decode batch
// is starting the prefill's next start waits for it under the Ratio gate;
// once it serves and the prefill's share of the batch is not started, the
// prefill's next start is admitted; while the prefill batch is in flight
// the decoder's next start waits for it; and the roll ends with every
// Instance of both sides on the new version.
func assertDecoderFirstBatches(t *testing.T, walk ratioReadingWalk, ticks []ratioProbeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pe, pd := walk.shape.steps[eng], walk.shape.steps[dec]
	ne, nd := walk.counts[eng], walk.counts[dec]
	heldForDecoder, admitted, decoderWaits := 0, 0, 0
	var everServed int32
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		ps, pp, ds := pt.started[eng], pt.promoted[eng], pt.started[dec]
		served := pt.promoted[dec]
		for _, d := range pt.drains {
			if d.component == dec && !d.allowed {
				served++
			}
		}
		// A kept pod released before its Instance promotes drops out of the
		// count for a tick; the mark the prefill side was admitted against
		// does not drop with it.
		everServed = max(everServed, served)
		mark := pe * (everServed / pd)
		if ps > mark {
			t.Errorf("tick %d: %d prefill started with %d decode served; the plan allows %d", pt.tick, ps, everServed, mark)
		}
		if ps == ne && ds == nd {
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
		case ds > served && ps == pp:
			heldForDecoder++
			if engine.allowed || engine.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(engine.reason, "waits for decoder batch") {
				t.Errorf("tick %d: with a decode batch starting the prefill side must wait for it under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, engine.allowed, engine.gate, engine.reason)
			}
		case ds == served && ps == pp && ps < mark:
			admitted++
			if !engine.allowed {
				t.Errorf("tick %d: with %d decode served and %d prefill started the prefill side's next start must be admitted; got gate=%s reason=%q", pt.tick, served, ps, engine.gate, engine.reason)
			}
		case ds == served && ps == mark && pp < ps:
			decoderWaits++
			if decoder.allowed || !strings.Contains(decoder.reason, fmt.Sprintf("waits for engine batch %d to serve", served/pd)) {
				t.Errorf("tick %d: with the prefill batch in flight the decoder's next start must wait for it; got allowed=%v gate=%s reason=%q", pt.tick, decoder.allowed, decoder.gate, decoder.reason)
			}
		}
	}
	if heldForDecoder == 0 || admitted == 0 || decoderWaits == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures the rule is held to (held for the decoder %d, admitted %d, decoder waits %d)", walk.name, heldForDecoder, admitted, decoderWaits)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != ne || last.promoted[dec] != nd {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of %d and decode %d of %d", walk.name, last.promoted[eng], ne, last.promoted[dec], nd)
	}
}

// assertAdmittedDrainsKeepAPartner holds every drain the gate admits to T:
// no serving pod that had a serving pod of the other side pairing with it
// before the drain is without one after it. The record must also show the
// gate keeping an old pod at least once, the picture the protocol change
// exists for.
func assertAdmittedDrainsKeepAPartner(t *testing.T, name string, ticks []ratioProbeTick) {
	t.Helper()
	kept, released := 0, 0
	for _, pt := range ticks {
		for _, d := range pt.drains {
			if !d.allowed {
				kept++
				if d.gate != v1beta1.RolloutHoldGatePairing {
					t.Errorf("tick %d: the old pod of %s Instance %d is kept under gate %s, not the Pairing gate: %q", pt.tick, d.component, d.instance, d.gate, d.reason)
				}
				continue
			}
			released++
			var left []servingPodFact
			for _, p := range pt.serving {
				if p.side == d.component && p.index == d.instance && !p.onTarget {
					continue
				}
				left = append(left, p)
			}
			before, after := unpairedPods(pt.serving), unpairedPods(left)
			for _, p := range left {
				if after[p.name] && !before[p.name] {
					t.Errorf("tick %d: the gate admits the drain of %s Instance %d, after which %s (%s, protocol %q) has no partner", pt.tick, d.component, d.instance, p.name, p.side, p.protocol)
				}
			}
		}
	}
	if kept == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the drain gate (kept %d, released %d)", name, kept, released)
	}
}

// unpairedPods names the serving pods with no serving pod of the other side
// whose protocol pairs with theirs.
func unpairedPods(pods []servingPodFact) map[string]bool {
	out := map[string]bool{}
	for _, p := range pods {
		paired := false
		for _, o := range pods {
			if o.side != p.side && protocolsPair(p.protocol, o.protocol) {
				paired = true
				break
			}
		}
		if !paired {
			out[p.name] = true
		}
	}
	return out
}

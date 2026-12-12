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
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A pairing-protocol change must never leave a side below its pairable
// minimum: at every moment at least desired less maxUnavailable of its
// Instances keep a serving pod that some serving pod of the other side can
// pair with. The side that surges first serves its first replacement
// before any pod of the new protocol exists on the other side, so its old
// pod has to stay in rotation until one does.
//
// This file walks such changes end to end. The stand-in stages what the
// gates admit and the probe records what the production update gate and
// the production drain gate answer at every tick. Every walk is held to
// four things: every staged start was admitted by the update gate on the
// tick before it and every pod left rotation only after the drain gate
// allowed it, so the walk is the gates' own; the first old pod the
// surging side keeps beside its serving replacement stays while no pod of
// the new protocol serves on the other side and leaves once one does;
// neither side drops below its pairable minimum, read off the pods the way
// an operator reads it; and the roll ends with every Instance promoted.

// pairableMinimumWalk is one walk: the scenario, the shape of its two sides, the
// surging side whose first old pods the drain gate keeps, and whether the
// walk reaches the moment that lets them leave (a change taken back before
// the other side moves never does).
type pairableMinimumWalk struct {
	scenario string
	shape    mixedShape
	keeper   v1beta1.ComponentType
	released bool
}

// chartRules are the operator's prefill/decode settings as the chart ships
// them: the ratio rule at a tolerance of 5 with no side named first, so
// both sides start a batch together.
func chartRules() coordination.GroupDefaults {
	return ratioRuleWithNoFirstSide()
}

// decoderFirstRules are the ratio rule at a tolerance of 5 with the decoder
// named as the side that moves first inside every batch. The chart names no
// side, so a walk whose decode side moves first names this setting itself.
func decoderFirstRules() coordination.GroupDefaults {
	return coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	}
}

// ratioRuleWithNoFirstSide is the chart's ratio rule with no side named
// first, the setting under which both sides' first starts open together.
func ratioRuleWithNoFirstSide() coordination.GroupDefaults {
	return coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true},
	}
}

// pairableMinimumWalks are the shapes walked: the prefill side rebuilt beside a
// decode side that surges with none allowed out of pairing, at 2 prefill
// beside 6 decode and at the reference 12 prefill beside 8 decode; the
// mirror at 12 prefill surging beside 12 decode rebuilt under a group that
// keeps the ratio with the prefill named first; and the 2 beside 6 change
// taken back the moment its first replacement serves. The three walks whose
// decode side moves first name the decoder as the first side themselves.
var pairableMinimumWalks = []pairableMinimumWalk{
	{
		scenario: "prefill-decode-protocol-change-two-prefill-six-decode-keeps-the-old-decodes",
		shape: mixedShape{
			strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
				v1beta1.EngineComponent:  workloadtypes.UpdateStrategyRecreatePod,
				v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
			},
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
			defaults:    decoderFirstRules(),
		},
		keeper:   v1beta1.DecoderComponent,
		released: true,
	},
	{
		scenario: "prefill-decode-protocol-change-twelve-eight-rebuilt-three-surging-two-keeps-the-old-decodes",
		shape: mixedShape{
			strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
				v1beta1.EngineComponent:  workloadtypes.UpdateStrategyRecreatePod,
				v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
			},
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 0},
			defaults:    decoderFirstRules(),
		},
		keeper:   v1beta1.DecoderComponent,
		released: true,
	},
	{
		scenario: "prefill-decode-protocol-change-surging-prefill-first-twelve-twelve-keeps-the-old-prefill",
		shape: mixedShape{
			strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
				v1beta1.EngineComponent:  workloadtypes.UpdateStrategySurgeThenDrain,
				v1beta1.DecoderComponent: workloadtypes.UpdateStrategyRecreatePod,
			},
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 0, v1beta1.DecoderComponent: 2},
			defaults:    coordination.GroupDefaults{PrefillDecode: coordination.PrefillDecodeRules{FirstSide: v1beta1.EngineComponent}},
		},
		keeper:   v1beta1.EngineComponent,
		released: true,
	},
	{
		scenario: "prefill-decode-protocol-change-two-prefill-six-decode-taken-back-as-the-first-new-decode-serves",
		shape: mixedShape{
			strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
				v1beta1.EngineComponent:  workloadtypes.UpdateStrategyRecreatePod,
				v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
			},
			steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3},
			unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
			defaults:    decoderFirstRules(),
		},
		keeper: v1beta1.DecoderComponent,
	},
}

// pairableMinimumTick is one tick as this probe reads it: the pairing probe's
// reading, each side's update revision, whether a pod in rotation on that
// revision serves, the Instances promoted onto it, the serving pods in
// rotation per Instance, and how many Instances of each side have a pod in
// rotation with a partner on the other side.
type pairableMinimumTick struct {
	pairingTick
	target     map[v1beta1.ComponentType]string
	servesNew  map[v1beta1.ComponentType]bool
	promotedAt map[v1beta1.ComponentType]map[int32]bool
	podsOf     map[v1beta1.ComponentType]map[int32]map[string]bool
	pairable   map[v1beta1.ComponentType]int
}

// TestPrefillDecodeProtocolChangePairableMinimumGateProbe replays every walk with
// the observer on, records what the production update gate answers each
// side's next start and what the production drain gate answers every old
// pod serving beside its replacement, holds the record to
// golden/<scenario>.gates, and holds every walk to the four readings the
// file describes.
func TestPrefillDecodeProtocolChangePairableMinimumGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, c := range loadScenarios(t) {
		byName[c.name] = c
	}
	for _, w := range pairableMinimumWalks {
		w := w
		t.Run(w.scenario, func(t *testing.T) {
			parallelRow(t)
			tc, ok := byName[w.scenario]
			if !ok {
				t.Fatalf("scenario %s is not in the corpus", w.scenario)
			}
			var out strings.Builder
			var ticks []pairableMinimumTick
			observe := func(view replay.TickView) {
				text, answers, drains := describeMixedTick(t, view, w.shape)
				out.WriteString(text)
				pt := pairableMinimumTickOf(view, w.shape, answers, drains)
				fmt.Fprintf(&out, "tick=%d pairable engine=%d decoder=%d\n", view.Tick, pt.pairable[v1beta1.EngineComponent], pt.pairable[v1beta1.DecoderComponent])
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
			assertWalkFollowsTheGates(t, w, ticks)
			assertFirstOldPodsKeptUntilThePeerServesTheNewProtocol(t, w, ticks)
			assertPairableMinimumHeld(t, w, ticks)
			assertRollComplete(t, w, ticks)
		})
	}
}

// pairableMinimumTickOf reads one tick: the pods in rotation per Instance (a
// drain-first side's Instance whose rebuild is open has its old pod out of
// rotation, as the engine deletes it before the replacement exists, while
// the stand-in keeps that pod listed beside the new one), and from them
// whether a pod of each side's update revision serves and how many
// Instances of each side have a partner.
func pairableMinimumTickOf(view replay.TickView, shape mixedShape, answers []gateAnswer, drains []drainAnswer) pairableMinimumTick {
	pt := pairableMinimumTick{
		pairingTick: pairingTick{probeTick: probeTickOf(view, answers), drains: drains},
		target:      map[v1beta1.ComponentType]string{},
		servesNew:   map[v1beta1.ComponentType]bool{},
		promotedAt:  map[v1beta1.ComponentType]map[int32]bool{},
		podsOf:      map[v1beta1.ComponentType]map[int32]map[string]bool{},
		pairable:    map[v1beta1.ComponentType]int{},
	}
	cohorts := map[v1beta1.ComponentType]map[int32]map[string]bool{}
	served := map[v1beta1.ComponentType]map[string]bool{}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		pt.target[c] = ir.Status.UpdateRevision
		targetHash := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
		pt.promotedAt[c] = map[int32]bool{}
		rebuilding := map[int32]bool{}
		for _, row := range ir.Status.InstanceStatuses {
			if row.RunningRevision == ir.Status.UpdateRevision {
				pt.promotedAt[c][row.Index] = true
			}
			if !shape.surges(c) && row.Phase == v1beta1.OMENativeInstanceUpdating {
				rebuilding[row.Index] = true
			}
		}
		pt.podsOf[c] = map[int32]map[string]bool{}
		cohorts[c] = map[int32]map[string]bool{}
		served[c] = map[string]bool{}
		for _, pod := range view.Pods[c] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || !servingPod(pod) {
				continue
			}
			onTarget := pod.Labels[query.LabelRevisionHash] == targetHash
			if rebuilding[index] && !onTarget {
				continue
			}
			if pt.podsOf[c][index] == nil {
				pt.podsOf[c][index] = map[string]bool{}
				cohorts[c][index] = map[string]bool{}
			}
			pt.podsOf[c][index][pod.Name] = true
			cohort := pod.Labels[query.LabelPairingProtocol]
			cohorts[c][index][cohort] = true
			served[c][cohort] = true
			if onTarget {
				pt.servesNew[c] = true
			}
		}
	}
	pairs := func(cohort string, peer map[string]bool) bool {
		if cohort == "" || peer[""] {
			return len(peer) > 0
		}
		return peer[cohort]
	}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		peer := served[pairingPeerOf(c)]
		for _, mine := range cohorts[c] {
			for cohort := range mine {
				if pairs(cohort, peer) {
					pt.pairable[c]++
					break
				}
			}
		}
	}
	return pt
}

// assertWalkFollowsTheGates holds the staging to the gates' answers: a
// start staged on a tick was admitted by the update gate on the tick
// before it, with the starts staged ahead of it on the same tick counted
// as already open, and a pod of the surging side that left rotation was
// allowed to leave by the drain gate on the tick before, whether it was an
// old pod beside its replacement or a replacement the roll target moved
// past. A
// push moves the target and restarts the counts under it, so the tick
// after a push is not read for starts.
func assertWalkFollowsTheGates(t *testing.T, w pairableMinimumWalk, ticks []pairableMinimumTick) {
	t.Helper()
	for i := 1; i < len(ticks); i++ {
		prev, cur := ticks[i-1], ticks[i]
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			if cur.target[c] != prev.target[c] {
				continue
			}
			if fresh := cur.started[c] - prev.started[c]; fresh > 0 {
				for k := int32(0); k < fresh; k++ {
					v, asked := prev.answer(c, k)
					switch {
					case !asked:
						t.Errorf("tick %d: %d %s start(s) are staged but the probe asked the update gate about %d at tick %d; a tick stages at most the side's step", cur.tick, fresh, c, k, prev.tick)
					case !v.allowed:
						t.Errorf("tick %d: a %s start is staged that the update gate denied at tick %d (gate=%s reason=%q)", cur.tick, c, prev.tick, v.gate, v.reason)
					}
				}
			}
			if !w.shape.surges(c) {
				continue
			}
			for index, pods := range prev.podsOf[c] {
				for name := range pods {
					if cur.podsOf[c][index][name] {
						continue
					}
					d, asked := prev.drain(c, index)
					switch {
					case !asked:
						t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate was not asked about it at tick %d; stage the replacement Ready one tick before the old pod leaves", cur.tick, name, c, index, prev.tick)
					case !d.allowed:
						t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate kept it at tick %d (gate=%s reason=%q)", cur.tick, name, c, index, prev.tick, d.gate, d.reason)
					}
				}
			}
		}
	}
}

// assertFirstOldPodsKeptUntilThePeerServesTheNewProtocol holds the record
// to the story: while no pod of the other side serves the keeper's update
// revision, every old pod of the keeper that serves beside its replacement
// is kept under the Pairing gate because the replacement cannot pair yet;
// the first tick a pod of the other side serves it, the same drain is
// admitted. A walk whose change is taken back never reaches the release.
func assertFirstOldPodsKeptUntilThePeerServesTheNewProtocol(t *testing.T, w pairableMinimumWalk, ticks []pairableMinimumTick) {
	t.Helper()
	other := pairingPeerOf(w.keeper)
	kept, released := 0, 0
	keptInstances := map[int32]bool{}
	for _, pt := range ticks {
		for _, d := range pt.drains {
			if d.component != w.keeper {
				continue
			}
			switch {
			case !pt.servesNew[other]:
				kept++
				keptInstances[d.instance] = true
				want := fmt.Sprintf("the replacement %s cannot pair because no serving %s runs cohort", w.keeper, other)
				if d.allowed || d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, want) {
					t.Errorf("tick %d: no %s pod of the new protocol serves, so the old pod of %s %d must stay in rotation under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, other, w.keeper, d.instance, d.allowed, d.gate, d.reason)
				}
			case keptInstances[d.instance]:
				released++
				delete(keptInstances, d.instance)
				if !d.allowed {
					t.Errorf("tick %d: a %s pod of the new protocol serves, so the kept old pod of %s %d may leave; got gate=%s reason=%q", pt.tick, other, w.keeper, d.instance, d.gate, d.reason)
				}
			}
		}
	}
	if kept == 0 || (w.released && released == 0) {
		t.Fatalf("%s: the scenario no longer drives the pictures (kept before the other side served the new protocol %d, released once it did %d)", w.scenario, kept, released)
	}
}

// assertPairableMinimumHeld holds every tick to the pairable minimum of
// each side, its desired count less its own maxUnavailable: at least that
// many of its Instances have a pod in rotation with a partner.
func assertPairableMinimumHeld(t *testing.T, w pairableMinimumWalk, ticks []pairableMinimumTick) {
	t.Helper()
	for _, finding := range pairableMinimumFindings(w, ticks) {
		t.Error(finding)
	}
}

// pairableMinimumFindings is assertPairableMinimumHeld's reading of the
// ticks, returned as the sentences the check fails with.
func pairableMinimumFindings(w pairableMinimumWalk, ticks []pairableMinimumTick) []string {
	var findings []string
	for _, pt := range ticks {
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			minimum := int(pt.desired[c] - w.shape.unavailable[c])
			if pt.pairable[c] < minimum {
				findings = append(findings, fmt.Sprintf("tick %d: %d %s Instance(s) have a partner, below the side's pairable minimum of %d (%d less maxUnavailable %d)", pt.tick, pt.pairable[c], c, minimum, pt.desired[c], w.shape.unavailable[c]))
			}
		}
	}
	return findings
}

func init() {
	declareHeld(pairableMinimumHeld("TestPrefillDecodeProtocolChangePairableMinimumGateProbe", func() []pairableMinimumWalk { return pairableMinimumWalks }))
}

// pairableMinimumHeld is the declaration a probe makes when it holds its
// walks to assertPairableMinimumHeld: the count is of Instances with a
// partner, so it holds the reading under a protocol change too.
func pairableMinimumHeld(probe string, walks func() []pairableMinimumWalk) heldReading {
	return heldReading{
		Reading: readingPairableCapacity, Probe: probe, By: "assertPairableMinimumHeld",
		Counts:  "counts, per side and tick, the Instances whose serving pod has a serving partner it can pair with, against the side's count less its maxUnavailable.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			var out []string
			for _, w := range walks() {
				out = append(out, w.scenario)
			}
			return out
		},
		Refuses: func(t *testing.T) []string {
			for _, w := range walks() {
				if findings := pairableMinimumFindings(w, ticksWithoutDecodePods(t, w)); len(findings) > 0 {
					return findings
				}
			}
			return nil
		},
	}
}

// ticksWithoutDecodePods replays a walk and reads every tick with the
// decode side's pods gone, so no prefill Instance has a partner.
func ticksWithoutDecodePods(t *testing.T, w pairableMinimumWalk) []pairableMinimumTick {
	t.Helper()
	var ticks []pairableMinimumTick
	observeWalk(t, w.scenario, func(view replay.TickView) {
		ticks = append(ticks, pairableMinimumTickOf(withoutPods(view, v1beta1.DecoderComponent), w.shape, nil, nil))
	})
	return ticks
}

// assertRollComplete holds the last tick to every Instance of both sides
// promoted onto its side's update revision.
func assertRollComplete(t *testing.T, w pairableMinimumWalk, ticks []pairableMinimumTick) {
	t.Helper()
	last := ticks[len(ticks)-1]
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if last.promoted[c] != last.desired[c] {
			t.Errorf("%s: the roll must end with every %s Instance promoted, got %d of %d", w.scenario, c, last.promoted[c], last.desired[c])
		}
	}
}

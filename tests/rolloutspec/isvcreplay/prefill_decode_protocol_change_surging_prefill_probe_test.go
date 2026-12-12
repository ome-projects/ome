package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// surgingPrefillProtocolChangeScenario is the whole-service pairing-protocol
// change the gate probe reads with the prefill side surging beside a decode
// side rebuilt one at a time, paused half way: four prefill under
// SurgeThenDrain with none allowed out of pairing, four decode under
// RecreatePod whose pods take 40 seconds to start, the operator's
// prefill/decode rules off.
const surgingPrefillProtocolChangeScenario = "prefill-decode-protocol-change-surging-prefill-waits-for-a-new-decode-after-a-pause"

// surgingPrefillMixedShape is the shape of that scenario: the prefill side
// steps on surges of one and may not go below four pairable Instances, the
// decode side steps on drains of one and may not go below three; no ratio
// plan and no side named first.
var surgingPrefillMixedShape = mixedShape{
	strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
		v1beta1.EngineComponent:  workloadtypes.UpdateStrategySurgeThenDrain,
		v1beta1.DecoderComponent: workloadtypes.UpdateStrategyRecreatePod,
	},
	steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 0, v1beta1.DecoderComponent: 1},
	defaults:    coordination.GroupDefaults{},
}

// surgingPrefillTick is one tick as this probe reads it: the pairing probe's
// reading, whether the rollout was paused when the pass ran, and how many
// Instances of each side had a serving pod with a partner on the other side.
type surgingPrefillTick struct {
	pairingTick
	paused   bool
	pairable map[v1beta1.ComponentType]int
}

// TestPrefillDecodeProtocolChangeSurgingPrefillGateProbe replays the paused
// protocol change with the observer on, records what the production update
// gate answers each side's next start and what the production drain gate
// answers the old pod of every prefill whose replacement serves beside it,
// holds the record to golden/<scenario>.gates, and holds the answers to the
// story with assertSurgingPrefillWaitsForANewDecode.
func TestPrefillDecodeProtocolChangeSurgingPrefillGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == surgingPrefillProtocolChangeScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", surgingPrefillProtocolChangeScenario)
	}
	shape := surgingPrefillMixedShape
	var out strings.Builder
	var ticks []surgingPrefillTick
	observe := func(view replay.TickView) {
		text, answers, drains := describeMixedTick(t, view, shape)
		out.WriteString(text)
		ticks = append(ticks, surgingPrefillTick{
			pairingTick: pairingTick{probeTick: probeTickOf(view, answers), drains: drains},
			paused:      view.Service.Annotations[constants.PausedRolloutAnnotation] != "",
			pairable:    pairableInstancesByComponent(view.Pods),
		})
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
	assertSurgingPrefillWaitsForANewDecode(t, tc.name, ticks)
}

// surgingPrefillPairableFindings reads one tick with the run open against
// the walk's two pairable minimums: all four prefill Instances keep a partner
// and at least three decode Instances do. It returns the sentences
// assertSurgingPrefillWaitsForANewDecode fails with.
func surgingPrefillPairableFindings(pt surgingPrefillTick) []string {
	if !pt.planRecorded {
		return nil
	}
	var findings []string
	if pt.pairable[v1beta1.EngineComponent] < 4 {
		findings = append(findings, fmt.Sprintf("tick %d: %d of 4 prefill Instances have a partner; none may lose its partner during the change", pt.tick, pt.pairable[v1beta1.EngineComponent]))
	}
	if pt.pairable[v1beta1.DecoderComponent] < 3 {
		findings = append(findings, fmt.Sprintf("tick %d: %d decode Instances have a partner; the side's pairable minimum is 3", pt.tick, pt.pairable[v1beta1.DecoderComponent]))
	}
	return findings
}

func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestPrefillDecodeProtocolChangeSurgingPrefillGateProbe", By: "assertSurgingPrefillWaitsForANewDecode",
		Counts:  "counts, per side and tick with the run open, the Instances whose serving pod has a serving partner it can pair with, against four prefill and three decode.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string { return []string{surgingPrefillProtocolChangeScenario} },
		Refuses: func(t *testing.T) []string {
			var findings []string
			observeWalk(t, surgingPrefillProtocolChangeScenario, func(view replay.TickView) {
				broken := withoutPods(view, v1beta1.DecoderComponent)
				findings = append(findings, surgingPrefillPairableFindings(surgingPrefillTick{
					pairingTick: pairingTick{probeTick: probeTickOf(broken, nil)},
					pairable:    pairableInstancesByComponent(broken.Pods),
				})...)
			})
			return findings
		},
	})
}

// pairableInstancesByComponent counts, per pairing Component, the Instances
// with a serving pod that some serving pod of the other side can pair
// with: the two pods carry the same cohort label, or one of them carries
// none. It is the capacity an operator reads as pairable.
func pairableInstancesByComponent(pods map[v1beta1.ComponentType][]*corev1.Pod) map[v1beta1.ComponentType]int {
	cohorts := map[v1beta1.ComponentType]map[int32]map[string]bool{}
	served := map[v1beta1.ComponentType]map[string]bool{}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		cohorts[c] = map[int32]map[string]bool{}
		served[c] = map[string]bool{}
		for _, pod := range pods[c] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || !servingPod(pod) {
				continue
			}
			cohort := pod.Labels[query.LabelPairingProtocol]
			if cohorts[c][index] == nil {
				cohorts[c][index] = map[string]bool{}
			}
			cohorts[c][index][cohort] = true
			served[c][cohort] = true
		}
	}
	pairs := func(cohort string, peer map[string]bool) bool {
		if cohort == "" || peer[""] {
			return len(peer) > 0
		}
		return peer[cohort]
	}
	out := map[v1beta1.ComponentType]int{}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		peer := served[pairingPeerOf(c)]
		for _, mine := range cohorts[c] {
			for cohort := range mine {
				if pairs(cohort, peer) {
					out[c]++
					break
				}
			}
		}
	}
	return out
}

// pairingPeerOf is the other pairing Component.
func pairingPeerOf(c v1beta1.ComponentType) v1beta1.ComponentType {
	if c == v1beta1.EngineComponent {
		return v1beta1.DecoderComponent
	}
	return v1beta1.EngineComponent
}

// assertSurgingPrefillWaitsForANewDecode holds the record to the story.
// While prefill 0's replacement serves beside its old pod and no decoder
// serves pair-v2, under the pause and after it, the drain gate keeps the
// old pod under the Pairing gate because the replacement cannot pair yet;
// the decode side's first rebuild is admitted all the same once the pause
// ends. The first tick a decoder serves pair-v2 the same drain is
// admitted. At every tick every prefill Instance keeps a partner (four
// pairable, the side's desired count less its maxUnavailable of none) and
// at least three decoders do, and the roll ends with both sides promoted.
func assertSurgingPrefillWaitsForANewDecode(t *testing.T, name string, ticks []surgingPrefillTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	keptPaused, keptUnpaused, released := 0, 0, 0
	for _, pt := range ticks {
		for _, finding := range surgingPrefillPairableFindings(pt) {
			t.Error(finding)
		}
		d, asked := pt.drain(eng, 0)
		if !asked {
			continue
		}
		switch {
		case pt.promoted[dec] == 0:
			if pt.paused {
				keptPaused++
			} else {
				keptUnpaused++
			}
			if d.allowed || d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, `the replacement engine cannot pair because no serving decoder runs cohort "pair-v2" yet`) {
				t.Errorf("tick %d (paused=%v): no decoder speaks pair-v2, so old prefill pod 0 must stay in rotation under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, pt.paused, d.allowed, d.gate, d.reason)
			}
			if !pt.paused && pt.started[dec] == 0 {
				v, ok := pt.answer(dec, 0)
				if !ok {
					t.Fatalf("tick %d: the decode side was not asked", pt.tick)
				}
				if !v.allowed {
					t.Errorf("tick %d: the decode side's first rebuild must open beside the kept prefill pod; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
				}
			}
		case pt.promoted[dec] > 0 && pt.promoted[eng] == 0:
			released++
			if !d.allowed {
				t.Errorf("tick %d: a decoder serves pair-v2, so old prefill pod 0 may leave; got gate=%s reason=%q", pt.tick, d.gate, d.reason)
			}
		}
	}
	if keptPaused == 0 || keptUnpaused == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (kept under the pause %d, kept after the pause %d, released once a decoder serves pair-v2 %d)", name, keptPaused, keptUnpaused, released)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 4 || last.promoted[dec] != 4 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 4 and decode %d of 4", name, last.promoted[eng], last.promoted[dec])
	}
}

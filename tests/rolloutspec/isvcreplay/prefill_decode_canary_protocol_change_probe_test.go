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
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A pairing-protocol change under a canary group that lists the engine and
// the decoder is held by the two pairing gates the way a blueGreen group's
// is. This file walks such a change on 4 prefill that surge beside 4 decode
// rebuilt in place and slow to start, through a two-step canary, and holds
// the walk to the four readings of the pairable-minimum walks and to the
// cutover: once the done mark releases the last Instance of each side, the
// decode side's last rebuild waits under the Pairing gate until the last
// prefill's replacement serves the new protocol.
const canaryProtocolChangeScenario = "prefill-decode-canary-protocol-change-keeps-the-old-engine-until-a-new-decoder-serves"

// canaryProtocolChangeWalk is the shape of the scenario under the ratio
// rule with no side named first: the prefill side surging one at a time
// with none allowed out of pairing, the decode side rebuilt one at a time,
// the prefill the side whose old pods the drain gate keeps. The batch step
// paces a canary unit the way it paces a plain roll, so with the decoder
// named first its rebuild would go before the prefill's surge inside every
// batch and the kept old prefill pod of this walk would not arise; with no
// side named both first starts open together and the walk is what the
// gates admit.
var canaryProtocolChangeWalk = pairableMinimumWalk{
	scenario: canaryProtocolChangeScenario,
	shape: mixedShape{
		strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
			v1beta1.EngineComponent:  workloadtypes.UpdateStrategySurgeThenDrain,
			v1beta1.DecoderComponent: workloadtypes.UpdateStrategyRecreatePod,
		},
		steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
		unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 0, v1beta1.DecoderComponent: 1},
		defaults:    ratioRuleWithNoFirstSide(),
	},
	keeper:   v1beta1.EngineComponent,
	released: true,
}

func init() {
	declareHeld(pairableMinimumHeld("TestPrefillDecodeCanaryProtocolChangeGateProbe", func() []pairableMinimumWalk {
		return []pairableMinimumWalk{canaryProtocolChangeWalk}
	}))
}

// canaryCutoverTick is one tick of the walk with the cutover's fact beside
// the pairable-minimum reading: whether a pod of the last prefill Instance,
// the one the done mark releases, serves the prefill's update revision.
type canaryCutoverTick struct {
	pairableMinimumTick
	releasedPrefillServesNew bool
}

// TestPrefillDecodeCanaryProtocolChangeGateProbe replays the walk with the
// observer on, records what the production update gate answers each side's
// next start and what the production drain gate answers every old pod
// serving beside its replacement, holds the record to
// golden/<scenario>.gates, and holds the walk to the pairable-minimum
// readings and to the cutover.
func TestPrefillDecodeCanaryProtocolChangeGateProbe(t *testing.T) {
	w := canaryProtocolChangeWalk
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == w.scenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", w.scenario)
	}
	var out strings.Builder
	var ticks []pairableMinimumTick
	var cutover []canaryCutoverTick
	observe := func(view replay.TickView) {
		text, answers, drains := describeMixedTick(t, view, w.shape)
		out.WriteString(text)
		pt := pairableMinimumTickOf(view, w.shape, answers, drains)
		fmt.Fprintf(&out, "tick=%d pairable engine=%d decoder=%d\n", view.Tick, pt.pairable[v1beta1.EngineComponent], pt.pairable[v1beta1.DecoderComponent])
		ticks = append(ticks, pt)
		cutover = append(cutover, canaryCutoverTick{
			pairableMinimumTick:      pt,
			releasedPrefillServesNew: instanceServesRevision(view.Pods[v1beta1.EngineComponent], 0, pt.target[v1beta1.EngineComponent]),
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
	assertWalkFollowsTheGates(t, w, ticks)
	assertFirstOldPodsKeptUntilThePeerServesTheNewProtocol(t, w, ticks)
	assertPairableMinimumHeld(t, w, ticks)
	assertRollComplete(t, w, ticks)
	assertLastRebuildWaitsForTheReleasedPrefill(t, w.scenario, cutover)
}

// instanceServesRevision reports whether a serving pod of the Instance at
// index runs the revision.
func instanceServesRevision(pods []*corev1.Pod, index int32, revision string) bool {
	hash := query.RevisionHashFromControllerRevisionName(revision)
	for _, pod := range pods {
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == index && servingPod(pod) && pod.Labels[query.LabelRevisionHash] == hash {
			return true
		}
	}
	return false
}

// assertLastRebuildWaitsForTheReleasedPrefill holds the cutover to the
// start-time gate. With three Instances per side promoted and the last pair
// still on the old protocol, the decode side's last rebuild is held under
// the Pairing gate, naming the prefill's pairable minimum of four, while no
// pod of the released prefill Instance serves the new protocol: taking the
// last old decoder out would leave that prefill's old pod with no partner.
// The first tick the prefill's replacement serves, the same rebuild is
// admitted.
func assertLastRebuildWaitsForTheReleasedPrefill(t *testing.T, name string, ticks []canaryCutoverTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	held, admitted := 0, 0
	for _, ct := range ticks {
		if !ct.planRecorded || ct.promoted[eng] != 3 || ct.promoted[dec] != 3 {
			continue
		}
		v, ok := ct.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", ct.tick)
		}
		if !ct.releasedPrefillServesNew {
			held++
			if v.allowed || v.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(v.reason, "below its floor of 4 (desired 4 minus maxUnavailable 0)") {
				t.Errorf("tick %d: no pod of the last prefill serves pair-v2, so the last decode rebuild must wait under the Pairing gate on the prefill's pairable minimum; got allowed=%v gate=%s reason=%q", ct.tick, v.allowed, v.gate, v.reason)
			}
			continue
		}
		admitted++
		if !v.allowed {
			t.Errorf("tick %d: the last prefill's replacement serves pair-v2, so the last decode rebuild may open; got gate=%s reason=%q", ct.tick, v.gate, v.reason)
		}
	}
	if held == 0 || admitted == 0 {
		t.Fatalf("%s: the scenario no longer drives the cutover pictures (held while the last prefill served only pair-v1 %d, admitted once its replacement served %d)", name, held, admitted)
	}
}

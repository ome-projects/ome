package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// One prefill patched in place beside one decoder that surges, no side
// named first, and a pairing-protocol change. On the settled pair both
// sides' next starts look alike to the pairing gate: nothing serves the new
// protocol, so either start leaves no pair for a while. The decoder's surge
// keeps its old pod in rotation until a prefill serves the new protocol, so
// the old pair serves through the change. The prefill's patch takes its
// only pod out of rotation at once, so a patched prefill beside a decoder
// still on the old protocol leaves every request without a pair until the
// decoder's replacement serves. The surge goes first and the patch waits,
// whichever side's pass runs first.
//
// The probe records what the production update gate answers each side's
// next start and what the production drain gate answers the old decode pod
// beside its serving replacement, and holds the walk to five readings:
// every staged start was admitted on the tick before it and the old decode
// pod left rotation only after the drain gate allowed it; the prefill's
// patch is held under the Pairing gate for the decoder's surge on the
// settled pair (the prefill's pass first) and while the surge is open with
// its replacement not yet serving (the decoder's pass first), and admitted
// the first tick a decode pod serves the new protocol; the old decode pod
// is kept while no prefill serves the new protocol and released once one
// does; at no tick do both sides have a pod in rotation without every such
// pod having a partner; and the roll ends with both Instances promoted.
const oneByOneInPlacePrefillScenario = "prefill-decode-protocol-change-one-by-one-in-place-prefill-waits-for-the-decoder"

// oneByOneInPlacePrefillShape is the scenario's shape: the prefill patched
// in place one at a time, the decoder surging one at a time with none
// allowed out of pairing, and no operator rule between them.
var oneByOneInPlacePrefillShape = mixedShape{
	strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
		v1beta1.EngineComponent:  workloadtypes.UpdateStrategyInPlaceIfPossible,
		v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
	},
	steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
	defaults:    coordination.GroupDefaults{},
}

// oneByOneTick is one tick as this probe reads it: the pairing probe's
// reading, each side's update revision, whether a pod in rotation serves
// it, the serving pods in rotation per Instance, and per side how many
// Instances have a pod in rotation and how many of those have a partner.
type oneByOneTick struct {
	pairingTick
	target     map[v1beta1.ComponentType]string
	servesNew  map[v1beta1.ComponentType]bool
	podsOf     map[v1beta1.ComponentType]map[int32]map[string]bool
	inRotation map[v1beta1.ComponentType]int
	partnered  map[v1beta1.ComponentType]int
}

func TestPrefillDecodeProtocolChangeOneByOneInPlacePrefillGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == oneByOneInPlacePrefillScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", oneByOneInPlacePrefillScenario)
	}
	shape := oneByOneInPlacePrefillShape
	var out strings.Builder
	var ticks []oneByOneTick
	observe := func(view replay.TickView) {
		text, answers, drains := describeMixedTick(t, view, shape)
		out.WriteString(text)
		pt := oneByOneTickOf(view, shape, answers, drains)
		fmt.Fprintf(&out, "tick=%d in-rotation engine=%d decoder=%d partnered engine=%d decoder=%d\n", view.Tick,
			pt.inRotation[v1beta1.EngineComponent], pt.inRotation[v1beta1.DecoderComponent], pt.partnered[v1beta1.EngineComponent], pt.partnered[v1beta1.DecoderComponent])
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
	assertOneByOneWalkFollowsTheGates(t, shape, ticks)
	assertOneByOnePatchWaitsForTheSurge(t, ticks)
	assertOneByOneOldDecodePodKeptUntilThePrefillServes(t, ticks)
	assertOneByOneEveryPodInRotationHasAPartnerWhileBothSidesServe(t, ticks)
	assertOneByOneRollComplete(t, ticks)
}

// oneByOneTickOf reads one tick off the pods: an in-place Instance whose
// patch is open has its old pod out of rotation, as the engine takes the
// pod out before the patched one is Ready while the stand-in keeps the
// old pod listed beside the new one; from the pods in rotation, whether a
// pod of each side's update revision serves, how many Instances of each
// side have a pod in rotation, and how many of those have a partner.
func oneByOneTickOf(view replay.TickView, shape mixedShape, answers []gateAnswer, drains []drainAnswer) oneByOneTick {
	pt := oneByOneTick{
		pairingTick: pairingTick{probeTick: probeTickOf(view, answers), drains: drains},
		target:      map[v1beta1.ComponentType]string{},
		servesNew:   map[v1beta1.ComponentType]bool{},
		podsOf:      map[v1beta1.ComponentType]map[int32]map[string]bool{},
		inRotation:  map[v1beta1.ComponentType]int{},
		partnered:   map[v1beta1.ComponentType]int{},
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
		open := map[int32]bool{}
		for _, row := range ir.Status.InstanceStatuses {
			if !shape.surges(c) && row.Phase == v1beta1.OMENativeInstanceUpdating {
				open[row.Index] = true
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
			if open[index] && !onTarget {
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
			pt.inRotation[c]++
			for cohort := range mine {
				if pairs(cohort, peer) {
					pt.partnered[c]++
					break
				}
			}
		}
	}
	return pt
}

// assertOneByOneWalkFollowsTheGates holds the staging to the gates' own
// answers: a start staged on a tick was admitted by the update gate on the
// tick before it, and a pod of the surging side that left rotation was
// allowed to leave by the drain gate on the tick before. The tick after a
// push is not read for starts, as the push restarts the counts.
func assertOneByOneWalkFollowsTheGates(t *testing.T, shape mixedShape, ticks []oneByOneTick) {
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
						t.Errorf("tick %d: %d %s start(s) are staged but the probe asked the update gate about %d at tick %d", cur.tick, fresh, c, k, prev.tick)
					case !v.allowed:
						t.Errorf("tick %d: a %s start is staged that the update gate denied at tick %d (gate=%s reason=%q)", cur.tick, c, prev.tick, v.gate, v.reason)
					}
				}
			}
			if !shape.surges(c) {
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
						t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate was not asked about it at tick %d", cur.tick, name, c, index, prev.tick)
					case !d.allowed:
						t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate kept it at tick %d (gate=%s reason=%q)", cur.tick, name, c, index, prev.tick, d.gate, d.reason)
					}
				}
			}
		}
	}
}

// assertOneByOnePatchWaitsForTheSurge holds the record to the order: on
// every tick of the roll before a decode pod serves the new protocol, the
// prefill's patch is held under the Pairing gate for the decoder's surge,
// on the settled pair as much as with the surge open and its replacement
// still coming up; the decoder's surge is admitted on the settled pair; and
// the patch is admitted on the first tick a decode pod serves the new
// protocol.
func assertOneByOnePatchWaitsForTheSurge(t *testing.T, ticks []oneByOneTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	heldSettled, heldSurgeOpen, admitted := 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded || pt.promoted[eng] == pt.desired[eng] {
			continue
		}
		patch, asked := pt.answer(eng, 0)
		if !asked {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		switch {
		case !pt.servesNew[dec]:
			if patch.allowed || patch.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(patch.reason, "the decoder surges") {
				t.Errorf("tick %d: no decode pod serves the new protocol, so the prefill's patch must wait under the Pairing gate for the decoder's surge; got allowed=%v gate=%s reason=%q", pt.tick, patch.allowed, patch.gate, patch.reason)
			}
			if pt.started[dec] == 0 {
				heldSettled++
				if surge, ok := pt.answer(dec, 0); !ok || !surge.allowed {
					t.Errorf("tick %d: the decoder's surge keeps its old pod serving, so it must be admitted on the settled pair; got gate=%s reason=%q", pt.tick, surge.gate, surge.reason)
				}
			} else {
				heldSurgeOpen++
			}
		case pt.started[eng] == 0:
			admitted++
			if !patch.allowed {
				t.Errorf("tick %d: a decode pod serves the new protocol, so the prefill's patch may run beside the kept old pod; got gate=%s reason=%q", pt.tick, patch.gate, patch.reason)
			}
		}
	}
	if heldSettled == 0 || heldSurgeOpen == 0 || admitted == 0 {
		t.Fatalf("the scenario no longer drives the pictures (held on the settled pair %d, held with the surge open %d, admitted once a decoder serves %d)", heldSettled, heldSurgeOpen, admitted)
	}
}

// assertOneByOneOldDecodePodKeptUntilThePrefillServes holds the record to
// the drain gate's rule: while no prefill pod serves the new protocol the
// old decode pod beside its serving replacement is kept under the Pairing
// gate because the replacement cannot pair yet, and it is released on the
// first tick a prefill pod serves it.
func assertOneByOneOldDecodePodKeptUntilThePrefillServes(t *testing.T, ticks []oneByOneTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	kept, released := 0, 0
	for _, pt := range ticks {
		d, asked := pt.drain(dec, 0)
		if !asked {
			continue
		}
		switch {
		case !pt.servesNew[eng]:
			kept++
			if d.allowed || d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, "the replacement decoder cannot pair because no serving engine runs cohort") {
				t.Errorf("tick %d: no prefill pod serves the new protocol, so the old decode pod must stay in rotation under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, d.allowed, d.gate, d.reason)
			}
		default:
			released++
			if !d.allowed {
				t.Errorf("tick %d: a prefill pod serves the new protocol, so the kept old decode pod may leave; got gate=%s reason=%q", pt.tick, d.gate, d.reason)
			}
		}
	}
	if kept == 0 || released == 0 {
		t.Fatalf("the scenario no longer drives the pictures (kept before the prefill served the new protocol %d, released once it did %d)", kept, released)
	}
}

// assertOneByOneEveryPodInRotationHasAPartnerWhileBothSidesServe is the
// operator's reading of a paired service: on every tick where both sides
// have a pod in rotation, every Instance with a pod in rotation has a
// partner on the other side. The patch's own restart, during which no
// prefill pod is in rotation, is the one moment without a pair.
func assertOneByOneEveryPodInRotationHasAPartnerWhileBothSidesServe(t *testing.T, ticks []oneByOneTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, pt := range ticks {
		if pt.inRotation[eng] == 0 || pt.inRotation[dec] == 0 {
			continue
		}
		for _, c := range []v1beta1.ComponentType{eng, dec} {
			if pt.partnered[c] != pt.inRotation[c] {
				t.Errorf("tick %d: %d %s Instance(s) have a pod in rotation and %d of them a partner; both sides serve, so every pod in rotation must have one", pt.tick, pt.inRotation[c], c, pt.partnered[c])
			}
		}
	}
}

// assertOneByOneRollComplete holds the last tick to both Instances
// promoted onto their side's update revision.
func assertOneByOneRollComplete(t *testing.T, ticks []oneByOneTick) {
	t.Helper()
	last := ticks[len(ticks)-1]
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if last.promoted[c] != last.desired[c] {
			t.Errorf("the roll must end with every %s Instance promoted, got %d of %d", c, last.promoted[c], last.desired[c])
		}
	}
}

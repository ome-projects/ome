package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// decoderFirstProtocolChangeScenario is the whole-service pairing-protocol
// change the gate probe reads with the two sides on different mechanisms:
// two prefill rebuilt one at a time beside two decode that surge one at a
// time with none allowed out of pairing, the decoder named as the side that
// moves first.
const decoderFirstProtocolChangeScenario = "prefill-decode-protocol-change-decoder-first-keeps-the-old-decode"

// mixedShape is a prefill/decode shape whose two sides roll on different
// mechanisms: each side's strategy, its step on its own path (maxUnavailable
// for a drain-first side, maxSurge for a surging one), its own
// maxUnavailable (the pairable minimum the pairing gates hold), and the operator
// defaults the gates run with.
type mixedShape struct {
	strategies  map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType
	steps       map[v1beta1.ComponentType]int32
	unavailable map[v1beta1.ComponentType]int32
	defaults    coordination.GroupDefaults
	startEvents record.EventRecorder
}

// decoderFirstMixedShape is the shape of the scenario above with the
// ratio rule on at a tolerance of 5 and the decoder named to move first.
var decoderFirstMixedShape = mixedShape{
	strategies: map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{
		v1beta1.EngineComponent:  workloadtypes.UpdateStrategyRecreatePod,
		v1beta1.DecoderComponent: workloadtypes.UpdateStrategySurgeThenDrain,
	},
	steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 0},
	defaults: coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
	},
}

// surges reports whether side c of the shape surges.
func (s mixedShape) surges(c v1beta1.ComponentType) bool {
	return s.strategies[c] == workloadtypes.UpdateStrategySurgeThenDrain
}

// patchesInPlace reports whether side c of the shape patches its pods in
// place.
func (s mixedShape) patchesInPlace(c v1beta1.ComponentType) bool {
	return s.strategies[c] == workloadtypes.UpdateStrategyInPlaceIfPossible || s.strategies[c] == workloadtypes.UpdateStrategyInPlaceOnly
}

// TestPrefillDecodeProtocolChangeDecoderFirstGateProbe replays the
// decoder-first protocol change with the observer on, records what the
// production update gate answers each side's next start and what the
// production drain gate answers the old pod of every decoder whose
// replacement serves beside it, holds the record to golden/<scenario>.gates,
// and holds the answers to the story with assertOldDecodeKeptUntilAPrefillServes.
func TestPrefillDecodeProtocolChangeDecoderFirstGateProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == decoderFirstProtocolChangeScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", decoderFirstProtocolChangeScenario)
	}
	shape := decoderFirstMixedShape
	var out strings.Builder
	var ticks []pairingTick
	observe := func(view replay.TickView) {
		text, answers, drains := describeMixedTick(t, view, shape)
		out.WriteString(text)
		ticks = append(ticks, pairingTick{probeTick: probeTickOf(view, answers), drains: drains})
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
	assertOldDecodeKeptUntilAPrefillServes(t, tc.name, ticks)
}

// describeMixedTick renders one tick of the probe for a mixed shape: the
// pods, replicas and group as describeTick renders them, the update gate's
// answer to each side's next start on its own mechanism with 0 to its step
// of starts already taken, and the drain gate's answer on every surging
// Instance whose replacement serves beside its old pod.
func describeMixedTick(t *testing.T, view replay.TickView, shape mixedShape) (string, []gateAnswer, []drainAnswer) {
	t.Helper()
	var b strings.Builder
	var drains []drainAnswer
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		fmt.Fprintf(&b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
		fmt.Fprintf(&b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	}
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	reads := mixedReader(t, view, shape)
	answers := askUpdateGates(t, &b, view, shape, reads, []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent})
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil || !shape.surges(c) {
			continue
		}
		drains = append(drains, askDrainGates(t, &b, view, reads, c, shape.defaults)...)
	}
	return b.String(), answers, drains
}

// askUpdateGates asks the production update gate, member by member, about a
// start on the member's own mechanism with none and then up to its step of
// its own moves open, writes each answer to the record and returns them.
func askUpdateGates(t *testing.T, b *strings.Builder, view replay.TickView, shape mixedShape, reads client.Reader, comps []v1beta1.ComponentType) []gateAnswer {
	t.Helper()
	var answers []gateAnswer
	for _, c := range comps {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		start, already := "recreate-start", "pods-already-out"
		switch {
		case shape.surges(c):
			start, already = "surge-start", "surges-already-open"
		case shape.patchesInPlace(c):
			start = "in-place-start"
		}
		for inFlight := int32(0); inFlight <= shape.steps[c]; inFlight++ {
			inFlightSurge, inFlightUnavail := int32(0), inFlight
			if shape.surges(c) {
				inFlightSurge, inFlightUnavail = inFlight, 0
			}
			allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, view.Service, c,
				ir.Status.CurrentRevision, target, nil, shape.defaults, shape.strategies[c], inFlightSurge, inFlightUnavail)
			answers = append(answers, gateAnswer{component: c, inFlight: inFlight, allowed: allowed, gate: gate, reason: reason})
			answer := "allow"
			if !allowed {
				answer = "deny gate=" + string(gate)
			}
			fmt.Fprintf(b, "tick=%d gate %s %s %s=%d %s reason=%q\n", view.Tick, c, start, already, inFlight, answer, reason)
		}
	}
	return answers
}

// mixedReader is probeReader for a mixed shape: each replica copy carries
// its own side's strategy, its step on that side's path and its own
// maxUnavailable, the way the replica controller reads them off the
// service spec. A replica whose scenario declares an update strategy is
// handed on as the projection wrote it; for a scenario that declares none
// the projection writes none of them and the shape stands in.
func mixedReader(t *testing.T, view replay.TickView, shape mixedShape) client.Reader {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	objs := []client.Object{view.Service.DeepCopy()}
	seen := map[string]bool{}
	for _, cr := range view.Revisions {
		seen[cr.Name] = true
		objs = append(objs, cr.DeepCopy())
	}
	for c, ir := range view.Replicas {
		copy := ir.DeepCopy()
		if _, carried := declaredStrategy(ir); !carried {
			rolling := &v1beta1.RollingUpdate{MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: shape.unavailable[c]}}
			if shape.surges(c) {
				rolling.MaxSurge = &intstr.IntOrString{Type: intstr.Int, IntVal: shape.steps[c]}
			} else {
				rolling.MaxUnavailable = &intstr.IntOrString{Type: intstr.Int, IntVal: shape.steps[c]}
			}
			copy.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyType(shape.strategies[c]), RollingUpdate: rolling}}
		}
		objs = append(objs, copy)
		for _, name := range []string{ir.Status.CurrentRevision, ir.Status.UpdateRevision} {
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			objs = append(objs, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ir.Namespace, Name: name}})
		}
		for _, pod := range view.Pods[c] {
			objs = append(objs, pod.DeepCopy())
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

// assertOldDecodeKeptUntilAPrefillServes holds the record to the story.
// While decoder 0's replacement serves beside its old pod and no prefill
// pod speaks pair-v2, the drain gate keeps the old pod under the Pairing
// gate because the replacement cannot pair yet, and the prefill's first
// rebuild is admitted all the same, since the batch step does not wait on
// an Instance the pairing gate keeps. Once a prefill pod serves pair-v2 the
// same drain is admitted, and the roll ends with both sides promoted.
func assertOldDecodeKeptUntilAPrefillServes(t *testing.T, name string, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	kept, released := 0, 0
	for i, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		d, asked := pt.drain(dec, 0)
		if !asked {
			continue
		}
		v, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		// The ticks are recorded in order; the answers of this tick are
		// read against the pods of the same tick through the recorded
		// start counts: before any prefill has started, no prefill pod
		// speaks pair-v2.
		switch {
		case pt.started[eng] == 0:
			kept++
			if d.allowed || d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`) {
				t.Errorf("tick %d: no prefill speaks pair-v2, so old decode pod 0 must stay in rotation under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, d.allowed, d.gate, d.reason)
			}
			if !v.allowed {
				t.Errorf("tick %d: the prefill's first rebuild must open beside the kept decode pod; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		case pt.promoted[eng] == 0 && i > 0 && ticks[i-1].started[eng] == 1 && d.allowed:
			released++
		}
	}
	if kept == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (kept before any prefill started %d, released once a prefill serves pair-v2 %d)", name, kept, released)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 2 || last.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 2 and decode %d of 2", name, last.promoted[eng], last.promoted[dec])
	}
}

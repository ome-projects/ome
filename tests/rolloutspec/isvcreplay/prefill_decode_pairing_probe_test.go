package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// prefillDecodePairingScenarios are the whole-service pairing-protocol
// change timelines the gate probe reads: six prefill pods beside two
// decode pods, both SurgeThenDrain, every revision carrying its protocol.
var prefillDecodePairingScenarios = []string{
	"prefill-decode-surge-protocol-change-releases-the-kept-decode",
}

// pairingSurgeShape is the prefill/decode surge shape of a protocol change:
// each side steps by the group's default surge budget, a quarter of its
// count rounded up (2 prefill, 1 decode), and declares maxUnavailable 1, so
// the prefill's pair floor is 5 of 6 and the decode's floor of 1 never
// holds a step.
var pairingSurgeShape = probeShape{
	strategy:    workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:     map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1},
	unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1},
	start:       "surge-start",
	already:     "surges-already-open",
}

// pairingTick is one tick as the pairing probe reads it: the batch-step
// reading and the drain gate's answers on the hand-overs in flight.
type pairingTick struct {
	probeTick
	drains []drainAnswer
}

// drainAnswer is the drain gate's answer on one Instance's old pod
// leaving rotation beside its serving replacement.
type drainAnswer struct {
	component v1beta1.ComponentType
	instance  int32
	allowed   bool
	gate      v1beta1.RolloutHoldGate
	reason    string
}

// drain is the drain gate's answer on Instance index of c, if it was asked.
func (pt pairingTick) drain(c v1beta1.ComponentType, index int32) (drainAnswer, bool) {
	for _, d := range pt.drains {
		if d.component == c && d.instance == index {
			return d, true
		}
	}
	return drainAnswer{}, false
}

// TestPrefillDecodePairingGateProbe is TestPrefillDecodeSurgeGateProbe for
// a pairing-protocol change: it replays the scenarios with the observer on,
// records what the production update gate answers a surge start of each
// Component and what the production drain gate answers the old pod of
// every Instance whose replacement already serves beside it, holds the
// record to golden/<scenario>.gates, and holds the answers to the batch
// step's waiver with assertKeptHandOverWaived.
func TestPrefillDecodePairingGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range prefillDecodePairingScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []pairingTick
			observe := func(view replay.TickView) {
				text, verdicts := describeTick(t, view, pairingSurgeShape)
				drainText, drains := describeHandOvers(t, view, pairingSurgeShape)
				out.WriteString(text + drainText)
				ticks = append(ticks, pairingTick{probeTick: probeTickOf(view, verdicts), drains: drains})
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
			assertKeptHandOverWaived(t, name, ticks)
		})
	}
}

// describeHandOvers asks the production drain gate, for each pairing
// Component, about the old pod of every Instance that serves two pods on
// two revisions (a surge whose replacement serves beside its old pod), and
// renders the answers.
func describeHandOvers(t *testing.T, view replay.TickView, shape probeShape) (string, []drainAnswer) {
	t.Helper()
	var b strings.Builder
	var drains []drainAnswer
	reads := probeReader(t, view, shape)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		drains = append(drains, askDrainGates(t, &b, view, reads, c, coordination.GroupDefaults{})...)
	}
	return b.String(), drains
}

// askDrainGates asks the production drain gate, under the given rules, about
// the old pod of every Instance of one Component that serves two pods on two
// revisions, writes each answer to the record and returns them.
func askDrainGates(t *testing.T, b *strings.Builder, view replay.TickView, reads client.Reader, c v1beta1.ComponentType, rules coordination.GroupDefaults) []drainAnswer {
	t.Helper()
	ir := view.Replicas[c]
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	var drains []drainAnswer
	for _, index := range servingReplacementInstances(view.Pods[c], ir.Status.UpdateRevision) {
		source := servingPodsOff(view.Pods[c], index, ir.Status.UpdateRevision)
		allowed, gate, reason := coordination.EvaluatePairingDrain(context.Background(), reads, view.Service, c, target, rules, source)
		drains = append(drains, drainAnswer{component: c, instance: index, allowed: allowed, gate: gate, reason: reason})
		verdict := "allow"
		if !allowed {
			verdict = "deny gate=" + string(gate)
		}
		fmt.Fprintf(b, "tick=%d drain %s instance=%d source=%s %s reason=%q\n", view.Tick, c, index, strings.Join(source, ","), verdict, reason)
	}
	return drains
}

// servingReplacementInstances lists, in order, the Instances of a Component with a
// serving pod on the target revision and a serving pod off it.
func servingReplacementInstances(pods []*corev1.Pod, target string) []int32 {
	onTarget, offTarget := map[int32]bool{}, map[int32]bool{}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || !servingPod(pod) {
			continue
		}
		if pod.Labels[query.LabelRevisionHash] == query.RevisionHashFromControllerRevisionName(target) {
			onTarget[index] = true
		} else {
			offTarget[index] = true
		}
	}
	var out []int32
	for index := range onTarget {
		if offTarget[index] {
			out = append(out, index)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// servingPodsOff names the serving pods of one Instance that are not on the
// target revision: the pods a hand-over takes out of rotation.
func servingPodsOff(pods []*corev1.Pod, index int32, target string) []string {
	var out []string
	for _, pod := range pods {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || idx != index || !servingPod(pod) || pod.Labels[query.LabelRevisionHash] == query.RevisionHashFromControllerRevisionName(target) {
			continue
		}
		out = append(out, pod.Name)
	}
	sort.Strings(out)
	return out
}

// servingPod reports a pod that is Ready and carries the serving gate.
func servingPod(pod *corev1.Pod) bool {
	if !podreadiness.IsPodReady(pod) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == query.ServingConditionType && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// assertKeptHandOverWaived holds the record to the pictures the scenario
// passes through. While the decode's last replacement serves beside its
// old pod and the drain gate keeps that pod for the prefill Instances still
// on the old cohort (a Pairing hold naming the prefill's floor), the
// prefill's next surge waits on the prefill's own unpromoted batch, and on
// nothing else: once four prefill Instances have promoted and no prefill
// batch is open, the surge is admitted rather than held on the decode's
// batch, and once the third batch is open the wait is on that batch alone.
// Later, with every prefill Instance serving the new cohort, the same
// drain is admitted, and the roll ends with both sides promoted.
func assertKeptHandOverWaived(t *testing.T, name string, ticks []pairingTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	keptBehindOwnBatch, keptAndOpen, released := 0, 0, 0
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		d, ok := pt.drain(dec, 1)
		if !ok {
			continue
		}
		v, ok := pt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", pt.tick)
		}
		if !d.allowed && (d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, "below its floor of 5")) {
			t.Errorf("tick %d: old decode pod 1 must be kept for the prefill Instances on the old cohort under the Pairing gate; got gate=%s reason=%q", pt.tick, d.gate, d.reason)
		}
		switch {
		case !d.allowed && pt.started[eng] > pt.promoted[eng] && pt.started[eng]%2 != 0:
			if !v.allowed {
				t.Errorf("tick %d: the prefill must be able to finish its open batch of two, got %s", pt.tick, v.reason)
			}
		case !d.allowed && pt.started[eng] > pt.promoted[eng]:
			keptBehindOwnBatch++
			own := fmt.Sprintf("engine batch %d waits for engine batch %d to serve", pt.started[eng]/2+1, pt.started[eng]/2)
			if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, own) {
				t.Errorf("tick %d: with its own batch unpromoted the prefill's next surge waits on that batch alone (want %q); got allowed=%v gate=%s reason=%q", pt.tick, own, v.allowed, v.gate, v.reason)
			}
		case !d.allowed && pt.started[eng] == 4:
			keptAndOpen++
			if !strings.Contains(d.reason, "engine with 4 pairable serving Instance(s), below its floor of 5") {
				t.Errorf("tick %d: old decode pod 1 must be kept for prefill 4 and 5; got reason=%q", pt.tick, d.reason)
			}
			if !v.allowed {
				t.Errorf("tick %d: the prefill's third batch must open beside the kept decode pod; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		case d.allowed && pt.started[eng] == 6:
			released++
		}
	}
	if keptBehindOwnBatch == 0 || keptAndOpen == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (kept behind the prefill's own batch %d, kept with the third batch open %d, released %d)", name, keptBehindOwnBatch, keptAndOpen, released)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 6 || last.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 6 and decode %d of 2", name, last.promoted[eng], last.promoted[dec])
	}
}

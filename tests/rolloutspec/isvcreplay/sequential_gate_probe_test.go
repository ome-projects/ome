package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// sequentialChainMembers is the order the probe asks about the members of
// a Sequential chain; a Component the scenario does not declare is skipped.
var sequentialChainMembers = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}

// sequentialGateExpectation is one answer the gate must give a member at
// one tick: admitted, or held under the Sequential gate with this reason.
type sequentialGateExpectation struct {
	allowed bool
	reason  string
}

// sequentialGateExpectations are the answers the chain's rule demands of
// the production gate on the ticks that decide each scenario, keyed by
// scenario, tick and member. A tick absent from the table is recorded in
// the golden and held to nothing else.
var sequentialGateExpectations = map[string]map[int]map[v1beta1.ComponentType]sequentialGateExpectation{
	// 12 engines with 2 held on version 1, then 8 decoders, a ten-minute
	// wait between them. The engine rests staged at tick 5; the decoder is
	// held for the wait, measured from the engine's Ready transition, and
	// admitted once the ten minutes have passed.
	"sequential-wait-measured-after-a-staged-engine": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		5: {v1beta1.DecoderComponent: {reason: "Sequential.Soak: decoder waiting out the 10m0s soak after engine"}},
		6: {v1beta1.DecoderComponent: {reason: "Sequential.Soak: decoder waiting out the 10m0s soak after engine"}},
		7: {v1beta1.DecoderComponent: {allowed: true}},
	},
	// 12 engines, 8 decoders with 2 held on version 1, 2 routers. Version
	// 2 rested with the decoder staged and its run open; version 3 is
	// pushed for the decoder and the router at tick 11. Through ticks 11
	// and 12 the decoder's status still records version 2 at its staged
	// shape: the router waits on the decoder, and keeps waiting once the
	// status records version 3 with nothing moved; it starts once the six
	// movable decoders rest on version 3.
	"sequential-router-waits-for-the-decoder-to-record-the-push": {
		11: {v1beta1.RouterComponent: {reason: "Sequential waiting on decoder"}},
		12: {v1beta1.RouterComponent: {reason: "Sequential waiting on decoder"}},
		13: {v1beta1.RouterComponent: {reason: "Sequential waiting on decoder"}},
		15: {v1beta1.RouterComponent: {allowed: true}},
	},
	// The plain-operation chains: the later member is held while the earlier
	// one still has an Instance off the target, and admitted once it serves.
	// 8 decoders then 8 engines, no wait: the engine waits through the
	// decoder's roll (ticks 3 to 18) and starts at 19; the decoder, done,
	// then waits on the engine.
	"sequential-decoder-then-engine-eight-eight-no-wait": {
		3:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		18: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		19: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		35: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// The same chain with the engine surging two at a time: the order holds
	// whatever the engine's own budget.
	"sequential-decoder-then-engine-prefill-surges-two-at-a-time": {
		3:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		18: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		19: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		27: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// 2 decoders then 2 engines under surge, no wait: the engine waits
	// through ticks 3 to 6 and starts at 7.
	"sequential-decoder-then-engine-two-two-no-wait": {
		3:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		6:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		7:  {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		11: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// The same two-and-two chain under RecreatePod: the same ticks.
	"sequential-decoder-then-engine-two-two-recreate-no-wait": {
		3:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		6:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		7:  {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		11: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// 8 decoders then 8 engines with a minute's wait: the engine waits on the
	// decoder's roll, then out the settle time (ticks 19 and 20), and starts
	// at 21.
	"sequential-decoder-then-engine-waits-sixty-seconds": {
		18: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		19: {v1beta1.EngineComponent: {reason: "Sequential.Soak: engine waiting out the 1m0s soak after decoder"}},
		20: {v1beta1.EngineComponent: {reason: "Sequential.Soak: engine waiting out the 1m0s soak after decoder"}},
		21: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// The same chain with a thirty-second wait: the same ticks, the settle
	// time named with its own length.
	"sequential-decoder-then-engine-waits-thirty-seconds": {
		18: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		19: {v1beta1.EngineComponent: {reason: "Sequential.Soak: engine waiting out the 30s soak after decoder"}},
		20: {v1beta1.EngineComponent: {reason: "Sequential.Soak: engine waiting out the 30s soak after decoder"}},
		21: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	// 8 engines then 8 decoders: the decoder waits through the engine's roll
	// and starts at 19; the engine then waits on the decoder.
	"sequential-engine-then-decoder-eight-eight-no-wait": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		18: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		19: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		35: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	// Router, then 8 decoders, then 8 engines: both later members wait on
	// the router (ticks 3 to 6); the decoder starts at 7 while the engine
	// waits on it, and the engine starts at 24 once the decoder serves.
	"sequential-router-then-decoder-then-engine-eight-eight-no-wait": threeMemberChain(7, 24, 40),
	// The same three-member chain at two and two: the decoder starts at 7,
	// the engine at 12.
	"sequential-router-then-decoder-then-engine-two-two-no-wait": threeMemberChain(7, 12, 16),
}

// threeMemberChain is the answers of a router, decoder, engine chain whose
// router rolls first: both later members wait on the router until the
// decoder starts at decoderStart, the engine waits on the decoder until it
// starts at engineStart, and the decoder, done, waits on the engine through
// lastWait.
func threeMemberChain(decoderStart, engineStart, lastWait int) map[int]map[v1beta1.ComponentType]sequentialGateExpectation {
	waitOn := func(member string) sequentialGateExpectation {
		return sequentialGateExpectation{reason: "Sequential waiting on " + member}
	}
	return map[int]map[v1beta1.ComponentType]sequentialGateExpectation{
		3:                {v1beta1.DecoderComponent: waitOn("router"), v1beta1.EngineComponent: waitOn("router")},
		decoderStart - 1: {v1beta1.DecoderComponent: waitOn("router"), v1beta1.EngineComponent: waitOn("router")},
		decoderStart:     {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: waitOn("decoder")},
		engineStart - 1:  {v1beta1.EngineComponent: waitOn("decoder")},
		engineStart:      {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: waitOn("engine")},
		lastWait:         {v1beta1.DecoderComponent: waitOn("engine")},
	}
}

// TestSequentialGateProbe replays the Sequential chain scenarios with the
// observer on and records, after every pass, each member's revision pair,
// the generations its status and its projection were written for, its
// Ready condition with the time it last changed, its rows by phase and
// version, the group's phase, and the answer the production update gate
// gives a RecreatePod start of each member with nothing else in flight.
// The record is held to golden/<scenario>.gates like a trace, and the
// ticks named in sequentialGateExpectations are held to the chain's rule.
//
// The gate measures the wait after readiness on the wall clock, from the
// previous member's Ready transition. The probe moves that transition from
// the replay's clock onto the wall clock, keeping its distance from the
// tick's now, so the gate reads the elapsed time the scenario staged.
func TestSequentialGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	names := make([]string, 0, len(sequentialGateExpectations))
	for name := range sequentialGateExpectations {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			answers := map[int]map[v1beta1.ComponentType]sequentialGateExpectation{}
			observe := func(view replay.TickView) {
				text, got := describeSequentialTick(t, view)
				out.WriteString(text)
				answers[view.Tick] = got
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
			for tick, members := range sequentialGateExpectations[name] {
				for c, want := range members {
					got, ok := answers[tick][c]
					if !ok {
						t.Errorf("tick %d: %s was not asked", tick, c)
						continue
					}
					if got != want {
						t.Errorf("tick %d: %s: the gate answered allowed=%v reason=%q, want allowed=%v reason=%q", tick, c, got.allowed, got.reason, want.allowed, want.reason)
					}
				}
			}
		})
	}
}

// describeSequentialTick renders one tick of the probe and returns the
// gate's answer per member.
func describeSequentialTick(t *testing.T, view replay.TickView) (string, map[v1beta1.ComponentType]sequentialGateExpectation) {
	t.Helper()
	var b strings.Builder
	describeSequentialMembers(&b, view)
	answers := askSequentialGates(t, &b, view, view.Service, "gate")
	return b.String(), answers
}

// describeSequentialMembers writes the tick's clock, each member's revision
// pair, generations, Ready condition, rows and partition, and the group's
// phase.
func describeSequentialMembers(b *strings.Builder, view replay.TickView) {
	start := replay.DefaultOptions().Start
	fmt.Fprintf(b, "tick=%d now=t+%s\n", view.Tick, view.Now.Sub(start))
	for _, c := range sequentialChainMembers {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		fmt.Fprintf(b, "tick=%d %s current=%s update=%s generation=%d observedGeneration=%d parentGeneration=%s ready=%s rows=%s partition=%d\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Generation, ir.Status.ObservedGeneration, ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey],
			readyConditionSummary(ir, start), rowsByPhaseAndVersion(ir), irprojector.IRPartition(ir))
	}
	fmt.Fprintf(b, "tick=%d group %s\n", view.Tick, sequentialGroupSummary(view.Service))
}

// askSequentialGates asks the production update gate for a RecreatePod
// start of each member against the given service copy, writes one line per
// member under the label, and returns the answers.
func askSequentialGates(t *testing.T, b *strings.Builder, view replay.TickView, service *v1beta1.InferenceService, label string) map[v1beta1.ComponentType]sequentialGateExpectation {
	t.Helper()
	reads, service := sequentialProbeReaderWith(t, view, service)
	answers := map[v1beta1.ComponentType]sequentialGateExpectation{}
	for _, c := range sequentialChainMembers {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, service, c,
			ir.Status.CurrentRevision, target, nil, coordination.GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
		answers[c] = sequentialGateExpectation{allowed: allowed, reason: reason}
		answer := "allow"
		if !allowed {
			answer = "deny gate=" + string(gate)
		}
		fmt.Fprintf(b, "tick=%d %s %s recreate-start %s reason=%q\n", view.Tick, label, c, answer, reason)
	}
	return answers
}

// readyConditionSummary renders a replica's Ready condition as
// status(reason,since) with since relative to the scenario start, or none.
func readyConditionSummary(ir *v1beta1.InferenceReplica, start time.Time) string {
	for _, cond := range ir.Status.Conditions {
		if cond.Type != "Ready" {
			continue
		}
		return fmt.Sprintf("%s(%s,t+%s)", cond.Status, cond.Reason, cond.LastTransitionTime.Time.Sub(start))
	}
	return "none"
}

// rowsByPhaseAndVersion counts a replica's rows by phase and running
// revision hash, in key order.
func rowsByPhaseAndVersion(ir *v1beta1.InferenceReplica) string {
	counts := map[string]int{}
	for _, row := range ir.Status.InstanceStatuses {
		counts[string(row.Phase)+"@"+query.RevisionHashFromControllerRevisionName(row.RunningRevision)]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s:%d", k, counts[k]))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}

// sequentialGroupSummary renders the first coordination group's phase,
// composite phase, current and previous Component, and whether the service
// has an active run.
func sequentialGroupSummary(isvc *v1beta1.InferenceService) string {
	run := "run=none"
	if isvc.Status.Rollout != nil && isvc.Status.Rollout.ActiveRun != nil {
		run = "run=active"
	}
	if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) == 0 {
		return "phase=none " + run
	}
	g := isvc.Status.RolloutCoordination.Groups[0]
	current, previous := "nil", "nil"
	if g.CurrentComponent != "" {
		current = string(g.CurrentComponent)
	}
	if g.PreviousComponent != "" {
		previous = string(g.PreviousComponent)
	}
	return fmt.Sprintf("phase=%s composite=%s current=%s previous=%s %s", g.Phase, g.CompositePhase, current, previous, run)
}

// sequentialProbeReader is the live reader the gate consults, and the
// service copy the gate is handed: the service, the replicas as published,
// every pod, and a revision object per revision a replica names. Each
// replica copy keeps the lifecycle the projection wrote, the partition
// included, and names RecreatePod as its strategy, which the projection
// the replay runs does not write. The finish each group's entry records
// and the Ready condition's transition are moved from the replay's clock
// onto the wall clock at the same distance from the tick's now, because
// the gate reads the wait after a member on the wall clock.
func sequentialProbeReader(t *testing.T, view replay.TickView) (client.Reader, *v1beta1.InferenceService) {
	t.Helper()
	return sequentialProbeReaderWith(t, view, view.Service)
}

// The caller chooses the service status and keeps the replicas from this tick.
// A replica can read either side of the service controller's status write.
func sequentialProbeReaderWith(t *testing.T, view replay.TickView, isvc *v1beta1.InferenceService) (client.Reader, *v1beta1.InferenceService) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	wall := time.Now()
	service := isvc.DeepCopy()
	if service.Status.RolloutCoordination != nil {
		for i := range service.Status.RolloutCoordination.Groups {
			if finished := service.Status.RolloutCoordination.Groups[i].MemberFinished; finished != nil {
				finished.At = metav1.NewTime(wall.Add(-view.Now.Sub(finished.At.Time)))
			}
		}
	}
	objs := []client.Object{service}
	seen := map[string]bool{}
	for _, cr := range view.Revisions {
		seen[cr.Name] = true
		objs = append(objs, cr.DeepCopy())
	}
	for c, ir := range view.Replicas {
		copy := ir.DeepCopy()
		if copy.Spec.Lifecycle == nil {
			copy.Spec.Lifecycle = &v1beta1.LifecycleSpec{}
		}
		if copy.Spec.Lifecycle.UpdateStrategy == nil {
			copy.Spec.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{}
		}
		// A strategy the scenario declares stands as the projection wrote it.
		if copy.Spec.Lifecycle.UpdateStrategy.Type == "" {
			copy.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreatePod
		}
		for i := range copy.Status.Conditions {
			cond := &copy.Status.Conditions[i]
			if cond.Type != "Ready" {
				continue
			}
			cond.LastTransitionTime = metav1.NewTime(wall.Add(-view.Now.Sub(cond.LastTransitionTime.Time)))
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
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(), service
}

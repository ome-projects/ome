package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// genCanaryBrokenStableGateWalks are the family walks that stage starts:
// the four crash walks, each an 8-engine service under RecreatePod with one
// allowed down. The kept-key walk starts nothing and needs no record.
var genCanaryBrokenStableGateWalks = []string{
	"gen-canary-broken-stable-service-crash-start-rollback-mid-auto",
	"gen-canary-broken-stable-service-crash-start-rollback-late-manual",
	"gen-canary-broken-stable-service-crash-load-rollback-final-manual",
	"gen-canary-broken-stable-service-crash-load-rollback-final-moved-manual",
}

// Each replacement needs the replica's decision for that engine on the preceding pass.
// The service's group gate must also permit it.
func TestGenCanaryBrokenStableStartsAdmitted(t *testing.T) {
	for _, name := range genCanaryBrokenStableGateWalks {
		tc := scenarioNamed(t, name)
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			shape := referenceShape{
				sides: map[v1beta1.ComponentType]referenceShapeSide{
					v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt(1)},
				},
				order: []v1beta1.ComponentType{v1beta1.EngineComponent},
			}
			startsByTick := genCanaryBrokenStableStarts(t, tc.scenario)
			checkReturn := observeBrokenStableReturns(t, tc.scenario)
			var record strings.Builder
			answersByTick := map[int][]gateAnswer{}
			observe := func(view replay.TickView) {
				checkReturn(view)
				text, pt, _ := describeTickUnderRules(t, view, shape, coordination.GroupDefaults{}, nil)
				record.WriteString(text)
				answersByTick[view.Tick] = pt.answers
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe, CheckRecreateStarts: true})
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
			record.WriteString(genCanaryBrokenStableAdmissions(tc.scenario, startsByTick, answersByTick))
			holdGateRecord(t, filepath.Join("golden", name+".gates"), name, record.String())
			genCanaryBrokenStableHoldStarts(t, name, startsByTick, answersByTick)
		})
	}
}

// genCanaryBrokenStableStart is one staged start that opens an attempt: the
// tick and the row, in timeline order.
type genCanaryBrokenStableStart struct {
	tick  int
	index int32
}

// genCanaryBrokenStableStarts lists, per tick, the staged starts that open
// an attempt: the first of member.recreateStarted and member.surgePodCreated
// per row, until member.readyOnTarget, member.oldPodsGone, member.converged
// or member.recovered closes it. It mirrors the check that reads the record.
func genCanaryBrokenStableStarts(t *testing.T, s *replay.Scenario) map[int][]genCanaryBrokenStableStart {
	t.Helper()
	out := map[int][]genCanaryBrokenStableStart{}
	open := map[int32]bool{}
	for _, step := range s.Timeline {
		for _, e := range step.Events {
			if e.Args.Component != string(v1beta1.EngineComponent) || e.Args.Index == nil {
				continue
			}
			index := *e.Args.Index
			switch e.ID {
			case "member.readyOnTarget", "member.oldPodsGone", "member.converged", "member.recovered":
				delete(open, index)
			case "member.recreateStarted", "member.surgePodCreated":
				if open[index] {
					continue
				}
				if e.ID != "member.recreateStarted" {
					t.Errorf("tick %d: engine %d creates a replacement before its replica admitted the drain", step.Tick, index)
				}
				open[index] = true
				out[step.Tick] = append(out[step.Tick], genCanaryBrokenStableStart{tick: step.Tick, index: index})
			}
		}
	}
	return out
}

// genCanaryBrokenStableAdmissions writes one gate line per staged start, on
// the tick before it, with the starts already granted on that pass: the
// answer the production gate gave for that many in flight.
func genCanaryBrokenStableAdmissions(s *replay.Scenario, starts map[int][]genCanaryBrokenStableStart, answers map[int][]gateAnswer) string {
	var b strings.Builder
	for _, step := range s.Timeline {
		batch, staged := starts[step.Tick]
		if !staged {
			continue
		}
		byFlight := map[int32]gateAnswer{}
		for _, a := range answers[step.Tick-1] {
			if a.component == v1beta1.EngineComponent {
				byFlight[a.inFlight] = a
			}
		}
		for prior, start := range batch {
			answer, asked := byFlight[int32(prior)]
			result := "deny"
			reason := "the group gave no answer"
			if asked {
				result = "allow"
				reason = "the replica selected this engine to drain"
				if !answer.allowed {
					reason = answer.reason
					result = "deny gate=" + string(answer.gate)
				}
			}
			fmt.Fprintf(&b, "tick=%d gate engine recreate-start instance=%d pods-already-out=%d %s reason=%q\n",
				step.Tick-1, start.index, prior, result, reason)
		}
	}
	return b.String()
}

// genCanaryBrokenStableHoldStarts fails a staged start the gate did not
// admit on the pass before, after the starts already granted on that pass.
func genCanaryBrokenStableHoldStarts(t *testing.T, name string, starts map[int][]genCanaryBrokenStableStart, answers map[int][]gateAnswer) {
	t.Helper()
	for tick, batch := range starts {
		byFlight := map[int32]gateAnswer{}
		for _, a := range answers[tick-1] {
			if a.component == v1beta1.EngineComponent {
				byFlight[a.inFlight] = a
			}
		}
		for prior, start := range batch {
			answer, asked := byFlight[int32(prior)]
			if !asked {
				t.Errorf("tick %d: %s starts engine instance %d without a gate answer after %d starts", tick, name, start.index, prior)
				continue
			}
			if !answer.allowed {
				t.Errorf("tick %d: the next tick stages a start of engine instance %d (%d already taken) that the gate held under %s: %s",
					tick-1, start.index, prior, answer.gate, answer.reason)
			}
		}
	}
}

// A returning engine must serve the retained revision before cleanup sees it.
func observeBrokenStableReturns(t *testing.T, scenario *replay.Scenario) replay.TickObserver {
	t.Helper()
	ready, beforeCleanup, rollback := brokenStableReturnTicks(scenario)
	return func(view replay.TickView) {
		component := view.Service.Status.Components[v1beta1.EngineComponent]
		if strings.Contains(scenario.Scenario, "-rollback-final-") && view.Tick == rollback-1 && component.RolloutPhase != v1beta1.RolloutPhasePromoting {
			t.Errorf("tick %d: rollback arrives in %s, want the final drain", view.Tick, component.RolloutPhase)
		}
		if len(ready[view.Tick]) == 0 && view.Tick != beforeCleanup {
			return
		}
		if component.Canary == nil || component.Canary.StableRevisionHash == "" {
			t.Errorf("tick %d: the service has no stable revision to check", view.Tick)
			return
		}
		stable := component.Canary.StableRevisionHash
		for _, index := range ready[view.Tick] {
			checkReturningEngine(t, view, index, stable)
		}
		if view.Tick == beforeCleanup {
			for _, pod := range view.Pods[v1beta1.EngineComponent] {
				if got := pod.Labels[query.LabelRevisionHash]; got != stable {
					t.Errorf("tick %d: pod %s still runs %s before cleanup, want %s", view.Tick, pod.Name, got, stable)
				}
			}
		}
	}
}

func brokenStableReturnTicks(scenario *replay.Scenario) (map[int][]int32, int, int) {
	ready := map[int][]int32{}
	beforeCleanup, rollback := 0, 0
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			switch event.ID {
			case "verb.rollback":
				rollback = tick.Tick
			case "member.readyOnTarget":
				if rollback != 0 && event.Args.Index != nil {
					ready[tick.Tick] = append(ready[tick.Tick], *event.Args.Index)
				}
			case "pod.rejectedGone":
				beforeCleanup = tick.Tick - 1
			}
		}
	}
	return ready, beforeCleanup, rollback
}

func checkReturningEngine(t *testing.T, view replay.TickView, index int32, stable string) {
	t.Helper()
	for _, row := range view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses {
		if row.Index != index {
			continue
		}
		version := query.RevisionHashFromControllerRevisionName(row.RunningRevision)
		if version != stable || row.Phase != v1beta1.OMENativeInstanceReady || row.ServingPodCount != 1 {
			t.Errorf("tick %d: engine %d returned %s on %s with %d serving pods, want one Ready pod on %s", view.Tick, index, row.Phase, version, row.ServingPodCount, stable)
		}
		return
	}
	t.Errorf("tick %d: engine %d has no row after its replacement became Ready", view.Tick, index)
}

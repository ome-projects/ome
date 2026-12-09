package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

var crashGateWalksGenBudget = []string{
	"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-four-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-four-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engines-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-twenty-five-percent-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engines-drain-twenty-five-percent-crash-once-the-roll-runs",
	"gen-budget-four-engines-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-two-at-a-time-crash-once-the-roll-runs",
}

// The replica controller must start each staged replacement on the preceding pass.
func TestGenBudgetCrashGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range crashGateWalksGenBudget {
		tc, ok := byName[walk]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk)
		}
		t.Run(walk, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var prior replay.TickView
			var admitted []int32
			observed := 0
			observe := func(view replay.TickView) {
				step := tc.scenario.Timeline[observed]
				observed++
				checkCrashPodWrites(t, step, prior)
				if err := crashStartAdmitted(step, admitted, prior.Tick); err != nil {
					t.Error(err)
				}
				text, started := describeCrashGateTick(t, view)
				out.WriteString(text)
				prior, admitted = view, started
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe, ObserveReplicaWrites: true})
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
			holdGateRecord(t, filepath.Join("golden", walk+".gates"), walk, out.String())

		})
	}
}

func describeCrashGateTick(t *testing.T, view replay.TickView) (string, []int32) {
	t.Helper()
	var b strings.Builder
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatalf("tick %d: the walk runs no engine", view.Tick)
	}
	fmt.Fprintf(&b, "tick=%d engine pods %s\n", view.Tick, podsByVersion(view.Pods[v1beta1.EngineComponent]))
	fmt.Fprintf(&b, "tick=%d engine replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick,
		query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
		ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	var started []int32
	for line := range strings.SplitSeq(view.ReplicaWrites[v1beta1.EngineComponent].Events, "\n") {
		_, message, found := strings.Cut(line, " event Normal RecreateUpdateStarted ")
		if !found {
			continue
		}
		if !strings.Contains(message, " -> "+ir.Status.UpdateRevision+", incarnation=") {
			t.Fatalf("tick %d: a replacement started for a different revision: %s", view.Tick, message)
		}
		var index int32
		if _, err := fmt.Sscanf(message, "OMENative component=engine instance=%d", &index); err != nil {
			t.Fatalf("tick %d: read the Instance from %q: %v", view.Tick, message, err)
		}
		fmt.Fprintf(&b, "tick=%d gate engine recreate-start instance=%d pods-already-out=%d allow reason=%q\n",
			view.Tick, index, len(started), "")
		started = append(started, index)
	}
	return b.String(), started
}

func crashStartAdmitted(step replay.Tick, allowed []int32, before int) error {
	taken := 0
	for _, event := range step.Events {
		if event.ID != replay.RecreateStarted {
			continue
		}
		if v1beta1.ComponentType(event.Args.Component) != v1beta1.EngineComponent || event.Args.Index == nil {
			return fmt.Errorf("tick %d: a rebuild must name its engine Instance", step.Tick)
		}
		index := *event.Args.Index
		if taken >= len(allowed) || allowed[taken] != index {
			return fmt.Errorf("tick %d starts engine Instance %d. At tick %d the gate admitted %v", step.Tick, index, before, allowed)
		}
		taken++
	}
	return nil
}

// Each staged pod change follows a write by the replica controller on the preceding pass.
func checkCrashPodWrites(t *testing.T, step replay.Tick, prior replay.TickView) {
	t.Helper()
	type change struct {
		kind  string
		index int32
	}
	seen := map[change]bool{}
	for _, event := range step.Events {
		gone := event.ID == "member.capacityLost" && event.Args.Gone
		if !gone && event.ID != "member.surgePodCreated" {
			continue
		}
		if event.Args.Index == nil || event.Args.Component != string(v1beta1.EngineComponent) {
			t.Fatalf("tick %d: %s must name its engine Instance", step.Tick, event.ID)
		}
		key := change{event.ID, *event.Args.Index}
		if seen[key] {
			t.Errorf("tick %d: repeats %s for Instance %d", step.Tick, key.kind, key.index)
		}
		seen[key] = true
		if gone {
			checkCrashDeletes(t, prior, key.index)
		} else {
			checkCrashCreates(t, prior, key.index)
		}
	}
}

func checkCrashDeletes(t *testing.T, prior replay.TickView, index int32) {
	t.Helper()
	writes := prior.ReplicaWrites[v1beta1.EngineComponent]
	count := 0
	for _, pod := range prior.Pods[v1beta1.EngineComponent] {
		if got, ok := query.InstanceIdxFromLabels(pod); !ok || got != index {
			continue
		}
		count++
		if writes.Deleted[pod.UID] == nil {
			t.Errorf("tick %d: replica did not delete %s with UID %s", prior.Tick, pod.Name, pod.UID)
		}
	}
	if count == 0 {
		t.Errorf("tick %d: no old pods for Instance %d", prior.Tick, index)
	}
}

func checkCrashCreates(t *testing.T, prior replay.TickView, index int32) {
	t.Helper()
	const engine = v1beta1.EngineComponent
	ir := prior.Replicas[engine]
	if ir == nil {
		t.Fatalf("tick %d: an engine pod was created before the replica existed", prior.Tick+1)
	}
	hash := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	want := map[string]int32{string(v1beta1.RunnerNameDefault): 1}
	if width := servicePodCount(prior, engine); width > 1 {
		want = map[string]int32{string(v1beta1.RunnerNameLeader): 1, string(v1beta1.RunnerNameWorker): width - 1}
	}
	for _, pod := range prior.ReplicaWrites[engine].Created {
		got, ok := query.InstanceIdxFromLabels(pod)
		if ok && got == index && pod.Labels[query.LabelRevisionHash] == hash {
			want[pod.Labels[query.LabelRunner]]--
		}
	}
	for role, missing := range want {
		if missing != 0 {
			t.Errorf("tick %d: replica creations differ by %d %s pods for Instance %d on %s", prior.Tick, missing, role, index, hash)
		}
	}
}

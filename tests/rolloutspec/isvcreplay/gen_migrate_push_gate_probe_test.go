package isvcreplay_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

type engineStart struct {
	tick  int
	index int32
}

func TestGenMigratePushRecreateStartsFollowTheGate(t *testing.T) {
	for _, walk := range plainOperationWalksGenMigratePush {
		t.Run(walk.name, func(t *testing.T) {
			tc := scenarioNamed(t, walk.name)
			admissions, record := observeMoveRebuilds(t, tc, walk.sides[v1beta1.EngineComponent])
			starts := stagedRebuilds(t, tc)
			if gaps := missingRebuilds(starts, admissions); len(gaps) != 0 {
				t.Fatalf("the replica did not open these rebuilds on the preceding pass: %v", gaps)
			}
			assertGateRecord(t, walk.name, filepath.Join("golden", walk.name+".gates"), record)
		})
	}
}

// A staged drain must have a matching update for the same engine on the preceding replica pass.
func observeMoveRebuilds(t *testing.T, tc loaded, side plainWalkSide) (map[engineStart]bool, string) {
	t.Helper()
	var record strings.Builder
	admitted := map[engineStart]bool{}
	var move copyNodes
	var sawWait bool
	observe := func(v replay.TickView) {
		c := v1beta1.EngineComponent
		strategy, ok := declaredStrategy(v.Replicas[c])
		if !ok || strategy.Type != v1beta1.UpdateStrategyRecreatePod {
			t.Fatalf("tick %d: engine must declare RecreatePod", v.Tick)
		}
		budget := strategy.RollingUpdate
		if budget == nil || budget.MaxSurge == nil || budget.MaxUnavailable == nil || budget.MaxSurge.String() != side.maxSurge || budget.MaxUnavailable.String() != side.maxUnavailable {
			t.Fatalf("tick %d: the engine must declare maxSurge %s and maxUnavailable %s", v.Tick, side.maxSurge, side.maxUnavailable)
		}
		decisions := recordKeptServiceStarts(t, &record, v, strategy.Type)
		for index, allow := range decisions {
			admitted[engineStart{v.Tick, index}] = allow
		}
		sawWait = sawWait || anotherEngineWaits(t, v.Replicas[c], decisions)
		move.observe(t, tc.scenario.Timeline[v.Tick-1].Events, v)
	}
	trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: observe, ObserveReplicaUpdates: true, CheckRecreateStarts: true})
	if err != nil {
		t.Fatal(err)
	}
	if !move.scheduled {
		t.Fatal("the service must observe the move's copy on a different node")
	}
	if !sawWait {
		t.Fatal("the replica must keep an old engine waiting for a rebuild")
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatal(err)
	}
	if trace != string(want) {
		t.Fatal("observing the replica changed the recorded service trace")
	}
	return admitted, record.String()
}

func anotherEngineWaits(t *testing.T, ir *v1beta1.InferenceReplica, decisions map[int32]bool) bool {
	t.Helper()
	for _, row := range publishedStartRows(t, ir) {
		if row.Phase == v1beta1.OMENativeInstanceReady && row.Operation == nil && row.RunningRevision != "" && row.RunningRevision != ir.Status.UpdateRevision && !decisions[row.Index] {
			return true
		}
	}
	return false
}

type copyNodes struct {
	source    string
	index     int32
	scheduled bool
}

func (m *copyNodes) observe(t *testing.T, events []replay.TimelineEvent, v replay.TickView) {
	t.Helper()
	for _, pod := range v.Pods[v1beta1.EngineComponent] {
		if servingPod(pod) && pod.Spec.NodeName == "" {
			t.Fatalf("tick %d: serving pod %s has no node", v.Tick, pod.Name)
		}
	}
	pods := query.BucketPodsByInstanceIdx(v.Pods[v1beta1.EngineComponent])
	for _, e := range events {
		if e.ID != "member.moveCopyCreated" {
			continue
		}
		source := pods[*e.Args.Index]
		if len(source) != 1 || e.Args.FromNode == "" || source[0].Spec.NodeName != e.Args.FromNode {
			t.Fatalf("tick %d: the request must name the node of engine %d", v.Tick, *e.Args.Index)
		}
		m.source, m.index = source[0].Spec.NodeName, *e.Args.Replacement
	}
	if m.source == "" || m.scheduled {
		return
	}
	copyPods := pods[m.index]
	if len(copyPods) != 1 || copyPods[0].Spec.NodeName == "" {
		return
	}
	if copyPods[0].Spec.NodeName == m.source {
		t.Fatalf("tick %d: the copy at index %d is on its source node %s", v.Tick, m.index, m.source)
	}
	m.scheduled = true
}

func stagedRebuilds(t *testing.T, tc loaded) []engineStart {
	t.Helper()
	var drains, starts []engineStart
	for _, pass := range tc.scenario.Timeline {
		for _, event := range pass.Events {
			if event.ID != "member.recreateStarted" && event.ID != "member.surgePodCreated" {
				continue
			}
			if event.Args.Index == nil {
				t.Fatalf("tick %d: the rebuild must name its engine", pass.Tick)
			}
			start := engineStart{pass.Tick, *event.Args.Index}
			if event.ID == "member.recreateStarted" {
				drains = append(drains, start)
			} else {
				starts = append(starts, start)
			}
		}
	}
	count := tc.scenario.Initial.Service.Components["engine"].Replicas
	if len(starts) != int(count) {
		t.Fatalf("saw %d rebuilds for %d engines", len(starts), count)
	}
	if !slices.Equal(starts, drains) {
		t.Fatalf("the engines that start a rebuild %v must also create a replacement on that tick: %v", drains, starts)
	}
	return starts
}

func missingRebuilds(starts []engineStart, admitted map[engineStart]bool) []string {
	var missing []string
	for _, start := range starts {
		if !admitted[engineStart{start.tick - 1, start.index}] {
			missing = append(missing, fmt.Sprintf("engine %d at tick %d", start.index, start.tick))
		}
	}
	return missing
}

func TestGenMigratePushGateProbeCatchesAnUnadmittedStart(t *testing.T) {
	tc := scenarioNamed(t, plainOperationWalksGenMigratePush[0].name)
	admitted, _ := observeMoveRebuilds(t, tc, plainOperationWalksGenMigratePush[0].sides[v1beta1.EngineComponent])
	starts := stagedRebuilds(t, tc)
	first := starts[0]
	delete(admitted, engineStart{first.tick - 1, first.index})
	gaps := missingRebuilds(starts, admitted)
	if len(gaps) != 1 || gaps[0] != fmt.Sprintf("engine %d at tick %d", first.index, first.tick) {
		t.Fatalf("expected one missing decision for the first rebuild, got %v", gaps)
	}
}

// The replica keeps a move waiting when its configuration grants no migration capacity.
func TestGroupedMoveCopyNeedsMigrationCapacity(t *testing.T) {
	tc := scenarioNamed(t, plainOperationWalksGenMigratePush[0].name)
	scenario := *tc.scenario
	scenario.Initial.Config.MigrationAudit = nil
	_, err := replay.Run(t.Context(), &scenario, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "did not start the requested copy") {
		t.Fatalf("expected the replica to keep the requested move waiting, got %v", err)
	}
}

package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// migrationEndScenarios are the scenarios that move an Instance off its
// node and run the move to its end: one whose source pod is deleted the
// ordinary way, one whose source pod stalls on a kubelet that is gone and is
// force-deleted. Each is held to the same end state.
var migrationEndScenarios = []string{
	"T-migrate-complete",
	"T-migrate-force-delete",
}

// TestMigrationPlaysToItsEnd replays each scenario with the observer on
// and holds its last tick to the end state of a finished move: one row,
// at the index the surge was given, Ready on the revision the source ran
// with no operation left on it and its one pod counted serving and
// available; the source's row gone with its pod; and one migration
// record, closed Completed with its completion time stamped and its
// message naming the index the Instance now lives at.
func TestMigrationPlaysToItsEnd(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, name := range migrationEndScenarios {
		scenario, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s not found", name)
		}
		t.Run(name, func(t *testing.T) {
			checkMigrationEnd(t, scenario)
		})
	}
}

// checkMigrationEnd runs one scenario and checks the view of its last tick.
func checkMigrationEnd(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	const sourceIndex, surgeIndex int32 = 0, 1

	if len(last.Rows) != 1 {
		t.Fatalf("tick %d: %d rows, want the surge's alone:\n%+v", last.Tick, len(last.Rows), last.Rows)
	}
	row := last.Rows[0]
	switch {
	case row.Index != surgeIndex:
		t.Fatalf("tick %d: the row left is index %d, want the surge's %d", last.Tick, row.Index, surgeIndex)
	case row.Phase != types.InstancePhaseReady || row.Operation != nil:
		t.Fatalf("tick %d: the surge row reads phase=%s op=%+v, want Ready with no operation", last.Tick, row.Phase, row.Operation)
	case row.RunningRevision == "" || row.TargetRevision != "":
		t.Fatalf("tick %d: the surge row runs %q with target %q, want a running revision and no target", last.Tick, row.RunningRevision, row.TargetRevision)
	case row.PodCount != 1 || row.ServingPodCount != 1 || row.AvailablePodCount != 1:
		t.Fatalf("tick %d: the surge row publishes pods=%d serving=%d available=%d, want 1/1/1",
			last.Tick, row.PodCount, row.ServingPodCount, row.AvailablePodCount)
	}
	if pods := last.Pods[sourceIndex]; len(pods) != 0 {
		t.Fatalf("tick %d: the source still has %d pod(s)", last.Tick, len(pods))
	}
	if pods := last.Pods[surgeIndex]; len(pods) != 1 || pods[0].DeletionTimestamp != nil {
		t.Fatalf("tick %d: the surge has %d pod(s), want one that is not being deleted", last.Tick, len(pods))
	}

	if len(last.Migrations) != 1 {
		t.Fatalf("tick %d: %d migration records, want 1:\n%+v", last.Tick, len(last.Migrations), last.Migrations)
	}
	record := last.Migrations[0]
	switch {
	case record.Phase != types.MigrationPhaseCompleted:
		t.Fatalf("tick %d: the record closed %s (%s), want Completed", last.Tick, record.Phase, record.Message)
	case record.CompletedAt == nil || record.CompletedAt.IsZero():
		t.Fatalf("tick %d: the Completed record carries no completion time", last.Tick)
	case record.SourceInstance != sourceIndex || record.SurgeInstance == nil || *record.SurgeInstance != surgeIndex:
		t.Fatalf("tick %d: the record pairs source=%d surge=%v, want %d and %d",
			last.Tick, record.SourceInstance, record.SurgeInstance, sourceIndex, surgeIndex)
	case record.Message != "migrated to instance=1":
		t.Fatalf("tick %d: the Completed record says %q, want it to name the index the Instance moved to", last.Tick, record.Message)
	}
}

// The old group serves until the move expires on its unready replacement worker.
func TestMigrationWaitNamesTheUnreadyReplacementPod(t *testing.T) {
	const name = "two-gangs-moved-the-node-under-a-replacement-worker-stops-before-the-worker-is-ready"
	var scenario *replay.Scenario
	for _, tc := range loadScenarios(t) {
		if tc.name == name {
			scenario = tc.scenario
		}
	}
	if scenario == nil {
		t.Fatalf("scenario %s not found", name)
	}
	const leader, worker = "svc-a-engine-2-leader-0", "svc-a-engine-2-worker-0"
	want := map[int]string{
		2: "surge allocated; waiting for surge pods",
		3: "surge allocated; waiting for surge pods",
		4: "0 of 2 replacement pods Available; waiting on pods " + leader + ", " + worker + " to be Ready",
		5: "0 of 2 replacement pods Available; waiting on pod " + worker + " to be Ready",
		6: "1 of 2 replacement pods Available; waiting on pod " + worker + " to be Ready",
		7: "1 of 2 replacement pods Available; waiting on pod " + worker + " to be Ready",
		8: "deadline exceeded in phase SurgePending: 1 of 2 replacement pods Available; waiting on pod " + worker + " to be Ready",
	}
	views := map[int]replay.TickView{}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: func(view replay.TickView) {
		views[view.Tick] = view
	}})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	for tick, message := range want {
		view, ok := views[tick]
		if !ok {
			t.Fatalf("tick %d: no view recorded", tick)
		}
		if len(view.Migrations) != 1 {
			t.Fatalf("tick %d: %d migration records, want 1", tick, len(view.Migrations))
		}
		if got := view.Migrations[0].Message; got != message {
			t.Errorf("tick %d: the record says %q, want %q", tick, got, message)
		}
	}
	for tick := 1; tick <= 8; tick++ {
		view, ok := views[tick]
		if !ok {
			t.Fatalf("tick %d: no view recorded", tick)
		}
		checkOriginalMigrationPods(t, views[1], view)
	}
}

func checkOriginalMigrationPods(t *testing.T, first, current replay.TickView) {
	t.Helper()
	initial, observed := first.Pods[0], current.Pods[0]
	live := query.IndexPodsByName(observed)
	if len(initial) != 2 || len(observed) != len(initial) || len(live) != len(initial) {
		t.Fatalf("tick %d: source group started with %d pods and has %d entries with %d distinct names",
			current.Tick, len(initial), len(observed), len(live))
	}
	for _, original := range initial {
		p := live[original.Name]
		if p == nil || p.UID != original.UID || p.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(p) {
			t.Fatalf("tick %d: original source pod %s cannot serve", current.Tick, original.Name)
		}
		if query.RoutedRunner(original) {
			service := first.Routed[original.Name]
			if service == "" || current.Routed[p.Name] != service {
				t.Errorf("tick %d: source pod %s lost its endpoint in %q", current.Tick, p.Name, service)
			}
		}
	}
}

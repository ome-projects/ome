package replay_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// moveBesideAPushPrefixes name the scenarios in which an operator moves one
// Instance off its node and pushes a new revision, the two overlapping at
// one of six moments, on four single-pod Instances and on two gangs. The
// grouped walks push an annotation under a rolling group.
var moveBesideAPushPrefixes = []string{
	"gen-migrate-",
	"four-instances-surge-one-at-a-time-pushed-as-the-move-",
	"four-instances-surge-one-at-a-time-move-requested-",
	"four-instances-surge-two-at-a-time-pushed-as-the-move-",
	"four-instances-surge-two-at-a-time-move-requested-",
	"four-instances-recreate-one-at-a-time-pushed-as-the-move-",
	"four-instances-recreate-one-at-a-time-move-requested-",
	"four-instances-in-place-one-at-a-time-pushed-as-the-move-",
	"four-instances-in-place-one-at-a-time-move-requested-",
	"two-gangs-surge-one-at-a-time-pushed-as-the-move-",
	"two-gangs-surge-one-at-a-time-move-requested-",
	"two-gangs-recreate-one-at-a-time-pushed-as-the-move-",
	"two-gangs-recreate-one-at-a-time-move-requested-",
	"two-gangs-in-place-one-at-a-time-pushed-as-the-move-",
	"two-gangs-in-place-one-at-a-time-move-requested-",
}

// moveBesideAPushScenarioCount is the number of scenarios the prefixes
// above must select: six moments under each of the seven shapes, less the
// last-Instance moment under a surge of two, which promotes its last pair
// together. Three more walks file the move after the last replacement is
// created, plus the twelve grouped annotation-push walks.
const moveBesideAPushScenarioCount = 56

// All instances serve the pushed revision when the move completes.
// A rollout that fulfils the request keeps the instance at its source index.
func TestMoveBesideAPushPlaysToItsEnd(t *testing.T) {
	var selected []loaded
	for _, tc := range loadScenarios(t) {
		for _, prefix := range moveBesideAPushPrefixes {
			if strings.HasPrefix(tc.name, prefix) {
				selected = append(selected, tc)
				break
			}
		}
	}
	if len(selected) != moveBesideAPushScenarioCount {
		names := make([]string, 0, len(selected))
		for _, tc := range selected {
			names = append(names, tc.name)
		}
		sort.Strings(names)
		t.Fatalf("%d move-beside-a-push scenarios selected, want %d:\n%s", len(selected), moveBesideAPushScenarioCount, strings.Join(names, "\n"))
	}
	for _, tc := range selected {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkMoveBesideAPushEnd(t, tc.scenario)
		})
	}
}

func checkMoveBesideAPushEnd(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var first, last replay.TickView
	service := standInForWalk(scenario)
	seen := false
	observe := func(view replay.TickView) {
		service.observe(view)
		if !seen {
			first, seen = view, true
		}
		last = view
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	// The setup and the push each finish once. Moving the Instance adds no rollout.
	result := service.read()
	if result.err != nil || result.Records != 2 || result.Closes != 2 || len(result.says()) != 0 {
		t.Errorf("the setup and the push must each complete once: read %d records and %d completions, %v, error %v",
			result.Records, result.Closes, result.says(), result.err)
	}
	// The revision the Instances started on; the push must leave every row
	// on one other revision.
	var startRevision string
	for _, row := range first.Rows {
		startRevision = row.RunningRevision
	}
	if startRevision == "" {
		t.Fatalf("tick %d: the first tick shows no running revision to push away from", first.Tick)
	}
	if replicas := int(last.Spec.Replicas); len(last.Rows) != replicas {
		t.Fatalf("tick %d: %d rows, want the replica count %d:\n%+v", last.Tick, len(last.Rows), replicas, last.Rows)
	}
	record := completedMoveRecord(t, last)
	rowAt := rowsOnThePushedRevision(t, last, startRevision)
	if move, ok := movesFinishedByRebuild[scenario.Scenario]; ok {
		checkRebuiltMove(t, last, record, move)
		if _, present := rowAt[move.source]; !present {
			t.Fatalf("tick %d: the rebuilt instance is missing from index %d", last.Tick, move.source)
		}
	} else {
		checkMoveWithACopy(t, last, record, rowAt)
	}
	checkNoStrayPodsOrHolds(t, last, rowAt)
}

func checkMoveWithACopy(t *testing.T, last replay.TickView, record types.MigrationRecord, rowAt map[int32]types.InstanceStatus) {
	t.Helper()
	if record.SurgeInstance == nil {
		t.Fatalf("tick %d: the completed move names no replacement index", last.Tick)
	}
	if want := "migrated to instance=" + strconv.Itoa(int(*record.SurgeInstance)); record.Message != want {
		t.Fatalf("tick %d: the completed move says %q, want %q", last.Tick, record.Message, want)
	}
	// A gang surge rebuilds each gang under the lowest free index, so after
	// the roll the indices the record names need not be where the gangs
	// stand; every other shape keeps the moved Instance at the record's
	// index and leaves the source index empty.
	gangSurge := last.Spec.PodsPerInstance > 1 && last.Spec.MaxSurge != nil
	movedTo := *record.SurgeInstance
	if _, ok := rowAt[movedTo]; !ok && !gangSurge {
		t.Errorf("tick %d: the record says the Instance lives at index %d, and no row stands there", last.Tick, movedTo)
	}
	if _, ok := rowAt[record.SourceInstance]; ok && record.SourceInstance != movedTo && !gangSurge {
		t.Errorf("tick %d: the source index %d the record left still holds a row", last.Tick, record.SourceInstance)
	}
}

// Each walk must finish its single request and record when it completed.
func completedMoveRecord(t *testing.T, last replay.TickView) types.MigrationRecord {
	t.Helper()
	if len(last.Migrations) != 1 {
		t.Fatalf("tick %d: %d migration records, want exactly one:\n%+v", last.Tick, len(last.Migrations), last.Migrations)
	}
	record := last.Migrations[0]
	switch {
	case record.Phase != types.MigrationPhaseCompleted:
		t.Fatalf("tick %d: the record closed %s (%s), want Completed", last.Tick, record.Phase, record.Message)
	case record.CompletedAt == nil || record.CompletedAt.IsZero():
		t.Fatalf("tick %d: the Completed record carries no completion time", last.Tick)
	}
	return record
}

// rowsOnThePushedRevision holds every row of the last tick to be Ready with
// no operation, on one revision other than the start revision, with every
// pod of the Instance counted serving and available; it returns the rows by
// index.
func rowsOnThePushedRevision(t *testing.T, last replay.TickView, startRevision string) map[int32]types.InstanceStatus {
	t.Helper()
	podsPerInstance := last.Spec.PodsPerInstance
	pushed := ""
	rowAt := map[int32]types.InstanceStatus{}
	for _, row := range last.Rows {
		rowAt[row.Index] = row
		if pushed == "" {
			pushed = row.RunningRevision
		}
		switch {
		case row.Phase != types.InstancePhaseReady || row.Operation != nil:
			t.Errorf("tick %d: row %d reads phase=%s op=%+v, want Ready with no operation", last.Tick, row.Index, row.Phase, row.Operation)
		case row.RunningRevision == "" || row.RunningRevision == startRevision || row.RunningRevision != pushed || row.TargetRevision != "":
			t.Errorf("tick %d: row %d runs %q with target %q, want every row on one pushed revision other than %q and no target",
				last.Tick, row.Index, row.RunningRevision, row.TargetRevision, startRevision)
		case row.PodCount != podsPerInstance || row.ServingPodCount != podsPerInstance || row.AvailablePodCount != podsPerInstance:
			t.Errorf("tick %d: row %d publishes pods=%d serving=%d available=%d, want %d of each",
				last.Tick, row.Index, row.PodCount, row.ServingPodCount, row.AvailablePodCount, podsPerInstance)
		}
	}
	return rowAt
}

// checkNoStrayPodsOrHolds holds the last tick to no pod at an index without
// a row, no pod still being deleted, and no hold.
func checkNoStrayPodsOrHolds(t *testing.T, last replay.TickView, rowAt map[int32]types.InstanceStatus) {
	t.Helper()
	for index, pods := range last.Pods {
		if _, ok := rowAt[index]; !ok && len(pods) != 0 {
			t.Errorf("tick %d: index %d has no row and still holds %d pod(s)", last.Tick, index, len(pods))
		}
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				t.Errorf("tick %d: pod %s is still being deleted", last.Tick, pod.Name)
			}
		}
	}
	if len(last.Holds) != 0 {
		t.Errorf("tick %d: %d hold(s) recorded at the end, want none: %+v", last.Tick, len(last.Holds), last.Holds)
	}
}

type moveDuringRebuild struct {
	source     int32
	buildTick  int
	fromNode   string
	leaderNode string
}

var movesFinishedByRebuild = map[string]moveDuringRebuild{
	"gen-migrate-recreate-push-then-move-at-last-old-instance":                      {3, 19, "node-3", "node-4"},
	"recreate-migrate-request-waits":                                                {0, 6, "node-0", "node-1"},
	"four-instances-recreate-one-at-a-time-move-requested-at-the-last-old-instance": {3, 16, "node-3", "node-4"},
	"two-gangs-recreate-one-at-a-time-move-requested-at-the-last-old-gang":          {1, 8, "node-2", "node-4"},
	"two-gangs-in-place-one-at-a-time-move-requested-at-the-last-old-gang":          {1, 8, "node-2", "node-4"},
}

func TestRebuiltPodsCanRunWhereTheWalkBindsThem(t *testing.T) {
	selected := 0
	for _, tc := range loadScenarios(t) {
		move, ok := movesFinishedByRebuild[tc.name]
		if !ok {
			continue
		}
		selected++
		t.Run(tc.name, func(t *testing.T) {
			var created, last replay.TickView
			observe := func(view replay.TickView) {
				if view.Tick == move.buildTick {
					created = view
				}
				last = view
			}
			if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			checkRebuiltMove(t, last, completedMoveRecord(t, last), move)
			checkMovePodPlacement(t, created, last, move.source, move.fromNode)
		})
	}
	if selected != len(movesFinishedByRebuild) {
		t.Fatalf("found %d walks for moves during a rebuild, want %d", selected, len(movesFinishedByRebuild))
	}
}

func checkMovePodPlacement(t *testing.T, created, last replay.TickView, index int32, fromNode string) {
	t.Helper()
	pods := created.Pods[index]
	if len(pods) != int(last.Spec.PodsPerInstance) || len(pods) == 0 {
		t.Fatalf("tick %d has %d rebuilt pods, want %d", created.Tick, len(pods), last.Spec.PodsPerInstance)
	}
	bound := map[string]*corev1.Pod{}
	for _, pod := range last.Pods[index] {
		bound[pod.Name] = pod
	}
	for _, pod := range pods {
		final := bound[pod.Name]
		if final == nil || pod.UID == "" || final.UID != pod.UID {
			t.Fatalf("tick %d: the rebuilt pod %s with UID %s did not survive the move", created.Tick, pod.Name, pod.UID)
		}
		next := final.Spec.NodeName
		if pod.Spec.NodeName != "" || next == "" || next == fromNode {
			t.Fatalf("pod %s was on %q at creation and ended on %q after leaving %s", pod.Name, pod.Spec.NodeName, next, fromNode)
		}
		for name, want := range map[string]bool{fromNode: false, next: true} {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelHostname: name}}}
			got, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
			if err != nil || got != want {
				t.Errorf("tick %d pod %s on node %s: scheduler match=%v, want %v, error=%v", created.Tick, pod.Name, name, got, want, err)
			}
		}
	}
}

func checkRebuiltMove(t *testing.T, last replay.TickView, record types.MigrationRecord, move moveDuringRebuild) {
	t.Helper()
	want := fmt.Sprintf("component=engine instance=%d already left %s and runs on %s; nothing to move", move.source, move.fromNode, move.leaderNode)
	if record.SourceInstance != move.source || record.FromNode != move.fromNode || record.SurgeInstance != nil || record.Message != want {
		t.Fatalf("tick %d: want the move to finish at source %d with message %q, got %+v", last.Tick, move.source, want, record)
	}
}

func TestAMoveFiledAfterCreationCanStillNeedACopy(t *testing.T) {
	cases := map[string]moveDuringRebuild{
		"four-instances-recreate-one-at-a-time-move-requested-after-the-last-pod-is-created": {3, 16, "node-3", "node-4"},
		"two-gangs-recreate-one-at-a-time-move-requested-after-the-last-gang-is-created":     {1, 8, "node-2", "node-4"},
		"two-gangs-in-place-one-at-a-time-move-requested-after-the-last-gang-is-created":     {1, 8, "node-2", "node-4"},
	}
	count := 0
	for _, tc := range loadScenarios(t) {
		move, ok := cases[tc.name]
		if !ok {
			continue
		}
		count++
		t.Run(tc.name, func(t *testing.T) {
			checkMoveAfterCreation(t, tc.scenario, move)
		})
	}
	if count != len(cases) {
		t.Fatalf("found %d walks with requests after creation, want %d", count, len(cases))
	}
}

func checkMoveAfterCreation(t *testing.T, scenario *replay.Scenario, move moveDuringRebuild) {
	t.Helper()
	var created, asked, bound, last replay.TickView
	observe := func(view replay.TickView) {
		switch view.Tick {
		case move.buildTick:
			created = view
		case move.buildTick + 1:
			asked = view
		case move.buildTick + 2:
			bound = view
		}
		last = view
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	if len(created.Migrations) != 0 || len(asked.Migrations) != 1 || asked.Migrations[0].FromNode != move.fromNode {
		t.Fatalf("expected the move off %s after creation, got %v then %v", move.fromNode, created.Migrations, asked.Migrations)
	}
	onSource := map[string]*corev1.Pod{}
	for _, pod := range bound.Pods[move.source] {
		if pod.Spec.NodeName == move.fromNode {
			onSource[pod.Name] = pod
		}
	}
	if len(onSource) != 1 {
		t.Fatalf("tick %d has %d pods on %s, want one", bound.Tick, len(onSource), move.fromNode)
	}
	checkPodBoundAfterRequest(t, created.Pods[move.source], onSource, move.fromNode)
	record := completedMoveRecord(t, last)
	if record.SurgeInstance == nil || *record.SurgeInstance == move.source {
		t.Fatalf("move at index %d requires a separate copy, got %+v", move.source, record)
	}
}

func checkPodBoundAfterRequest(t *testing.T, created []*corev1.Pod, bound map[string]*corev1.Pod, name string) {
	t.Helper()
	for _, pod := range created {
		final := bound[pod.Name]
		if final == nil {
			continue
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelHostname: name}}}
		match, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
		if err != nil || !match || pod.Spec.NodeName != "" || pod.UID == "" || pod.UID != final.UID {
			t.Fatalf("pod %s must bind to %s under its original placement, error=%v", pod.Name, name, err)
		}
		return
	}
	t.Fatalf("none of the pods created before the request bound to %s", name)
}

// The move's own replacement must leave its source node even if the rollout later rebuilds the same index.
func TestGroupedMoveCopiesCanRunOnTheirAssignedNodes(t *testing.T) {
	for _, name := range rollEndScenariosGenMigratePush {
		if _, rebuilt := movesFinishedByRebuild[name]; rebuilt {
			continue
		}
		t.Run(name, func(t *testing.T) {
			var copy moveCopyPlacement
			observeWalk(t, name, copy.observe)
			if copy.bound.Tick == 0 {
				t.Fatal("the walk must show where the move's replacement was scheduled")
			}
			checkMovePodPlacement(t, copy.created, copy.bound, copy.index, copy.fromNode)
		})
	}
}

type moveCopyPlacement struct {
	created, bound replay.TickView
	index          int32
	fromNode       string
}

func (p *moveCopyPlacement) observe(view replay.TickView) {
	if p.bound.Tick != 0 || len(view.Migrations) != 1 {
		return
	}
	record := view.Migrations[0]
	if record.SurgeInstance == nil {
		return
	}
	pods := view.Pods[*record.SurgeInstance]
	if len(pods) == 0 {
		return
	}
	if p.created.Tick == 0 {
		p.created, p.index, p.fromNode = view, *record.SurgeInstance, record.FromNode
	}
	if pods[0].Spec.NodeName != "" {
		p.bound = view
	}
}

// The operator can look up the same completed request in the replica and the service's migration history.
func TestGroupedMovesFinishInTheServiceHistory(t *testing.T) {
	for _, name := range rollEndScenariosGenMigratePush {
		t.Run(name, func(t *testing.T) {
			var last replay.TickView
			observeWalk(t, name, func(view replay.TickView) { last = view })
			record := completedMoveRecord(t, last)
			if last.AuditReadError != nil || last.AuditConfigMap == nil {
				t.Fatalf("cannot read the migration history on tick %d: %v", last.Tick, last.AuditReadError)
			}
			var history audit.Ledger
			if err := json.Unmarshal([]byte(last.AuditConfigMap.Data[audit.LedgerKey]), &history); err != nil {
				t.Fatal(err)
			}
			if len(history.Entries) != 1 {
				t.Fatalf("the history has %d entries for one move", len(history.Entries))
			}
			entry := history.Entries[0]
			if entry.Component != string(types.ComponentEngine) {
				t.Errorf("the service history names component %q for the engine move", entry.Component)
			}
			if copyIndex := ptr.Deref(record.SurgeInstance, -1); entry.SurgeInstance != copyIndex {
				t.Errorf("the service history names copy index %d, the replica recorded %d", entry.SurgeInstance, copyIndex)
			}
			if entry.RequestUUID != record.RequestUUID || entry.SourceInstance != record.SourceInstance || entry.FromNode != record.FromNode || entry.Phase != audit.PhaseCompleted {
				t.Errorf("the history must identify the completed request: got %+v, replica has %+v", entry, record)
			}
		})
	}
}

// An annotation update in place keeps the original pod at each engine that changes revision.
func TestGroupedInPlaceAnnotationChangesKeepPodUIDs(t *testing.T) {
	for _, name := range rollEndScenariosGenMigratePush {
		if !strings.Contains(name, "-in-place-") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			previous := map[int32]*corev1.Pod{}
			changes := 0
			observeWalk(t, name, func(v replay.TickView) {
				for index, pods := range v.Pods {
					if len(pods) != 1 {
						continue
					}
					pod := pods[0]
					prior := previous[index]
					previous[index] = pod
					if prior == nil || prior.Labels[query.LabelRevisionHash] == pod.Labels[query.LabelRevisionHash] {
						continue
					}
					changes++
					if pod.UID == "" || prior.UID != pod.UID {
						t.Errorf("tick %d: engine %d changed pod UID from %s to %s during its annotation update", v.Tick, index, prior.UID, pod.UID)
					}
				}
			})
			if changes == 0 {
				t.Fatal("the walk must show an existing engine change revision")
			}
		})
	}
}

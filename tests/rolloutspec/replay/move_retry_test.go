package replay_test

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const retryMoveWalk = "move-retries-a-destination-that-never-served"

func TestMoveRetriesADestinationThatNeverServed(t *testing.T) {
	var first types.MigrationRecord
	var failed, source, corrected *corev1.Pod
	var last replay.TickView
	var peak, builds int
	observeWalk(t, retryMoveWalk, func(view replay.TickView) {
		peak = max(peak, checkMovePodBudget(t, view))
		if view.Tick < 6 {
			return
		}
		builds += countMoveCreates(t, view)
		if len(view.Migrations) != 1 {
			t.Fatalf("tick %d has %d move requests, want one", view.Tick, len(view.Migrations))
		}
		record := view.Migrations[0]
		if view.Tick == 6 {
			first = record
			source = onlyMovePod(t, view, 11)
			failed = onlyMovePod(t, view, 12)
			if failed.Spec.Containers[0].Image != "registry.example.com/runtime:v2" {
				t.Fatalf("the first destination runs %s, want version 2", failed.Spec.Containers[0].Image)
			}
		}
		checkMoveRequestAndSource(t, view, first, record, source)
		switch view.Tick {
		case 8:
			pod := onlyMovePod(t, view, 12)
			rows := types.WorkloadObservedState{InstanceStatuses: view.Rows}
			if pod.UID != failed.UID || pod.DeletionTimestamp != nil || rows.Instance(12).Operation.TargetRevision == view.RollTarget {
				t.Fatal("OME retried the first destination within its readiness grace")
			}
		case 11:
			pod := onlyMovePod(t, view, 12)
			if view.Now.Sub(first.StartedAt.Time) != 91*time.Second {
				t.Fatalf("the source returned after %s", view.Now.Sub(first.StartedAt.Time))
			}
			if pod.UID != failed.UID || pod.DeletionTimestamp == nil {
				t.Fatalf("after %s the move is %s and its destination still runs %s without a delete request",
					view.Now.Sub(first.StartedAt.Time), record.Phase, pod.Spec.Containers[0].Image)
			}
		case 13:
			pod := onlyMovePod(t, view, 12)
			corrected = pod
			if pod.UID == failed.UID || pod.DeletionTimestamp != nil ||
				pod.Spec.Containers[0].Image != "registry.example.com/runtime:v3" ||
				pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(view.RollTarget) {
				t.Fatalf("the new destination must run version 3 with its own UID and revision label")
			}
			checkMoveNodeAffinity(t, pod, record.FromNode)
		case 17, 18, 19:
			checkMoveDrain(t, view, last)
		}
		last = view
	})
	checkRetriedMoveEnd(t, last, corrected)
	if builds != 2 {
		t.Fatalf("the move created %d pods, want the failed first pod and one corrected pod", builds)
	}
	if first.Deadline.Sub(first.StartedAt.Time) != 30*time.Minute {
		t.Fatalf("the move started with deadline %v, want 30 minutes", first.Deadline)
	}
	t.Logf("Version 3 serves on %s. The move completed with a peak of %d pods and its original 30-minute deadline.", last.Pods[12][0].Spec.NodeName, peak)
}

func TestMoveRetryKeepsTheOriginalDeadline(t *testing.T) {
	walk := moveRetryPrefix(t, 14)
	walk.Timeline = append(walk.Timeline,
		replay.Tick{Tick: 15, Events: []replay.TimelineEvent{{ID: "pod.runningNotReady", Variant: "target",
			Args: replay.EventArgs{Pod: &replay.PodRef{Index: 12}, Slack: "1s"}}}},
		replay.Tick{Tick: 16, Events: []replay.TimelineEvent{{ID: "timer.migrationDeadline", Args: replay.EventArgs{Slack: "-1s"}}}},
		replay.Tick{Tick: 17, Events: []replay.TimelineEvent{{ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: "1s"}}}},
		replay.Tick{Tick: 18, Events: []replay.TimelineEvent{{ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: "1s"}}}},
	)
	var first types.MigrationRecord
	observe := func(view replay.TickView) {
		switch view.Tick {
		case 6:
			first = view.Migrations[0]
		case 15:
			pod := onlyMovePod(t, view, 12)
			if pod.Spec.Containers[0].Image != "registry.example.com/runtime:v3" || podreadiness.IsContainersReady(pod) {
				t.Fatalf("tick %d must have a version 3 destination failing readiness", view.Tick)
			}
		case 16, 17, 18:
			record := view.Migrations[0]
			wantTime := first.Deadline.Add(time.Duration(view.Tick-17) * time.Second)
			wantPhase := types.MigrationPhaseSurgePending
			if view.Tick == 18 {
				wantPhase = types.MigrationPhaseFailed
			}
			if !view.Now.Equal(wantTime) || record.RequestUUID != first.RequestUUID || record.Phase != wantPhase ||
				!podreadiness.ReadyAndServing(onlyMovePod(t, view, 11)) {
				t.Fatalf("tick %d at %s has move %s, want %s with its source serving", view.Tick, view.Now, record.Phase, wantPhase)
			}
		}
	}
	if trace, err := replay.Run(t.Context(), &walk, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("%v\n%s", err, trace)
	}
}

func TestMoveKeepsADestinationThatHasServed(t *testing.T) {
	checkMoveKeepsItsDestination(t, true)
}

func TestMoveKeepsADestinationClearedForTrafficBeforeItsEndpointAppears(t *testing.T) {
	checkMoveKeepsItsDestination(t, false)
}

func checkMoveKeepsItsDestination(t *testing.T, routed bool) {
	t.Helper()
	walk := moveRetryPrefix(t, 7)
	destination := &replay.PodRef{Index: 12}
	event := func(id string) replay.TimelineEvent {
		return replay.TimelineEvent{ID: id, Variant: "target", Args: replay.EventArgs{Pod: destination}}
	}
	failed := event("pod.runningNotReady")
	failed.Args.Slack = "1s"
	var arrival []replay.TimelineEvent
	loss := []replay.TimelineEvent{failed}
	if routed {
		arrival = []replay.TimelineEvent{event("pod.ready"), event("endpoint.rotationIn")}
		loss = append(loss, event("endpoint.rotationOut"))
	}
	walk.Timeline = append(walk.Timeline,
		replay.Tick{Tick: 8, Events: []replay.TimelineEvent{event("pod.containersReady")}},
		replay.Tick{Tick: 9, Events: arrival},
		replay.Tick{Tick: 10, Events: loss},
		replay.Tick{Tick: 11},
	)
	var served *corev1.Pod
	var version string
	observe := func(view replay.TickView) {
		switch view.Tick {
		case 9:
			served = onlyMovePod(t, view, 12)
			rows := types.WorkloadObservedState{InstanceStatuses: view.Rows}
			version = rows.Instance(12).Operation.TargetRevision
			if served.Spec.Containers[0].Image != "registry.example.com/runtime:v2" ||
				!query.RevisionFromPod(served).Same(query.RevisionFromName(version)) || version == view.RollTarget {
				t.Fatal("the original destination must run version 2 while the rollout targets version 3")
			}
			if query.IsTerminalPod(served) || !podreadiness.IsServing(served) ||
				podreadiness.IsPodReady(served) != routed || (view.Routed[served.Name] != "") != routed {
				t.Fatalf("version 2 must have permission to serve before its probe fails, routed=%t", routed)
			}
		case 10, 11:
			pod := onlyMovePod(t, view, 12)
			rows := types.WorkloadObservedState{InstanceStatuses: view.Rows}
			if pod.UID != served.UID || pod.DeletionTimestamp != nil || podreadiness.IsContainersReady(pod) ||
				pod.Spec.Containers[0].Image != served.Spec.Containers[0].Image || !query.RevisionFromPod(pod).Same(query.RevisionFromName(version)) ||
				rows.Instance(12).Operation.TargetRevision != version || view.RollTarget == version || view.Migrations[0].Phase != types.MigrationPhaseSurgePending {
				t.Fatalf("tick %d: the move must keep version 2 after it received permission to serve", view.Tick)
			}
		}
	}
	if trace, err := replay.Run(t.Context(), &walk, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("%v\n%s", err, trace)
	}
}

func TestRetriedMoveKeepsTheSourceUntilItsPeerCanServe(t *testing.T) {
	walk := moveRetryPrefix(t, 17)
	source := &replay.PodRef{Index: 11}
	walk.Timeline = append(walk.Timeline,
		replay.Tick{Tick: 18, Events: []replay.TimelineEvent{{ID: "gate.deny", Variant: "Pairing",
			Args: replay.EventArgs{Pod: source, Message: "the decoder needs the original prefill pod"}}}},
		replay.Tick{Tick: 19, Events: []replay.TimelineEvent{{ID: "gate.allow", Args: replay.EventArgs{Pod: source}}}},
	)
	observe := func(view replay.TickView) {
		if view.Tick < 18 {
			return
		}
		old, replacement := onlyMovePod(t, view, 11), onlyMovePod(t, view, 12)
		if !podreadiness.ReadyAndServing(replacement) || view.Routed[replacement.Name] == "" {
			t.Fatalf("tick %d needs a serving replacement", view.Tick)
		}
		if got := podreadiness.IsServing(old); got != (view.Tick == 18) {
			t.Fatalf("tick %d source serving = %t, the peer allows the drain on tick 19", view.Tick, got)
		}
	}
	if trace, err := replay.Run(t.Context(), &walk, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("%v\n%s", err, trace)
	}
}

func moveRetryPrefix(t *testing.T, ticks int) replay.Scenario {
	t.Helper()
	for _, tc := range loadScenarios(t) {
		if tc.name == retryMoveWalk {
			walk := *tc.scenario
			walk.Timeline = slices.Clip(walk.Timeline[:ticks])
			return walk
		}
	}
	t.Fatalf("missing scenario %s", retryMoveWalk)
	return replay.Scenario{}
}

func checkMoveRequestAndSource(t *testing.T, view replay.TickView, first, record types.MigrationRecord, source *corev1.Pod) {
	t.Helper()
	if record.FromNode != "node-11" || record.RequestUUID != first.RequestUUID || !record.Deadline.Equal(&first.Deadline) ||
		record.SourceInstance != 11 || record.SurgeInstance == nil || *record.SurgeInstance != 12 {
		t.Fatalf("tick %d changed the move or its deadline: %+v", view.Tick, record)
	}
	if view.Tick <= 16 {
		pod := onlyMovePod(t, view, 11)
		if pod.UID != source.UID || pod.DeletionTimestamp != nil || (view.Tick >= 11 && !podreadiness.ReadyAndServing(pod)) {
			t.Fatalf("tick %d lost the source before its replacement could take traffic", view.Tick)
		}
	}
}

func checkMoveDrain(t *testing.T, view, previous replay.TickView) {
	t.Helper()
	source, destination := onlyMovePod(t, view, 11), onlyMovePod(t, view, 12)
	published := types.WorkloadObservedState{InstanceStatuses: previous.Rows}
	_, available := types.AdapterPublished(published.Instance(12))
	if !podreadiness.IsServing(source) && (available != 1 || !podreadiness.ReadyAndServing(destination) || view.Routed[destination.Name] == "") {
		t.Fatalf("tick %d drained the source before the destination could take traffic", view.Tick)
	}
	if view.Tick == 19 && (source.DeletionTimestamp == nil || view.Routed[source.Name] != "") {
		t.Fatal("the source must leave traffic and receive a delete request before its removal")
	}
}

func checkRetriedMoveEnd(t *testing.T, last replay.TickView, corrected *corev1.Pod) {
	t.Helper()
	record := completedMoveRecord(t, last)
	pod := onlyMovePod(t, last, *record.SurgeInstance)
	rows := types.WorkloadObservedState{InstanceStatuses: last.Rows}
	moved := rows.Instance(*record.SurgeInstance)
	if moved == nil || moved.Phase != types.InstancePhaseReady || moved.Operation != nil || moved.RunningRevision != last.RollTarget ||
		rows.Instance(record.SourceInstance) != nil || len(last.Pods[record.SourceInstance]) != 0 {
		t.Fatalf("move closed with destination row %+v and source row %+v", moved, rows.Instance(record.SourceInstance))
	}
	if corrected == nil || pod.UID != corrected.UID || pod.Spec.NodeName != "node-12" ||
		!podreadiness.ReadyAndServing(pod) || last.Routed[pod.Name] == "" {
		t.Fatalf("tick %d ended without the corrected destination serving on node-12", last.Tick)
	}
}

func onlyMovePod(t *testing.T, view replay.TickView, index int32) *corev1.Pod {
	t.Helper()
	pods := view.Pods[index]
	if len(pods) != 1 {
		t.Fatalf("tick %d has %d pods at index %d, want one", view.Tick, len(pods), index)
	}
	return pods[0]
}

func countMoveCreates(t *testing.T, view replay.TickView) int {
	t.Helper()
	created := 0
	for _, write := range view.PodWrites {
		if write.Verb != "create" {
			continue
		}
		if write.Pod.Labels[query.LabelInstanceIdx] != "12" || (view.Tick > 6 && view.Tick < 12) {
			t.Fatalf("tick %d created an extra pod %s while the move occupied its slot", view.Tick, write.Pod.Name)
		}
		created++
	}
	return created
}

func checkMovePodBudget(t *testing.T, view replay.TickView) int {
	t.Helper()
	total, serving := 0, 0
	for _, pods := range view.Pods {
		total += len(pods)
		if slices.ContainsFunc(pods, func(pod *corev1.Pod) bool {
			return pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning &&
				podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != ""
		}) {
			serving++
		}
	}
	minimum := 10
	if view.Tick >= 5 && view.Tick < 11 {
		minimum-- // The source node is unavailable in addition to the two pods in the rollout.
	}
	if total > 13 || serving < minimum {
		t.Fatalf("tick %d has %d pods (%d serving), want at most 13 pods and at least %d serving", view.Tick, total, serving, minimum)
	}
	return total
}

func checkMoveNodeAffinity(t *testing.T, pod *corev1.Pod, fromNode string) {
	t.Helper()
	for _, name := range []string{fromNode, "node-12"} {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelHostname: name}}}
		allowed, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
		if err != nil || allowed != (name != fromNode) {
			t.Fatalf("pod %s allows node %s: %t (%v), move must leave %s", pod.Name, name, allowed, err, fromNode)
		}
	}
}

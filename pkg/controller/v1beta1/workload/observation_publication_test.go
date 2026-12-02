package workload_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const (
	originalRevision    = "revision-a"
	replacementRevision = "revision-b"
)

type publicationCase struct {
	name         string
	stored       types.InstancePhase
	attempted    string
	step         string
	pods         []*corev1.Pod
	target       string
	wantPhase    types.InstancePhase
	wantPods     status.InstanceCounters
	wantCounters workload.ComponentCounters
}

// row gives each comparison its own copy of the saved failure and attempt.
func (c publicationCase) row(phase types.InstancePhase, counts status.InstanceCounters) types.InstanceStatus {
	readySince, failedAt := metav1.Unix(10, 0), metav1.Unix(20, 0)
	exitCode, surgeIndex := int32(1), int32(7)
	row := types.InstanceStatus{
		Index: 4, Incarnation: 3, Phase: phase, ActiveOrdinal: 1,
		RunningRevision: originalRevision, TargetRevision: c.attempted,
		ReadySince: &readySince, Announced: []string{"replacement failed"},
		Conditions: []metav1.Condition{{
			Type: "Failure", Status: metav1.ConditionTrue, Reason: "ContainerExited", LastTransitionTime: failedAt,
		}},
		LastFailure: &types.InstanceTermination{
			PodName: "replacement", ContainerName: "runner", Reason: "Error",
			Message: "container exited", ExitCode: &exitCode, Time: failedAt,
		},
		PodCount: counts.PodCount, ReadyPodCount: counts.ReadyPodCount, ServingPodCount: counts.ServingPodCount,
		AvailablePodCount: counts.AvailablePodCount, ScheduledPodCount: counts.ScheduledPodCount,
		Admitted: counts.Admitted, NodesOccupied: counts.NodesOccupied,
	}
	if c.step != "" {
		row.Operation = &types.InstanceOperation{
			ID: "replace", Type: types.InstanceOperationUpdate, Step: c.step, TargetRevision: c.attempted,
			StartedAt: readySince, LastProgressAt: failedAt, RetryCount: 2, SurgeIndex: &surgeIndex,
		}
	}
	return row
}

// check compares every published field with an expectation independent of the owned row.
func (c publicationCase) check(t *testing.T, plan types.ComponentPlan) {
	t.Helper()
	stale := status.InstanceCounters{
		PodCount: 8, ReadyPodCount: 7, ServingPodCount: 6, AvailablePodCount: 5,
		ScheduledPodCount: 4, Admitted: true, NodesOccupied: []string{"old-node"},
	}
	owned := []types.InstanceStatus{c.row(c.stored, stale)}
	pods := workload.NewCachedSelectorPodObservation(nil, map[int32][]*corev1.Pod{4: c.pods})
	listed := map[string]struct{}{"original": {}, "replacement": {}}
	observation, err := workload.NewOwnedPublicationObservation(owned, pods, listed, status.AvailabilityWindow{})
	if err != nil {
		t.Fatal(err)
	}
	rows, counters, err := observation.TakeInlineV1Publication(plan, c.target)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff([]types.InstanceStatus{c.row(c.wantPhase, c.wantPods)}, rows); diff != "" {
		t.Errorf("published rows differ (-want +got)\n%s", diff)
	}
	if counters != c.wantCounters {
		t.Errorf("component counters = %+v, want %+v", counters, c.wantCounters)
	}
}

// The row describes the instance. Its pod counts can also include a replacement on another revision.
func TestPublicationRowsAndCounters(t *testing.T) {
	original := onRevision(observationPod("original", "node-a", true, true, false), originalRevision)
	replacement := onRevision(observationPod("replacement", "node-b", true, true, false), replacementRevision)
	crashed := onRevision(observationPod("replacement", "node-b", false, false, false), replacementRevision)
	starting := observationPod("starting", "", true, false, true)
	serving := status.InstanceCounters{
		PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
		ScheduledPodCount: 1, Admitted: true, NodesOccupied: []string{"node-a"},
	}
	replacementServing := serving
	replacementServing.NodesOccupied = []string{"node-b"}
	originalServing := status.InstanceCounters{
		PodCount: 2, ReadyPodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
		ScheduledPodCount: 2, Admitted: true, NodesOccupied: []string{"node-a", "node-b"},
	}
	full := workload.ComponentCounters{Replicas: 1, ReadyReplicas: 1, ServingReplicas: 1, AvailableReplicas: 1}
	updated := full
	updated.UpdatedReplicas, updated.UpdatedReadyReplicas = 1, 1
	plan := testfixture.PlanWithDesiredPods(map[int32]int32{4: 1})
	for _, c := range []publicationCase{
		{name: "a settled instance serves on the requested revision",
			stored: types.InstancePhaseReady, target: originalRevision, pods: []*corev1.Pod{original},
			wantPhase: types.InstancePhaseReady, wantPods: serving, wantCounters: updated},
		{name: "a settled instance waits for missing pods",
			stored: types.InstancePhaseReady, target: originalRevision,
			wantPhase: types.InstancePhasePending, wantCounters: workload.ComponentCounters{Replicas: 1, UpdatedReplicas: 1}},
		{name: "a present pod has ready containers and cannot serve",
			stored: types.InstancePhaseReady, target: originalRevision, pods: []*corev1.Pod{starting},
			wantPhase: types.InstancePhaseRestarting, wantPods: status.InstanceCounters{PodCount: 1, ReadyPodCount: 1},
			wantCounters: workload.ComponentCounters{Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, UpdatedReadyReplicas: 1}},
		{name: "an update toward another revision keeps its phase",
			stored: types.InstancePhaseUpdating, attempted: replacementRevision, step: types.UpdateStepSurge,
			target:    originalRevision,
			wantPhase: types.InstancePhaseUpdating, wantCounters: workload.ComponentCounters{Replicas: 1}},
		{name: "a failed attempt with no pods serving stays failed",
			stored: types.InstancePhaseFailed, attempted: replacementRevision, target: replacementRevision, pods: []*corev1.Pod{crashed},
			wantPhase: types.InstancePhaseFailed, wantPods: status.InstanceCounters{PodCount: 1, ScheduledPodCount: 1, Admitted: true, NodesOccupied: []string{"node-b"}},
			wantCounters: workload.ComponentCounters{Replicas: 1}},
		{name: "old pods serve after the attempt ends",
			stored: types.InstancePhaseFailed, attempted: replacementRevision, target: originalRevision, pods: []*corev1.Pod{crashed, original},
			wantPhase: types.InstancePhaseReady, wantPods: originalServing, wantCounters: updated},
		{name: "old pods serve while the failed surge is recorded",
			stored: types.InstancePhaseFailed, attempted: replacementRevision, step: types.UpdateStepSurge,
			target: originalRevision, pods: []*corev1.Pod{crashed, original},
			wantPhase: types.InstancePhaseReady, wantPods: originalServing, wantCounters: full},
		{name: "only the replacement serves between crashes",
			stored: types.InstancePhaseFailed, attempted: replacementRevision, step: types.UpdateStepSurge,
			target: replacementRevision, pods: []*corev1.Pod{replacement},
			wantPhase: types.InstancePhaseFailed, wantPods: replacementServing, wantCounters: full},
		{name: "the failed update already reached the drain step",
			stored: types.InstancePhaseFailed, attempted: replacementRevision, step: types.UpdateStepSurgeDrain,
			target: replacementRevision, pods: []*corev1.Pod{original},
			wantPhase: types.InstancePhaseFailed, wantPods: serving, wantCounters: full},
		{name: "a serving instance runs another revision",
			stored: types.InstancePhaseReady, target: replacementRevision, pods: []*corev1.Pod{original},
			wantPhase: types.InstancePhaseReady, wantPods: serving, wantCounters: full},
		{name: "the component has no target revision",
			stored: types.InstancePhaseReady, pods: []*corev1.Pod{original},
			wantPhase: types.InstancePhaseReady, wantPods: serving, wantCounters: full},
	} {
		t.Run(c.name, func(t *testing.T) { c.check(t, plan) })
	}
}

func TestPublicationChecksFinishedPodsOnTheRunningRevision(t *testing.T) {
	for _, test := range []struct {
		name, revision string
		wantPhase      types.InstancePhase
	}{
		{"an old pod failed", originalRevision, types.InstancePhaseFailed},
		{"a replacement pod failed", replacementRevision, types.InstancePhaseReady},
	} {
		t.Run(test.name, func(t *testing.T) {
			serving := onRevision(observationPod("serving", "node-a", true, true, false), originalRevision)
			finished := onRevision(observationPod("finished", "node-b", true, true, false), test.revision)
			finished.Status.Phase = corev1.PodFailed
			rows := []types.InstanceStatus{{
				Index: 4, Phase: types.InstancePhaseFailed, RunningRevision: originalRevision, TargetRevision: replacementRevision,
			}}
			pods := map[int32][]*corev1.Pod{4: {serving, finished}}
			row := publishOverPods(t, rows, pods, map[int32]int32{4: 1}, replacementRevision)[0]
			if row.Phase != test.wantPhase || row.PodCount != 2 || row.ServingPodCount != 1 {
				t.Errorf("got %s with %d pods and %d serving, want %s with 2 pods and 1 serving",
					row.Phase, row.PodCount, row.ServingPodCount, test.wantPhase)
			}
		})
	}
}

// An instance outside the plan uses the number of pods observed at its index.
// One old pod still serving beside a crashed replacement falls short of that count.
func TestPublicationUsesTheObservedSizeOutsideThePlan(t *testing.T) {
	original := onRevision(observationPod("original", "node-a", true, true, false), originalRevision)
	crashed := onRevision(observationPod("replacement", "node-b", false, false, false), replacementRevision)
	c := publicationCase{
		stored: types.InstancePhaseFailed, attempted: replacementRevision, target: originalRevision,
		pods: []*corev1.Pod{original, crashed}, wantPhase: types.InstancePhaseFailed,
		wantPods: status.InstanceCounters{
			PodCount: 2, ReadyPodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
			ScheduledPodCount: 2, Admitted: true, NodesOccupied: []string{"node-a", "node-b"},
		},
		wantCounters: workload.ComponentCounters{Replicas: 1, UpdatedReplicas: 1},
	}
	c.check(t, types.ComponentPlan{})
}

// A complete group on another revision can make the instance ready.
// Only pods on the requested revision can make it count as updated and ready.
func TestPublicationCountsReadinessOnTheRequestedRevision(t *testing.T) {
	leader := onRevision(observationPod("replacement", "node-b", true, true, false), replacementRevision)
	worker := onRevision(observationPod("worker", "node-c", true, true, false), replacementRevision)
	leader.Labels[query.LabelRunner] = types.RunnerLeader
	worker.Labels[query.LabelRunner] = types.RunnerWorker
	plan := types.ComponentPlan{
		Instances: []types.InstancePlan{{Index: 4, Runners: []types.RunnerPlan{
			{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: 1},
		}}},
		WorkerSizeByRevision: map[string]int32{replacementRevision: 1},
	}
	c := publicationCase{
		stored: types.InstancePhaseUpdating, attempted: originalRevision, step: types.UpdateStepDrain,
		target: originalRevision, pods: []*corev1.Pod{leader, worker}, wantPhase: types.InstancePhaseUpdating,
		wantPods: status.InstanceCounters{
			PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2, AvailablePodCount: 1,
			ScheduledPodCount: 2, Admitted: true, NodesOccupied: []string{"node-b", "node-c"},
		},
		wantCounters: workload.ComponentCounters{Replicas: 1, ReadyReplicas: 1, ServingReplicas: 1, UpdatedReplicas: 1},
	}
	c.check(t, plan)
}

// An observation with no stored rows keeps the caller's nil or empty slice.
// Pods without a row contribute nothing to the component's counts.
func TestPublicationPreservesEmptyRowLists(t *testing.T) {
	pods := workload.NewCachedSelectorPodObservation(nil, map[int32][]*corev1.Pod{
		4: {observationPod("unlisted", "node-a", true, true, false)},
	})
	for _, c := range []struct {
		name string
		rows []types.InstanceStatus
	}{{"nil", nil}, {"empty", []types.InstanceStatus{}}} {
		t.Run(c.name, func(t *testing.T) {
			wantNil := c.rows == nil
			observation, err := workload.NewOwnedPublicationObservation(c.rows, pods, nil, status.AvailabilityWindow{})
			if err != nil {
				t.Fatal(err)
			}
			rows, counters, err := observation.TakeInlineV1Publication(types.ComponentPlan{}, originalRevision)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 || (rows == nil) != wantNil || counters != (workload.ComponentCounters{}) {
				t.Errorf("got rows %#v and counters %+v, want %s rows and zero counters", rows, counters, c.name)
			}
		})
	}
}

// A later row can shorten the wait. An instance already available contributes zero to that decision.
func TestPublicationUsesTheShortestAvailabilityWait(t *testing.T) {
	for _, test := range []struct {
		name, secondRevision string
		updated              int32
		labelPods            bool
	}{
		{"pods have no revision labels", originalRevision, 3, false},
		{"all instances run the requested revision", originalRevision, 3, true},
		{"another revision becomes available first", replacementRevision, 2, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkPublicationWait(t, test.secondRevision, test.updated, test.labelPods)
		})
	}
}

func checkPublicationWait(t *testing.T, secondRevision string, updated int32, labelPods bool) {
	t.Helper()
	var stored []types.InstanceStatus
	pods := make(map[int32][]*corev1.Pod)
	listed := make(map[string]struct{})
	for _, instance := range []struct {
		index    int32
		name     string
		readyAt  int64
		revision string
	}{{4, "first", 98, originalRevision}, {7, "second", 93, secondRevision}, {1, "third", 80, originalRevision}} {
		stored = append(stored, types.InstanceStatus{Index: instance.index, Phase: types.InstancePhaseReady, RunningRevision: instance.revision})
		pod := observationPod(instance.name, "node-a", true, true, false)
		if labelPods {
			pod = onRevision(pod, instance.revision)
		}
		for i := range pod.Status.Conditions {
			pod.Status.Conditions[i].LastTransitionTime = metav1.Unix(instance.readyAt, 0)
		}
		pods[instance.index] = []*corev1.Pod{pod}
		listed[pod.Name] = struct{}{}
	}
	window := status.AvailabilityWindow{MinReadySeconds: 10, Now: time.Unix(100, 0)}
	observation, err := workload.NewOwnedPublicationObservation(stored, workload.NewCachedSelectorPodObservation(nil, pods), listed, window)
	if err != nil {
		t.Fatal(err)
	}
	rows, counters, err := observation.TakeInlineV1Publication(types.ComponentPlan{}, originalRevision)
	if err != nil {
		t.Fatal(err)
	}
	want := workload.ComponentCounters{
		Replicas: 3, ReadyReplicas: 3, ServingReplicas: 3, AvailableReplicas: 1,
		UpdatedReplicas: updated, UpdatedReadyReplicas: updated, NextAvailableIn: 3 * time.Second,
	}
	if counters != want {
		t.Errorf("component counters = %+v, want %+v", counters, want)
	}
	if len(rows) != 3 || rows[0].Index != 4 || rows[1].Index != 7 || rows[2].Index != 1 {
		t.Errorf("published rows in stored order = %+v, want indices 4, 7, 1", rows)
	}
}

// The caller must be able to distinguish an unsuitable observation from a second use of a valid one.
func TestPublicationErrorsReturnNoRowsOrCounts(t *testing.T) {
	pods := workload.NewCachedSelectorPodObservation(nil, nil)
	decision, err := workload.NewDecisionObservation(nil, pods)
	if err != nil {
		t.Fatal(err)
	}
	consumed, err := workload.NewOwnedPublicationObservation([]types.InstanceStatus{{Index: 4}}, pods, nil, status.AvailabilityWindow{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumed.TakeInlineV1Publication(types.ComponentPlan{}, ""); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name        string
		observation *workload.ComponentObservation
		message     string
	}{
		{"a decision observation", &decision, "publication materialization requires a publication observation"},
		{"an observation already published", consumed, "publication observation has already been consumed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rows, counters, err := c.observation.TakeInlineV1Publication(types.ComponentPlan{}, originalRevision)
			if err == nil || err.Error() != c.message || rows != nil || counters != (workload.ComponentCounters{}) {
				t.Fatalf("got rows %v, counters %+v, error %v. Want nil rows, zero counters and %q", rows, counters, err, c.message)
			}
		})
	}
}

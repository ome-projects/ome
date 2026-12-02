package escalation_test

// A held record protects a retry only while some Instance still needs it.

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// heldPruneRow is one Instance of the held-record pictures: the revision
// it runs, when it entered Ready, and the shape that keeps the record.
type heldPruneRow struct {
	idx            int32
	rev            string
	readySince     time.Time
	phase          types.InstancePhase
	targetRevision string
	operation      *types.InstanceOperation
	podNotServing  bool
	runnerRestart  bool
}

// heldPrunePicture builds the rows, the pods and the plan of one picture.
func heldPrunePicture(rows []heldPruneRow) ([]types.InstanceStatus, map[int32][]*corev1.Pod, types.ComponentPlan) {
	plan := minimalPlan()
	plan.Instances = nil
	statuses := make([]types.InstanceStatus, 0, len(rows))
	pods := make(map[int32][]*corev1.Pod, len(rows))
	for _, r := range rows {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: r.idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
		phase := r.phase
		if phase == "" {
			phase = types.InstancePhaseReady
		}
		readySince := metav1.NewTime(r.readySince)
		status := types.InstanceStatus{Index: r.idx, Incarnation: 1, Phase: phase, RunningRevision: r.rev, TargetRevision: r.targetRevision,
			PodCount: 1, ServingPodCount: 1, ReadySince: &readySince, Operation: r.operation}
		if phase != types.InstancePhaseReady {
			status.ServingPodCount = 0
		}
		statuses = append(statuses, status)
		pods[r.idx] = []*corev1.Pod{heldPrunePod(r)}
	}
	plan.Replicas = int32(len(rows))
	return statuses, pods, plan
}

// heldPrunePod is the one pod of a row: serving on the row's revision since
// the row entered Ready, unless the row says otherwise.
func heldPrunePod(r heldPruneRow) *corev1.Pod {
	pod := enginePod("llama-70b", "prod", r.idx)
	since := metav1.NewTime(r.readySince)
	pod.CreationTimestamp = metav1.NewTime(r.readySince.Add(-time.Minute))
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(r.rev)
	pod.Status.Phase = corev1.PodRunning
	serving := corev1.ConditionTrue
	if r.podNotServing {
		serving = corev1.ConditionFalse
	}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: since},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: since},
		{Type: query.ServingConditionType, Status: serving, LastTransitionTime: since},
	}
	container := corev1.ContainerStatus{Name: constants.MainContainerName, Image: "test:v2", Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: since}}}
	if r.runnerRestart {
		restarted := r.readySince.Add(30 * time.Second)
		container.RestartCount = 1
		container.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: since, FinishedAt: metav1.NewTime(restarted)}}
		container.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restarted.Add(time.Second))}}
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{container}
	return pod
}

func TestPruneOutlivedRetryBlocks_AHeldRecordNothingIsLeftToRetryIsRemoved(t *testing.T) {
	const (
		pushed = "own-engine-pushed02"
		old    = "own-engine-current1"
		newer  = "own-engine-newer003"
	)
	now := time.Date(2026, 1, 1, 0, 10, 0, 0, time.UTC)
	long := now.Add(-10 * time.Minute)
	short := now.Add(-30 * time.Second)
	serving := func(idx int32, rev string, since time.Time) heldPruneRow {
		return heldPruneRow{idx: idx, rev: rev, readySince: since}
	}
	for _, tc := range []struct {
		name       string
		rows       []heldPruneRow
		rollTarget string
		policy     types.RestartPolicy
		grace      time.Duration
		pruned     bool
	}{
		{name: "every Instance left has stood Ready on the held revision past the window", grace: time.Minute, pruned: true,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), serving(3, pushed, long)}},
		{name: "the Instance whose attempts were spent still stands Failed", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), {idx: 1, rev: old, readySince: long, phase: types.InstancePhaseFailed, targetRevision: pushed}, serving(2, pushed, long)}},
		{name: "the retired Instance is still draining", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), {idx: 1, rev: old, readySince: long, phase: types.InstancePhaseDeleting, targetRevision: pushed,
				operation: &types.InstanceOperation{Type: types.InstanceOperationDelete, Step: types.DeleteStepDrain}}, serving(2, pushed, long)}},
		{name: "an Instance is still off the roll target", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), serving(3, old, long)}},
		{name: "an Instance entered Ready inside the window", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), serving(3, pushed, short)}},
		{name: "no window is configured", grace: 0,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), serving(3, pushed, long)}},
		{name: "a pod of a Ready Instance is out of rotation", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), {idx: 3, rev: pushed, readySince: long, podNotServing: true}}},
		{name: "a runner restarted since Ready under RecreateInstanceOnPodRestart", grace: time.Minute, policy: types.RestartPolicyRecreateInstance,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), {idx: 3, rev: pushed, readySince: long, runnerRestart: true}}},
		{name: "a newer push is in flight and the held revision's Instances have stood Ready past the window", grace: time.Minute, rollTarget: newer, pruned: true,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, newer, long), serving(3, pushed, long)}},
		{name: "a Ready Instance on the held revision is under an operation", grace: time.Minute,
			rows: []heldPruneRow{serving(0, pushed, long), serving(2, pushed, long), {idx: 3, rev: pushed, readySince: long, phase: types.InstancePhaseReady,
				operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: pushed}}}},
		{name: "no Instance runs the held revision while a newer push rolls", grace: time.Minute, rollTarget: newer,
			rows: []heldPruneRow{serving(0, newer, long), serving(2, old, long), serving(3, old, long)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statuses, pods, plan := heldPrunePicture(tc.rows)
			if tc.policy != "" {
				plan.RestartPolicy = tc.policy
			}
			rollTarget := tc.rollTarget
			if rollTarget == "" {
				rollTarget = pushed
			}
			input := minimalInput(t)
			input.Clock = clocktesting.NewFakeClock(now)
			input.StuckPodGrace = tc.grace
			removed := recordRetryBlockRemovals(&input)
			input.ObservedState.CurrentRevision = old
			input.ObservedState.UpdateRevision = rollTarget
			input.ObservedState.InstanceStatuses = statuses
			input.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"}}
			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: rollTarget, CreationTimestamp: metav1.NewTime(long.Add(-time.Hour))}}
			list := func(context.Context) (map[int32][]*corev1.Pod, error) { return pods, nil }

			if err := escalation.PruneOutlivedRetryBlocks(context.Background(), input, plan, target, list); err != nil {
				t.Fatalf("outlived prune: %v", err)
			}
			if got := len(*removed) == 1 && (*removed)[0] == pushed; got != tc.pruned {
				t.Fatalf("the Held record of %s: removed=%v, want %v (removed %v)", pushed, got, tc.pruned, *removed)
			}
		})
	}
}

// heldRecordRemoved runs the prune over one picture whose roll target is
// rev and reports whether rev's Held record was removed.
func heldRecordRemoved(t *testing.T, rev string, now time.Time, grace time.Duration, statuses []types.InstanceStatus, pods map[int32][]*corev1.Pod, plan types.ComponentPlan) bool {
	t.Helper()
	input := minimalInput(t)
	input.Clock = clocktesting.NewFakeClock(now)
	input.StuckPodGrace = grace
	removed := recordRetryBlockRemovals(&input)
	input.ObservedState.CurrentRevision = "own-engine-current1"
	input.ObservedState.UpdateRevision = rev
	input.ObservedState.InstanceStatuses = statuses
	input.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: rev, State: types.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"}}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: rev, CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour))}}
	list := func(context.Context) (map[int32][]*corev1.Pod, error) { return pods, nil }
	if err := escalation.PruneOutlivedRetryBlocks(context.Background(), input, plan, target, list); err != nil {
		t.Fatalf("outlived prune: %v", err)
	}
	return len(*removed) == 1 && (*removed)[0] == rev
}

// With minReadySeconds alone configured, the window is minReadySeconds:
// the record goes only once every Instance has stood Ready that long.
func TestPruneOutlivedRetryBlocks_AHeldRecordWaitsOutMinReadySecondsAlone(t *testing.T) {
	const pushed = "own-engine-pushed02"
	now := time.Date(2026, 1, 1, 0, 10, 0, 0, time.UTC)
	long := now.Add(-10 * time.Minute)
	for _, tc := range []struct {
		name   string
		last   time.Time
		pruned bool
	}{
		{name: "every Instance has stood Ready for minReadySeconds", last: long, pruned: true},
		{name: "one Instance entered Ready inside minReadySeconds", last: now.Add(-30 * time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statuses, pods, plan := heldPrunePicture([]heldPruneRow{
				{idx: 0, rev: pushed, readySince: long}, {idx: 2, rev: pushed, readySince: long}, {idx: 3, rev: pushed, readySince: tc.last}})
			plan.MinReadySeconds = 60
			if got := heldRecordRemoved(t, pushed, now, 0, statuses, pods, plan); got != tc.pruned {
				t.Fatalf("the Held record of %s: removed=%v, want %v", pushed, got, tc.pruned)
			}
		})
	}
}

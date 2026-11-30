package canary

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
)

func TestDispatch_TimedWaitKeepsBootFailuresWithTheirPod(t *testing.T) {
	for _, attempt := range []string{"1", "2"} {
		t.Run("replacement attempt "+attempt, func(t *testing.T) {
			checkTimedReplacement(t, attempt)
		})
	}
}

func checkTimedReplacement(t *testing.T, attempt string) {
	t.Helper()
	f := stageTimedWait(t)
	pod := timedWaitCanaryPod(f, false)
	pod.UID = "replacement"
	pod.CreationTimestamp = metav1.NewTime(f.t0.Add(95 * time.Second))
	if attempt == "2" {
		// A different attempt identifies the replacement even when both timestamps name the same second.
		pod.CreationTimestamp = metav1.NewTime(f.t0)
	}
	pod.Labels[query.LabelInstanceIncarnation] = attempt
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerInCrashLoopBackOff(f.t0.Add(120*time.Second), f.t0.Add(150*time.Second)),
	}
	notReady(pod)
	events := dispatchTimedWaitPods(t, f, firstServingTimedPod(f), pod)
	expectTimedBootFailuresToWait(t, f, events)
}

func expectTimedBootFailuresToWait(t *testing.T, f timedWaitFixture, events []string) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.Failed != nil || phaseOf(f.isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("only the previous pod served. The replacement must keep waiting, got phase %s and failure %v", phaseOf(f.isvc), cs.Failed)
	}
	for _, event := range events {
		if strings.Contains(event, EventReasonCanaryPodCrashed) {
			t.Fatalf("the replacement has never served: %s", event)
		}
	}
}

func TestDispatch_TimedWaitRejectsBootDeathsBeforeThePodCouldServe(t *testing.T) {
	f := stageTimedWait(t)
	previous := firstServingTimedPod(f)
	pod := previous.DeepCopy()
	pod.UID = "replacement"
	pod.CreationTimestamp = metav1.NewTime(f.t0)
	started := metav1.NewTime(f.t0.Add(time.Second))
	pod.Status.StartTime = &started
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerInCrashLoopBackOff(f.t0.Add(120*time.Second), f.t0.Add(150*time.Second)),
	}
	notReady(pod)
	pod.Status.Conditions[0].LastTransitionTime = started
	events := dispatchTimedWaitPods(t, f, previous, pod)
	expectTimedBootFailuresToWait(t, f, events)
}

func firstServingTimedPod(f timedWaitFixture) *corev1.Pod {
	pod := timedWaitCanaryPod(f, false)
	pod.UID = "original"
	pod.Labels[query.LabelInstanceIncarnation] = "1"
	pod.CreationTimestamp = metav1.NewTime(f.t0.Add(-time.Minute))
	pod.Status.StartTime = pod.CreationTimestamp.DeepCopy()
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerRunningSince(pod.CreationTimestamp.Time)}
	return servedAgainAt(pod, f.t0)
}

func TestDispatch_TimedWaitStopsOnTwoDeathsOfThePodThatServed(t *testing.T) {
	f := stageTimedWait(t)
	cached, live := timedWaitCanaryPod(f, false), timedWaitCanaryPod(f, true)
	started := metav1.NewTime(f.t0)
	for _, pod := range []*corev1.Pod{cached, live} {
		pod.UID = "serving"
		pod.Labels[query.LabelInstanceIncarnation] = "1"
		pod.CreationTimestamp = started
		pod.Status.StartTime = &started
	}
	dispatchTimedWaitPods(t, f, cached, live)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the pod served in its first second and died twice, got step %d and failure %v", cs.CurrentStep, cs.Failed)
	}
}

func TestDispatch_TimedWaitDatesServiceFromTheFirstRunnerStart(t *testing.T) {
	for _, view := range []string{"first start in live pod", "first start in cached pod"} {
		t.Run(view, func(t *testing.T) {
			f := stageTimedWait(t)
			cached, live := timedPodWithTwoLaterDeaths(f)
			// The node accepted the replacement in the same second the old pod served.
			for _, pod := range []*corev1.Pod{cached, live} {
				pod.Status.StartTime = pod.CreationTimestamp.DeepCopy()
			}
			// Its first container started two seconds later and died before ever becoming Ready.
			cached.Status.ContainerStatuses = timedWaitCanaryPod(f, false).Status.ContainerStatuses
			cached.Status.ContainerStatuses[0].LastTerminationState.Terminated.StartedAt = metav1.NewTime(f.t0.Add(2 * time.Second))
			servedAgainAt(cached, f.t0.Add(75*time.Second))
			if view == "first start in live pod" {
				cached.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			} else {
				runner := &live.Status.ContainerStatuses[0]
				runner.LastTerminationState = runner.State
				runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
			}
			events := dispatchTimedWaitPods(t, f, cached, live)
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if cs.CurrentStep != 0 || cs.Failed != nil || phaseOf(f.isvc) != v1beta1.RolloutPhasePaused {
				t.Fatalf("the replacement served at second 75 and died once after that, got phase %s and failure %v", phaseOf(f.isvc), cs.Failed)
			}
			for _, event := range events {
				if strings.Contains(event, EventReasonCanaryPodCrashed) {
					t.Fatalf("only one run died after serving, got %s", event)
				}
			}
		})
	}
}

func TestDispatch_TimedWaitCountsExitsWhileWaitingForARestart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		served bool
	}{
		{"the first run died during startup", false},
		{"the first run served before it died", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			cached, live := timedPodWithTwoLaterDeaths(f)
			cached.Status.StartTime = cached.CreationTimestamp.DeepCopy()
			live.Status.StartTime = live.CreationTimestamp.DeepCopy()
			status := &live.Status.ContainerStatuses[0]
			if !tc.served {
				first := status.LastTerminationState.Terminated
				waiting := runnerInCrashLoopBackOff(first.StartedAt.Time, first.FinishedAt.Time)
				waiting.RestartCount = 0
				cached.Status.ContainerStatuses = []corev1.ContainerStatus{waiting}
				notReady(cached)
				cached.Status.Conditions[0].LastTransitionTime = cached.CreationTimestamp
			}
			second := status.State.Terminated
			*status = runnerInCrashLoopBackOff(second.StartedAt.Time, second.FinishedAt.Time)
			events := dispatchTimedWaitPods(t, f, cached, live)
			if !tc.served {
				expectTimedBootFailuresToWait(t, f, events)
				return
			}
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
				t.Fatalf("the pod served at second 5 and died twice, got step %d and failure %v", cs.CurrentStep, cs.Failed)
			}
		})
	}
}

func TestDispatch_TimedWaitUsesTheReplacementThatActuallyServed(t *testing.T) {
	f := stageTimedWait(t)
	cached, live := timedPodWithTwoLaterDeaths(f)
	events := dispatchTimedWaitPods(t, f, cached, live)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the replacement served at second 5 and died at seconds 60 and 130, got phase %s and failure %v", phaseOf(f.isvc), cs.Failed)
	}
	for _, event := range events {
		if strings.Contains(event, EventReasonCanaryPodCrashed) && strings.Contains(event, live.Name) {
			return
		}
	}
	t.Fatalf("the crash warning must name %s, got %v", live.Name, events)
}

func TestDispatch_TimedWaitKeepsServingTimesWithTheirPods(t *testing.T) {
	f := stageTimedWait(t)
	cached, live := timedPodWithTwoLaterDeaths(f)
	cached.UID = "previous"
	cached.CreationTimestamp = metav1.NewTime(f.t0.Add(-time.Minute))
	cached.Status.StartTime = cached.CreationTimestamp.DeepCopy()
	// The old pod served in the second Kubernetes created and accepted its replacement.
	created := metav1.NewTime(f.t0.Add(5 * time.Second))
	live.CreationTimestamp = created
	live.Status.StartTime = &created
	live.Status.ContainerStatuses[0].LastTerminationState.Terminated.StartedAt = metav1.NewTime(f.t0.Add(6 * time.Second))
	live.Status.Conditions[0].LastTransitionTime = created
	expectTimedBootFailuresToWait(t, f, dispatchTimedWaitPods(t, f, cached, live))
}

func TestDispatch_TimedWaitCountsDeathsAfterTheReplacementServed(t *testing.T) {
	f := stageTimedWait(t)
	cached, live := timedPodWithTwoLaterDeaths(f)
	// The pod first became Ready after its first run died.
	cached.Status.ContainerStatuses = timedWaitCanaryPod(f, false).Status.ContainerStatuses
	cached.Status.ContainerStatuses[0].LastTerminationState.Terminated.StartedAt = metav1.NewTime(f.t0.Add(2 * time.Second))
	servedAgainAt(cached, f.t0.Add(75*time.Second))
	dispatchTimedWaitPods(t, f, cached, live)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.Failed != nil || phaseOf(f.isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("one death after the pod served must keep step 0 paused, got step %d and failure %v", cs.CurrentStep, cs.Failed)
	}
}

func timedPodWithTwoLaterDeaths(f timedWaitFixture) (*corev1.Pod, *corev1.Pod) {
	cached := firstServingTimedPod(f)
	cached.UID = "serving-replacement"
	cached.Name = f.isvc.Name + "-engine-0-default-0"
	cached.CreationTimestamp = metav1.NewTime(f.t0)
	accepted := metav1.NewTime(f.t0.Add(time.Second))
	cached.Status.StartTime = &accepted
	mainStarted := f.t0.Add(2 * time.Second)
	cached.Status.ContainerStatuses = []corev1.ContainerStatus{runnerRunningSince(mainStarted)}
	servedAgainAt(cached, f.t0.Add(5*time.Second))

	live := cached.DeepCopy()
	live.Status.ContainerStatuses = timedWaitCanaryPod(f, true).Status.ContainerStatuses
	live.Status.ContainerStatuses[0].LastTerminationState.Terminated.StartedAt = metav1.NewTime(mainStarted)
	notReady(live)
	live.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.t0.Add(130 * time.Second))
	return cached, live
}

func TestServingPodTimesRequireTheWholeGang(t *testing.T) {
	f := stageTimedWait(t)
	observed := observedCanaryRevisions{
		targetHash: "target", minReadySeconds: 90,
		rows:    []v1beta1.OMENativeInstanceStatus{{Index: 0, RunningRevision: "engine-target", PodCount: 2}},
		runners: []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 1}},
	}
	leader := canaryRunnerPod("default", f.isvc.Name, "engine", "target", f.isvc.Name+"-engine-0-leader-0", v1beta1.RunnerNameLeader, "0")
	worker := canaryRunnerPod("default", f.isvc.Name, "engine", "target", f.isvc.Name+"-engine-0-worker-0", v1beta1.RunnerNameWorker, "0")
	leader.UID, worker.UID = "leader", "worker"
	servedAgainAt(leader, f.t0)
	servedAgainAt(worker, f.t0.Add(2*time.Second))
	together := f.t0.Add(5 * time.Second)
	worker.Status.Conditions = append(worker.Status.Conditions, corev1.PodCondition{
		Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(together),
	})
	if times := observed.servingPodTimes([]*corev1.Pod{leader}, together); len(times) != 0 {
		t.Fatalf("a leader without its worker cannot serve, got %v", times)
	}
	times := observed.servingPodTimes([]*corev1.Pod{leader, worker}, together)
	if !times[leader.UID].Equal(together) || !times[worker.UID].Equal(together) {
		t.Fatalf("both pods could serve at %v, got %v", together, times)
	}
}

func TestCanaryCrashUsesOnlyWorkersInTheGang(t *testing.T) {
	for _, tc := range []struct {
		name       string
		extraReady time.Duration
		copyOfSlot bool
		dying      int
		wantCrash  bool
		rowReady   time.Duration
	}{
		{"the leader dies after the gang served", 100 * time.Second, false, 0, true, 0},
		{"a worker outside the gang dies", 5 * time.Second, false, 3, false, 0},
		{"a second pod joins worker one after the leader served", 100 * time.Second, true, 0, true, 0},
		{"the second pod joined after the first exit", 100 * time.Second, true, 3, false, 0},
		{"the leader started before the gang served", 5 * time.Second, false, 0, true, 5 * time.Second},
		{"an extra worker started before the gang served", 5 * time.Second, false, 3, false, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			cached := timedGangWithExtraWorker(f, tc.extraReady)
			if tc.copyOfSlot {
				cached[3].Labels[query.LabelPodOrdinal] = "1"
			}
			pod := cached[tc.dying].DeepCopy()
			_, exited := timedPodWithTwoLaterDeaths(f)
			pod.Status = exited.Status
			if tc.copyOfSlot && tc.dying == 3 {
				// The copy became Ready on its second run at second 100.
				runner := timedWaitCanaryPod(f, false).Status.ContainerStatuses[0]
				runner.LastTerminationState = exited.Status.ContainerStatuses[0].LastTerminationState
				cached[tc.dying].Status.ContainerStatuses = []corev1.ContainerStatus{runner}
			}
			live := append([]*corev1.Pod(nil), cached...)
			live[tc.dying] = pod
			ready := f.t0.Add(tc.rowReady)
			row := instanceRow(0, v1beta1.OMENativeInstanceReady, "engine-target", &ready, 1)
			row.PodCount = 3
			observed := observedCanaryRevisions{
				targetHash: "target",
				runners:    []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 2}},
				rows:       []v1beta1.OMENativeInstanceStatus{row},
			}
			engine := v1beta1.EngineComponent
			group := rollout.CanaryGroup(f.isvc, rollout.Policies{})
			crash := canaryCrash(f.isvc, group, engine, observed, nil,
				map[v1beta1.ComponentType][]*corev1.Pod{engine: live},
				map[v1beta1.ComponentType][]*corev1.Pod{engine: cached}, f.now)
			if tc.wantCrash {
				if crash == nil || crash.PodName != pod.Name {
					t.Fatalf("the leader served at second 5 and died at seconds 60 and 130, got %v", crash)
				}
			} else if crash != nil {
				t.Fatalf("the gang still has its leader and workers 0 and 1, got a crash for %s", crash.PodName)
			}
		})
	}
}

func timedGangWithExtraWorker(f timedWaitFixture, extraReady time.Duration) []*corev1.Pod {
	leader, _ := timedPodWithTwoLaterDeaths(f)
	leader.Name = f.isvc.Name + "-engine-0-leader-0"
	leader.Labels[query.LabelRunner] = string(v1beta1.RunnerNameLeader)
	pods := []*corev1.Pod{leader}
	for _, number := range []string{"0", "1", "2"} {
		worker := leader.DeepCopy()
		worker.Name = f.isvc.Name + "-engine-0-worker-" + number
		worker.UID = types.UID(worker.Name)
		worker.Labels[query.LabelRunner] = string(v1beta1.RunnerNameWorker)
		worker.Labels[query.LabelPodOrdinal] = number
		pods = append(pods, worker)
	}
	servedAgainAt(pods[3], f.t0.Add(extraReady))
	return pods
}

func TestCanaryCrashReadsWhenTheFirstRunCouldServe(t *testing.T) {
	f := stageTimedWait(t)
	cached := timedGangWithExtraWorker(f, 5*time.Second)
	worker := cached[3]
	worker.Labels[query.LabelPodOrdinal] = "1"
	_, exited := timedPodWithTwoLaterDeaths(f)
	live := append([]*corev1.Pod(nil), cached...)
	live[3] = worker.DeepCopy()
	live[3].Status = exited.Status

	// Worker 1 served at second 5. The second pod in that position stayed
	// unready through its first exit at second 60.
	first := exited.Status.ContainerStatuses[0].LastTerminationState.Terminated
	waiting := runnerInCrashLoopBackOff(first.StartedAt.Time, first.FinishedAt.Time)
	waiting.RestartCount = 0
	worker.Status.ContainerStatuses = []corev1.ContainerStatus{waiting}
	notReady(worker)
	worker.Status.Conditions[0].LastTransitionTime = worker.CreationTimestamp
	ready := f.t0.Add(5 * time.Second)
	row := instanceRow(0, v1beta1.OMENativeInstanceReady, "engine-target", &ready, 1)
	row.PodCount = 3
	observed := observedCanaryRevisions{
		targetHash: "target",
		runners:    []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 2}},
		rows:       []v1beta1.OMENativeInstanceStatus{row},
	}
	engine := v1beta1.EngineComponent
	crash := canaryCrash(f.isvc, rollout.CanaryGroup(f.isvc, rollout.Policies{}), engine, observed, nil,
		map[v1beta1.ComponentType][]*corev1.Pod{engine: live}, map[v1beta1.ComponentType][]*corev1.Pod{engine: cached}, f.now)
	if crash != nil {
		t.Fatalf("the pod stayed unready through its first exit, got a crash for %s", crash.PodName)
	}
}

func TestDispatch_TimedWaitReadsAnExitWhileTheNextContainerIsBeingCreated(t *testing.T) {
	for _, tc := range []struct {
		name          string
		instanceReady time.Duration
		currentID     string
	}{
		{"the first run started after the instance served", time.Second, "containerd://second"},
		{"the node omits the current ID after the first run started", time.Second, ""},
		{"the first run ended before the instance served", 65 * time.Second, "containerd://second"},
		{"the node omits the current ID after the first run ended", 65 * time.Second, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			podClock := f
			podClock.t0 = f.t0.Add(-tc.instanceReady)
			f.now = podClock.t0.Add(165 * time.Second)
			cached, live := timedPodWithTwoLaterDeaths(podClock)
			runner := &live.Status.ContainerStatuses[0]
			first := runner.LastTerminationState
			first.Terminated.ContainerID = "containerd://first"
			second := runner.State.Terminated
			second.ContainerID = "containerd://second"

			// The node created the second container. Its last exit still describes the first.
			cached.Status.ContainerStatuses[0] = corev1.ContainerStatus{
				Name: runner.Name, RestartCount: 1, ContainerID: tc.currentID,
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
				LastTerminationState: first,
			}
			notReady(cached)
			cached.Status.Conditions[0].LastTransitionTime = first.Terminated.FinishedAt
			// The node now waits to restart the second container after its own exit.
			*runner = runnerInCrashLoopBackOff(second.StartedAt.Time, second.FinishedAt.Time)
			runner.ContainerID = second.ContainerID
			runner.LastTerminationState.Terminated.ContainerID = second.ContainerID
			expectTimedBootFailuresToWait(t, f, dispatchTimedWaitPods(t, f, cached, live))
		})
	}
}

func TestDispatch_TimedWaitDatesBothExitsFromService(t *testing.T) {
	for _, tc := range []struct {
		name           string
		instanceReady  time.Duration
		bornWithRunner bool
		cachedExit     bool
		liveWaiting    bool
		cachedServed   bool
	}{
		{name: "the pod and its first run start in the same second", instanceReady: 5 * time.Second, bornWithRunner: true, cachedExit: true},
		{name: "the instance serves when the first run exits", instanceReady: 60 * time.Second},
		{name: "the live pod records both exits", instanceReady: 65 * time.Second},
		{name: "the cache records the preceding exit", instanceReady: 65 * time.Second, cachedExit: true, liveWaiting: true},
		{name: "the pod served before the instance reported Ready", instanceReady: 65 * time.Second, cachedServed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			// The replica reports service at f.t0. Read the pod at second 165 of its history.
			podClock := f
			podClock.t0 = f.t0.Add(-tc.instanceReady)
			f.now = f.now.Add(-tc.instanceReady)
			cached, live := timedPodWithTwoLaterDeaths(podClock)
			last := &live.Status.ContainerStatuses[0]
			first := last.LastTerminationState.Terminated
			if tc.bornWithRunner {
				for _, pod := range []*corev1.Pod{cached, live} {
					pod.CreationTimestamp = first.StartedAt
					pod.Status.StartTime = first.StartedAt.DeepCopy()
				}
			}
			if tc.cachedExit {
				waiting := runnerInCrashLoopBackOff(first.StartedAt.Time, first.FinishedAt.Time)
				waiting.RestartCount = 0
				cached.Status.ContainerStatuses[0] = waiting
			}
			if tc.cachedServed {
				live.Status.Conditions[0].LastTransitionTime = first.FinishedAt
			} else {
				notReady(cached)
				cached.Status.ContainerStatuses[0].Ready = false
				cached.Status.Conditions[0].LastTransitionTime = cached.CreationTimestamp
			}
			if tc.liveWaiting {
				second := last.State.Terminated
				*last = runnerInCrashLoopBackOff(second.StartedAt.Time, second.FinishedAt.Time)
			}
			events := dispatchTimedWaitPods(t, f, cached, live)
			expectTimedBootFailuresToWait(t, f, events)
		})
	}
}

func TestDispatch_TimedWaitCountsTwoDeathsAfterStartup(t *testing.T) {
	f := stageTimedWait(t)
	cached, live := timedPodWithTwoLaterDeaths(f)
	// The first run died at second 60. The second served at 75 and died at 130.
	first := live.Status.ContainerStatuses[0].LastTerminationState
	cached.Status.ContainerStatuses = timedWaitCanaryPod(f, false).Status.ContainerStatuses
	cached.Status.ContainerStatuses[0].LastTerminationState = first
	servedAgainAt(cached, f.t0.Add(75*time.Second))
	// The live pod reports only the third run's exit. The cache still shows the first.
	third := runnerInCrashLoopBackOff(f.t0.Add(140*time.Second), f.t0.Add(160*time.Second))
	third.RestartCount = 2
	live.Status.ContainerStatuses[0] = third
	live.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.t0.Add(160 * time.Second))
	dispatchTimedWaitPods(t, f, cached, live)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the pod served at second 75 and died at 130 and 160, got step %d and failure %v", cs.CurrentStep, cs.Failed)
	}
}

func TestDispatch_TimedWaitUsesRecordedExitsWithoutAContainerStartTime(t *testing.T) {
	for _, view := range []string{"both exits in the live pod", "the first exit in the cache", "the first exit only in the live pod"} {
		t.Run(view, func(t *testing.T) {
			f := stageTimedWait(t)
			cached, live := timedWaitCanaryPod(f, false), timedWaitCanaryPod(f, true)
			cached.UID, live.UID = "serving", "serving"
			runner := &live.Status.ContainerStatuses[0]
			runner.State.Terminated.StartedAt = metav1.Time{}
			if view == "the first exit in the cache" {
				// The third run serves for the full wait. The cache still dates the first death.
				runner.LastTerminationState = runner.State
				runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{
					StartedAt: metav1.NewTime(f.t0.Add(132 * time.Second)),
				}}
				runner.RestartCount = 2
				servedAgainAt(live, f.t0.Add(135*time.Second))
				f.now = f.t0.Add(225 * time.Second)
			} else if view == "the first exit only in the live pod" {
				cached.Status.ContainerStatuses[0] = runnerRunningSince(f.t0)
				servedAgainAt(cached, f.t0)
			}
			events := dispatchTimedWaitPods(t, f, cached, live)
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
				t.Fatalf("the runner died at seconds 60 and 130, got step %d, phase %s and events %v", cs.CurrentStep, phaseOf(f.isvc), events)
			}
		})
	}
	t.Run("only the second exit has a time", func(t *testing.T) {
		f := stageTimedWait(t)
		cached, live := timedPodWithTwoLaterDeaths(f)
		runner := &live.Status.ContainerStatuses[0]
		runner.State.Terminated.StartedAt = metav1.Time{}
		runner.LastTerminationState.Terminated.FinishedAt = metav1.Time{}
		expectTimedBootFailuresToWait(t, f, dispatchTimedWaitPods(t, f, cached, live))
	})
}

func TestDispatch_TimedWaitReadsTheExitWhenTheNodeListsNoContainers(t *testing.T) {
	for _, tc := range []struct {
		name             string
		sawSecondRunning bool
		secondDied       bool
		cachedRestarts   int32
		sameSecond       bool
	}{
		{"both reads retain the first exit", true, false, 1, false},
		{"the cache saw the first exit before the restart", false, false, 0, false},
		{"two exits with a restart between the readings", false, true, 0, false},
		{"the first two containers exit in the same second across a restart", false, true, 0, true},
		{"the live pod reports the second exit", true, true, 1, false},
		{"both reads omit the current ID and date different exits", false, true, 1, false},
		{"different containers exit in the same second", false, true, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			cached := timedWaitCanaryPod(f, false)
			cached.UID = "serving"
			runner := &cached.Status.ContainerStatuses[0]
			runner.ContainerID = "containerd://second"
			runner.LastTerminationState.Terminated.ContainerID = "containerd://first"
			live := cached.DeepCopy()
			if !tc.sawSecondRunning {
				runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
				runner.ContainerID, runner.RestartCount, runner.Ready = "", tc.cachedRestarts, false
				notReady(cached)
				cached.Status.Conditions[0].LastTransitionTime = runner.LastTerminationState.Terminated.FinishedAt
			}
			current := &live.Status.ContainerStatuses[0]
			if tc.secondDied {
				current.LastTerminationState = timedWaitCanaryPod(f, true).Status.ContainerStatuses[0].State
				second := current.LastTerminationState.Terminated
				second.ContainerID = "containerd://second"
				if tc.sameSecond {
					second.StartedAt = runner.LastTerminationState.Terminated.FinishedAt
					second.FinishedAt = second.StartedAt
				}
			}
			// When the runtime lists no containers, the node keeps its last exit and restart count.
			current.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}
			current.Ready, current.ContainerID = false, ""
			notReady(live)
			live.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.t0.Add(140 * time.Second))
			events := dispatchTimedWaitPods(t, f, cached, live)
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if tc.secondDied {
				if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
					t.Fatalf("two different containers died, got step %d and events %v", cs.CurrentStep, events)
				}
				return
			}
			if cs.CurrentStep != 0 || cs.Failed != nil || phaseOf(f.isvc) != v1beta1.RolloutPhasePaused || len(events) != 0 {
				t.Fatalf("both reads report the same exit at second 60, got step %d, phase %s and events %v", cs.CurrentStep, phaseOf(f.isvc), events)
			}
		})
	}
}

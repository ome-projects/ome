package canary

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
)

// One of two engine instances serves the new version during a timed wait.
type timedWaitFixture struct {
	isvc *v1beta1.InferenceService
	t0   time.Time
	now  time.Time
}

// stageTimedWait presets a service whose step-0 wait started at t0 and
// whose cached pods show one restart the step waited out: the canary runner
// died at e1, runs again since s2 and serves since r1.
func stageTimedWait(t *testing.T) timedWaitFixture {
	t.Helper()
	t0 := time.Unix(100000, 0)
	isvc := canaryISVC(twoStepTimed(90*time.Second), nil)
	isvc.Name = "timed-wait"
	isvc.Namespace = "default"
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.OpenedAt = metav1.NewTime(t0.Add(-time.Minute))
	comps := isvc.Status.Components
	if comps == nil {
		comps = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	comps[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{
		RolloutPhase: v1beta1.RolloutPhasePaused,
		Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: coordination.PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "target"), Percent: 50},
			{RevisionName: coordination.PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "stable"), Percent: 50},
		},
	}
	isvc.Status.Components = comps
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "target",
		StableRevisionHash:    "stable",
		CurrentStep:           0,
		ObservedTrafficWeight: 50,
		StepEnteredTime:       &metav1.Time{Time: t0},
	})
	return timedWaitFixture{isvc: isvc, t0: t0, now: t0.Add(165 * time.Second)}
}

// timedWaitIR is the replica both views read through the live reader: its
// rows still serve, because the death the live pods show has not reached
// the replica's own publication yet.
func timedWaitIR(f timedWaitFixture) *v1beta1.InferenceReplica {
	name := f.isvc.Name + "-engine"
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Namespace: f.isvc.Namespace, Name: name, UID: canaryIRUID(name), Generation: 2,
	}}
	var two int32 = 2
	ir.Spec.Component = v1beta1.EngineComponent
	ir.Spec.Replicas = &two
	ir.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	ir.Status.CurrentRevision = name + "-stable"
	ir.Status.UpdateRevision = name + "-target"
	ir.Status.ObservedGeneration = 2
	ready := f.t0
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: name + "-target",
			ReadySince: &metav1.Time{Time: ready}, Incarnation: 1, PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: name + "-stable",
			ReadySince: &metav1.Time{Time: ready}, Incarnation: 1, PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1},
	}
	return ir
}

// timedWaitCanaryPod is the step's canary pod as one view reads it: the
// cached view still shows the run the first restart began, serving again
// since r1, while the live view shows the run that died again at e2.
func timedWaitCanaryPod(f timedWaitFixture, live bool) *corev1.Pod {
	e1 := f.t0.Add(60 * time.Second)
	s2 := f.t0.Add(70 * time.Second)
	r1 := f.t0.Add(75 * time.Second)
	e2 := f.t0.Add(130 * time.Second)
	pod := canaryPod(f.isvc.Namespace, f.isvc.Name, "engine", "target", f.isvc.Name+"-engine-0")
	if !live {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(r1)}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: constants.MainContainerName, RestartCount: 1, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(s2)}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(f.t0), FinishedAt: metav1.NewTime(e1),
			}},
		}}
		return pod
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(e2)}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, RestartCount: 1,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(s2), FinishedAt: metav1.NewTime(e2),
		}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(f.t0), FinishedAt: metav1.NewTime(e1),
		}},
	}}
	return pod
}

// timedWaitStablePod is the step's stable pod, serving in both views.
func timedWaitStablePod(f timedWaitFixture) *corev1.Pod {
	return canaryPod(f.isvc.Namespace, f.isvc.Name, "engine", "stable", f.isvc.Name+"-engine-1")
}

// dispatchTimedWaitExpiry runs the pass whose cached pods show the wait run
// out, with live pods one death ahead, and hands back the recorder's events.
func dispatchTimedWaitExpiry(t *testing.T, f timedWaitFixture, liveCanary *corev1.Pod) []string {
	t.Helper()
	return dispatchTimedWaitPods(t, f, timedWaitCanaryPod(f, false), liveCanary)
}

func dispatchTimedWaitPods(t *testing.T, f timedWaitFixture, cachedCanary, liveCanary *corev1.Pod) []string {
	t.Helper()
	ctx := context.Background()
	cached := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithRuntimeObjects(
		f.isvc,
		cachedCanary,
		timedWaitStablePod(f),
		canaryControllerRevision(f.isvc.Namespace, f.isvc.Name, "engine", "stable", 1),
		canaryControllerRevision(f.isvc.Namespace, f.isvc.Name, "engine", "target", 2),
	).Build()
	live := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithRuntimeObjects(
		liveCanary,
		timedWaitStablePod(f),
		timedWaitIR(f),
	).Build()
	rec := record.NewFakeRecorder(16)
	deps := DispatchDeps{
		Client: cached, Reader: live, ISVC: f.isvc, Recorder: rec, Now: f.now,
		ComponentRunnerPorts: canaryRunnerPorts(),
		Group:                rollout.CanaryGroup(f.isvc, rollout.Policies{}),
	}
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch at the wait's expiry: %v", err)
	}
	return eventsFrom(rec)
}

// A second death the cache has not delivered still stops the canary at the
// step that was waiting: the step never stages, the traffic is back on the
// stable revision, and the event names the pod that died.
func TestDispatch_TimedWaitExpiryStopsOnADeathOnlyTheLivePodsShow(t *testing.T) {
	f := stageTimedWait(t)
	events := dispatchTimedWaitExpiry(t, f, timedWaitCanaryPod(f, true))
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 {
		t.Fatalf("the canary must stay on the step whose wait ran out, got step %d", cs.CurrentStep)
	}
	if got := phaseOf(f.isvc); got != v1beta1.RolloutPhaseFailed {
		t.Fatalf("a canary pod that dies again inside its wait must stop the canary, got phase %q", got)
	}
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the stop must say the pod kept dying, got %+v", cs.Failed)
	}
	traffic := f.isvc.Status.Components[v1beta1.EngineComponent].Traffic
	wantStable := coordination.PerRevisionServiceName(f.isvc.Name, v1beta1.EngineComponent, "stable")
	if len(traffic) != 1 || traffic[0].RevisionName != wantStable || traffic[0].Percent != 100 {
		t.Fatalf("the step's split must be back on the stable revision alone: %+v", traffic)
	}
	var crashed []string
	for _, e := range events {
		if strings.Contains(e, EventReasonCanaryPodCrashed) {
			crashed = append(crashed, e)
		}
		if strings.Contains(e, EventReasonCanaryStepAdvanced) {
			t.Fatalf("the waiting step must never advance past a death: %q", e)
		}
	}
	wantOneWarningNaming(t, crashed, f.isvc.Name+"-engine-0")
}

// The cached runner is on its first run. The live runner is serving after one restart.
func TestDispatch_TimedWaitExpiryHoldsOnARestartOnlyTheLivePodsShow(t *testing.T) {
	f := stageTimedWait(t)
	e1 := f.t0.Add(150 * time.Second)
	liveCanary := canaryPod(f.isvc.Namespace, f.isvc.Name, "engine", "target", f.isvc.Name+"-engine-0")
	liveCanary.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(e1.Add(5 * time.Second))}}
	liveCanary.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, RestartCount: 1, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(e1.Add(2 * time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(f.t0), FinishedAt: metav1.NewTime(e1),
		}},
	}}
	liveCanary.UID = "canary-pod"
	cachedCanary := liveCanary.DeepCopy()
	cachedCanary.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(f.t0)}}
	cachedCanary.Status.ContainerStatuses = []corev1.ContainerStatus{runnerRunningSince(f.t0)}
	cachedCanary.Status.ContainerStatuses[0].Ready = true
	events := dispatchTimedWaitPods(t, f, cachedCanary, liveCanary)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 0 {
		t.Fatalf("a restart the cache missed must hold the step, got step %d", cs.CurrentStep)
	}
	if got := phaseOf(f.isvc); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("a single restart is a dip the wait covers, not a stop, got phase %q", got)
	}
	for _, e := range events {
		if strings.Contains(e, EventReasonCanaryStepAdvanced) {
			t.Fatalf("the step must not advance before a full wait since the restart: %q", e)
		}
		if strings.Contains(e, EventReasonCanaryPodCrashed) {
			t.Fatalf("a single restart is not a crash loop: %q", e)
		}
	}
}

// The live read changes nothing when every pod of the step serves: the
// cached and the live view agree, and the step advances once its wait runs
// out.
func TestDispatch_TimedWaitExpiryAdvancesWhenTheLivePodsAgree(t *testing.T) {
	f := stageTimedWait(t)
	events := dispatchTimedWaitExpiry(t, f, timedWaitCanaryPod(f, false))
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 {
		t.Fatalf("a full wait with every pod serving must advance, got step %d", cs.CurrentStep)
	}
	advanced := false
	for _, e := range events {
		if strings.Contains(e, EventReasonCanaryStepAdvanced) {
			advanced = true
		}
		if strings.Contains(e, EventReasonCanaryPodCrashed) {
			t.Fatalf("no pod died, so nothing must stop: %q", e)
		}
	}
	if !advanced {
		t.Fatalf("the advance must be said on the object, got %v", events)
	}
}

package canary

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
)

// A canary that serves and then keeps dying is the canary's verdict, not a
// capacity dip: the ladder parks at the step where it happened, nothing
// routes to the broken revision, and the operator's rollback or next push
// lands. A single restart is a capacity dip, not a crash. The stories
// below drive an eight-Instance engine through a timed ladder and break the
// canary inside the soak and after it.

func TestReconcile_CanaryCrashInSoakParksTheStep(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	rec := record.NewFakeRecorder(8)
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Recorder = rec
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves at 10%; the soak anchors here
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused || weightOn(isvc, in.Component, "new") != 10 {
		t.Fatalf("the first step must serve its split before the story starts, got phase %q traffic %+v", phaseOf(isvc), isvc.Status.Components[in.Component].Traffic)
	}

	// Eight seconds into the soak the canary pod is caught in a crash loop,
	// down again after the kubelet restarted it; this pass sees it down.
	in.Crash = engineCrash()
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.Now = t0.Add(8 * time.Second)
	mustReconcile(t, isvc, in)
	expectParkedOnCrash(t, isvc, in, rec, 0)

	// The pod is back and the soak has elapsed: the park holds, the step
	// does not move and the broken revision gets no traffic back.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 7}
	in.Now = t0.Add(30 * time.Second)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.CurrentStep != 0 || phaseOf(isvc) != v1beta1.RolloutPhaseFailed {
		t.Fatalf("an elapsed soak must not move a parked ladder, got step %d phase %q", cs.CurrentStep, phaseOf(isvc))
	}
	if w := weightOn(isvc, in.Component, "new"); w != 0 {
		t.Fatalf("a parked canary gets no traffic back when its pod returns, got %d%%", w)
	}

	// The operator rolls back: the revert drains the broken revision and
	// holds at RolledBack with the rejected revision recorded.
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	res := mustReconcile(t, isvc, in)
	if phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack || !res.RolledBack {
		t.Fatalf("a rollback must land on the park, got phase %q result %+v", phaseOf(isvc), res)
	}
	in.Crash = nil
	in.PerRevisionPods = map[string]int32{"old": 8}
	mustReconcile(t, isvc, in)
	cs = rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if phaseOf(isvc) != v1beta1.RolloutPhaseRolledBack || cs.RolledBackRevisionHash != "new" {
		t.Fatalf("the revert must complete with the rejected revision recorded, got phase %q status %+v", phaseOf(isvc), cs)
	}
	if w := weightOn(isvc, in.Component, "old"); w != 100 {
		t.Fatalf("the stable revision must own the traffic after the revert, got %d%%", w)
	}
}

func TestReconcile_CanaryCrashAfterSoakParksTheNextStep(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	rec := record.NewFakeRecorder(8)
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Recorder = rec
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves at 10%

	// The soak elapses with the canary healthy: the ladder moves on to stage
	// the final step while the first step's weight stands.
	in.Now = t0.Add(25 * time.Second)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePending || weightOn(isvc, in.Component, "new") != 10 {
		t.Fatalf("a healthy soak must advance to stage the next step under the standing weight, got step %d phase %q traffic %+v",
			cs.CurrentStep, phaseOf(isvc), isvc.Status.Components[in.Component].Traffic)
	}

	// The canary pod from the first step crash-loops while the next step stages.
	in.Crash = engineCrash()
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 5}
	in.Now = t0.Add(40 * time.Second)
	mustReconcile(t, isvc, in)
	expectParkedOnCrash(t, isvc, in, rec, 1)

	// More canary capacity coming up does not reopen the gate of a parked ladder.
	in.PerRevisionPods = map[string]int32{"new": 7, "old": 1}
	in.Now = t0.Add(90 * time.Second)
	mustReconcile(t, isvc, in)
	cs = rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhaseFailed || weightOn(isvc, in.Component, "new") != 0 {
		t.Fatalf("a parked ladder must not promote the broken revision, got step %d phase %q traffic %+v",
			cs.CurrentStep, phaseOf(isvc), isvc.Status.Components[in.Component].Traffic)
	}
}

// A canary pod that keeps dying after it served stops the unit at its step,
// and the stop names the crash: the hold reason is the detected crash loop,
// never the capacity wait's reason for a pod that never came up.
func TestReconcile_CanaryCrashLoopHoldNamesTheCrash(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
	rec := record.NewFakeRecorder(8)
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
	in.DesiredReplicas = 8
	in.Recorder = rec
	in.Now = t0
	mustReconcile(t, isvc, in) // the split serves at 10%; the timed wait starts here
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused || weightOn(isvc, in.Component, "new") != 10 {
		t.Fatalf("the first step must serve its split before the story starts, got phase %q traffic %+v", phaseOf(isvc), isvc.Status.Components[in.Component].Traffic)
	}

	// Eight seconds into the timed wait the canary pod is caught in a crash
	// loop, down again after the kubelet restarted it; this pass sees it down.
	in.Crash = engineCrash()
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
	in.Now = t0.Add(8 * time.Second)
	mustReconcile(t, isvc, in)

	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("a canary pod that keeps dying must stop the unit with the crash loop named, got %+v", cs.Failed)
	}
	events := drain(rec)
	held := false
	for _, ev := range events {
		if strings.Contains(ev, EventReasonCanaryRollHeld) && strings.Contains(ev, "(CrashLoop)") {
			held = true
		}
	}
	if !held {
		t.Fatalf("the hold event must name the crash loop, got %v", events)
	}
}

// TestReconcile_CanaryCrashIsNotAPodLoss pins the line between the two: a
// pod that is merely gone keeps the split and the step, and the same counts
// with a crash observed park the step.
func TestReconcile_CanaryCrashIsNotAPodLoss(t *testing.T) {
	for _, tc := range []struct {
		name  string
		crash *CanaryCrash
		want  rollout.CanaryState
	}{
		{"pod gone", nil, rollout.CanaryStateServing},
		{"pod crash-looping after serving", engineCrash(), rollout.CanaryStateFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := pinActiveRun(canaryISVC(soakedLadder(20*time.Second), nil))
			in := baseInputs(isvc, map[string]int32{"new": 1, "old": 7})
			in.DesiredReplicas = 8
			mustReconcile(t, isvc, in)
			in.PerRevisionPods = map[string]int32{"new": 0, "old": 7}
			in.Crash = tc.crash
			in.Now = in.Now.Add(5 * time.Second)
			mustReconcile(t, isvc, in)
			cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
			if got := rollout.StateOf(cs, phaseOf(isvc), 2); got != tc.want {
				t.Fatalf("state %q, want %q", got, tc.want)
			}
		})
	}
}

// handLadder is the ladder of a two-Instance engine whose canary is held by a
// re-pin: a quarter, then half, each soaked, then the rest.
func handLadder() []v1beta1.RolloutGroupStep {
	soak := &metav1.Duration{Duration: 20 * time.Second}
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 25, Pause: &v1beta1.RolloutPause{Duration: soak}},
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: soak}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// TestReconcile_CanaryPodDeletedAtAHoldSurvivesTheResumeAndTheRelease walks
// a two-Instance engine to a pre-step hold, deletes the canary pod by hand
// under it, applies the inert resume, waits out the pod's return and releases
// the hold with a promote: the hold survives the deletion, nothing parks, and
// the ladder reaches Stable.
func TestReconcile_CanaryPodDeletedAtAHoldSurvivesTheResumeAndTheRelease(t *testing.T) {
	isvc := pinActiveRun(canaryISVC(handLadder(), nil))
	rec := record.NewFakeRecorder(8)
	t0 := time.Unix(100000, 0)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 1})
	in.DesiredReplicas = 2
	in.Recorder = rec
	in.Now = t0
	mustReconcile(t, isvc, in) // the first split serves at 25%
	in.Now = t0.Add(25 * time.Second)
	mustReconcile(t, isvc, in) // the soak elapsed: the second step stages
	mustReconcile(t, isvc, in) // its capacity is already up: it serves at 50%
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePaused || weightOn(isvc, in.Component, "new") != 50 {
		t.Fatalf("the second split must serve before the hold, got step %d phase %q traffic %+v", cs.CurrentStep, phaseOf(isvc), isvc.Status.Components[in.Component].Traffic)
	}
	// A re-pin clamps the ladder: the step holds for an explicit promote.
	cs.PreStepHold = true
	in.Now = t0.Add(30 * time.Second)
	mustReconcile(t, isvc, in)
	expectState := func(want rollout.CanaryState, when string) {
		t.Helper()
		cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
		if got := rollout.StateOf(cs, phaseOf(isvc), len(handLadder())); got != want {
			t.Fatalf("%s: state %q, want %q (phase %q, step %d, failed %+v)", when, got, want, phaseOf(isvc), cs.CurrentStep, cs.Failed)
		}
	}
	expectState(rollout.CanaryStatePreHold, "after the re-pin")

	// The canary pod is deleted by hand: the pass reads the pod on its way
	// out and sees the capacity dip.
	in.Now = t0.Add(40 * time.Second)
	in.Crash = deletedCanaryPodReading(isvc, in.Now)
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 1}
	mustReconcile(t, isvc, in)
	expectState(rollout.CanaryStatePreHold, "after the deletion")
	cs = rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.CurrentStep != 1 || cs.ObservedTrafficWeight != 50 {
		t.Fatalf("a deleted pod is a dip: the hold keeps its step and weight, got step %d weight %d", cs.CurrentStep, cs.ObservedTrafficWeight)
	}
	select {
	case ev := <-rec.Events:
		t.Fatalf("a deletion must not be announced as a death, got %q", ev)
	default:
	}

	// The resume is inert at a live hold: consumed, nothing moves.
	in.Crash = nil
	annotate(isvc, constants.RolloutResumeAnnotation, "new")
	in.Now = t0.Add(45 * time.Second)
	res := mustReconcile(t, isvc, in)
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutResumeAnnotation {
		t.Fatalf("a resume at a live hold is consumed and ignored, got consume %v", res.Consume)
	}
	delete(isvc.Annotations, constants.RolloutResumeAnnotation)
	expectState(rollout.CanaryStatePreHold, "after the resume")

	// The replacement pod returns; the hold still waits for its release.
	in.PerRevisionPods = map[string]int32{"new": 1, "old": 1}
	in.Now = t0.Add(60 * time.Second)
	mustReconcile(t, isvc, in)
	expectState(rollout.CanaryStatePreHold, "after the pod's return")

	// The release: a promote opens the hold, the soaked step moves on, the
	// final step cuts over and the unit reads Stable.
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	in.Now = t0.Add(85 * time.Second)
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	for _, pods := range []map[string]int32{{"new": 1, "old": 1}, {"new": 2}} {
		in.PerRevisionPods = pods
		in.Now = in.Now.Add(10 * time.Second)
		mustReconcile(t, isvc, in)
		mustReconcile(t, isvc, in)
	}
	cs = rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable || cs.Failed != nil || int(cs.CurrentStep) != len(handLadder()) {
		t.Fatalf("the ladder must reach Stable after the release, got phase %q step %d failed %+v", phaseOf(isvc), cs.CurrentStep, cs.Failed)
	}
}

// repairRow is the row of an Instance a repair is rebuilding at
// incarnation: Restarting, with the repair's operation.
func repairRow(index int32, revision string, readySince *time.Time, incarnation int64) v1beta1.OMENativeInstanceStatus {
	row := instanceRow(index, v1beta1.OMENativeInstanceRestarting, revision, readySince, incarnation)
	row.Operation = repairOperation(index)
	return row
}

func TestCrashedCanaryPod(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(time.Minute) // the canary's anchor, after the Instance entered Ready
	after := since.Add(30 * time.Second)
	observed := func(rows ...v1beta1.OMENativeInstanceStatus) observedCanaryRevisions {
		return observedCanaryRevisions{targetHash: "new", rows: rows, fromIR: true, statusFresh: true}
	}
	readyRow := instanceRow(3, v1beta1.OMENativeInstanceReady, "svc-engine-new", &ready, 1)
	for _, tc := range []struct {
		name     string
		observed observedCanaryRevisions
		pods     []*corev1.Pod
		wantPod  string
		detail   string
	}{
		{"a runner that died once after serving is a single restart, not a crash", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerDied(after))}, "", ""},
		{"a runner that died twice after serving", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "svc-engine-3", "container ome-container Error (exit 1)"},
		{"a run with no recorded termination is a start, not a death", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerRunningSince(after))}, "", ""},
		{"a runner dead once and not restarted yet is a single death", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerStillDead(after))}, "", ""},
		{"a runner dead again before the kubelet restarts it", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerDeadAgain(after))}, "svc-engine-3", "container ome-container OOMKilled (exit 137)"},
		{"a pod under deletion is never read, whatever it carries", observed(readyRow), []*corev1.Pod{deleting(crashPod("new", 3, 1, runnerDied(after)))}, "", ""},
		{"a pod deleted by hand stops its runner cleanly", observed(readyRow), []*corev1.Pod{deleting(stoppedPod("new", 3, 1, 0, "Completed", after, corev1.PodSucceeded))}, "", ""},
		{"a pod deleted by hand is stopped by the kubelet's term signal", observed(readyRow), []*corev1.Pod{deleting(stoppedPod("new", 3, 1, 143, "Error", after, corev1.PodRunning))}, "", ""},
		{"a pod deleted by hand is killed after its grace", observed(readyRow), []*corev1.Pod{deleting(stoppedPod("new", 3, 1, 137, "Error", after, corev1.PodFailed))}, "", ""},
		{"a terminal pod is a loss the workload recycles", observed(readyRow), []*corev1.Pod{stoppedPod("new", 3, 1, 137, "Error", after, corev1.PodFailed)}, "", ""},
		{"a boot crash before Ready is not a death after serving", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerDied(ready.Add(-time.Second)))}, "", ""},
		{"a death before the canary began is not the canary's", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, runnerDied(since.Add(-time.Second)))}, "", ""},
		{"the stable revision's crash loop is not the canary's", observed(readyRow, instanceRow(1, v1beta1.OMENativeInstanceReady, "svc-engine-old", &ready, 1)), []*corev1.Pod{crashPod("old", 1, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "", ""},
		{"a row that never served has no serving run to lose", observed(instanceRow(3, v1beta1.OMENativeInstanceReady, "svc-engine-new", nil, 1)), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "", ""},
		{"a rolling row's restarts are the roll", observed(instanceRow(3, v1beta1.OMENativeInstanceUpdating, "svc-engine-old", &ready, 1)), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "", ""},
		{"a repair drains the pod set that crash-looped", observed(repairRow(3, "svc-engine-new", &ready, 2)), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "svc-engine-3", "container ome-container Error (exit 1)"},
		{"a repair drains a pod set that died once: a single death", observed(repairRow(3, "svc-engine-new", &ready, 2)), []*corev1.Pod{crashPod("new", 3, 1, runnerDied(after))}, "", ""},
		{"a repair's rebuilt pod boots like any fresh pod", observed(repairRow(3, "svc-engine-new", &ready, 2)), []*corev1.Pod{crashPod("new", 3, 2, runnerDiedTwice(after, after.Add(30*time.Second)))}, "", ""},
		{"a settled row published Restarting for its crashed set speaks for its pod", observed(instanceRow(3, v1beta1.OMENativeInstanceRestarting, "svc-engine-new", &ready, 1)), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "svc-engine-3", "container ome-container Error (exit 1)"},
		{"a settled row published Restarting whose pod died once is a single death", observed(instanceRow(3, v1beta1.OMENativeInstanceRestarting, "svc-engine-new", &ready, 1)), []*corev1.Pod{crashPod("new", 3, 1, runnerDied(after))}, "", ""},
		{"a sidecar's crash loop leaves the serving process alone", observed(readyRow), []*corev1.Pod{crashPod("new", 3, 1, func() corev1.ContainerStatus {
			s := runnerDiedTwice(after, after.Add(30*time.Second))
			s.Name = "sidecar"
			return s
		}())}, "", ""},
		{"a pod with no row has no anchor", observed(), []*corev1.Pod{crashPod("new", 3, 1, runnerDiedTwice(after, after.Add(30*time.Second)))}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := crashedCanaryPod(v1beta1.EngineComponent, tc.observed, tc.pods, since)
			if tc.wantPod == "" {
				if got != nil {
					t.Fatalf("no crash expected, got %+v", got)
				}
				return
			}
			if got == nil || got.PodName != tc.wantPod || got.Detail != tc.detail || got.Component != v1beta1.EngineComponent {
				t.Fatalf("crash %+v, want pod %q detail %q", got, tc.wantPod, tc.detail)
			}
		})
	}
}

// TestCrashAnchor pins where the death count begins: the open of the run
// the canary is bound to, the same at every step, and nowhere for a unit
// that is not armed or has no run.
func TestCrashAnchor(t *testing.T) {
	now := time.Unix(100000, 0)
	opened := now.Add(-time.Hour)
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	isvc.Status.Rollout.ActiveRun.OpenedAt = metav1.NewTime(opened)
	if got := crashAnchor(isvc, nil, now); !got.Equal(now) {
		t.Fatalf("an unarmed unit anchors at now, got %v", got)
	}
	for _, cs := range []*v1beta1.CanaryStatus{
		{StepEnteredTime: &metav1.Time{Time: opened}},
		{CurrentStep: 2, StepEnteredTime: &metav1.Time{Time: now.Add(-time.Minute)}},
		{},
	} {
		if got := crashAnchor(isvc, cs, now); !got.Equal(opened) {
			t.Fatalf("an armed unit anchors at the open of its run at every step, got %v for %+v", got, cs)
		}
	}
	if got := crashAnchor(canaryISVC(twoStep(), nil), &v1beta1.CanaryStatus{CurrentStep: 1}, now); !got.Equal(now) {
		t.Fatalf("a unit with no pinned run reads no death, got %v", got)
	}
}

func TestMemberRetargeted(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	if !memberRetargeted(isvc, v1beta1.EngineComponent) {
		t.Fatal("a member the run recorded no target for is read as retargeted")
	}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "rold", StableRevision: "rold"},
	)
	if !memberRetargeted(isvc, v1beta1.EngineComponent) {
		t.Fatal("a member moved off its stable revision is retargeted")
	}
	if memberRetargeted(isvc, v1beta1.RouterComponent) {
		t.Fatal("a member the run left on its stable revision is not")
	}
}

// TestDispatch_CanaryPodDeathParksFromPodsAndRows drives the wiring: the
// dispatcher reads the deaths from the live pods against the IR's rows and
// the step machine parks on a crash loop with the pod named, while a single
// restart, the same loop on a stable pod, a deletion seen on its way out
// and a deletion seen only through its fresh replacement leave the ladder
// where it is.
func TestDispatch_CanaryPodDeathParksFromPodsAndRows(t *testing.T) {
	type fault int
	const (
		restartedOnce fault = iota
		crashLooping
		deletedByHand
		replacedByFreshPod
	)
	for _, tc := range []struct {
		name      string
		victim    string
		fault     fault
		wantPhase v1beta1.RolloutPhase
	}{
		{"canary pod restarted once", "target-3", restartedOnce, v1beta1.RolloutPhasePaused},
		{"canary pod in a crash loop", "target-3", crashLooping, v1beta1.RolloutPhaseFailed},
		{"stable pod in a crash loop", "stable-1", crashLooping, v1beta1.RolloutPhasePaused},
		{"canary pod deleted by hand", "target-3", deletedByHand, v1beta1.RolloutPhasePaused},
		{"canary pod deleted and replaced by a fresh pod with no restart", "target-3", replacedByFreshPod, v1beta1.RolloutPhasePaused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := "default"
			n4 := 4
			isvc := canaryISVC(twoStep(), nil)
			isvc.Namespace = ns
			isvc.Name = "crash-wire"
			isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n4}}
			pinActiveRun(isvc)
			t0 := time.Unix(100000, 0)
			// The run opened before the target pods served, as a push does.
			isvc.Status.Rollout.ActiveRun.OpenedAt = metav1.NewTime(t0.Add(-5 * time.Minute))
			readyAt := t0.Add(-2 * time.Minute)

			engineIR := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "crash-wire-engine", UID: canaryIRUID("crash-wire-engine"), Generation: 2}}
			engineIR.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
			engineIR.Status.CurrentRevision = "crash-wire-engine-stable"
			engineIR.Status.UpdateRevision = "crash-wire-engine-target"
			engineIR.Status.ObservedGeneration = engineIR.Generation
			engineIR.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
				instanceRow(0, v1beta1.OMENativeInstanceReady, "crash-wire-engine-stable", &readyAt, 1),
				instanceRow(1, v1beta1.OMENativeInstanceReady, "crash-wire-engine-stable", &readyAt, 1),
				instanceRow(2, v1beta1.OMENativeInstanceReady, "crash-wire-engine-target", &readyAt, 1),
				instanceRow(3, v1beta1.OMENativeInstanceReady, "crash-wire-engine-target", &readyAt, 1),
			}
			c := fake.NewClientBuilder().
				WithScheme(canaryScheme(t)).
				WithStatusSubresource(&v1beta1.InferenceReplica{}).
				WithRuntimeObjects(
					isvc,
					engineIR,
					canaryPod(ns, isvc.Name, "engine", "stable", "stable-0"),
					canaryPod(ns, isvc.Name, "engine", "stable", "stable-1"),
					canaryPod(ns, isvc.Name, "engine", "target", "target-2"),
					canaryPod(ns, isvc.Name, "engine", "target", "target-3"),
					canaryControllerRevision(ns, isvc.Name, "engine", "stable", 1),
					canaryControllerRevision(ns, isvc.Name, "engine", "target", 2),
				).
				Build()
			ctx := context.Background()
			rec := record.NewFakeRecorder(16)
			deps := DispatchDeps{Client: c, Reader: c, Recorder: rec, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{}), Now: t0}
			syncInstanceRows(t, c, isvc, v1beta1.EngineComponent)
			if _, err := Dispatch(ctx, deps); err != nil {
				t.Fatalf("Dispatch arming the canary: %v", err)
			}
			if got := isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase; got != v1beta1.RolloutPhasePaused {
				t.Fatalf("the split must serve before the story starts, got %q", got)
			}

			// Twenty seconds into the hold the victim's runner dies once and
			// the kubelet brings it back, or dies again after that; or the pod
			// is deleted by hand, seen on its way out with its runner stopped,
			// or seen only as a fresh replacement that is still coming up.
			pod := &corev1.Pod{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tc.victim}, pod); err != nil {
				t.Fatal(err)
			}
			died := t0.Add(20 * time.Second)
			switch tc.fault {
			case replacedByFreshPod:
				if err := c.Delete(ctx, pod); err != nil {
					t.Fatal(err)
				}
				pod = canaryPod(ns, isvc.Name, "engine", "target", tc.victim)
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerRunningSince(died.Add(5 * time.Second))}
				if err := c.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
			case restartedOnce:
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDied(died)}
			case crashLooping:
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDiedTwice(died, died.Add(5*time.Second))}
			case deletedByHand:
				pod.Finalizers = []string{"test.ome.io/hold"}
				if err := c.Update(ctx, pod); err != nil {
					t.Fatal(err)
				}
				if err := c.Delete(ctx, pod); err != nil {
					t.Fatal(err)
				}
				if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tc.victim}, pod); err != nil {
					t.Fatal(err)
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  constants.MainContainerName,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 143, Reason: "Error", FinishedAt: metav1.NewTime(died)}},
				}}
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
			}
			if err := c.Status().Update(ctx, pod); err != nil {
				t.Fatal(err)
			}
			deps.Now = t0.Add(30 * time.Second)
			syncInstanceRows(t, c, isvc, v1beta1.EngineComponent)
			if _, err := Dispatch(ctx, deps); err != nil {
				t.Fatalf("Dispatch after the death: %v", err)
			}
			if got := isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase; got != tc.wantPhase {
				t.Fatalf("phase %q, want %q (canary %+v)", got, tc.wantPhase, isvc.Status.Canary)
			}
			if tc.wantPhase != v1beta1.RolloutPhaseFailed {
				return
			}
			if isvc.Status.Canary.Failed == nil || isvc.Status.Canary.CurrentStep != 0 {
				t.Fatalf("the park must carry a reason at the step that broke, got %+v", isvc.Status.Canary)
			}
			traffic := isvc.Status.Components[v1beta1.EngineComponent].Traffic
			wantStable := coordination.PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "stable")
			if len(traffic) != 1 || traffic[0].RevisionName != wantStable || traffic[0].Percent != 100 {
				t.Fatalf("the park must return the split to the stable revision, got %+v", traffic)
			}
			select {
			case ev := <-rec.Events:
				if !strings.Contains(ev, EventReasonCanaryPodCrashed) || !strings.Contains(ev, tc.victim) {
					t.Fatalf("the park must name the pod that died, got %q", ev)
				}
			default:
				t.Fatal("the park must be announced with an event")
			}
		})
	}
}

// A second pod failure can stop the rollout at a later step.

// A canary pod's deaths after it served are the canary's for as long as its
// run is open, whatever step the ladder has reached: the first restarts the
// soak, the second parks the ladder at the step it is on. The stories below
// drive the four-Instance engine wire through a step advance between the two
// deaths, under the kubelet's in-place restart and under a restart policy
// that rebuilds the Instance; keep a boot death and a repair from before the
// run out of the count; and walk the exits of the park.

// threeStepTimed is a ladder with two soaked splits before the cutover, so a
// restart can be soaked out and advanced past twice.
func threeStepTimed(soak time.Duration) []v1beta1.RolloutGroupStep {
	pause := &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: soak}}
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 25, Pause: pause},
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: pause},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// runnerDiedAgain is the runner's status after restarts deaths: the run the
// last restart began at startedAt died at finishedAt, and the kubelet has
// started the next.
func runnerDiedAgain(restarts int32, startedAt, finishedAt time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: restarts,
		State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(finishedAt.Add(2 * time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(startedAt), FinishedAt: metav1.NewTime(finishedAt),
		}},
	}
}

// TestDispatch_SecondDeathAfterTheStepAdvancedParksTheNewStep: the canary
// pod dies once inside the first soak, the kubelet restarts it in place, it
// serves a full soak and the ladder advances; then the restarted run dies
// too. One death at each step is still two deaths of a pod that served, and
// the ladder parks at the step it is on.
func TestDispatch_SecondDeathAfterTheStepAdvancedParksTheNewStep(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 20*time.Second, t0)

	// Ten seconds into the soak target-3's runner dies; the kubelet has it
	// serving again two seconds later, and the soak measures from there.
	w.setRunner(t, "target-3", runnerDied(t0.Add(10*time.Second)), true)
	w.dispatchAt(t, t0.Add(25*time.Second))
	w.expectAt(t, 0, v1beta1.RolloutPhasePaused, "one death restarts the soak")
	w.dispatchAt(t, t0.Add(33*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "a full soak since the restart advances")

	// Forty seconds after it began serving again, with the ladder staging
	// the next step, the restarted run dies as well.
	w.setRunner(t, "target-3", runnerDiedTwice(t0.Add(10*time.Second), t0.Add(52*time.Second)), true)
	w.dispatchAt(t, t0.Add(53*time.Second))
	w.expectParked(t, 1, "target-3", "the second death, one step later")

	// The pod serving again for longer than a soak does not move the park.
	w.dispatchAt(t, t0.Add(3*time.Minute))
	if cs, phase := w.status(); phase != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 {
		t.Fatalf("a parked ladder must not move, got phase %q step %d", phase, cs.CurrentStep)
	}
}

// TestDispatch_RebuiltCanaryDyingAtALaterStepParksThere: under a restart
// policy that rebuilds the Instance, the canary pod dies after serving at
// the second split, the rebuilt pod serves a full soak, the ladder advances,
// and the rebuilt pod dies after serving too. The row carries the death that
// opened the rebuild, and the Instance's second death parks the ladder at
// the step it reached.
func TestDispatch_RebuiltCanaryDyingAtALaterStepParksThere(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armLadderCanaryWire(t, threeStepTimed(20*time.Second), t0)
	w.dispatchAt(t, t0.Add(21*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "the first soak elapsed")
	w.dispatchAt(t, t0.Add(22*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePaused, "the second split serves")

	// target-3 dies thirty seconds in and the policy rebuilds its Instance;
	// the replacement serves twenty seconds later and soaks from then.
	w.rebuildInstance(t, "target-3", 3, t0.Add(30*time.Second), t0.Add(31*time.Second))
	w.dispatchAt(t, t0.Add(32*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePaused, "a rebuild in flight is a dip that keeps the step")
	w.rebuiltServes(t, "target-3", 3, t0.Add(50*time.Second))
	w.dispatchAt(t, t0.Add(60*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePaused, "the soak measures from the rebuilt pod serving")
	w.dispatchAt(t, t0.Add(71*time.Second))
	w.expectAt(t, 2, v1beta1.RolloutPhasePending, "a full soak since the rebuilt pod served advances")

	// The rebuilt pod dies after serving, with the ladder staging the cutover.
	w.setRunner(t, "target-3", runnerStillDead(t0.Add(90*time.Second)), false)
	w.dispatchAt(t, t0.Add(91*time.Second))
	w.expectParked(t, 2, "target-3", "the rebuilt pod's own death, a step later")
}

// TestDispatch_BootDeathBeforeServingIsNotTheCanarys: the canary pod
// crashed once at boot, inside the run but before its Instance served. That
// death is not counted: the pod's first death after serving keeps the
// ladder, and its second parks it.
func TestDispatch_BootDeathBeforeServingIsNotTheCanarys(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 20*time.Second, t0)
	boot := t0.Add(-3 * time.Minute)
	w.setRunner(t, "target-3", runnerDied(boot), true)
	w.dispatchAt(t, t0.Add(21*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "a boot death does not hold the soak")

	w.setRunner(t, "target-3", runnerDiedTwice(boot, t0.Add(40*time.Second)), true)
	w.dispatchAt(t, t0.Add(41*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "one death after serving keeps the ladder")

	w.setRunner(t, "target-3", runnerDiedAgain(3, t0.Add(42*time.Second), t0.Add(80*time.Second)), true)
	w.dispatchAt(t, t0.Add(81*time.Second))
	w.expectParked(t, 1, "target-3", "the second death after serving")
}

// TestDispatch_RepairBeforeTheRunOpenedIsNotTheCanarys: the Instance was
// rebuilt for a death before the run opened, and the set that serves the
// canary revision is the rebuilt one. That repair is not the canary's: the
// pod's first death after serving keeps the ladder, and its second parks it.
func TestDispatch_RepairBeforeTheRunOpenedIsNotTheCanarys(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 20*time.Second, t0)
	w.mutateRow(t, 3, func(row *v1beta1.OMENativeInstanceStatus) {
		row.Incarnation = 2
		exit := int32(1)
		row.LastFailure = &v1beta1.InstanceTermination{PodName: "target-3", ContainerName: constants.MainContainerName,
			Reason: constants.StateReasonError, ExitCode: &exit, Time: metav1.NewTime(t0.Add(-10 * time.Minute))}
	})
	w.dispatchAt(t, t0.Add(21*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "the soak elapsed")

	w.setRunner(t, "target-3", runnerDied(t0.Add(40*time.Second)), true)
	w.dispatchAt(t, t0.Add(41*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "one death after serving keeps the ladder")

	w.setRunner(t, "target-3", runnerDiedTwice(t0.Add(40*time.Second), t0.Add(80*time.Second)), true)
	w.dispatchAt(t, t0.Add(81*time.Second))
	w.expectParked(t, 1, "target-3", "the second death after serving")
}

// TestCrashedCanaryPod_RunOpenedBeforeTheInstanceServed pins the reading
// against an anchor earlier than the Instance's entry into Ready: a death
// before the Instance served, and a repair from before the anchor, are not
// counted; a death after serving and a repair inside the anchor are.
func TestCrashedCanaryPod_RunOpenedBeforeTheInstanceServed(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(-10 * time.Minute)
	after := ready.Add(5 * time.Minute)
	observed := func(rows ...v1beta1.OMENativeInstanceStatus) observedCanaryRevisions {
		return observedCanaryRevisions{targetHash: "new", rows: rows, fromIR: true, statusFresh: true}
	}
	servingRow := instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &ready, 1)
	for _, tc := range []struct {
		name     string
		observed observedCanaryRevisions
		pods     []*corev1.Pod
		parks    bool
	}{
		{"a boot death and one death after serving", observed(servingRow),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(ready.Add(-time.Minute), after)))}, false},
		{"a boot death and two deaths after serving", observed(servingRow),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedAgain(3, after.Add(2*time.Second), after.Add(40*time.Second))))}, true},
		{"a repair from before the anchor and one death of the rebuilt pod", observed(rebuiltRow(5, since.Add(-time.Hour), ready, 2)),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 2, runnerDied(after)))}, false},
		{"a repair inside the anchor and one death of the rebuilt pod", observed(rebuiltRow(5, since.Add(time.Minute), ready, 2)),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 2, runnerDied(after)))}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := crashedCanaryPod(v1beta1.DecoderComponent, tc.observed, tc.pods, since)
			if (got != nil) != tc.parks {
				t.Fatalf("parks=%v, got %+v", tc.parks, got)
			}
		})
	}
}

// TestDispatch_SecondDeathAtAHeldFinalStepParksThroughTheCrashReading: the
// canary pod died once at the first step and came back; the final step
// wrote 100% traffic and is then held short of capacity by a canary pod
// deleted by hand, the stable instance still held. The pod's second death
// is read before the gate that holds the drain: the ladder parks at the
// final step with the traffic back on the stable instance and the pod
// named, on the pass that read the death.
func TestDispatch_SecondDeathAtAHeldFinalStepParksThroughTheCrashReading(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 20*time.Second, t0)
	w.setRunner(t, "target-3", runnerDied(t0.Add(10*time.Second)), true)
	w.dispatchAt(t, t0.Add(33*time.Second))
	w.expectAt(t, 1, v1beta1.RolloutPhasePending, "a full soak since the restart advances to the final step")

	// A third Instance rolls onto the canary revision: the final step's
	// capacity is met, 100% traffic lands, and the drain keeps the stable
	// instance held for a later pass to release.
	w.rollInstanceToTarget(t, 1, t0.Add(40*time.Second))
	w.dispatchAt(t, t0.Add(45*time.Second))
	cs, phase := w.status()
	if phase != v1beta1.RolloutPhasePromoting || cs.CurrentStep != 1 || cs.ObservedTrafficWeight != 100 {
		t.Fatalf("the final step must serve 100%% with the stable instance held, got phase %q status %+v", phase, cs)
	}

	// target-2 is deleted by hand: the drain is short of capacity and holds.
	if err := w.client.Delete(w.ctx, canaryPod(w.ns, w.isvc.Name, "engine", "target", "target-2")); err != nil {
		t.Fatal(err)
	}
	w.dispatchAt(t, t0.Add(50*time.Second))
	cs, phase = w.status()
	if phase != v1beta1.RolloutPhasePromoting || cs.CurrentStep != 1 || cs.Failed != nil {
		t.Fatalf("a drain short of capacity holds the final step, got phase %q status %+v", phase, cs)
	}

	// target-3 dies again, the second death of a pod that served.
	w.setRunner(t, "target-3", runnerDiedTwice(t0.Add(10*time.Second), t0.Add(55*time.Second)), true)
	w.dispatchAt(t, t0.Add(56*time.Second))
	w.expectParked(t, 1, "target-3", "the second death at the held final step")
	if cs, _ := w.status(); cs.Failed.Time == nil || !cs.Failed.Time.Time.Equal(t0.Add(56*time.Second)) {
		t.Fatalf("the park must be the crash reading's, stamped on the pass that read the death, got %+v", cs.Failed)
	}
}

// parkByRememberedDeaths drives the wire to the park of
// TestDispatch_SecondDeathAfterTheStepAdvancedParksTheNewStep and returns
// it with its events drained.
func parkByRememberedDeaths(t *testing.T, t0 time.Time) *timedCanaryWire {
	t.Helper()
	w := armTimedCanaryWire(t, 20*time.Second, t0)
	w.setRunner(t, "target-3", runnerDied(t0.Add(10*time.Second)), true)
	w.dispatchAt(t, t0.Add(33*time.Second))
	w.setRunner(t, "target-3", runnerDiedTwice(t0.Add(10*time.Second), t0.Add(52*time.Second)), true)
	w.dispatchAt(t, t0.Add(53*time.Second))
	w.expectParked(t, 1, "target-3", "the park the exits leave")
	return w
}

// TestDispatch_ParkByRememberedDeathsLeavesOnEachExit walks the exits of a
// park for deaths remembered across a step: a rollback drains the rejected
// revision and completes, a new push arms a fresh canary toward the pushed
// revision, a resume continues the steps at the stopped step and the deaths
// the pods still carry park it again, and a promote is not an exit.
func TestDispatch_ParkByRememberedDeathsLeavesOnEachExit(t *testing.T) {
	t0 := time.Unix(100000, 0)

	t.Run("rollback", func(t *testing.T) {
		w := parkByRememberedDeaths(t, t0)
		annotate(w.isvc, constants.RolloutRollbackAnnotation, "true")
		w.dispatchAt(t, t0.Add(time.Minute))
		cs, phase := w.status()
		if phase != v1beta1.RolloutPhaseRollingBack || cs.RolledBackRevisionHash != "target" || cs.Failed != nil {
			t.Fatalf("a rollback must leave the park and drain the rejected revision, got phase %q status %+v", phase, cs)
		}
		ir := &v1beta1.InferenceReplica{}
		if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: "soak-wire-engine"}, ir); err != nil {
			t.Fatal(err)
		}
		if ir.Spec.Pacing == nil || ir.Spec.Pacing.RollbackToRevision == nil || *ir.Spec.Pacing.RollbackToRevision != "soak-wire-engine-stable" {
			t.Fatalf("the revert must point the workload at the stable revision, got pacing %+v", ir.Spec.Pacing)
		}
		// The rejected pods drain and the stable revision takes their Instances.
		for _, name := range []string{"target-2", "target-3"} {
			if err := w.client.Delete(w.ctx, canaryPod(w.ns, w.isvc.Name, "engine", "target", name)); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range []string{"stable-2", "stable-3"} {
			if err := w.client.Create(w.ctx, canaryPod(w.ns, w.isvc.Name, "engine", "stable", name)); err != nil {
				t.Fatal(err)
			}
		}
		w.dispatchAt(t, t0.Add(2*time.Minute))
		if cs, phase := w.status(); phase != v1beta1.RolloutPhaseRolledBack || cs.RolledBackRevisionHash != "target" {
			t.Fatalf("the revert must complete with the rejected revision recorded, got phase %q status %+v", phase, cs)
		}
	})

	t.Run("new push", func(t *testing.T) {
		w := parkByRememberedDeaths(t, t0)
		// The push mints a revision, the run layer opens a fresh run toward
		// it and the replica names it as its target.
		opened := t0.Add(time.Minute)
		w.isvc.Status.Rollout.ActiveRun = &v1beta1.RolloutRun{
			RunID:           "test-next",
			OpenedAt:        metav1.NewTime(opened),
			PinnedAt:        metav1.NewTime(opened),
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "fixed", StableRevision: "stable"}},
			Plan:            w.isvc.Status.Rollout.ActiveRun.Plan,
		}
		if err := w.client.Create(w.ctx, canaryControllerRevision(w.ns, w.isvc.Name, "engine", "fixed", 3)); err != nil {
			t.Fatal(err)
		}
		ir := &v1beta1.InferenceReplica{}
		if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: "soak-wire-engine"}, ir); err != nil {
			t.Fatal(err)
		}
		ir.Status.UpdateRevision = "soak-wire-engine-fixed"
		if err := w.client.Status().Update(w.ctx, ir); err != nil {
			t.Fatal(err)
		}
		w.dispatchAt(t, opened.Add(time.Second))
		cs, phase := w.status()
		if phase != v1beta1.RolloutPhasePending || cs.CurrentStep != 0 || cs.CanaryRevisionHash != "fixed" || cs.Failed != nil {
			t.Fatalf("a new push must arm a fresh canary toward the pushed revision, got phase %q status %+v", phase, cs)
		}
	})

	t.Run("resume", func(t *testing.T) {
		w := parkByRememberedDeaths(t, t0)
		annotate(w.isvc, constants.RolloutResumeAnnotation, "target")
		w.deps.Now = t0.Add(time.Minute)
		out, err := Dispatch(w.ctx, w.deps)
		if err != nil {
			t.Fatal(err)
		}
		cs, phase := w.status()
		if phase != v1beta1.RolloutPhasePending || cs.CurrentStep != 1 || cs.Failed != nil {
			t.Fatalf("a resume must continue the steps at the step the stop interrupted, got phase %q status %+v", phase, cs)
		}
		if len(out.Consume) != 1 || out.Consume[0] != constants.RolloutResumeAnnotation {
			t.Fatalf("the resume must be handed back for removal, got consume %v", out.Consume)
		}
		// The pods still carry their deaths, and the run is the same: the
		// re-entered ladder parks again where it stands.
		w.dispatchAt(t, t0.Add(70*time.Second))
		w.expectParked(t, 1, "target-3", "the pass after the resume")
	})

	t.Run("promote is not an exit", func(t *testing.T) {
		w := parkByRememberedDeaths(t, t0)
		annotate(w.isvc, constants.RolloutPromoteAnnotation, "target")
		w.deps.Now = t0.Add(time.Minute)
		out, err := Dispatch(w.ctx, w.deps)
		if err != nil {
			t.Fatal(err)
		}
		if cs, phase := w.status(); phase != v1beta1.RolloutPhaseFailed || cs.CurrentStep != 1 || cs.Failed == nil {
			t.Fatalf("a promote must leave the park where it is, got phase %q status %+v", phase, cs)
		}
		if len(out.Consume) != 0 || w.isvc.Annotations[constants.RolloutPromoteAnnotation] != "target" {
			t.Fatalf("a promote at a park is not applied, got consume %v annotations %v", out.Consume, w.isvc.Annotations)
		}
	})
}

// Pod termination records distinguish a single restart from repeated failures.

// A crash loop parks the canary; a single restart does not. The readings
// below are one canary Instance of a decoder, Ready since before the
// canary's anchor, whose pod the kubelet restarts in place or the restart
// policy rebuilds. A death is evidenced by a recorded termination or a
// restart count on the pod itself, never by the Instance's readiness.

// runnerDiedTwice is the runner's status after two deaths: the run the
// first restart began died at second, and the kubelet restarted it again.
func runnerDiedTwice(first, second time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: 2,
		State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(second.Add(2 * time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(first.Add(2 * time.Second)), FinishedAt: metav1.NewTime(second),
		}},
	}
}

// rebuiltRow is the row of an Instance the restart policy rebuilt after
// its pod died at failedAt: the rebuilt set entered Ready at readyAt and
// the death that opened the rebuild is recorded on the row.
func rebuiltRow(index int32, failedAt, readyAt time.Time, incarnation int64) v1beta1.OMENativeInstanceStatus {
	row := instanceRow(index, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &readyAt, incarnation)
	exit := int32(1)
	row.LastFailure = &v1beta1.InstanceTermination{PodName: "svc-decoder-5-default-0", ContainerName: constants.MainContainerName,
		Reason: "Error", ExitCode: &exit, Time: metav1.NewTime(failedAt)}
	return row
}

func TestCanaryCountsRecordedRunnerExits(t *testing.T) {
	open := time.Unix(100000, 0)
	first := open.Add(time.Second)
	ready := first.Add(time.Minute)
	second := ready.Add(time.Second)
	zero := int32(0)
	for _, tc := range []struct {
		name      string
		container string
		reason    string
		code      *int32
		exited    bool
	}{
		{name: "scheduler waited for a node", reason: workloadtypes.WaitingReasonUnschedulable},
		{name: "runner waited for its image", container: constants.MainContainerName, reason: "ImagePullBackOff"},
		{name: "sidecar exited", container: "sidecar", reason: "Completed", code: &zero},
		{name: "runner exited successfully", container: constants.MainContainerName, reason: "Completed", code: &zero, exited: true},
		{name: "runner restarted without a recorded exit code", container: constants.MainContainerName, reason: workloadtypes.RunnerExitUnobservedReason, exited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := rebuiltRow(5, first, ready, 2)
			row.LastFailure.ContainerName, row.LastFailure.Reason, row.LastFailure.ExitCode = tc.container, tc.reason, tc.code
			observed := observedCanaryRevisions{targetHash: "new", rows: []v1beta1.OMENativeInstanceStatus{row}}
			pod := crashPod("new", 5, 2, runnerRunningSince(ready))
			pods := []*corev1.Pod{pod}
			want := time.Time{}
			if tc.exited {
				want = first
			}
			if restart := latestCanaryRestart(observed, pods); !restart.Equal(want) {
				t.Errorf("restart time before the current runner exited = %v, want %v", restart, want)
			}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDied(second)}
			if crash := crashedCanaryPod(v1beta1.EngineComponent, observed, pods, open); (crash != nil) != tc.exited {
				t.Errorf("one exit after the recorded %s gave crash %v, want crash %t", tc.reason, crash, tc.exited)
			}
		})
	}
}

func TestTimedCanaryReadsOneExitWithoutContainerIDs(t *testing.T) {
	for _, tc := range []struct {
		name         string
		missingStart bool
		secondExit   bool
		liveID       string
	}{
		{name: "both readers saw the first exit"},
		{name: "only the cache has the start time", missingStart: true},
		{name: "the live reader retains the first container ID", liveID: "containerd://first"},
		{name: "the live reader saw a second exit", secondExit: true},
		{name: "the live reader identifies the second container", secondExit: true, liveID: "containerd://second"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			cached := timedWaitCanaryPod(f, false)
			cached.UID = "serving-pod"
			live := cached.DeepCopy()
			runner := &live.Status.ContainerStatuses[0]
			if tc.missingStart {
				runner.LastTerminationState.Terminated.StartedAt = metav1.Time{}
			}
			if tc.secondExit {
				runner.LastTerminationState = timedWaitCanaryPod(f, true).Status.ContainerStatuses[0].State
			}
			runner.LastTerminationState.Terminated.ContainerID = tc.liveID
			cached.Status.ContainerStatuses[0].ContainerID = "containerd://second"
			cached.Status.ContainerStatuses[0].LastTerminationState.Terminated.ContainerID = "containerd://first"
			if _, err := query.PodCacheTransform()(cached); err != nil {
				t.Fatal(err)
			}
			// The cache saw the second run serving. The live pod is waiting for a container.
			runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}
			runner.Ready = false
			notReady(live)
			live.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.now)
			events := dispatchTimedWaitPods(t, f, cached, live)
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if tc.secondExit {
				if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
					t.Fatalf("the runner exited at seconds 60 and 130. Got step %d and events %v", cs.CurrentStep, events)
				}
				return
			}
			if cs.Failed != nil || cs.CurrentStep != 0 || phaseOf(f.isvc) != v1beta1.RolloutPhasePaused || len(events) != 0 {
				t.Fatalf("both readings report one exit at second 60. Got step %d, failure %v, events %v", cs.CurrentStep, cs.Failed, events)
			}
		})
	}
}

func TestTimedCanaryCountsDifferentExitCodesInOneSecond(t *testing.T) {
	f := stageTimedWait(t)
	cached := timedWaitCanaryPod(f, false)
	cached.UID = "serving-pod"
	first := &cached.Status.ContainerStatuses[0]
	first.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
	first.RestartCount, first.Ready = 0, false
	finished := first.LastTerminationState.Terminated.FinishedAt
	notReady(cached)
	cached.Status.Conditions[0].LastTransitionTime = finished
	live := cached.DeepCopy()
	second := &live.Status.ContainerStatuses[0]
	second.RestartCount = 1
	// The node dates both exits in the same second and omits the second run's start.
	second.LastTerminationState.Terminated.StartedAt = metav1.Time{}
	second.LastTerminationState.Terminated.ExitCode = 137
	events := dispatchTimedWaitPods(t, f, cached, live)
	cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("two different exit codes at second 60 gave step %d and events %v", cs.CurrentStep, events)
	}
}

func TestTimedCanaryCountsTheNextContainerExit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		sameSecond   bool
		knownStart   bool
		currentID    string
		bootRestarts int32
		omitStart    bool
		twoExits     bool
	}{
		{name: "the node retains the first exit"},
		{name: "the node retains the first exit after a startup restart", bootRestarts: 1},
		{name: "the node sees a second exit after a startup restart", bootRestarts: 1, twoExits: true, omitStart: true},
		{name: "the node saw another exit after the restart", twoExits: true},
		{name: "the current container exited in the same second", twoExits: true, sameSecond: true, currentID: "containerd://second"},
		{name: "the two containers started at different times", twoExits: true, sameSecond: true, knownStart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stageTimedWait(t)
			cached := timedWaitCanaryPod(f, false)
			cached.UID = "serving-pod"
			first := &cached.Status.ContainerStatuses[0]
			first.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
			first.RestartCount, first.Ready = tc.bootRestarts, false
			first.LastTerminationState.Terminated.ContainerID = "containerd://first"
			notReady(cached)
			cached.Status.Conditions[0].LastTransitionTime = first.LastTerminationState.Terminated.FinishedAt
			live := cached.DeepCopy()
			next := &live.Status.ContainerStatuses[0]
			next.RestartCount, next.ContainerID = first.RestartCount+1, tc.currentID
			if tc.twoExits {
				next.LastTerminationState = timedWaitCanaryPod(f, true).Status.ContainerStatuses[0].State
				exit := next.LastTerminationState.Terminated
				exit.ContainerID = "containerd://second"
				if tc.omitStart {
					exit.StartedAt = metav1.Time{}
				}
				if tc.sameSecond {
					setSameSecondExitTimes(exit, first.LastTerminationState.Terminated.FinishedAt, tc.knownStart)
				}
			}
			if _, err := query.PodCacheTransform()(cached); err != nil {
				t.Fatal(err)
			}
			events := dispatchTimedWaitPods(t, f, cached, live)
			cs := rollout.CanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent)
			if cs.CurrentStep != 0 || (cs.Failed != nil) != tc.twoExits || (cs.Failed != nil && cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop) {
				t.Fatalf("two exits = %t, got step %d, failure %v and events %v", tc.twoExits, cs.CurrentStep, cs.Failed, events)
			}
		})
	}
}

func setSameSecondExitTimes(exit *corev1.ContainerStateTerminated, finishedAt metav1.Time, knownStart bool) {
	exit.FinishedAt = finishedAt
	exit.StartedAt = metav1.Time{}
	if knownStart {
		exit.StartedAt = finishedAt
	}
}

// escalatedRow is the row of an Instance the workload escalated to Failed
// for its pod's crash loop at failedAt, the pod kept in place: the row still
// carries its entry into Ready and records the escalation as its last
// failure.
func escalatedRow(index int32, readyAt, failedAt time.Time) v1beta1.OMENativeInstanceStatus {
	row := instanceRow(index, v1beta1.OMENativeInstanceFailed, "svc-decoder-new", &readyAt, 1)
	row.LastFailure = &v1beta1.InstanceTermination{PodName: "svc-decoder-5-default-0", ContainerName: constants.MainContainerName,
		Reason: constants.StateReasonCrashLoopBackOff, Time: metav1.NewTime(failedAt)}
	return row
}

func TestCrashedCanaryPod_OneRestartIsNotACrashLoop(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(time.Minute) // the canary's anchor
	death := since.Add(30 * time.Second)
	observed := func(rows ...v1beta1.OMENativeInstanceStatus) observedCanaryRevisions {
		return observedCanaryRevisions{targetHash: "new", rows: rows, fromIR: true, statusFresh: true}
	}
	servingRow := instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &ready, 1)
	for _, tc := range []struct {
		name     string
		observed observedCanaryRevisions
		pods     []*corev1.Pod
		want     string
	}{
		{"one restart of a canary-revision decoder pod that returns Ready keeps the step",
			observed(servingRow), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDied(death)))}, ""},
		{"one restart whose pod is still coming back keeps the step",
			observed(servingRow), []*corev1.Pod{notReady(crashPod("new", 5, 1, runnerDied(death)))}, ""},
		{"a second restart after the anchor parks",
			observed(servingRow), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(death, death.Add(40*time.Second))))}, "container ome-container Error (exit 1)"},
		{"CrashLoopBackOff parks",
			observed(servingRow), []*corev1.Pod{notReady(crashPod("new", 5, 1, runnerInCrashLoopBackOff(death.Add(2*time.Second), death.Add(10*time.Second))))}, "container ome-container CrashLoopBackOff (exit 1)"},
		{"a back-off whose earlier crash came before the Instance served is one death",
			observed(instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &since, 1)), []*corev1.Pod{notReady(crashPod("new", 5, 1, runnerInCrashLoopBackOff(since, since.Add(31*time.Second))))}, ""},
		{"a back-off whose earlier crash came before the anchor is one death",
			observed(servingRow), []*corev1.Pod{notReady(crashPod("new", 5, 1, runnerInCrashLoopBackOff(since.Add(-time.Second), death)))}, ""},
		{"a second death whose first was before the anchor is a single death",
			observed(servingRow), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(since.Add(-time.Minute), death)))}, ""},
		{"a rebuilt Instance whose rebuilt pod dies after serving parks",
			observed(rebuiltRow(5, death, death.Add(20*time.Second), 2)), []*corev1.Pod{crashPod("new", 5, 2, runnerDied(death.Add(50*time.Second)))}, "container ome-container Error (exit 1)"},
		{"a rebuilt Instance whose rebuild was a deletion, not a death, is a dip",
			observed(instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", func() *time.Time { t := death.Add(20 * time.Second); return &t }(), 2)),
			[]*corev1.Pod{crashPod("new", 5, 2, runnerDied(death.Add(50*time.Second)))}, ""},
		{"a rebuild for a death before the anchor is not counted",
			observed(rebuiltRow(5, since.Add(-time.Hour), since.Add(-30*time.Minute), 2)), []*corev1.Pod{crashPod("new", 5, 2, runnerDied(death))}, ""},
		{"a row the workload escalated to Failed for the loop still parks on the pod's second death",
			observed(escalatedRow(5, ready, death.Add(45*time.Second))), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(death, death.Add(40*time.Second))))}, "container ome-container Error (exit 1)"},
		{"a row the workload escalated to Failed while the kubelet backs off parks",
			observed(escalatedRow(5, ready, death.Add(12*time.Second))), []*corev1.Pod{notReady(crashPod("new", 5, 1, runnerInCrashLoopBackOff(death.Add(2*time.Second), death.Add(10*time.Second))))}, "container ome-container CrashLoopBackOff (exit 1)"},
		{"a row the workload escalated to Failed does not make one restart a loop",
			observed(escalatedRow(5, ready, death.Add(5*time.Second))), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDied(death)))}, ""},
		{"the death that opened a rebuild is not counted twice on the pod being drained",
			observed(func() v1beta1.OMENativeInstanceStatus {
				r := rebuiltRow(5, death, ready, 2)
				r.Phase = v1beta1.OMENativeInstanceRestarting
				r.Operation = repairOperation(5)
				return r
			}()),
			[]*corev1.Pod{crashPod("new", 5, 1, runnerDied(death))}, ""},
		{"a settled row published Restarting for its crashed set parks on the pod's second death",
			observed(instanceRow(5, v1beta1.OMENativeInstanceRestarting, "svc-decoder-new", &ready, 1)),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(death, death.Add(40*time.Second))))}, "container ome-container Error (exit 1)"},
		{"a settled row published Restarting while the kubelet backs off parks",
			observed(instanceRow(5, v1beta1.OMENativeInstanceRestarting, "svc-decoder-new", &ready, 1)),
			[]*corev1.Pod{notReady(crashPod("new", 5, 1, runnerInCrashLoopBackOff(death.Add(2*time.Second), death.Add(10*time.Second))))}, "container ome-container CrashLoopBackOff (exit 1)"},
		{"a settled row published Restarting does not make one restart a loop",
			observed(instanceRow(5, v1beta1.OMENativeInstanceRestarting, "svc-decoder-new", &ready, 1)),
			[]*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDied(death)))}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := crashedCanaryPod(v1beta1.DecoderComponent, tc.observed, tc.pods, since)
			if tc.want == "" {
				if got != nil {
					t.Fatalf("no crash expected, got %+v", got)
				}
				return
			}
			if got == nil || got.Detail != tc.want || got.Component != v1beta1.DecoderComponent {
				t.Fatalf("crash %+v, want detail %q", got, tc.want)
			}
		})
	}
}

// parkedRow is the row of an Instance whose update or repair the workload
// stopped at its ready deadline: the row reads Failed and still carries the
// operation, its Ready entry is the old pod set's, and its last failure is
// the new pod's readiness, dated when that pod started.
func parkedRow(index int32, readyAt, startedAt time.Time, incarnation int64, op *v1beta1.InstanceOperation) v1beta1.OMENativeInstanceStatus {
	row := instanceRow(index, v1beta1.OMENativeInstanceFailed, "svc-decoder-old", &readyAt, incarnation)
	row.TargetRevision = "svc-decoder-new"
	row.LastFailure = &v1beta1.InstanceTermination{PodName: "svc-decoder-5-default-0", ContainerName: constants.MainContainerName,
		Reason: evidence.ReasonContainersNotReady, Time: metav1.NewTime(startedAt)}
	row.Operation = op
	return row
}

// TestCrashedCanaryPod_ParkedReplacementNeverServed: an update replaced an
// Instance's pod with a version 2 pod, which missed its ready deadline, so
// the workload stopped the update and keeps the Instance out of service.
// That pod never served, so its deaths at boot are not a crash after
// serving, however many there are and however long after the replacement
// they come.
func TestCrashedCanaryPod_ParkedReplacementNeverServed(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(time.Minute) // the canary's anchor
	started := since.Add(18 * time.Second)
	death := started.Add(65 * time.Minute)
	observed := func(rows ...v1beta1.OMENativeInstanceStatus) observedCanaryRevisions {
		return observedCanaryRevisions{targetHash: "new", rows: rows, fromIR: true, statusFresh: true}
	}
	update := &v1beta1.InstanceOperation{ID: "update-5", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked,
		StartedAt: metav1.NewTime(started), TargetRevision: "svc-decoder-new"}
	for _, tc := range []struct {
		name     string
		observed observedCanaryRevisions
		pods     []*corev1.Pod
		want     string
	}{
		{"a parked replacement that died once at boot and runs again keeps the step",
			observed(parkedRow(5, ready, started, 2, update)), []*corev1.Pod{notReady(crashPod("new", 5, 2, runnerDied(death)))}, ""},
		{"a parked replacement that keeps dying at boot keeps the step",
			observed(parkedRow(5, ready, started, 2, update)), []*corev1.Pod{notReady(crashPod("new", 5, 2, runnerDiedTwice(death, death.Add(40*time.Second))))}, ""},
		{"a parked repair still reads the old pod set it drains, which served",
			observed(parkedRow(5, ready, started, 2, repairOperation(5))), []*corev1.Pod{readyAgain(crashPod("new", 5, 1, runnerDiedTwice(death, death.Add(40*time.Second))))}, "container ome-container Error (exit 1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := crashedCanaryPod(v1beta1.DecoderComponent, tc.observed, tc.pods, since)
			if tc.want == "" {
				if got != nil {
					t.Fatalf("no crash expected, got %+v", got)
				}
				return
			}
			if got == nil || got.Detail != tc.want || got.Component != v1beta1.DecoderComponent {
				t.Fatalf("crash %+v, want detail %q", got, tc.want)
			}
		})
	}
}

// TestCrashedCanaryPod_CrashAtEveryStartParks walks the readings of a
// canary pod that served and then crashes at every start: the first death
// is a single restart, and the loop parks as soon as the pod shows a second
// death, in whichever face the pass catches it.
func TestCrashedCanaryPod_CrashAtEveryStartParks(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(time.Minute)
	first := since.Add(30 * time.Second)
	observed := observedCanaryRevisions{targetHash: "new", fromIR: true, statusFresh: true,
		rows: []v1beta1.OMENativeInstanceStatus{instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &ready, 1)}}
	readings := []struct {
		name   string
		status corev1.ContainerStatus
		parks  bool
	}{
		{"the first death, restarted in place", runnerDied(first), false},
		{"the restarted run died at start and the kubelet backs off", runnerInCrashLoopBackOff(first.Add(2*time.Second), first.Add(5*time.Second)), true},
		{"the kubelet tried again and the run died again", runnerDiedTwice(first, first.Add(20*time.Second)), true},
	}
	for _, r := range readings {
		t.Run(r.name, func(t *testing.T) {
			pod := notReady(crashPod("new", 5, 1, r.status))
			got := crashedCanaryPod(v1beta1.DecoderComponent, observed, []*corev1.Pod{pod}, since)
			if (got != nil) != r.parks {
				t.Fatalf("parks=%v, got %+v", r.parks, got)
			}
		})
	}
}

// TestCrashedCanaryPod_DeletedPodWithPendingReplacementKeepsTheStep: the
// serving canary pod is deleted and its replacement is Pending: the step
// keeps its state, nothing parks. The replacement is a fresh pod with a
// new UID and no restart; the Instance row still carries the deleted
// pod's entry into Ready, whether or not the deleted pod was ever seen
// with its deletion stamp.
func TestCrashedCanaryPod_DeletedPodWithPendingReplacementKeepsTheStep(t *testing.T) {
	ready := time.Unix(100000, 0)
	since := ready.Add(time.Minute)
	deletedAt := since.Add(30 * time.Second)
	observed := observedCanaryRevisions{targetHash: "new", fromIR: true, statusFresh: true,
		rows: []v1beta1.OMENativeInstanceStatus{instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &ready, 1)}}
	replacement := func(status *corev1.ContainerStatus) *corev1.Pod {
		pod := crashPod("new", 5, 1, corev1.ContainerStatus{Name: constants.MainContainerName})
		pod.UID = types.UID("replacement")
		pod.CreationTimestamp = metav1.NewTime(deletedAt.Add(time.Second))
		pod.Status.Phase = corev1.PodPending
		pod.Status.ContainerStatuses = nil
		if status != nil {
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{*status}
		}
		return notReady(pod)
	}
	waiting := corev1.ContainerStatus{Name: constants.MainContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}
	running := runnerRunningSince(deletedAt.Add(5 * time.Second))
	old := deleting(stoppedPod("new", 5, 1, 143, "Error", deletedAt, corev1.PodRunning))
	old.UID = types.UID("deleted")
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
	}{
		{"the deleted pod is still on its way out beside the Pending replacement", []*corev1.Pod{old, replacement(nil)}},
		{"the deleted pod vanished before its deletion stamp was observed; the replacement is Pending", []*corev1.Pod{replacement(nil)}},
		{"the replacement's container is being created", []*corev1.Pod{replacement(&waiting)}},
		{"the replacement's container runs but is not Ready yet", []*corev1.Pod{replacement(&running)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := crashedCanaryPod(v1beta1.EngineComponent, observed, tc.pods, since); got != nil {
				t.Fatalf("a deletion with a fresh replacement is a dip, got %+v", got)
			}
		})
	}
	// The pod identity is what the reading keys on: the same reading with
	// the replacement carrying a recorded death after it served parks.
	row := instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-decoder-new", &ready, 1)
	later := deletedAt.Add(2 * time.Minute)
	servedRow := row
	servedRow.ReadySince = &metav1.Time{Time: deletedAt.Add(20 * time.Second)}
	pod := readyAgain(replacement(func() *corev1.ContainerStatus { s := runnerDiedTwice(later, later.Add(30*time.Second)); return &s }()))
	if got := crashedCanaryPod(v1beta1.EngineComponent, observedCanaryRevisions{targetHash: "new", fromIR: true, statusFresh: true,
		rows: []v1beta1.OMENativeInstanceStatus{servedRow}}, []*corev1.Pod{pod}, since); got == nil {
		t.Fatalf("a replacement that served and then died twice is a crash loop")
	}
}

// Pod names identify the replica instances whose crashes count.

// pairingPod is a live pod of one revision with the index its name spells.
func pairingPod(name, hash string) *corev1.Pod {
	return canaryPod("serving", "chat-model", "engine", hash, name)
}

// pairingRows are Instance rows at the given indexes; only the indexes
// matter here.
func pairingRows(indexes ...int32) []v1beta1.OMENativeInstanceStatus {
	out := make([]v1beta1.OMENativeInstanceStatus, len(indexes))
	for i, index := range indexes {
		out[i] = v1beta1.OMENativeInstanceStatus{Index: index}
	}
	return out
}

// pairingCase is one layout of rows and pods with the pairing it must give:
// wantN pairs by identity when set, else want pairs by presence.
type pairingCase struct {
	name  string
	hash  string
	rows  []v1beta1.OMENativeInstanceStatus
	pods  []*corev1.Pod
	want  []*v1beta1.OMENativeInstanceStatus
	wantN int
}

// pairingCases are the layouts: rows in order, past, out of order,
// repeated, missing and absent, and pods off the target.
func pairingCases(target, other string) []pairingCase {
	return []pairingCase{
		{
			name: "rows in order meet by position",
			hash: target, rows: pairingRows(0, 1, 2),
			pods: []*corev1.Pod{pairingPod("pod-0", target), pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 3,
		},
		{
			name: "a pod past the rows meets none",
			hash: target, rows: pairingRows(0, 1, 2),
			pods: []*corev1.Pod{pairingPod("pod-5", target)},
			want: []*v1beta1.OMENativeInstanceStatus{nil},
		},
		{
			name: "rows out of order meet by map",
			hash: target, rows: pairingRows(2, 0, 1),
			pods: []*corev1.Pod{pairingPod("pod-0", target), pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 3,
		},
		{
			name: "a repeated index meets the last row",
			hash: target, rows: pairingRows(1, 1, 0),
			pods: []*corev1.Pod{pairingPod("pod-1", target)},
			want: nil, wantN: 1,
		},
		{
			name: "a missing index meets none",
			hash: target, rows: pairingRows(0, 2),
			pods: []*corev1.Pod{pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 2,
		},
		{
			name: "no rows meet none",
			hash: target, rows: nil,
			pods: []*corev1.Pod{pairingPod("pod-0", target)},
			want: []*v1beta1.OMENativeInstanceStatus{nil},
		},
		{
			name: "no target reads nothing",
			pods: []*corev1.Pod{pairingPod("pod-0", target)},
			want: nil,
		},
		{
			name: "a pod off the target is skipped",
			hash: target, rows: pairingRows(0),
			pods: []*corev1.Pod{pairingPod("pod-0", other)},
			want: nil,
		},
	}
}

// Every live pod of the member's target revision meets its Instance row:
// the row at its position when the rows sit in index order, else the map's
// answer for it. A pod whose Instance has no row meets none; a pod off the
// target, without an index, or in a terminal phase is not read.
func TestCanaryPodRows_PairsPodsWithTheirRowsInAnyOrder(t *testing.T) {
	t.Parallel()
	const target, other = "target-hash", "other-hash"
	for _, tc := range pairingCases(target, other) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := canaryPodRows(observedCanaryRevisions{targetHash: tc.hash, rows: tc.rows}, tc.pods)
			if tc.wantN > 0 {
				checkPairingIdentities(t, tc.rows, got, tc.wantN)
				return
			}
			checkPairingCount(t, got, len(tc.want))
			for i, member := range got {
				if (member.row == nil) != (tc.want[i] == nil) {
					t.Errorf("pod %d meets row %v, want %v", i, rowIndex(member.row), rowIndex(tc.want[i]))
				}
			}
		})
	}
	negative := pairingPod("pod-1", target)
	negative.Labels[query.LabelInstanceIdx] = "-1"
	got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0, 1)}, []*corev1.Pod{negative})
	checkPairingCount(t, got, 1)
	if got[0].row != nil {
		t.Fatalf("a negative index meets row %v, want none", rowIndex(got[0].row))
	}
	terminal := pairingPod("pod-0", target)
	terminal.Status.Phase = corev1.PodSucceeded
	if got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0)}, []*corev1.Pod{terminal}); len(got) != 0 {
		t.Fatalf("a terminal pod is paired, want it skipped")
	}
	unindexed := pairingPod("pod-x", target)
	delete(unindexed.Labels, query.LabelInstanceIdx)
	if got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0)}, []*corev1.Pod{unindexed}); len(got) != 0 {
		t.Fatalf("a pod without an index is paired, want it skipped")
	}
}

// rowIndex is the index a paired row carries, or -1 for none.
func rowIndex(row *v1beta1.OMENativeInstanceStatus) int32 {
	if row == nil {
		return -1
	}
	return row.Index
}

// checkPairingCount holds the count of paired pods.
func checkPairingCount(t *testing.T, got []canaryPodRow, want int) {
	t.Helper()
	if len(got) != want {
		t.Fatalf("paired %d pods, want %d", len(got), want)
	}
}

// checkPairingIdentities holds that every paired pod meets the last row
// carrying its index, or none when no row does.
func checkPairingIdentities(t *testing.T, rows []v1beta1.OMENativeInstanceStatus, got []canaryPodRow, want int) {
	t.Helper()
	checkPairingCount(t, got, want)
	for _, member := range got {
		index, ok := query.InstanceIdxFromLabels(member.pod)
		if !ok {
			t.Fatalf("pod %s carries no index", member.pod.Name)
		}
		var want *v1beta1.OMENativeInstanceStatus
		for i := range rows {
			if rows[i].Index == index {
				want = &rows[i]
			}
		}
		if member.row != want {
			t.Errorf("pod %s meets row %v, want %v", member.pod.Name, rowIndex(member.row), rowIndex(want))
		}
	}
}

func TestCanaryPodRows_ReservesRoomOnlyForTargetPods(t *testing.T) {
	pods := []*corev1.Pod{pairingPod("pod-0", "old"), pairingPod("pod-1", "old")}
	observed := observedCanaryRevisions{targetHash: "new", rows: pairingRows(0, 1)}
	if pairs := canaryPodRows(observed, pods); pairs != nil {
		t.Fatalf("reserved room for %d pairs before any target pod appeared", cap(pairs))
	}
	pods[1] = pairingPod("pod-1", "new")
	observed.targetPods = 1
	pairs := canaryPodRows(observed, pods)
	if len(pairs) != 1 || cap(pairs) != 1 || pairs[0].pod != pods[1] {
		t.Fatalf("paired %v with room for %d pods, want only %s", pairs, cap(pairs), pods[1].Name)
	}
}

// A restarted canary pod must serve for a full pause before its step advances.

// TestLatestCanaryRestart pins what the soak's anchor reads: the newest
// death or restart of a live canary-revision pod's runner, or the failure
// that opened its Instance's last rebuild; nothing from a stable pod, a pod
// on its way out or gone, a sidecar, or a runner on its first run.
func TestLatestCanaryRestart(t *testing.T) {
	ready := time.Unix(100000, 0)
	died := ready.Add(5 * time.Minute)
	observed := func(rows ...v1beta1.OMENativeInstanceStatus) observedCanaryRevisions {
		return observedCanaryRevisions{targetHash: "new", rows: rows, fromIR: true, statusFresh: true}
	}
	servingRow := instanceRow(5, v1beta1.OMENativeInstanceReady, "svc-engine-new", &ready, 1)
	sidecarRestarted := corev1.ContainerStatus{
		Name: "sidecar", RestartCount: 1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(died.Add(2 * time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, FinishedAt: metav1.NewTime(died)}},
	}
	for _, tc := range []struct {
		name     string
		observed observedCanaryRevisions
		pods     []*corev1.Pod
		want     time.Time
	}{
		{"a runner on its first run", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, runnerRunningSince(ready))}, time.Time{}},
		{"a runner the kubelet restarted", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, runnerDied(died))}, died.Add(2 * time.Second)},
		{"a runner dead and not restarted yet", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, runnerStillDead(died))}, died},
		{"a runner the kubelet is backing off", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, runnerInCrashLoopBackOff(died.Add(-time.Minute), died))}, died},
		{"a runner that died twice", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, runnerDiedTwice(died, died.Add(time.Minute)))}, died.Add(time.Minute + 2*time.Second)},
		{"a restarted runner that served again later anchors at the moment it served", observed(servingRow),
			[]*corev1.Pod{servedAgainAt(crashPod("new", 5, 1, runnerDied(died)), died.Add(15*time.Second))}, died.Add(15 * time.Second)},
		{"a restarted runner whose readiness moved before its death anchors at the restart", observed(servingRow),
			[]*corev1.Pod{servedAgainAt(crashPod("new", 5, 1, runnerDied(died)), ready)}, died.Add(2 * time.Second)},
		{"a runner on its first run that just served is not a restart", observed(servingRow),
			[]*corev1.Pod{servedAgainAt(crashPod("new", 5, 1, runnerRunningSince(died)), died.Add(15*time.Second))}, time.Time{}},
		{"a stable pod's restart is not the canary's", observed(servingRow), []*corev1.Pod{crashPod("old", 5, 1, runnerDied(died))}, time.Time{}},
		{"a pod on its way out", observed(servingRow), []*corev1.Pod{deleting(crashPod("new", 5, 1, runnerDied(died)))}, time.Time{}},
		{"a pod in a terminal phase", observed(servingRow), []*corev1.Pod{stoppedPod("new", 5, 1, 1, "Error", died, corev1.PodFailed)}, time.Time{}},
		{"a sidecar's restart", observed(servingRow), []*corev1.Pod{crashPod("new", 5, 1, sidecarRestarted)}, time.Time{}},
		{"a rebuilt pod that is not serving yet anchors at the death that opened the rebuild", observed(rebuiltRow(5, died, died.Add(time.Minute), 2)),
			[]*corev1.Pod{createdAt(crashPod("new", 5, 2, runnerRunningSince(died.Add(2*time.Second))), died.Add(time.Second))}, died},
		{"a rebuilt pod that serves anchors at the moment it served", observed(rebuiltRow(5, died, died.Add(20*time.Second), 2)),
			[]*corev1.Pod{servedAgainAt(createdAt(crashPod("new", 5, 2, runnerRunningSince(died.Add(2*time.Second))), died.Add(time.Second)), died.Add(20*time.Second))}, died.Add(20 * time.Second)},
		{"a pod created before the failure keeps its first readiness out", observed(rebuiltRow(5, died, died.Add(20*time.Second), 2)),
			[]*corev1.Pod{servedAgainAt(createdAt(crashPod("new", 5, 2, runnerRunningSince(died.Add(2*time.Second))), died.Add(-time.Hour)), died.Add(20*time.Second))}, died},
		{"the newest across the member's pods", observed(servingRow),
			[]*corev1.Pod{crashPod("new", 5, 1, runnerDied(died)), crashPod("new", 6, 1, runnerDied(died.Add(time.Minute)))}, died.Add(time.Minute + 2*time.Second)},
		{"no target revision", observedCanaryRevisions{}, []*corev1.Pod{crashPod("new", 5, 1, runnerDied(died))}, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := latestCanaryRestart(tc.observed, tc.pods); !got.Equal(tc.want) {
				t.Fatalf("restart at %v, want %v", got, tc.want)
			}
		})
	}
}

// createdAt stamps the pod's creation.
func createdAt(pod *corev1.Pod, t time.Time) *corev1.Pod {
	pod.CreationTimestamp = metav1.NewTime(t)
	return pod
}

func TestTimedCanaryWaitsForTheReplacementOfAFailedPod(t *testing.T) {
	t0 := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 20*time.Second, t0)
	failedAt := t0.Add(10 * time.Second)
	old := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "target-3"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	diagnostic := workloadtypes.PodTermination(old, metav1.NewTime(failedAt))
	w.rebuildInstance(t, old.Name, 3, failedAt, t0.Add(11*time.Second))
	w.mutateRow(t, 3, func(row *v1beta1.OMENativeInstanceStatus) {
		row.LastFailure = v1beta1convert.InstanceTerminationFromWorkload(diagnostic)
	})
	w.dispatchAt(t, t0.Add(12*time.Second))
	w.rebuiltServes(t, old.Name, 3, t0.Add(30*time.Second))
	w.dispatchAt(t, t0.Add(49*time.Second))
	if cs, phase := w.status(); cs.CurrentStep != 0 || phase != v1beta1.RolloutPhasePaused {
		t.Fatalf("the replacement served for 19 seconds of a 20-second pause, got step %d and phase %s", cs.CurrentStep, phase)
	}
	w.dispatchAt(t, t0.Add(50*time.Second))
	if cs, phase := w.status(); cs.CurrentStep != 1 || phase != v1beta1.RolloutPhasePending {
		t.Fatalf("the replacement served for 20 seconds, got step %d and phase %s", cs.CurrentStep, phase)
	}
}

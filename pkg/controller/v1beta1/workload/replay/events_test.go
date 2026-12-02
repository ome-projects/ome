package replay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRestartPublishesRunningAndKeepsTheExitDuringBackoff(t *testing.T) {
	const walk = `scenario: restart-after-wait
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: runner:v1}
  pods: [{index: 0, phase: Pending, node: node-a}]
timeline:
  - tick: 1
`
	ctx := t.Context()
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	wait := TimelineEvent{ID: "pod.waiting", Variant: "ImagePullBackOff", Args: EventArgs{Pod: &ref}}
	restart := TimelineEvent{ID: "pod.containerRestart", Args: EventArgs{Pod: &ref}}
	if err := d.apply(ctx, wait); err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, restart); err != nil {
		t.Fatal(err)
	}
	pod, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		t.Fatal(err)
	}
	if pod.Status.Phase != corev1.PodRunning {
		t.Errorf("after the restart the pod is %s, want Running", pod.Status.Phase)
	}
	start := d.clock.Now()
	d.clock.Step(20 * time.Second)
	exited := d.clock.Now()
	wait.Variant, wait.Args.Reason, wait.Args.ExitMessage = "CrashLoopBackOff", "Error", "runner exited"
	if err := d.apply(ctx, wait); err != nil {
		t.Fatal(err)
	}
	d.clock.Step(10 * time.Second)
	if err := d.apply(ctx, restart); err != nil {
		t.Fatal(err)
	}
	pod, err = d.getPod(ctx, d.podName(ref))
	if err != nil {
		t.Fatal(err)
	}
	last := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated
	if last == nil || last.Message != wait.Args.ExitMessage || !last.StartedAt.Time.Equal(start) || !last.FinishedAt.Time.Equal(exited) {
		t.Errorf("the restart should keep the exit recorded before backoff, got %+v", last)
	}
}

func TestPodRemovalAfterARequestKeepsALivePod(t *testing.T) {
	d := mustDriver(t, resumedSurge)
	ref := PodRef{Index: 0}
	ev := TimelineEvent{ID: "pod.deleted", Args: EventArgs{Pod: &ref, AfterRequest: true}}
	if err := d.apply(t.Context(), ev); err == nil || !strings.Contains(err.Error(), "no deletion request") {
		t.Fatalf("a live pod needs a deletion request, got %v", err)
	}
	if _, err := d.getPod(t.Context(), d.podName(ref)); err != nil {
		t.Fatal(err)
	}
}

func TestRunnerExitDatesTheSecondRestart(t *testing.T) {
	const walk = `scenario: two-runs
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, containerName: ome-container, image: runner:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, node: node-a, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	name := d.podName(ref)
	bound, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	restart := TimelineEvent{ID: "pod.containerRestart", Args: EventArgs{Pod: &ref}}
	d.clock.Step(20 * time.Second)
	if err := d.apply(ctx, restart); err != nil {
		t.Fatal(err)
	}
	lastStart := metav1.NewTime(d.clock.Now())
	d.clock.Step(35 * time.Second)
	if err := d.apply(ctx, restart); err != nil {
		t.Fatal(err)
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	now := metav1.NewTime(d.clock.Now())
	want := corev1.ContainerStatus{
		Name: d.containerName(), Image: bound.Spec.Containers[0].Image, Ready: true, RestartCount: 2,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			StartedAt: lastStart, FinishedAt: now, Reason: "Error", ExitCode: 1,
		}},
	}
	if !apiequality.Semantic.DeepEqual(pod.Status.ContainerStatuses, []corev1.ContainerStatus{want}) ||
		pod.UID != bound.UID || pod.Spec.NodeName != "node-a" || pod.Status.Phase != corev1.PodRunning {
		t.Errorf("expected two runs on the bound pod, got %+v", pod.Status)
	}
	row := d.store.Rows()[0]
	input := types.ReconcileInput{
		Clock: d.clock, StuckPodGrace: time.Minute, DesiredSpec: types.WorkloadDesiredSpec{PodSpec: &pod.Spec},
		ObservedState:     types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{row}, CurrentRevision: "earlier", UpdateRevision: row.RunningRevision},
		UpdateRetryPolicy: &types.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2},
	}
	d.clock.Step(16 * time.Second)
	plan := types.ComponentPlan{Component: types.ComponentEngine, RestartPolicy: types.RestartPolicyNone}
	inst := types.InstancePlan{Index: 0, Runners: []types.RunnerPlan{{Name: DefaultRunner, Size: 1}}}
	if restart, why := ops.DetectRestartTriggerWithPods(input, plan, inst, []*corev1.Pod{pod}); !restart {
		t.Errorf("OME missed the second exit since Ready: %s", why)
	}
	restart.Args.Message = "StartError"
	if err := d.apply(ctx, restart); err != nil {
		t.Fatal(err)
	}
	pod, err = d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	cs := pod.Status.ContainerStatuses[0]
	last := cs.LastTerminationState.Terminated
	if pod.UID != bound.UID || cs.RestartCount != 4 || cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(d.clock.Now()) ||
		last == nil || last.Reason != "StartError" || last.ExitCode != 128 || last.StartedAt.Unix() != 0 || !last.FinishedAt.Time.Equal(d.clock.Now()) {
		t.Errorf("expected a failed start and the following run on the same pod: %+v", cs)
	}
}

func TestWaitingPodReportsTheFailedStart(t *testing.T) {
	const walk = `scenario: failed-start
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: runner:v2}
  pods: [{index: 0, phase: Pending, node: node-a}]
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	name := d.podName(ref)
	initial, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	event := TimelineEvent{ID: "pod.waiting", Variant: "RunContainerError", Args: EventArgs{Pod: &ref, Reason: "StartError", ExitMessage: "executable missing"}}
	for count := int32(0); count <= 1; count++ {
		d.clock.Step(10 * time.Second)
		if err := d.apply(ctx, event); err != nil {
			t.Fatal(err)
		}
		p, err := d.getPod(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		want := corev1.ContainerStatus{
			Name: d.containerName(), Image: "runner:v2", RestartCount: count,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "RunContainerError"}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Reason: "StartError", ExitCode: 128, Message: "executable missing", StartedAt: metav1.Unix(0, 0), FinishedAt: metav1.NewTime(d.clock.Now()),
			}},
		}
		if !apiequality.Semantic.DeepEqual(p.Status.ContainerStatuses, []corev1.ContainerStatus{want}) ||
			p.Status.Phase != corev1.PodRunning || p.UID == "" || p.UID != initial.UID || p.Spec.NodeName != "node-a" {
			t.Fatalf("unexpected status after attempt %d: %+v", count+1, p.Status)
		}
		backoff := TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff", Args: EventArgs{Pod: &ref}}
		d.clock.Step(time.Second)
		if err := d.apply(ctx, backoff); err != nil {
			t.Fatal(err)
		}
		p, err = d.getPod(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		want.State.Waiting.Reason = "CrashLoopBackOff"
		if !apiequality.Semantic.DeepEqual(p.Status.ContainerStatuses, []corev1.ContainerStatus{want}) {
			t.Fatalf("backoff changed the failed attempt: %+v", p.Status.ContainerStatuses)
		}
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			cond := findCondition(p, kind)
			if cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != "ContainersNotReady" || cond.Message != "containers with unready status: [main]" {
				t.Errorf("unexpected %s condition after the failed start: %+v", kind, cond)
			}
		}
	}
	for _, tc := range []struct{ waiting, reason, container, why string }{
		{"CrashLoopBackOff", "Error", "", "no running process"},
		{"CrashLoopBackOff", "StartError", "absent", "declares no container"},
		{"CrashLoopBackOff", "", "", "exit message needs the reason"},
	} {
		ev := event
		ev.Variant, ev.Args.Reason, ev.Args.Container = tc.waiting, tc.reason, tc.container
		if err := d.apply(ctx, ev); err == nil || !strings.Contains(err.Error(), tc.why) {
			t.Errorf("expected %q, got %v", tc.why, err)
		}
	}
	checkReadyAfterFailedStart(t, d, ref)
}

func checkReadyAfterFailedStart(t *testing.T, d *driver, ref PodRef) {
	t.Helper()
	ctx := context.Background()
	ready := TimelineEvent{ID: "pod.containersReady", Args: EventArgs{Pod: &ref}}
	d.clock.Step(17 * time.Second)
	for _, tc := range []struct{ duration, why string }{
		{"invalid", "duration"}, {"-1s", "between pod creation"}, {"1h", "between pod creation"},
		{"19s", "before its previous exit"}, {"15s", ""}, {"10s", "different start time"},
	} {
		ready.Args.RunningFor = tc.duration
		err := d.apply(ctx, ready)
		if tc.why != "" {
			if err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Errorf("runningFor=%s: wanted %q, got %v", tc.duration, tc.why, err)
			}
			continue
		}
		p, getErr := d.getPod(ctx, d.podName(ref))
		if err != nil || getErr != nil {
			t.Fatalf("observe readiness: %v, %v", err, getErr)
		}
		cs := p.Status.ContainerStatuses[0]
		if !cs.Ready || cs.RestartCount != 2 || cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(d.clock.Now().Add(-15*time.Second)) ||
			cs.LastTerminationState.Terminated == nil || cs.LastTerminationState.Terminated.ExitCode != 128 {
			t.Errorf("unexpected start after backoff: %+v", cs)
		}
	}
}

// TestApplyOperationDeadlineNeedsASlack keeps the harness from inventing a
// behavioral value the scenario did not state.
func TestApplyOperationDeadlineNeedsASlack(t *testing.T) {
	d := &driver{store: NewRowStore(nil, nil, nil)}
	_, err := applyOperationDeadline(context.Background(), d, TimelineEvent{ID: "timer.operationDeadline"})
	if err == nil || !strings.Contains(err.Error(), "no in-flight operation") {
		t.Fatalf("expected the no-deadline error, got %v", err)
	}
}

// TestApplyStuckTerminatingNeedsADeletionInFlight keeps the event an
// observation about a deletion already issued rather than a way to conjure
// one: a pod nobody has deleted has nothing to be stuck at.
func TestApplyStuckTerminatingNeedsADeletionInFlight(t *testing.T) {
	d := &driver{opts: DefaultOptions(), terminating: map[string]*podTeardown{}}
	_, err := applyStuckTerminating(context.Background(), d, TimelineEvent{
		ID:   "pod.stuckTerminating",
		Args: EventArgs{Pod: &PodRef{Index: 0}},
	})
	if err == nil || !strings.Contains(err.Error(), "is not Terminating") {
		t.Fatalf("expected the not-Terminating error, got %v", err)
	}
}

// TestApplyForceDeleteNeedsAConfiguredPolicy holds the same line for the
// clock: the overdue slack is the operator's value, so an unconfigured
// escalation has no deadline to move onto.
func TestApplyForceDeleteNeedsAConfiguredPolicy(t *testing.T) {
	d := &driver{opts: DefaultOptions()}
	_, err := applyForceDelete(context.Background(), d, TimelineEvent{ID: "timer.forceDelete"})
	if err == nil || !strings.Contains(err.Error(), "config.forceDelete is not set") {
		t.Fatalf("expected the unconfigured-policy error, got %v", err)
	}
}

// TestApplyTeardownDeadlineNeedsADeletedOwnerAndAConfiguredDeadline keeps
// the teardown clock honest: it runs only from an owner's deletion, and
// only when the operator configured a deadline; without one, teardown
// holds strictly and there is nothing to elapse.
func TestApplyTeardownDeadlineNeedsADeletedOwnerAndAConfiguredDeadline(t *testing.T) {
	d := &driver{opts: DefaultOptions(), cfg: ConfigState{TeardownDeadline: "10m"}}
	_, err := applyTeardownDeadline(context.Background(), d, TimelineEvent{ID: "timer.teardownDeadline", Args: EventArgs{Slack: "1s"}})
	if err == nil || !strings.Contains(err.Error(), "not Terminating") {
		t.Fatalf("expected the not-Terminating error, got %v", err)
	}
	d.teardown = true
	d.cfg.TeardownDeadline = ""
	_, err = applyTeardownDeadline(context.Background(), d, TimelineEvent{ID: "timer.teardownDeadline", Args: EventArgs{Slack: "1s"}})
	if err == nil || !strings.Contains(err.Error(), "config.teardownDeadline is not set") {
		t.Fatalf("expected the unconfigured-deadline error, got %v", err)
	}
}

// TestApplyConfigChangedRewritesOneKnob pins the shape of an operator
// config edit: the variant names the knob, the argument is the knob's
// whole new value, a field outside the knob is refused, and a knob the
// driver has no input for is refused by name.
func TestApplyConfigChangedRewritesOneKnob(t *testing.T) {
	ctx := context.Background()
	d := &driver{cfg: ConfigState{StuckPodGrace: "1h", RequeueOperation: "5s"}}
	detail, err := applyConfigChanged(ctx, d, TimelineEvent{
		ID: "config.changed", Variant: "stuckPodGrace",
		Args: EventArgs{Config: &ConfigState{StuckPodGrace: "2m"}},
	})
	if err != nil || d.cfg.StuckPodGrace != "2m" || detail != "stuckPodGrace=2m" {
		t.Fatalf("rewrite: got (%q, %v) cfg=%+v", detail, err, d.cfg)
	}
	if d.cfg.RequeueOperation != "5s" {
		t.Fatalf("a knob edit must leave the other knobs alone: %+v", d.cfg)
	}
	if _, err := applyConfigChanged(ctx, d, TimelineEvent{
		ID: "config.changed", Variant: "stuckPodGrace",
		Args: EventArgs{Config: &ConfigState{StuckPodGrace: "2m", RequeueGate: "1s"}},
	}); err == nil || !strings.Contains(err.Error(), "outside the stuckPodGrace knob") {
		t.Fatalf("a field outside the knob must fail the run: %v", err)
	}
	if detail, err := applyConfigChanged(ctx, d, TimelineEvent{ID: "config.changed", Variant: "forceDelete"}); err != nil || detail != "forceDelete=nil" || d.cfg.ForceDelete != nil {
		t.Fatalf("an empty group must clear the knob: (%q, %v) cfg=%+v", detail, err, d.cfg)
	}
	if _, err := applyConfigChanged(ctx, d, TimelineEvent{ID: "config.changed", Variant: "gangScheduleTimeout"}); err == nil || !strings.Contains(err.Error(), "no gangScheduleTimeout input") {
		t.Fatalf("an unmodelled knob must be refused by name: %v", err)
	}
	if _, err := applyConfigChanged(ctx, d, TimelineEvent{ID: "config.changed"}); err == nil {
		t.Fatal("a config edit must name its knob")
	}
	for variant := range configKnobs {
		if _, err := applyConfigChanged(ctx, &driver{}, TimelineEvent{ID: "config.changed", Variant: variant}); err != nil {
			t.Fatalf("%s: clearing the knob must be accepted: %v", variant, err)
		}
	}
}

// TestSchedulingGateEventsHoldAndReleaseAPod pins the pair of admission
// events: a gated pod is what the engine's admission predicate reads and
// is unscheduled for the SchedulingGated reason; admission takes every
// gate off; and the pair refuses the shapes that make no sense, a bound
// pod gated and an ungated pod admitted.
func TestSchedulingGateEventsHoldAndReleaseAPod(t *testing.T) {
	const pending = `
scenario: pending-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Pending, runningRevision: current}]
  pods: [{index: 0, phase: Pending}]
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, pending)
	ref := &PodRef{Index: 0}
	name := d.podName(*ref)
	if _, err := applySchedulingGated(ctx, d, TimelineEvent{ID: "pod.schedulingGated", Args: EventArgs{Pod: ref}}); err != nil {
		t.Fatalf("gate: %v", err)
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if !types.PodAdmissionGated(pod) || pod.Status.Phase != corev1.PodPending {
		t.Fatalf("a gated pod must carry a gate and stay Pending: gates=%v phase=%s", pod.Spec.SchedulingGates, pod.Status.Phase)
	}
	if got := findCondition(pod, corev1.PodScheduled); got == nil || got.Status != corev1.ConditionFalse || got.Reason != corev1.PodReasonSchedulingGated {
		t.Fatalf("a gated pod reports PodScheduled=False/SchedulingGated, got %+v", got)
	}
	if _, err := applyAdmitted(ctx, d, TimelineEvent{ID: "pod.admitted", Args: EventArgs{Pod: ref}}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if pod, err = d.getPod(ctx, name); err != nil || types.PodAdmissionGated(pod) || findCondition(pod, corev1.PodScheduled) != nil {
		t.Fatalf("admission must take the gate and the report off: err=%v gates=%v", err, pod.Spec.SchedulingGates)
	}
	if _, err := applyAdmitted(ctx, d, TimelineEvent{ID: "pod.admitted", Args: EventArgs{Pod: ref}}); err == nil || !strings.Contains(err.Error(), "no scheduling gate") {
		t.Fatalf("admitting an ungated pod must fail the run: %v", err)
	}
	if _, err := applyPodScheduled(ctx, d, TimelineEvent{ID: "pod.scheduled", Args: EventArgs{Pod: ref}}); err != nil {
		t.Fatalf("schedule: %v", err)
	}
	if _, err := applySchedulingGated(ctx, d, TimelineEvent{ID: "pod.schedulingGated", Args: EventArgs{Pod: ref}}); err == nil || !strings.Contains(err.Error(), "already bound") {
		t.Fatalf("gating a bound pod must fail the run: %v", err)
	}
}

// TestApplyPolicyTuningRewritesEachKnob pins the lifecycle knobs a
// scenario may edit mid-run, each spelled as the owner spec spells it,
// and the refusals: a knob with no value, a malformed value, an unknown
// knob.
func TestApplyPolicyTuningRewritesEachKnob(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, minimalScenario)
	tune := func(variant, value string) error {
		_, err := applyPolicyTuning(ctx, d, TimelineEvent{ID: "spec.policyTuning", Variant: variant, Args: EventArgs{Value: value}})
		return err
	}
	for _, tc := range []struct{ variant, value string }{
		{"restartPolicy", "RecreateInstanceOnPodRestart"},
		{"migrationPolicy", "Auto"},
		{"instanceReadyTimeout", "45m"},
		{"minReadySeconds", "600"},
		{"markNotReady", "false"},
	} {
		if err := tune(tc.variant, tc.value); err != nil {
			t.Fatalf("%s: %v", tc.variant, err)
		}
	}
	if d.spec.RestartPolicy != "RecreateInstanceOnPodRestart" || d.spec.MigrationMode != "Auto" ||
		d.spec.InstanceReadyTimeout != "45m" || d.spec.MinReadySeconds != 600 ||
		d.spec.MarkNotReady == nil || *d.spec.MarkNotReady {
		t.Fatalf("knobs not rewritten: %+v", d.spec)
	}
	if d.owner.Generation != 5 {
		t.Fatalf("every edit bumps the owner generation once: got %d", d.owner.Generation)
	}
	for _, tc := range []struct{ variant, value, want string }{
		{"minReadySeconds", "", "needs the new setting"},
		{"minReadySeconds", "soon", "non-negative number"},
		{"instanceReadyTimeout", "later", "instanceReadyTimeout"},
		{"markNotReady", "maybe", "not a boolean"},
		{"restartPolicy", "RecreateInstance", "not one of"},
		{"restartPolicy", "none", "not one of"},
		{"pacing", "x", "not a knob"},
		{"", "x", "needs a variant"},
	} {
		if err := tune(tc.variant, tc.value); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s=%q: want an error naming %q, got %v", tc.variant, tc.value, tc.want, err)
		}
	}
}

// TestApplyContainersNotReadyRegressesARunningPod pins the regression the
// kubelet reports when a running pod stops being ready: ContainersReady
// and Ready both drop while the containers keep running, and a pod that
// was never ContainersReady has nothing to regress from.
func TestApplyContainersNotReadyRegressesARunningPod(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	ref := &PodRef{Index: 0}
	if _, err := applyContainersNotReady(ctx, d, TimelineEvent{ID: "pod.containersNotReady", Args: EventArgs{Pod: ref}}); err != nil {
		t.Fatalf("regress: %v", err)
	}
	pod, err := d.getPod(ctx, d.podName(*ref))
	if err != nil {
		t.Fatal(err)
	}
	for _, condType := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		if cond := findCondition(pod, condType); cond == nil || cond.Status != corev1.ConditionFalse {
			t.Fatalf("%s must read False after the regression, got %+v", condType, cond)
		}
	}
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 || pod.Status.ContainerStatuses[0].Ready || pod.Status.ContainerStatuses[0].State.Running == nil {
		t.Fatalf("the pod keeps running with its containers reported not ready: phase=%s statuses=%+v", pod.Status.Phase, pod.Status.ContainerStatuses)
	}
	never := &PodRef{Index: 0, Ordinal: 1}
	if _, err := applyContainersNotReady(ctx, d, TimelineEvent{ID: "pod.containersNotReady", Args: EventArgs{Pod: never}}); err == nil || !strings.Contains(err.Error(), "not ContainersReady") {
		t.Fatalf("a pod that was never ready cannot regress: %v", err)
	}
}

// TestApplyAdmissionRejectedIsWhatTheEnginePredicateReads pins the shape
// of a kubelet refusal against the engine's own predicate for it, for
// both variants, and the refusals: an unbound pod, a resource on the
// variant that names none, no resource on the one that needs it.
func TestApplyAdmissionRejectedIsWhatTheEnginePredicateReads(t *testing.T) {
	const scheduled = `
scenario: scheduled-pods
arrows: [T-empty-create]
initial:
  spec: {replicas: 2, image: registry.example.com/runtime:v1}
  rows:
    - {index: 0, phase: Pending, runningRevision: current}
    - {index: 1, phase: Pending, runningRevision: current}
  pods:
    - {index: 0, node: node-0, phase: Pending}
    - {index: 1, node: node-1, phase: Pending}
    - {index: 1, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, scheduled)
	reject := func(ref PodRef, variant, resource string) error {
		_, err := applyAdmissionRejected(ctx, d, TimelineEvent{ID: "pod.admissionRejected", Variant: variant,
			Args: EventArgs{Pod: &ref, Resource: resource, Message: "refused"}})
		return err
	}
	if err := reject(PodRef{Index: 0}, "OutOfResource", "nvidia.com/gpu"); err != nil {
		t.Fatalf("OutOfResource: %v", err)
	}
	if err := reject(PodRef{Index: 1}, "UnexpectedAdmissionError", ""); err != nil {
		t.Fatalf("UnexpectedAdmissionError: %v", err)
	}
	for _, tc := range []struct {
		ref  PodRef
		want string
	}{
		{PodRef{Index: 0}, "OutOfnvidia.com/gpu"},
		{PodRef{Index: 1}, query.ReasonUnexpectedAdmissionError},
	} {
		pod, err := d.getPod(ctx, d.podName(tc.ref))
		if err != nil {
			t.Fatal(err)
		}
		reason, rejected := query.PodAdmissionRejected(pod)
		if !rejected || reason != tc.want || pod.Status.Message != "refused" || len(pod.Status.ContainerStatuses) != 0 {
			t.Fatalf("%s: the engine must read the refusal: rejected=%t reason=%q pod=%+v", pod.Name, rejected, reason, pod.Status)
		}
	}
	if err := reject(PodRef{Index: 1, Ordinal: 1}, "OutOfResource", "cpu"); err == nil || !strings.Contains(err.Error(), "not bound") {
		t.Fatalf("an unbound pod cannot be refused by a node: %v", err)
	}
	if err := reject(PodRef{Index: 0}, "OutOfResource", ""); err == nil || !strings.Contains(err.Error(), "needs the resource") {
		t.Fatalf("OutOfResource names its resource: %v", err)
	}
	if err := reject(PodRef{Index: 0}, "UnexpectedAdmissionError", "cpu"); err == nil || !strings.Contains(err.Error(), "names no resource") {
		t.Fatalf("UnexpectedAdmissionError takes no resource: %v", err)
	}
	if err := reject(PodRef{Index: 0}, "", ""); err == nil {
		t.Fatal("the refusal names its variant")
	}
}

// TestApplyUIDRotatedReplacesThePodUnderANewIdentity pins the rotation:
// the same name and labels under a new UID, fresh and unscheduled, the
// finalizer the driver holds every pod with, and no expectation left open
// because the watch saw a delete and an add.
func TestApplyUIDRotatedReplacesThePodUnderANewIdentity(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, node: node-0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	ref := &PodRef{Index: 0}
	name := d.podName(*ref)
	before, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	detail, err := applyUIDRotated(ctx, d, TimelineEvent{ID: "pod.uidRotated", Args: EventArgs{Pod: ref}})
	if err != nil {
		t.Fatalf("rotate: %v", err)
	}
	after, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if after.UID == before.UID || after.UID == "" {
		t.Fatalf("the successor must carry a new uid: before=%s after=%s", before.UID, after.UID)
	}
	if detail != "pod="+name+" uid=uid#1→uid#2" {
		t.Fatalf("detail: %q", detail)
	}
	if after.Labels[query.LabelRevisionHash] != before.Labels[query.LabelRevisionHash] || after.Labels[query.LabelInstanceIdx] != before.Labels[query.LabelInstanceIdx] {
		t.Fatalf("the successor keeps the labels: before=%v after=%v", before.Labels, after.Labels)
	}
	if after.Spec.NodeName != "" || after.Status.Phase != corev1.PodPending || len(after.Status.Conditions) != 0 || after.DeletionTimestamp != nil {
		t.Fatalf("the successor is fresh and unscheduled: %+v", after)
	}
	if !contains(after.Finalizers, podLifecycleFinalizer) {
		t.Fatalf("the successor is held like every pod: %v", after.Finalizers)
	}
	if !d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatal("a rotation leaves no expectation open")
	}
	if _, err := applyUIDRotated(ctx, d, TimelineEvent{ID: "pod.uidRotated", Args: EventArgs{Pod: &PodRef{Index: 3}}}); err == nil {
		t.Fatal("a pod that does not exist cannot reappear")
	}
}

// TestApplyEvictedFailsTheRunningPod pins the kubelet eviction: a bound
// running pod goes Failed with the Evicted reason and its containers
// killed, and a pod no node holds cannot be evicted by one.
func TestApplyEvictedFailsTheRunningPod(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	ref := &PodRef{Index: 0}
	if _, err := applyEvicted(ctx, d, TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: ref, Message: "The node was low on resource: memory."}}); err != nil {
		t.Fatalf("evict: %v", err)
	}
	pod, err := d.getPod(ctx, d.podName(*ref))
	if err != nil {
		t.Fatal(err)
	}
	if pod.Status.Phase != corev1.PodFailed || pod.Status.Reason != "Evicted" || pod.Status.Message == "" {
		t.Fatalf("an evicted pod is Failed/Evicted with the kubelet's message: %+v", pod.Status)
	}
	if len(pod.Status.ContainerStatuses) == 0 || pod.Status.ContainerStatuses[0].State.Terminated == nil || pod.Status.ContainerStatuses[0].Ready {
		t.Fatalf("the containers are killed: %+v", pod.Status.ContainerStatuses)
	}
	if _, err := applyEvicted(ctx, d, TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: &PodRef{Index: 0, Ordinal: 1}}}); err == nil || !strings.Contains(err.Error(), "not bound") {
		t.Fatalf("an unbound pod cannot be evicted by a node: %v", err)
	}
}

// TestApplyAnnotationOnlyIsJudgedByTheHasher pins the rule for a metadata
// edit: an edit of a key the revision hasher derives rather than reads as
// intent keeps the revision and bumps the generation, an edit the hasher
// reads is refused as a template change, and a seeded template's metadata
// reaches the rendered pod.
func TestApplyAnnotationOnlyIsJudgedByTheHasher(t *testing.T) {
	const queued = `
scenario: queued
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
    podLabels: {kueue.x-k8s.io/queue-name: queue-a, team: a}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, queued)
	pod, err := d.getPod(ctx, d.podName(PodRef{Index: 0}))
	if err != nil {
		t.Fatal(err)
	}
	if pod.Labels["kueue.x-k8s.io/queue-name"] != "queue-a" || pod.Labels["team"] != "a" {
		t.Fatalf("the template's labels must reach the rendered pod: %v", pod.Labels)
	}
	revisionBefore, err := d.revisionFor(ctx, "current")
	if err != nil {
		t.Fatal(err)
	}
	edit := func(labels map[string]string) (string, error) {
		return applyAnnotationOnly(ctx, d, TimelineEvent{ID: "spec.annotationOnly", Args: EventArgs{Labels: labels}})
	}
	detail, err := edit(map[string]string{"kueue.x-k8s.io/queue-name": "queue-b", "team": "a"})
	if err != nil || detail != "labels=[kueue.x-k8s.io/queue-name:queue-b team:a] generation=1" {
		t.Fatalf("a queue re-point is annotation-only: (%q, %v)", detail, err)
	}
	if revisionAfter, err := d.revisionFor(ctx, "current"); err != nil || revisionAfter != revisionBefore {
		t.Fatalf("the revision must not move: %s→%s (%v)", revisionBefore, revisionAfter, err)
	}
	if _, err := edit(map[string]string{"kueue.x-k8s.io/queue-name": "queue-b", "team": "b"}); err == nil || !strings.Contains(err.Error(), "moves the revision hash") {
		t.Fatalf("a hashed label edit is a template change: %v", err)
	}
	if d.spec.PodLabels["team"] != "a" {
		t.Fatalf("a refused edit must leave the template as it was: %v", d.spec.PodLabels)
	}
	if _, err := applyAnnotationOnly(ctx, d, TimelineEvent{ID: "spec.annotationOnly"}); err == nil {
		t.Fatal("the edit names what it rewrites")
	}
}

// TestApplyNodeLostIsWhatTheEvidenceReads pins the three node-death
// forms against the engine's own evidence: the taint and the NodeReady
// transition age from the instant they are written, the gone node reads
// as gone, the pod leaves Ready, and the nodeUnreachable clock lands on the threshold.
func TestApplyNodeLostIsWhatTheEvidenceReads(t *testing.T) {
	const bound = `
scenario: bound-pods
arrows: [T-empty-create]
initial:
  spec: {replicas: 3, image: registry.example.com/runtime:v1}
  config:
    forceDelete: {overdueSlack: 1m, nodeUnreachableThreshold: 5m}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
    - {index: 1, phase: Ready, runningRevision: current, readySince: 0s}
    - {index: 2, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, node: node-0, ready: true, serving: true, routed: true}
    - {index: 1, node: node-1, ready: true, serving: true, routed: true}
    - {index: 2, node: node-2, ready: true, serving: true, routed: true}
    - {index: 2, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, bound)
	policy := &types.ForceDeletePolicy{OverdueSlack: time.Minute, NodeUnreachableThreshold: 5 * time.Minute}
	lose := func(index int32, variant string) error {
		_, err := applyNodeLost(ctx, d, TimelineEvent{ID: "pod.nodeLost", Variant: variant, Args: EventArgs{Pod: &PodRef{Index: index}}})
		return err
	}
	for index, variant := range map[int32]string{0: "UnreachableTaint", 1: "NodeNotReady", 2: "NodeGone"} {
		if err := lose(index, variant); err != nil {
			t.Fatalf("%s: %v", variant, err)
		}
	}
	want := map[int32]evidence.TerminatingClass{0: evidence.NodeNotDeadLongEnough, 1: evidence.NodeNotDeadLongEnough, 2: evidence.NodeGone}
	later := map[int32]evidence.TerminatingClass{0: evidence.NodeUnreachableTaint, 1: evidence.NodeNotReady, 2: evidence.NodeGone}
	read := func(index int32) (*corev1.Pod, evidence.TerminatingClass) {
		pod, err := d.getPod(ctx, d.podName(PodRef{Index: index}))
		if err != nil {
			t.Fatal(err)
		}
		return pod, evidence.NodeDeath(ctx, d.cli, pod, policy, d.clock.Now(), 0).Kind
	}
	for index, kind := range want {
		pod, got := read(index)
		if got != kind {
			t.Fatalf("index %d: evidence inside the threshold reads %s, want %s", index, got, kind)
		}
		if index != 2 {
			if cond := findCondition(pod, corev1.PodReady); cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != "" {
				t.Fatalf("index %d: the node controller changes only Ready's status and transition time, got %+v", index, cond)
			}
		}
	}
	detail, err := applyForceDelete(ctx, d, TimelineEvent{ID: "timer.forceDelete", Variant: "nodeUnreachable", Args: EventArgs{Slack: "1s"}})
	if err != nil || detail != "to=t+5m1s" {
		t.Fatalf("the nodeUnreachable clock lands on the threshold: (%q, %v)", detail, err)
	}
	for index, kind := range later {
		if _, got := read(index); got != kind {
			t.Fatalf("index %d: evidence past the threshold reads %s, want %s", index, got, kind)
		}
	}
	if err := stageRecovery(t, d, "node.recovered: {node: node-0}"); err != nil {
		t.Fatal(err)
	}
	if _, got := read(0); got != evidence.NodeHealthy {
		t.Fatalf("the kubelet reported Ready on node-0, got %s", got)
	}
	if _, got := read(1); got != evidence.NodeNotReady {
		t.Fatalf("node-1 still has an overdue loss, got %s", got)
	}
	if err := lose(2, "UnreachableTaint"); err != nil {
		t.Fatalf("a gone node may come back tainted: %v", err)
	}
	if _, err := applyNodeLost(ctx, d, TimelineEvent{ID: "pod.nodeLost", Variant: "NodeGone", Args: EventArgs{Pod: &PodRef{Index: 2, Ordinal: 1}}}); err == nil || !strings.Contains(err.Error(), "not bound") {
		t.Fatalf("an unbound pod has no node to lose: %v", err)
	}
	if _, err := applyNodeLost(ctx, d, TimelineEvent{ID: "pod.nodeLost", Args: EventArgs{Pod: &PodRef{Index: 0}}}); err == nil {
		t.Fatal("the loss names its form")
	}
}

// TestApplyPartitionRewritesTheCanaryHold pins the partition edit: the
// hold reaches the plan as rollingUpdate.partition, every edit bumps the
// owner generation, and a missing or negative value is refused.
func TestApplyPartitionRewritesTheCanaryHold(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, minimalScenario)
	one := int32(1)
	if detail, err := applyPartition(ctx, d, TimelineEvent{ID: "spec.partition", Args: EventArgs{To: &one}}); err != nil || detail != "partition=1 generation=1" {
		t.Fatalf("edit: (%q, %v)", detail, err)
	}
	desired, err := d.desiredSpec()
	if err != nil {
		t.Fatal(err)
	}
	if desired.Lifecycle.UpdateStrategy.RollingUpdate == nil || desired.Lifecycle.UpdateStrategy.RollingUpdate.Partition == nil || *desired.Lifecycle.UpdateStrategy.RollingUpdate.Partition != 1 {
		t.Fatalf("the partition must reach the plan: %+v", desired.Lifecycle.UpdateStrategy)
	}
	if desired.Pacing != nil {
		t.Fatalf("the user's partition projects no step hold: %+v", desired.Pacing)
	}
	two := int32(2)
	if detail, err := applyPartition(ctx, d, TimelineEvent{ID: "spec.partition", Args: EventArgs{To: &two, Canary: true}}); err != nil || detail != "canaryPartition=2 generation=2" {
		t.Fatalf("canary edit: (%q, %v)", detail, err)
	}
	if desired, err = d.desiredSpec(); err != nil {
		t.Fatal(err)
	}
	if desired.Pacing == nil || desired.Pacing.Partition == nil || *desired.Pacing.Partition != 2 {
		t.Fatalf("the step's partition must reach the plan as pacing: %+v", desired.Pacing)
	}
	if *desired.Lifecycle.UpdateStrategy.RollingUpdate.Partition != 1 {
		t.Fatalf("the step's partition leaves the user's own where it was: %+v", desired.Lifecycle.UpdateStrategy)
	}
	if _, err := applyPartition(ctx, d, TimelineEvent{ID: "spec.partition"}); err == nil {
		t.Fatal("the edit names the new partition")
	}
	negative := int32(-1)
	if _, err := applyPartition(ctx, d, TimelineEvent{ID: "spec.partition", Args: EventArgs{To: &negative}}); err == nil {
		t.Fatal("a negative partition is refused")
	}
}

// TestApplyPodWaitingTakesPodReadyDown pins the kubelet's reading of a
// waiting container: ContainersReady and PodReady go False together in
// the same status, whatever the serving gate says, so a pod that served
// never reads as in rotation while it wedges.
func TestApplyPodWaitingTakesPodReadyDown(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	ref := &PodRef{Index: 0}
	waiting := TimelineEvent{ID: "pod.waiting", Variant: "ImagePullBackOff", Args: EventArgs{Pod: ref, Message: "manifest unknown"}}
	if _, err := applyPodWaiting(ctx, d, waiting); err != nil {
		t.Fatalf("waiting: %v", err)
	}
	pod, err := d.getPod(ctx, d.podName(*ref))
	if err != nil {
		t.Fatal(err)
	}
	conditions := map[corev1.PodConditionType]corev1.PodCondition{}
	for _, c := range pod.Status.Conditions {
		conditions[c.Type] = c
	}
	containers, podReady := conditions[corev1.ContainersReady], conditions[corev1.PodReady]
	if containers.Status != corev1.ConditionFalse || podReady.Status != corev1.ConditionFalse {
		t.Fatalf("ContainersReady=%s PodReady=%s, want both False while the container waits", containers.Status, podReady.Status)
	}
	if !podReady.LastTransitionTime.Equal(&containers.LastTransitionTime) {
		t.Fatalf("PodReady transitioned at %v, ContainersReady at %v, want the same status", podReady.LastTransitionTime, containers.LastTransitionTime)
	}
	if got := conditions[query.ServingConditionType]; got.Status != corev1.ConditionTrue {
		t.Fatalf("the serving gate is the controller's to write and stays %s, got %s", corev1.ConditionTrue, got.Status)
	}
}

func TestApplyPodWaitingKeepsTheRunnersRestartRecord(t *testing.T) {
	const walk = `
scenario: waiting-runner
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  pods: [{index: 0, phase: Pending}]
timeline:
  - tick: 1
`
	for _, tc := range []struct {
		name       string
		reason     string
		restarts   int32
		terminated bool
		phase      corev1.PodPhase
	}{
		{"first pull", "ImagePullBackOff", 0, false, corev1.PodPending},
		{"first exit", "CrashLoopBackOff", 0, true, corev1.PodRunning},
		{"restart count alone", "ImagePullBackOff", 1, false, corev1.PodRunning},
		{"repeated exits", "CrashLoopBackOff", 2, true, corev1.PodRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			d := mustDriver(t, walk)
			ref := PodRef{Index: 0}
			name := d.podName(ref)
			prior := corev1.ContainerState{}
			if tc.terminated {
				prior.Terminated = &corev1.ContainerStateTerminated{
					Reason: "Error", ExitCode: 17, FinishedAt: metav1.NewTime(d.clock.Now()),
				}
			}
			if err := d.patchPod(ctx, name, func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: d.containerName(), LastTerminationState: prior, RestartCount: tc.restarts,
				}}
			}); err != nil {
				t.Fatal(err)
			}
			waiting := TimelineEvent{ID: "pod.waiting", Variant: tc.reason, Args: EventArgs{Pod: &ref, Message: "waiting to start"}}
			if err := d.apply(ctx, waiting); err != nil {
				t.Fatal(err)
			}
			pod, err := d.getPod(ctx, name)
			if err != nil {
				t.Fatal(err)
			}
			if pod.Status.Phase != tc.phase {
				t.Errorf("pod phase = %s, want %s", pod.Status.Phase, tc.phase)
			}
			for _, kind := range []corev1.PodConditionType{corev1.PodReady, corev1.ContainersReady} {
				if cond := findCondition(pod, kind); cond == nil || cond.Status != corev1.ConditionFalse {
					t.Errorf("%s = %+v, want False", kind, cond)
				}
			}
			want := []corev1.ContainerStatus{{
				Name: d.containerName(), Image: pod.Spec.Containers[0].Image,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason: tc.reason, Message: waiting.Args.Message,
				}},
				RestartCount: tc.restarts, LastTerminationState: prior,
			}}
			if !apiequality.Semantic.DeepEqual(pod.Status.ContainerStatuses, want) {
				t.Errorf("container statuses = %+v, want %+v", pod.Status.ContainerStatuses, want)
			}
		})
	}
}

// TestWaitingAndRestartRecordTheStatedExitCode stages a clean exit behind
// a backoff wait and behind a restart: both keep reason Completed with
// code 0, and a walk that omits the code keeps the default.
func TestWaitingAndRestartRecordTheStatedExitCode(t *testing.T) {
	const walk = `
scenario: stated-exit
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	name := d.podName(ref)
	zero := int32(0)
	waiting := TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff",
		Args: EventArgs{Pod: &ref, Reason: "Completed", ExitCode: &zero, Message: "back-off restarting failed container"}}
	if err := d.apply(ctx, waiting); err != nil {
		t.Fatalf("waiting with a stated code: %v", err)
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if last := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated; last == nil ||
		last.Reason != "Completed" || last.ExitCode != 0 {
		t.Fatalf("the wait should keep the clean exit, got %+v", last)
	}
	restart := TimelineEvent{ID: "pod.containerRestart", Args: EventArgs{Pod: &ref}}
	if err := d.apply(ctx, restart); err != nil {
		t.Fatalf("resume after backoff: %v", err)
	}
	d.clock.Step(time.Second)
	restart.Args.Message, restart.Args.ExitCode = "Completed", &zero
	if err := d.apply(ctx, restart); err != nil {
		t.Fatalf("restart with a stated code: %v", err)
	}
	pod, err = d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	cs := pod.Status.ContainerStatuses[0]
	if last := cs.LastTerminationState.Terminated; last == nil || last.Reason != "Completed" ||
		last.ExitCode != 0 || cs.State.Running == nil {
		t.Fatalf("the restart should keep the clean exit beside the new run, got %+v", cs)
	}
	plain := TimelineEvent{ID: "pod.containerRestart", Args: EventArgs{Pod: &ref, Message: "Error"}}
	if err := d.apply(ctx, plain); err != nil {
		t.Fatalf("restart with no stated code: %v", err)
	}
	pod, err = d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if last := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated; last == nil || last.ExitCode != 1 {
		t.Fatalf("a walk that omits the code should keep the default, got %+v", last)
	}
}

// A stated code belongs to a published exit of a process that ran.
func TestStatedExitCodeRefusesContradictions(t *testing.T) {
	const walk = `
scenario: stated-exit-refused
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	zero, wild := int32(0), int32(300)
	ref := PodRef{Index: 0}
	for _, tc := range []struct {
		name  string
		event TimelineEvent
		want  string
	}{
		{"code without reason", TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff",
			Args: EventArgs{Pod: &ref, ExitCode: &zero}}, "needs the reason"},
		{"restart without reason", TimelineEvent{ID: "pod.containerRestart",
			Args: EventArgs{Pod: &ref, ExitCode: &zero}}, "needs the reason"},
		{"code with failed start", TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff",
			Args: EventArgs{Pod: &ref, Reason: "StartError", ExitCode: &zero}}, "never ran"},
		{"code outside range", TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff",
			Args: EventArgs{Pod: &ref, Reason: "Completed", ExitCode: &wild}}, "outside the 0 to 255"},
		{"code with unpublished termination", TimelineEvent{ID: "pod.containerRestart",
			Args: EventArgs{Pod: &ref, Termination: "unpublished", ExitCode: &zero}}, "needs the termination published"},
		{"restart code outside range", TimelineEvent{ID: "pod.containerRestart",
			Args: EventArgs{Pod: &ref, Message: "Completed", ExitCode: &wild}}, "outside the 0 to 255"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := mustDriver(t, walk)
			if err := d.apply(context.Background(), tc.event); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want a refusal naming %q", err, tc.want)
			}
		})
	}
}

func TestRestartCannotGiveAWaitingRunnerAnotherExit(t *testing.T) {
	const walk = `scenario: resume-after-backoff
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: runner:v1}
  pods: [{index: 0, node: node-a, ready: true}]
timeline:
  - tick: 1
`
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	outOfMemory, clean := int32(137), int32(0)
	d.clock.Step(time.Second)
	finished := d.clock.Now()
	wait := TimelineEvent{ID: "pod.waiting", Variant: "CrashLoopBackOff",
		Args: EventArgs{Pod: &ref, Reason: "OOMKilled", ExitCode: &outOfMemory}}
	if err := d.apply(t.Context(), wait); err != nil {
		t.Fatal(err)
	}
	d.clock.Step(time.Second)
	wait.Args = EventArgs{Pod: &ref}
	if err := d.apply(t.Context(), wait); err != nil {
		t.Fatal(err)
	}
	restart := TimelineEvent{ID: "pod.containerRestart", Args: EventArgs{Pod: &ref, Message: "Completed"}}
	for _, code := range []*int32{&clean, nil} {
		restart.Args.ExitCode = code
		if err := d.apply(t.Context(), restart); err == nil || !strings.Contains(err.Error(), "no running process") {
			t.Fatalf("expected the restart to refuse a second exit during the same wait, got %v", err)
		}
	}
	restart.Args = EventArgs{Pod: &ref}
	if err := d.apply(t.Context(), restart); err != nil {
		t.Fatal(err)
	}
	pod, err := d.getPod(t.Context(), d.podName(ref))
	if err != nil {
		t.Fatal(err)
	}
	last := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated
	if last == nil || last.Reason != "OOMKilled" || last.ExitCode != outOfMemory ||
		last.StartedAt.IsZero() || !last.FinishedAt.Time.Equal(finished) {
		t.Fatalf("the next run must keep the observed exit, got %+v", last)
	}
	if err := d.apply(t.Context(), wait); err != nil {
		t.Fatal(err)
	}
	restart.Args.Message = "Error"
	if err := d.apply(t.Context(), restart); err != nil {
		t.Fatalf("the next wait can report its exit at restart: %v", err)
	}
}

// TestTerminalWaitTimer_CreateStillInFlight_NoGraceRuns checks the timer
// against the engine's terminal waiting set: a CreateContainerError for a
// create the runtime has not finished runs no grace, so the timer has
// nothing to land on, while a refused create runs one.
func TestTerminalWaitTimer_CreateStillInFlight_NoGraceRuns(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {stuckPodGrace: 1m}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	waiting := func(message string) {
		t.Helper()
		ev := TimelineEvent{ID: "pod.waiting", Variant: "CreateContainerError", Args: EventArgs{Pod: &PodRef{Index: 0}, Message: message}}
		if _, err := applyPodWaiting(ctx, d, ev); err != nil {
			t.Fatalf("waiting: %v", err)
		}
	}
	for _, tc := range []struct{ name, message, wantErr string }{
		{name: "a create still in flight runs no grace", message: "context deadline exceeded", wantErr: "no pod holds a terminal waiting reason"},
		{name: "a refused create runs the grace", message: "failed to create containerd container: error unpacking image: no space left on device"},
	} {
		waiting(tc.message)
		_, err := applyStuckPodGrace(ctx, d, TimelineEvent{Args: EventArgs{Slack: "1s"}})
		if (tc.wantErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
			t.Fatalf("%s: got err %v, want %q", tc.name, err, tc.wantErr)
		}
	}
}

// TestApplyRunningNotReadyIsWhatTheEvidenceReads pins the kubelet's report
// of a pod that runs but fails its readiness probes against the engine's
// own readers: the pod is in readiness limbo, dark once the grace has run,
// the conditions carry the kubelet's reason and message, the serving gate
// stays the controller's, and a pod that never served measures its grace
// from its creation. The event refuses to run without a grace or a slack.
func TestApplyRunningNotReadyIsWhatTheEvidenceReads(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {stuckPodGrace: 1m}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	served := &PodRef{Index: 0}
	event := func(ref *PodRef, slack string) TimelineEvent {
		return TimelineEvent{ID: "pod.runningNotReady", Variant: "source", Args: EventArgs{Pod: ref, Slack: slack}}
	}
	if _, err := applyRunningNotReady(ctx, d, event(served, "")); err == nil || !strings.Contains(err.Error(), "needs a slack") {
		t.Fatalf("the slack is the scenario's to state: %v", err)
	}
	d.clock.Step(10 * time.Second)
	regressedAt := d.clock.Now()
	detail, err := applyRunningNotReady(ctx, d, event(served, "1s"))
	if err != nil {
		t.Fatalf("running not ready: %v", err)
	}
	pod, err := d.getPod(ctx, d.podName(*served))
	if err != nil {
		t.Fatal(err)
	}
	if !evidence.PodRunningNotReady(pod) {
		t.Fatalf("the engine must read the pod as running but not ready: phase=%s conditions=%+v statuses=%+v", pod.Status.Phase, pod.Status.Conditions, pod.Status.ContainerStatuses)
	}
	if want := regressedAt.Add(time.Minute + time.Second); !d.clock.Now().Equal(want) {
		t.Fatalf("the clock lands on the end of the grace plus the slack: got %v, want %v (%s)", d.clock.Now(), want, detail)
	}
	if !evidence.PodUnreadyPastGrace(pod, d.clock.Now(), time.Minute) || !evidence.ContainersUnreadyPastGrace(pod, d.clock.Now(), time.Minute) {
		t.Fatalf("a served pod unready for the grace is dark to both readers: %+v", pod.Status.Conditions)
	}
	for _, condType := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		cond := findCondition(pod, condType)
		if cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != containersNotReadyReason || !strings.Contains(cond.Message, "[main]") {
			t.Fatalf("%s must carry the kubelet's report, got %+v", condType, cond)
		}
		if !cond.LastTransitionTime.Time.Equal(regressedAt) {
			t.Fatalf("%s transitioned at %v, want the regression instant %v", condType, cond.LastTransitionTime.Time, regressedAt)
		}
	}
	if gate := findCondition(pod, query.ServingConditionType); gate == nil || gate.Status != corev1.ConditionTrue {
		t.Fatalf("the serving gate is the controller's to write and stays True, got %+v", gate)
	}
	if cs := pod.Status.ContainerStatuses; len(cs) != 1 || cs[0].Ready || cs[0].State.Running == nil {
		t.Fatalf("the container keeps running and reads not ready: %+v", cs)
	}

	// A pod that never served has held ContainersReady False since its
	// creation, so its grace ran from there and has already elapsed.
	never := &PodRef{Index: 0, Ordinal: 1}
	before := d.clock.Now()
	detail, err = applyRunningNotReady(ctx, d, event(never, "1s"))
	if err != nil {
		t.Fatalf("never served: %v", err)
	}
	if !strings.Contains(detail, "unreadySince=t+0s") || !strings.Contains(detail, "already-elapsed") || !d.clock.Now().Equal(before) {
		t.Fatalf("a pod unready since its creation has had its grace: %s (clock %v, was %v)", detail, d.clock.Now(), before)
	}
	pod, err = d.getPod(ctx, d.podName(*never))
	if err != nil {
		t.Fatal(err)
	}
	if !evidence.PodRunningNotReady(pod) || !evidence.ContainersUnreadyPastGrace(pod, d.clock.Now(), time.Minute) {
		t.Fatalf("the never-served pod reads running, not ready and past the grace: %+v", pod.Status)
	}
	if running := pod.Status.ContainerStatuses[0].State.Running; running == nil || !running.StartedAt.Time.Equal(before) {
		t.Errorf("the unready runner first started at %v, got %+v", before, running)
	}

	d.cfg.StuckPodGrace = ""
	if _, err := applyRunningNotReady(ctx, d, event(served, "1s")); err == nil || !strings.Contains(err.Error(), "config.stuckPodGrace is not set") {
		t.Fatalf("no grace configured means no readiness grace runs: %v", err)
	}
}

// TestApplyMinReadyLandsOnTheWindow pins the Ready window against the
// promote bar's own reader: the clock lands where podreadiness.IsPodAvailable
// stops holding the earliest Ready pod back, plus the slack; a Component
// with no window and a set with no window running both refuse the event.
func TestApplyMinReadyLandsOnTheWindow(t *testing.T) {
	const windowed = `
scenario: windowed
arrows: [T-empty-create]
initial:
  spec: {replicas: 2, image: registry.example.com/runtime:v1, minReadySeconds: 60}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
    - {index: 1, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, readyAt: 30s}
    - {index: 1, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, windowed)
	event := TimelineEvent{ID: "timer.minReady", Args: EventArgs{Slack: "1s"}}
	detail, err := applyMinReady(ctx, d, event)
	if err != nil {
		t.Fatalf("minReady: %v", err)
	}
	if want := d.opts.Start.Add(61 * time.Second); !d.clock.Now().Equal(want) || !strings.Contains(detail, "pod=svc-a-engine-1-default-0") {
		t.Fatalf("the earliest window ends on the pod Ready at the start: clock %v want %v (%s)", d.clock.Now(), want, detail)
	}
	pod, err := d.getPod(ctx, d.podName(PodRef{Index: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if available, _ := podreadiness.IsPodAvailable(pod, 60, d.clock.Now()); !available {
		t.Fatalf("the promote bar must read the pod Available once the clock has landed")
	}
	if detail, err = applyMinReady(ctx, d, event); err != nil || !strings.Contains(detail, "pod=svc-a-engine-0-default-0") {
		t.Fatalf("the later window is next: %s %v", detail, err)
	}
	if _, err := applyMinReady(ctx, d, event); err == nil || !strings.Contains(err.Error(), "no Ready pod is inside") {
		t.Fatalf("with every window elapsed nothing is running: %v", err)
	}
	d.spec.MinReadySeconds = 0
	if _, err := applyMinReady(ctx, d, event); err == nil || !strings.Contains(err.Error(), "spec.minReadySeconds is not set") {
		t.Fatalf("no window configured means no window runs: %v", err)
	}
}

// TestApplyExpectationsTTLIsTheCachesOwnDeadline pins the expectation clock
// against the engine's cache: the clock lands where the cache stops waiting
// for a delete it never saw land, read through the cache's own Satisfied
// and the instant the pass recorded it at, plus the slack; a cache that
// waits for nothing, and a zero slack, refuse the event.
func TestApplyExpectationsTTLIsTheCachesOwnDeadline(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	event := TimelineEvent{ID: "timer.expectationsTTL", Args: EventArgs{Slack: "1s"}}
	if _, err := applyExpectationsTTL(ctx, d, event); err == nil || !strings.Contains(err.Error(), "waits for nothing") {
		t.Fatalf("a cache with nothing outstanding runs no clock: %v", err)
	}
	// A pass that deletes a pod the cluster keeps Terminating leaves the
	// cache waiting on that Instance.
	d.clock.Step(5 * time.Second)
	d.notePassClock()
	stamp := d.clock.Now()
	d.expectations.ExpectDeletes(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0, 1)
	if _, err := applyExpectationsTTL(ctx, d, TimelineEvent{ID: "timer.expectationsTTL", Args: EventArgs{Slack: "0s"}}); err == nil || !strings.Contains(err.Error(), "positive slack") {
		t.Fatalf("the cache stops waiting strictly after its deadline: %v", err)
	}
	detail, err := applyExpectationsTTL(ctx, d, event)
	if err != nil {
		t.Fatalf("expectationsTTL: %v", err)
	}
	if !strings.Contains(detail, "waiting=0") {
		t.Fatalf("the detail names the Instance waited on: %s", detail)
	}
	deadline := d.clock.Now().Add(-time.Second)
	if !deadline.After(stamp) {
		t.Fatalf("the deadline lies after the pass that recorded the expectation: %v, pass at %v", deadline, stamp)
	}
	// An independent cache records the same expectation at the same instant:
	// it still waits at the resolved deadline and not one nanosecond
	// past it, so the instant is the cache's own and not the driver's.
	clk := clocktesting.NewFakeClock(stamp)
	cache := types.NewExpectationsWithClock(clk)
	cache.ExpectDeletes(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0, 1)
	clk.SetTime(deadline)
	if cache.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatalf("the cache still waits at the deadline %v", deadline)
	}
	clk.SetTime(deadline.Add(time.Nanosecond))
	if !cache.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatalf("the cache stops waiting one nanosecond past the deadline %v", deadline)
	}
	if !d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatalf("the engine's own cache reads the expectation as satisfied at the landed clock")
	}
}

// TestApplyGangWidthIsARevisionChange pins the width edit against the
// engine's own hashing: a worker count that moves mints a new revision, a
// count that stays is refused, and a Component without workers has no width
// to edit — a worker added to it is a template change, staged as
// spec.revision.
func TestApplyGangWidthIsARevisionChange(t *testing.T) {
	const gang = `
scenario: gang
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    image: registry.example.com/runtime:v1
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:
    - {index: 0, runner: leader, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, ready: true, serving: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, gang)
	before, err := d.revisionFor(ctx, "current")
	if err != nil {
		t.Fatal(err)
	}
	edit := func(to int32) (string, error) {
		return applyGangWidth(ctx, d, TimelineEvent{ID: "spec.gangWidth", Variant: "grow", Args: EventArgs{To: &to}})
	}
	detail, err := edit(2)
	if err != nil || detail != "workers=2 generation=1" {
		t.Fatalf("a width grow is a spec write: (%q, %v)", detail, err)
	}
	after, err := d.revisionFor(ctx, "current")
	if err != nil {
		t.Fatal(err)
	}
	if after == before {
		t.Fatalf("a width edit is a template change: the revision must move, both widths resolve to %s", before)
	}
	if _, err := edit(2); err == nil || !strings.Contains(err.Error(), "did not change") {
		t.Fatalf("a width that stays is not an edit: %v", err)
	}
	if d.spec.Workers != 2 {
		t.Fatalf("a refused edit must leave the template as it was: workers=%d", d.spec.Workers)
	}

	const single = `
scenario: single
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
`
	s := mustDriver(t, single)
	one := int32(1)
	if _, err := applyGangWidth(ctx, s, TimelineEvent{ID: "spec.gangWidth", Variant: "grow", Args: EventArgs{To: &one}}); err == nil || !strings.Contains(err.Error(), "spec.revision") {
		t.Fatalf("a Component without workers has no width; the first worker is staged as spec.revision: %v", err)
	}
	if s.spec.Workers != 0 {
		t.Fatalf("a refused edit must leave the template as it was: workers=%d", s.spec.Workers)
	}
}

// A scenario can supply a peer's answer while the local plan and retry
// record continue to govern the component's own attempts.
func TestApplyGateDenyStagesADrainAnswerForAPodAndAStartAnswerForEveryStart(t *testing.T) {
	d := &driver{opts: DefaultOptions()}
	pod := &PodRef{Index: 0, Ordinal: 1}
	for _, variant := range []string{"RetryBlock", "Plan"} {
		if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: variant, Args: EventArgs{Message: "x"}}); err == nil || !strings.Contains(err.Error(), "can be staged") {
			t.Fatalf("%s: expected the cannot-be-staged error, got %v", variant, err)
		}
	}
	if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Pairing", Args: EventArgs{Message: "x"}}); err == nil || !strings.Contains(err.Error(), "needs a pod reference") {
		t.Fatalf("expected the missing-pod error, got %v", err)
	}
	if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Pairing", Args: EventArgs{Pod: pod}}); err == nil || !strings.Contains(err.Error(), "needs the reason") {
		t.Fatalf("expected the missing-reason error, got %v", err)
	}
	if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Ratio", Args: EventArgs{Pod: pod, Message: "x"}}); err == nil || !strings.Contains(err.Error(), "names no pod") {
		t.Fatalf("expected the no-pod error for a start-time answer, got %v", err)
	}
	detail, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Pairing", Args: EventArgs{Pod: pod, Message: "the other side still pairs with it"}})
	if err != nil {
		t.Fatalf("stage a Pairing hold: %v", err)
	}
	name := d.podName(*pod)
	if detail != "pod="+name || d.pairingHolds[name] != "the other side still pairs with it" {
		t.Fatalf("the hold must be recorded under the pod's name with its reason, got detail=%q holds=%v", detail, d.pairingHolds)
	}
	detail, err = applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Ratio", Args: EventArgs{Message: "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)"}})
	if err != nil {
		t.Fatalf("stage a start-time hold: %v", err)
	}
	if detail != "gate=Ratio" || d.startHold.gate != types.RolloutHoldGateRatio || d.startHold.reason != "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)" {
		t.Fatalf("the start-time hold must be recorded with its gate and reason, got detail=%q hold=%+v", detail, d.startHold)
	}
	const reason = "the decoder exhausted its retries"
	detail, err = applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Held", Args: EventArgs{Message: reason}})
	if err != nil || detail != "gate=Held" || d.startHold.gate != types.RolloutHoldGateHeld || d.startHold.reason != reason {
		t.Fatalf("staging the decoder's stop returned %q, %v and hold %+v", detail, err, d.startHold)
	}
}

// TestApplyGateAllowEndsAStagedHoldOnly keeps gate.allow an answer about a
// hold that exists: ending a hold no pod carries, or a start-time hold
// none staged, fails the run, and ending a staged one removes it.
func TestApplyGateAllowEndsAStagedHoldOnly(t *testing.T) {
	d := &driver{opts: DefaultOptions()}
	pod := &PodRef{Index: 0}
	if _, err := applyGateAllow(context.Background(), d, TimelineEvent{ID: "gate.allow", Args: EventArgs{Pod: pod}}); err == nil || !strings.Contains(err.Error(), "no Pairing hold to lift") {
		t.Fatalf("expected the no-hold error, got %v", err)
	}
	if _, err := applyGateAllow(context.Background(), d, TimelineEvent{ID: "gate.allow"}); err == nil || !strings.Contains(err.Error(), "no start-time hold") {
		t.Fatalf("expected the no-start-time-hold error, got %v", err)
	}
	if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Pairing", Args: EventArgs{Pod: pod, Message: "held"}}); err != nil {
		t.Fatalf("stage a Pairing hold: %v", err)
	}
	if _, err := applyGateDeny(context.Background(), d, TimelineEvent{ID: "gate.deny", Variant: "Budget", Args: EventArgs{Message: "held"}}); err != nil {
		t.Fatalf("stage a start-time hold: %v", err)
	}
	if _, err := applyGateAllow(context.Background(), d, TimelineEvent{ID: "gate.allow", Args: EventArgs{Pod: pod}}); err != nil {
		t.Fatalf("end the pairing hold: %v", err)
	}
	if len(d.pairingHolds) != 0 || d.startHold.reason == "" {
		t.Fatalf("the pairing hold must be gone and the start-time hold kept, got %v and %+v", d.pairingHolds, d.startHold)
	}
	if detail, err := applyGateAllow(context.Background(), d, TimelineEvent{ID: "gate.allow"}); err != nil || detail != "gate=Budget" {
		t.Fatalf("end the start-time hold: detail=%q err=%v", detail, err)
	}
	if d.startHold.reason != "" {
		t.Fatalf("the start-time hold must be gone, got %+v", d.startHold)
	}
}

// TestApplySpecRevisionRenderedFromTheRuntimeKeepsTheOwnerGeneration holds
// what a runtime render changes about a template edit: the template moves
// and the owner's generation does not, on the driver's spec and on the
// stored owner alike; a write of the spec moves it, and a source other than
// the runtime is refused.
func TestApplySpecRevisionRenderedFromTheRuntimeKeepsTheOwnerGeneration(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, minimalScenario)
	before := d.owner.Generation
	detail, err := applySpecRevision(ctx, d, TimelineEvent{ID: "spec.revision", Args: EventArgs{Image: "registry.example.com/runtime:v2", RenderedFrom: "runtime"}})
	if err != nil || detail != fmt.Sprintf("image=registry.example.com/runtime:v2 renderedFrom=runtime generation=%d", before) {
		t.Fatalf("runtime render: (%q, %v)", detail, err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := d.cli.Get(ctx, client.ObjectKeyFromObject(d.owner), stored); err != nil {
		t.Fatal(err)
	}
	if d.spec.Image != "registry.example.com/runtime:v2" || d.owner.Generation != before || stored.Generation != before {
		t.Fatalf("image=%s generation=%d stored=%d, want the image moved at generation %d", d.spec.Image, d.owner.Generation, stored.Generation, before)
	}
	detail, err = applySpecRevision(ctx, d, TimelineEvent{ID: "spec.revision", Args: EventArgs{Image: "registry.example.com/runtime:v3"}})
	if err != nil || detail != fmt.Sprintf("image=registry.example.com/runtime:v3 generation=%d", before+1) {
		t.Fatalf("spec write: (%q, %v)", detail, err)
	}
	if _, err := applySpecRevision(ctx, d, TimelineEvent{ID: "spec.revision", Args: EventArgs{Image: "registry.example.com/runtime:v4", RenderedFrom: "operator"}}); err == nil || !strings.Contains(err.Error(), "renderedFrom is runtime or absent") {
		t.Fatalf("unknown source: %v", err)
	}
}

// TestApplyCtrlCrashDropsTheExpectationsAndWaitsForTheLease holds the
// restart to the two things it is: the expectations cache is gone, so a
// pending delete reads as satisfied, and the clock moves by the Lease wait
// the scenario names, and by nothing when it names none.
func TestApplyCtrlCrashDropsTheExpectationsAndWaitsForTheLease(t *testing.T) {
	opts := DefaultOptions()
	clk := clocktesting.NewFakeClock(opts.Start)
	d := &driver{opts: opts, clock: clk, expectations: types.NewExpectationsWithClock(clk)}
	d.expectations.ExpectDeletes(opts.Namespace, opts.OwnerName, opts.Component, 0, 1)
	if d.expectations.Satisfied(opts.Namespace, opts.OwnerName, opts.Component, 0) {
		t.Fatal("a pending delete reads as unsatisfied before the restart")
	}

	detail, err := applyCtrlCrash(context.Background(), d, TimelineEvent{ID: "ctrl.crash"})
	if err != nil || detail != "expectations=dropped" {
		t.Fatalf("restart with no Lease wait: detail %q, err %v", detail, err)
	}
	if !clk.Now().Equal(opts.Start) {
		t.Fatalf("a restart with no Lease wait moved the clock to %s", clk.Now())
	}
	if !d.expectations.Satisfied(opts.Namespace, opts.OwnerName, opts.Component, 0) {
		t.Fatal("the restarted engine still waits on a delete the stopped manager issued")
	}

	detail, err = applyCtrlCrash(context.Background(), d, TimelineEvent{ID: "ctrl.crash", Args: EventArgs{LeaseWait: "1m"}})
	if err != nil || detail != "expectations=dropped leaseWait=1m0s" {
		t.Fatalf("restart with a Lease wait: detail %q, err %v", detail, err)
	}
	if got := clk.Now().Sub(opts.Start); got != time.Minute {
		t.Fatalf("the Lease wait moved the clock by %s, want 1m", got)
	}

	_, err = applyCtrlCrash(context.Background(), d, TimelineEvent{ID: "ctrl.crash", Args: EventArgs{LeaseWait: "-1s"}})
	if err == nil || !strings.Contains(err.Error(), "does not run backwards") {
		t.Fatalf("a negative Lease wait: %v", err)
	}
	_, err = applyCtrlCrash(context.Background(), d, TimelineEvent{ID: "ctrl.crash", Variant: "hard"})
	if err == nil || !strings.Contains(err.Error(), "takes no variant") {
		t.Fatalf("a restart with a variant: %v", err)
	}
}

// TestApplySpecStrategyRewritesTheTypeOrABudget states what a spec.strategy
// edit writes: the strategy type, a rollingUpdate budget under the same
// type, or both, each read by the next pass through the desired spec, and
// each a write of the owner spec that moves its generation. The trace
// names only the fields the edit carried, so an edit of the type alone
// reads as it always has.
func TestApplySpecStrategyRewritesTheTypeOrABudget(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, minimalScenario)
	edit := func(args EventArgs) (string, error) {
		return applySpecStrategy(ctx, d, TimelineEvent{ID: "spec.strategy", Args: args})
	}
	text, err := edit(EventArgs{MaxSurge: "25%"})
	if err != nil {
		t.Fatalf("budget edit: %v", err)
	}
	if text != "maxSurge=25% generation=1" || d.spec.MaxSurge != "25%" || d.spec.Strategy != "" {
		t.Fatalf("a surge budget edit rewrites the budget alone: text %q, spec %+v", text, d.spec)
	}
	desired, err := d.desiredSpec()
	if err != nil {
		t.Fatalf("desiredSpec: %v", err)
	}
	if rolling := desired.Lifecycle.UpdateStrategy.RollingUpdate; rolling == nil || rolling.MaxSurge == nil || rolling.MaxSurge.String() != "25%" {
		t.Fatalf("the next pass reads the edited budget off the desired spec, got %+v", desired.Lifecycle.UpdateStrategy)
	}
	text, err = edit(EventArgs{Strategy: "RecreatePod", MaxUnavailable: "2"})
	if err != nil {
		t.Fatalf("type and budget edit: %v", err)
	}
	if text != "strategy=RecreatePod maxUnavailable=2 generation=2" || d.spec.Strategy != "RecreatePod" || d.spec.MaxUnavailable != "2" || d.spec.MaxSurge != "25%" {
		t.Fatalf("an edit of the type beside a drain budget keeps the other budget: text %q, spec %+v", text, d.spec)
	}
	text, err = edit(EventArgs{Strategy: "SurgeThenDrain"})
	if err != nil || text != "strategy=SurgeThenDrain generation=3" {
		t.Fatalf("an edit of the type alone reads as it always has: text %q, err %v", text, err)
	}
	for _, tc := range []struct {
		args EventArgs
		want string
	}{
		{EventArgs{}, "needs the new strategy, maxSurge or maxUnavailable"},
		{EventArgs{MaxUnavailable: "many"}, "not an integer or a percent"},
		{EventArgs{MaxSurge: "-1"}, "not an integer or a percent"},
	} {
		if _, err := edit(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%+v: want an error naming %q, got %v", tc.args, tc.want, err)
		}
	}
	if d.owner.Generation != 3 {
		t.Fatalf("a refused edit moves no generation: got %d", d.owner.Generation)
	}
}

// TestApplyAdmissionUnavailableIsWhatTheEngineClassifierReads holds the
// outage against the engine's own classifier: a standing outage refuses
// every matching create and nothing else, the error reads as an admission
// outage and not as a quota or a throttle, the restore clears it and
// reports what it cleared, a restore of nothing fails, and a counted
// outage ends on its own after as many refusals.
func TestApplyAdmissionUnavailableIsWhatTheEngineClassifierReads(t *testing.T) {
	const settled = `
scenario: settled-pods
cells: [instance/Ready/ctrl.resync/before]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, ready: true}
timeline:
  - tick: 1
`
	ctx := context.Background()
	d := mustDriver(t, settled)
	outage := TimelineEvent{ID: "api.admissionUnavailable"}
	detail, err := applyAdmissionUnavailable(ctx, d, outage)
	if err != nil || detail != "verb=create resource=pods until=api.admissionRestored" {
		t.Fatalf("staging the outage: %q, %v", detail, err)
	}
	for i := 0; i < 3; i++ {
		err, label := d.takeRejection("create", &corev1.Pod{})
		if err == nil || label != "api.admissionUnavailable" {
			t.Fatalf("create %d under the outage: err=%v label=%q, want every create refused", i+1, err, label)
		}
		if class := evidence.ClassifyAPIError(err).Class; class != types.APIRejectionAdmissionUnavailable {
			t.Fatalf("the engine reads the refusal as %v, want an admission outage", class)
		}
	}
	if err, _ := d.takeRejection("delete", &corev1.Pod{}); err != nil {
		t.Fatalf("a delete is no write a pod webhook sees: %v", err)
	}
	detail, err = applyAdmissionRestored(ctx, d, TimelineEvent{ID: "api.admissionRestored"})
	if err != nil || detail != "cleared=1" {
		t.Fatalf("the restore: %q, %v", detail, err)
	}
	if err, _ := d.takeRejection("create", &corev1.Pod{}); err != nil {
		t.Fatalf("a create after the restore: %v", err)
	}
	if _, err := applyAdmissionRestored(ctx, d, TimelineEvent{ID: "api.admissionRestored"}); err == nil || !strings.Contains(err.Error(), "no admission outage stands") {
		t.Fatalf("a restore of nothing must fail the run: %v", err)
	}
	counted := TimelineEvent{ID: "api.admissionUnavailable", Args: EventArgs{Count: 2}}
	if detail, err := applyAdmissionUnavailable(ctx, d, counted); err != nil || detail != "verb=create resource=pods count=2" {
		t.Fatalf("staging a counted outage: %q, %v", detail, err)
	}
	for i := 0; i < 2; i++ {
		if err, _ := d.takeRejection("create", &corev1.Pod{}); err == nil {
			t.Fatalf("create %d of a counted outage was not refused", i+1)
		}
	}
	if err, _ := d.takeRejection("create", &corev1.Pod{}); err != nil {
		t.Fatalf("a counted outage ends after its count: %v", err)
	}
}

// TestApplySpecRevisionRewritesTheRequests states what a spec.revision
// with requests writes: the template's resource requests, which the next
// rendered container carries and the trace names in key order. The event
// refuses an amount that is no quantity and changes nothing, and a
// scenario that starts with such an amount does not load.
func TestApplySpecRevisionRewritesTheRequests(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, minimalScenario)
	if requests := d.podTemplate("").Containers[0].Resources.Requests; requests != nil {
		t.Fatalf("a scenario that sets no request renders a container that asks for nothing, got %v", requests)
	}
	edit := func(requests map[string]string) (string, error) {
		return applySpecRevision(ctx, d, TimelineEvent{ID: "spec.revision", Args: EventArgs{Requests: requests}})
	}
	detail, err := edit(map[string]string{"memory": "16Gi", "cpu": "4"})
	if err != nil || detail != "requests=[cpu:4 memory:16Gi] generation=1" {
		t.Fatalf("the trace names the edited requests in key order: %q, %v", detail, err)
	}
	requests := d.podTemplate("").Containers[0].Resources.Requests
	if memory := requests[corev1.ResourceMemory]; len(requests) != 2 || memory.String() != "16Gi" {
		t.Fatalf("the next rendered container carries the edited requests, got %v", requests)
	}
	if _, err := edit(map[string]string{"memory": "plenty"}); err == nil || !strings.Contains(err.Error(), "no quantity") {
		t.Fatalf("an amount that is no quantity must be refused: %v", err)
	}
	if d.spec.Requests["memory"] != "16Gi" || d.owner.Generation != 1 {
		t.Fatalf("a refused edit changes nothing: requests %v, generation %d", d.spec.Requests, d.owner.Generation)
	}
	const startsWrong = `
scenario: starts-with-a-request-that-is-no-quantity
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
    requests: {memory: plenty}
timeline:
  - tick: 1
`
	if _, err := Parse([]byte(startsWrong), Vocabulary{}); err == nil || !strings.Contains(err.Error(), "initial.spec.requests") {
		t.Fatalf("a scenario that starts with such an amount must not load: %v", err)
	}
}

// TestApplyCauseRemovedRecordsTheRemovalAndChangesNothing covers the
// removal event: it names the pod in the trace, leaves every pod alone,
// needs the pod it names, and still applies once that pod is gone.
func TestApplyCauseRemovedRecordsTheRemovalAndChangesNothing(t *testing.T) {
	const walk = `scenario: removal-marks-a-break-gone
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: runner:v1}
  pods: [{index: 0, phase: Pending, node: node-a}]
timeline:
  - tick: 1
`
	ctx := t.Context()
	d := mustDriver(t, walk)
	ref := PodRef{Index: 0}
	before, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		t.Fatal(err)
	}
	want := "pod=" + before.Name
	got, err := eventAppliers["pod.causeRemoved"](ctx, d, TimelineEvent{ID: "pod.causeRemoved", Args: EventArgs{Pod: &ref}})
	if err != nil || got != want {
		t.Fatalf("the trace names the pod the break left: %q, %v", got, err)
	}
	after, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		t.Fatal(err)
	}
	if !apiequality.Semantic.DeepEqual(before, after) {
		t.Fatalf("the removal changes no pod: %+v vs %+v", before, after)
	}
	if _, err := eventAppliers["pod.causeRemoved"](ctx, d, TimelineEvent{ID: "pod.causeRemoved"}); err == nil {
		t.Fatal("a removal that names no pod must be refused")
	}
	gone := PodRef{Index: 9}
	if _, err := eventAppliers["pod.causeRemoved"](ctx, d, TimelineEvent{ID: "pod.causeRemoved", Args: EventArgs{Pod: &gone}}); err != nil {
		t.Fatalf("a removal stages even when its pod is already gone: %v", err)
	}
}

// A node outage and recovery change what the kubelet reports.

func stageRecovery(t *testing.T, d *driver, line string) error {
	t.Helper()
	scenario, err := Parse([]byte(minimalScenario+"    events:\n      - "+line+"\n"), Vocabulary{Events: map[string][]string{}})
	if err != nil {
		return err
	}
	return d.apply(t.Context(), scenario.Timeline[0].Events[0])
}

func TestNodeRecoveredPublishesTheKubeletReport(t *testing.T) {
	for _, loss := range []string{"UnreachableTaint", "NodeNotReady"} {
		t.Run(loss, func(t *testing.T) {
			d := mustDriver(t, podsOnTwoNodes)
			ctx := t.Context()
			other := corev1.Taint{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoExecute}
			added := metav1.NewTime(d.clock.Now())
			prefer := corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectPreferNoSchedule, TimeAdded: &added}
			outageKey := corev1.TaintNodeUnreachable
			if loss == "NodeNotReady" {
				outageKey = corev1.TaintNodeNotReady
			}
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "worker-a", UID: "worker-a-uid", Labels: map[string]string{"pool": "workers"}},
				Spec: corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{other, prefer,
					{Key: outageKey, Effect: corev1.TaintEffectNoSchedule},
					{Key: outageKey, Effect: corev1.TaintEffectNoExecute},
				}},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				}},
			}
			require.NoError(t, d.cli.Create(ctx, node))
			for _, index := range []int32{0, 1, 2} {
				require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: loss, Args: EventArgs{Pod: &PodRef{Index: index}}}))
			}
			require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.terminating", Args: EventArgs{Pod: &PodRef{Index: 1}}}))
			require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.stuckTerminating", Args: EventArgs{Pod: &PodRef{Index: 1}}}))

			before := &corev1.PodList{}
			endpoints := &discoveryv1.EndpointSliceList{}
			require.NoError(t, d.cli.List(ctx, before))
			require.NoError(t, d.cli.List(ctx, endpoints))
			d.clock.Step(time.Minute)
			now := metav1.NewTime(d.clock.Now())
			require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))

			want := node.DeepCopy()
			want.Spec.Taints = []corev1.Taint{other, prefer}
			want.Status.Conditions[1] = corev1.NodeCondition{
				Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
				Message: "kubelet is posting ready status", LastTransitionTime: now, LastHeartbeatTime: now,
			}
			got := &corev1.Node{}
			require.NoError(t, d.cli.Get(ctx, client.ObjectKeyFromObject(node), got))
			want.ResourceVersion = got.ResourceVersion
			require.Truef(t, apiequality.Semantic.DeepEqual(want, got), "want %+v, got %+v", want, got)
			after := &corev1.PodList{}
			afterEndpoints := &discoveryv1.EndpointSliceList{}
			require.NoError(t, d.cli.List(ctx, after))
			require.NoError(t, d.cli.List(ctx, afterEndpoints))
			require.Equal(t, before.Items, after.Items)
			require.Equal(t, endpoints.Items, afterEndpoints.Items)

			for _, pod := range after.Items {
				due, err := d.earliestNodeEvidence(ctx, []*corev1.Pod{&pod}, time.Minute)
				require.NoError(t, err)
				if pod.Spec.NodeName == "worker-a" {
					require.True(t, due.IsZero())
				} else {
					require.True(t, due.Equal(now.Time))
				}
			}
		})
	}
}

type interruptedNodeUpdate struct{ client.Client }

func (interruptedNodeUpdate) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return errors.New("node spec update interrupted")
}

func TestNodeRecoveredClearsALingeringTaintWithoutRedatingReady(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	ctx := t.Context()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeReady, Status: corev1.ConditionUnknown,
		}}},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute}}},
	}
	require.NoError(t, d.cli.Create(ctx, node))
	d.clock.Step(time.Minute)
	backend := d.cli
	d.cli = interruptedNodeUpdate{backend}
	require.ErrorContains(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"), "node spec update interrupted")
	report := &corev1.Node{}
	require.NoError(t, backend.Get(ctx, client.ObjectKeyFromObject(node), report))
	require.Equal(t, corev1.ConditionTrue, report.Status.Conditions[0].Status)
	require.True(t, report.Status.Conditions[0].LastTransitionTime.Time.Equal(d.clock.Now()))
	require.Equal(t, node.Spec.Taints, report.Spec.Taints)
	d.cli = backend
	d.clock.Step(time.Minute)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	got := &corev1.Node{}
	require.NoError(t, d.cli.Get(ctx, client.ObjectKeyFromObject(node), got))
	require.Empty(t, got.Spec.Taints)
	require.Equal(t, report.Status, got.Status)
}

func TestNodeRecoveredRequiresAnExistingOutage(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	ref := EventArgs{Pod: &PodRef{Index: 0}}
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "NodeGone", Args: ref}))
	require.NoError(t, d.cli.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cordoned"}, Spec: corev1.NodeSpec{Unschedulable: true}}))
	for _, status := range []corev1.ConditionStatus{corev1.ConditionTrue, ""} {
		name := "healthy"
		if status == "" {
			name = "invalid"
		}
		require.NoError(t, d.cli.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}}}))
	}
	for _, tc := range []struct{ name, line, reason string }{
		{"missing name", "node.recovered: {}", "needs the name of the node"},
		{"variant", "node.recovered[other]: {node: cordoned}", "takes no variant"},
		{"pod argument", "node.recovered: {pod: {index: 0}}", `argument "pod" is not one of node`},
		{"never observed", "node.recovered: {node: absent}", "has no Node object"},
		{"deleted node", "node.recovered: {node: worker-a}", "has no Node object"},
		{"cordon alone", "node.recovered: {node: cordoned}", "no Ready condition showing a loss"},
		{"already recovered", "node.recovered: {node: healthy}", "already Ready and has no outage taint"},
		{"invalid condition", "node.recovered: {node: invalid}", "invalid Ready status"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, after := &corev1.NodeList{}, &corev1.NodeList{}
			require.NoError(t, d.cli.List(ctx, before))
			require.ErrorContains(t, stageRecovery(t, d, tc.line), tc.reason)
			require.NoError(t, d.cli.List(ctx, after))
			require.Equal(t, before.Items, after.Items)
		})
	}
}

func TestNodeLossKeepsOneClockForAllItsPods(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	first := metav1.NewTime(d.clock.Now())
	lose := func(index int32) {
		require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "UnreachableTaint", Args: EventArgs{Pod: &PodRef{Index: index}}}))
	}
	lose(0)
	d.clock.Step(time.Minute)
	lose(1)
	node := &corev1.Node{}
	require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: "worker-a"}, node))
	require.Len(t, node.Spec.Taints, 1)
	require.True(t, node.Spec.Taints[0].TimeAdded.Equal(&first))
	require.Len(t, node.Status.Conditions, 1)
	require.True(t, node.Status.Conditions[0].LastTransitionTime.Equal(&first))
	require.Equal(t, corev1.ConditionUnknown, node.Status.Conditions[0].Status)
	require.Equal(t, "NodeStatusUnknown", node.Status.Conditions[0].Reason)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	d.clock.Step(time.Minute)
	second := metav1.NewTime(d.clock.Now())
	lose(0)
	require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: "worker-a"}, node))
	require.Len(t, node.Spec.Taints, 1)
	require.True(t, node.Spec.Taints[0].TimeAdded.Equal(&second))
	require.Equal(t, corev1.ConditionUnknown, node.Status.Conditions[0].Status)
	require.True(t, node.Status.Conditions[0].LastTransitionTime.Equal(&second))
}

func TestPodReadyAfterNodeLossReportsItsOwnReadiness(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	ref := PodRef{Index: 0}
	name := d.podName(ref)
	require.NoError(t, d.patchPod(ctx, name, func(p *corev1.Pod) {
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			c := findCondition(p, kind)
			c.Status, c.Reason, c.Message = corev1.ConditionFalse, "ContainersNotReady", "containers with unready status: [main]"
		}
		for i := range p.Status.ContainerStatuses {
			p.Status.ContainerStatuses[i].Ready = false
		}
	}))
	before, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "UnreachableTaint", Args: EventArgs{Pod: &ref}}))
	down, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.Equal(t, before.Status, down.Status)
	d.clock.Step(time.Minute)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: EventArgs{Pod: &ref}}))
	after, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, before.Spec, after.Spec)
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		c := findCondition(after, kind)
		require.Equal(t, corev1.ConditionTrue, c.Status)
		require.Empty(t, c.Reason)
		require.Empty(t, c.Message)
		require.True(t, c.LastTransitionTime.Time.Equal(d.clock.Now()))
	}
}

// Removing a cordon allows scheduling on the named node.

func TestUncordonOpensOnlyTheNamedNode(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	taint := corev1.Taint{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoSchedule}
	for _, name := range []string{"worker-a", "worker-b"} {
		require.NoError(t, d.writeNode(ctx, name, func(node *corev1.Node) {
			node.Spec.Unschedulable = true
			node.Spec.Taints = []corev1.Taint{taint}
		}))
	}
	require.NoError(t, stageRecovery(t, d, "node.uncordoned: {node: worker-a}"))
	for _, name := range []string{"worker-a", "worker-b"} {
		node := &corev1.Node{}
		require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: name}, node))
		require.Equal(t, name == "worker-b", node.Spec.Unschedulable)
		require.Equal(t, []corev1.Taint{taint}, node.Spec.Taints)
	}
	require.ErrorContains(t, stageRecovery(t, d, "node.uncordoned: {node: worker-a}"), "already accepts pods")
	require.Error(t, stageRecovery(t, d, "node.uncordoned: {node: absent}"))
}

// An image update changes the named container on the selected pod.

func TestPodImageWritesOnlyTheNamedRunner(t *testing.T) {
	ctx := t.Context()
	d := mustDriver(t, resumedSurge)
	source := d.podName(PodRef{Index: 0})
	replacement := d.podName(PodRef{Index: 0, Ordinal: 1})
	read := func(name string) *corev1.Pod {
		t.Helper()
		pod, err := d.getPod(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return pod
	}
	if err := d.patchPod(ctx, source, func(p *corev1.Pod) {
		p.Spec.NodeName = "node-a"
		sidecar := corev1.Container{Name: "metrics", Image: "example.com/metrics:v1"}
		p.Spec.Containers = append([]corev1.Container{sidecar}, p.Spec.Containers...)
		p.Status.ContainerStatuses[0].RestartCount = 2
	}); err != nil {
		t.Fatal(err)
	}
	original := read(source)
	peer := read(replacement)
	template := d.spec.Image
	ownerGeneration := d.owner.Generation
	revisions := func() *appsv1.ControllerRevisionList {
		t.Helper()
		var list appsv1.ControllerRevisionList
		if err := d.cli.List(ctx, &list); err != nil {
			t.Fatal(err)
		}
		return &list
	}
	recorded := revisions()
	const other = "example.com/runner:v3"
	images := []string{other, other, original.Spec.Containers[1].Image}
	before := original
	for _, image := range images {
		event := fmt.Sprintf("    events:\n      - pod.image: {pod: {index: 0}, image: %s, uid: %s}\n", image, original.UID)
		s, err := Parse([]byte(resumedSurge+event), Vocabulary{Events: map[string][]string{}})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.apply(ctx, s.Timeline[0].Events[0]); err != nil {
			t.Fatal(err)
		}
		got := read(source)
		want := before.DeepCopy()
		if want.Spec.Containers[1].Image != image {
			if got.ResourceVersion == before.ResourceVersion {
				t.Fatal("the image changed without a new resource version")
			}
			want.Generation++
			want.ResourceVersion = got.ResourceVersion
			want.Spec.Containers[1].Image = image
		}
		if !equality.Semantic.DeepEqual(got, want) {
			t.Fatalf("pod after setting %s = %+v, want %+v", image, got, want)
		}
		before = got
	}
	if !equality.Semantic.DeepEqual(peer, read(replacement)) || !equality.Semantic.DeepEqual(recorded, revisions()) ||
		d.owner.Generation != ownerGeneration || d.spec.Image != template {
		t.Fatal("the image write changed the replacement pod, a revision, or the desired template")
	}
	// The replacement can receive the write before its first runner starts.
	pending := "    events:\n      - pod.image: {pod: {index: 0, ordinal: 1}, image: " + other + "}\n"
	s, err := Parse([]byte(resumedSurge+pending), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, s.Timeline[0].Events[0]); err != nil {
		t.Fatal(err)
	}
	got := read(replacement)
	if got.Spec.Containers[0].Image != other || got.UID != peer.UID || !equality.Semantic.DeepEqual(peer.Status, got.Status) {
		t.Fatalf("pending replacement after the write = %+v", got)
	}
}

func TestPodImageRevisionCheckStillFindsOtherChanges(t *testing.T) {
	const events = "    events:\n      - pod.image: {pod: {index: 0}, image: broken}\n"
	s, err := Parse([]byte(resumedSurge+events), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = Run(t.Context(), s, Options{Observer: func(v TickView) {
		p := v.Pods[0][0]
		check := func(change func(*corev1.Pod), want int) {
			t.Helper()
			got := p.DeepCopy()
			change(got)
			v.PodWrites = []PodWrite{{Verb: "status-patch", Pod: got}}
			if findings := CheckLabelTruth(v); len(findings) != want {
				t.Errorf("got %v, want %d findings", findings, want)
			}
		}
		check(func(*corev1.Pod) {}, 0)
		check(func(p *corev1.Pod) { p.UID = "replacement" }, 1)
		check(func(p *corev1.Pod) { p.Spec.Containers[0].Image = "unexpected" }, 1)
		check(func(p *corev1.Pod) { p.Labels[query.LabelRevisionHash] = v.Pods[0][1].Labels[query.LabelRevisionHash] }, 1)
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodImageRefusesAnInvalidWrite(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"pod.image: {image: app}", "needs a pod reference"},
		{"pod.image: {pod: {index: 0}}", "nonempty runner image"},
		{"pod.image: {pod: {index: 0}, image: ' app'}", "whitespace"},
		{"pod.image[x]: {pod: {index: 0}, image: app}", "takes no variant"},
		{"pod.image: {pod: {index: 0}, image: app, container: metrics}", "not one of pod, image, uid"},
		{"pod.image: {pod: {index: 5}, image: app}", "not found"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			s, err := Parse([]byte(resumedSurge+"    events:\n      - "+tc.event+"\n"), Vocabulary{})
			if err == nil {
				d := mustDriver(t, resumedSurge)
				err = d.apply(t.Context(), s.Timeline[0].Events[0])
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestPodImageRequiresTheSameLivePodToRestore(t *testing.T) {
	for _, tc := range []struct{ name, change, want string }{
		{"replaced", "pod.uidRotated: {pod: {index: 0}}", "has UID"},
		{"deleting", "pod.terminating: {pod: {index: 0}}", "terminating or terminal"},
		{"failed", "pod.phaseTerminal[Failed]: {pod: {index: 0}}", "terminating or terminal"},
		{"no runner", "", "has no runner container"},
	} {
		t.Run(tc.name, func(t *testing.T) { refusedRestore(t, tc.change, tc.want) })
	}
}

// A refused restore leaves the pod untouched. An empty change tests a
// template whose runner is missing from the pod.
func refusedRestore(t *testing.T, change, want string) {
	ctx := t.Context()
	d := mustDriver(t, resumedSurge)
	name := d.podName(PodRef{})
	before, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	events := "    events:\n      - pod.image: {pod: {index: 0}, image: broken}\n"
	if change != "" {
		events += "      - " + change + "\n"
	}
	events += fmt.Sprintf("      - pod.image: {pod: {index: 0}, image: %s, uid: %s}\n", before.Spec.Containers[0].Image, before.UID)
	s, err := Parse([]byte(resumedSurge+events), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	steps := s.Timeline[0].Events
	for _, ev := range steps[:len(steps)-1] {
		if err := d.apply(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if change == "" {
		d.spec.ContainerName = "missing-runner"
	}
	prior, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, steps[len(steps)-1]); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("restore = %v, want %q", err, want)
	}
	after, err := d.getPod(ctx, name)
	if err != nil || !equality.Semantic.DeepEqual(after, prior) {
		t.Fatalf("a refused restore changed pod %s: %v", name, err)
	}
}

// Readiness probes apply to the runners that declare them.

func TestHealthyContainersWaitForEveryReadinessGate(t *testing.T) {
	now := DefaultOptions().Start
	pod := &corev1.Pod{}
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{
		{ConditionType: query.ServingConditionType},
		{ConditionType: "example.com/available"},
	}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, now)
	setPodCondition(pod, query.ServingConditionType, corev1.ConditionTrue, now)
	reportPodReadinessGates(pod, now)
	require.Equal(t, corev1.ConditionFalse, findCondition(pod, corev1.PodReady).Status)

	for _, status := range []corev1.ConditionStatus{corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionUnknown} {
		setPodCondition(pod, pod.Spec.ReadinessGates[1].ConditionType, status, now)
		reportPodReadinessGates(pod, now)
		require.Equal(t, status == corev1.ConditionTrue, findCondition(pod, corev1.PodReady).Status == corev1.ConditionTrue)
		require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.ContainersReady).Status)
	}
}

const twoPrefillGangs = `scenario: push-a-probe-to-the-prefill-leaders
arrows: [T-ready-recreate]
initial:
  currentRevision: current
  spec:
    replicas: 2
    workers: 3
    topologyKey: kubernetes.io/hostname
    image: registry.example.com/runtime:v1
    strategy: RecreatePod
    restartPolicy: RecreateInstanceOnPodRestart
    instanceReadyTimeout: 90s
    maxUnavailable: 10%
    maxSurge: "0"
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
    - {index: 1, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, runner: leader, node: node-a, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, ordinal: 0, node: node-a, ready: true, serving: true}
    - {index: 0, runner: worker, ordinal: 1, node: node-a, ready: true, serving: true}
    - {index: 0, runner: worker, ordinal: 2, node: node-a, ready: true, serving: true}
    - {index: 1, runner: leader, node: node-a, ready: true, serving: true, routed: true}
    - {index: 1, runner: worker, ordinal: 0, node: node-a, ready: true, serving: true}
    - {index: 1, runner: worker, ordinal: 1, node: node-a, ready: true, serving: true}
    - {index: 1, runner: worker, ordinal: 2, node: node-a, ready: true, serving: true}
timeline:
  - tick: 1
`

func TestRevisionPushWritesTheProbeOnlyOnTheLeader(t *testing.T) {
	d := mustDriver(t, twoPrefillGangs)
	before := readProtocolObjects(t, d)
	require.Len(t, before.pods.Items, 8)
	for _, pod := range before.pods.Items {
		require.NotEmpty(t, pod.Spec.NodeName, pod.Name)
	}
	probe := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"false"}}},
		PeriodSeconds: 2, FailureThreshold: 2}
	steps := []struct {
		edit  string
		want  *corev1.Probe
		stage string
	}{
		{"annotations: {example.com/rev: v2}, readinessProbe: {exec: {command: ['false']}, periodSeconds: 2, failureThreshold: 2}", probe, "v2"},
		{"annotations: {example.com/rev: v3}", probe, "v3"},
		{"annotations: {example.com/rev: v3}, readinessProbe: null", nil, "v3"},
	}
	last := before.revisions.Items[0].Name
	for i, step := range steps {
		require.NoError(t, applyProtocolEvent(t, d, "spec.revision: {"+step.edit+"}"))
		edit := readProtocolObjects(t, d)
		require.Equal(t, before.replica.Generation+int64(i+1), edit.replica.Generation)
		require.Len(t, edit.replica.Spec.Runners, 2)
		for _, r := range edit.replica.Spec.Runners {
			require.Equal(t, step.stage, r.Template.Annotations["example.com/rev"])
			if r.Name == RunnerLeader {
				require.Equal(t, step.want, r.Template.Spec.Containers[0].ReadinessProbe)
			} else {
				require.Equal(t, RunnerWorker, string(r.Name))
				require.Nil(t, r.Template.Spec.Containers[0].ReadinessProbe)
			}
		}
		require.NoError(t, d.runTick(t.Context(), Tick{Tick: i + 1}))
		require.NotEqual(t, last, d.recordedTarget)
		cr := &appsv1.ControllerRevision{}
		require.NoError(t, d.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: d.recordedTarget}, cr))
		payload, err := revision.PayloadFromControllerRevision(cr)
		require.NoError(t, err)
		require.Equal(t, step.want, payload.PodSpec.Containers[0].ReadinessProbe)
		require.Nil(t, payload.WorkerPodSpec.Containers[0].ReadinessProbe)
		last = d.recordedTarget
	}
}

func TestProbePushRebuildsOnePrefillGangAtATime(t *testing.T) {
	const events = `    events: [{clock.advance: 2m}]
  - tick: 2
    events:
      - spec.revision: {annotations: {example.com/rev: v2}, readinessProbe: {exec: {command: ['false']}}}
  - tick: 3
    events:
      - clock.advance: 5s
      - endpoint.rotationOut[source]: {pod: {index: 0, runner: leader}}
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 0, runner: leader}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 0}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 1}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 2}}
`
	walk := strings.Replace(twoPrefillGangs, "    strategy:", `    readinessProbe: {exec: {command: ['true']}}
    workerReadinessProbe: {exec: {command: ['true']}}
    strategy:`, 1)
	s, err := Parse([]byte(walk+events), Vocabulary{})
	require.NoError(t, err)
	d, err := newDriver(t.Context(), s, Options{})
	require.NoError(t, err)
	before := readProtocolObjects(t, d)
	for _, pod := range before.pods.Items {
		check := pod.Spec.Containers[0].ReadinessProbe
		require.NotNil(t, check, pod.Name)
		require.Equal(t, []string{"true"}, check.Exec.Command, pod.Name)
	}
	for _, tick := range s.Timeline {
		require.NoError(t, d.runTick(t.Context(), tick))
	}
	after := readProtocolObjects(t, d)
	require.Len(t, after.pods.Items, 8)
	newPods, newLeaders := 0, 0
	for i, pod := range after.pods.Items {
		old := before.pods.Items[i]
		require.Equal(t, old.Name, pod.Name)
		require.Equal(t, old.Labels[query.LabelInstanceIdx], pod.Labels[query.LabelInstanceIdx], pod.Name)
		require.Equal(t, old.Labels[query.LabelInstanceIdx] == "0", pod.UID != old.UID, pod.Name)
		probe := pod.Spec.Containers[0].ReadinessProbe
		if pod.UID == old.UID {
			require.Equal(t, old.Labels[query.LabelRevisionHash], pod.Labels[query.LabelRevisionHash])
			require.Equal(t, old.Spec.Containers[0].ReadinessProbe, probe, pod.Name)
			continue
		}
		newPods++
		require.Equal(t, query.RevisionHashFromControllerRevisionName(d.recordedTarget), pod.Labels[query.LabelRevisionHash])
		require.Equal(t, "v2", pod.Annotations["example.com/rev"])
		if pod.Labels[query.LabelRunner] == RunnerLeader {
			newLeaders++
			require.NotNil(t, probe)
			require.Equal(t, []string{"false"}, probe.Exec.Command)
			require.EqualValues(t, 1, probe.TimeoutSeconds)
		} else {
			require.Equal(t, old.Spec.Containers[0].ReadinessProbe, probe, pod.Name)
		}
	}
	require.Equal(t, 4, newPods)
	require.Equal(t, 1, newLeaders)
}

func TestRevisionPushKeepsTheWorkersReadinessProbe(t *testing.T) {
	walk := strings.Replace(twoPrefillGangs, "    workers: 3", `    workers: 3
    readinessProbe: {exec: {command: ['true']}}
    workerReadinessProbe: {httpGet: {path: /worker, port: 8080}}`, 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	worker := before.replica.Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe
	require.NotNil(t, worker)
	require.Equal(t, "/worker", worker.HTTPGet.Path)
	require.NoError(t, applyProtocolEvent(t, d, "spec.revision: {readinessProbe: {exec: {command: ['false']}}}"))
	after := readProtocolObjects(t, d)
	require.Equal(t, worker, after.replica.Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe)
	require.NoError(t, d.runTick(t.Context(), Tick{Tick: 1}))
	cr := &appsv1.ControllerRevision{}
	require.NoError(t, d.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: d.recordedTarget}, cr))
	payload, err := revision.PayloadFromControllerRevision(cr)
	require.NoError(t, err)
	require.Equal(t, worker, payload.WorkerPodSpec.Containers[0].ReadinessProbe)
	require.Equal(t, []string{"false"}, payload.PodSpec.Containers[0].ReadinessProbe.Exec.Command)
}

// Scaling updates the replica count on the stored object.

func TestReplicaScaleWritesTheStoredCount(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	key := client.ObjectKeyFromObject(d.owner)
	read := func() *v1beta1.InferenceReplica {
		t.Helper()
		ir := &v1beta1.InferenceReplica{}
		if err := d.cli.Get(t.Context(), key, ir); err != nil {
			t.Fatal(err)
		}
		return ir
	}
	ir := read()
	if ir.Spec.Replicas == nil || *ir.Spec.Replicas != 1 {
		t.Fatalf("initial replica count = %v, want 1", ir.Spec.Replicas)
	}
	ir.Status = v1beta1.InferenceReplicaStatus{Replicas: 1, ReadyReplicas: 1, LabelSelector: "app=example"}
	if err := d.cli.Status().Update(t.Context(), ir); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		event string
		to    int32
	}{{"spec.replicasUp", 3}, {"replica.scale", 3}, {"spec.replicasDown", 2}, {"replica.scale", 0}} {
		before := read()
		want := before.DeepCopy()
		if *want.Spec.Replicas != step.to {
			want.Generation++
		}
		want.Spec.Replicas = ptr.To(step.to)
		if err := d.apply(t.Context(), TimelineEvent{ID: step.event, Args: EventArgs{To: &step.to}}); err != nil {
			t.Fatal(err)
		}
		got := read()
		if (got.ResourceVersion != before.ResourceVersion) != (got.Generation != before.Generation) {
			t.Fatalf("%s to %d: resourceVersion %s to %s, generation %d to %d", step.event, step.to,
				before.ResourceVersion, got.ResourceVersion, before.Generation, got.Generation)
		}
		want.ResourceVersion = got.ResourceVersion
		if !equality.Semantic.DeepEqual(got, want) || d.owner.Generation != got.Generation || d.spec.Replicas != step.to {
			t.Fatalf("%s to %d: stored replica = %+v, want %+v, driver reads %d", step.event, step.to, got, want, d.spec.Replicas)
		}
	}
}

func TestReplicaScaleRefusesInvalidWrites(t *testing.T) {
	vocab := Vocabulary{Events: map[string][]string{}}
	for _, tc := range []struct{ event, want string }{
		{"replica.scale: {to: 0}", ""},
		{"replica.scale: {}", "nonnegative"},
		{"replica.scale: {to: -1}", "nonnegative"},
		{"replica.scale[up]: {to: 2}", "no variant"},
		{"replica.scale: {to: 2, component: decoder}", "argument"},
		{"replica.scale: 2s", "nonnegative"},
	} {
		_, err := Parse([]byte(minimalScenario+"    events:\n      - "+tc.event+"\n"), vocab)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.event, err, tc.want)
		}
	}
	d := mustDriver(t, minimalScenario)
	for _, id := range []string{"spec.replicasUp", "spec.replicasDown", "replica.scale"} {
		err := d.apply(t.Context(), TimelineEvent{ID: id, Args: EventArgs{To: ptr.To(int32(-1))}})
		if err == nil || !strings.Contains(err.Error(), "nonnegative") {
			t.Errorf("%s to -1: %v", id, err)
		}
	}
	d.ownerGone = true
	err := d.apply(t.Context(), TimelineEvent{ID: "replica.scale", Args: EventArgs{To: ptr.To(int32(2))}})
	if err == nil || !strings.Contains(err.Error(), "deleted") {
		t.Errorf("write after the replica was deleted: %v", err)
	}
}

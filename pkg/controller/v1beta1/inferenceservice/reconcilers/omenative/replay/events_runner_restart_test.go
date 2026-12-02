package replay

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const crashAfterServing = `scenario: crash-then-ready
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - pod.canaryCrashed[primary]: {component: engine, index: 0}
  - tick: 5
    events:
      - clock.advance: 10s
      - member.readyOnTarget: {component: engine, index: 0}
`

func TestCanaryCrashKeepsTheLastExitWhenReady(t *testing.T) {
	var exit corev1.ContainerState
	_, err := runWalk(t, crashAfterServing, func(view TickView) {
		pods := view.Pods[v1beta1.EngineComponent]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: expected one pod with one runner", view.Tick)
		}
		cs := pods[0].Status.ContainerStatuses[0]
		checkRunnerReadiness(t, pods[0], view.Tick != 2 && view.Tick != 4, metav1.NewTime(view.Now))
		switch view.Tick {
		case 2:
			if cs.Ready || cs.State.Running == nil || cs.RestartCount != 1 {
				t.Fatalf("the restarted runner must start before it serves: %+v", cs)
			}
		case 4:
			exit = cs.LastTerminationState
			if cs.Ready || cs.State.Waiting == nil || cs.State.Waiting.Reason != "CrashLoopBackOff" || cs.RestartCount != 1 || exit.Terminated == nil {
				t.Fatalf("expected the restarted runner's exit and backoff, got %+v", cs)
			}
			last := exit.Terminated
			if !last.StartedAt.Time.Equal(view.Now.Add(-35*time.Second)) || !last.FinishedAt.Time.Equal(view.Now) || last.Reason != "Error" || last.ExitCode != 1 {
				t.Errorf("expected 15 seconds of startup and 20 seconds serving: %+v", last)
			}
		case 5:
			if !cs.Ready || cs.State.Running == nil || cs.State.Waiting != nil || cs.RestartCount != 2 || !apiequality.Semantic.DeepEqual(cs.LastTerminationState, exit) {
				t.Errorf("expected a running, ready runner with two restarts and the same exit, got %+v", cs)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCanaryCrashReportsTheCodeOfTheRunThatEnded(t *testing.T) {
	const event = "pod.canaryCrashed[primary]: {component: engine, index: 0"
	for _, tc := range []struct {
		detail, reason string
		code           int32
	}{
		{", reason: Completed, exitCode: 0", "Completed", 0},
		{", reason: OOMKilled, exitCode: 137", "OOMKilled", 137},
	} {
		walk := strings.Replace(crashAfterServing, event+"}", event+tc.detail+"}", 1)
		_, err := runWalk(t, walk, func(view TickView) {
			if view.Tick != 4 {
				return
			}
			cs := view.Pods[v1beta1.EngineComponent][0].Status.ContainerStatuses[0]
			last := cs.LastTerminationState.Terminated
			if cs.State.Waiting == nil || last == nil || last.Reason != tc.reason || last.ExitCode != tc.code {
				t.Errorf("expected %s with code %d during backoff, got %+v", tc.reason, tc.code, cs)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	walk := strings.Replace(crashAfterServing, event+"}", event+", reason: StartError}", 1)
	if _, err := runWalk(t, walk, nil); err == nil || !strings.Contains(err.Error(), "no running process") {
		t.Fatalf("a run that served cannot report a failed start, got %v", err)
	}
}

// runnerRestartsWalk stages three exits of one engine runner: a wait that
// lasts two ticks, a wait that the Ready event ends, and an exit with its
// restart in one tick.
const runnerRestartsWalk = `scenario: runner-restarts
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 3
    events: [{clock.advance: 5s}]
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 5
    events: [{clock.advance: 15s}]
  - tick: 6
    events:
      - clock.advance: 5s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 7
    events:
      - clock.advance: 10s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 8
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
`

func TestRunnerRestartsOnTheSamePod(t *testing.T) {
	ctx := context.Background()
	s, err := Parse([]byte(runnerRestartsWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	pods, err := d.memberPods(ctx, d.members[v1beta1.EngineComponent])
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("expected one engine pod, got %+v, %v", pods, err)
	}
	bound := &pods.Items[0]
	bound.Spec.NodeName = "node-a"
	if err := d.cluster.cli.Update(ctx, bound); err != nil {
		t.Fatal(err)
	}

	at := func(seconds int) metav1.Time {
		return metav1.NewTime(d.opts.Start.Add(time.Duration(seconds) * time.Second))
	}
	for i, want := range []struct {
		ready                       bool
		restarts                    int32
		readyChanged, started       int
		previousStart, previousExit int
	}{
		{true, 0, 0, 0, 0, 0},
		{false, 0, 20, 0, 0, 20},
		{false, 0, 20, 0, 0, 20},
		{true, 1, 30, 30, 0, 20},
		{true, 1, 30, 30, 0, 20},
		{false, 1, 50, 0, 30, 50},
		{true, 2, 60, 60, 30, 50},
		{true, 3, 80, 80, 60, 80},
	} {
		tick := s.Timeline[i]
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatalf("tick %d: %v", tick.Tick, err)
		}
		var pod corev1.Pod
		if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(bound), &pod); err != nil {
			t.Fatal(err)
		}
		if pod.UID == "" || pod.UID != bound.UID || pod.Spec.NodeName != bound.Spec.NodeName || pod.Status.Phase != corev1.PodRunning {
			t.Fatalf("tick %d: pod %s uid=%q node=%q phase=%s", tick.Tick, pod.Name, pod.UID, pod.Spec.NodeName, pod.Status.Phase)
		}
		runner := corev1.ContainerStatus{Name: constants.MainContainerName, Image: bound.Spec.Containers[0].Image, RestartCount: want.restarts, Ready: want.ready}
		if want.ready {
			runner.State.Running = &corev1.ContainerStateRunning{StartedAt: at(want.started)}
		} else {
			runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
		}
		if want.previousExit > 0 {
			runner.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
				Reason: "Error", ExitCode: 1, StartedAt: at(want.previousStart), FinishedAt: at(want.previousExit),
			}
		}
		if !apiequality.Semantic.DeepEqual(pod.Status.ContainerStatuses, []corev1.ContainerStatus{runner}) {
			t.Errorf("tick %d: runner = %+v, want %+v", tick.Tick, pod.Status.ContainerStatuses, runner)
		}
		checkRunnerReadiness(t, &pod, want.ready, at(want.readyChanged))
	}
}

func checkRunnerReadiness(t *testing.T, pod *corev1.Pod, ready bool, since metav1.Time) {
	t.Helper()
	if pod.Status.Phase != corev1.PodRunning {
		t.Errorf("pod phase = %s, want Running", pod.Status.Phase)
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	for _, kind := range []corev1.PodConditionType{corev1.PodReady, corev1.ContainersReady} {
		i := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if i < 0 || pod.Status.Conditions[i].Status != status || !pod.Status.Conditions[i].LastTransitionTime.Equal(&since) {
			t.Errorf("want %s=%s since %s, got %+v", kind, status, since.Time, pod.Status.Conditions)
		}
	}
	// A Ready pod is listed in its Service, so its serving gate is on.
	gate := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == query.ServingConditionType })
	if ready && (gate < 0 || pod.Status.Conditions[gate].Status != corev1.ConditionTrue) {
		t.Errorf("want the serving gate on while the pod is Ready, got %+v", pod.Status.Conditions)
	}
}

const failedStartWalk = `scenario: failed-start-then-fix
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runner:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runner:v2, env: [{name: RUN_MODE, value: test}]}
      - member.surgePodCreated: {component: engine, index: 0}
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError, exitMessage: executable missing}
`

func TestFailedStartAndRecoveryOnAnOlderPod(t *testing.T) {
	const fix = `  - tick: 3
    events:
      - clock.advance: 10s
      - spec.revision[new]: {component: engine, image: registry.example.com/runner:v1, annotations: {example.com/release: three}, env: []}
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 1, waiting: CrashLoopBackOff, reason: StartError, exitMessage: executable missing}
  - tick: 4
    events:
      - clock.advance: 10s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 1, ready: false}
  - tick: 5
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 1}
  - tick: 6
    events:
      - ir.converged: {component: engine}
`
	var revisions []string
	var bad *corev1.Pod
	var exit corev1.ContainerState
	trace, err := runWalk(t, failedStartWalk+fix, func(v TickView) {
		ir := v.Replicas[v1beta1.EngineComponent]
		pods := v.Pods[v1beta1.EngineComponent]
		revisions = append(revisions, ir.Status.UpdateRevision)
		if v.Tick == 1 {
			return
		}
		if v.Tick >= 3 {
			const annotation = "example.com/release"
			if revisions[2] == revisions[0] || revisions[2] == revisions[1] ||
				v.Service.Spec.Engine.Annotations[annotation] != "three" || ir.Spec.Runners[0].Template.Annotations[annotation] != "three" {
				t.Fatalf("the fix did not reach the component template on its own revision: %v", revisions)
			}
		}
		if v.Tick == 6 {
			checkFixedRunner(t, v, revisions[2], bad)
			return
		}
		if len(pods) != 2 {
			t.Fatalf("tick %d: expected the old and new pods, got %d", v.Tick, len(pods))
		}
		pod := pods[1]
		if v.Tick == 2 {
			bad = pod.DeepCopy()
		}
		if pod.UID == "" || pod.UID != bad.UID || pod.Name != bad.Name || pod.Annotations["example.com/release"] != "" ||
			pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revisions[1]) ||
			pod.Spec.Containers[0].Image != "registry.example.com/runner:v2" {
			t.Fatalf("tick %d: wrong pod for the observation: %s %s %v", v.Tick, pod.Name, pod.UID, pod.Labels)
		}
		cs := pod.Status.ContainerStatuses[0]
		if cs.Name != pod.Spec.Containers[0].Name || cs.Name != constants.MainContainerName ||
			!slices.Contains(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: "RUN_MODE", Value: "test"}) {
			t.Fatalf("the reported runner differs from its declared template: %+v", pod.Spec.Containers[0])
		}
		if v.Tick <= 3 {
			checkFailedRunnerStart(t, v, pod)
			exit = cs.LastTerminationState
			return
		}
		if cs.State.Running == nil || cs.Ready != (v.Tick == 5) || cs.RestartCount != 2 || !apiequality.Semantic.DeepEqual(cs.LastTerminationState, exit) {
			t.Errorf("tick %d: expected recovery on the same pod with its exit, got %+v", v.Tick, cs)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace, "tick=3 apply pod.canaryRestarted[primary] component=engine index=0 revision=registry.example.com/runner:v2") {
		t.Errorf("the failed start should name the older pod's revision:\n%s", trace)
	}
}

func checkFailedRunnerStart(t *testing.T, v TickView, pod *corev1.Pod) {
	t.Helper()
	cs := pod.Status.ContainerStatuses[0]
	if pod.Status.Phase != corev1.PodRunning || cs.Ready || cs.State.Waiting == nil ||
		cs.State.Waiting.Reason != "CrashLoopBackOff" || cs.RestartCount != int32(v.Tick-2) {
		t.Fatalf("tick %d: unexpected runner status: %+v", v.Tick, cs)
	}
	last := cs.LastTerminationState.Terminated
	if last == nil || last.ExitCode != 128 || last.Reason != "StartError" || last.Message != "executable missing" ||
		last.StartedAt.Unix() != 0 || !last.FinishedAt.Time.Equal(v.Now) {
		t.Fatalf("tick %d: unexpected last exit: %+v", v.Tick, last)
	}
}

func checkFixedRunner(t *testing.T, v TickView, revision string, failed *corev1.Pod) {
	t.Helper()
	pods := v.Pods[v1beta1.EngineComponent]
	if len(pods) != 1 || v.Replicas[v1beta1.EngineComponent].Status.CurrentRevision != revision {
		t.Fatalf("expected one pod serving revision %s, got %v", revision, pods)
	}
	pod := pods[0]
	runner := pod.Spec.Containers[0]
	if pod.UID == failed.UID || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) ||
		pod.Annotations["example.com/release"] != "three" || runner.Image != "registry.example.com/runner:v1" ||
		slices.ContainsFunc(runner.Env, func(e corev1.EnvVar) bool { return e.Name == "RUN_MODE" }) {
		t.Fatalf("unexpected pod on the fixed revision: %+v", pod)
	}
}

func TestRunnerRefusesImpossibleObservations(t *testing.T) {
	for _, tc := range []struct{ name, event, why string }{
		{"absent pod", "pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 3}", "no pod at ordinal"},
		{"absent ready pod", "member.readyOnTarget: {component: engine, index: 0, ordinal: 3}", "no pod at ordinal"},
		{"unnamed Instance", "member.readyOnTarget: {component: engine, ordinal: 0}", "needs an Instance index"},
		{"ready while waiting", "pod.canaryRestarted[primary]: {component: engine, index: 0, ready: true, waiting: CrashLoopBackOff}", "cannot be Ready while waiting"},
		{"another exit while waiting", "pod.canaryCrashed[primary]: {component: engine, index: 0}", "waiting"},
		{"no second run", "pod.canaryCrashed[primary]: {component: engine, index: 0, ordinal: 0}", "stage pod.canaryRestarted"},
		{"unstarted process", "pod.canaryRestarted[primary]: {component: engine, index: 0, reason: Error}", "no running process"},
		{"closed serving gate", "pod.canaryRestarted[primary]: {component: engine, index: 0}", "serving gate is closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := failedStartWalk + "  - tick: 3\n    events:\n      - clock.advance: 10s\n      - " + tc.event + "\n"
			_, err := runWalk(t, input, nil)
			if err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("expected %q, got %v", tc.why, err)
			}
		})
	}
}

func TestCanaryCrashRequiresTwoRunsAfterServiceBegins(t *testing.T) {
	const prefix = `scenario: crash-times
cells: ["run/example-cell"]
initial:
  service: {containerName: ome-container, components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
`
	const restart = "      - pod.canaryRestarted[primary]: {component: engine, index: 0}\n"
	const crash = "      - pod.canaryCrashed[primary]: {component: engine, index: 0}\n"
	const advance = "      - clock.advance: 1s\n"
	for _, tc := range []struct{ events, why string }{
		{restart + advance + crash, "serve this revision"},
		{advance + restart + crash, "advance the clock"},
	} {
		_, err := runWalk(t, prefix+tc.events, nil)
		if err == nil || !strings.Contains(err.Error(), tc.why) {
			t.Errorf("expected %q, got %v", tc.why, err)
		}
	}
}

func TestRunnerEventsNeedTheRunnerTheCanaryReads(t *testing.T) {
	const prefix = `scenario: unread-runner
cells: ["run/example-cell"]
initial:
  service: {components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
`
	for _, event := range []string{"pod.canaryRestarted[primary]", "pod.canaryCrashed[primary]"} {
		_, err := runWalk(t, prefix+"      - "+event+": {component: engine, index: 0}\n", nil)
		if err == nil || !strings.Contains(err.Error(), "set initial.service.containerName") {
			t.Errorf("%s: expected the event to ask for the runner's name, got %v", event, err)
		}
	}
}

func TestCapacityObservationKeepsTheRunningContainer(t *testing.T) {
	version := &memberVersion{}
	since := metav1.NewTime(time.Unix(100, 0))
	status := corev1.ContainerStatus{
		RestartCount:         1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: since}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, FinishedAt: since}},
	}
	m := member{pods: []podState{{index: 1, version: version, runner: status}}}
	row := rowState{index: 1, running: version}
	pod := m.readyPod(row)
	if !apiequality.Semantic.DeepEqual(pod.runner, status) {
		t.Errorf("the serving pod lost its running container or its last exit: got %+v, want %+v", pod.runner, status)
	}
	prior := &memberVersion{annotations: map[string]string{"release": "one"}}
	m.pods[0].patchFrom = prior
	pod = m.readyPod(row)
	if pod.patchFrom != prior || !apiequality.Semantic.DeepEqual(pod.runner, status) {
		t.Error("a capacity observation must keep the pod's pending annotation patch and its last run")
	}
	row.rebuilds++
	pod = m.readyPod(row)
	if pod.rebuilds != row.rebuilds || pod.patchFrom != nil || !apiequality.Semantic.DeepEqual(pod.runner, corev1.ContainerStatus{}) {
		t.Error("a new pod on the same revision must start with its own runner history")
	}
}

func TestRebuiltPodWaitsForItsFirstStart(t *testing.T) {
	const waiting = "member.surgePodCreated: {component: engine, index: 0, containerWaiting: ContainerCreating}"
	views := recreateViews(t, withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone}, []string{waiting}, []string{engineReady}))
	old := requirePodSet(t, views[1], firstEnginePod, 1)
	pending := requirePodSet(t, views[3], old.Name, 2)
	cs := pending.Status.ContainerStatuses[0]
	if pending.UID == old.UID || pending.Status.Phase != corev1.PodPending || cs.State.Waiting == nil || cs.State.Waiting.Reason != "ContainerCreating" {
		t.Fatalf("replacement %s has phase %s and runner state %+v", pending.UID, pending.Status.Phase, cs.State)
	}
	ready := requirePodSet(t, views[4], old.Name, 2)
	cs = ready.Status.ContainerStatuses[0]
	if ready.UID != pending.UID || !cs.Ready || cs.RestartCount != 0 || cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(views[4].Now) {
		t.Errorf("first run on replacement %s has status %+v", ready.UID, cs)
	}
}

// A restart that states the code keeps it on the last termination: a
// shell that receives TERM during startup exits 0 beside reason
// Completed, and a restart that states no code keeps the default.
func TestCanaryRestartedKeepsTheStatedExitCode(t *testing.T) {
	const walk = `scenario: stated-exit-code
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: Completed, exitCode: 0}
`
	_, err := runWalk(t, walk, func(view TickView) {
		pods := view.Pods[v1beta1.EngineComponent]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: expected one pod with one runner", view.Tick)
		}
		last := pods[0].Status.ContainerStatuses[0].LastTerminationState.Terminated
		switch view.Tick {
		case 2:
			if last == nil || last.Reason != "Error" || last.ExitCode != 1 {
				t.Errorf("a restart that states no code should keep the default, got %+v", last)
			}
		case 4:
			if last == nil || last.Reason != "Completed" || last.ExitCode != 0 {
				t.Errorf("a restart that states 0 should keep the clean exit, got %+v", last)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A code outside the range a process returns, or any code beside a
// failed start that never ran, is refused.
func TestCanaryRestartedRefusesAnImpossibleExitCode(t *testing.T) {
	const prefix = `scenario: refused-exit-code
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - `
	for _, tc := range []struct{ name, event, why string }{
		{"code outside range", "pod.canaryRestarted[primary]: {component: engine, index: 0, reason: Completed, exitCode: 300, ready: false}", "outside the 0 to 255"},
		{"code without reason", "pod.canaryRestarted[primary]: {component: engine, index: 0, exitCode: 0, ready: false}", "needs the reason"},
		{"code with failed start", "pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError, exitCode: 0}", "never ran"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, prefix+tc.event+"\n", nil)
			if err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("expected %q, got %v", tc.why, err)
			}
		})
	}
}

func TestCanaryRestartCannotGiveAWaitingRunnerAnotherExit(t *testing.T) {
	for _, detail := range []string{"exitCode: 0", "reason: Completed, exitCode: 0"} {
		ev := "pod.canaryRestarted[primary]: {component: engine, index: 0"
		walk := strings.Replace(runnerRestartsWalk, ev+"}", ev+", "+detail+"}", 1)
		_, err := runWalk(t, walk, nil)
		if err == nil {
			t.Errorf("resume after backoff accepted a second exit with %s", detail)
		}
	}
}

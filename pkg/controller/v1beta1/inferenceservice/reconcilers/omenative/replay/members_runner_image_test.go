package replay

import "testing"

func TestWorkerReportsItsOwnImageAfterALeaderPush(t *testing.T) {
	const walk = `scenario: leader-image-after-a-push
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 1, image: example.com/engine:v1, updateStrategy: {type: RecreatePod}}
timeline:
  - tick: 1
  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v2}}]
  - tick: 3
    events: [{member.recreateStarted: {component: engine, index: 0}}]
  - tick: 4
    events: [{"member.capacityLost[oldRevision]": {component: engine, index: 0, gone: true}}]
  - tick: 5
    events: [{member.surgePodCreated: {component: engine, index: 0}}]
`
	views := recreateViews(t, walk)
	pods := enginePods(views[4])
	for role, image := range map[string]string{"leader": "example.com/engine:v2", "worker": "example.com/engine:v1"} {
		pod := pods["svc-a-engine-0-"+role+"-0"]
		if pod == nil || len(pod.Status.ContainerStatuses) != 1 {
			t.Fatalf("tick 5 has no runner status for %s", role)
		}
		c := pod.Spec.Containers[0]
		if c.Image != image || pod.Status.ContainerStatuses[0].Image != image {
			t.Errorf("%s requests %s and reports %s, want %s for both", role, c.Image, pod.Status.ContainerStatuses[0].Image, image)
		}
	}
}

func TestWaitingRunnerKeepsTheImageOfItsLastAttempt(t *testing.T) {
	const ticks = `  - tick: 1
  - tick: 2
    events: [{pod.image: {component: engine, index: 0, image: example.com/runner:next}}]
  - tick: 3
    events: [{pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff}}]
  - tick: 4
    events: [{pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError}}]
  - tick: 5
    events:
      - pod.image: {component: engine, index: 0, image: example.com/runner:restored}
      - pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 6
    events: [{pod.canaryRestarted: {component: engine, index: 0}}]
`
	views := recreateViews(t, podImageScenario()+ticks)
	const original = "registry.example.com/runtime:v1"
	const next = "example.com/runner:next"
	want := []string{original, original, original, next, next, "example.com/runner:restored"}
	for i, view := range views {
		pod := enginePods(view)[firstEnginePod]
		cs := pod.Status.ContainerStatuses[0]
		if cs.Image != want[i] {
			t.Errorf("tick %d requested %s and reported %s, want status image %s", view.Tick, pod.Spec.Containers[0].Image, cs.Image, want[i])
		}
		if i >= 2 && i <= 4 && (cs.Ready || cs.State.Waiting == nil || cs.State.Waiting.Reason != "CrashLoopBackOff") {
			t.Errorf("tick %d should report a runner waiting in backoff, got %+v", view.Tick, cs)
		}
	}
}

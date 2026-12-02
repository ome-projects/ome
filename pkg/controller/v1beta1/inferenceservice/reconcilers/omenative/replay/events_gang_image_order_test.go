package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestGangImageAndFailedStartSelectTheLeader(t *testing.T) {
	const walk = `scenario: worker-listed-before-leader
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, workers: 1, image: example.com/runner:v1}
  replicas:
    engine:
      pods:
        - {index: 0, runner: worker, ordinal: 0, ready: true}
        - {index: 0, runner: leader, ordinal: 0, ready: true}
timeline:
  - tick: 1
  - tick: 2
    events: [{pod.image: {component: engine, index: 0, image: example.com/runner:v2}}]
  - tick: 3
    events: [{pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError}}]
`
	views := recreateViews(t, walk)
	before, write, wait := enginePods(views[0]), enginePods(views[1]), enginePods(views[2])
	for _, name := range []string{"svc-a-engine-0-leader-0", "svc-a-engine-0-worker-0"} {
		want := "example.com/runner:v1"
		leader := name == "svc-a-engine-0-leader-0"
		if leader {
			want = "example.com/runner:v2"
		}
		spec, status := write[name].Spec.Containers[0], wait[name].Status.ContainerStatuses[0]
		if write[name].UID != before[name].UID || wait[name].UID != write[name].UID || spec.Image != want || status.Image != want {
			t.Errorf("%s requested %s and reported %s, want %s on the original pod", name, spec.Image, status.Image, want)
		}
		if (status.State.Waiting != nil) != leader {
			t.Errorf("%s has state %+v after the failed start", name, status.State)
		}
	}
	if len(views[2].Pods[v1beta1.EngineComponent]) != 2 {
		t.Fatal("the image change must keep both pods")
	}
}

func TestAnImageWriteAndRestartRequireTheGangLeader(t *testing.T) {
	const seed = `scenario: worker-without-a-leader
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, workers: 1, image: example.com/runner:v1}
  replicas:
    engine:
      pods: [{index: 0, runner: worker, ordinal: 0, ready: true}]
timeline:
  - tick: 1
  - tick: 2
    events: [`
	for ev, message := range map[string]string{
		"pod.image: {component: engine, index: 0, image: example.com/runner:v2}":                            "no live pod",
		"pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError}": "no pod on the target",
	} {
		if _, err := runWalk(t, seed+"{"+ev+"}]\n", nil); err == nil || !strings.Contains(err.Error(), message) {
			t.Errorf("the leader event %s returned %v, want %q", ev, err, message)
		}
	}
}

package replay

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Rebuilding one of two gangs gives each pod its own runner on the new revision.
func TestGangPushKeepsTheWorkerOnItsTemplate(t *testing.T) {
	t.Run("rollback to a declared image", checkGangRollbackToDeclaredImage)
	t.Run("unchanged worker expression", checkGangRollbackKeepsWorkerExpression)
	const walk = `scenario: gang-push-keeps-the-worker
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 1, image: registry.example.com/runtime:v1, env: [{name: MODE, value: initial}], restartPolicy: None, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, annotations: {release: next}, env: [{name: TEST_EXIT_AFTER, value: "20"}]}
  - tick: 3
  - tick: 4
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 0}
`
	views := observeGangRecreate(t, walk)
	last := views[len(views)-1]
	pods := enginePods(last)
	before := enginePods(views[0])
	for name, previous := range before {
		next := pods[name]
		rebuilt := previous.Labels[query.LabelInstanceIdx] == "0"
		if next == nil || previous.UID == "" || (previous.UID != next.UID) != rebuilt {
			t.Errorf("pod %s must be replaced only when its gang is rebuilt", name)
		}
	}
	leader, worker := pods["svc-a-engine-0-leader-0"], pods["svc-a-engine-0-worker-0"]
	if leader == nil || worker == nil {
		t.Fatalf("tick 4 rebuilt gang 0 without its leader and worker: %v", podNames(pods))
	}
	if !hasEnv(leader.Spec.Containers[0].Env, "TEST_EXIT_AFTER", "20") {
		t.Errorf("the rebuilt leader lost the pushed exit setting: %v", leader.Spec.Containers[0].Env)
	}
	checkWorkerEnvironment(t, worker.Spec.Containers[0].Env)
	target := last.Replicas[v1beta1.EngineComponent].Status.UpdateRevision
	if target == "" || target == views[0].Replicas[v1beta1.EngineComponent].Status.CurrentRevision {
		t.Fatalf("tick 4 has no new target revision: %q", target)
	}
	for _, pod := range []*corev1.Pod{leader, worker} {
		if pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(target) || pod.Annotations["release"] != "next" {
			t.Errorf("%s must carry revision %s and release=next, got %v and %v", pod.Name, target, pod.Labels, pod.Annotations)
		}
	}
	for _, name := range []string{"svc-a-engine-1-leader-0", "svc-a-engine-1-worker-0"} {
		peer := pods[name]
		if peer == nil || hasEnv(peer.Spec.Containers[0].Env, "TEST_EXIT_AFTER", "20") {
			t.Errorf("the push reached %s in the other gang", name)
		}
	}
	for _, r := range last.Replicas[v1beta1.EngineComponent].Spec.Runners {
		if r.Name == v1beta1.RunnerNameWorker {
			checkWorkerEnvironment(t, r.Template.Spec.Containers[0].Env)
			return
		}
	}
	t.Fatal("the replica has no worker runner")
}

func observeGangRecreate(t *testing.T, walk string) []TickView {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	d, err := newDriver(t.Context(), s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		if tick.Tick == 3 {
			checkFirstGangRecreate(t, d, views[len(views)-1])
		}
	}
	if len(views) != 4 {
		t.Fatalf("walk ran %d ticks, want 4", len(views))
	}
	return views
}

func checkFirstGangRecreate(t *testing.T, d *driver, v TickView) {
	t.Helper()
	ir := v.Replicas[v1beta1.EngineComponent]
	pass, err := d.replicaConsult(t.Context(), ir)
	if err != nil {
		t.Fatal(err)
	}
	var opened []int32
	for _, row := range pass.rows {
		if op := row.Operation; op != nil {
			opened = append(opened, row.Index)
			if op.Type != v1beta1.InstanceOperationUpdate || op.Step != types.UpdateStepDrain || op.TargetRevision != ir.Status.UpdateRevision {
				t.Errorf("the replica opened another operation on gang %d: %+v", row.Index, op)
			}
		}
	}
	if !slices.Equal(opened, []int32{0}) {
		t.Errorf("the replica selected gangs %v to rebuild, want only gang 0", opened)
	}
}

func checkWorkerEnvironment(t *testing.T, env []corev1.EnvVar) {
	t.Helper()
	if !hasEnv(env, "MODE", "initial") || slices.ContainsFunc(env, func(v corev1.EnvVar) bool { return v.Name == "TEST_EXIT_AFTER" }) {
		t.Errorf("worker must keep MODE=initial through the leader edit, got %v", env)
	}
}

// The failed attempt belongs to the original engine leader while its worker serves.
func TestFailedStartReportsTheImageThatFailed(t *testing.T) {
	const walk = `scenario: failed-start-reports-its-image
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, workers: 1, image: registry.example.com/runtime:v1, restartPolicy: None, updateStrategy: {type: InPlaceIfPossible, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
      decoder: {replicas: 2, workers: 1, image: registry.example.com/runtime:v1, restartPolicy: None, updateStrategy: {type: InPlaceIfPossible, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
      router: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}}
    groups: [{components: [engine, decoder], rollingUpdate: {}}]
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.image: {component: engine, index: 1, image: registry.example.com/metrics:v1}
      - pod.canaryRestarted: {component: engine, index: 1, waiting: CrashLoopBackOff, reason: StartError, exitMessage: 'exec: "sh": executable file not found in $PATH'}
`
	var views []TickView
	trace, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	if err != nil {
		t.Fatalf("walk: %v\n%s", err, trace)
	}
	if len(views) != 2 {
		t.Fatalf("walk ran %d ticks, want 2\n%s", len(views), trace)
	}
	pods := enginePods(views[1])
	leader := pods["svc-a-engine-1-leader-0"]
	if leader == nil {
		t.Fatalf("tick 2 lost the broken leader: %v\n%s", podNames(pods), trace)
	}
	if got := leader.Spec.Containers[0].Image; got != "registry.example.com/metrics:v1" {
		t.Fatalf("the pod runs %q, want the patched image\n%s", got, trace)
	}
	cs := leader.Status.ContainerStatuses[0]
	if cs.State.Waiting == nil || cs.State.Waiting.Reason != "CrashLoopBackOff" || cs.Ready || isReady(leader) ||
		leader.Status.Phase != corev1.PodRunning {
		t.Errorf("the failed leader must wait in backoff with readiness false: %+v", leader.Status)
	}
	if cs.Image != "registry.example.com/metrics:v1" {
		t.Errorf("the failed start reports %q, want the image that failed", cs.Image)
	}
	last := cs.LastTerminationState.Terminated
	if last == nil || last.Reason != "StartError" || last.ExitCode != 128 {
		t.Errorf("the failed start records %+v, want StartError with code 128", last)
	}
	if leader.UID == "" || leader.UID != enginePods(views[0])[leader.Name].UID {
		t.Errorf("the break replaced the pod: UID %q", leader.UID)
	}
	worker := pods["svc-a-engine-1-worker-0"]
	if worker == nil || worker.Spec.Containers[0].Image != "registry.example.com/runtime:v1" ||
		worker.Status.ContainerStatuses[0].Image != "registry.example.com/runtime:v1" {
		t.Errorf("the break reached the worker beside the broken leader")
	}
}

func hasEnv(env []corev1.EnvVar, name, value string) bool {
	return slices.Contains(env, corev1.EnvVar{Name: name, Value: value})
}

func checkGangRollbackToDeclaredImage(t *testing.T) {
	t.Helper()
	const walk = `scenario: rollback-to-a-declared-gang-image
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 1, image: example.com/engine:v2}
  replicas:
    engine: {current: example.com/engine:v1, target: example.com/engine:v2}
timeline:
  - tick: 1
  - tick: 2
    events: [{member.rollback: {component: engine}}]
  - tick: 3
`
	views := recreateViews(t, walk)
	restored := views[2].Replicas[v1beta1.EngineComponent]
	original := views[0].Replicas[v1beta1.EngineComponent].Status.CurrentRevision
	if restored.Status.UpdateRevision != original || len(restored.Spec.Runners) != 2 {
		t.Fatalf("rollback published %s with %d runners, want %s with two runners",
			restored.Status.UpdateRevision, len(restored.Spec.Runners), original)
	}
	for _, runner := range restored.Spec.Runners {
		if image := runner.Template.Spec.Containers[0].Image; image != "example.com/engine:v1" {
			t.Errorf("after rollback the %s requests %s, want example.com/engine:v1", runner.Name, image)
		}
	}
}

func checkGangRollbackKeepsWorkerExpression(t *testing.T) {
	t.Helper()
	const image = "example.com/{{.Name}}:v1"
	const walk = `scenario: worker-image-expression
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 1, image: '` + image + `'}
timeline:
  - tick: 1
  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v2}}]
  - tick: 3
  - tick: 4
    events: [{member.rollback: {component: engine}}]
`
	view := recreateViews(t, walk)[3]
	worker := view.Service.Spec.Engine.Worker.Runner
	if worker == nil || worker.Image != image {
		t.Fatalf("the rollback changed the worker's service image expression: %+v", worker)
	}
}

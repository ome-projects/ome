package replay

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Kubelet and endpoint reports describe separate stages of draining a pod.

func TestRecreateReportsTheKubeletAndEndpointsOnTheirOwnPasses(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "member.recreateStarted: {component: engine, index: 0}",
		"member.recreateStarted: {component: engine, index: 0, kubeletDelay: 10s, endpointDelay: 5s}", 1)
	walk = strings.Replace(walk, "      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}", "", 1)
	walk += `  - tick: 7
    events: [{clock.advance: 5s}]
  - tick: 8
    events: [{clock.advance: 5s}]
  - tick: 9
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
`
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 5 {
			return
		}
		checkDelayedDrain(t, ctx, d, tick)
	})
}

func checkDelayedDrain(t *testing.T, ctx context.Context, d *driver, tick int) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}, pod); err != nil {
		t.Fatal(err)
	}
	if !podreadiness.IsContainersReady(pod) || podreadiness.IsServing(pod) || podreadiness.IsPodReady(pod) != (tick < 7) {
		t.Errorf("tick %d: old pod conditions %+v", tick, pod.Status.Conditions)
	}
	ir, err := d.replica(ctx, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	available := int32(2)
	if tick >= 8 {
		available = 1
	}
	if ir.Status.ReadyReplicas != 2 || ir.Status.AvailableReplicas != available || ir.Status.ServingReplicas != 1 {
		t.Errorf("tick %d: counts %d/%d/%d, want 2/%d/1", tick, ir.Status.ReadyReplicas, ir.Status.AvailableReplicas, ir.Status.ServingReplicas, available)
	}
	if tick == 9 {
		checkDeletingEndpoint(t, d, firstEnginePod, ptr.To(false))
		return
	}
	if listed := routedPodReady(t, ctx, d, firstEnginePod); listed != (tick < 8) {
		t.Errorf("tick %d: old pod listed=%t", tick, listed)
	}
}

func routedPodReady(t *testing.T, ctx context.Context, d *driver, name string) bool {
	t.Helper()
	var slices discoveryv1.EndpointSliceList
	if err := d.cluster.cli.List(ctx, &slices); err != nil {
		t.Fatal(err)
	}
	for _, slice := range slices.Items {
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.Name == name && ptr.Deref(ep.Conditions.Ready, false) {
				return true
			}
		}
	}
	return false
}

func TestDrainedPodHasANonservingTerminatingEndpoint(t *testing.T) {
	visitDrainTicks(t, pairedRebuildWalk, func(_ context.Context, d *driver, tick int) {
		if tick == 6 {
			checkDeletingEndpoint(t, d, firstEnginePod, ptr.To(false))
		}
	})
}

func TestRecreateKeepsTheTimeAtWhichAnUnreadyPodLostReadiness(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}",
		"engine: {nodeName: node-a, pods: [{index: 0, ready: false, serving: true}, {index: 1, ready: true}]}", 1)
	views := recreateViews(t, walk)
	pod := requirePodSet(t, views[4], firstEnginePod, 1)
	checkRunnerReadiness(t, pod, false, metav1.NewTime(views[0].Now))
}

func TestDrainAvailabilityDoesNotDependOnTheRoutedService(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}",
		"engine: {nodeName: node-a, pods: [{index: 0, ready: true, listedAfter: 1m}, {index: 1, ready: true}]}", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 4 && tick != 5 {
			return
		}
		if routedPodReady(t, ctx, d, firstEnginePod) {
			t.Errorf("tick %d: the delayed entry appeared", tick)
		}
		ir, err := d.replica(ctx, v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		if ir.Status.AvailableReplicas != 2 {
			t.Errorf("tick %d: the headless Service has 2 available pods, got %d", tick, ir.Status.AvailableReplicas)
		}
	})
}

// A gang rebuild waits for the replica to receive the updated template.

func TestGangPushWaitsForTheProjectedTemplate(t *testing.T) {
	t.Run("delayed rebuild at the same index", checkDelayedRebuildAtItsIndex)
	t.Run("another push before the replica runs", checkDelayedGangAfterAnotherPush)
	seed := strings.Replace(gangWalk, "workers: 3,", "workers: 3, env: [{name: SERVICE, value: '{{.Namespace}}'}],", 1)
	push := seed + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/engine:v2, env: [{name: SERVICE, value: '{{.Name}}'}]}
`
	views := recreateViews(t, push+"  - tick: 3\n")
	before, edit, after := views[0].Replicas[v1beta1.EngineComponent], views[1].Replicas[v1beta1.EngineComponent], views[2].Replicas[v1beta1.EngineComponent]
	if projectedImage(edit) != "example.com/engine:v2" || edit.Status.ObservedGeneration >= edit.Generation {
		t.Errorf("tick 2 must project the new image while the replica still reports the preceding generation")
	}
	if edit.Status.UpdateRevision != before.Status.UpdateRevision || len(views[1].Revisions) != len(views[0].Revisions) {
		t.Errorf("tick 2 published %s with %d revisions before the replica read its new spec", edit.Status.UpdateRevision, len(views[1].Revisions))
	}
	if after.Status.UpdateRevision == before.Status.UpdateRevision || after.Status.ObservedGeneration != after.Generation ||
		len(views[2].Revisions) != len(views[0].Revisions)+1 {
		t.Errorf("tick 3 did not publish the projected template: %+v", after.Status)
	}
	const start = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	checkGangStartOnDeferredPass(t, push, start)
	if _, err := runWalk(t, push+start, nil); err == nil || !strings.Contains(err.Error(), "target") {
		t.Errorf("starting before the replica receives the new template returned %v", err)
	}
	const rollback = `  - tick: 4
    events: [{member.rollback: {component: engine}}]
  - tick: 5
`
	withStart := recreateViews(t, push+"  - tick: 3\n    events:\n"+start+rollback)
	if pod := enginePods(withStart[2])["svc-a-engine-2-leader-0"]; pod == nil || pod.Spec.Containers[0].Image != "example.com/engine:v2" {
		t.Fatal("the new leader must start after the replica receives the requested image")
	}
	checkGangRunnerMetadata(t, withStart[2])
	restored := withStart[4]
	runner := restored.Service.Spec.Engine.Leader.Runner
	if runner == nil || !hasEnv(runner.Env, "SERVICE", "{{.Namespace}}") {
		t.Fatal("the rollback must restore the service's original environment expression")
	}
	if restored.Replicas[v1beta1.EngineComponent].Status.UpdateRevision != before.Status.CurrentRevision {
		t.Fatal("the restored runner must reuse the original gang revision")
	}
}

func checkGangStartOnDeferredPass(t *testing.T, push, start string) {
	t.Helper()
	const pass = "  - tick: 3\n    events:\n"
	const deferEngine = "      - ir.stale: {component: engine, lag: status}\n"
	for _, events := range []string{deferEngine + start, start + deferEngine} {
		var last TickView
		_, err := runWalk(t, push+pass+events, func(v TickView) { last = v })
		if err == nil || !strings.Contains(err.Error(), "target") {
			t.Errorf("the delayed pass must refuse the new gang, got %d engine pods and error %v", len(enginePods(last)), err)
		}
	}
	views := recreateViews(t, push+pass+deferEngine+"  - tick: 4\n    events:\n"+start)
	if len(enginePods(views[2])) != 8 || len(enginePods(views[3])) != 12 {
		t.Errorf("the replacement must add four pods on the first engine pass after the delay")
	}
}

func checkGangRunnerMetadata(t *testing.T, view TickView) {
	t.Helper()
	ir := view.Replicas[v1beta1.EngineComponent]
	for _, r := range ir.Spec.Runners {
		want := view.Service.Name
		if r.Name == v1beta1.RunnerNameWorker {
			want = view.Service.Namespace
		}
		if !hasEnv(r.Template.Spec.Containers[0].Env, "SERVICE", want) {
			t.Errorf("%s template must contain SERVICE=%s", r.Name, want)
		}
	}
	pods := view.Pods[v1beta1.EngineComponent]
	if len(pods) != 12 {
		t.Fatalf("tick 3 has %d engine pods, want 3 gangs of 4", len(pods))
	}
	for _, pod := range pods {
		want := view.Service.Namespace
		if pod.Name == "svc-a-engine-2-leader-0" {
			want = view.Service.Name
		}
		if !hasEnv(pod.Spec.Containers[0].Env, "SERVICE", want) {
			t.Errorf("pod %s must contain SERVICE=%s", pod.Name, want)
		}
	}
}

func checkDelayedGangAfterAnotherPush(t *testing.T) {
	t.Helper()
	const pushes = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v2}}]
  - tick: 3
  - tick: 4
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v3}}]
  - tick: 5
    events:
`
	const start = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	const delay = "      - ir.stale: {component: engine, lag: status}\n"
	for _, events := range []string{start + delay, delay + start} {
		checkGangRefusal(t, gangWalk+pushes+events, "target")
	}
	views := recreateViews(t, gangWalk+pushes+delay+"  - tick: 6\n    events:\n"+start)
	pods := enginePods(views[5])
	leader := pods["svc-a-engine-2-leader-0"]
	if len(enginePods(views[4])) != 8 || len(pods) != 12 || leader == nil || leader.Spec.Containers[0].Image != "example.com/engine:v3" {
		t.Fatal("after the delayed pass, four more pods must start with a version 3 leader")
	}
}

func checkDelayedRebuildAtItsIndex(t *testing.T) {
	t.Run("before the old pods drain", checkDelayedGangDrain)
	const pushes = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/leader:v2}}]
  - tick: 3
  - tick: 4
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - spec.revision[new]: {component: engine, image: example.com/leader:v3}
  - tick: 5
    events:
`
	const delay = "      - ir.stale: {component: engine, lag: status}\n"
	const create = "      - member.surgePodCreated: {component: engine, index: 0}\n"
	seed := strings.Replace(runtimeGang, "restartPolicy: None}", "restartPolicy: None, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}", 1)
	for _, events := range []string{delay + create, create + delay} {
		var last TickView
		_, err := runWalk(t, seed+pushes+events, func(v TickView) { last = v })
		if err == nil {
			pod := enginePods(last)["svc-a-engine-0-leader-0"]
			if pod == nil {
				t.Fatal("the delayed pass accepted the start")
			}
			t.Errorf("tick %d created %s on %s during a delayed replica pass", last.Tick, pod.Name, pod.Spec.Containers[0].Image)
			continue
		}
		if !strings.Contains(err.Error(), "must run") {
			t.Fatal(err)
		}
	}
	views := recreateViews(t, seed+pushes+delay+"  - tick: 6\n    events:\n"+create)
	delayed, resumed := enginePods(views[4]), enginePods(views[5])
	leader := resumed["svc-a-engine-0-leader-0"]
	if len(delayed) != 2 || len(resumed) != 4 || leader == nil || leader.Spec.Containers[0].Image != "example.com/leader:v3" {
		t.Fatal("the replica must rebuild the missing pair on version 3 when it resumes")
	}
}

func checkDelayedGangDrain(t *testing.T) {
	const steps = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/leader:v2}}]
  - tick: 3
  - tick: 4
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - ir.stale: {component: engine, lag: status}
`
	seed := strings.Replace(runtimeGang, "restartPolicy: None}", "restartPolicy: None, updateStrategy: {type: RecreatePod}}", 1)
	_, err := runWalk(t, seed+steps, nil)
	if err == nil || !strings.Contains(err.Error(), "must run") {
		t.Errorf("the delayed replica must wait to drain the old gang, got %v", err)
	}
}

// The readiness deadline waits for the replica to resume and the pod to be placed.

func TestUpdateDeadlineWaitsForTheReplicaToResume(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events: [spec.pause]
  - tick: 8
    events: [{clock.advance: 31m}]
  - tick: 9
    events: [spec.unpause]
  - tick: 10
    events: [{clock.advance: 5s}]
`
	views := recreateViews(t, walk)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		opened := recreateRows(t, views[5].Replicas[c])[0].Operation
		for _, v := range views[7:9] {
			op := recreateRows(t, v.Replicas[c])[0].Operation
			if op == nil || !op.StartedAt.Equal(&opened.StartedAt) || !op.Deadline.IsZero() {
				t.Errorf("tick %d: %s should have an open update with its clock stopped, got %+v", v.Tick, c, op)
			}
		}
		op := recreateRows(t, views[9].Replicas[c])[0].Operation
		if op == nil || !op.StartedAt.Equal(&opened.StartedAt) || !op.Deadline.Time.Equal(views[9].Now.Add(30*time.Minute)) {
			t.Errorf("tick 10: %s should have a full window after resuming, got %+v", c, op)
		}
	}
}

func TestSurgeDeadlineWaitsForPlacement(t *testing.T) {
	first := "member.surgePodCreated: {component: decoder, index: 0}"
	walk := strings.Replace(pairedRebuildWalk, first, "member.surgePodCreated: {component: decoder, index: 0, waiting: Unschedulable}", 1)
	walk += `  - tick: 7
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views[3:] {
		op := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0].Operation
		if op == nil {
			t.Fatalf("tick %d has no update", v.Tick)
		}
		if !op.StartedAt.Time.Equal(views[3].Now) || (v.Tick < 7 && !op.Deadline.IsZero()) ||
			(v.Tick == 7 && !op.Deadline.Time.Equal(v.Now.Add(30*time.Minute))) {
			t.Errorf("tick %d has start %s, wait %q, deadline %s", v.Tick, op.StartedAt, op.Waiting, op.Deadline)
		}
	}
}

// Changing the leader image preserves the worker template and its environment.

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

// A replacement reports its probe before the pod becomes Ready.

func TestReplacementProbePrecedesPodReady(t *testing.T) {
	const name = "svc-a-decoder-0-default-1"
	var first *corev1.Pod
	var started time.Time
	visitDrainTicks(t, pairingProbeWalk, func(ctx context.Context, d *driver, tick int) {
		if tick < 4 {
			return
		}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first, started = pod, d.clock.Now()
		}
		if first.UID == "" || pod.UID != first.UID || pod.Labels[query.LabelPairingProtocol] != "pair-v2" || pod.Spec.NodeName == "" {
			t.Fatalf("tick %d replacement is %s on node %s with labels %v", tick, pod.UID, pod.Spec.NodeName, pod.Labels)
		}
		ready := tick >= 8
		checkProbeConditions(t, pod, tick, tick >= 7, ready, ready)
		if listed := probePodRouted(t, ctx, d, pod); listed != ready {
			t.Errorf("tick %d replacement listed=%t, want %t", tick, listed, ready)
		}
		promotable, _ := query.PodSetPromotable([]*corev1.Pod{pod}, 0, d.clock.Now())
		if promotable != ready {
			t.Errorf("tick %d replacement promotable=%t, want %t", tick, promotable, ready)
		}
		if tick >= 8 {
			checkProbeTime(t, pod, corev1.ContainersReady, started.Add(15*time.Second))
			checkProbeTime(t, pod, corev1.PodReady, started.Add(20*time.Second))
		}
		ir, err := d.replica(ctx, v1beta1.DecoderComponent)
		if err != nil {
			t.Fatal(err)
		}
		row := recreateRows(t, ir)[0]
		want := int32(1)
		if ready {
			want++
		}
		if row.Operation == nil || row.PodCount != 2 || row.ServingPodCount != want || row.AvailablePodCount != want {
			t.Errorf("tick %d decoder has %d pods, %d serving, %d available and operation %+v", tick, row.PodCount, row.ServingPodCount, row.AvailablePodCount, row.Operation)
		}
	})
}

// Both sides of a paired rebuild need permission to start.

func TestPairedRebuildStartsHavePermission(t *testing.T) {
	for _, tc := range []struct{ name, walk, want string }{
		{"three surge slots", pairedRebuildWalk, ""},
		{"one surge slot", strings.Replace(pairedRebuildWalk, "maxSurge: 3", "maxSurge: 1", 1), "budget"},
		{"operator pause", strings.Replace(pairedRebuildWalk, "  - tick: 3", "      - spec.pause\n  - tick: 3", 1), "paused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := pairedStartPermission(t, tc.walk)
			if tc.want == "" && err != nil {
				t.Fatal(err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("expected the %s to stop a start, got %v", tc.want, err)
			}
		})
	}
}

// Replica and endpoint reports give each stage of a rebuild its own time.

func TestRecreateStopsServingBeforePodDeletion(t *testing.T) {
	views := recreateViews(t, pairedRebuildWalk)
	before, draining := views[3], views[4]
	old := requirePodSet(t, before, firstEnginePod, 1)
	pod := requirePodSet(t, draining, old.Name, 1)
	row := engineRow(t, draining, 0)
	if pod.UID != old.UID || pod.DeletionTimestamp != nil || !podreadiness.IsContainersReady(pod) ||
		!pod.Status.ContainerStatuses[0].Ready || podreadiness.IsPodReady(pod) || podreadiness.IsServing(pod) {
		t.Errorf("old pod before deletion: same UID=%t, deleting=%t, ContainersReady=%t, PodReady=%t, serving=%t",
			pod.UID == old.UID, pod.DeletionTimestamp != nil, podreadiness.IsContainersReady(pod), podreadiness.IsPodReady(pod), podreadiness.IsServing(pod))
	}
	status := draining.Replicas[v1beta1.EngineComponent].Status
	if status.ReadyReplicas != 2 || status.AvailableReplicas != 2 || status.ServingReplicas != 1 {
		t.Errorf("drain published %d Ready, %d available, %d serving, want 2, 2, 1",
			status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
	}
	deadline := metav1.NewTime(draining.Now.Add(30 * time.Minute))
	if row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || !row.Operation.Deadline.Equal(&deadline) ||
		row.PodCount != 1 || row.AvailablePodCount != 1 || row.ServingPodCount != 0 {
		t.Errorf("draining row has %d pods, %d available, %d serving and operation %+v", row.PodCount, row.AvailablePodCount, row.ServingPodCount, row.Operation)
	}
}

func TestSurgePublishesItsOpeningDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, walk string
		timeout    time.Duration
	}{
		{"operator setting", pairedRebuildWalk, 30 * time.Minute},
		{"component setting", strings.Replace(pairedRebuildWalk, "decoder: {replicas: 6", "decoder: {instanceReadyTimeout: 47s, replicas: 6", 1), 47 * time.Second},
		{"without a readiness window", strings.Replace(pairedRebuildWalk, ", instanceReadyTimeout: 30m", "", 1), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSurgeDeadlines(t, recreateViews(t, tc.walk), tc.timeout)
		})
	}
}

func TestRecreateLosesAvailabilityAfterTheServingGateCloses(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}", "", 1)
	views := recreateViews(t, walk)
	pod := requirePodSet(t, views[5], firstEnginePod, 1)
	status := views[5].Replicas[v1beta1.EngineComponent].Status
	if pod.DeletionTimestamp != nil || !podreadiness.IsContainersReady(pod) || podreadiness.IsPodReady(pod) ||
		status.ReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 {
		t.Errorf("the same pod is still draining: deleting=%t, counts %d Ready, %d available, %d serving",
			pod.DeletionTimestamp != nil, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
	}
}

func TestSurgeKeepsTheOpeningTimeAcrossTwoObservationsInOneTick(t *testing.T) {
	const surge = "      - member.surgePodCreated: {component: decoder, index: 0}"
	walk := strings.Replace(pairedRebuildWalk, surge, surge+"\n      - clock.advance: 3s\n"+surge, 1)
	views := recreateViews(t, walk)
	start := views[3].Now.Add(-3 * time.Second)
	deadline := metav1.NewTime(start.Add(30 * time.Minute))
	for _, v := range views[3:] {
		row := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0]
		if row.Operation == nil || !row.Operation.StartedAt.Time.Equal(start) || !row.Operation.Deadline.Equal(&deadline) {
			t.Errorf("tick %d should keep the first surge's start and deadline, got %+v", v.Tick, row.Operation)
		}
	}
}

func TestAReplicaCanReportAnOlderGenerationDuringAnAnnotationEdit(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
    events: [{ir.stale: {component: engine, lag: generation}}]
  - tick: 4
`
	views := recreateViews(t, walk)
	replica := views[2].Replicas[v1beta1.EngineComponent]
	if replica.Status.ObservedGeneration != replica.Generation-1 || replica.Status.ObservedTemplateHash != "" {
		t.Fatalf("tick 3 reports generation %d and template hash %q, want generation %d and an empty hash", replica.Status.ObservedGeneration, replica.Status.ObservedTemplateHash, replica.Generation-1)
	}
	next := views[3].Replicas[v1beta1.EngineComponent]
	if next.Status.ObservedGeneration != next.Generation {
		t.Fatalf("tick 4 reports generation %d, want %d", next.Status.ObservedGeneration, next.Generation)
	}
}

func TestDelayedEndpointRecordsTheReadyChange(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: decoder, index: 0, listedAfter: 25s}
  - tick: 8
    events:
      - clock.advance: 25s
`
	views := recreateViews(t, walk)
	ready := views[6].Now.UTC().Format(time.RFC3339Nano)
	for i, want := range []int{0, 1} {
		v := views[6+i]
		observed := false
		for _, slice := range v.EndpointSlices {
			if slice.Annotations[corev1.EndpointsLastChangeTriggerTime] != ready {
				continue
			}
			observed = true
			if n := len(slice.Endpoints); n != want {
				t.Errorf("tick %d Service %s lists %d endpoints, want %d", v.Tick, slice.Labels[discoveryv1.LabelServiceName], n, want)
			}
		}
		if !observed {
			t.Errorf("tick %d has no endpoint slice that records the decoder's Ready at %s", v.Tick, ready)
		}
	}
}

// Each runner reports the image of its own most recent attempt.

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

// An open surge keeps its start time and deadline while its pod is missing.

func TestSurgeKeepsTheDeadlineWhileItsPodIsMissing(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events:
      - clock.advance: 5s
      - member.capacityLost[newRevision]: {component: decoder, index: 0, gone: true}
  - tick: 8
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views[6:] {
		row := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0]
		expectedPods := int32(1)
		if v.Tick == 8 {
			expectedPods++
		}
		if row.PodCount != expectedPods || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
			t.Errorf("tick %d has %d pods and operation %+v", v.Tick, row.PodCount, row.Operation)
			continue
		}
		if !row.Operation.StartedAt.Time.Equal(views[3].Now) || !row.Operation.Deadline.Time.Equal(views[3].Now.Add(30*time.Minute)) {
			t.Errorf("tick %d has start %s and deadline %s, want the times from tick 4", v.Tick, row.Operation.StartedAt, row.Operation.Deadline)
		}
	}
}

func TestInitialSurgeCanCarryAnOlderDeadline(t *testing.T) {
	walk := `scenario: surge-before-first-observation
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runner:v2, updateStrategy: {type: SurgeThenDrain}}
  config: {instanceReadyTimeout: 47s}
  replicas:
    engine:
      current: example.com/runner:v1
      target: example.com/runner:v2
      rows: [{index: 0, phase: Updating, runningRevision: example.com/runner:v1, targetRevision: example.com/runner:v2, surgeStartedAt: -25s}]
      pods: [{index: 0, revision: example.com/runner:v1, ready: true}]
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: engine, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views {
		row := engineRow(t, v, 0)
		if row.Operation == nil || !row.Operation.StartedAt.Time.Equal(views[0].Now.Add(-25*time.Second)) ||
			!row.Operation.Deadline.Time.Equal(views[0].Now.Add(22*time.Second)) {
			t.Errorf("tick %d should keep 22 seconds from the initial observation, got %+v", v.Tick, row.Operation)
		}
	}
}

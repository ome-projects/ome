package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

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

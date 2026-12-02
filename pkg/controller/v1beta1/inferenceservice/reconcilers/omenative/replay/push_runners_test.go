package replay

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestPushChangesOnlyTheGangLeader(t *testing.T) {
	t.Run("successive leader edits", checkWorkerAcrossLeaderWrites)
	t.Run("rollback after a runtime edit", checkRollbackOfPushedGang)
	walk := strings.Replace(pushWalk, "engine: {replicas: 2}", "engine: {replicas: 2, workers: 1}", 1)
	walk += `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/leader:v2, annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}}
  - tick: 3
  - tick: 4
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v3}
  - tick: 5
  - tick: 6
    events:
      - ir.converged: {component: engine}
`
	_, err := runWalk(t, walk, func(v TickView) {
		if v.Tick < 2 {
			return
		}
		if v.Tick == 6 {
			checkPushedGangImages(t, v)
		}
		service := v.Service.Spec.Engine
		if service.Leader.Runner == nil || service.Leader.Runner.Image != "registry.example.com/leader:v2" ||
			service.Worker.Runner != nil || len(service.Worker.Containers) != 0 {
			t.Fatalf("tick %d: the service must override just its leader", v.Tick)
		}
		worker := "registry.example.com/runtime:v1"
		if v.Tick >= 4 {
			worker = "registry.example.com/runtime:v3"
		}
		for _, runner := range v.Replicas[v1beta1.EngineComponent].Spec.Runners {
			want := "registry.example.com/leader:v2"
			if runner.Name == v1beta1.RunnerNameWorker {
				want = worker
			}
			if got := runner.Template.Spec.Containers[0].Image; got != want {
				t.Errorf("tick %d: %s projected %q, want %q", v.Tick, runner.Name, got, want)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkPushedGangImages(t *testing.T, v TickView) {
	t.Helper()
	pods := v.Pods[v1beta1.EngineComponent]
	if len(pods) != 4 {
		t.Fatalf("the two engine gangs have %d pods, want 4", len(pods))
	}
	for _, pod := range pods {
		want := pod.Spec.Containers[0].Image
		status := pod.Status.ContainerStatuses[0]
		if status.State.Running == nil || status.Image != want {
			t.Errorf("pod %s reports image %q, want its running image %q", pod.Name, status.Image, want)
		}
	}
}

func TestInheritedImageKeepsTheRunnerEnvironment(t *testing.T) {
	views := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, env: [{name: EXAMPLE, value: one}], annotations: {engine: {example.com/rev: v2}}}
  - tick: 3
    events:
      - spec.revision[new]: {component: engine, image: null, annotations: {example.com/rev: v3}}
  - tick: 4
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 5
`)
	for _, v := range views[1:] {
		r := v.Service.Spec.Engine.Runner
		want := corev1.EnvVar{Name: "EXAMPLE", Value: "one"}
		if r == nil || r.Image != "" || len(r.Env) != 1 || r.Env[0] != want {
			t.Fatalf("tick %d: service runner must keep EXAMPLE and inherit its image, got %+v", v.Tick, r)
		}
		container := v.Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template.Spec.Containers[0]
		if len(container.Env) != 1 || container.Env[0] != want {
			t.Errorf("tick %d: projected environment %v", v.Tick, container.Env)
		}
		if v.Tick >= 4 && container.Image != "registry.example.com/runtime:v2" {
			t.Errorf("tick %d: projected image %q", v.Tick, container.Image)
		}
	}
}

func TestPushCanChangeWhoSetsAnUnchangedImage(t *testing.T) {
	views := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/runtime:v1, annotations: {engine: {}}}
  - tick: 3
    events:
      - spec.revisionWithAnnotations: {component: engine, image: null, annotations: {engine: {}}}
  - tick: 4
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 5
`)
	before, edit, clear := views[0], views[1], views[2]
	if edit.Service.Generation != before.Service.Generation+1 || clear.Service.Generation != edit.Service.Generation+1 {
		t.Fatalf("setting and clearing an explicit image must each change the service generation")
	}
	engine := v1beta1.EngineComponent
	for _, v := range views[1:3] {
		if v.Replicas[engine].Status.UpdateRevision != before.Replicas[engine].Status.UpdateRevision {
			t.Fatalf("tick %d: the pods already run the requested image", v.Tick)
		}
	}
	if got := views[4].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image; got != "registry.example.com/runtime:v2" {
		t.Fatalf("after the clear, the engine must render the runtime edit, got %q", got)
	}
}

func checkWorkerAcrossLeaderWrites(t *testing.T) {
	const first = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/leader:v2, env: [{name: MODE, value: leader}]}
  - tick: 3
  - tick: 4
    events:
`
	const follow = `  - tick: 5
  - tick: 6
    events:
      - replica.targetBumped[runtime]: {component: engine, image: example.com/runtime:v4}
`
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, env: [{name: MODE, value: initial}],", 1)
	for _, tc := range []struct{ name, second string }{
		{"clear", "spec.revision[new]: {component: engine, image: null}"},
		{"runner and annotations", "spec.revisionWithAnnotations: {component: engine, image: example.com/leader:v3, annotations: {engine: {release: next}}}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := recreateViews(t, seed+first+"      - "+tc.second+"\n"+follow)
			for _, v := range views[2:] {
				want := "example.com/runtime:v1"
				if v.Tick == 6 {
					want = "example.com/runtime:v4"
				}
				checkWorkerAfterLeaderEdit(t, v, want)
			}
		})
	}
}

func checkWorkerAfterLeaderEdit(t *testing.T, v TickView, image string) {
	t.Helper()
	for _, r := range v.Replicas[v1beta1.EngineComponent].Spec.Runners {
		if r.Name == v1beta1.RunnerNameWorker {
			c := r.Template.Spec.Containers[0]
			if c.Image != image || !hasEnv(c.Env, "MODE", "initial") || len(c.Env) != 1 {
				t.Errorf("tick %d worker has %s and %v, want %s and MODE=initial", v.Tick, c.Image, c.Env, image)
			}
			return
		}
	}
	t.Fatalf("tick %d projected no worker", v.Tick)
}

func checkRollbackOfPushedGang(t *testing.T) {
	const steps = `  - tick: 2
    events:
      - spec.revisionWithAnnotations: {component: engine, image: example.com/leader:v2, annotations: {engine: {release: next}}}
  - tick: 3
  - tick: 4
    events: [{ir.converged: {component: engine}}]
  - tick: 5
    events: [{"replica.targetBumped[runtime]": {component: engine, image: example.com/runtime:v3}}]
  - tick: 6
    events: [{member.rollback: {component: engine}}]
  - tick: 7
`
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, env: [{name: MODE, value: initial}],", 1)
	views := recreateViews(t, seed+steps)
	before := views[3].Replicas[v1beta1.EngineComponent]
	after := views[6].Replicas[v1beta1.EngineComponent]
	checkWorkerAfterLeaderEdit(t, views[6], "example.com/runtime:v1")
	if after.Status.UpdateRevision != before.Status.CurrentRevision {
		t.Errorf("rollback published %s, want the earlier revision %s", after.Status.UpdateRevision, before.Status.CurrentRevision)
	}
}

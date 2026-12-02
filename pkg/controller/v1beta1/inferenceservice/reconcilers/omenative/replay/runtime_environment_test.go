package replay

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func runtimeEnvironmentWalk(t *testing.T, text string, observe func(TickView)) string {
	t.Helper()
	s, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := Run(context.Background(), s, Options{Observer: observe})
	if err != nil {
		t.Fatal(err)
	}
	return trace
}

func TestRuntimeEnvironmentIncludesServiceOverrides(t *testing.T) {
	text := strings.Replace(runtimeWalk, "engine: {replicas: 2}", "engine: {replicas: 2, workers: 1, env: [{name: LOCAL, value: own}]}", 1)
	text = strings.Replace(text, "image: registry.example.com/runtime:v2}", "image: registry.example.com/runtime:v1, env: [{name: LOCAL, value: base}, {name: SHARED, value: changed}]}", 1)
	trace := runtimeEnvironmentWalk(t, text, func(v TickView) {
		if v.Tick != 2 {
			return
		}
		runners := v.Replicas[v1beta1.EngineComponent].Spec.Runners
		if len(runners) != 2 {
			t.Fatalf("got %d runners, want a leader and a worker", len(runners))
		}
		for _, r := range runners {
			env := r.Template.Spec.Containers[0].Env
			if !slices.Contains(env, corev1.EnvVar{Name: "LOCAL", Value: "own"}) || !slices.Contains(env, corev1.EnvVar{Name: "SHARED", Value: "changed"}) {
				t.Errorf("%s environment = %v", r.Name, env)
			}
		}
	})
	wantLines(t, trace, "pieces=all templates=[decoder engine]", "tick=3 publish component=engine")
}

func TestRuntimeEnvironmentFollowsALeaderPush(t *testing.T) {
	text := strings.Replace(runtimeWalk, "engine: {replicas: 2}", "engine: {replicas: 2, workers: 1}", 1)
	edit := "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v1, env: [{name: SHARED, value: changed}]}"
	text = strings.Replace(text, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"spec.revisionWithAnnotations: {component: engine, image: registry.example.com/leader:v1, annotations: {engine: {example.com/version: v2}}}", 1)
	text = strings.Replace(text, "ctrl.resync", edit+"\n  - tick: 4\n    events: [ctrl.resync]", 1)
	trace := runtimeEnvironmentWalk(t, text, func(v TickView) {
		if v.Tick != 3 {
			return
		}
		for _, r := range v.Replicas[v1beta1.EngineComponent].Spec.Runners {
			env := r.Template.Spec.Containers[0].Env
			if len(env) != 1 || env[0].Value != "changed" {
				t.Errorf("%s environment = %v, want the runtime edit", r.Name, env)
			}
		}
	})
	wantLines(t, trace, "tick=4 publish component=engine")
}

func TestRuntimeEnvironmentOrderReachesTheTemplate(t *testing.T) {
	const image = "image: registry.example.com/runtime:v1"
	a, b := "{name: A, value: first}", "{name: B, value: '$(A)'}"
	text := strings.Replace(runtimeWalk, "runtime: {"+image+"}", "runtime: {"+image+", env: ["+a+", "+b+"]}", 1)
	text = strings.Replace(text, "image: registry.example.com/runtime:v2}", image+", env: ["+b+", "+a+"]}", 1)
	trace := runtimeEnvironmentWalk(t, text, func(v TickView) {
		if v.Tick != 2 {
			return
		}
		env := v.Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template.Spec.Containers[0].Env
		if len(env) != 2 || env[0].Name != "B" || env[1].Name != "A" {
			t.Errorf("environment = %v, want B before A", env)
		}
	})
	wantLines(t, trace, "env=[B:$(A) A:first]", "tick=2 run outcome=none", "tick=3 run outcome=opened")
}

func TestRuntimeEnvironmentIdentifiesRecordedRevisions(t *testing.T) {
	first := strings.Replace(recordedWalk, "autoSync: false", "autoSync: false, env: [{name: LOCAL, value: first}]", 1)
	second := strings.Replace(first, "value: first", "value: second", 1)
	record := func(text string) string {
		t.Helper()
		for line := range strings.SplitSeq(runText(t, text), "\n") {
			if strings.HasPrefix(line, "tick=2 pass skipped") {
				return line
			}
		}
		t.Fatal("the service did not report the recorded and live runtime revisions")
		return ""
	}
	if record(first) == record(second) {
		t.Fatal("two different runtime environments identified the same revisions")
	}
}

func TestLeaderEditKeepsTheWorkersDeclaredEnvironment(t *testing.T) {
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, env: [{name: LOCAL, value: own}],", 1)
	walk := seed + `  - tick: 2
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: first}]}}]
  - tick: 3
    events: [{"spec.revision[new]": {component: engine, image: example.com/leader:v2}}]
  - tick: 4
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: second}]}}]
  - tick: 5
`
	views := recreateViews(t, walk)
	worker := views[2].Service.Spec.Engine.Worker.Runner
	if worker == nil {
		t.Fatal("the leader edit removed the worker environment from the service")
	}
	if len(worker.Env) != 1 || !hasEnv(worker.Env, "LOCAL", "own") {
		t.Errorf("tick 3 worker environment = %v, want only LOCAL=own", worker.Env)
	}
	runners := views[3].Replicas[v1beta1.EngineComponent].Spec.Runners
	if len(runners) != 2 {
		t.Fatalf("tick 4 projected %d runners, want a leader and a worker", len(runners))
	}
	for _, r := range runners {
		env := r.Template.Spec.Containers[0].Env
		if !hasEnv(env, "LOCAL", "own") || !hasEnv(env, "SHARED", "second") {
			t.Errorf("tick 4 %s environment = %v, want LOCAL=own and SHARED=second", r.Name, env)
		}
	}
}

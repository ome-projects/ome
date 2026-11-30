package replay

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const argumentEdit = "replica.targetBumped[runtime]: {component: engine, args: ['--rev=v2']}"

func TestRuntimeArgumentsReachTheNamedRunners(t *testing.T) {
	text := strings.Replace(runtimeWalk, "runtime: {image: registry.example.com/runtime:v1}",
		"runtime: {image: registry.example.com/runtime:v1, args: ['--rev=v1'], env: [{name: LOCAL, value: keep}]}", 1)
	text = strings.Replace(text, "engine: {replicas: 2}", "engine: {replicas: 2, workers: 1}", 1)
	text = strings.Replace(text, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}", argumentEdit, 1)
	trace := runtimeEnvironmentWalk(t, text, func(v TickView) {
		if v.Service.Generation != 1 {
			t.Errorf("tick %d service generation = %d, want 1", v.Tick, v.Service.Generation)
		}
		for c, ir := range v.Replicas {
			value := "--rev=v1"
			if c == v1beta1.EngineComponent && v.Tick >= 2 {
				value = "--rev=v2"
			}
			for _, runner := range ir.Spec.Runners {
				checkRuntimeArgument(t, runner.Template.Spec.Containers[0], value)
			}
			for _, pod := range v.Pods[c] {
				checkRuntimeArgument(t, pod.Spec.Containers[0], "--rev=v1")
			}
		}
	})
	wantLines(t, trace, "pieces=engine templates=[engine]", "tick=2 run outcome=none", "tick=3 run outcome=opened")
}

func checkRuntimeArgument(t *testing.T, runner corev1.Container, value string) {
	t.Helper()
	if !slices.Equal(runner.Args, []string{value}) || !slices.Contains(runner.Env, corev1.EnvVar{Name: "LOCAL", Value: "keep"}) {
		t.Errorf("runner %s arguments = %v, environment = %v, want %s and LOCAL=keep", runner.Name, runner.Args, runner.Env, value)
	}
}

func TestRuntimeArgumentsKeepEachImage(t *testing.T) {
	text := strings.Replace(runtimeWalk, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {component: engine, image: registry.example.com/engine:v2}", 1)
	text += "  - tick: 4\n    events:\n      - replica.targetBumped[runtime]: {args: ['--revision=two']}\n"
	runtimeEnvironmentWalk(t, text, func(v TickView) {
		if v.Tick != 4 {
			return
		}
		for c, ir := range v.Replicas {
			runner := ir.Spec.Runners[0].Template.Spec.Containers[0]
			image := "registry.example.com/decoder:v1"
			if c == v1beta1.EngineComponent {
				image = "registry.example.com/engine:v2"
			}
			if runner.Image != image || !slices.Equal(runner.Args, []string{"--revision=two"}) {
				t.Errorf("%s image = %s, args = %v, want %s and the new argument", c, runner.Image, runner.Args, image)
			}
		}
	})
}

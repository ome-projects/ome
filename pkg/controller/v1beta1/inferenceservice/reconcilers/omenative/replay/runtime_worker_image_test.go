package replay

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const runtimeGang = `scenario: runtime-worker
cells: [run/example-cell]
initial:
  service:
    runtime: {image: example.com/runtime:v1}
    components:
      engine: {replicas: 2, workers: 1, restartPolicy: None}
timeline:
  - tick: 1
`

func TestAWorkerKeepsItsRuntimeAfterALeaderEdit(t *testing.T) {
	t.Run("rollback of a worker image and a leader annotation", checkWorkerRuntimeRollback)
	t.Run("rollback after the runtime changes", func(t *testing.T) {
		checkRollbackRestoresEarlierImage(t, runtimeGang, `"replica.targetBumped[runtime]": {component: engine, image: example.com/runtime:v2}`)
	})
	t.Run("rollback using the new service generation", func(t *testing.T) {
		seed := strings.Replace(runtimeGang, "example.com/runtime:v1", "'example.com/runtime:{{if eq .Generation 3}}v3{{else}}v1{{end}}'", 1)
		checkRollbackRestoresEarlierImage(t, seed, `"spec.revision[new]": {component: engine, image: example.com/leader:v2}`)
	})
	t.Run("rollback", func(t *testing.T) { checkGangRuntimeAfterRollback(t, runtimeGang) })
	t.Run("rollback with a runtime image expression", func(t *testing.T) {
		seed := strings.Replace(runtimeGang, "example.com/runtime:v1", "'example.com/{{.Name}}:v1'", 1)
		checkGangRuntimeAfterRollback(t, seed)
	})
	for _, tc := range []struct{ name, edit, leader string }{
		{"image", "image: example.com/leader:v2", "example.com/leader:v2"},
		{"environment", "env: [{name: MODE, value: next}]", "example.com/runtime:v3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := runtimeGang + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, ` + tc.edit + `}}]
  - tick: 3
  - tick: 4
    events: [{"replica.targetBumped[runtime]": {component: engine, image: example.com/runtime:v3}}]
  - tick: 5
`
			views := recreateViews(t, walk)
			service := views[1].Service.Spec.Engine
			if len(service.Worker.Containers) != 0 || service.Worker.Runner != nil {
				t.Errorf("the leader edit added a worker container to the service: %+v", service.Worker)
			}
			if service.Leader.Runner == nil || (tc.name == "environment" && (service.Leader.Runner.Image != "" ||
				!hasEnv(service.Leader.Runner.Env, "MODE", "next"))) {
				t.Errorf("the service must name only the fields in the leader edit, got %+v", service.Leader)
			}
			before := views[2].Replicas[v1beta1.EngineComponent]
			edit := views[3].Replicas[v1beta1.EngineComponent]
			published := views[4].Replicas[v1beta1.EngineComponent]
			if len(edit.Spec.Runners) != 2 {
				t.Fatalf("tick 4 projected %d runners, want both leader and worker", len(edit.Spec.Runners))
			}
			for _, r := range edit.Spec.Runners {
				want := tc.leader
				if r.Name == v1beta1.RunnerNameWorker {
					want = "example.com/runtime:v3"
				}
				if got := r.Template.Spec.Containers[0].Image; got != want {
					t.Errorf("tick 4 projected %s image %s, want %s", r.Name, got, want)
				}
			}
			if edit.Status.UpdateRevision != before.Status.UpdateRevision || published.Status.UpdateRevision == edit.Status.UpdateRevision {
				t.Errorf("the runtime edit must reach the spec on tick 4 and status on tick 5, got %s, %s, %s",
					before.Status.UpdateRevision, edit.Status.UpdateRevision, published.Status.UpdateRevision)
			}
		})
	}
}

func checkGangRuntimeAfterRollback(t *testing.T, seed string) {
	t.Helper()
	for _, push := range []string{
		"image: example.com/leader:v2",
		"image: example.com/runtime:v1, annotations: {release: next}",
	} {
		walk := seed + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, ` + push + `}}]
  - tick: 3
  - tick: 4
    events: [{member.rollback: {component: engine}}]
  - tick: 5
  - tick: 6
    events: [{"replica.targetBumped[runtime]": {component: engine, image: example.com/runtime:v3}}]
`
		views := recreateViews(t, walk)
		engine := views[3].Service.Spec.Engine
		for _, r := range []*v1beta1.RunnerSpec{engine.Leader.Runner, engine.Worker.Runner} {
			if r != nil && r.Image != "" {
				t.Errorf("rollback of %s wrote image %q onto a runner that inherited its image", push, r.Image)
			}
		}
		runners := views[5].Replicas[v1beta1.EngineComponent].Spec.Runners
		if len(runners) != 2 {
			t.Fatalf("tick 6 projected %d runners, want 2", len(runners))
		}
		for _, r := range runners {
			if got := r.Template.Spec.Containers[0].Image; got != "example.com/runtime:v3" {
				t.Errorf("after rollback of %s, %s uses %s on runtime version 3", push, r.Name, got)
			}
		}
	}
}

func TestWorkerRepairUsesItsRecordedTemplate(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.targetBumped[runtime]: {component: engine, image: example.com/runtime:v2}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, runner: worker, ordinal: 0, gone: true}
      - pod.stableBack: {component: engine, index: 0}
  - tick: 3
`
	for _, scheduler := range []string{"", ", schedulerName: example-scheduler"} {
		walk := strings.Replace(runtimeGang, "image: example.com/runtime:v1}", "image: example.com/runtime:v1"+scheduler+"}", 1)
		views := recreateViews(t, walk+ticks)
		original := enginePods(views[0])["svc-a-engine-0-worker-0"]
		replacement := enginePods(views[1])[original.Name]
		if replacement == nil || original.UID == replacement.UID || replacement.Labels[query.LabelRevisionHash] != original.Labels[query.LabelRevisionHash] {
			t.Fatal("tick 2 must replace the worker on its original revision")
		}
		if got := replacement.Spec.Containers[0].Image; got != original.Spec.Containers[0].Image {
			t.Errorf("worker %s requests %s under the revision for %s", replacement.Name, got, original.Spec.Containers[0].Image)
		}
	}
}

func TestGangSeedKeepsTheEarlierRuntimeImage(t *testing.T) {
	walk := strings.Replace(runtimeGang, "timeline:", `  replicas:
    engine: {current: example.com/runtime:earlier, target: example.com/runtime:v1}
timeline:`, 1)
	view := recreateViews(t, walk)[0]
	pods := enginePods(view)
	if len(pods) != 4 {
		t.Fatalf("the two starting gangs have %d pods, want 4", len(pods))
	}
	for _, pod := range pods {
		if got := pod.Spec.Containers[0].Image; got != "example.com/runtime:earlier" {
			t.Errorf("the initial pod %s requests %s instead of the earlier runtime image", pod.Name, got)
		}
	}
}

func checkRollbackRestoresEarlierImage(t *testing.T, seed, event string) {
	t.Helper()
	steps := `  - tick: 2
    events: [{` + event + `}]
  - tick: 3
  - tick: 4
    events: [{member.rollback: {component: engine}}]
  - tick: 5
`
	views := recreateViews(t, seed+steps)
	initial := views[0].Replicas[v1beta1.EngineComponent]
	edit := views[2].Replicas[v1beta1.EngineComponent]
	restored := views[4].Replicas[v1beta1.EngineComponent]
	if edit.Status.UpdateRevision == initial.Status.CurrentRevision || restored.Status.UpdateRevision != initial.Status.CurrentRevision {
		t.Fatalf("published revisions before the runtime change, after it and after rollback: %s, %s, %s",
			initial.Status.CurrentRevision, edit.Status.UpdateRevision, restored.Status.UpdateRevision)
	}
	if len(restored.Spec.Runners) != 2 {
		t.Fatalf("rollback projected %d runners, want a leader and a worker", len(restored.Spec.Runners))
	}
	for _, r := range restored.Spec.Runners {
		if got := r.Template.Spec.Containers[0].Image; got != "example.com/runtime:v1" {
			t.Errorf("the %s after rollback requests %s, want the original runtime image", r.Name, got)
		}
	}
}

func checkWorkerRuntimeRollback(t *testing.T) {
	t.Helper()
	const script = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/leader:v1}}]
  - tick: 3
  - tick: 4
    events: [{ir.converged: {component: engine}}]
  - tick: 5
    events: [{"replica.targetBumped[runtime]": {image: example.com/runtime:v2}}]
  - tick: 6
    events: [{spec.templateAnnotations: {annotations: {engine: {release: next}}}}]
  - tick: 7
  - tick: 8
    events: [{member.rollback: {component: engine}}]
  - tick: 9
`
	seed := strings.Replace(runtimeGang, "      engine:", "      decoder: {replicas: 1}\n      engine:", 1)
	views := recreateViews(t, seed+script)
	before := views[3].Replicas[v1beta1.EngineComponent]
	after := views[8].Replicas[v1beta1.EngineComponent]
	if after.Status.UpdateRevision != before.Status.CurrentRevision {
		t.Errorf("rollback requested %s, want the original engine revision %s", after.Status.UpdateRevision, before.Status.CurrentRevision)
	}
	service := views[8].Service.Spec.Engine
	if service.Worker.Runner == nil || service.Worker.Runner.Image != "example.com/runtime:v1" {
		t.Error("the service must request the original worker image when the runtime supplies version 2")
	}
	if got := projectedImage(views[8].Replicas[v1beta1.DecoderComponent]); got != "example.com/runtime:v2" {
		t.Errorf("rolling back the engine also changed the decoder image to %s", got)
	}
}

func TestRollbackAfterARuntimeEnvironmentEdit(t *testing.T) {
	const steps = `  - tick: 2
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: second}]}}]
  - tick: 3
  - tick: 4
    events: [{member.rollback: {component: engine}}]
  - tick: 5
`
	for _, seed := range []string{runtimeGang, strings.Replace(runtimeGang, "workers: 1, ", "", 1)} {
		if _, err := runWalk(t, seed+steps, nil); err == nil || !strings.Contains(err.Error(), "environment with a runtime edit") {
			t.Errorf("rollback returned %v when the runtime still supplied SHARED", err)
		}
		restore := strings.Replace(steps, "member.rollback: {component: engine}", `"replica.targetBumped[runtime]": {env: []}`, 1)
		views := recreateViews(t, seed+restore)
		old := views[0].Replicas[v1beta1.EngineComponent].Status.CurrentRevision
		if got := views[4].Replicas[v1beta1.EngineComponent].Status.UpdateRevision; got != old {
			t.Errorf("clearing the runtime environment published %s, want %s", got, old)
		}
	}
}

func TestSinglePodRollbackKeepsTheRuntimeEnvironment(t *testing.T) {
	seed := strings.Replace(runtimeGang, "workers: 1, ", "", 1)
	seed = strings.Replace(seed, "runtime:v1}", "runtime:v1, env: [{name: SHARED, value: first}]}", 1)
	walk := seed + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/override:v2}}]
  - tick: 3
  - tick: 4
    events: [{member.rollback: {component: engine}}]
  - tick: 5
  - tick: 6
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: second}]}}]
  - tick: 7
  - tick: 8
    events: [{"replica.targetBumped[runtime]": {image: example.com/runtime:v3}}]
  - tick: 9
`
	views := recreateViews(t, walk)
	before := views[0].Replicas[v1beta1.EngineComponent]
	after := views[4].Replicas[v1beta1.EngineComponent]
	if after.Status.UpdateRevision != before.Status.CurrentRevision {
		t.Fatalf("rollback requested %s, want %s", after.Status.UpdateRevision, before.Status.CurrentRevision)
	}
	r := views[5].Replicas[v1beta1.EngineComponent].Spec.Runners[0]
	if !hasEnv(r.Template.Spec.Containers[0].Env, "SHARED", "second") {
		t.Errorf("runtime edit left the restored runner with %v", r.Template.Spec.Containers[0].Env)
	}
	if got := projectedImage(views[8].Replicas[v1beta1.EngineComponent]); got != "example.com/runtime:v3" {
		t.Errorf("runtime image edit left the restored runner on %s", got)
	}
}

func TestServiceCanRestoreItsOwnEnvironmentWithARuntime(t *testing.T) {
	seed := strings.Replace(runtimeGang, "runtime:v1}", "runtime:v1, env: [{name: SHARED, value: same}]}", 1)
	seed = strings.Replace(seed, "workers: 1,", "workers: 1, env: [{name: LOCAL, value: first}],", 1)
	checkRollbackRestoresEarlierImage(t, seed, `"spec.revision[new]": {component: engine, env: [{name: LOCAL, value: second}]}`)
}

func TestRollbackKeepsTheDeclaredImageAfterClearingRuntimeVariables(t *testing.T) {
	const steps = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/override:v2}}]
  - tick: 3
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: temporary}]}}]
  - tick: 4
    events: [{"replica.targetBumped[runtime]": {env: []}}]
  - tick: 5
    events: [{member.rollback: {component: engine}}]
  - tick: 6
  - tick: 7
    events: [{"replica.targetBumped[runtime]": {image: example.com/runtime:v3, args: ['--rev=v3']}}]
  - tick: 8
`
	for _, tc := range []struct{ name, declaration, wantImage string }{
		{"inherited", "", "example.com/runtime:v3"},
		{"declared", "image: example.com/runtime:v1, ", "example.com/runtime:v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := strings.Replace(runtimeGang, "workers: 1, ", tc.declaration, 1)
			views := recreateViews(t, seed+steps)
			old := views[0].Replicas[v1beta1.EngineComponent].Status.CurrentRevision
			if got := views[5].Replicas[v1beta1.EngineComponent].Status.UpdateRevision; got != old {
				t.Fatalf("rollback requested %s, want %s", got, old)
			}
			runner := views[7].Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template.Spec.Containers[0]
			if runner.Image != tc.wantImage || !slices.Equal(runner.Args, []string{"--rev=v3"}) {
				t.Errorf("after the runtime edit the replica requests %s %v, want %s [--rev=v3]", runner.Image, runner.Args, tc.wantImage)
			}
		})
	}
}

func TestRollbackChecksTheWorkersRuntimeEnvironment(t *testing.T) {
	walk := runtimeGang + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, env: [{name: SHARED, value: own}]}}]
  - tick: 3
  - tick: 4
    events: [{ir.converged: {component: engine}}]
  - tick: 5
    events: [{"replica.targetBumped[runtime]": {env: [{name: SHARED, value: next}]}}]
  - tick: 6
    events: [{spec.templateAnnotations: {annotations: {engine: {release: next}}}}]
  - tick: 7
  - tick: 8
    events: [{member.rollback: {component: engine}}]
`
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "environment with a runtime edit") {
		t.Errorf("rollback returned %v while the worker still inherited SHARED", err)
	}
}

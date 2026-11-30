package replay

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestWorkerCountAtEachScenarioEntryPoint(t *testing.T) {
	invalid := strings.Replace(gangWalk, "workers: 3", "workers: -1", 1)
	if _, err := Parse([]byte(invalid), Vocabulary{}); err == nil || !strings.Contains(err.Error(), "negative worker count") {
		t.Errorf("loading an engine with -1 workers returned %v", err)
	}
	scenario, err := Parse([]byte(gangWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	engine := scenario.Initial.Service.Components["engine"]
	engine.Workers = -1
	scenario.Initial.Service.Components["engine"] = engine
	if _, err := Run(t.Context(), scenario, Options{}); err == nil || !strings.Contains(err.Error(), "negative worker count") {
		t.Errorf("running an engine with -1 workers returned %v", err)
	}
}

func TestAPartialGangCanChangeItsCreateOrUpdateTarget(t *testing.T) {
	old := &memberVersion{image: "example:v1"}
	next := &memberVersion{image: "example:v2"}
	for _, width := range []int{3, 4} {
		m := &member{workers: 3}
		m.pods = m.podSet(podState{version: old, ready: true, serving: true})[:width]
		m.rows = []rowState{{phase: v1beta1.OMENativeInstanceReady, running: old}}
		m.markServed()
		if m.rows[0].served != (width == 4) {
			t.Errorf("%d of 4 Ready pods marked the gang as served: %t", width, m.rows[0].served)
		}

		m.rows[0] = creatingRow(0, old)
		target := old
		if width < 4 {
			target = next
		}
		m.retargetCreateAttempts(next, nil)
		if m.rows[0].target != target {
			t.Errorf("creating with %d of 4 pods kept %s as its target, want %s", width, m.rows[0].target, target)
		}
		m.rows[0] = rowState{phase: v1beta1.OMENativeInstanceUpdating, running: next, target: old}
		m.pods = m.podSet(podState{version: old, ready: true, serving: true})[:width]
		m.retargetUnservedUpdateAttempts(next)
		if m.rows[0].running != next || (m.rows[0].target == nil) != (width < 4) {
			t.Errorf("updating with %d of 4 pods left the row at %+v", width, m.rows[0])
		}
	}
}

func TestGangSurgeWaitsForItsFirstContainerStarts(t *testing.T) {
	const walk = gangWalk + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, env: [{name: MODE, value: next}]}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, containerWaiting: ContainerCreating}
  - tick: 4
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 2}
`
	views := recreateViews(t, walk)
	pending, ready := enginePods(views[2]), enginePods(views[3])
	if len(pending) != 12 || len(ready) != 12 {
		t.Fatalf("two serving gangs and one replacement need 12 pods, got %d then %d", len(pending), len(ready))
	}
	wantEnv := []corev1.EnvVar{{Name: "MODE", Value: "next"}}
	for _, runner := range views[2].Replicas[v1beta1.EngineComponent].Spec.Runners {
		want := wantEnv
		if runner.Name == v1beta1.RunnerNameWorker {
			want = nil
		}
		if !slices.Equal(runner.Template.Spec.Containers[0].Env, want) {
			t.Fatalf("runner %s carries %v, want %v", runner.Name, runner.Template.Spec.Containers[0].Env, want)
		}
	}
	for rank, name := range []string{"svc-a-engine-2-leader-0", "svc-a-engine-2-worker-0", "svc-a-engine-2-worker-1", "svc-a-engine-2-worker-2"} {
		before, after := pending[name], ready[name]
		if before == nil || after == nil || before.UID == "" || before.UID != after.UID {
			t.Fatalf("expected the same replacement pod %s across its first start", name)
		}
		env := before.Spec.Containers[0].Env
		userEnv := slices.DeleteFunc(slices.Clone(env), func(v corev1.EnvVar) bool { return strings.HasPrefix(v.Name, "OME_") })
		want := wantEnv
		if strings.Contains(name, "-worker-") {
			want = nil
		}
		if !slices.Equal(userEnv, want) || !slices.Contains(env, corev1.EnvVar{Name: "OME_INSTANCE_POD_RANK", Value: strconv.Itoa(rank)}) ||
			!slices.Equal(env, after.Spec.Containers[0].Env) {
			t.Errorf("%s should keep its template environment and gang rank through startup: %v", name, env)
		}
		waiting := before.Status.ContainerStatuses[0].State.Waiting
		if before.Status.Phase != corev1.PodPending || waiting == nil || waiting.Reason != "ContainerCreating" {
			t.Errorf("%s should be waiting for its first start: %+v", name, before.Status)
		}
		cs := after.Status.ContainerStatuses[0]
		if !cs.Ready || cs.RestartCount != 0 || cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(views[3].Now) {
			t.Errorf("%s should be Ready on its first run: %+v", name, cs)
		}
	}
}

func TestGangCrashAndReadinessRefuseAnOrdinalWithoutARunner(t *testing.T) {
	start := strings.Replace(gangWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1)
	for _, event := range []string{"pod.canaryCrashed[primary]", "pod.canaryRestarted[primary]", "member.readyOnTarget"} {
		t.Run(event, func(t *testing.T) {
			walk := start + "  - tick: 2\n    events:\n      - " + event + ": {component: engine, index: 1, ordinal: 0}\n"
			checkGangRefusal(t, walk, "gang runners share ordinals")
		})
	}
}

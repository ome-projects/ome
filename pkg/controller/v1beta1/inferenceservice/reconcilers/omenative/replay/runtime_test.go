package replay

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/runtimerevision"
)

// recordedWalk is the same service rendering a recorded revision of its
// runtime.
const recordedWalk = `scenario: recorded
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: false}
    components:
      engine: {replicas: 2}
    groups:
      - components: [engine]
        blueGreen: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - runtime.drifted: {image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - runtime.synced[annotation]
  - tick: 4
    events:
      - ctrl.resync
`

func TestRuntimeSchedulerIdentifiesTheRecordedAndLiveSpecs(t *testing.T) {
	const scheduler = "example-scheduler"
	walk := strings.Replace(recordedWalk, "autoSync: false", "autoSync: false, schedulerName: "+scheduler, 1)
	trace := runText(t, walk)
	hash := func(image string) string {
		spec := &v1beta1.ServingRuntimeSpec{}
		spec.SchedulerName = scheduler
		for _, c := range v1beta1.RoleTypes() {
			spec.Containers = append(spec.Containers, corev1.Container{Name: string(c), Image: image})
		}
		_, short, err := runtimerevision.Hash(spec)
		if err != nil {
			t.Fatal(err)
		}
		return short
	}
	recorded := func(short string) string {
		return runtimerevision.Name(runtimerevision.KindClusterServingRuntime, "", defaultRuntimeName, short)
	}
	first := hash("registry.example.com/runtime:v1")
	second := hash("registry.example.com/runtime:v2")
	wantLines(t, trace, "recorded="+recorded(first)+" live="+second, "recorded="+recorded(second))
}

// An edit of the runtime a service follows moves the template of every
// Component that renders it and nothing of the service: the generation
// stays, the projection carries the new template in the pass of the edit,
// the replica records it on the next publication and the run opens on the
// pass after. A Component with its own image is not touched.
func TestRuntimeEditMovesTheTemplateAndNotTheServiceGeneration(t *testing.T) {
	trace := runText(t, runtimeWalk)
	wantLines(t, trace,
		"tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v2 pieces=all templates=[engine] generation=1",
		"tick=2 pass cache=live generation=1",
		"tick=2 ir patch name=svc-a-engine stage=project image=registry.example.com/runtime:v1→registry.example.com/runtime:v2 generation=1→2",
		"tick=2 run outcome=none",
		"tick=3 publish component=engine current=svc-a-engine-f332566b update=svc-a-engine-46e64ada observedGeneration=2",
		"tick=3 pass cache=live generation=1",
		"tick=3 run outcome=opened",
	)
	wantNoLines(t, trace,
		"tick=2 publish component=engine",
		"ir patch name=svc-a-decoder",
		"parentGen=1→2",
	)
}

// An edit of one piece of the runtime reaches the Component that renders
// that piece; a piece no Component renders moves no template at all.
func TestRuntimeEditOnOnePieceMovesOneTemplate(t *testing.T) {
	t.Run("only the decoder probe changes", checkDecoderProbeWithUnchangedEngine)
	t.Run("gang with a rendered environment", checkRuntimeEditBesideGang)
	both := strings.Replace(runtimeWalk, "decoder: {replicas: 2, image: registry.example.com/decoder:v1}", "decoder: {replicas: 2}", 1)
	engineOnly := strings.Replace(both, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}", 1)
	trace := runText(t, engineOnly)
	wantLines(t, trace,
		"tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v2 pieces=engine templates=[engine] generation=1",
		"tick=2 ir patch name=svc-a-engine stage=project image=registry.example.com/runtime:v1→registry.example.com/runtime:v2",
	)
	wantNoLines(t, trace, "ir patch name=svc-a-decoder")

	ownImage := strings.Replace(runtimeWalk, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {component: decoder, image: registry.example.com/runtime:v2}", 1)
	trace = runText(t, ownImage)
	wantLines(t, trace, "tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v2 pieces=decoder templates=[] generation=1")
	wantNoLines(t, trace, "ir patch", "tick=3 run outcome=opened")
}

func checkRuntimeEditBesideGang(t *testing.T) {
	const initial = `scenario: edit-one-runtime-image
cells: [run/example-cell]
initial:
  service:
    runtime: {image: example.com/runtime:v1}
    components:
      engine: {replicas: 2, workers: 1, env: [{name: SERVICE, value: '{{.Name}}'}]}
      decoder: {replicas: 1}
timeline:
  - tick: 1
  - tick: 2
    events:
`
	const decoder = "      - replica.targetBumped[runtime]: {component: decoder, image: example.com/runtime:v2}\n"
	const rollback = "      - member.rollback: {component: engine}\n"
	const noEdit = "targets its current revision already"
	wantLines(t, runText(t, initial+decoder), "pieces=decoder templates=[decoder]")
	checkGangRefusal(t, initial+decoder+rollback, noEdit)

	fixed := strings.Replace(initial, "workers: 1,", "workers: 1, image: example.com/engine:v1,", 1)
	engine := strings.Replace(decoder, "component: decoder", "component: engine", 1)
	wantLines(t, runText(t, fixed+engine), "pieces=engine templates=[]")
	checkGangRefusal(t, fixed+engine+rollback, noEdit)

	recorded := strings.Replace(initial, "runtime: {", "runtime: {autoSync: false, ", 1)
	drift := strings.Replace(decoder, "replica.targetBumped[runtime]", "runtime.drifted", 1)
	const sync = "  - tick: 3\n    events:\n      - runtime.synced[annotation]: {}\n"
	checkGangRefusal(t, recorded+drift+sync+rollback, noEdit)
}

// The service projects the runtime environment before the replica publishes its new revision.
func TestRuntimeEnvEditMovesTheTemplateAndNotTheServiceGeneration(t *testing.T) {
	edit := "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v1, env: [{name: TEST_REV, value: v2}]}"
	args := strings.Replace(runtimeWalk, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}", edit, 1)
	trace := runText(t, args)
	wantLines(t, trace,
		"tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v1 pieces=all templates=[decoder engine] env=[TEST_REV:v2] generation=1",
		"tick=2 pass cache=live generation=1",
		"tick=2 ir patch name=svc-a-engine stage=project",
		"tick=2 ir patch name=svc-a-decoder stage=project",
		"tick=2 run outcome=none",
		"tick=3 run outcome=opened",
	)
	wantNoLines(t, trace,
		"parentGen=1→2",
	)
}

// Each role inherits only the runtime variables its service leaves open.
func TestRuntimeEnvEditOnOnePieceMovesOneTemplate(t *testing.T) {
	both := strings.Replace(runtimeWalk, "decoder: {replicas: 2, image: registry.example.com/decoder:v1}", "decoder: {replicas: 2}", 1)
	engineOnly := strings.Replace(both, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v1, env: [{name: TEST_REV, value: v2}]}", 1)
	trace := runText(t, engineOnly)
	wantLines(t, trace,
		"tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v1 pieces=engine templates=[engine] env=[TEST_REV:v2] generation=1",
		"tick=2 ir patch name=svc-a-engine stage=project",
	)
	wantNoLines(t, trace, "ir patch name=svc-a-decoder")

	ownEnv := strings.Replace(runtimeWalk, "engine: {replicas: 2}", "engine: {replicas: 2, env: [{name: TEST_REV, value: service}]}", 1)
	ownEnv = strings.Replace(ownEnv, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {image: registry.example.com/runtime:v1, env: [{name: TEST_REV, value: v2}]}", 1)
	trace = runText(t, ownEnv)
	wantLines(t, trace,
		"tick=2 apply replica.targetBumped[runtime] image=registry.example.com/runtime:v1 pieces=all templates=[decoder] env=[TEST_REV:v2] generation=1",
		"tick=3 run outcome=opened",
	)
	wantNoLines(t, trace, "ir patch name=svc-a-engine")
}

// Writing the same image and environment leaves the runtime unchanged.
func TestRuntimeEnvEditThatChangesNoTemplateIsAResync(t *testing.T) {
	same := strings.Replace(runtimeWalk, "runtime: {image: registry.example.com/runtime:v1}",
		"runtime: {image: registry.example.com/runtime:v1, env: [{name: TEST_REV, value: v1}]}", 1)
	same = strings.Replace(same, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"replica.targetBumped[runtime]: {image: registry.example.com/runtime:v1, env: [{name: TEST_REV, value: v1}]}", 1)
	s, err := Parse([]byte(same), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), "an edit that changes no template is a resync") {
		t.Fatalf("error = %v, want one refusing the edit as a resync", err)
	}
}

// While the live runtime differs from the recorded revision a service
// renders, no pass runs; a new sync value advances the recorded revision
// and the pass runs again with the live template, the generation unmoved.
func TestRuntimeDriftRunsNoPassUntilTheOperatorSyncs(t *testing.T) {
	trace := runText(t, recordedWalk)
	wantLines(t, trace,
		"tick=2 apply runtime.drifted image=registry.example.com/runtime:v2 pieces=all recorded=cr-runtime-a-",
		"tick=2 pass skipped reason=RuntimeDrifted recorded=cr-runtime-a-",
		"tick=3 apply runtime.synced[annotation] ome.io/runtime-sync=1 recorded=cr-runtime-a-",
		"tick=3 pass cache=live generation=1",
		"tick=3 ir patch name=svc-a-engine stage=project image=registry.example.com/runtime:v1→registry.example.com/runtime:v2",
		"tick=4 run outcome=opened",
	)
	wantNoLines(t, trace, "tick=2 pass cache", "tick=2 pass result")
	if strings.Count(trace, "pass skipped") != 1 {
		t.Errorf("one skipped pass expected\n%s", trace)
	}
}

// Setting spec.runtime.autoSync true is a write of the service: the
// generation moves and the projection carries the live template with the
// new parent generation.
func TestRuntimeDriftRollsWhenAutoSyncTurnsOn(t *testing.T) {
	trace := runText(t, strings.Replace(recordedWalk, "runtime.synced[annotation]", "runtime.synced[autoSync]", 1))
	wantLines(t, trace,
		"tick=3 apply runtime.synced[autoSync] spec.runtime.autoSync=true generation=2 templates=[engine]",
		"tick=3 pass cache=live generation=2",
		"tick=3 ir patch name=svc-a-engine stage=project image=registry.example.com/runtime:v1→registry.example.com/runtime:v2 parentGen=1→2",
		"tick=4 run outcome=opened",
	)
}

// A refused edit leaves the runtime, the templates and the pass alone.
func TestRefusedRuntimeEditChangesNothing(t *testing.T) {
	refused := strings.Replace(runtimeWalk, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"runtime.editRefused: {image: registry.example.com/runtime:v2, reason: UnknownAcceleratorClass}", 1)
	trace := runText(t, refused)
	wantLines(t, trace,
		"tick=2 apply runtime.editRefused image=registry.example.com/runtime:v2 pieces=all reason=UnknownAcceleratorClass live=",
		"tick=2 pass cache=live generation=1",
		"tick=3 run outcome=none",
	)
	wantNoLines(t, trace, "ir patch", "run outcome=opened")
}

// The runtime events refuse what they cannot mean, and the parser refuses
// a Component with nothing to render.
func TestRuntimeEventsRefuseWhatTheyCannotMean(t *testing.T) {
	edit := "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}"
	cases := map[string]struct {
		text string
		want string
	}{
		"no runtime declared": {
			text: strings.Replace(strings.Replace(runtimeWalk, "    runtime: {image: registry.example.com/runtime:v1}\n", "", 1),
				"engine: {replicas: 2}", "engine: {replicas: 2, image: registry.example.com/engine:v1}", 1),
			want: "names no runtime",
		},
		"a live edit under a recorded revision": {
			text: strings.Replace(runtimeWalk, "runtime: {image: registry.example.com/runtime:v1}", "runtime: {image: registry.example.com/runtime:v1, autoSync: false}", 1),
			want: "renders a recorded revision",
		},
		"a drift on a service that follows the live runtime": {
			text: strings.Replace(runtimeWalk, edit, "runtime.drifted: {image: registry.example.com/runtime:v2}", 1),
			want: "follows the live runtime",
		},
		"a sync with no drift": {
			text: strings.Replace(recordedWalk, "runtime.drifted: {image: registry.example.com/runtime:v2}", "ctrl.resync", 1),
			want: "nothing to sync",
		},
		"an edit that changes no template": {
			text: strings.Replace(runtimeWalk, "runtime:v2}", "runtime:v1}", 1),
			want: "already renders",
		},
		"a refusal with no reason": {
			text: strings.Replace(runtimeWalk, edit, "runtime.editRefused: {image: registry.example.com/runtime:v2}", 1),
			want: "needs the reason",
		},
		"the service supplies the edited variable": {
			text: strings.Replace(strings.Replace(runtimeWalk, "engine: {replicas: 2}",
				"engine: {replicas: 2, env: [{name: LOCAL, value: own}]}", 1), edit,
				"replica.targetBumped[runtime]: {component: engine, env: [{name: LOCAL, value: shared}]}", 1),
			want: "an edit that changes no template is a resync",
		},
		"a protocol on a runtime edit": {
			text: strings.Replace(runtimeWalk, edit, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2, protocol: nixl}", 1),
			want: "spec.rollout.pairingProtocol",
		},
		"an unknown sync variant": {
			text: strings.Replace(recordedWalk, "runtime.synced[annotation]", "runtime.synced[sideways]", 1),
			want: "annotation or autoSync",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := Parse([]byte(tc.text), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want one naming %q", err, tc.want)
			}
		})
	}
	parse := map[string]struct {
		text string
		want string
	}{
		"a component with nothing to render": {
			text: strings.Replace(runtimeWalk, "    runtime: {image: registry.example.com/runtime:v1}\n", "", 1),
			want: "names no runtime to render",
		},
		"a runtime with no image": {
			text: strings.Replace(runtimeWalk, "runtime: {image: registry.example.com/runtime:v1}", "runtime: {name: runtime-b}", 1),
			want: "declares no image",
		},
	}
	for name, tc := range parse {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.text), Vocabulary{}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("parse error = %v, want one naming %q", err, tc.want)
			}
		})
	}
}

// pushUnderDrift is a service rendering a recorded revision of its runtime
// whose own image is pushed while the live runtime has drifted, then synced.
const pushUnderDrift = `scenario: push-under-drift
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: false}
    components:
      engine: {replicas: 2, image: registry.example.com/engine:v1}
    groups:
      - components: [engine]
        blueGreen: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - runtime.drifted: {image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/engine:v2}
  - tick: 4
    events:
      - ctrl.resync
  - tick: 5
    events:
      - runtime.synced[annotation]
  - tick: 6
    events:
      - ctrl.resync
`

// A push of the service's own image under a drifted recorded runtime moves
// the generation and nothing else: no pass runs, so the projection does not
// carry the push and the replica keeps publishing version 1 as its target.
// The pass after the sync projects the push, the replica records it on the
// publication after that, and the run opens.
func TestAPushUnderADriftIsRecordedAfterTheSync(t *testing.T) {
	trace := runText(t, pushUnderDrift)
	wantLines(t, trace,
		"tick=3 apply spec.revision[new] component=engine image=registry.example.com/engine:v2 projection=after-sync generation=2",
		"tick=3 pass skipped reason=RuntimeDrifted",
		"tick=4 pass skipped reason=RuntimeDrifted",
		"tick=5 ir patch name=svc-a-engine stage=project image=registry.example.com/engine:v1→registry.example.com/engine:v2",
		"tick=6 run outcome=opened",
	)
	// A member publishes a line only when its status moves, so the first
	// publish after the seed is the one that records the push. It belongs
	// on tick 6, the publication after the pass that projected the push,
	// not on tick 3, the publication after the push itself.
	tick, current, update := firstPublishAfterTheSeed(t, trace, "engine")
	if tick != 6 || current == update {
		t.Errorf("the push was recorded on tick %d (current=%s update=%s), want tick 6 with a new update revision\n%s", tick, current, update, trace)
	}
}

// firstPublishAfterTheSeed is the tick, current revision and update revision
// of component's first publish line after tick 0; zero and empty when the
// trace carries none.
func firstPublishAfterTheSeed(t *testing.T, trace, component string) (tick int, current, update string) {
	t.Helper()
	publishLine := " publish component=" + component + " "
	for _, line := range strings.Split(trace, "\n") {
		if strings.HasPrefix(line, "tick=0 ") || !strings.Contains(line, publishLine) {
			continue
		}
		fields := strings.Fields(line)
		n, err := strconv.Atoi(strings.TrimPrefix(fields[0], "tick="))
		if err != nil {
			t.Fatalf("publish line with no tick: %q", line)
		}
		for _, field := range fields[1:] {
			current = firstValue(current, field, "current=")
			update = firstValue(update, field, "update=")
		}
		return n, current, update
	}
	return 0, "", ""
}

// firstValue keeps have unless it is empty and field carries the key.
func firstValue(have, field, key string) string {
	if have != "" || !strings.HasPrefix(field, key) {
		return have
	}
	return strings.TrimPrefix(field, key)
}

func checkDecoderProbeWithUnchangedEngine(t *testing.T) {
	t.Helper()
	const edit = `  - tick: 2
    events:
      - spec.templateAnnotations:
          annotations: {engine: {release: same}}
          readinessProbes: {decoder: {exec: {command: ['true']}}}
`
	seed := strings.Replace(runtimeGang, "restartPolicy: None}", "restartPolicy: None, annotations: {release: same}, env: [{name: SERVICE, value: '{{.Name}}'}]}\n      decoder: {replicas: 1}", 1)
	views := recreateViews(t, seed+edit+"  - tick: 3\n")
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		before := views[0].Replicas[c]
		after := views[2].Replicas[c]
		changed := before.Status.UpdateRevision != after.Status.UpdateRevision
		if changed != (c == v1beta1.DecoderComponent) {
			t.Errorf("the decoder probe changed the %s revision from %s to %s", c, before.Status.UpdateRevision, after.Status.UpdateRevision)
		}
	}
	checkGangRefusal(t, seed+edit+"      - member.rollback: {component: engine}\n", "targets its current revision already")
}

// A runtime argument edit reaches the selected runners and preserves their images.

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

// The runner environment combines the runtime settings with the service overrides.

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

// The worker uses the runtime image and environment for its own revision.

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

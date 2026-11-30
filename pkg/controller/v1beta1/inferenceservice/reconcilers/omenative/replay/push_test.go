package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const pushWalk = `scenario: push-that-carries-a-runner-and-annotations
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    components:
      engine: {replicas: 2}
      decoder: {replicas: 2}
      router: {replicas: 2}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
`

func pushViews(t *testing.T, events string) []TickView {
	t.Helper()
	var views []TickView
	if _, err := runWalk(t, pushWalk+events, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	return views
}

func engineContainers(view TickView) []string {
	var out []string
	spec := v1beta1.SpecOf(&view.Service.Spec, v1beta1.EngineComponent)
	if spec.Runner != nil {
		return []string{spec.Runner.Image}
	}
	for _, c := range spec.PodSpec.Containers {
		out = append(out, c.Image)
	}
	return out
}

func checkGangClearTrace(t *testing.T) {
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, image: example.com/leader:v2,", 1)
	const clear = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: null}}]
  - tick: 3
`
	trace, err := runWalk(t, seed+clear, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(trace, "\n") {
		if strings.HasPrefix(line, "tick=2 apply spec.revision[new]") {
			if !strings.Contains(line, "override=removed projection=after-projection") {
				t.Errorf("the clear should report the wait for the replica, got %q", line)
			}
			return
		}
	}
	t.Fatal("the trace has no engine image clear on tick 2")
}

// A fix that carries an explicit null for the image takes the service's
// image override away: the engine renders the runtime again, so a later
// runtime edit moves it.
func TestClearImageReturnsTheComponentToItsRuntime(t *testing.T) {
	t.Run("gang projection wait", checkGangClearTrace)
	views := pushViews(t, `      - spec.revision[new]: {component: engine, image: registry.example.com/broken:v2, annotations: {example.com/rev: v2}}
  - tick: 3
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: null, annotations: {example.com/rev: v3}}
  - tick: 5
  - tick: 6
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 7
`)
	before, pushed, fixed, moved := views[0], views[1], views[4], views[6]
	if got := engineContainers(pushed); len(got) != 1 || got[0] != "registry.example.com/broken:v2" {
		t.Fatalf("the bad push should carry the broken image, got %v", got)
	}
	if got := engineContainers(fixed); len(got) != 0 {
		t.Fatalf("the fix should take the engine image override away, got %v", got)
	}
	engine := v1beta1.EngineComponent
	bad := pushed.Replicas[engine].Status.UpdateRevision
	fix := fixed.Replicas[engine].Status.UpdateRevision
	initial := before.Replicas[engine].Status.CurrentRevision
	if bad == "" || fix == "" || bad == fix || fix == initial || bad == initial {
		t.Fatalf("the push and the fix should mint two revisions apart from %q, got %q then %q", initial, bad, fix)
	}
	if got := moved.Replicas[engine].Status.UpdateRevision; got == fix {
		t.Fatalf("the runtime edit should move the engine off %q once the override is gone", fix)
	}
}

// A fix that spells the runtime's image out keeps the service's image
// override: a later runtime edit moves nothing.
func TestAnExplicitImageFixKeepsTheOverride(t *testing.T) {
	views := pushViews(t, `      - spec.revision[new]: {component: engine, image: registry.example.com/broken:v2, annotations: {example.com/rev: v2}}
  - tick: 3
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, annotations: {example.com/rev: v3}}
  - tick: 5
  - tick: 6
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 7
`)
	fixed, moved := views[3], views[6]
	if got := engineContainers(fixed); len(got) != 1 || got[0] != "registry.example.com/runtime:v1" {
		t.Fatalf("the explicit fix should keep the engine image override, got %v", got)
	}
	engine := v1beta1.EngineComponent
	if before, after := fixed.Replicas[engine].Status.UpdateRevision, moved.Replicas[engine].Status.UpdateRevision; before != after {
		t.Fatalf("the runtime edit should not move the engine while the override stands: %q to %q", before, after)
	}
}

// One push that carries a runner and annotation patches lands in a single
// write: the generation moves once, both named Components roll, and the
// Component the push does not name keeps its revision and its pods.
func TestGroupedPushLandsInOneWrite(t *testing.T) {
	views := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/broken:v2, annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}}
  - tick: 3
  - tick: 4
`)
	before, edit, settled := views[0], views[1], views[2]
	if edit.Service.Generation != before.Service.Generation+1 {
		t.Fatalf("one push should move the generation once: %d to %d", before.Service.Generation, edit.Service.Generation)
	}
	if got := engineContainers(edit); len(got) != 1 || got[0] != "registry.example.com/broken:v2" {
		t.Fatalf("the push should carry the broken engine image, got %v", got)
	}
	engine, decoder, router := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	if got := settled.Replicas[engine].Status.UpdateRevision; got == before.Replicas[engine].Status.UpdateRevision {
		t.Fatalf("the engine should roll onto a new revision, still %q", got)
	}
	if got := settled.Replicas[decoder].Status.UpdateRevision; got == before.Replicas[decoder].Status.UpdateRevision {
		t.Fatalf("the decoder should roll onto a new revision, still %q", got)
	}
	for _, v := range views {
		if !apiequality.Semantic.DeepEqual(before.Replicas[router].Spec, v.Replicas[router].Spec) ||
			v.Replicas[router].Status.UpdateRevision != before.Replicas[router].Status.UpdateRevision {
			t.Fatalf("tick %d changed the router template or revision", v.Tick)
		}
		if len(v.Pods[router]) != 2 {
			t.Fatalf("tick %d has %d router pods, want 2", v.Tick, len(v.Pods[router]))
		}
		for i, pod := range v.Pods[router] {
			if pod.UID != before.Pods[router][i].UID {
				t.Fatalf("tick %d replaced router pod %s", v.Tick, before.Pods[router][i].Name)
			}
		}
	}
}

// The grouped push is the two events it replaces in one write: the same
// templates, the same revisions, one generation step instead of two.
func TestGroupedPushMatchesTwoSeparateWrites(t *testing.T) {
	grouped := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/broken:v2, annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}}
  - tick: 3
`)
	separate := pushViews(t, `      - spec.revision[new]: {component: engine, image: registry.example.com/broken:v2, annotations: {example.com/rev: v2}}
      - spec.templateAnnotations: {annotations: {decoder: {example.com/rev: v2}}}
  - tick: 3
`)
	one, two := grouped[1], separate[1]
	if one.Service.Generation-two.Service.Generation != -1 {
		t.Fatalf("one write should move the generation once where two move it twice: %d against %d", one.Service.Generation, two.Service.Generation)
	}
	settledOne, settledTwo := grouped[2], separate[2]
	want := two.Service.Spec.DeepCopy()
	container := want.Engine.Containers[0]
	want.Engine.Containers = nil
	want.Engine.Runner = &v1beta1.RunnerSpec{Container: corev1.Container{Image: container.Image, Env: container.Env}}
	if !apiequality.Semantic.DeepEqual(one.Service.Spec, *want) {
		t.Fatalf("grouped service spec differs from the two edits applied to its runner and annotations")
	}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
		if settledOne.Replicas[c].Status.UpdateRevision != settledTwo.Replicas[c].Status.UpdateRevision {
			t.Fatalf("%s rolls %q in one write and %q in two", c, settledOne.Replicas[c].Status.UpdateRevision, settledTwo.Replicas[c].Status.UpdateRevision)
		}
	}
}

// A grouped fix takes the override away with the annotation marks in the
// same write, so the engine renders the runtime again.
func TestGroupedFixRemovesTheOverride(t *testing.T) {
	views := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/broken:v2, annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}}
  - tick: 3
  - tick: 4
    events:
      - spec.revisionWithAnnotations: {component: engine, image: null, annotations: {engine: {example.com/rev: v3}, decoder: {example.com/rev: v3}}}
  - tick: 5
  - tick: 6
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 7
`)
	if views[1].Service.Generation+1 != views[3].Service.Generation {
		t.Fatalf("each grouped push should move the generation once: %d then %d", views[1].Service.Generation, views[3].Service.Generation)
	}
	if got := engineContainers(views[3]); len(got) != 0 {
		t.Fatalf("the grouped fix should take the engine image override away, got %v", got)
	}
	engine := v1beta1.EngineComponent
	fixed, moved := views[4].Replicas[engine], views[6].Replicas[engine]
	if fixed.Status.UpdateRevision == moved.Status.UpdateRevision || moved.Status.UpdateRevision == "" {
		t.Fatalf("the runtime edit should move the engine off %q once the override is gone", fixed.Status.UpdateRevision)
	}
	if got := moved.Spec.Runners[0].Template.Spec.Containers[0].Image; got != "registry.example.com/runtime:v2" {
		t.Fatalf("the engine replica has image %q after the runtime update", got)
	}
}

// One live pod pointed at a broken image, then an annotation-only service
// update: the pod edit moves no service generation, and the annotation
// edit moves it once while every pod keeps its UID.
func TestAnnotationOnlyFixAfterOneLivePodChanged(t *testing.T) {
	walk := strings.Replace(pushWalk, "service:\n", "service:\n    containerName: ome-container\n", 1)
	var views []TickView
	if _, err := runWalk(t, walk+`      - pod.image: {component: engine, index: 1, image: registry.example.com/broken:v2}
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {example.com/rev: v3}, decoder: {example.com/rev: v3}}}
  - tick: 4
`, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	before, changed, fixed := views[0], views[1], views[2]
	if changed.Service.Generation != before.Service.Generation {
		t.Fatalf("pointing one live pod at a broken image should move no service generation: %d to %d", before.Service.Generation, changed.Service.Generation)
	}
	if fixed.Service.Generation != before.Service.Generation+1 {
		t.Fatalf("the annotation-only update should move the generation once: %d to %d", before.Service.Generation, fixed.Service.Generation)
	}
	engine := v1beta1.EngineComponent
	broken := 0
	for _, pod := range changed.Pods[engine] {
		for _, c := range pod.Spec.Containers {
			if c.Image == "registry.example.com/broken:v2" {
				broken++
			}
		}
	}
	if broken != 1 {
		t.Fatalf("one engine pod should carry the broken image, got %d", broken)
	}
	uids := func(v TickView) map[string]bool {
		out := map[string]bool{}
		for _, pods := range v.Pods {
			for _, pod := range pods {
				out[string(pod.UID)] = true
			}
		}
		return out
	}
	for i, v := range views[:3] {
		for uid := range uids(before) {
			if !uids(v)[uid] {
				t.Fatalf("view %d lost pod %s; an annotation-only update rebuilds nothing", i, uid)
			}
		}
	}
}

// A replica publishes its new revision on the pass after it receives the template.
func TestServicePushWaitsForTheReplicaTemplate(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	grouped := pushViews(t, `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/broken:v2, annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}}
  - tick: 3
`)
	before, edit, published := grouped[0], grouped[1], grouped[2]
	for _, c := range []v1beta1.ComponentType{engine, decoder} {
		if got := edit.Replicas[c].Status.UpdateRevision; got != before.Replicas[c].Status.UpdateRevision {
			t.Errorf("on the write tick %s names %q, want the old revision %q", c, got, before.Replicas[c].Status.UpdateRevision)
		}
		if got := published.Replicas[c].Status.UpdateRevision; got == before.Replicas[c].Status.UpdateRevision {
			t.Errorf("on the next tick %s still names %q, want the pushed revision", c, got)
		}
	}
	if got := edit.Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image; got != "registry.example.com/broken:v2" {
		t.Errorf("on the write tick the engine replica spec carries %q, want the pushed image", got)
	}
	cleared := pushViews(t, `      - spec.revision[new]: {component: engine, image: registry.example.com/broken:v2, annotations: {example.com/rev: v2}}
  - tick: 3
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: null, annotations: {example.com/rev: v3}}
  - tick: 5
`)
	pushed, fix, fixed := cleared[2], cleared[3], cleared[4]
	if got := fix.Replicas[engine].Status.UpdateRevision; got != pushed.Replicas[engine].Status.UpdateRevision {
		t.Errorf("on the fix tick the engine names %q, want the pushed revision %q", got, pushed.Replicas[engine].Status.UpdateRevision)
	}
	if got := fixed.Replicas[engine].Status.UpdateRevision; got == pushed.Replicas[engine].Status.UpdateRevision {
		t.Errorf("on the next tick the engine still names %q, want the fixed revision", got)
	}
	if got := fix.Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image; got != "registry.example.com/runtime:v1" {
		t.Errorf("on the fix tick the engine replica spec carries %q, want the runtime image", got)
	}
}

func TestPushRefusals(t *testing.T) {
	t.Run("matching gang declarations", checkCombinedGangPush)
	t.Run("same rendered runners", checkGangPushOnTheRunningRevision)
	for _, tc := range []struct {
		name  string
		walk  string
		event string
		want  string
		parse bool
	}{
		{
			name: "clear with no runtime",
			walk: `scenario: clear-with-no-runtime
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
`,
			event: `      - spec.revision[new]: {component: engine, image: null}
`,
			want: "names no runtime",
		},
		{
			name: "grouped with no runner",
			event: `      - spec.revisionWithAnnotations: {component: engine, annotations: {decoder: {example.com/rev: v2}}}
`,
			want:  "needs the runner",
			parse: true,
		},
		{
			name: "grouped with no annotations",
			event: `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/broken:v2}
`,
			want:  "needs an annotation patch",
			parse: true,
		},
		{
			name: "grouped that changes no revision",
			event: `      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/runtime:v1, annotations: {engine: {example.com/rev: v2}}}
      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/runtime:v1, annotations: {engine: {example.com/rev: v2}}}
`,
			want: "changes neither a runner nor the annotations",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := pushWalk
			if tc.walk != "" {
				walk = tc.walk
			}
			if tc.parse {
				if _, err := Parse([]byte(walk+tc.event), Vocabulary{}); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("got %v, want a refusal that says %q", err, tc.want)
				}
				return
			}
			if _, err := runWalk(t, walk+tc.event, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want a refusal that says %q", err, tc.want)
			}
		})
	}
}

func TestGroupedPushKeepsPodsForAnAnnotationChange(t *testing.T) {
	const walk = `scenario: grouped-push-keeps-serving-pods
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1}
    components:
      engine: {replicas: 2, updateStrategy: {type: InPlaceOnly}}
  replicas:
    engine: {nodeName: node-a}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revisionWithAnnotations: {component: engine, image: registry.example.com/runtime:v1, annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	before, published, done := views[0], views[2], views[3]
	if got := len(before.Pods[engine]); got != 2 {
		t.Fatalf("the service starts with %d engine pods, want 2", got)
	}
	for _, pod := range before.Pods[engine] {
		if pod.Spec.NodeName != "node-a" || !isReady(pod) {
			t.Fatalf("%s must be Ready on node-a before the service write", pod.Name)
		}
	}
	checkAnnotationPods(t, engine, published.Replicas[engine].Status.UpdateRevision, before, published, done)
}

func checkGangPushOnTheRunningRevision(t *testing.T) {
	const declaration = "image: example.com/engine:v1, env: [{name: SERVICE, value: '{{.Name}}'}]"
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, "+declaration+",", 1)
	inherited := strings.Replace(seed, "image: example.com/engine:v1, ", "", 1)
	const tick = "  - tick: 2\n    events:\n"
	const another = "\n      - "
	const rollback = "      - member.rollback: {component: engine}\n"
	for _, tc := range []struct {
		name, seed, edit string
		generations      int64
	}{
		{"same runner", seed, "spec.revision[new]: {component: engine, " + declaration + "}", 0},
		{"same rendered environment", seed, "spec.revisionWithAnnotations: {component: engine, env: [{name: SERVICE, value: svc-a}], annotations: {engine: {}}}", 1},
		{"unchanged pairing protocol", inherited, "spec.pairingProtocol: {protocol: null}", 1},
		{"restore annotations", inherited, "spec.templateAnnotations: {annotations: {engine: {release: two}}}" + another +
			"spec.templateAnnotations: {annotations: {engine: {release: null}}}", 2},
		{"restore runtime", inherited, "replica.targetBumped[runtime]: {component: engine, image: example.com/runtime:v2}" + another +
			"replica.targetBumped[runtime]: {component: engine, image: example.com/runtime:v1}", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := tc.seed + tick + "      - " + tc.edit + "\n"
			views := recreateViews(t, walk+"  - tick: 3\n")
			engine := v1beta1.EngineComponent
			before, after := views[0], views[2]
			if after.Service.Generation != before.Service.Generation+tc.generations ||
				after.Replicas[engine].Status.UpdateRevision != before.Replicas[engine].Status.CurrentRevision {
				t.Fatal("the service must save the declaration and keep the gang on its running revision")
			}
			_, err := runWalk(t, walk+rollback, nil)
			if err == nil || !strings.Contains(err.Error(), "targets its current revision already") {
				t.Errorf("both gang templates still match the running revision, rollback returned %v", err)
			}
		})
	}
	for _, edit := range []string{
		"spec.revision[new]: {component: engine, image: example.com/engine:v2}",
		"spec.revisionWithAnnotations: {component: engine, image: example.com/engine:v2, annotations: {engine: {}}}",
	} {
		if _, err := runWalk(t, seed+tick+"      - "+edit+"\n"+rollback, nil); err != nil {
			t.Errorf("the operator can roll back a request for version 2 before the replica runs: %v", err)
		}
	}
}

func checkCombinedGangPush(t *testing.T) {
	seed := strings.Replace(runtimeGang, "restartPolicy: None}", "restartPolicy: None, annotations: {release: same}, env: [{name: SERVICE, value: '{{.Name}}'}]}\n      decoder: {replicas: 1}", 1)
	for _, tc := range []struct{ name, events, refusal string }{
		{"decoder edit", `      - spec.revisionWithAnnotations: {component: decoder, image: example.com/decoder:v2, annotations: {engine: {release: same}}}
      - member.rollback: {component: engine}
`, "targets its current revision already"},
		{"same declaration", `      - spec.revisionWithAnnotations: {component: engine, env: [{name: SERVICE, value: '{{.Name}}'}], annotations: {engine: {release: same}}}
`, "changes neither a runner nor the annotations"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, seed+"  - tick: 2\n    events:\n"+tc.events, nil)
			if err == nil || !strings.Contains(err.Error(), tc.refusal) {
				t.Fatalf("got %v, want %q", err, tc.refusal)
			}
		})
	}
}

const pushEventWalk = `scenario: one-runner-and-three-annotation-patches
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: example.com/runtime:v1}
    components:
      engine: {replicas: 1, image: example.com/runner:v1, env: [{name: MODE, value: old}]}
      decoder: {replicas: 1}
      router: {replicas: 1}
timeline:
  - tick: 1
`

// Each named component can receive its own annotations in the same service write.
func revisionPushEvent() TimelineEvent {
	return TimelineEvent{ID: RevisionWithAnnotations, Args: EventArgs{
		Component: "engine", Image: "example.com/runner:v2",
		Annotations: map[string]map[string]*string{
			"router": {}, "engine": {"release": ptr.To("two")}, "decoder": {"release": ptr.To("two")},
		},
	}}
}

// Argument errors precede reads of the component, runtime or annotation patches.
func TestRevisionPushRequiresRunnerAndPatches(t *testing.T) {
	const event = "replay: spec.revisionWithAnnotations "
	for _, test := range []struct {
		name   string
		change func(*TimelineEvent)
		want   string
	}{
		{"variant before arguments", func(e *TimelineEvent) { e.Variant, e.Args = "new", EventArgs{} }, event + "takes no variant"},
		{"component before runner", func(e *TimelineEvent) { e.Args = EventArgs{} }, event + "needs the component whose runner the push carries"},
		{"runner before patches", func(e *TimelineEvent) { e.Args = EventArgs{Component: "engine"} }, event + "needs the runner it carries: an image, an env, or an explicit null to take the image override away"},
		{"image and null before patches", func(e *TimelineEvent) { e.Args.ClearImage, e.Args.Annotations = true, nil }, event + "names an image and an explicit null together"},
		{"no patches", func(e *TimelineEvent) { e.Args.Annotations = nil }, event + "needs an annotation patch for at least one service component"},
		{"undeclared runner", func(e *TimelineEvent) { e.Args.Component = "missing" }, `replay: component "missing" is not declared by the service`},
		{"clear without a runtime", func(e *TimelineEvent) { e.Args.ClearImage, e.Args.Image = true, "" },
			"replay: spec.revisionWithAnnotations: the service names no runtime to render the template once the override is gone; declare initial.service.runtime"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, pushEventWalk)
			d.runtime = nil
			event := revisionPushEvent()
			test.change(&event)
			checkEventResult(t, d, event, "", test.want)
		})
	}
}

// Only a rendered field that contributes to a pod revision makes a repeated push eligible.
func TestRevisionPushChecksEachPatchedComponent(t *testing.T) {
	const unchanged = "replay: spec.revisionWithAnnotations changes neither a runner nor the annotations that define a pod revision"
	invalid := strings.Repeat("a", 64)
	for _, test := range []struct {
		name, component string
		patch           map[string]*string
		departed        bool
		want            string
	}{
		{"unknown patch", "missing", nil, false, `replay: component "missing" is not declared by the service`},
		{"departed component", "decoder", nil, true, "replay: spec.templateAnnotations: decoder has left OMENative, so it has no replica to roll"},
		{"wrong deployment mode", "decoder", map[string]*string{constants.DeploymentMode: ptr.To("other")}, false,
			`replay: spec.templateAnnotations: decoder selects deployment mode "other", so its OMENative replica cannot roll`},
		{"invalid annotation", "decoder", map[string]*string{invalid: ptr.To("two")}, false, fmt.Sprintf(
			"replay: spec.templateAnnotations: %s", apivalidation.ValidateAnnotations(map[string]string{invalid: "two"}, field.NewPath("spec", "decoder", "annotations")).ToAggregate())},
		{"unchanged runner and annotations", "engine", nil, false, unchanged},
		{"excluded annotation", "engine", map[string]*string{constants.PlacementExecution: ptr.To("two")}, false, unchanged},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, pushEventWalk)
			event := revisionPushEvent()
			event.Args.Image = d.service.Components["engine"].Image
			event.Args.Annotations = map[string]map[string]*string{test.component: test.patch}
			d.departed[v1beta1.ComponentType(test.component)] = test.departed
			checkEventResult(t, d, event, "", test.want)
		})
	}
}

type refusedServiceWrite struct{ client.Client }

// A failed update leaves the stored service at the generation the driver read.
func (refusedServiceWrite) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return errors.New("write refused")
}

// A refused push retains the edits that preceded the failure, in component name order.
func TestRevisionPushKeepsWritesInOrder(t *testing.T) {
	const renderError = `failed to replace placeholders in container: template: container-tmpl:1: function "unknown" not defined`
	for _, test := range []struct {
		name, badTarget, want  string
		saved, engine, decoder bool
	}{
		{"later patch fails", "missing", `replay: component "missing" is not declared by the service`, false, false, false},
		{"service read fails", "service", "replay: read service: read refused", false, false, false},
		{"service update fails", "update", "replay: write service spec: write refused", false, false, false},
		{"primary render fails", "engine", renderError, true, false, false},
		{"second render fails", "decoder", renderError, true, true, false},
		{"last render fails", "router", renderError, true, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, pushEventWalk)
			event := revisionPushEvent()
			event.Args.Annotations["router"]["release"] = ptr.To("two")
			switch test.badTarget {
			case "missing":
				event.Args.Annotations["missing"] = nil
			case "service":
				refuseEventRead(d, &v1beta1.InferenceService{}, 1)
			case "update":
				d.cluster.cli = refusedServiceWrite{d.cluster.cli}
			default:
				c := v1beta1.ComponentType(test.badTarget)
				runner := d.runtime.live[c]
				runner.Args = []string{"{{unknown}}"}
				d.runtime.live[c] = runner
			}
			checkEventResult(t, d, event, "", test.want)
			if d.service.Components["engine"].Image != event.Args.Image || d.service.Components["decoder"].Annotations["release"] != "two" ||
				(d.service.Components["router"].Annotations["release"] == "two") != (test.badTarget != "missing") {
				t.Fatal("the staged runner and sorted patches do not match the point at which the push failed")
			}
			live, err := d.liveService(t.Context())
			if err != nil || (live.Generation == 2) != test.saved {
				t.Fatalf("service after refusal = %v, error %v", live, err)
			}
			engine, decoder := d.members[v1beta1.EngineComponent], d.members[v1beta1.DecoderComponent]
			if (engine.pendingTarget != nil) != test.engine || (decoder.pendingTarget != nil) != test.decoder ||
				engine.templateEdited != test.saved || d.members[v1beta1.RouterComponent].pendingTarget != nil {
				t.Fatal("the requested versions do not match the components processed before the failure")
			}
		})
	}
}

type revisionPushCase struct {
	name, image             string
	clear, drift, priorEdit bool
	environment             []corev1.EnvVar
	patchRunner             bool
	wantImage, projection   string
}

// The event detail names every patch in order and the projection delay of the pushed runner.
func TestRevisionPushRecordsTheEffectiveRunner(t *testing.T) {
	const currentImage, nextImage = "example.com/runner:v1", "example.com/runner:v2"
	const afterProjection = " projection=after-projection"
	for _, test := range []revisionPushCase{
		{name: "image and two annotation changes", image: nextImage, patchRunner: true, wantImage: nextImage, projection: afterProjection},
		{name: "image and environment together", image: nextImage, environment: []corev1.EnvVar{{Name: "MODE", Value: "new"}},
			wantImage: nextImage, projection: afterProjection},
		{name: "runner annotations alone", image: currentImage, patchRunner: true, wantImage: currentImage, projection: afterProjection},
		{name: "other component alone", image: currentImage, wantImage: currentImage},
		{name: "clear override", clear: true, patchRunner: true, wantImage: "example.com/runtime:v1", projection: afterProjection},
		{name: "clear environment", priorEdit: true, environment: []corev1.EnvVar{}, wantImage: currentImage, projection: afterProjection},
		{name: "runtime waits for sync", image: nextImage, drift: true, wantImage: nextImage, projection: " projection=after-sync"},
	} {
		t.Run(test.name, test.check)
	}
}

// A push uses the service's protocol for the runner and preserves the decoder's requested protocol.
func (test revisionPushCase) check(t *testing.T) {
	d := driverAfterWalk(t, pushEventWalk)
	event := revisionPushEvent()
	engine := d.members[v1beta1.EngineComponent]
	d.service.PairingProtocol = ptr.To("pair-v2")
	decoder := d.members[v1beta1.DecoderComponent]
	peer := *decoder.desired
	peer.image, peer.protocol = "example.com/peer:v1", "pair-v1"
	decoder.desired = &peer
	// An unchanged router keeps its version even if its next runner would fail to render.
	routerRunner := d.runtime.live[v1beta1.RouterComponent]
	routerRunner.Args = []string{"{{unknown}}"}
	d.runtime.live[v1beta1.RouterComponent] = routerRunner
	engine.templateEdited = test.priorEdit
	if test.drift {
		d.runtime.autoSync = ptr.To(false)
		d.runtime.live[engine.component] = corev1.Container{Image: test.image}
	}
	event.Args.Image, event.Args.ClearImage, event.Args.Env = test.image, test.clear, slices.Clone(test.environment)
	if !test.patchRunner {
		delete(event.Args.Annotations["engine"], "release")
	}
	wantEnv := []corev1.EnvVar{{Name: "MODE", Value: "old"}}
	if test.environment != nil {
		wantEnv = test.environment
	}
	clearDetail := ""
	if test.clear {
		clearDetail = " override=removed"
	}
	detail := "component=engine image=" + test.wantImage + clearDetail + " annotations=decoder,engine,router" + test.projection + " generation=2"
	checkEventResult(t, d, event, detail, "")
	test.checkRequestedVersions(t, d, peer, wantEnv)
}

// A changed runner waits for its requested version. An annotation edit on a peer keeps that peer's runner.
func (test revisionPushCase) checkRequestedVersions(t *testing.T, d *driver, peer memberVersion, wantEnv []corev1.EnvVar) {
	t.Helper()
	engine := d.members[v1beta1.EngineComponent]
	if engine.templateEdited != (test.priorEdit || test.patchRunner) || (engine.pendingTarget != nil) != (test.projection != "") || engine.desired.image != test.wantImage {
		t.Fatalf("runner after push: edited=%t pending=%v desired=%v", engine.templateEdited, engine.pendingTarget, engine.desired)
	}
	component := d.service.Components["engine"]
	if !component.singleRunner || (component.Image == "") != test.clear || !apiequality.Semantic.DeepEqual(component.Env, wantEnv) {
		t.Fatalf("engine runner after push: %+v", component)
	}
	if test.projection != "" && !apiequality.Semantic.DeepEqual(engine.desired.env, wantEnv) {
		t.Fatalf("requested runner environment = %v, want %v", engine.desired.env, wantEnv)
	}
	decoder := d.members[v1beta1.DecoderComponent]
	if !decoder.templateEdited || decoder.pendingTarget != decoder.desired || d.members[v1beta1.RouterComponent].pendingTarget != nil {
		t.Fatal("only the decoder's annotation patch should move another component")
	}
	if decoder.desired.image != peer.image || decoder.desired.protocol != peer.protocol {
		t.Fatal("an annotation patch must keep the decoder's requested image and pairing protocol")
	}
	if test.projection != "" && (engine.pendingTarget != engine.desired || engine.desired.protocol != "pair-v2") {
		t.Fatal("the runner must request the service's pairing protocol and wait for that version")
	}
}

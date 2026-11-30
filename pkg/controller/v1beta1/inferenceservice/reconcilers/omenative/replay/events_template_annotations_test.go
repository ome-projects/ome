package replay

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

const templateEditWalk = `scenario: edit-serving-templates
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    annotations: {owner: team-a}
    components:
      engine: {replicas: 2, updateStrategy: {type: InPlaceIfPossible}}
      decoder: {replicas: 1, updateStrategy: {type: RecreatePod}}
      router: {replicas: 1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
`

func TestTemplateAnnotationsRollTwoMembersWithOneWrite(t *testing.T) {
	const events = `      - spec.templateAnnotations: {annotations: {engine: {release: two}, decoder: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 10s
      - ir.converged: {component: engine}
      - ir.converged: {component: decoder}
`
	var views []TickView
	_, err := runWalk(t, templateEditWalk+events, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	before, edit, published, done := views[0], views[1], views[2], views[3]
	wantSpec := before.Service.Spec.DeepCopy()
	want := map[string]string{"release": "two"}
	wantSpec.Engine.Annotations, wantSpec.Decoder.Annotations = want, want
	if edit.Service.Generation != before.Service.Generation+1 || !apiequality.Semantic.DeepEqual(edit.Service.Spec, *wantSpec) ||
		!maps.Equal(edit.Service.Annotations, before.Service.Annotations) {
		t.Fatalf("one template edit should change only the two annotation maps in generation %d: %+v", before.Service.Generation+1, edit.Service)
	}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		next := checkAnnotationRevision(t, c, want, before, edit, published)
		if done.Replicas[c].Status.CurrentRevision != next {
			t.Fatalf("%s did not promote %s", c, next)
		}
		checkAnnotationPods(t, c, next, before, published, done)
	}
	router := v1beta1.RouterComponent
	if !apiequality.Semantic.DeepEqual(before.Replicas[router].Spec, done.Replicas[router].Spec) ||
		done.Pods[router][0].UID != before.Pods[router][0].UID || done.Replicas[router].Status.UpdateRevision != before.Replicas[router].Status.UpdateRevision {
		t.Error("the router should keep its template, pod and revision")
	}
}

func checkAnnotationRevision(t *testing.T, c v1beta1.ComponentType, want map[string]string, before, edit, published TickView) string {
	t.Helper()
	oldIR := before.Replicas[c]
	old := oldIR.Status.CurrentRevision
	projected := edit.Replicas[c]
	template := projected.Spec.Runners[0].Template
	if !maps.Equal(template.Annotations, want) || !apiequality.Semantic.DeepEqual(template.Spec, oldIR.Spec.Runners[0].Template.Spec) ||
		projected.Status.UpdateRevision != old || len(edit.Revisions) != len(before.Revisions) {
		t.Fatalf("%s should project the annotation before publishing a revision: %+v", c, projected)
	}
	next := published.Replicas[c].Status.UpdateRevision
	if old == "" || next == "" || next == old || published.Replicas[c].Status.CurrentRevision != old {
		t.Fatalf("%s projected %q, then published current %q and target %q", c, old, published.Replicas[c].Status.CurrentRevision, next)
	}
	for _, cr := range published.Revisions {
		if cr.Name != next {
			continue
		}
		data, err := revision.PayloadFromControllerRevision(cr)
		if err != nil || data == nil || data.PodMeta == nil || !maps.Equal(data.PodMeta.Annotations, want) || !apiequality.Semantic.DeepEqual(data.PodSpec, &template.Spec) {
			t.Fatalf("%s stored the wrong template: %+v, %v", next, data, err)
		}
		return next
	}
	t.Fatalf("%s has no stored target revision %s", c, next)
	return ""
}

func checkAnnotationPods(t *testing.T, c v1beta1.ComponentType, next string, before, published, done TickView) {
	t.Helper()
	if len(published.Pods[c]) != len(before.Pods[c]) || len(done.Pods[c]) != len(before.Pods[c]) {
		t.Fatalf("%s changed its pod count during publication or convergence", c)
	}
	for i, pod := range done.Pods[c] {
		original := before.Pods[c][i]
		if _, ok := published.Pods[c][i].Annotations["release"]; ok || published.Pods[c][i].UID != original.UID {
			t.Fatalf("publishing the target changed an old pod: %+v", published.Pods[c][i])
		}
		if pod.Annotations["release"] != "two" || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(next) ||
			!apiequality.Semantic.DeepEqual(original.Spec, pod.Spec) || !isReady(pod) {
			t.Fatalf("%s failed to serve the new annotations on the original spec: %+v", pod.Name, pod)
		}
		if (pod.UID == original.UID) != (c == v1beta1.EngineComponent) {
			t.Errorf("%s pod UID was %q and is %q", pod.Name, original.UID, pod.UID)
		}
		if c == v1beta1.EngineComponent && !apiequality.Semantic.DeepEqual(original.Status.ContainerStatuses, pod.Status.ContainerStatuses) {
			t.Errorf("patching %s restarted its runner: %+v", pod.Name, pod.Status.ContainerStatuses)
		}
	}
}

func TestTemplateAnnotationsRefuseInvalidEdits(t *testing.T) {
	for _, tc := range []struct{ name, event, reason string }{
		{"missing patch", "spec.templateAnnotations", "needs an annotation patch"},
		{"variant", "spec.templateAnnotations[new]: {annotations: {engine: {release: two}}}", "takes no variant"},
		{"unknown component", "spec.templateAnnotations: {annotations: {worker: {release: two}}}", "not declared"},
		{"departed component", "spec.modeSwitch: {component: engine}\n      - spec.templateAnnotations: {annotations: {engine: {release: two}}}", "has left OMENative"},
		{"another deployment mode", "spec.templateAnnotations: {annotations: {engine: {ome.io/deploymentMode: RawDeployment}}}", "replica cannot roll"},
		{"invalid key", "spec.templateAnnotations: {annotations: {engine: {'bad key': two}}}", "Invalid value"},
		{"annotations too large", "spec.templateAnnotations: {annotations: {engine: {release: " + strings.Repeat("x", apivalidation.TotalAnnotationSizeLimitB) + "}}}", "Too long"},
		{"no revision change", "spec.templateAnnotations: {annotations: {engine: {release: null}}}", "does not change"},
		{"excluded key", "spec.templateAnnotations: {annotations: {engine: {ome.io/rollout-paused: 'true'}}}", "does not change"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(templateEditWalk+"      - "+tc.event+"\n"), Vocabulary{})
			if err == nil {
				_, err = Run(context.Background(), s, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got %v, want a refusal explaining %q", err, tc.reason)
			}
		})
	}
}

func TestTemplateAnnotationsClearOneTemplate(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas:", "engine: {annotations: {release: first}, replicas:", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: null}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	before, edit, done := views[0], views[1], views[3]
	engine := v1beta1.EngineComponent
	if edit.Service.Generation != before.Service.Generation+1 || len(edit.Service.Spec.Engine.Annotations) != 0 ||
		len(edit.Replicas[engine].Spec.Runners[0].Template.Annotations) != 0 || before.Service.Spec.Engine.Annotations["release"] != "first" {
		t.Fatal("clearing the engine template should remove its declared annotation in one write")
	}
	for i, pod := range done.Pods[engine] {
		want := maps.Clone(before.Pods[engine][i].Annotations)
		delete(want, "release")
		if !maps.Equal(pod.Annotations, want) || pod.UID != before.Pods[engine][i].UID ||
			pod.Labels[query.LabelRevisionHash] == before.Pods[engine][i].Labels[query.LabelRevisionHash] {
			t.Fatalf("%s kept the wrong annotations, identity or revision: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsMergeAndReturnToTheFirstRevision(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2,", "engine: {annotations: {keep: here, color: blue}, replicas: 2,", 1)
	walk = strings.Replace(walk, "  config:", `  replicas:
    engine:
      pods:
        - {index: 0, ordinal: 1, ready: true, serving: true}
        - {index: 1, ordinal: 1, ready: true, serving: true}
  config:`, 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {color: green, temporary: ""}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 5
    events:
      - spec.templateAnnotations: {annotations: {engine: {color: blue, temporary: null}}}
  - tick: 6
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	pods, err := d.memberPods(ctx, d.members[engine])
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		pod.Annotations["external"] = "keep"
		pod.Spec.NodeName = "node-a"
		if err := d.cluster.cli.Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	original, partly, done := views[0], views[3], views[6]
	if was, now := original.Replicas[engine].Status.CurrentRevision, done.Replicas[engine].Status.CurrentRevision; was == "" || was != now ||
		len(done.Revisions) != len(original.Revisions)+1 {
		t.Fatalf("returning to the first template should reuse revision %s, got %s and %d revisions", was, now, len(done.Revisions))
	}
	for i, pod := range partly.Pods[engine] {
		was, now := original.Pods[engine][i], done.Pods[engine][i]
		want := maps.Clone(was.Annotations)
		if i == 1 {
			want["color"], want["temporary"] = "green", ""
		}
		if !maps.Equal(pod.Annotations, want) || !maps.Equal(now.Annotations, was.Annotations) || was.Annotations["external"] != "keep" ||
			pod.UID != was.UID || now.UID != was.UID || now.Spec.NodeName != "node-a" || !apiequality.Semantic.DeepEqual(was.Spec, now.Spec) ||
			!apiequality.Semantic.DeepEqual(was.Status.ContainerStatuses, now.Status.ContainerStatuses) {
			t.Errorf("pod %d across the edit and its return: %v, %v, %v", i, was, pod, now)
		}
	}
}

func TestTemplateAnnotationsRejectTheWholeWrite(t *testing.T) {
	s, err := Parse([]byte(templateEditWalk+"      - ctrl.resync\n"), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	before, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev := TimelineEvent{}
	if err := ev.UnmarshalJSON([]byte(`{"spec.templateAnnotations":{"annotations":{"decoder":{"release":"two"},"worker":{"release":"two"}}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, ev); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Fatalf("expected a refusal for the unknown component, got %v", err)
	}
	after, err := d.liveService(ctx)
	if err != nil || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) || before.Generation != after.Generation {
		t.Fatalf("the rejected edit changed generation %d or its spec: %+v, %v", before.Generation, after, err)
	}
	projected := d.isvcSpec()
	if !apiequality.Semantic.DeepEqual(before.Spec, projected) {
		t.Error("the next service write would include part of the rejected edit")
	}
}

func TestTemplateAnnotationsLandOneBatchAfterAnother(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2,", "engine: {replicas: 4,", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 3}
  - tick: 5
    events:
      - ir.straggling: {component: engine, trailing: 2}
  - tick: 6
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	before := views[0]
	old := before.Replicas[engine].Status.CurrentRevision
	for i, want := range []int32{1, 2, 3, 4} {
		v := views[3+i]
		status := v.Replicas[engine].Status
		var patched int32
		for j, pod := range v.Pods[engine] {
			if pod.UID != before.Pods[engine][j].UID {
				t.Fatalf("tick %d replaced pod %s", v.Tick, pod.Name)
			}
			if pod.Annotations["release"] == "two" {
				patched++
			}
		}
		current := old
		if want == 4 {
			current = status.UpdateRevision
		}
		if patched != want || status.UpdatedReplicas != want || status.CurrentRevision != current {
			t.Fatalf("tick %d: %d pods patched, %d Instances updated, current %s; want %d, %d and %s",
				v.Tick, patched, status.UpdatedReplicas, status.CurrentRevision, want, want, current)
		}
	}
}

func TestTemplateAnnotationsSurviveAnImagePush(t *testing.T) {
	const events = `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
  - tick: 5
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 6
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, templateEditWalk+events, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	patched, pushed, done := views[3], views[4], views[6]
	if pushed.Service.Spec.Engine.Annotations["release"] != "two" || pushed.Replicas[engine].Spec.Runners[0].Template.Annotations["release"] != "two" {
		t.Fatalf("the image push dropped the template annotation: %+v", pushed.Service.Spec.Engine.Annotations)
	}
	for i, pod := range done.Pods[engine] {
		if pod.Annotations["release"] != "two" || pod.UID == patched.Pods[engine][i].UID || pod.Spec.Containers[0].Image != "registry.example.com/runtime:v2" {
			t.Fatalf("%s should be a new pod on the new image with the annotation: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsRollBack(t *testing.T) {
	engine := v1beta1.EngineComponent
	const edit = "      - spec.templateAnnotations: {annotations: {engine: {release: two}}}\n"
	for _, tc := range []struct {
		name, events string
		// waits is true when the replica names the first revision only after the pass has projected it.
		waits bool
	}{
		{"the edit alone", edit, true},
		{"the edit with an image push", edit + "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n", false},
		{"the edit with an environment change", edit + "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, env: [{name: MODE, value: debug}]}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := templateEditWalk + tc.events + `  - tick: 3
  - tick: 4
    events:
      - member.rollback: {component: engine}
  - tick: 5
`
			var views []TickView
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			before, published, back, settled := views[0], views[2], views[3], views[4]
			first := before.Replicas[engine].Status.CurrentRevision
			next := published.Replicas[engine].Status.UpdateRevision
			if next == first || len(back.Service.Spec.Engine.Annotations) != 0 || back.Service.Generation <= published.Service.Generation {
				t.Fatalf("the rollback should write the first annotations back in a new generation: %+v", back.Service.Spec.Engine.Annotations)
			}
			want := first
			if tc.waits {
				want = next
			}
			if got := back.Replicas[engine].Status.UpdateRevision; got != want {
				t.Fatalf("in the pass of the rollback the replica names %s, want %s", got, want)
			}
			if got := settled.Replicas[engine].Status.UpdateRevision; got != first {
				t.Fatalf("after the rollback the replica names %s, want the first revision %s", got, first)
			}
			for i, pod := range settled.Pods[engine] {
				if _, ok := pod.Annotations["release"]; ok || pod.UID != before.Pods[engine][i].UID {
					t.Fatalf("the rollback touched %s before any batch landed: %+v", pod.Name, pod.ObjectMeta)
				}
			}
		})
	}
}

func TestTemplateAnnotationsInPlaceOnlyKeepsThePods(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "type: InPlaceIfPossible", "type: InPlaceOnly", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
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
	for i, pod := range views[3].Pods[engine] {
		if pod.UID != views[0].Pods[engine][i].UID || pod.Annotations["release"] != "two" {
			t.Fatalf("%s should keep its UID and take the annotation: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsNameARevisionThatSharesItsImage(t *testing.T) {
	walk := templateEditWalk + `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
`
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	engine := v1beta1.EngineComponent
	first := views[0].Replicas[engine].Status.CurrentRevision
	lose := func(image string) error {
		ev := TimelineEvent{}
		if err := ev.UnmarshalJSON([]byte(`{"member.capacityLost":{"component":"engine","index":0,"image":"` + image + `"}}`)); err != nil {
			t.Fatal(err)
		}
		return d.apply(ctx, ev)
	}
	if err := lose("registry.example.com/runtime:v1"); err == nil || !strings.Contains(err.Error(), "name the ControllerRevision") {
		t.Fatalf("an image that two revisions share should be refused, got %v", err)
	}
	if err := lose(first); err != nil {
		t.Fatalf("the first revision's name should select its pod: %v", err)
	}
	for _, p := range d.members[engine].pods {
		if (p.index == 0) == p.ready {
			t.Fatalf("only the pod of Instance 0, on the first revision, should be out of readiness: %+v", p)
		}
	}
}

func TestTemplateAnnotationsMoveAnOpenSurgeToTheNewRevision(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2, updateStrategy: {type: InPlaceIfPossible}}",
		"engine: {replicas: 3, updateStrategy: {type: SurgeThenDrain}}", 1)
	walk += `      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 2}
  - tick: 4
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 5
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	surging, named := views[2].Replicas[engine].Status, views[4].Replicas[engine].Status
	if surging.InstanceStatuses[2].TargetRevision != surging.UpdateRevision || named.UpdateRevision == surging.UpdateRevision {
		t.Fatalf("the surge should open on %s and the edit should name another revision, got %s", surging.UpdateRevision, named.UpdateRevision)
	}
	for _, row := range named.InstanceStatuses {
		if row.TargetRevision != "" && row.TargetRevision != named.UpdateRevision {
			t.Errorf("Instance %d still aims at %s after the replica named %s", row.Index, row.TargetRevision, named.UpdateRevision)
		}
		if row.Operation != nil && row.Operation.TargetRevision != named.UpdateRevision {
			t.Errorf("the open attempt of Instance %d still aims at %s after the replica named %s", row.Index, row.Operation.TargetRevision, named.UpdateRevision)
		}
	}
}

func TestTemplateAnnotationsKeepTheDeletingPodBesideASurge(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1,", "replicas: 1, updateStrategy: {type: SurgeThenDrain},", 1)
	walk += `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 4
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 5
  - tick: 6
    events:
      - clock.advance: 5s
      - ir.converged: {component: engine}
  - tick: 7
    events:
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 8
    events:
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 9
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old := views[2].Pods[engine][0]
	if old.DeletionTimestamp == nil || old.DeletionGracePeriodSeconds == nil || *old.DeletionGracePeriodSeconds != 30 || !isReady(old) {
		t.Fatalf("the old pod must be Ready with 30 seconds of grace, got %+v", old)
	}
	for _, v := range views[2:6] {
		status := v.Replicas[engine].Status
		row := engineRow(t, v, 0)
		if status.ReadyReplicas != 1 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 ||
			row.PodCount != 2 || row.AvailablePodCount != 1 || row.ServingPodCount != 1 {
			t.Fatalf("tick %d: Ready, available, serving replicas = %d, %d, %d. Listed, available, serving pods = %d, %d, %d",
				v.Tick, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas, row.PodCount, row.AvailablePodCount, row.ServingPodCount)
		}
		if len(v.Pods[engine]) != 2 || !apiequality.Semantic.DeepEqual(old, v.Pods[engine][0]) {
			t.Fatalf("tick %d: the old pod changed during its grace period", v.Tick)
		}
	}
	landed := views[5].Replicas[engine].Status
	if engineRow(t, views[5], 0).Phase != v1beta1.OMENativeInstanceReady || landed.CurrentRevision != landed.UpdateRevision {
		t.Error("the serving peer completed the roll while the old pod was deleting")
	}
	serving := views[5].Pods[engine][1]
	hash := query.RevisionHashFromControllerRevisionName(views[4].Replicas[engine].Status.UpdateRevision)
	if serving.Annotations["release"] != "two" || serving.Labels[query.LabelRevisionHash] != hash || !isReady(serving) ||
		serving.UID == views[2].Pods[engine][1].UID || serving.DeletionTimestamp != nil {
		t.Errorf("expected a fresh serving pod on the annotated revision, got %+v", serving)
	}
	final := views[6].Pods[engine]
	if len(final) != 1 || final[0].UID != serving.UID {
		t.Error("removing the old pod should leave its serving peer")
	}
	repair := views[8].Pods[engine]
	if views[7].Pods[engine][0].DeletionTimestamp == nil || len(repair) != 1 || repair[0].UID == serving.UID ||
		repair[0].DeletionTimestamp != nil || repair[0].Labels[query.LabelRevisionHash] != hash || !isReady(repair[0]) {
		t.Error("a later repair on the settled revision should finish with one fresh Ready pod")
	}
}

func TestTemplateAnnotationsWaitForADeletingPodWithNoReplacement(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1,", "replicas: 1, updateStrategy: {type: InPlaceOnly},", 1)
	walk += `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0}
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 4
  - tick: 5
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old, done := views[1], views[4]
	status := done.Replicas[engine].Status
	if old.Pods[engine][0].DeletionTimestamp == nil || isReady(old.Pods[engine][0]) ||
		!apiequality.Semantic.DeepEqual(old.Pods[engine], done.Pods[engine]) {
		t.Fatal("the unready pod must keep its revision, UID and deletion deadline")
	}
	if status.UpdateRevision == old.Replicas[engine].Status.UpdateRevision ||
		engineRow(t, done, 0).RunningRevision != engineRow(t, old, 0).RunningRevision ||
		status.ReadyReplicas != 0 || status.AvailableReplicas != 0 || status.ServingReplicas != 0 {
		t.Fatalf("a deleting pod with no replacement cannot serve the edited template: %+v", status)
	}
}

func TestTemplateAnnotationsReplaceAPodOnItsRevisionImage(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: example.com/runner:other}
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, podImageScenario()+ticks, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old, fresh := views[2].Pods[engine][0], views[3].Pods[engine][0]
	template := views[3].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
	if old.Status.ContainerStatuses[0].Image != "example.com/runner:other" || old.Spec.Containers[0].Image == template {
		t.Fatal("the old runner must be running the image written directly to its pod")
	}
	if fresh.UID == old.UID || fresh.Annotations["release"] != "two" || fresh.Spec.Containers[0].Image != template ||
		fresh.Status.ContainerStatuses[0].Image != template || fresh.Status.ContainerStatuses[0].RestartCount != 0 {
		t.Fatalf("the replacement must request and report %q on its first run, got %+v", template, fresh)
	}
}

func TestPodImageOnAnInstanceThatTakesAnInPlacePatch(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: example.com/runner:other}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 2s
      - ir.converged: {component: engine}
`
	start := strings.Replace(podImageScenario(), "replicas: 1,", "replicas: 1, updateStrategy: {type: InPlaceIfPossible},", 1)
	for _, tc := range []struct {
		name, before, after string
		restarts            int32
	}{
		{name: "image request pending"},
		{name: "written image running", before: "      - pod.canaryRestarted[primary]: {component: engine, index: 0}\n", restarts: 2},
		{name: "image written after the batch", after: "      - pod.image: {component: engine, index: 0, image: example.com/runner:other}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(start+ticks, "  - tick: 2", tc.before+"  - tick: 2", 1) + tc.after
			var views []TickView
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			engine := v1beta1.EngineComponent
			original, done := views[2].Pods[engine][0], views[3].Pods[engine][0]
			template := views[3].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
			request := template
			generation := original.Generation + 1
			if tc.after != "" {
				request = original.Spec.Containers[0].Image
				generation++
			}
			status := done.Status.ContainerStatuses[0]
			if original.Spec.Containers[0].Image != "example.com/runner:other" || done.UID != original.UID ||
				done.Generation != generation || done.Annotations["release"] != "two" || done.Spec.Containers[0].Image != request ||
				status.Image != template || status.RestartCount != tc.restarts {
				t.Fatalf("pod %s requests %s and runs %s after %d restarts, want %s, %s and %d",
					done.UID, done.Spec.Containers[0].Image, status.Image, status.RestartCount, request, template, tc.restarts)
			}
		})
	}
}

func TestRollbackWaitsForTheReplicaToReceiveItsImageAndProbe(t *testing.T) {
	walk := templateEditWalk + `      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - spec.templateAnnotations: {readinessProbes: {engine: {exec: {command: ['false']}}}}
  - tick: 4
  - tick: 5
    events:
      - member.rollback: {component: engine}
  - tick: 6
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	initial, pushed := views[0].Replicas[engine], views[3].Replicas[engine]
	restored, published := views[4].Replicas[engine], views[5].Replicas[engine]
	require.NotEqual(t, initial.Status.UpdateRevision, pushed.Status.UpdateRevision)
	require.Equal(t, initial.Spec.Runners[0].Template.Spec.Containers[0], restored.Spec.Runners[0].Template.Spec.Containers[0])
	require.Equal(t, pushed.Status.UpdateRevision, restored.Status.UpdateRevision)
	require.Equal(t, initial.Status.UpdateRevision, published.Status.UpdateRevision)
}

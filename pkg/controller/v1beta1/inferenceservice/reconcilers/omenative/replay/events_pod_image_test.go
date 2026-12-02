package replay

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestPodImageWritesOnlyTheNamedRunner(t *testing.T) {
	const walk = `scenario: one-pod-image
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: example.com/runner:v1}
      router: {replicas: 1, image: example.com/router:v1}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - pod.image: {component: engine, index: 1, image: example.com/runner:v2}
  - tick: 3
    events:
      - pod.image: {component: engine, index: 1, image: example.com/runner:v2}
  - tick: 4
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
  - tick: 5
    events:
      - pod.image: {component: engine, index: 1, uid: svc-a-engine-1-default-0-uid, image: example.com/runner:v1}
  - tick: 6
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	engine, router := v1beta1.EngineComponent, v1beta1.RouterComponent
	first := views[0]
	original := first.Pods[engine][1]
	if original.UID == "" || original.Spec.Containers[0].Name != original.Status.ContainerStatuses[0].Name {
		t.Fatalf("the initial pod needs a UID and a status for its runner: %+v", original)
	}
	for i, v := range views[1:] {
		if !equality.Semantic.DeepEqual(v.Pods[engine][0], first.Pods[engine][0]) ||
			!equality.Semantic.DeepEqual(v.Pods[router], first.Pods[router]) ||
			!equality.Semantic.DeepEqual(v.Revisions, first.Revisions) ||
			!equality.Semantic.DeepEqual(v.Service.Spec, first.Service.Spec) || v.Service.Generation != first.Service.Generation ||
			!equality.Semantic.DeepEqual(v.Replicas[engine].Spec, first.Replicas[engine].Spec) ||
			v.Replicas[engine].Generation != first.Replicas[engine].Generation {
			t.Fatalf("tick %d changed a peer, a revision, or the desired service or replica spec", v.Tick)
		}
		pod := v.Pods[engine][1]
		prior := views[i].Pods[engine][1]
		want := prior.DeepCopy()
		switch v.Tick {
		case 2, 5:
			want.Spec.Containers[0].Image = "example.com/runner:v2"
			if v.Tick == 5 {
				want.Spec.Containers[0].Image = original.Spec.Containers[0].Image
			}
			want.Generation++
			if prior.ResourceVersion == pod.ResourceVersion {
				t.Errorf("tick %d did not publish the image write", v.Tick)
			}
			want.ResourceVersion = pod.ResourceVersion
		case 4, 6:
			cs := pod.Status.ContainerStatuses[0]
			if cs.Image != pod.Spec.Containers[0].Image || cs.RestartCount != prior.Status.ContainerStatuses[0].RestartCount+1 ||
				!cs.Ready || cs.State.Running == nil || cs.LastTerminationState.Terminated == nil {
				t.Fatalf("tick %d: unexpected restarted runner %+v", v.Tick, cs)
			}
			want.Status = pod.Status
			want.ResourceVersion = pod.ResourceVersion
		}
		if !equality.Semantic.DeepEqual(pod, want) {
			t.Fatalf("tick %d: pod = %+v, want %+v", v.Tick, pod, want)
		}
	}
}

func TestPodImageSurvivesMemberStatusPublication(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 2
    events:
      - ir.converged: {component: engine}
  - tick: 3
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: new-template}
  - tick: 5
    events:
      - ir.converged: {component: engine}
  - tick: 6
    events:
      - pod.image: {component: engine, index: 0, image: restored, uid: svc-a-engine-0-default-0-uid}
`
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		p := v.Pods[v1beta1.EngineComponent][0]
		spec, reported := "broken", "registry.example.com/runtime:v1"
		switch v.Tick {
		case 3, 4:
			reported = spec
		case 5:
			spec, reported = "new-template", "new-template"
			if p.UID == "svc-a-engine-0-default-0-uid" {
				t.Fatal("the replacement has the original UID")
			}
		}
		if p.Spec.Containers[0].Image != spec || p.Status.ContainerStatuses[0].Image != reported {
			t.Fatalf("tick %d has requested image %q and reported image %q", v.Tick, p.Spec.Containers[0].Image, p.Status.ContainerStatuses[0].Image)
		}
	})
	if err == nil || !strings.Contains(err.Error(), "has UID") {
		t.Fatalf("restoring by the original UID = %v", err)
	}
}

func TestPodImageCanSelectANewSurgePod(t *testing.T) {
	const ticks = `  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - pod.image: {component: engine, index: 0, ordinal: 1, image: example.com/runner:missing}
  - tick: 3
`
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		pods := v.Pods[v1beta1.EngineComponent]
		if len(pods) != 2 {
			t.Fatalf("tick %d has %d pods, want two", v.Tick, len(pods))
		}
		old, surge := pods[0], pods[1]
		if old.Spec.Containers[0].Image != old.Status.ContainerStatuses[0].Image ||
			surge.Spec.Containers[0].Image != "example.com/runner:missing" ||
			surge.Status.ContainerStatuses[0].Image != "example.com/runner:v2" || surge.Status.ContainerStatuses[0].Ready {
			t.Fatalf("tick %d: unexpected source or surge pod: %+v, %+v", v.Tick, old.Spec, surge)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Two revisions can carry one image. A write stays with the revision of its pod.
func TestPodImageStaysWithItsRevisionWhenAnotherCarriesTheSameImage(t *testing.T) {
	const walk = `scenario: two-revisions-one-image
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
      decoder: {replicas: 1, image: registry.example.com/runtime:v1}
      router: {replicas: 1, image: registry.example.com/runtime:v1}
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 3
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
  - tick: 4
  - tick: 5
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 6
    events:
      - ir.converged: {component: engine}
`
	const template = "registry.example.com/runtime:v1"
	_, err := runWalk(t, walk, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		pods := v.Pods[v1beta1.EngineComponent]
		written, peer := pods[0], pods[1]
		replaced, want := v.Tick == 6, "broken"
		if replaced {
			want = template
		}
		if written.Spec.Containers[0].Image != want || (written.UID != "svc-a-engine-0-default-0-uid") != replaced || peer.Spec.Containers[0].Image != template {
			t.Fatalf("tick %d: the written pod has UID %s and requests %q, and its peer requests %q", v.Tick, written.UID, written.Spec.Containers[0].Image, peer.Spec.Containers[0].Image)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodImageRefusesAnInvalidWrite(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"pod.image: {component: engine, image: app}", "needs a component and an Instance index"},
		{"pod.image: {index: 0, image: app}", "needs a component and an Instance index"},
		{"pod.image: {component: engine, index: 0}", "nonempty runner image"},
		{"pod.image: {component: engine, index: 0, image: 'app '}", "whitespace"},
		{"pod.image[x]: {component: engine, index: 0, image: app}", "takes no variant"},
		{"pod.image: {component: engine, index: 0, image: app, gone: true}", "not one of component, index, ordinal, image, uid"},
		{"pod.image: {component: decoder, index: 0, image: app}", "not declared by the service"},
		{"pod.image: {component: engine, index: 1, image: app}", "no live pod at ordinal 0"},
		{"pod.image: {component: engine, index: 0, ordinal: 1, image: app}", "no live pod at ordinal 1"},
		{"pod.image: {component: engine, index: 0, uid: original-pod, image: app}", "has UID"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			s, err := Parse([]byte(podImageScenario()+"  - tick: 1\n    events:\n      - "+tc.event+"\n"), testVocabulary())
			if err == nil {
				_, err = Run(t.Context(), s, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
	_, err := runWalk(t, scenarioHead+"  - tick: 1\n    events:\n      - pod.image: {component: engine, index: 0, image: app}\n", nil)
	if err == nil || !strings.Contains(err.Error(), "set initial.service.containerName") {
		t.Fatalf("writing a runner with a different name in status = %v", err)
	}
}

// A pod that replaces a written pod is a new pod on the template's image.
func TestPodImageLeavesWithAPodThatIsReplaced(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 2
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 3
    events:
      - pod.stableBack: {component: engine, index: 0}
  - tick: 4
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
`
	const template = "registry.example.com/runtime:v1"
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		if v.Tick < 3 {
			return
		}
		p := v.Pods[v1beta1.EngineComponent][0]
		cs := p.Status.ContainerStatuses[0]
		if p.UID == "svc-a-engine-0-default-0-uid" || p.Spec.Containers[0].Image != template || cs.Image != template || cs.RestartCount != int32(v.Tick-3) {
			t.Fatalf("tick %d: the new pod has UID %s, requests %q, reports %q and counts %d restarts", v.Tick, p.UID, p.Spec.Containers[0].Image, cs.Image, cs.RestartCount)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func podImageScenario() string {
	return strings.Replace(scenarioHead, "  service:\n", "  service:\n    containerName: ome-container\n", 1)
}

func TestPodImageSurvivesAnAnnotationBatch(t *testing.T) {
	const start = `scenario: keep-the-pod-outside-the-batch
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod}}
  replicas:
    engine:
      pods:
        - {index: 0, ordinal: 1, ready: true}
        - {index: 1, ready: true}
timeline:
  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, ordinal: 1, image: example.com/runner:other}
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 5
    events:
      - ir.converged: {component: engine}
`
	for _, strategy := range []string{"RecreatePod", "InPlaceIfPossible"} {
		t.Run(strategy, func(t *testing.T) {
			var views []TickView
			walk := strings.Replace(start, "type: RecreatePod", "type: "+strategy, 1)
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			engine := v1beta1.EngineComponent
			old, held := views[0].Pods[engine][0], views[3].Pods[engine][0]
			if old.Status.ContainerStatuses[0].Image != "example.com/runner:other" || !equality.Semantic.DeepEqual(old, held) {
				t.Fatalf("the batch changed the trailing pod from %s (%s) to %s (%s)",
					old.UID, old.Status.ContainerStatuses[0].Image, held.UID, held.Status.ContainerStatuses[0].Image)
			}
			if views[3].Pods[engine][1].Annotations["release"] != "two" {
				t.Fatal("the first batch missed its pod")
			}
			finished := views[4].Pods[engine][0]
			if (finished.UID == old.UID) != (strategy == "InPlaceIfPossible") || finished.Annotations["release"] != "two" {
				t.Fatalf("the final batch gave pod %s UID %s and release %q", finished.Name, finished.UID, finished.Annotations["release"])
			}
			template := views[4].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
			if strategy == "RecreatePod" && (finished.Spec.Containers[0].Image != template || finished.Status.ContainerStatuses[0].Image != template) {
				t.Fatalf("the replacement requests %s and reports %s, want %s", finished.Spec.Containers[0].Image, finished.Status.ContainerStatuses[0].Image, template)
			}
		})
	}
}

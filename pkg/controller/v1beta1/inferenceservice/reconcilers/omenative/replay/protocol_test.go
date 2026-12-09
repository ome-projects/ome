package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

const protocolFleet = `scenario: pair-keeps-its-images
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
      decoder: {replicas: 1, image: registry.example.com/runtime:v1}
      router: {replicas: 1, image: registry.example.com/runtime:v1}
`

const setAndClearProtocol = `timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
  - tick: 3
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
      - member.surgePodCreated: {component: decoder, index: 0}
  - tick: 5
    events:
      - member.readyOnTarget: {component: engine}
      - member.readyOnTarget: {component: decoder}
      - member.oldPodsGone: {component: engine}
      - member.oldPodsGone: {component: decoder}
      - member.converged: {component: engine}
      - member.converged: {component: decoder}
  - tick: 6
    events:
      - spec.pairingProtocol: {protocol: null}
  - tick: 7
    events:
      - spec.pairingProtocol: {protocol: null}
  - tick: 8
    events:
      - ir.converged: {component: engine}
      - ir.converged: {component: decoder}
`

func TestPairingProtocolSetsAndClearsBothReplicas(t *testing.T) {
	original := map[v1beta1.ComponentType]string{}
	second := map[v1beta1.ComponentType]string{}
	_, err := runWalk(t, protocolFleet+setAndClearProtocol, func(v TickView) {
		var token *string
		generation := int64(1)
		if v.Tick >= 2 {
			generation, token = 2, ptr.To("pair-v1")
		}
		if v.Tick >= 6 {
			generation, token = 3, nil
		}
		if v.Service.Generation != generation || (v.Tick >= 2 && (v.Service.Spec.Rollout == nil || !ptr.Equal(v.Service.Spec.Rollout.PairingProtocol, token))) {
			t.Fatalf("tick %d service generation %d rollout %+v", v.Tick, v.Service.Generation, v.Service.Spec.Rollout)
		}
		for c := range v.Replicas {
			checkSetAndClearReplica(t, v, c, token, original, second)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkSetAndClearReplica(t *testing.T, v TickView, c v1beta1.ComponentType, token *string, original, second map[v1beta1.ComponentType]string) {
	t.Helper()
	ir := v.Replicas[c]
	pair := c != v1beta1.RouterComponent
	wantToken := token
	if !pair {
		wantToken = nil
	}
	image := "registry.example.com/runtime:v1"
	role := v1beta1.SpecOf(&v.Service.Spec, c)
	runner := ir.Spec.Runners[0].Template
	if !ptr.Equal(ir.Spec.PairingProtocol, wantToken) || runner.Spec.Containers[0].Image != image || role.PodSpec.Containers[0].Image != image {
		t.Fatalf("tick %d %s has protocol %v and runner %v", v.Tick, c, ir.Spec.PairingProtocol, runner)
	}
	if v.Tick == 1 {
		original[c] = ir.Status.CurrentRevision
		checkProtocolRevision(t, v.Revisions, original[c], image, "", nil)
	}
	if v.Tick == 3 && pair {
		second[c] = ir.Status.UpdateRevision
		checkProtocolRevision(t, v.Revisions, second[c], image, "pair-v1", nil)
		if second[c] == original[c] {
			t.Fatalf("%s kept revision %s on a different protocol", c, second[c])
		}
	}
	wantCurrent, wantUpdate := original[c], original[c]
	if pair && v.Tick >= 3 && v.Tick <= 6 {
		wantUpdate = second[c]
	}
	if pair && v.Tick >= 5 && v.Tick <= 7 {
		wantCurrent = second[c]
	}
	if wantCurrent == "" || ir.Status.CurrentRevision != wantCurrent || ir.Status.UpdateRevision != wantUpdate {
		t.Fatalf("tick %d %s current/update %s/%s, want %s/%s", v.Tick, c, ir.Status.CurrentRevision, ir.Status.UpdateRevision, wantCurrent, wantUpdate)
	}
	checkSetAndClearPods(t, v, c, wantCurrent, second[c], image)
}

func checkSetAndClearPods(t *testing.T, v TickView, c v1beta1.ComponentType, current, second, image string) {
	t.Helper()
	pair := c != v1beta1.RouterComponent
	pods := v.Pods[c]
	wantPods := 1
	if pair && v.Tick == 4 {
		wantPods = 2
	}
	if len(pods) != wantPods {
		t.Fatalf("tick %d %s has %d pods, want %d", v.Tick, c, len(pods), wantPods)
	}
	for i, pod := range pods {
		name := current
		if pair && v.Tick == 4 && i == 1 {
			name = second
		}
		label, present := pod.Labels[query.LabelPairingProtocol]
		onSecond := pair && name == second
		if pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(name) ||
			pod.Spec.Containers[0].Image != image || present != onSecond || (onSecond && label != "pair-v1") {
			t.Fatalf("tick %d %s pod %s has image %s and labels %v", v.Tick, c, pod.Name, pod.Spec.Containers[0].Image, pod.Labels)
		}
	}
}

const editProtocolAnnotations = `    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {stage: first, keep: yes-label}, decoder: {stage: first}}}
  - tick: 3
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
      - member.surgePodCreated: {component: decoder, index: 0}
      - member.readyOnTarget: {component: engine}
      - member.readyOnTarget: {component: decoder}
      - spec.pairingProtocol: {protocol: pair-v3, annotations: {engine: {stage: null}}}
  - tick: 5
  - tick: 6
    events:
      - spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {stage: first}}}
  - tick: 7
`

func TestPairingProtocolPatchKeepsEachVersionsAnnotations(t *testing.T) {
	history := map[string][]byte{}
	middle := map[v1beta1.ComponentType]string{}
	_, err := runWalk(t, protocolFleet+editProtocolAnnotations, func(v TickView) {
		wantGeneration := []int64{1, 2, 2, 3, 3, 4, 4}[v.Tick-1]
		if v.Service.Generation != wantGeneration {
			t.Fatalf("tick %d generation %d, want %d", v.Tick, v.Service.Generation, wantGeneration)
		}
		for _, cr := range v.Revisions {
			if raw, ok := history[cr.Name]; ok && !bytes.Equal(raw, cr.Data.Raw) {
				t.Fatalf("tick %d changed retained revision %s", v.Tick, cr.Name)
			}
			history[cr.Name] = bytes.Clone(cr.Data.Raw)
		}
		for c := range v.Replicas {
			if c != v1beta1.RouterComponent {
				checkProtocolAnnotations(t, v, c, middle)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkProtocolAnnotations(t *testing.T, v TickView, c v1beta1.ComponentType, middle map[v1beta1.ComponentType]string) {
	t.Helper()
	ir := v.Replicas[c]
	var annotations map[string]string
	if v.Tick >= 2 {
		annotations = map[string]string{"stage": "first"}
		if c == v1beta1.EngineComponent {
			annotations["keep"] = "yes-label"
			if v.Tick == 4 || v.Tick == 5 {
				delete(annotations, "stage")
			}
		}
	}
	if !maps.Equal(v1beta1.SpecOf(&v.Service.Spec, c).Extension.Annotations, annotations) ||
		!maps.Equal(ir.Spec.Runners[0].Template.Annotations, annotations) {
		t.Fatalf("tick %d %s service and replica must both carry %v", v.Tick, c, annotations)
	}
	if v.Tick == 3 || v.Tick == 5 || v.Tick == 7 {
		token := "pair-v2"
		if v.Tick == 5 {
			token = "pair-v3"
		}
		checkProtocolRevision(t, v.Revisions, ir.Status.UpdateRevision, "registry.example.com/runtime:v1", token, annotations)
	}
	if v.Tick == 3 {
		middle[c] = ir.Status.UpdateRevision
	}
	if v.Tick == 7 && middle[c] != ir.Status.UpdateRevision {
		t.Fatalf("%s returned to its template but did not reuse %s", c, middle[c])
	}
	if v.Tick >= 4 {
		pods := v.Pods[c]
		if len(pods) != 2 || pods[0].Labels[query.LabelPairingProtocol] != "pair-v1" || pods[1].Labels[query.LabelPairingProtocol] != "pair-v2" ||
			pods[0].Annotations["stage"] != "" || pods[1].Annotations["stage"] != "first" {
			t.Fatalf("tick %d %s lost the original or intermediate pod template", v.Tick, c)
		}
	}
}

func checkProtocolRevision(t *testing.T, revisions []*appsv1.ControllerRevision, name, image, token string, annotations map[string]string) {
	t.Helper()
	for _, cr := range revisions {
		if cr.Name != name {
			continue
		}
		payload, err := revision.PayloadFromControllerRevision(cr)
		if err != nil || payload == nil {
			t.Fatalf("read revision %s: %v", name, err)
		}
		var actual map[string]string
		if payload.PodMeta != nil {
			actual = payload.PodMeta.Annotations
		}
		label, present := cr.Annotations[query.LabelPairingProtocol]
		if !maps.Equal(actual, annotations) || present != (token != "") || label != token ||
			(payload.PairingProtocol != nil) != present || ptr.Deref(payload.PairingProtocol, "") != token ||
			payload.PodSpec.Containers[0].Image != image {
			t.Fatalf("revision %s has payload %+v and annotations %v, err %v", name, payload, cr.Annotations, err)
		}
		return
	}
	t.Fatalf("missing ControllerRevision %s", name)
}

func TestPairingProtocolFollowsTrafficAndRoutingServices(t *testing.T) {
	const group = "    groups: [{components: [engine, decoder], blueGreen: {}}]\n"
	s, err := Parse([]byte(protocolFleet+group+setAndClearProtocol), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
		var token string
		switch tick.Tick {
		case 5:
			token = "pair-v1"
		case 8:
			token = ""
		default:
			continue
		}
		isvc, err := d.liveService(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range d.components() {
			role, _ := v1beta1.RoleOf(c)
			if !role.Pairs {
				continue
			}
			targets := isvc.Status.Components[c].Traffic
			if len(targets) != 1 || targets[0].Percent != 100 || targets[0].PairingProtocol != token {
				t.Fatalf("tick %d %s traffic %+v, want 100 percent on %q", tick.Tick, c, targets, token)
			}
			svc := &corev1.Service{}
			key := client.ObjectKey{Namespace: isvc.Namespace, Name: targets[0].RevisionName}
			if err := d.cluster.cli.Get(ctx, key, svc); err != nil {
				t.Fatal(err)
			}
			ir, err := d.replica(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			hash := query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision)
			label, present := svc.Labels[query.LabelPairingProtocol]
			_, selectsToken := svc.Spec.Selector[query.LabelPairingProtocol]
			if label != token || present != (token != "") || selectsToken || svc.Spec.Selector[query.LabelRevisionHash] != hash {
				t.Fatalf("tick %d %s routing labels %v and selector %v, want protocol %q and revision %s", tick.Tick, c, svc.Labels, svc.Spec.Selector, token, hash)
			}
		}
	}
}

func TestAnEnvironmentEditAndRollbackKeepTheirOwnRevisions(t *testing.T) {
	const walk = `scenario: edit-the-environment
cells: ["run/example-cell"]
initial:
  service:
    containerName: model-runner
    components:
      engine: {replicas: 1, image: runner:v1, env: [{name: RUN_MODE, value: normal}]}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: runner:v1, env: [{name: RUN_MODE, value: debug}]}
  - tick: 3
    events:
      - member.rollback: {component: engine}
`
	var original string
	_, err := runWalk(t, walk, func(v TickView) {
		ir := v.Replicas[v1beta1.EngineComponent]
		if v.Tick == 1 {
			original = ir.Status.CurrentRevision
		}
		edited := v.Tick == 2
		if original == "" || (ir.Status.UpdateRevision != original) != edited {
			t.Errorf("tick %d: original revision %q, target %q", v.Tick, original, ir.Status.UpdateRevision)
		}
		value := "normal"
		if edited {
			value = "debug"
		}
		want := []corev1.EnvVar{{Name: "RUN_MODE", Value: value}}
		template := ir.Spec.Runners[0].Template
		serviceEnv := v.Service.Spec.Engine.Containers[0].Env
		rendered := template.Spec.Containers[0]
		if !equality.Semantic.DeepEqual(serviceEnv, want) || !equality.Semantic.DeepEqual(rendered.Env, want) {
			t.Errorf("tick %d: service environment %v, replica environment %v, want %v", v.Tick, serviceEnv, rendered.Env, want)
		}
		version := memberVersion{image: rendered.Image, annotations: template.Annotations, env: want}
		if !version.projectedOn(ir) {
			t.Errorf("tick %d: replica has not published the requested environment", v.Tick)
		}
		version.env = nil
		if version.projectedOn(ir) {
			t.Errorf("tick %d: a template without RUN_MODE matched the replica", v.Tick)
		}
		pod := v.Pods[v1beta1.EngineComponent][0]
		if got := pod.Status.ContainerStatuses[0].Name; got != pod.Spec.Containers[0].Name || got != "model-runner" {
			t.Errorf("tick %d: pod status names runner %q, want model-runner", v.Tick, got)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAnAnnotationEditKeepsTheNewEnvironmentOnReplacementPods(t *testing.T) {
	const events = `      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, env: [{name: MODE, value: debug}]}
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 4
  - tick: 5
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, templateEditWalk+events, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	if len(views[4].Pods[engine]) != 2 {
		t.Fatalf("the engine has %d pods after the batch, want 2", len(views[4].Pods[engine]))
	}
	for i, pod := range views[4].Pods[engine] {
		before := views[0].Pods[engine][i]
		want := append([]corev1.EnvVar{{Name: "MODE", Value: "debug"}}, before.Spec.Containers[0].Env...)
		got := pod.Spec.Containers[0].Env
		if pod.UID == before.UID || pod.Annotations["release"] != "two" || !equality.Semantic.DeepEqual(got, want) {
			t.Fatalf("pod %s has UID %s, release %q and environment %v", pod.Name, pod.UID, pod.Annotations["release"], got)
		}
	}
}

func TestPairingProtocolWritesOnlyTheServiceBeforeProjection(t *testing.T) {
	const timeline = `timeline:
  - tick: 1
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
`
	s, err := Parse([]byte(protocolFleet+timeline), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var views []TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.observe(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, s.Timeline[0].Events[0]); err != nil {
		t.Fatal(err)
	}
	if err := d.observe(ctx, 1); err != nil {
		t.Fatal(err)
	}
	before, after := views[0], views[1]
	want := before.Service.DeepCopy()
	want.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("pair-v1")}
	want.Generation++
	want.ResourceVersion = after.Service.ResourceVersion
	if !equality.Semantic.DeepEqual(want, after.Service) ||
		!equality.Semantic.DeepEqual(before.Replicas, after.Replicas) ||
		!equality.Semantic.DeepEqual(before.Revisions, after.Revisions) ||
		!equality.Semantic.DeepEqual(before.Pods, after.Pods) {
		t.Fatal("the protocol write must change just the service spec and its generation and resource version")
	}
}

func TestPairingProtocolVersionsCanBeSelectedByRevision(t *testing.T) {
	const walk = `timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
  - tick: 3
  - tick: 4
    events:
      - member.capacityLost: {component: engine, index: 0, image: registry.example.com/runtime:v1}
`
	var original string
	_, err := runWalk(t, protocolFleet+walk, func(v TickView) {
		if v.Tick == 1 {
			original = v.Replicas[v1beta1.EngineComponent].Status.CurrentRevision
		}
	})
	if err == nil || !strings.Contains(err.Error(), "multiple revisions run image") {
		t.Fatalf("expected the shared image to be ambiguous, got %v", err)
	}
	named := strings.Replace(walk, "image: registry.example.com/runtime:v1", "image: "+original, 1)
	_, err = runWalk(t, protocolFleet+named, func(v TickView) {
		if v.Tick == 4 {
			pod := v.Pods[v1beta1.EngineComponent][0]
			if pod.Status.ContainerStatuses[0].Ready || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(original) {
				t.Fatalf("the pod of %s must lose readiness: %+v", original, pod)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPairingProtocolRefusesInvalidPatches(t *testing.T) {
	for _, tc := range []struct {
		name, state, event, reason string
	}{
		{"missing token", "", "spec.pairingProtocol", "explicit null"},
		{"empty string", "", "spec.pairingProtocol: {protocol: \"\"}", "explicit null"},
		{"invalid label", "", "spec.pairingProtocol: {protocol: bad/token}", "label value"},
		{"long label", "", fmt.Sprintf("spec.pairingProtocol: {protocol: %s}", strings.Repeat("a", 64)), "label value"},
		{"unknown variant", "", "spec.pairingProtocol[force]: {protocol: v1}", "takes no variant"},
		{"image argument", "", "spec.pairingProtocol: {protocol: v1, image: new}", "not one of protocol, annotations"},
		{"missing component", "", "spec.pairingProtocol: {protocol: v1, annotations: {absent: {a: b}}}", "not declared"},
		{"independent pair", "    pairingProtocol: v1\n", "spec.pairingProtocol: {protocol: v2}", "PairingProtocolChangeUncoordinated"},
		{"encoder", "      encoder: {replicas: 1, image: registry.example.com/encoder:v1}\n", "spec.pairingProtocol: {protocol: v1}", "PairingProtocolChangeWithEncoder"},
		{"ordered roles", "    groups: [{components: [engine, decoder], order: [engine, decoder], blueGreen: {}}]\n", "spec.pairingProtocol: {protocol: v1}", "OrderNotHonored"},
		{"ordered groups", "    groups: [{components: [engine, decoder], blueGreen: {}}, {components: [router], blueGreen: {}}]\n", "spec.pairingProtocol: {protocol: v1}", "GroupOrderingNotHonored"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := protocolFleet + tc.state + "timeline:\n  - tick: 1\n    events:\n      - " + tc.event + "\n"
			s, err := Parse([]byte(walk), Vocabulary{})
			if err == nil {
				ctx := context.Background()
				d, initErr := newDriver(ctx, s, Options{})
				if initErr != nil {
					t.Fatal(initErr)
				}
				before, readErr := d.liveService(ctx)
				if readErr != nil {
					t.Fatal(readErr)
				}
				err = d.apply(ctx, s.Timeline[0].Events[0])
				after, readErr := d.liveService(ctx)
				if readErr != nil || !equality.Semantic.DeepEqual(before, after) {
					t.Fatalf("a refused edit changed the service: %v", readErr)
				}
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("event %s: got %v, want %s", tc.event, err, tc.reason)
			}
		})
	}
}

func TestPairingProtocolSurvivesAnImageOnlyEdit(t *testing.T) {
	const walk = `    pairingProtocol: pair-v1
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - ir.converged: {component: engine}
`
	_, err := runWalk(t, protocolFleet+walk, func(v TickView) {
		if v.Tick == 3 {
			for c, ir := range v.Replicas {
				token := "pair-v1"
				if c == v1beta1.RouterComponent {
					token = ""
				}
				image := "registry.example.com/runtime:v1"
				if c == v1beta1.EngineComponent {
					image = "registry.example.com/runtime:v2"
				}
				pod := v.Pods[c][0]
				if v.Service.Spec.RolloutPairingProtocol() != "pair-v1" || ptr.Deref(ir.Spec.PairingProtocol, "") != token ||
					pod.Labels[query.LabelPairingProtocol] != token || pod.Spec.Containers[0].Image != image {
					t.Fatalf("%s image edit must keep the service, replica and pod on protocol %q", c, token)
				}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestOneImageEditPublishesThePartnersProtocolOnePassLater(t *testing.T) {
	const walk = `timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2, protocol: pair-v1}
  - tick: 3
`
	_, err := runWalk(t, protocolFleet+walk, func(v TickView) {
		if v.Tick < 2 {
			return
		}
		engine := v.Replicas[v1beta1.EngineComponent]
		decoder := v.Replicas[v1beta1.DecoderComponent]
		if ptr.Deref(decoder.Spec.PairingProtocol, "") != "pair-v1" {
			t.Fatalf("tick %d decoder spec has protocol %v, want pair-v1", v.Tick, decoder.Spec.PairingProtocol)
		}
		checkProtocolRevision(t, v.Revisions, engine.Status.UpdateRevision, "registry.example.com/runtime:v2", "pair-v1", nil)
		token := ""
		if v.Tick == 3 {
			token = "pair-v1"
		}
		checkProtocolRevision(t, v.Revisions, decoder.Status.UpdateRevision, "registry.example.com/runtime:v1", token, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestImageEditReplacesThePendingProtocolRevision(t *testing.T) {
	const walk = `timeline:
  - tick: 1
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
`
	v := lastTick(t, protocolFleet+walk)
	target := v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision
	checkProtocolRevision(t, v.Revisions, target, "registry.example.com/runtime:v2", "pair-v1", nil)
}

func TestScaleKeepsTheClearedProtocolAndTemplateAnnotations(t *testing.T) {
	const walk = `    pairingProtocol: pair-v1
timeline:
  - tick: 1
    events:
      - spec.pairingProtocol: {protocol: null}
  - tick: 2
    events:
      - spec.replicas: {component: engine, to: 2}
  - tick: 3
    events:
      - spec.pairingProtocol: {protocol: null, annotations: {engine: {stage: next}}}
  - tick: 4
    events:
      - spec.replicas: {component: engine, to: 1}
`
	_, err := runWalk(t, protocolFleet+walk, func(v TickView) {
		if v.Tick != 2 && v.Tick != 4 {
			return
		}
		if rollout := v.Service.Spec.Rollout; !equality.Semantic.DeepEqual(rollout, &v1beta1.RolloutSpec{}) {
			t.Fatalf("tick %d scale left rollout %+v, want an empty rollout", v.Tick, rollout)
		}
		var annotations map[string]string
		count := 2
		if v.Tick == 4 {
			count, annotations = 1, map[string]string{"stage": "next"}
		}
		ext := v1beta1.SpecOf(&v.Service.Spec, v1beta1.EngineComponent).Extension
		if ptr.Deref(ext.MinReplicas, -1) != count || !maps.Equal(ext.Annotations, annotations) {
			t.Fatalf("tick %d scaled spec has count %d and annotations %v, want %d and %v",
				v.Tick, ptr.Deref(ext.MinReplicas, -1), ext.Annotations, count, annotations)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReplicaPublishesAnnotationsAfterTheServicePassReadsThem(t *testing.T) {
	const walk = `    pairingProtocol: pair-v1
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v1, annotations: {engine: {stage: next}}}
      - ctrl.staleRead
  - tick: 3
  - tick: 4
`
	_, err := runWalk(t, protocolFleet+walk, func(v TickView) {
		ir := v.Replicas[v1beta1.EngineComponent]
		var projected, published map[string]string
		if v.Tick >= 3 {
			projected = map[string]string{"stage": "next"}
		}
		if v.Tick == 4 {
			published = projected
		}
		if got := ir.Spec.Runners[0].Template.Annotations; !maps.Equal(got, projected) {
			t.Fatalf("tick %d engine replica has template annotations %v, want %v", v.Tick, got, projected)
		}
		checkProtocolRevision(t, v.Revisions, ir.Status.UpdateRevision, "registry.example.com/runtime:v1", "pair-v1", published)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeImageEditKeepsTheTemplateProtocolAndAnnotations(t *testing.T) {
	const walk = `scenario: runtime-image-with-pairing
cells: ["run/example-cell"]
initial:
  service:
    pairingProtocol: pair-v1
    runtime: {image: registry.example.com/runtime:v1}
    components:
      engine: {replicas: 1, annotations: {stage: first}}
      decoder: {replicas: 1}
timeline:
  - tick: 1
    events:
      - replica.targetBumped[runtime]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 2
`
	v := lastTick(t, walk)
	target := v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision
	checkProtocolRevision(t, v.Revisions, target, "registry.example.com/runtime:v2", "pair-v1", map[string]string{"stage": "first"})
}

func TestServiceCopyOwnsEachComponentsTemplateAnnotations(t *testing.T) {
	service := ServiceState{Components: map[string]ComponentState{
		"engine": {Annotations: map[string]string{"stage": "first"}},
	}}
	other := cloneService(service)
	other.Components["engine"].Annotations["stage"] = "next"
	if got := service.Components["engine"].Annotations["stage"]; got != "first" {
		t.Fatalf("changing the copy changed the scenario's engine annotation to %q", got)
	}
}

func TestPairingProtocolReturnsCanceledWrite(t *testing.T) {
	scenario, err := Parse([]byte(protocolFleet+"timeline:\n  - tick: 1\n"), Vocabulary{})
	require.NoError(t, err)
	replay, err := newDriver(t.Context(), scenario, Options{})
	require.NoError(t, err)
	replay.cluster.cli = interceptor.NewClient(replay.cluster.cli.(client.WithWatch), interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return context.Canceled
		},
	})
	event := TimelineEvent{ID: PairingProtocolEdit, Args: EventArgs{Protocol: "v2"}}
	require.ErrorIs(t, replay.apply(t.Context(), event), context.Canceled)
}

type protocolEditCase struct {
	name, state, variant string
	args                 EventArgs
	failAt, calls        string
	detail, refusal      string
	decoderProtocol      string
}

// A protocol edit can fail when reading or writing the service, or when rendering a member after the write.
func (example protocolEditCase) check(t *testing.T) {
	t.Helper()
	scenario, err := Parse([]byte(protocolFleet+example.state+"timeline:\n  - tick: 1\n"), Vocabulary{})
	require.NoError(t, err)
	d, err := newDriver(t.Context(), scenario, Options{})
	require.NoError(t, err)
	before, err := d.liveService(t.Context())
	require.NoError(t, err)
	router := d.service.Components["router"]
	router.Annotations = map[string]string{"stage": "cached"}
	d.service.Components["router"] = router
	modelBefore := cloneService(d.service)
	if example.failAt == "render decoder" {
		d.runtime = &runtimeFixture{live: map[v1beta1.ComponentType]corev1.Container{
			v1beta1.DecoderComponent: {Args: []string{"{{unknown}}"}},
		}}
	}

	store := d.cluster.cli
	var calls []string
	d.cluster.cli = interceptor.NewClient(store.(client.WithWatch), example.serviceCalls(t, d, &calls))
	checkEventResult(t, d, TimelineEvent{ID: PairingProtocolEdit, Variant: example.variant, Args: example.args}, example.detail, example.refusal)
	require.Equal(t, example.calls, strings.Join(calls, " "))
	require.False(t, d.cluster.quiet)
	d.cluster.cli = store
	after, err := d.liveService(t.Context())
	require.NoError(t, err)
	if example.refusal != "" && example.failAt != "render decoder" {
		require.Equal(t, before, after)
		require.Equal(t, modelBefore, d.service)
		for _, m := range d.members {
			require.Nil(t, m.pendingTarget)
		}
		return
	}
	example.checkWrittenProtocol(t, d, after)
}

// The service read precedes admission, and the single service update runs as a staged write.
func (example protocolEditCase) serviceCalls(t *testing.T, d *driver, calls *[]string) interceptor.Funcs {
	t.Helper()
	return interceptor.Funcs{
		Get: func(ctx context.Context, cli client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			*calls = append(*calls, "read")
			if example.failAt == "read" {
				return errors.New("read refused")
			}
			return cli.Get(ctx, key, obj, opts...)
		},
		Update: func(ctx context.Context, cli client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			*calls = append(*calls, "update")
			require.True(t, d.cluster.quiet)
			if example.failAt == "update" {
				return errors.New("write refused")
			}
			return cli.Update(ctx, obj, opts...)
		},
	}
}

// All components remember the written spec even if one of their runner templates fails to render.
func (example protocolEditCase) checkWrittenProtocol(t *testing.T, d *driver, live *v1beta1.InferenceService) {
	t.Helper()
	var token *string
	if example.args.Protocol != "" {
		token = ptr.To(example.args.Protocol)
	}
	require.NotNil(t, live.Spec.Rollout)
	require.Equal(t, token, live.Spec.Rollout.PairingProtocol)
	require.True(t, d.service.hasRollout)
	require.Equal(t, token, d.service.PairingProtocol)
	for c, m := range d.members {
		var want map[string]string
		if _, patched := example.args.Annotations[string(c)]; patched {
			want = map[string]string{"stage": string(c)}
		}
		require.Equal(t, want, v1beta1.SpecOf(&live.Spec, c).Extension.Annotations)
		require.Equal(t, want, d.service.Components[string(c)].Annotations)
		if example.failAt == "render decoder" && c == v1beta1.DecoderComponent {
			require.Nil(t, m.pendingTarget)
			require.Equal(t, example.decoderProtocol, m.desired.protocol)
		}
	}
	if example.failAt == "render decoder" {
		engine := d.members[v1beta1.EngineComponent]
		require.Same(t, engine.desired, engine.pendingTarget)
		require.Equal(t, example.args.Protocol, engine.desired.protocol)
		router := d.members[v1beta1.RouterComponent]
		require.Nil(t, router.pendingTarget)
		require.Empty(t, router.desired.annotations)
	}
}

func TestPairingProtocolEditResults(t *testing.T) {
	const old = "    pairingProtocol: v1\n"
	const paired = "    groups: [{components: [engine, decoder], blueGreen: {}}]\n"
	const ordered = "    groups: [{components: [engine, decoder], order: [engine, decoder], blueGreen: {}}]\n"
	const encoder = "      encoder: {replicas: 1, image: encoder}\n"
	const renderError = "failed to replace placeholders in container: template: container-tmpl:1: function \"unknown\" not defined"
	const prefix = "replay: spec.pairingProtocol: "
	const label = prefix + "the protocol must fit a Kubernetes label value: "
	const invalid = "a valid label must be an empty string or consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character" +
		" (e.g. 'MyValue',  or 'my_value',  or '12345', regex used for validation is '(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?')"
	const independent = prefix + "spec.rollout.pairingProtocol: changing the pairing protocol (\"v1\" -> \"v2\") requires engine and decoder to roll together: " +
		"declare one spec.rollout group that lists both components (rollingUpdate, blueGreen or canary); when they roll independently or in separate groups nothing holds one side back for the other, " +
		"so a step can leave every serving engine on a protocol no serving decoder speaks (PairingProtocolChangeUncoordinated)"
	const withEncoder = prefix + "spec.rollout.pairingProtocol: setting the pairing protocol to \"v2\" is refused while the service declares an encoder, or in the edit that removes it; " +
		"the value may only stay empty, since only the engine and the decoder are kept pairable through a change (PairingProtocolChangeWithEncoder)"
	const roleOrder = prefix + "spec.rollout.groups[0]: order is not applied by any progression — the Components in a group advance together; " +
		"to roll Components one at a time, declare one single-Component blueGreen group per Component, in the desired sequence (OrderNotHonored)"
	const groupOrder = prefix + "spec.rollout.groups: groups[] is ordered (group N completes before group N+1 begins), but that is enforced only for a run of single-Component blueGreen groups; " +
		"groups[0] is a multi-Component group, so the groups would run concurrently and the declared order would be dropped — " +
		"set spec.rollout.groupOrdering: Concurrent if the groups are independent and running them at the same time is what you want (GroupOrderingNotHonored)"
	set := EventArgs{Protocol: "v2"}
	clearToken := EventArgs{ClearProtocol: true}
	unknown := EventArgs{Protocol: "v2", Annotations: map[string]map[string]*string{"absent": nil}}
	both := EventArgs{Protocol: "v2", Annotations: map[string]map[string]*string{
		"engine": {"stage": ptr.To("engine")}, "decoder": {"stage": ptr.To("decoder")},
	}}
	render := both
	render.Annotations = maps.Clone(both.Annotations)
	render.Annotations["router"] = map[string]*string{"stage": ptr.To("router")}
	for _, example := range []protocolEditCase{
		{name: "variant fails before a missing token", variant: "force", refusal: "replay: spec.pairingProtocol takes no variant"},
		{name: "missing token needs explicit null", refusal: "replay: spec.pairingProtocol needs a protocol token or an explicit null to clear the field"},
		{name: "invalid label characters", args: EventArgs{Protocol: "bad/token"}, refusal: label + invalid},
		{name: "label exceeds length limit", args: EventArgs{Protocol: strings.Repeat("a", 64)}, refusal: label + "must be no more than 63 bytes"},
		{name: "invalid length and characters", args: EventArgs{Protocol: strings.Repeat("/", 64)}, refusal: label + "must be no more than 63 bytes, " + invalid},
		{name: "service read fails", args: set, failAt: "read", calls: "read", refusal: "replay: read service: read refused"},
		{name: "independent partners refuse a change", state: old, args: set, calls: "read", refusal: independent},
		{name: "encoder refusal precedes ordering", state: encoder + ordered, args: set, calls: "read", refusal: withEncoder},
		{name: "role ordering precedes annotations", state: ordered, args: unknown, calls: "read", refusal: roleOrder},
		{name: "groups cannot enforce their order", state: "    groups: [{components: [engine, decoder], blueGreen: {}}, {components: [router], blueGreen: {}}]\n", args: set, calls: "read", refusal: groupOrder},
		{name: "unknown component prevents the write", args: unknown, calls: "read", refusal: "replay: component \"absent\" is not declared by the service"},
		{name: "write refusal leaves the replay untouched", args: both, failAt: "update", calls: "read update", refusal: prefix + "write refused"},
		{name: "decoder render fails on the first token", args: render, failAt: "render decoder", calls: "read update", refusal: renderError},
		{name: "decoder render fails after the write", state: old + paired, args: render, decoderProtocol: "v1", failAt: "render decoder", calls: "read update", refusal: renderError},
		{name: "first token includes both annotation patches", args: both, calls: "read update", detail: "protocol=\"v2\" generation=2"},
		{name: "clear an existing rollout", state: old, args: clearToken, calls: "read update", detail: "protocol=\"\" generation=2"},
		{name: "clear creates an empty rollout", args: clearToken, calls: "read update", detail: "protocol=\"\" generation=2"},
		{name: "repeated token keeps the generation", state: old + ordered, args: EventArgs{Protocol: "v1"}, calls: "read update", detail: "protocol=\"v1\" generation=1"},
		{name: "a supplied token takes precedence over clear", args: EventArgs{Protocol: "v2", ClearProtocol: true}, calls: "read update", detail: "protocol=\"v2\" generation=2"},
	} {
		t.Run(example.name, example.check)
	}
}

// Distinct runner fields let a test change one part of a version while all the others match.
func protocolTestVersion() *memberVersion {
	return &memberVersion{
		protocol: "v1", annotations: map[string]string{"release": "one"},
		image: "primary", args: []string{"serve"}, env: []corev1.EnvVar{{Name: "MODE", Value: "serve"}},
		workerImage: "worker", workerArgs: []string{"join"},
		workerEnv: []corev1.EnvVar{
			{Name: "MODE", Value: "join"},
			{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		},
		readinessProbe: &corev1.Probe{PeriodSeconds: 3},
		probes:         runnerProbes{primary: &corev1.Probe{PeriodSeconds: 5}, worker: &corev1.Probe{PeriodSeconds: 7}},
	}
}

// The service can declare a probe that differs from either runner's rendered probe.
func runnerInputs(v *memberVersion) (corev1.Container, corev1.Container, ComponentState) {
	primary := corev1.Container{Image: v.image, Args: v.args, Env: v.env, ReadinessProbe: v.probes.primary}
	worker := corev1.Container{Image: v.workerImage, Args: v.workerArgs, Env: v.workerEnv, ReadinessProbe: v.probes.worker}
	return primary, worker, ComponentState{Annotations: v.annotations, readinessProbe: v.readinessProbe, probes: v.probes}
}

func TestMemberReusesMatchingRunnerVersions(t *testing.T) {
	retained := func(edit func(*memberVersion)) *memberVersion {
		saved := protocolTestVersion()
		edit(saved)
		return saved
	}
	for _, example := range []struct {
		name  string
		role  v1beta1.ComponentType
		saved *memberVersion
		reuse bool
	}{
		{"no saved version", v1beta1.EngineComponent, nil, false},
		{"first matching version", v1beta1.EngineComponent, protocolTestVersion(), true},
		{"paired role keeps the protocol", v1beta1.DecoderComponent, retained(func(v *memberVersion) { v.protocol = "" }), false},
		{"encoder keeps its existing protocol", v1beta1.EncoderComponent, protocolTestVersion(), true},
		{"router ignores the requested protocol", v1beta1.RouterComponent, retained(func(v *memberVersion) { v.protocol = "" }), true},
		{"router skips a version with a protocol", v1beta1.RouterComponent, protocolTestVersion(), false},
		{"revision annotation", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.annotations["release"] = "two" }), false},
		{"primary image", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.image = "other" }), false},
		{"primary arguments", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.args = nil }), false},
		{"primary environment", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.env = nil }), false},
		{"worker image", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.workerImage = "other" }), false},
		{"worker arguments", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.workerArgs = nil }), false},
		{"worker environment", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.workerEnv = nil }), false},
		{"worker selects a different pod field", v1beta1.EngineComponent, retained(func(version *memberVersion) {
			version.workerEnv[1].ValueFrom.FieldRef.FieldPath = "metadata.namespace"
		}), false},
		{"declared probe", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.readinessProbe = nil }), false},
		{"primary probe", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.probes.primary = nil }), false},
		{"worker probe", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.probes.worker = nil }), false},
		{"runner declaration does not identify a version", v1beta1.EngineComponent, retained(func(v *memberVersion) { v.declaredRunner = &corev1.Container{} }), true},
	} {
		t.Run(example.name, func(t *testing.T) {
			m := member{component: example.role}
			if example.saved != nil {
				duplicate := *example.saved
				m.versions = []*memberVersion{{image: "unused"}, example.saved, &duplicate}
			}
			count := len(m.versions)
			want := protocolTestVersion()
			primary, worker, state := runnerInputs(protocolTestVersion())
			state.Annotations[constants.PlacementExecution] = "assigned"
			got := m.versionForRunners(primary, worker, want.protocol, state)
			if example.reuse {
				require.Same(t, example.saved, got)
				require.Len(t, m.versions, count)
				return
			}
			if example.role == v1beta1.RouterComponent {
				want.protocol = ""
			}
			require.Equal(t, want, got)
			require.Len(t, m.versions, count+1)
			require.Same(t, got, m.versions[count])
		})
	}
}

func TestNewRunnerVersionKeepsItsTemplate(t *testing.T) {
	primary, worker, state := runnerInputs(protocolTestVersion())
	m := member{component: v1beta1.EngineComponent}
	got := m.versionForRunners(primary, worker, "v1", state)
	require.Len(t, m.versions, 1)
	require.Same(t, got, m.versions[0])
	primary.Args[0], worker.Args[0] = "edit", "edit"
	primary.Env[0].Value, worker.Env[0].Value = "edit", "edit"
	state.Annotations["release"] = "two"
	state.readinessProbe.PeriodSeconds++
	require.Equal(t, protocolTestVersion(), got)
	require.Same(t, state.probes.primary, got.probes.primary)
	require.Same(t, state.probes.worker, got.probes.worker)
}

// The replica has one template for the primary runner and another for the worker.
func replicaWithRunnerVersion(v *memberVersion) *v1beta1.InferenceReplica {
	primary, worker, _ := runnerInputs(v)
	ir := &v1beta1.InferenceReplica{}
	ir.Spec.PairingProtocol = ptr.To(v.protocol)
	ir.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader}, {Name: v1beta1.RunnerNameWorker}}
	ir.Spec.Runners[0].Template.Annotations = v.annotations
	ir.Spec.Runners[0].Template.Spec.Containers = []corev1.Container{primary}
	ir.Spec.Runners[1].Template.Spec.Containers = []corev1.Container{worker}
	return ir
}

func TestMemberVersionMatchesProjectedRunners(t *testing.T) {
	v := protocolTestVersion()
	template := replicaWithRunnerVersion(v)
	changed := func(edit func(*v1beta1.InferenceReplica)) *v1beta1.InferenceReplica {
		replica := template.DeepCopy()
		edit(replica)
		return replica
	}
	empty := &memberVersion{image: "primary", args: []string{}, env: []corev1.EnvVar{}, annotations: map[string]string{}}
	absent := replicaWithRunnerVersion(&memberVersion{image: "primary"})
	absent.Spec.PairingProtocol = nil
	for _, example := range []struct {
		name    string
		version *memberVersion
		replica *v1beta1.InferenceReplica
		match   bool
	}{
		{"both runners match", v, template, true},
		{"absent version needs no replica", nil, nil, false},
		{"empty template fields match absent values", empty, absent, true},
		{"missing runners", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners = nil }), false},
		{"no primary container", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[0].Template.Spec.Containers = nil }), false},
		{"different primary image", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "other" }), false},
		{"missing worker container", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[1].Template.Spec.Containers = nil }), false},
		{"different worker image", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[1].Template.Spec.Containers[0].Image = "other" }), false},
		{"different worker arguments", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[1].Template.Spec.Containers[0].Args = nil }), false},
		{"different worker environment", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[1].Template.Spec.Containers[0].Env = nil }), false},
		{"different primary arguments", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[0].Template.Spec.Containers[0].Args = nil }), false},
		{"different token", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.PairingProtocol = ptr.To("v2") }), false},
		{"absent token", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.PairingProtocol = nil }), false},
		{"different revision annotations", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[0].Template.Annotations = nil }), false},
		{"additional derived annotation", v, changed(func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Runners[0].Template.Annotations[constants.PlacementExecution] = "assigned"
		}), true},
		{"different primary environment", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners[0].Template.Spec.Containers[0].Env = nil }), false},
		{"different primary probe", v, changed(func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe = nil
		}), false},
		{"worker probe does not delay publication", v, changed(func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe = nil
		}), true},
		{"only the primary runner is present", v, changed(func(ir *v1beta1.InferenceReplica) { ir.Spec.Runners = ir.Spec.Runners[:1] }), true},
	} {
		t.Run(example.name, func(t *testing.T) {
			require.Equal(t, example.match, example.version.projectedOn(example.replica))
		})
	}
}

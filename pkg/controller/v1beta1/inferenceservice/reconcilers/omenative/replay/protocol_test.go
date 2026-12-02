package replay

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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

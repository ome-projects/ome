package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const protocolImage = "registry.example.com/runtime:v1"

const protocolReplica = `scenario: change-the-pair-protocol
arrows: [T-ready-surge]
initial:
  currentRevision: current
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
    strategy: SurgeThenDrain
    instanceReadyTimeout: 5m
    maxSurge: "1"
    maxUnavailable: "0"
    pairingProtocol: pair-v1
    podAnnotations: {keep: first, remove: first}
  rows: [{index: 0, phase: Ready, runningRevision: current}]
  pods: [{index: 0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
`

type protocolObjects struct {
	replica   v1beta1.InferenceReplica
	revisions appsv1.ControllerRevisionList
	pods      corev1.PodList
}

func readProtocolObjects(t *testing.T, d *driver) protocolObjects {
	t.Helper()
	var objects protocolObjects
	if err := d.cli.Get(t.Context(), client.ObjectKeyFromObject(d.owner), &objects.replica); err != nil {
		t.Fatal(err)
	}
	for _, list := range []client.ObjectList{&objects.pods, &objects.revisions} {
		if err := d.cli.List(t.Context(), list, client.InNamespace(d.opts.Namespace)); err != nil {
			t.Fatal(err)
		}
	}
	return objects
}

func applyProtocolEvent(t *testing.T, d *driver, event string) error {
	t.Helper()
	scenario, err := Parse([]byte(minimalScenario+"    events:\n      - "+event+"\n"), Vocabulary{})
	if err != nil {
		return err
	}
	return d.apply(t.Context(), scenario.Timeline[0].Events[0])
}

func TestPairingProtocolWritesOnlyTheProjectedReplica(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    pairingProtocol: pair-v1", "    workers: 2", 1)
	walk = strings.Replace(walk, "index: 0, ready: true", "index: 0, runner: leader, ready: true", 1)
	d := mustDriver(t, walk)
	for _, step := range []struct {
		args        string
		token       *string
		annotations map[string]string
		changed     bool
	}{
		{"protocol: pair-v1", ptr.To("pair-v1"), map[string]string{"keep": "first", "remove": "first"}, true},
		{"protocol: pair-v1", ptr.To("pair-v1"), map[string]string{"keep": "first", "remove": "first"}, false},
		{"protocol: pair-v2, annotations: {engine: {remove: null, stage: next}, decoder: {peer: only}}", ptr.To("pair-v2"), map[string]string{"keep": "first", "stage": "next"}, true},
		{"protocol: null, annotations: {engine: null}", nil, nil, true},
		{"protocol: null", nil, nil, false},
	} {
		before := readProtocolObjects(t, d)
		if err := applyProtocolEvent(t, d, "spec.pairingProtocol: {"+step.args+"}"); err != nil {
			t.Fatal(err)
		}
		after := readProtocolObjects(t, d)
		want := before.replica.DeepCopy()
		want.Spec.PairingProtocol = step.token
		if len(want.Spec.Runners) != 2 || want.Spec.Runners[1].Size != 2 {
			t.Fatalf("want a leader and two workers, got %+v", want.Spec.Runners)
		}
		for i := range want.Spec.Runners {
			want.Spec.Runners[i].Template.Annotations = step.annotations
			if want.Spec.Runners[i].Template.Spec.Containers[0].Image != protocolImage {
				t.Fatalf("unexpected runner image before %s", step.args)
			}
		}
		if step.changed {
			want.Generation++
		}
		if (want.ResourceVersion != after.replica.ResourceVersion) != step.changed {
			t.Fatalf("%s: resourceVersion %s to %s", step.args, want.ResourceVersion, after.replica.ResourceVersion)
		}
		want.ResourceVersion = after.replica.ResourceVersion
		if !equality.Semantic.DeepEqual(want, &after.replica) || !maps.Equal(d.spec.PodAnnotations, step.annotations) ||
			!equality.Semantic.DeepEqual(before.pods, after.pods) || !equality.Semantic.DeepEqual(before.revisions, after.revisions) {
			t.Fatalf("%s must write only the replica's protocol and requested annotations: got %+v, want %+v", step.args, after.replica, want)
		}
	}
}

func TestPairingProtocolRollsPodsOnTheSameImage(t *testing.T) {
	const events = `  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v2}
  - tick: 3
    events:
      - pod.ready[target]: {pod: {index: 0, ordinal: 1}}
      - endpoint.rotationIn[target]: {pod: {index: 0, ordinal: 1}}
  - tick: 4
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
  - tick: 5
    events:
      - pod.deleted[source]: {pod: {index: 0}}
  - tick: 6
    events:
      - spec.pairingProtocol: {protocol: null}
  - tick: 7
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
`
	walk := strings.Replace(protocolReplica, "    replicas:", "    component: decoder\n    replicas:", 1)
	s, err := Parse([]byte(walk+events), Vocabulary{Events: map[string][]string{
		"pod.ready": {"target"}, "pod.deleted": {"source"}, "endpoint.rotationIn": {"target"}, "endpoint.rotationOut": {"source"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	first := readProtocolObjects(t, d)
	if first.replica.Spec.Component != v1beta1.DecoderComponent {
		t.Fatalf("replica runs component %q", first.replica.Spec.Component)
	}
	original := first.revisions.Items[0]
	checkProtocolPod(t, first.pods.Items[0], original.Name, "pair-v1")
	wantToken := []string{"pair-v1", "pair-v2", "pair-v2", "pair-v2", "pair-v2", "", "pair-v1"}
	wantRevisions := []int{1, 2, 2, 2, 2, 3, 3}
	var second string
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		objects := readProtocolObjects(t, d)
		token := wantToken[tick.Tick-1]
		if len(objects.revisions.Items) != wantRevisions[tick.Tick-1] || ptr.Deref(objects.replica.Spec.PairingProtocol, "") != token ||
			(objects.replica.Spec.PairingProtocol != nil) != (token != "") {
			t.Fatalf("tick %d: got %d revisions and replica protocol %v", tick.Tick, len(objects.revisions.Items), objects.replica.Spec.PairingProtocol)
		}
		checkProtocolRevision(t, objects, d.recordedTarget, token, original)
		switch tick.Tick {
		case 2:
			second = d.recordedTarget
			if second == original.Name || len(objects.pods.Items) != 2 || objects.pods.Items[0].UID != first.pods.Items[0].UID {
				t.Fatalf("tick %d: want the old pod and a replacement on another revision", tick.Tick)
			}
			checkProtocolPod(t, objects.pods.Items[0], original.Name, "pair-v1")
			checkProtocolPod(t, objects.pods.Items[1], second, "pair-v2")
		case 5:
			if len(objects.pods.Items) != 1 || d.store.Rows()[0].RunningRevision != second {
				t.Fatalf("tick %d: the row must promote the replacement", tick.Tick)
			}
			checkProtocolPod(t, objects.pods.Items[0], second, "pair-v2")
		case 6:
			if len(objects.pods.Items) != 2 {
				t.Fatalf("want one replacement for the clear, got %d pods", len(objects.pods.Items))
			}
			checkProtocolPod(t, objects.pods.Items[0], d.recordedTarget, "")
			checkProtocolPod(t, objects.pods.Items[1], second, "pair-v2")
		case 7:
			if d.recordedTarget != original.Name {
				t.Fatalf("returning to pair-v1 selected %s, want %s", d.recordedTarget, original.Name)
			}
		}
	}
}

func checkProtocolRevision(t *testing.T, objects protocolObjects, name, token string, original appsv1.ControllerRevision) {
	t.Helper()
	for i := range objects.revisions.Items {
		cr := &objects.revisions.Items[i]
		if cr.Name == original.Name && !bytes.Equal(cr.Data.Raw, original.Data.Raw) {
			t.Fatalf("stored revision %s changed its template", cr.Name)
		}
		if cr.Name == name {
			payload, err := revision.PayloadFromControllerRevision(cr)
			if err != nil || payload == nil {
				t.Fatalf("read revision %s: %v", name, err)
			}
			value, present := cr.Annotations[query.LabelPairingProtocol]
			if value != token || present != (token != "") || (payload.PairingProtocol != nil) != present ||
				ptr.Deref(payload.PairingProtocol, "") != token || payload.PodSpec.Containers[0].Image != protocolImage ||
				payload.PodMeta == nil || !maps.Equal(payload.PodMeta.Annotations, map[string]string{"keep": "first", "remove": "first"}) {
				t.Fatalf("revision %s has annotation %q, present=%t and payload %+v", name, value, present, payload)
			}
			return
		}
	}
	t.Fatalf("missing revision %s", name)
}

func checkProtocolPod(t *testing.T, pod corev1.Pod, name, token string) {
	t.Helper()
	label, present := pod.Labels[query.LabelPairingProtocol]
	if pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(name) ||
		label != token || present != (token != "") || pod.Spec.Containers[0].Image != protocolImage {
		t.Fatalf("pod %s has image %q and labels %v, want %s on %q", pod.Name, pod.Spec.Containers[0].Image, pod.Labels, name, token)
	}
}

func TestPairingProtocolRefusesInvalidWrites(t *testing.T) {
	for _, tc := range []struct {
		name, event, reason string
	}{
		{"missing token", "spec.pairingProtocol: {}", "explicit null"},
		{"empty token", "spec.pairingProtocol: {protocol: \"\"}", "explicit null"},
		{"invalid label", "spec.pairingProtocol: {protocol: bad/token}", "label value"},
		{"long label", fmt.Sprintf("spec.pairingProtocol: {protocol: %s}", strings.Repeat("a", 64)), "label value"},
		{"variant", "spec.pairingProtocol[force]: {protocol: v1}", "takes no variant"},
		{"image", "spec.pairingProtocol: {protocol: v1, image: new}", "not one of protocol, annotations"},
		{"unknown component", "spec.pairingProtocol: {protocol: v2, annotations: {absent: {stage: next}}}", "no component role"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := mustDriver(t, minimalScenario)
			before := readProtocolObjects(t, d)
			err := applyProtocolEvent(t, d, tc.event)
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got %v, want %q", err, tc.reason)
			}
			if !reflect.DeepEqual(before, readProtocolObjects(t, d)) {
				t.Fatal("a refused write changed the cluster objects")
			}
		})
	}
}

func TestPairingProtocolProjectsOnlyAdmittedRoles(t *testing.T) {
	t.Run("unknown role", func(t *testing.T) {
		unknown := strings.Replace(minimalScenario, "    replicas:", "    component: absent\n    replicas:", 1)
		require.ErrorContains(t, driverError(t, unknown), "not a component role")
	})
	for _, tc := range []struct {
		component types.ComponentType
		initial   string
		event     string
		reason    string
	}{
		{types.ComponentRouter, "", "{protocol: v1}", "does not project"},
		{types.ComponentRouter, "v1", "", "does not project"},
		{types.ComponentEngine, "bad/token", "", "label value"},
		{types.ComponentEncoder, "", "{protocol: v1}", "keep or clear"},
		{types.ComponentEncoder, "v1", "{protocol: v2}", "keep or clear"},
		{types.ComponentEncoder, "v1", "{protocol: null}", ""},
	} {
		t.Run(fmt.Sprintf("%s-%s-%s", tc.component, tc.initial, tc.event), func(t *testing.T) {
			text := minimalScenario
			if tc.initial != "" {
				text = strings.Replace(text, "    replicas:", "    pairingProtocol: "+tc.initial+"\n    replicas:", 1)
			}
			s, err := Parse([]byte(text), Vocabulary{})
			require.NoError(t, err)
			d, err := newDriver(t.Context(), s, Options{Component: tc.component})
			if tc.event == "" {
				require.ErrorContains(t, err, tc.reason)
				return
			}
			require.NoError(t, err)

			before := readProtocolObjects(t, d)
			err = applyProtocolEvent(t, d, "spec.pairingProtocol: "+tc.event)
			after := readProtocolObjects(t, d)
			if tc.reason != "" {
				require.ErrorContains(t, err, tc.reason)
				require.Equal(t, before, after, "a refused projection changed the replica, its revisions or its pods")
				return
			}
			require.NoError(t, err)
			require.Nil(t, after.replica.Spec.PairingProtocol, "clearing the encoder's protocol must remove its token")
			require.Equal(t, before.replica.Generation+1, after.replica.Generation)
		})
	}
	d := mustDriver(t, minimalScenario)
	d.ownerGone = true
	require.ErrorContains(t, applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: v1}"), "deleted")
}

func TestPairingProtocolCanClearInPlace(t *testing.T) {
	for _, token := range []string{"", "pair-v2"} {
		t.Run("protocol="+token, func(t *testing.T) { checkInPlaceProtocol(t, token) })
	}
}

func checkInPlaceProtocol(t *testing.T, token string) {
	t.Helper()
	const events = `  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: null}
  - tick: 3
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
      - pod.ready[source]: {pod: {index: 0}}
  - tick: 4
  - tick: 5
    events:
      - pod.ready[source]: {pod: {index: 0}}
  - tick: 6
    events:
      - endpoint.rotationIn[source]: {pod: {index: 0}}
`
	walk := strings.NewReplacer("SurgeThenDrain", "InPlaceIfPossible", "maxUnavailable: \"0\"", "maxUnavailable: \"1\"", "maxSurge: \"1\"", "maxSurge: \"0\"").Replace(protocolReplica)
	timeline := events
	if token != "" {
		timeline = strings.Replace(timeline, "protocol: null", "protocol: "+token, 1)
	}
	s, err := Parse([]byte(walk+timeline), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d := mustDriver(t, walk)
	initial := readProtocolObjects(t, d)
	old := initial.revisions.Items[0]
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		objects := readProtocolObjects(t, d)
		if len(objects.pods.Items) != 1 || objects.pods.Items[0].UID != initial.pods.Items[0].UID {
			t.Fatalf("tick %d replaced the pod", tick.Tick)
		}
		pod := objects.pods.Items[0]
		if pod.Labels[query.LabelRevisionHash] == query.RevisionHashFromControllerRevisionName(old.Name) {
			checkProtocolPod(t, pod, old.Name, "pair-v1")
		} else {
			checkProtocolPod(t, pod, d.recordedTarget, token)
		}
	}
	pod := readProtocolObjects(t, d).pods.Items[0]
	checkProtocolPod(t, pod, d.recordedTarget, token)
	if d.recordedTarget == old.Name || d.store.Rows()[0].RunningRevision != d.recordedTarget {
		t.Fatalf("the replica did not promote the requested revision: %+v", d.store.Rows())
	}
	templates, err := d.revisionTemplates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pod.Labels[query.LabelPairingProtocol] = "pair-v1"
	if why := PodTemplateDisagreement(&pod, templates[pod.Labels[query.LabelRevisionHash]]); !strings.Contains(why, "pairing") {
		t.Fatalf("a pod with its old protocol escaped the revision check: %q", why)
	}
}

func TestPairingProtocolRollbackKeepsItsStoredTemplate(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	old := readProtocolObjects(t, d).revisions.Items[0]
	if err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {extra: middle}}}"); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(t.Context(), Tick{Tick: 1}); err != nil {
		t.Fatal(err)
	}
	middle := readProtocolObjects(t, d)
	for _, pod := range middle.pods.Items {
		want := map[string]string{"keep": "first", "remove": "first"}
		if pod.Labels[query.LabelPairingProtocol] == "pair-v2" {
			want["extra"] = "middle"
		}
		if !maps.Equal(pod.Annotations, want) {
			t.Fatalf("pod %s annotations %v, want %v", pod.Name, pod.Annotations, want)
		}
	}
	templates, err := d.revisionTemplates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := templates[query.RevisionHashFromControllerRevisionName(d.recordedTarget)].Annotations; got["extra"] != "middle" {
		t.Fatalf("target revision lost its template annotations: %v", got)
	}
	if err := applyProtocolEvent(t, d, "spec.rollbackTarget[set]: {image: "+protocolImage+"}"); err == nil || !strings.Contains(err.Error(), "multiple stored revisions") {
		t.Fatalf("rollback to an ambiguous image: %v", err)
	}
	if err := applyProtocolEvent(t, d, "spec.rollbackTarget[set]: {image: "+old.Name+"}"); err != nil {
		t.Fatal(err)
	}
	if err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v3}"); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(t.Context(), Tick{Tick: 2}); err != nil {
		t.Fatal(err)
	}
	objects := readProtocolObjects(t, d)
	if len(objects.revisions.Items) != 3 || d.rollTarget != old.Name || d.recordedTarget == old.Name {
		t.Fatalf("rollback selected %s, spec selected %s, revisions %d", d.rollTarget, d.recordedTarget, len(objects.revisions.Items))
	}
	checkProtocolRevision(t, objects, d.rollTarget, "pair-v1", old)
}

// A protocol edit can change annotations on one component.

func TestProtocolChangeWithEncoderAnnotations(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	before := readProtocolObjects(t, d)
	err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v2, annotations: {encoder: {stage: next}}}")
	if err == nil || !strings.Contains(err.Error(), "encoder") {
		t.Fatalf("changing the token while patching an encoder returned %v", err)
	}
	if !reflect.DeepEqual(before, readProtocolObjects(t, d)) {
		t.Fatal("the refused event wrote a replica, pod or revision")
	}

	t.Run("keep then clear", func(t *testing.T) {
		d := mustDriver(t, protocolReplica)
		before := readProtocolObjects(t, d)
		const keep = "spec.pairingProtocol: {protocol: pair-v1, annotations: {encoder: {stage: next}}}"
		require.NoError(t, applyProtocolEvent(t, d, keep))
		require.Equal(t, before, readProtocolObjects(t, d))
		clear := strings.Replace(keep, "pair-v1", "null", 1)
		require.NoError(t, applyProtocolEvent(t, d, clear))
		after := readProtocolObjects(t, d)
		require.Nil(t, after.replica.Spec.PairingProtocol)
		require.Equal(t, before.replica.Generation+1, after.replica.Generation)
		require.Equal(t, before.replica.Spec.Runners, after.replica.Spec.Runners)
	})
}

func TestProtocolEditCanChangeOnlyTheRouterAnnotations(t *testing.T) {
	walk := strings.Replace(minimalScenario, "    replicas:", "    component: router\n    replicas:", 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v2, annotations: {router: {stage: next}}}")
	if err != nil {
		t.Fatal(err)
	}
	after := readProtocolObjects(t, d)
	runner := after.replica.Spec.Runners[0].Template
	if after.replica.Spec.PairingProtocol != nil || runner.Annotations["stage"] != "next" || after.replica.Generation != before.replica.Generation+1 {
		t.Fatalf("router has protocol %v, annotations %v and generation %d", after.replica.Spec.PairingProtocol, runner.Annotations, after.replica.Generation)
	}
}

// A rollback needs a stored revision.

func TestRollbackNeedsAStoredRevision(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	before := readProtocolObjects(t, d)
	for _, ref := range []string{before.revisions.Items[0].Name + "-missing", "registry.example.com/runtime:missing"} {
		err := applyProtocolEvent(t, d, "spec.rollbackTarget[set]: {image: "+ref+"}")
		if err == nil || !strings.Contains(err.Error(), "no stored revision") {
			t.Errorf("rollback to %q returned %v", ref, err)
		}
		if got := readProtocolObjects(t, d); !reflect.DeepEqual(before, got) {
			t.Fatalf("rollback to %q changed the replica or its history from %d revisions to %d", ref, len(before.revisions.Items), len(got.revisions.Items))
		}
	}
}

// Protocol edits use the fields supplied by the event and preserve other runner settings.

func TestProtocolArgumentsBelongToTheirEvent(t *testing.T) {
	check := func(id, key, args string) {
		t.Helper()
		_, err := Parse([]byte(minimalScenario+"    events:\n      - "+id+": {"+args+"}\n"), Vocabulary{})
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("%s with %s: %v", id, args, err)
		}
	}
	for id := range eventAppliers {
		if id != PairingProtocolEdit {
			check(id, "argument \"protocol\"", "protocol: pair-v1")
		}
	}
	check(ClockAdvance, "argument \"protocol\"", "duration: 1s, protocol: pair-v1")
	check(PairingProtocolEdit, "explicit null", "annotations: {engine: {stage: next}}")
	check(PairingProtocolEdit, "uid", "protocol: pair-v1, uid: pod-1")
}

func TestProtocolAnnotationEditOnTheSameRevisionImage(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    replicas:", "    component: decoder\n    replicas:", 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	if err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v1, annotations: {decoder: {stage: next}, engine: {stage: peer}}}"); err != nil {
		t.Fatal(err)
	}
	after := readProtocolObjects(t, d)
	if after.replica.Generation != before.replica.Generation+1 || after.replica.Spec.Runners[0].Template.Annotations["stage"] != "next" {
		t.Fatalf("decoder generation %d, annotations %v", after.replica.Generation, after.replica.Spec.Runners[0].Template.Annotations)
	}
}

func TestProtocolObserverReadsTheStoredLabel(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	p := readProtocolObjects(t, d).pods.Items[0]
	templates, err := d.revisionTemplates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	template := templates[p.Labels[query.LabelRevisionHash]]
	if template.PairingProtocol != "pair-v1" || PodTemplateDisagreement(&p, template) != "" {
		t.Fatalf("the pod carries %q and its stored revision reports %q", p.Labels[query.LabelPairingProtocol], template.PairingProtocol)
	}
	template.PairingProtocol = ""
	p.Labels[query.LabelPairingProtocol] = ""
	if why := PodTemplateDisagreement(&p, template); why == "" {
		t.Fatal("an empty protocol label passed for an absent label")
	}
}

func TestProtocolWriteKeepsTheLatestRunnerTemplates(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    replicas:", "    workers: 1\n    replicas:", 1)
	walk = strings.Replace(walk, "index: 0, ready: true", "index: 0, runner: leader, ready: true", 1)
	d := mustDriver(t, walk)
	const image = "registry.example.com/runtime:v2"
	for _, change := range []struct {
		step, event, queue string
		workers            int32
	}{
		{"image", "spec.revision: {image: " + image + "}", "", 1},
		{"queue", "spec.annotationOnly: {labels: {kueue.x-k8s.io/queue-name: queue-a}}", "queue-a", 1},
		{"width", "spec.gangWidth: {to: 2}", "queue-a", 2},
	} {
		if err := applyProtocolEvent(t, d, change.event); err != nil {
			t.Fatal(err)
		}
		patch := fmt.Sprintf("spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {step: %s}}}", change.step)
		if err := applyProtocolEvent(t, d, patch); err != nil {
			t.Fatal(err)
		}
		runners := readProtocolObjects(t, d).replica.Spec.Runners
		if len(runners) != 2 || runners[1].Size != change.workers {
			t.Fatalf("%s: got runners %+v", change.event, runners)
		}
		for _, r := range runners {
			if r.Template.Spec.Containers[0].Image != image || r.Template.Labels[constants.KueueQueueLabelKey] != change.queue {
				t.Fatalf("%s: %s has image %s and labels %v", change.event, r.Name, r.Template.Spec.Containers[0].Image, r.Template.Labels)
			}
			if r.Template.Annotations["step"] != change.step {
				t.Fatalf("%s: %s has annotations %v", change.event, r.Name, r.Template.Annotations)
			}
		}
	}
}

// A pod keeps its current queue during rollback.

func TestRollbackPodKeepsTheCurrentQueue(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    podAnnotations:", "    podLabels: {kueue.x-k8s.io/queue-name: queue-a}\n    podAnnotations:", 1)
	walk += `  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {keep: second, extra: new}}}
  - tick: 3
    events:
      - pod.ready[target]: {pod: {index: 0, ordinal: 1}}
      - endpoint.rotationIn[target]: {pod: {index: 0, ordinal: 1}}
  - tick: 4
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
  - tick: 5
    events:
      - pod.deleted[source]: {pod: {index: 0}}
`
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d := mustDriver(t, walk)
	first := readProtocolObjects(t, d).revisions.Items[0].Name
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
	}
	if err := applyProtocolEvent(t, d, "spec.annotationOnly: {labels: {kueue.x-k8s.io/queue-name: queue-b}}"); err != nil {
		t.Fatal(err)
	}
	if err := applyProtocolEvent(t, d, fmt.Sprintf("spec.rollbackTarget[set]: {image: %s}", first)); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(t.Context(), Tick{Tick: 6}); err != nil {
		t.Fatal(err)
	}
	objects := readProtocolObjects(t, d)
	for _, p := range objects.pods.Items {
		if p.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(first) {
			continue
		}
		checkProtocolPod(t, p, first, "pair-v1")
		if queue := p.Labels[constants.KueueQueueLabelKey]; queue != "queue-b" {
			t.Fatalf("rollback pod %s has queue %q, want queue-b", p.Name, queue)
		}
		if _, extra := p.Annotations["extra"]; extra || p.Annotations["keep"] != "first" {
			t.Fatalf("rollback pod %s has annotations %v", p.Name, p.Annotations)
		}
		return
	}
	t.Fatalf("no replacement on stored revision %s among %d pods", first, len(objects.pods.Items))
}

// A component's role and the annotations in the edit determine which protocol it receives.
func TestProjectedProtocolByRole(t *testing.T) {
	current, same, next := ptr.To("v1"), ptr.To("v1"), ptr.To("v2")
	routerEdit := map[string]map[string]*string{"router": nil}
	encoderEdit := map[string]map[string]*string{"encoder": nil}
	const routerError = `the service does not project a pairing protocol onto "router"`
	const encoderError = "a service with an encoder can only keep or clear its protocol"
	for _, row := range []struct {
		name               string
		component          types.ComponentType
		current, requested *string
		annotations        map[string]map[string]*string
		want               *string
		wantError          string
	}{
		{"router needs its own annotation edit", types.ComponentRouter, nil, next, encoderEdit, nil, routerError},
		{"router accepts its own edit without a protocol", types.ComponentRouter, nil, next, routerEdit, nil, ""},
		{"router can clear its annotations with no token", types.ComponentRouter, nil, nil, routerEdit, nil, ""},
		{"router edits on a service with an encoder", types.ComponentRouter, nil, next, map[string]map[string]*string{"router": {}, "encoder": {}}, nil, ""},
		{"engine sets the first protocol", types.ComponentEngine, nil, next, nil, next, ""},
		{"decoder changes the protocol", types.ComponentDecoder, current, next, routerEdit, next, ""},
		{"encoder refuses the first protocol", types.ComponentEncoder, nil, next, nil, nil, encoderError},
		{"encoder refuses to replace its protocol", types.ComponentEncoder, current, next, nil, nil, encoderError},
		{"encoder keeps the requested value", types.ComponentEncoder, current, same, nil, same, ""},
		{"encoder clears its protocol", types.ComponentEncoder, current, nil, nil, nil, ""},
		{"encoder annotation edit refuses a change", types.ComponentEngine, current, next, encoderEdit, nil, encoderError},
		{"encoder annotation edit permits the same value", types.ComponentEngine, current, same, encoderEdit, same, ""},
		{"encoder annotation edit permits a clear", types.ComponentDecoder, current, nil, encoderEdit, nil, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := driver{opts: Options{Component: row.component}, spec: SpecState{PairingProtocol: row.current}}
			got, err := d.projectedProtocol(PairingProtocolPatch{Protocol: row.requested, Annotations: row.annotations})
			require.Same(t, row.want, got)
			if row.wantError != "" {
				require.EqualError(t, err, row.wantError)
				return
			}
			require.NoError(t, err)
		})
	}
}

// An invalid event reports the first refusal before reading or writing the replica.
func TestPairingProtocolRefusalOrder(t *testing.T) {
	const prefix = "replay: spec.pairingProtocol: "
	badToken := strings.Repeat("x", 63) + "/"
	longToken := strings.Repeat("x", 64)
	unknownRoles := map[string]map[string]*string{"decoder": nil, "unknown-b": nil, "unknown-a": nil}
	for _, row := range []struct {
		name, variant string
		component     types.ComponentType
		patch         *PairingProtocolPatch
		deleted       bool
		want          string
	}{
		{"variant before missing patch", "forced", types.ComponentEngine, nil, false, "replay: spec.pairingProtocol takes no variant"},
		{"missing patch before projection", "", types.ComponentRouter, nil, false, "replay: spec.pairingProtocol needs a protocol token or an explicit null to clear the field"},
		{"empty token before projection", "", types.ComponentRouter, &PairingProtocolPatch{Protocol: ptr.To("")}, false, "replay: use an explicit null to clear the pairing protocol"},
		{"invalid label before projection", "", types.ComponentRouter, &PairingProtocolPatch{Protocol: &badToken}, true,
			"replay: the protocol must fit a Kubernetes label value: " + strings.Join(content.IsLabelValue(badToken), ", ")},
		{"label exceeds the length limit", "", types.ComponentEngine, &PairingProtocolPatch{Protocol: &longToken}, false,
			"replay: the protocol must fit a Kubernetes label value: must be no more than 63 bytes"},
		{"label contains a slash", "", types.ComponentEngine, &PairingProtocolPatch{Protocol: ptr.To("a/b")}, false,
			"replay: the protocol must fit a Kubernetes label value: " + strings.Join(content.IsLabelValue("a/b"), ", ")},
		{"router refusal before deletion", "", types.ComponentRouter, &PairingProtocolPatch{}, true, prefix + `the service does not project a pairing protocol onto "router"`},
		{"encoder refusal before deletion", "", types.ComponentEncoder, &PairingProtocolPatch{Protocol: ptr.To("new")}, true, prefix + "a service with an encoder can only keep or clear its protocol"},
		{"deletion before unknown roles", "", types.ComponentEngine, &PairingProtocolPatch{Annotations: unknownRoles}, true, prefix + "the projected replica was deleted"},
		{"first unknown role in name order", "", types.ComponentEngine, &PairingProtocolPatch{Annotations: unknownRoles}, false, prefix + `no component role "unknown-a" can receive template annotations`},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := driver{opts: Options{Component: row.component}, ownerGone: row.deleted}
			event := TimelineEvent{ID: PairingProtocolEdit, Variant: row.variant, Args: EventArgs{Pairing: row.patch}}
			detail, err := applyPairingProtocol(t.Context(), &d, event)
			require.EqualError(t, err, row.want)
			require.Empty(t, detail)
			require.Equal(t, SpecState{}, d.spec)
		})
	}
}

// A runner can have runtime annotations in addition to the ones on the replica.
func TestPairingProtocolWritesChangedFields(t *testing.T) {
	walk := strings.NewReplacer("    replicas:", "    workers: 1\n    replicas:",
		"index: 0, ready: true", "index: 0, runner: leader, ready: true").Replace(protocolReplica)
	original := map[string]string{"keep": "first", "remove": "first"}
	withRuntime := map[string]string{"keep": "first", "remove": "first", "runtime": "only"}
	for _, row := range []struct {
		name        string
		token       *string
		annotations map[string]map[string]*string
		wantReplica map[string]string
		wantRuntime map[string]string
		write       bool
	}{
		{"peer edit alone skips the write", ptr.To("pair-v1"), map[string]map[string]*string{"decoder": nil}, original, withRuntime, false},
		{"equal replica annotations skip the write", ptr.To("pair-v1"), map[string]map[string]*string{"engine": {"keep": ptr.To("first")}}, original, withRuntime, false},
		{"protocol alone keeps each runner template", ptr.To("pair-v2"), nil, original, withRuntime, true},
		{"annotations alone update both templates", ptr.To("pair-v1"), map[string]map[string]*string{"engine": {"remove": nil, "keep": ptr.To("next")}},
			map[string]string{"keep": "next"}, map[string]string{"keep": "next", "runtime": "only"}, true},
		{"explicit null clears both fields", nil, map[string]map[string]*string{"engine": nil}, nil, nil, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := mustDriver(t, walk)
			d.runtimeRunners = d.owner.DeepCopy().Spec.Runners
			require.Len(t, d.runtimeRunners, 2)
			for i := range d.runtimeRunners {
				d.runtimeRunners[i].Template.Annotations["runtime"] = "only"
			}
			before := readProtocolObjects(t, d)
			store := d.cli
			if !row.write {
				d.cli = nil // An unchanged edit must finish without an API call.
			}
			patch := PairingProtocolPatch{Protocol: row.token, Annotations: row.annotations}
			detail, err := applyPairingProtocol(t.Context(), d, TimelineEvent{ID: PairingProtocolEdit, Args: EventArgs{Pairing: &patch}})
			require.NoError(t, err)
			d.cli = store
			generation := before.replica.Generation
			if row.write {
				generation++
			}
			require.Equal(t, fmt.Sprintf("protocol=%q generation=%d", ptr.Deref(row.token, ""), generation), detail)
			after := readProtocolObjects(t, d)
			require.Equal(t, generation, after.replica.Generation)
			require.Equal(t, row.write, before.replica.ResourceVersion != after.replica.ResourceVersion)
			require.Equal(t, row.token, after.replica.Spec.PairingProtocol)
			require.Equal(t, row.token, d.spec.PairingProtocol)
			require.Equal(t, row.wantReplica, d.spec.PodAnnotations)
			require.Len(t, after.replica.Spec.Runners, 2)
			require.Len(t, d.runtimeRunners, 2)
			for i, runner := range after.replica.Spec.Runners {
				require.Equal(t, row.wantReplica, runner.Template.Annotations)
				require.Equal(t, row.wantRuntime, d.runtimeRunners[i].Template.Annotations)
			}
			require.Equal(t, before.pods, after.pods)
			require.Equal(t, before.revisions, after.revisions)
		})
	}
}

func TestPairingProtocolRemovesStoredRunnerAnnotation(t *testing.T) {
	replay := mustDriver(t, protocolReplica)
	require.NoError(t, applyProtocolEvent(t, replay, "spec.revision: {renderedFrom: runtime, annotations: {keep: first}}"))
	before := readProtocolObjects(t, replay).replica
	require.Len(t, before.Spec.Runners, 1)
	require.Equal(t, "first", before.Spec.Runners[0].Template.Annotations["remove"])
	require.NotContains(t, replay.spec.PodAnnotations, "remove")

	require.NoError(t, applyProtocolEvent(t, replay, "spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {remove: null}}}"))
	after := readProtocolObjects(t, replay).replica
	require.Equal(t, before.Generation+1, after.Generation)
	require.Equal(t, ptr.To("pair-v2"), after.Spec.PairingProtocol)
	require.Len(t, after.Spec.Runners, 1)
	require.Equal(t, map[string]string{"keep": "first"}, after.Spec.Runners[0].Template.Annotations)
}

// An edit that leaves the component unchanged preserves its stored values and reports its own protocol.
func TestPairingProtocolSkipsUnchangedReplica(t *testing.T) {
	current, same := ptr.To("v1"), ptr.To("v1")
	for _, row := range []struct {
		name        string
		component   types.ComponentType
		current     *string
		annotations map[string]string
		patch       PairingProtocolPatch
		detail      string
	}{
		{"empty patch on absent annotations", types.ComponentEngine, current, nil,
			PairingProtocolPatch{same, map[string]map[string]*string{"engine": {}}}, `protocol="v1" generation=7`},
		{"clear on empty annotations", types.ComponentEngine, current, map[string]string{},
			PairingProtocolPatch{same, map[string]map[string]*string{"engine": nil}}, `protocol="v1" generation=7`},
		{"router reports its projected protocol", types.ComponentRouter, nil, nil,
			PairingProtocolPatch{same, map[string]map[string]*string{"router": nil}}, `protocol="" generation=7`},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := driver{opts: Options{Component: row.component}, owner: &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Generation: 7}},
				spec: SpecState{PairingProtocol: row.current, PodAnnotations: row.annotations}}
			event := TimelineEvent{ID: PairingProtocolEdit, Args: EventArgs{Pairing: &row.patch}}
			detail, err := applyPairingProtocol(t.Context(), &d, event)
			require.NoError(t, err)
			require.Equal(t, row.detail, detail)
			require.Same(t, row.current, d.spec.PairingProtocol)
			require.Equal(t, row.annotations, d.spec.PodAnnotations)
		})
	}
}

// The caller sees the replica writer's full error and both copies of the template keep their values.
func TestPairingProtocolOwnerErrors(t *testing.T) {
	refusal := errors.New("replica unavailable")
	for _, row := range []struct {
		name      string
		intercept interceptor.Funcs
	}{
		{"read fails", interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return refusal
		}}},
		{"update fails", interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return refusal }}},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := mustDriver(t, protocolReplica)
			d.runtimeRunners = d.owner.DeepCopy().Spec.Runners
			owner := d.owner.DeepCopy()
			before := readProtocolObjects(t, d)
			store := d.cli
			d.cli = interceptor.NewClient(store.(client.WithWatch), row.intercept)
			writerError := d.writeOwnerSpec(t.Context(), nil)
			require.ErrorIs(t, writerError, refusal)
			patch := PairingProtocolPatch{Protocol: ptr.To("new"), Annotations: map[string]map[string]*string{"engine": nil}}
			detail, err := applyPairingProtocol(t.Context(), d, TimelineEvent{ID: PairingProtocolEdit, Args: EventArgs{Pairing: &patch}})
			require.ErrorIs(t, err, refusal)
			require.EqualError(t, err, writerError.Error())
			require.Empty(t, detail)
			d.cli = store
			require.Equal(t, before, readProtocolObjects(t, d))
			require.Equal(t, before.replica.Spec.PairingProtocol, d.spec.PairingProtocol)
			require.Equal(t, before.replica.Spec.Runners[0].Template.Annotations, d.spec.PodAnnotations)
			require.Equal(t, before.replica.Spec.Runners, d.runtimeRunners)
			require.Equal(t, owner, d.owner)
		})
	}
}

// A rollback reads revisions in list order and can choose an image only after reading the entire list.
func TestRollbackTargetFromStoredRevisions(t *testing.T) {
	type history []appsv1.ControllerRevision
	stored := func(name, data string) appsv1.ControllerRevision {
		return appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: runtime.RawExtension{Raw: []byte(data)}}
	}
	first := stored("first", `{"podSpec":{"containers":[{"image":"shared"},{"image":"other"}]}}`)
	second := stored("second", `{"podSpec":{"containers":[{"image":"shared"}]}}`)
	named := stored("shared", `{"podSpec":{"containers":[{"image":"by-name"}]}}`)
	unreadable := stored("broken", "{")
	emptyImage := stored("empty", `{"podSpec":{"containers":[{}]}}`)
	const decodeError = "unmarshal ControllerRevision broken data: unexpected end of JSON input"
	const missingImage = "replay: rollback revision empty carries no runner image"
	for _, row := range []struct {
		name, request string
		revisions     history
		listError     error
		want          *appsv1.ControllerRevision
		image, reason string
	}{
		{"list failure", "first", nil, errors.New("history unavailable"), nil, "", "history unavailable"},
		{"empty history", "first", nil, nil, nil, "", `replay: no stored revision has name or image "first"`},
		{"only the first container supplies the image", "other", history{first}, nil, nil, "", `replay: no stored revision has name or image "other"`},
		{"sole image match after a different image", "shared", history{emptyImage, first}, nil, &first, "shared", ""},
		{"shared image requires a name", "shared", history{first, second}, nil, nil, "", `replay: multiple stored revisions run image "shared". Use the ControllerRevision name to roll back`},
		{"name wins after two image matches", "shared", history{first, second, named}, nil, &named, "by-name", ""},
		{"name ends the search before bad data", "first", history{first, unreadable}, nil, &first, "shared", ""},
		{"bad data before a name", "first", history{unreadable, first}, nil, nil, "", decodeError},
		{"bad data after an image match", "shared", history{first, unreadable}, nil, nil, "", decodeError},
		{"named revision without data", "empty", history{stored("empty", "")}, nil, nil, "", missingImage},
		{"named revision without a pod spec", "empty", history{stored("empty", "{}")}, nil, nil, "", missingImage},
		{"named revision without containers", "empty", history{stored("empty", `{"podSpec":{}}`)}, nil, nil, "", missingImage},
		{"named revision with an empty image value", "empty", history{emptyImage}, nil, &emptyImage, "", ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := driver{opts: Options{OwnerName: "model", Namespace: "team-a", Component: types.ComponentDecoder}}
			calls := 0
			d.cli = interceptor.NewClient(nil, interceptor.Funcs{List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
				calls++
				scope := (&client.ListOptions{}).ApplyOptions(options)
				require.Equal(t, d.opts.Namespace, scope.Namespace)
				require.Equal(t, labels.SelectorFromSet(d.selectorLabels()).String(), scope.LabelSelector.String())
				list.(*appsv1.ControllerRevisionList).Items = row.revisions
				return row.listError
			}})
			got, image, err := d.rollbackTarget(t.Context(), row.request)
			require.Equal(t, 1, calls)
			require.Equal(t, row.want, got)
			require.Equal(t, row.image, image)
			if row.reason == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, row.reason)
			if row.listError != nil {
				require.ErrorIs(t, err, row.listError)
			}
		})
	}
}

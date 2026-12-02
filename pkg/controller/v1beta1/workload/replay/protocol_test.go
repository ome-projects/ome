package replay

import (
	"bytes"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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
	if why := templateDisagreement(&pod, templates[pod.Labels[query.LabelRevisionHash]]); !strings.Contains(why, "pairing") {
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

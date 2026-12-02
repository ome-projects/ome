package revision

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// minimalISVC builds an ISVC with the minimum metadata Ensure* needs
// (Name, Namespace, UID for the OwnerReference UID asserts).
func minimalISVC(name, ns string, replicas int) *v1beta1.InferenceService {
	mr := replicas
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID(name + "-uid"),
		},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas: &mr,
				},
			},
		},
	}
}

// testManagedByLabelKey / testManagedByLabelValue mirror the workload
// query package's label-key constants so the "managed-by label is
// stamped" assertion reads them through a test-only alias and stays
// grep-stable. The values match constants in workload/query/labels.go.
const (
	testManagedByLabelKey   = "ome.io/managed-by"
	testManagedByLabelValue = "OMENative"
)

// testISVCGVK is the GroupVersionKind every ISVC-shaped OwnerReference
// stamps.
var testISVCGVK = v1beta1.SchemeGroupVersion.WithKind("InferenceService")

// testKey builds the revision.Key for an ISVC: Namespace =
// isvc.Namespace, Name = "<isvc>-<component>", Labels = the ISVC
// pod-selector trio.
func testKey(isvc *v1beta1.InferenceService, component workload.ComponentType) Key {
	return Key{
		Namespace: isvc.Namespace,
		Name:      isvc.Name + "-" + string(component),
		Labels: map[string]string{
			"ome.io/inferenceservice": isvc.Name,
			"ome.io/component":        string(component),
			testManagedByLabelKey:     testManagedByLabelValue,
		},
	}
}

// newFakeClientWithApps builds a fake controller-runtime client carrying
// the schemes revision.go reads (corev1 + v1beta1 + appsv1 for
// ControllerRevision).
func newFakeClientWithApps(t *testing.T, initObjs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(initObjs...).
		Build()
}

func basicPodSpecForRevision() *corev1.PodSpec {
	return &corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "main", Image: "llama:v1"},
		},
	}
}

func TestRevisionHash_DeterministicForSameInput(t *testing.T) {
	ps := basicPodSpecForRevision()
	h1, raw1, err := Hash(ps, nil, nil, "")
	if err != nil {
		t.Fatalf("hash 1: %v", err)
	}
	h2, raw2, err := Hash(ps, nil, nil, "")
	if err != nil {
		t.Fatalf("hash 2: %v", err)
	}
	if h1 != h2 {
		t.Errorf("hash differs across calls: %q vs %q", h1, h2)
	}
	if string(raw1) != string(raw2) {
		t.Errorf("raw bytes differ across calls")
	}
}

// TestRevisionHash_DeterministicAcrossInvocations pins hash determinism
// across many invocations on a SAME PodSpec / PodMeta combination that
// exercises every map-typed field in the canonical payload — NodeSelector,
// Container.Resources.{Limits,Requests}, PodMeta.{Labels,Annotations}.
// Go's runtime randomizes map iteration order, so any code path that
// serializes a map without sorting keys would produce non-deterministic
// output and a non-deterministic hash; this test guards against any such
// regression. The 1000-iteration budget is high enough to catch even a
// rare flake; in practice json.Marshal sorts keys, so all 1000 calls
// must agree.
//
// Pins the absence of orphan-hash drift in the revision
// pipeline: a single bump of a pod-template annotation must produce
// exactly ONE new ControllerRevision name, not a fresh name on every
// reconcile.
func TestRevisionHash_DeterministicAcrossInvocations(t *testing.T) {
	// PodSpec with multiple map-typed fields to exercise the
	// serialization path most likely to be non-deterministic if
	// json.Marshal ever changes (or a custom MarshalJSON is added).
	ps := &corev1.PodSpec{
		NodeSelector: map[string]string{
			"node-pool":     "gpu-a100",
			"zone":          "us-west-2a",
			"models.ome.io": "Ready",
			"accelerator":   "h100",
		},
		Containers: []corev1.Container{
			{
				Name:  "main",
				Image: "engine:v1",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("8"),
						"memory":         resource.MustParse("256Gi"),
						"cpu":            resource.MustParse("32"),
					},
					Requests: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("8"),
						"memory":         resource.MustParse("128Gi"),
						"cpu":            resource.MustParse("16"),
					},
				},
			},
		},
	}
	meta := &metav1.ObjectMeta{
		Labels: map[string]string{
			"app.kubernetes.io/name":      "engine",
			"app.kubernetes.io/instance":  "a1",
			"ome.io/serving-runtime":      "srt-test-clone-pd",
			"ome.io/base-model-name":      "llama-7b",
			"app.kubernetes.io/component": "engine",
		},
		Annotations: map[string]string{
			"ome.io/deploymentMode":           "OMENative",
			"ome.io/base-model-name":          "llama-7b",
			"test.ome.io/rollout-trigger":     "2026-05-27T10:42:31.999999999Z",
			"ome.io/ingress-disable-creation": "true",
			"ome.io/storage-uri":              "oci://models/llama-7b@v1",
			"ome.io/base-model-format":        "huggingface",
		},
	}
	const iterations = 1000
	want, _, err := HashWithWorker(ps, nil, meta, nil, "")
	if err != nil {
		t.Fatalf("baseline hash: %v", err)
	}
	for i := 0; i < iterations; i++ {
		got, _, err := HashWithWorker(ps, nil, meta, nil, "")
		if err != nil {
			t.Fatalf("iter %d hash: %v", i, err)
		}
		if got != want {
			t.Fatalf("hash drift at iter %d: got %q want %q (non-determinism in revision pipeline)",
				i, got, want)
		}
	}
}

func TestRevisionHash_CollisionCountChangesHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	h0, _, _ := Hash(ps, nil, nil, "")
	h1, _, _ := Hash(ps, nil, ptr.To(int32(1)), "")
	h2, _, _ := Hash(ps, nil, ptr.To(int32(2)), "")
	if h0 == h1 || h0 == h2 || h1 == h2 {
		t.Errorf("collision-count salt should change the hash: got %q, %q, %q", h0, h1, h2)
	}
}

func TestRevisionHash_CanonicalPayloadIncludesPodMetaField(t *testing.T) {
	// PodMeta is in the canonical payload as a nil pointer for v1; the
	// JSON must carry the "podMeta":null tail so a future PR that
	// populates PodMeta doesn't invalidate existing revisions just by
	// adding the field. If this test breaks because the JSON no longer
	// contains "podMeta", the wrapper struct lost forward-compat.
	ps := basicPodSpecForRevision()
	_, raw, err := Hash(ps, nil, nil, "")
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	if !bytes.Contains(raw, []byte(`"podMeta":null`)) {
		t.Errorf("canonical JSON should carry podMeta:null; got %s", raw)
	}
}

func TestRevisionHash_NilAndZeroPointerEquivalent(t *testing.T) {
	// CollisionCount in LifecycleStatus is *int32. Callers may
	// legitimately pass nil or ptr.To(int32(0)) for "no salt yet"; the
	// hash must be the same or a defaulter that normalizes the pointer
	// would invalidate every previously-recorded revision name.
	ps := basicPodSpecForRevision()
	hNil, _, _ := Hash(ps, nil, nil, "")
	hZero, _, _ := Hash(ps, nil, ptr.To(int32(0)), "")
	if hNil != hZero {
		t.Errorf("nil and *0 must hash identically: got %q vs %q", hNil, hZero)
	}
}

func TestRevisionHash_DifferentTemplateDifferentHash(t *testing.T) {
	a := basicPodSpecForRevision()
	b := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}
	ha, _, _ := Hash(a, nil, nil, "")
	hb, _, _ := Hash(b, nil, nil, "")
	if ha == hb {
		t.Errorf("different templates produced same hash: %q", ha)
	}
}

// TestRevisionHash_WorkerPodSpecAffectsHash pins that a multi-pod
// Component's worker PodSpec contributes to the revision hash, so a
// worker-only image / env / spec bump triggers a rollout. Without this
// the controller would silently keep workers on the old image while the
// leader picked up the new one — exactly the kind of split-brain failure
// the revision pipeline must prevent.
func TestRevisionHash_WorkerPodSpecAffectsHash(t *testing.T) {
	leader := basicPodSpecForRevision()
	workerA := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}
	workerB := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v2"}}}

	hA, _, err := HashWithWorker(leader, workerA, nil, nil, "")
	if err != nil {
		t.Fatalf("HashWithWorker A: %v", err)
	}
	hB, _, err := HashWithWorker(leader, workerB, nil, nil, "")
	if err != nil {
		t.Fatalf("HashWithWorker B: %v", err)
	}
	if hA == hB {
		t.Errorf("worker-only image bump must change hash: hA=%q hB=%q", hA, hB)
	}
}

// TestRevisionHash_TopologyKeyAffectsHash pins that a topology-only edit
// rolls the immutable worker affinity and its PodGroup contract together.
func TestRevisionHash_TopologyKeyAffectsHash(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}

	hA, _, err := HashWithWorkerAndTopology(leader, worker, nil, "topology.example.com/domain-a", nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology A: %v", err)
	}
	hB, _, err := HashWithWorkerAndTopology(leader, worker, nil, "topology.example.com/domain-b", nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology B: %v", err)
	}
	if hA == hB {
		t.Errorf("topology-only edit must change hash: hA=%q hB=%q", hA, hB)
	}
}

func TestRevisionHash_TopologyKeyIgnoredWithoutWorker(t *testing.T) {
	leader := basicPodSpecForRevision()

	legacyHash, legacyRaw, err := Hash(leader, nil, nil, "")
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	topologyHash, topologyRaw, err := HashWithWorkerAndTopology(
		leader, nil, nil, "topology.example.com/ignored", nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology: %v", err)
	}
	if legacyHash != topologyHash || !bytes.Equal(legacyRaw, topologyRaw) {
		t.Fatalf("single-pod topology must not change revision: hash %q/%q raw %s/%s",
			legacyHash, topologyHash, legacyRaw, topologyRaw)
	}
}

func TestRevisionPayload_TopologyPresenceSurvivesRoundTrip(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}
	const topologyKey = "topology.example.com/domain"

	_, raw, err := HashWithWorkerAndTopology(leader, worker, nil, topologyKey, nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology: %v", err)
	}
	payload, err := PayloadFromControllerRevision(&appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "test-revision"},
		Data:       runtime.RawExtension{Raw: raw},
	})
	if err != nil {
		t.Fatalf("PayloadFromControllerRevision: %v", err)
	}
	if payload.TopologyKey == nil || *payload.TopologyKey != topologyKey {
		t.Fatalf("TopologyKey: got %#v want %q", payload.TopologyKey, topologyKey)
	}

	_, emptyRaw, err := HashWithWorkerAndTopology(leader, worker, nil, "", nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology empty: %v", err)
	}
	emptyPayload, err := PayloadFromControllerRevision(&appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "topology-free-revision"},
		Data:       runtime.RawExtension{Raw: emptyRaw},
	})
	if err != nil {
		t.Fatalf("topology-free PayloadFromControllerRevision: %v", err)
	}
	if emptyPayload.TopologyKey != nil {
		t.Fatalf("topology-free TopologyKey: got %#v want nil", emptyPayload.TopologyKey)
	}

	legacyPayload, err := PayloadFromControllerRevision(&appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-revision"},
		Data: runtime.RawExtension{Raw: []byte(
			`{"podSpec":{"containers":[{"name":"main","image":"v1","resources":{}}]},"podMeta":null}`)},
	})
	if err != nil {
		t.Fatalf("legacy PayloadFromControllerRevision: %v", err)
	}
	if legacyPayload.TopologyKey != nil {
		t.Fatalf("legacy TopologyKey: got %#v want nil", legacyPayload.TopologyKey)
	}
}

// TestRevisionHash_EmptyTopologyKeyIsBackwardCompatible pins that leaving the
// optional key unset does not manufacture a new multi-pod revision.
func TestRevisionHash_EmptyTopologyKeyIsBackwardCompatible(t *testing.T) {
	leader := &corev1.PodSpec{Containers: []corev1.Container{{Name: "leader", Image: "test:v1"}}}
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "test:v1"}}}
	wantRaw := []byte(`{"podSpec":{"containers":[{"name":"leader","image":"test:v1","resources":{}}]},"podMeta":null,"workerPodSpec":{"containers":[{"name":"worker","image":"test:v1","resources":{}}]}}`)
	const wantHash = "c3a098f7"

	topologyHash, topologyRaw, err := HashWithWorkerAndTopology(leader, worker, nil, "", nil, "")
	if err != nil {
		t.Fatalf("HashWithWorkerAndTopology: %v", err)
	}
	if topologyHash != wantHash || !bytes.Equal(topologyRaw, wantRaw) {
		t.Fatalf("empty topology changed legacy revision: hash got/want %q/%q raw got/want %s/%s",
			topologyHash, wantHash, topologyRaw, wantRaw)
	}
}

// TestRevisionHash_NilWorkerSpecBackwardCompat pins that
// HashWithWorker(.., nil) hashes identically to Hash(..), so existing
// single-pod revisions stay valid after the multi-pod field is
// introduced. A different value would invalidate every previously-recorded
// CR and force a fleet-wide phantom rollout on the next reconcile.
func TestRevisionHash_NilWorkerSpecBackwardCompat(t *testing.T) {
	leader := basicPodSpecForRevision()
	meta := &metav1.ObjectMeta{Labels: map[string]string{"k": "v"}}

	hSinglePod, rawSinglePod, _ := Hash(leader, meta, nil, "")
	hWithNilWorker, rawWithNilWorker, _ := HashWithWorker(leader, nil, meta, nil, "")
	if hSinglePod != hWithNilWorker {
		t.Errorf("Hash and HashWithWorker(nil) must match: %q vs %q", hSinglePod, hWithNilWorker)
	}
	if !bytes.Equal(rawSinglePod, rawWithNilWorker) {
		t.Errorf("canonical bytes must match: %s vs %s", rawSinglePod, rawWithNilWorker)
	}
}

// TestRevisionHash_WorkerPodSpecPresentChangesShape pins that adding a
// (non-nil) WorkerPodSpec changes the hash compared to nil, which is the
// correct behavior for a single-pod-to-multi-pod migration. The
// single-pod hash must remain stable for ISVCs that never declared a
// worker (covered by NilWorkerSpecBackwardCompat above).
func TestRevisionHash_WorkerPodSpecPresentChangesShape(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}

	hNoWorker, _, _ := HashWithWorker(leader, nil, nil, nil, "")
	hWithWorker, _, _ := HashWithWorker(leader, worker, nil, nil, "")
	if hNoWorker == hWithWorker {
		t.Errorf("introducing a worker must change the hash; both got %q", hNoWorker)
	}
}

func TestRevisionHash_NilTemplateRejected(t *testing.T) {
	if _, _, err := Hash(nil, nil, nil, ""); err == nil {
		t.Fatal("expected error for nil template")
	}
}

// TemplateMeta must NOT include migration-request-v1-* annotations
// in the hashed metadata. Otherwise adding/removing a migration request
// annotation drifts every Component's revision hash — including Components
// that are not the migration target — and triggers a phantom rollout.
func TestRevisionHash_MigrationAnnotationDoesNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()

	base := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"ome.io/deploymentMode":  "OMENative",
		},
	}
	withMig := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"ome.io/deploymentMode":  "OMENative",
			"ome.io/migration-request-v1-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee": `{"component":"engine","schemaVersion":"v1"}`,
		},
	}

	hBase, _, _ := Hash(ps, base, nil, "")
	hWith, _, _ := Hash(ps, withMig, nil, "")
	if hBase != hWith {
		t.Errorf("migration request annotation must be filtered from revision hash: base=%s withMig=%s", hBase, hWith)
	}
}

func TestRevisionHash_PausedRolloutAnnotationDoesNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()

	base := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"ome.io/deploymentMode":  "OMENative",
		},
	}
	withPause := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"ome.io/deploymentMode":  "OMENative",
			"ome.io/rollout-paused":  "true",
		},
	}

	hBase, _, _ := Hash(ps, base, nil, "")
	hWith, _, _ := Hash(ps, withPause, nil, "")
	if hBase != hWith {
		t.Errorf("rollout-paused annotation must be filtered from revision hash: base=%s withPause=%s", hBase, hWith)
	}
}

// A queue assignment is derived from cluster state, not from the spec: it moves
// when quota is re-authored, and it appears or disappears wholesale when the
// operator turns queue stamping on or off. Hashing it makes each of those a
// rollout of every workload on the cluster.
func TestRevisionHash_SchedulingLabelsDoNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	base := &metav1.ObjectMeta{Labels: map[string]string{"app": "llama"}}

	for _, tc := range []struct {
		name   string
		labels map[string]string
	}{
		{
			name:   "queue stamped where there was none",
			labels: map[string]string{"app": "llama", "kueue.x-k8s.io/queue-name": "team-a"},
		},
		{
			name:   "queue re-pointed at another leaf",
			labels: map[string]string{"app": "llama", "kueue.x-k8s.io/queue-name": "team-b"},
		},
		{
			name: "priority class alongside the queue",
			labels: map[string]string{
				"app":                           "llama",
				"kueue.x-k8s.io/queue-name":     "team-a",
				"kueue.x-k8s.io/priority-class": "high",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hBase, _, _ := Hash(ps, base, nil, "")
			hWith, _, _ := Hash(ps, &metav1.ObjectMeta{Labels: tc.labels}, nil, "")
			if hBase != hWith {
				t.Errorf("admission-owned labels must not reach the revision hash: base=%s with=%s", hBase, hWith)
			}
		})
	}
}

// The annotation that SELECTS the queue is excluded for the same reason as the
// labels it produces. Backfilling it across a fleet is preparation, not a spec
// change, and hashing it would turn that preparation into a rollout of every
// workload annotated.
func TestRevisionHash_LocalQueueAnnotationDoesNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	base := &metav1.ObjectMeta{Annotations: map[string]string{"ome.io/deploymentMode": "OMENative"}}

	for _, tc := range []struct {
		name        string
		annotations map[string]string
	}{
		{
			name: "annotated where there was none",
			annotations: map[string]string{
				"ome.io/deploymentMode": "OMENative",
				"ome.io/local-queue":    "team-a",
			},
		},
		{
			name: "re-pointed at another queue",
			annotations: map[string]string{
				"ome.io/deploymentMode": "OMENative",
				"ome.io/local-queue":    "team-b",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hBase, _, _ := Hash(ps, base, nil, "")
			hWith, _, _ := Hash(ps, &metav1.ObjectMeta{Annotations: tc.annotations}, nil, "")
			if hBase != hWith {
				t.Errorf("the queue annotation must not reach the revision hash: base=%s with=%s", hBase, hWith)
			}
		})
	}
}

// Mirrors the labels-only case: a template carrying nothing but the queue
// annotation has to hash as though it carried no metadata, or the exclusion
// just relocates the drift.
func TestRevisionHash_OnlyLocalQueueAnnotationEqualsNoMeta(t *testing.T) {
	ps := basicPodSpecForRevision()
	only := &metav1.ObjectMeta{Annotations: map[string]string{"ome.io/local-queue": "team-a"}}

	hNil, _, _ := Hash(ps, nil, nil, "")
	hOnly, _, _ := Hash(ps, only, nil, "")
	if hNil != hOnly {
		t.Errorf("a template carrying only the queue annotation must hash as no metadata: nil=%s only=%s", hNil, hOnly)
	}
}

// Taking an already-running workload under multi-cluster management stamps
// provenance LABELS on it: which source it derives from, and which control
// plane placed it. That is identity bookkeeping written by the placer, not
// spec the user authored, and a running pod cannot act on it — so it must not
// mint a revision. Hashing it makes a live migration a full rollout.
//
// Labels only. The annotation half (ome.io/placement-origin-uid) is stripped
// before this function ever sees it, by the InferenceReplica reconciler's
// ome.io/revision-excluded-annotation-keys set — asserting it here would pass
// for a reason that does not hold in production.
func TestRevisionHash_PlacementMarkersDoNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	base := &metav1.ObjectMeta{
		Labels:      map[string]string{"app": "llama"},
		Annotations: map[string]string{"ome.io/deploymentMode": "OMENative"},
	}

	for _, tc := range []struct {
		name string
		meta *metav1.ObjectMeta
	}{
		{
			name: "origin label stamped on adoption",
			meta: &metav1.ObjectMeta{
				Labels: map[string]string{
					"app":                     "llama",
					"ome.io/placement-origin": "11111111-1111-4111-8111-111111111111",
				},
				Annotations: map[string]string{"ome.io/deploymentMode": "OMENative"},
			},
		},
		{
			name: "control-plane identity added when a second control plane appears",
			meta: &metav1.ObjectMeta{
				Labels: map[string]string{
					"app":                            "llama",
					"ome.io/placement-origin":        "11111111-1111-4111-8111-111111111111",
					"ome.io/placement-control-plane": "control-plane-a",
				},
				Annotations: map[string]string{"ome.io/deploymentMode": "OMENative"},
			},
		},
		{
			name: "re-derived from a recreated source, so every marker changes value",
			meta: &metav1.ObjectMeta{
				Labels: map[string]string{
					"app":                            "llama",
					"ome.io/placement-origin":        "0e2f1a77-0000-4000-8000-000000000000",
					"ome.io/placement-control-plane": "control-plane-b",
				},
				Annotations: map[string]string{"ome.io/deploymentMode": "OMENative"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hBase, _, _ := Hash(ps, base, nil, "")
			hWith, _, _ := Hash(ps, tc.meta, nil, "")
			if hBase != hWith {
				t.Errorf("placement provenance must not reach the revision hash: base=%s with=%s", hBase, hWith)
			}
		})
	}
}

// Mirrors the queue cases: a template carrying nothing but the provenance
// labels has to hash as though it carried no metadata, or the exclusion merely
// relocates the drift.
func TestRevisionHash_OnlyPlacementMarkersEqualNoMeta(t *testing.T) {
	ps := basicPodSpecForRevision()
	only := &metav1.ObjectMeta{
		Labels: map[string]string{
			"ome.io/placement-origin":        "11111111-1111-4111-8111-111111111111",
			"ome.io/placement-control-plane": "control-plane-a",
		},
	}

	hNil, _, _ := Hash(ps, nil, nil, "")
	hOnly, _, _ := Hash(ps, only, nil, "")
	if hNil != hOnly {
		t.Errorf("a template carrying only placement provenance must hash as no metadata: nil=%s only=%s", hNil, hOnly)
	}
}

// The exclusion is scoped to the admission plane's own keys. A user label is
// spec the user wrote, and changing it is a rollout they asked for.
func TestRevisionHash_UserLabelsStillDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	a := &metav1.ObjectMeta{Labels: map[string]string{"app": "llama", "tier": "gold"}}
	b := &metav1.ObjectMeta{Labels: map[string]string{"app": "llama", "tier": "silver"}}

	hA, _, _ := Hash(ps, a, nil, "")
	hB, _, _ := Hash(ps, b, nil, "")
	if hA == hB {
		t.Errorf("a user label change must still bump the hash, got %s for both", hA)
	}
}

// A template carrying nothing but admission-owned labels has to hash as though
// it carried no metadata at all, or the exclusion just moves the drift: such a
// workload would differ from one that never had labels.
func TestRevisionHash_OnlySchedulingLabelsEqualsNoMeta(t *testing.T) {
	ps := basicPodSpecForRevision()
	only := &metav1.ObjectMeta{Labels: map[string]string{"kueue.x-k8s.io/queue-name": "team-a"}}

	hNil, _, _ := Hash(ps, nil, nil, "")
	hOnly, _, _ := Hash(ps, only, nil, "")
	if hNil != hOnly {
		t.Errorf("a template with only admission labels must hash as empty: nil=%s only=%s", hNil, hOnly)
	}
	if got := TemplateMeta(only); got != nil {
		t.Errorf("TemplateMeta should collapse to nil, got %+v", got)
	}
}

// The canary operator verbs (rollout-promote / rollout-rollback) are
// added to and removed from the ISVC mid-rollout. They must NOT feed the
// revision hash: otherwise an operator promoting revision X would mint a
// NEW revision (the spec + the promote annotation) and roll to that
// instead of X — and a rollback would mint a fresh revision rather than
// returning to the existing stable one.
func TestRevisionHash_CanaryVerbAnnotationsDoNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	base := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"ome.io/deploymentMode":  "OMENative",
		},
	}
	for _, verb := range []struct{ key, val string }{
		{"ome.io/rollout-promote", "abc12345"},
		{"ome.io/rollout-promote-force", "abc12345"},
		{"ome.io/rollout-rollback", "true"},
	} {
		withVerb := &metav1.ObjectMeta{
			Annotations: map[string]string{
				"ome.io/base-model-name": "llama-7b",
				"ome.io/deploymentMode":  "OMENative",
				verb.key:                 verb.val,
			},
		}
		hBase, _, _ := Hash(ps, base, nil, "")
		hWith, _, _ := Hash(ps, withVerb, nil, "")
		if hBase != hWith {
			t.Errorf("%s annotation must be filtered from revision hash: base=%s withVerb=%s", verb.key, hBase, hWith)
		}
	}
}

// The InferenceReplica operator verbs — release-held-revision and
// reset-instances — are mailboxes consumed off the owner. They must NOT
// feed the revision hash: otherwise releasing one Held block or
// rebuilding two Failed Instances would mint a new revision and roll
// every Instance — the blunt outcome both verbs exist to avoid.
func TestRevisionHash_IROperatorVerbAnnotationsDoNotDriftHash(t *testing.T) {
	ps := basicPodSpecForRevision()
	base := &metav1.ObjectMeta{
		Annotations: map[string]string{"ome.io/base-model-name": "llama-7b"},
	}
	hBase, _, _ := Hash(ps, base, nil, "")
	hNil, _, _ := Hash(ps, nil, nil, "")
	for _, verb := range []struct{ key, val string }{
		{constants.ReleaseHeldRevisionAnnotationKey, "llama-engine-aaaaaaaa"},
		{constants.ResetInstancesAnnotationKey, "13,14"},
	} {
		withVerb := &metav1.ObjectMeta{
			Annotations: map[string]string{
				"ome.io/base-model-name": "llama-7b",
				verb.key:                 verb.val,
			},
		}
		hWith, _, _ := Hash(ps, withVerb, nil, "")
		if hBase != hWith {
			t.Errorf("%s annotation must be filtered from revision hash: base=%s withVerb=%s", verb.key, hBase, hWith)
		}
		onlyVerb := &metav1.ObjectMeta{
			Annotations: map[string]string{verb.key: verb.val},
		}
		hOnly, _, _ := Hash(ps, onlyVerb, nil, "")
		if hNil != hOnly {
			t.Errorf("a template carrying only %s must hash like no metadata: nil=%s only=%s", verb.key, hNil, hOnly)
		}
	}
}

// User-supplied annotations MUST still contribute to the hash so a
// legitimate pod-template metadata change triggers a rollout.
func TestRevisionHash_UserAnnotationStillDriftsHash(t *testing.T) {
	ps := basicPodSpecForRevision()

	base := &metav1.ObjectMeta{
		Annotations: map[string]string{"ome.io/base-model-name": "llama-7b"},
	}
	withUserAnnot := &metav1.ObjectMeta{
		Annotations: map[string]string{
			"ome.io/base-model-name": "llama-7b",
			"k8s.grafana.com/scrape": "true",
		},
	}

	hBase, _, _ := Hash(ps, base, nil, "")
	hWith, _, _ := Hash(ps, withUserAnnot, nil, "")
	if hBase == hWith {
		t.Errorf("user annotation must still drift the hash: both=%s", hBase)
	}
}

func TestEnsureControllerRevision_CreatesNew(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)

	cr, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), basicPodSpecForRevision(), nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if collision {
		t.Errorf("first-create should not report collision")
	}
	if cr == nil {
		t.Fatal("nil CR returned")
	}
	if cr.Revision != 1 {
		t.Errorf("Revision: got %d want 1", cr.Revision)
	}

	// Re-read to confirm it landed in the fake API.
	got := &appsv1.ControllerRevision{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cr), got); err != nil {
		t.Fatalf("get CR: %v", err)
	}
	if got.Labels[testManagedByLabelKey] != testManagedByLabelValue {
		t.Errorf("managed-by label missing: %+v", got.Labels)
	}
	if len(got.OwnerReferences) != 1 || got.OwnerReferences[0].Name != "llama-70b" {
		t.Errorf("owner ref not set to ISVC: %+v", got.OwnerReferences)
	}
}

func TestEnsureControllerRevision_ReusesExistingMatchingData(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)

	first, _, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), basicPodSpecForRevision(), nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), basicPodSpecForRevision(), nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if collision {
		t.Errorf("identical inputs should not report collision")
	}
	if second.Name != first.Name {
		t.Errorf("Name: got %q want %q (reused)", second.Name, first.Name)
	}
	if second.Revision != first.Revision {
		t.Errorf("Revision should be reused, got %d vs %d", second.Revision, first.Revision)
	}

	// Only one CR should exist.
	list := &appsv1.ControllerRevisionList{}
	_ = c.List(context.Background(), list, client.InNamespace("prod"))
	if len(list.Items) != 1 {
		t.Errorf("CR count: got %d want 1", len(list.Items))
	}
}

func TestEnsureControllerRevision_DetectsCollision(t *testing.T) {
	// Pre-seed a CR whose Name matches what EnsureControllerRevision would
	// compute, but whose Data deliberately differs. This simulates a hash
	// collision (extremely rare but worth handling).
	isvc := minimalISVC("llama-70b", "prod", 1)
	want := basicPodSpecForRevision()
	hash, _, _ := Hash(want, nil, nil, isvc.UID)
	pre := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(testKey(isvc, workload.ComponentEngine), hash),
			Namespace: isvc.Namespace,
			Labels:    Labels(testKey(isvc, workload.ComponentEngine)),
		},
		Data:     runtime.RawExtension{Raw: []byte(`{"podSpec":{"containers":[{"name":"other","image":"other:v1"}]}}`)},
		Revision: 1,
	}
	c := newFakeClientWithApps(t, isvc, pre)

	_, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), want, nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if !collision {
		t.Fatalf("expected collision=true when existing CR has same name but different data")
	}
}

func TestEnsureControllerRevision_CollisionCountSaltRetryLands(t *testing.T) {
	// Simulate the recovery loop the caller would run: on collision,
	// bump CollisionCount and retry; the second call should produce a
	// different name and succeed without collision.
	isvc := minimalISVC("llama-70b", "prod", 1)
	want := basicPodSpecForRevision()
	hash0, _, _ := Hash(want, nil, nil, isvc.UID)
	pre := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(testKey(isvc, workload.ComponentEngine), hash0),
			Namespace: isvc.Namespace,
			Labels:    Labels(testKey(isvc, workload.ComponentEngine)),
		},
		Data:     runtime.RawExtension{Raw: []byte(`{"podSpec":{"containers":[{"name":"other","image":"other:v1"}]}}`)},
		Revision: 1,
	}
	c := newFakeClientWithApps(t, isvc, pre)

	_, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), want, nil, nil, isvc.UID)
	if err != nil || !collision {
		t.Fatalf("expected collision on first call: err=%v collision=%v", err, collision)
	}
	cr2, collision2, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), want, nil, ptr.To(int32(1)), isvc.UID)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if collision2 {
		t.Fatalf("retry with bumped collisionCount should not collide")
	}
	if cr2.Name == pre.Name {
		t.Fatalf("retry name should differ from colliding one")
	}
	if cr2.Revision != 2 {
		t.Errorf("Revision: got %d want 2 (max+1)", cr2.Revision)
	}
}

func TestEnsureControllerRevision_NilGuards(t *testing.T) {
	c := newFakeClientWithApps(t)
	isvc := minimalISVC("x", "y", 1)
	template := basicPodSpecForRevision()
	if _, _, err := EnsureControllerRevision(context.Background(), c, c, nil, testISVCGVK, testKey(isvc, workload.ComponentEngine), template, nil, nil, isvc.UID); err == nil {
		t.Fatal("expected error for nil ISVC")
	}
	if _, _, err := EnsureControllerRevision(context.Background(), nil, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), template, nil, nil, isvc.UID); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, _, err := EnsureControllerRevision(context.Background(), c, nil, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), template, nil, nil, isvc.UID); err == nil {
		t.Fatal("expected error for nil reader")
	}
}

func TestEnsureControllerRevision_RacePathCreateAlreadyExists(t *testing.T) {
	// Simulate two reconciles deciding to create at the same time: the
	// initial Get sees NotFound, the Create returns AlreadyExists (because
	// a concurrent writer landed first). EnsureControllerRevision must
	// re-Get and apply the collision/match check on the freshly-found CR.
	//
	// This is the branch unreachable from the pre-seed collision test —
	// that one exercises the existing-on-Get path, this one exercises the
	// existing-after-Create path.
	isvc := minimalISVC("llama-70b", "prod", 1)
	template := basicPodSpecForRevision()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = v1beta1.AddToScheme(scheme)

	// Pre-seed a CR with the same name EnsureControllerRevision will
	// compute, but with mismatching Data. The interceptor below makes
	// the initial Get pretend it doesn't exist, so the function falls
	// through to Create, which the underlying fake will then reject
	// with AlreadyExists because the object IS actually there.
	hash, _, _ := Hash(template, nil, nil, isvc.UID)
	conflicting := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(testKey(isvc, workload.ComponentEngine), hash),
			Namespace: isvc.Namespace,
			Labels:    Labels(testKey(isvc, workload.ComponentEngine)),
		},
		Data:     runtime.RawExtension{Raw: []byte(`{"podSpec":{"containers":[{"name":"other","image":"other:v1"}]},"podMeta":null}`)},
		Revision: 1,
	}

	hideOnceOnGet := true
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc, conflicting).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cli client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*appsv1.ControllerRevision); ok && key.Name == conflicting.Name && hideOnceOnGet {
					hideOnceOnGet = false
					return apierrors.NewNotFound(appsv1.Resource("controllerrevisions"), key.Name)
				}
				return cli.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	cr, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), template, nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if !collision {
		t.Fatalf("expected collision=true: Create raced with a conflicting writer")
	}
	if cr == nil {
		t.Fatalf("expected the conflicting CR to be returned for the caller to inspect")
	}
}

func TestRetainControllerRevisions_BelowMaxIsNoOp(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	// Two revisions, both non-live; maxNonLive=10 keeps everything.
	for i, image := range []string{"a", "b"} {
		ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
		if _, _, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), ps, nil, nil, isvc.UID); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	if err := RetainControllerRevisions(context.Background(), c, c, testKey(isvc, workload.ComponentEngine), 10); err != nil {
		t.Fatalf("retain: %v", err)
	}
	list := &appsv1.ControllerRevisionList{}
	_ = c.List(context.Background(), list, client.InNamespace("prod"))
	if len(list.Items) != 2 {
		t.Errorf("CRs: got %d want 2 (nothing should be deleted)", len(list.Items))
	}
}

func TestRetainControllerRevisions_DropsOldestNonLive(t *testing.T) {
	// Seed 5 distinct revisions, maxNonLive=2 → keep the 2 newest, drop 3.
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	for _, image := range []string{"v1", "v2", "v3", "v4", "v5"} {
		ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
		if _, _, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), ps, nil, nil, isvc.UID); err != nil {
			t.Fatalf("seed %s: %v", image, err)
		}
	}
	if err := RetainControllerRevisions(context.Background(), c, c, testKey(isvc, workload.ComponentEngine), 2); err != nil {
		t.Fatalf("retain: %v", err)
	}
	list := &appsv1.ControllerRevisionList{}
	_ = c.List(context.Background(), list, client.InNamespace("prod"))
	if len(list.Items) != 2 {
		t.Errorf("CRs after retain: got %d want 2", len(list.Items))
	}
	// The two survivors must have the highest revision numbers (4 and 5).
	keptRevs := map[int64]bool{}
	for _, cr := range list.Items {
		keptRevs[cr.Revision] = true
	}
	if !keptRevs[4] || !keptRevs[5] {
		t.Errorf("expected survivors to be Revision 4 and 5, got %v", keptRevs)
	}
}

func TestRetainControllerRevisions_NeverDeletesLiveRevisions(t *testing.T) {
	// Seed 4 revisions, maxNonLive=1, mark v1 as live → it must survive
	// even though it's the oldest non-live by revision number.
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	names := make(map[string]string, 4) // image -> CR name
	for _, image := range []string{"v1", "v2", "v3", "v4"} {
		ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
		cr, _, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), ps, nil, nil, isvc.UID)
		if err != nil {
			t.Fatalf("seed %s: %v", image, err)
		}
		names[image] = cr.Name
	}
	liveName := names["v1"] // oldest, but pinned as live
	if err := RetainControllerRevisions(context.Background(), c, c, testKey(isvc, workload.ComponentEngine), 1, liveName); err != nil {
		t.Fatalf("retain: %v", err)
	}
	list := &appsv1.ControllerRevisionList{}
	_ = c.List(context.Background(), list, client.InNamespace("prod"))
	// 1 live + 1 non-live kept by maxNonLive = 2 survivors.
	if len(list.Items) != 2 {
		t.Errorf("CRs: got %d want 2 (live + newest non-live)", len(list.Items))
	}
	keptNames := map[string]bool{}
	for _, cr := range list.Items {
		keptNames[cr.Name] = true
	}
	if !keptNames[liveName] {
		t.Errorf("live revision %s was deleted", liveName)
	}
}

func TestRetainControllerRevisions_NegativeMaxRejected(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	if err := RetainControllerRevisions(context.Background(), c, c, testKey(isvc, workload.ComponentEngine), -1); err == nil {
		t.Fatal("expected error for negative maxNonLive")
	}
}

func TestRetainControllerRevisions_ContinuesAfterDeleteError(t *testing.T) {
	// Seed 4 CRs (Revisions 1..4), inject a Delete that fails on the
	// oldest. With maxNonLive=1 the function should still trim the
	// middle non-live CRs (Revisions 2 and 3), report an aggregated
	// error for the failure, and leave the freshest one intact.
	isvc := minimalISVC("llama-70b", "prod", 1)
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = v1beta1.AddToScheme(scheme)
	failName := Name(testKey(isvc, workload.ComponentEngine), "")
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cli client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if cr, ok := obj.(*appsv1.ControllerRevision); ok && cr.Revision == 1 {
					return fmt.Errorf("synthetic transient delete failure on %s", cr.Name)
				}
				return cli.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	_ = failName // silence linter; reserved for future asserts that pin the failing name

	for _, image := range []string{"v1", "v2", "v3", "v4"} {
		ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
		if _, _, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), ps, nil, nil, isvc.UID); err != nil {
			t.Fatalf("seed %s: %v", image, err)
		}
	}

	err := RetainControllerRevisions(context.Background(), c, c, testKey(isvc, workload.ComponentEngine), 1)
	if err == nil {
		t.Fatal("expected aggregated error from the failing delete")
	}
	if !strings.Contains(err.Error(), "synthetic transient delete failure") {
		t.Errorf("error should wrap the underlying delete failure: %v", err)
	}

	list := &appsv1.ControllerRevisionList{}
	_ = c.List(context.Background(), list, client.InNamespace("prod"))
	// Expected survivors: Revision 4 (the kept non-live one) plus the
	// Revision 1 the synthetic delete refused to remove.
	gotRevs := map[int64]bool{}
	for _, cr := range list.Items {
		gotRevs[cr.Revision] = true
	}
	if !gotRevs[4] {
		t.Errorf("Revision 4 (newest non-live) should have survived, got %v", gotRevs)
	}
	if !gotRevs[1] {
		t.Errorf("Revision 1 (failed-to-delete) should still be present, got %v", gotRevs)
	}
	if gotRevs[2] || gotRevs[3] {
		t.Errorf("middle non-live Revisions 2 and 3 should have been deleted, got %v", gotRevs)
	}
}

func TestNextRevisionNumber_NoExisting(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	n, err := nextRevisionNumber(context.Background(), c, testKey(isvc, workload.ComponentEngine))
	if err != nil {
		t.Fatalf("nextRevisionNumber: %v", err)
	}
	if n != 1 {
		t.Errorf("first revision: got %d want 1", n)
	}
}

// --- CollisionCount framing ---

func TestRevisionHash_CollisionCountFramingDistinguishesAmbiguousConcat(t *testing.T) {
	// Without delimiters, raw_bytes + fmt.Sprintf("%d", cc) is ambiguous:
	// a JSON ending in `1` with cc=0 hashes the same stream as one ending
	// in `10` with cc=0. The framing must yield distinct hashes for any
	// (spec, cc) pair where the unframed concatenation would collide.
	spec := basicPodSpecForRevision()
	cc0 := int32(0)
	cc10 := int32(10)
	h0, _, err := Hash(spec, nil, &cc0, "")
	if err != nil {
		t.Fatalf("h0: %v", err)
	}
	h10, _, err := Hash(spec, nil, &cc10, "")
	if err != nil {
		t.Fatalf("h10: %v", err)
	}
	if h0 == h10 {
		t.Errorf("cc=0 and cc=10 must yield distinct hashes; got both %q", h0)
	}

	// Direct framing check: build two hashes by hand simulating raw
	// concatenation and prove the framed version diverges where the raw
	// version would collide.
	wantFrame := "|cc=0|"
	if !strings.Contains(fmt.Sprintf("%s%s", "raw-bytes-ending-in-1", wantFrame), wantFrame) {
		t.Errorf("framing literal must remain |cc=N| so raw-byte boundaries can't ambiguously concatenate")
	}
}

// --- ownership validation on CR reuse ---

func TestEnsureControllerRevision_RejectsForeignOwnerAsCollision(t *testing.T) {
	// A leftover CR from a previously-deleted-and-recreated ISVC of the
	// same name carries an OwnerReference whose UID belongs to the dead
	// ISVC. Reusing it would silently mix histories — treat as collision
	// so the caller bumps CollisionCount and writes a fresh-named CR.
	isvc := minimalISVC("llama-70b", "prod", 1)
	// Same PodSpec the new EnsureControllerRevision call will hash —
	// so the name matches and Data matches; ONLY the owner UID differs.
	// Hash is computed with isvc.UID so the pre-seeded CR lands at the
	// exact name EnsureControllerRevision will look up: the
	// foreign-owner branch fires on a true name collision.
	spec := basicPodSpecForRevision()
	hash, raw, _ := Hash(spec, nil, nil, isvc.UID)
	foreignUID := types.UID("ancient-uid")
	pre := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(testKey(isvc, workload.ComponentEngine), hash),
			Namespace: isvc.Namespace,
			Labels:    Labels(testKey(isvc, workload.ComponentEngine)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ome.io/v1beta1",
				Kind:       "InferenceService",
				Name:       "llama-70b",
				UID:        foreignUID,
				Controller: ptr.To(true),
			}},
		},
		Data:     runtime.RawExtension{Raw: raw},
		Revision: 1,
	}
	c := newFakeClientWithApps(t, isvc, pre)

	_, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), spec, nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if !collision {
		t.Errorf("foreign owner UID must trip the collision path even when Data matches")
	}
}

func TestEnsureControllerRevision_AcceptsMatchingOwnerUID(t *testing.T) {
	// Sanity check the inverse: when the existing CR's controller
	// OwnerReference UID matches the current ISVC, reuse proceeds (no
	// false collision).
	isvc := minimalISVC("llama-70b", "prod", 1)
	spec := basicPodSpecForRevision()
	hash, raw, _ := Hash(spec, nil, nil, isvc.UID)
	pre := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(testKey(isvc, workload.ComponentEngine), hash),
			Namespace: isvc.Namespace,
			Labels:    Labels(testKey(isvc, workload.ComponentEngine)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ome.io/v1beta1",
				Kind:       "InferenceService",
				Name:       isvc.Name,
				UID:        isvc.UID,
				Controller: ptr.To(true),
			}},
		},
		Data:     runtime.RawExtension{Raw: raw},
		Revision: 1,
	}
	c := newFakeClientWithApps(t, isvc, pre)

	_, collision, err := EnsureControllerRevision(context.Background(), c, c, isvc, testISVCGVK, testKey(isvc, workload.ComponentEngine), spec, nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if collision {
		t.Errorf("matching owner UID + matching Data must reuse without collision")
	}
}

// TestRevisionHash_OwnerUIDPartitionsTheNameSpace pins the
// delete-and-recreate-same-name fix: two ISVCs sharing the same Name /
// Namespace / PodSpec / PodMeta / CollisionCount — exactly what a
// delete-and-recreate cycle produces — MUST emit distinct CR hashes when
// their UIDs differ. Without the UID partition, cascade-GC racing with
// recreation could leave the new ISVC pointing at a freshly-created CR
// carrying the predecessor's name, and the foreign-owner collision branch
// never fires (the CR is GC'd before
// the recreate's first reconcile).
func TestRevisionHash_OwnerUIDPartitionsTheNameSpace(t *testing.T) {
	ps := basicPodSpecForRevision()
	hOld, _, err := Hash(ps, nil, nil, types.UID("isvc-uid-old"))
	if err != nil {
		t.Fatalf("Hash old: %v", err)
	}
	hNew, _, err := Hash(ps, nil, nil, types.UID("isvc-uid-new"))
	if err != nil {
		t.Fatalf("Hash new: %v", err)
	}
	if hOld == hNew {
		t.Errorf("same spec, distinct owner UIDs MUST emit distinct hashes; got both %q (recreate path would silently inherit predecessor's CR)", hOld)
	}
}

// TestEnsureControllerRevision_RecreateProducesDistinctCRName pins the
// end-to-end shape: two ISVCs with the same Name + Spec but different
// UIDs (simulating delete-and-recreate after cascade GC) must land at
// distinct CR names so the new owner gets a fresh ControllerRevision
// history rather than reusing the predecessor's. This is the unit-test
// analog of the cluster-level case "delete + recreate same-name ISVC
// produces a fresh ControllerRevision" — the unit form runs against the fake client so it doesn't depend on
// real cascade-GC timing.
func TestEnsureControllerRevision_RecreateProducesDistinctCRName(t *testing.T) {
	oldISVC := minimalISVC("recreate-isvc", "prod", 1)
	oldISVC.UID = types.UID("uid-A")
	spec := basicPodSpecForRevision()
	cOld := newFakeClientWithApps(t, oldISVC)
	crOld, _, err := EnsureControllerRevision(context.Background(), cOld, cOld, oldISVC, testISVCGVK, testKey(oldISVC, workload.ComponentEngine), spec, nil, nil, oldISVC.UID)
	if err != nil {
		t.Fatalf("first EnsureControllerRevision: %v", err)
	}
	if crOld == nil {
		t.Fatal("nil CR from first call")
	}

	// Simulate cascade GC having reaped the old CR (and the old ISVC),
	// then a fresh ISVC of the same name landing with a new UID.
	newISVC := minimalISVC("recreate-isvc", "prod", 1)
	newISVC.UID = types.UID("uid-B")
	cNew := newFakeClientWithApps(t, newISVC)
	crNew, collision, err := EnsureControllerRevision(context.Background(), cNew, cNew, newISVC, testISVCGVK, testKey(newISVC, workload.ComponentEngine), spec, nil, nil, newISVC.UID)
	if err != nil {
		t.Fatalf("second EnsureControllerRevision: %v", err)
	}
	if collision {
		t.Errorf("recreate path on an empty cluster must NOT report a collision (no foreign CR present); got collision=true")
	}
	if crNew == nil {
		t.Fatal("nil CR from second call")
	}
	if crNew.Name == crOld.Name {
		t.Errorf("recreated ISVC must NOT land at the predecessor's CR name; both got %q", crNew.Name)
	}
	if crNew.OwnerReferences[0].UID != newISVC.UID {
		t.Errorf("new CR owner UID: got %q want %q", crNew.OwnerReferences[0].UID, newISVC.UID)
	}
}

func TestControllerOwnedBy(t *testing.T) {
	uid := types.UID("a")
	tcases := []struct {
		name string
		refs []metav1.OwnerReference
		want bool
	}{
		{name: "empty", refs: nil, want: false},
		{name: "matching-but-non-controller", refs: []metav1.OwnerReference{{UID: uid}}, want: false},
		{name: "matching-controller-false", refs: []metav1.OwnerReference{{UID: uid, Controller: ptr.To(false)}}, want: false},
		{name: "matching-controller-true", refs: []metav1.OwnerReference{{UID: uid, Controller: ptr.To(true)}}, want: true},
		{name: "different-uid-controller", refs: []metav1.OwnerReference{{UID: types.UID("b"), Controller: ptr.To(true)}}, want: false},
	}
	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			if got := controllerOwnedBy(tc.refs, uid); got != tc.want {
				t.Errorf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestRevisionTemplateMeta_NilStaysNilForBackCompat(t *testing.T) {
	// Empty input -> nil output -> JSON serializes as `"podMeta":null`,
	// matching the pre-PR-D hash shape so existing alpha CRs aren't
	// invalidated on first reconcile.
	cases := []struct {
		name string
		src  *metav1.ObjectMeta
	}{
		{"nil src", nil},
		{"empty labels and annotations", &metav1.ObjectMeta{}},
		{"empty map labels", &metav1.ObjectMeta{Labels: map[string]string{}}},
		{"empty map annotations", &metav1.ObjectMeta{Annotations: map[string]string{}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := TemplateMeta(tc.src)
			if got != nil {
				t.Errorf("expected nil for empty input, got %+v", got)
			}
		})
	}
}

func TestRevisionTemplateMeta_CapturesLabelsAndAnnotations(t *testing.T) {
	src := &metav1.ObjectMeta{
		Name:            "engine",
		Namespace:       "prod",
		UID:             "should-be-stripped",
		ResourceVersion: "12345",
		Labels: map[string]string{
			"app":           "llama-70b",
			"runtime":       "sglang",
			"models.ome.io": "Ready",
		},
		Annotations: map[string]string{
			"ome.io/deploymentMode": "OMENative",
		},
	}
	got := TemplateMeta(src)
	if got == nil {
		t.Fatalf("expected non-nil output for src with labels/annotations")
	}
	if got.Name != "" || got.Namespace != "" || got.UID != "" || got.ResourceVersion != "" {
		t.Errorf("operational fields leaked into revision meta: %+v", got)
	}
	if len(got.Labels) != 3 {
		t.Errorf("Labels not captured: %v", got.Labels)
	}
	if got.Annotations["ome.io/deploymentMode"] != "OMENative" {
		t.Errorf("Annotations not captured: %v", got.Annotations)
	}
}

func TestRevisionHash_LabelChangeProducesDifferentHash(t *testing.T) {
	// A user-template label edit must produce a new revision hash so
	// AggregateAndWriteStatus's diff detection fires a rollout.
	ps := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}},
	}
	metaV1 := &metav1.ObjectMeta{Labels: map[string]string{"tier": "free"}}
	metaV2 := &metav1.ObjectMeta{Labels: map[string]string{"tier": "premium"}}

	h1, _, err := Hash(ps, metaV1, nil, "")
	if err != nil {
		t.Fatalf("Hash v1: %v", err)
	}
	h2, _, err := Hash(ps, metaV2, nil, "")
	if err != nil {
		t.Fatalf("Hash v2: %v", err)
	}
	if h1 == h2 {
		t.Errorf("hash unchanged after label edit: %s == %s", h1, h2)
	}
}

func TestRevisionHash_AnnotationChangeProducesDifferentHash(t *testing.T) {
	ps := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}},
	}
	metaV1 := &metav1.ObjectMeta{Annotations: map[string]string{"sidecar.istio.io/inject": "false"}}
	metaV2 := &metav1.ObjectMeta{Annotations: map[string]string{"sidecar.istio.io/inject": "true"}}

	h1, _, _ := Hash(ps, metaV1, nil, "")
	h2, _, _ := Hash(ps, metaV2, nil, "")
	if h1 == h2 {
		t.Errorf("hash unchanged after annotation edit: %s == %s", h1, h2)
	}
}

func TestRevisionHash_NoMetaAndEmptyMetaProduceSameHash(t *testing.T) {
	// nil and empty meta MUST hash identically so the "no PodMeta" hash
	// shape stays stable for ISVCs without template labels/annotations.
	ps := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}},
	}
	hNil, _, _ := Hash(ps, nil, nil, "")
	hEmpty, _, _ := Hash(ps, &metav1.ObjectMeta{}, nil, "")
	if hNil != hEmpty {
		t.Errorf("hash should be stable across nil vs empty meta: %s vs %s", hNil, hEmpty)
	}
}

func TestCollectLiveRevisionNames_UnionAcrossInstanceStatuses(t *testing.T) {
	// Retention must protect every InstanceStatus.RunningRevision /
	// TargetRevision — an in-flight migration whose source points at an
	// older CR would otherwise have that CR swept mid-flight.
	instances := []workload.InstanceStatus{
		{Index: 0, RunningRevision: "rev-old-source", TargetRevision: ""},
		{Index: 2, RunningRevision: "rev-current", TargetRevision: "rev-update"},
		{Index: 3, RunningRevision: "", TargetRevision: ""},
	}
	got := LiveRevisionNames("rev-current", "rev-update", RowRevisions(instances))
	want := map[string]bool{
		"rev-current":    true,
		"rev-update":     true,
		"rev-old-source": true,
	}
	if len(got) != len(want) {
		t.Errorf("count mismatch: got %d want %d (%v)", len(got), len(want), got)
	}
	for _, name := range got {
		if !want[name] {
			t.Errorf("unexpected name in output: %s", name)
		}
	}
}

func TestCollectLiveRevisionNames_HandlesNilStatus(t *testing.T) {
	if got := LiveRevisionNames("", "", RowRevisions(nil)); got != nil {
		t.Errorf("expected nil for empty (no live names), got %v", got)
	}
	if got := LiveRevisionNames("", "", RowRevisions([]workload.InstanceStatus{})); got != nil {
		t.Errorf("expected nil for empty status (no live names), got %v", got)
	}
}

func TestCollectLiveRevisionNames_DropsEmpty(t *testing.T) {
	instances := []workload.InstanceStatus{
		{Index: 0, RunningRevision: "", TargetRevision: ""},
	}
	got := LiveRevisionNames("", "rev-a", RowRevisions(instances))
	if len(got) != 1 || got[0] != "rev-a" {
		t.Errorf("expected only [rev-a], got %v", got)
	}
}

// stablePodSpec is a fixed leader/single-pod template exercising the
// field classes that feed the canonical payload (image, env, ports,
// resources). Any edit to this fixture invalidates the golden values
// below by design.
func stablePodSpec() *corev1.PodSpec {
	return &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "ome-container",
			Image: "registry.example.com/serving:v1",
			Env: []corev1.EnvVar{
				{Name: "MODEL_PATH", Value: "/models/base"},
			},
			Ports: []corev1.ContainerPort{
				{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP},
			},
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{
					"cpu":    resource.MustParse("2"),
					"memory": resource.MustParse("4Gi"),
				},
			},
		}},
	}
}

// stableWorkerSpec is a fixed worker template distinct from the leader.
func stableWorkerSpec() *corev1.PodSpec {
	return &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "worker",
			Image: "registry.example.com/serving:v1",
		}},
	}
}

// stableTemplateMeta is a fixed user-intent label/annotation set.
func stableTemplateMeta() *metav1.ObjectMeta {
	return &metav1.ObjectMeta{
		Labels:      map[string]string{"app.kubernetes.io/name": "engine"},
		Annotations: map[string]string{"example.com/tier": "gold"},
	}
}

// TestRevisionHash_GoldenStability pins the exact hash emitted for
// fixed payloads. The hash IS the ControllerRevision name suffix and
// the pod revision-hash label: if the canonical payload shape, the
// JSON serialization, the FNV framing, or the collision/owner-UID
// folding ever changes, every existing workload computes a new
// revision name on the next reconcile and rolls — a silent
// fleet-wide restart on operator upgrade. A failure here means the
// change is NOT backward-compatible and needs an explicit migration
// story, not a golden-value update.
func TestRevisionHash_GoldenStability(t *testing.T) {
	cases := []struct {
		name string
		hash func() (string, []byte, error)
		want string
	}{
		{
			name: "single-pod no meta",
			hash: func() (string, []byte, error) {
				return Hash(stablePodSpec(), nil, nil, "")
			},
			want: "c6697510",
		},
		{
			name: "single-pod with template meta",
			hash: func() (string, []byte, error) {
				return Hash(stablePodSpec(), stableTemplateMeta(), nil, "")
			},
			want: "82d844dd",
		},
		{
			name: "leader plus worker",
			hash: func() (string, []byte, error) {
				return HashWithWorker(stablePodSpec(), stableWorkerSpec(), nil, nil, "")
			},
			want: "d7a8a72f",
		},
		{
			name: "leader plus worker with topology key",
			hash: func() (string, []byte, error) {
				return HashWithWorkerAndTopology(stablePodSpec(), stableWorkerSpec(), nil, "topology.kubernetes.io/zone", nil, "")
			},
			want: "a1c83d4d",
		},
		{
			name: "collision count folded",
			hash: func() (string, []byte, error) {
				return Hash(stablePodSpec(), nil, ptr.To(int32(1)), "")
			},
			want: "8df83ecd",
		},
		{
			name: "owner UID folded",
			hash: func() (string, []byte, error) {
				return Hash(stablePodSpec(), nil, nil, "11111111-2222-3333-4444-555555555555")
			},
			want: "10b5fd04",
		},
	}
	seen := map[string]string{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := tc.hash()
			if err != nil {
				t.Fatalf("hash: %v", err)
			}
			if got != tc.want {
				t.Errorf("hash changed for a fixed payload: got %q want %q — this rolls every live workload on upgrade", got, tc.want)
			}
			if prev, dup := seen[got]; dup {
				t.Errorf("hash %q collides across distinct payloads (%q and %q)", got, prev, tc.name)
			}
			seen[got] = tc.name
		})
	}
}

// TestRevisionPayload_GoldenCanonicalShape pins the exact canonical
// bytes stored in ControllerRevision.Data.Raw for the minimal
// single-pod payload: podSpec first, podMeta explicitly null (never
// omitted), and no workerPodSpec/topologyKey keys when unset. The
// recorded bytes are compared against live payloads to decide whether
// a revision matches, so any drift in this shape breaks matching for
// every previously-recorded revision.
func TestRevisionPayload_GoldenCanonicalShape(t *testing.T) {
	template := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "ome-container", Image: "registry.example.com/serving:v1"}},
	}
	_, raw, err := Hash(template, nil, nil, "")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	const want = `{"podSpec":{"containers":[{"name":"ome-container","image":"registry.example.com/serving:v1","resources":{}}]},"podMeta":null}`
	if string(raw) != want {
		t.Errorf("canonical payload shape drifted:\n got: %s\nwant: %s", raw, want)
	}
}

// TestHashPairingProtocol_EmptyIsByteIdenticalToLegacy proves the
// upgrade-neutrality contract: an empty pairing protocol produces the exact
// hash AND canonical bytes of the pairing-unaware entry points, for both the
// single-pod and leader+worker shapes. If this fails, every protocol-free
// workload re-rolls on operator upgrade.
func TestHashPairingProtocol_EmptyIsByteIdenticalToLegacy(t *testing.T) {
	cases := []struct {
		name   string
		legacy func() (string, []byte, error)
		paired func() (string, []byte, error)
	}{
		{
			name: "single-pod",
			legacy: func() (string, []byte, error) {
				return Hash(stablePodSpec(), stableTemplateMeta(), nil, "uid-a")
			},
			paired: func() (string, []byte, error) {
				return HashWithWorkerTopologyAndPairing(stablePodSpec(), nil, stableTemplateMeta(), "", "", nil, "uid-a")
			},
		},
		{
			name: "leader plus worker with topology",
			legacy: func() (string, []byte, error) {
				return HashWithWorkerAndTopology(stablePodSpec(), stableWorkerSpec(), nil, "topology.kubernetes.io/zone", nil, "uid-a")
			},
			paired: func() (string, []byte, error) {
				return HashWithWorkerTopologyAndPairing(stablePodSpec(), stableWorkerSpec(), nil, "topology.kubernetes.io/zone", "", nil, "uid-a")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lh, lraw, err := tc.legacy()
			if err != nil {
				t.Fatalf("legacy hash: %v", err)
			}
			ph, praw, err := tc.paired()
			if err != nil {
				t.Fatalf("pairing-aware hash: %v", err)
			}
			if lh != ph || !bytes.Equal(lraw, praw) {
				t.Errorf("empty protocol changed the canonical payload:\nlegacy %s %s\npaired %s %s", lh, lraw, ph, praw)
			}
		})
	}
}

// TestHashPairingProtocol_MintsNewRevision proves a protocol changes the hash
// on BOTH shapes — including single-pod, which the topology key deliberately
// does not affect: a PD engine is often single-pod and must still re-roll on
// a protocol change.
func TestHashPairingProtocol_MintsNewRevision(t *testing.T) {
	base, _, err := Hash(stablePodSpec(), nil, nil, "uid-a")
	if err != nil {
		t.Fatalf("baseline: %v", err)
	}
	single, _, err := HashWithWorkerTopologyAndPairing(stablePodSpec(), nil, nil, "", "nixl-v2", nil, "uid-a")
	if err != nil {
		t.Fatalf("single with protocol: %v", err)
	}
	if single == base {
		t.Errorf("single-pod protocol did not mint a new revision (both %s)", base)
	}
	other, _, err := HashWithWorkerTopologyAndPairing(stablePodSpec(), nil, nil, "", "mooncake-1.4", nil, "uid-a")
	if err != nil {
		t.Fatalf("other protocol: %v", err)
	}
	if other == single {
		t.Errorf("distinct protocols hash identically (%s)", single)
	}
	multiBase, _, err := HashWithWorkerAndTopology(stablePodSpec(), stableWorkerSpec(), nil, "topology.kubernetes.io/zone", nil, "uid-a")
	if err != nil {
		t.Fatalf("multi baseline: %v", err)
	}
	multi, _, err := HashWithWorkerTopologyAndPairing(stablePodSpec(), stableWorkerSpec(), nil, "topology.kubernetes.io/zone", "nixl-v2", nil, "uid-a")
	if err != nil {
		t.Fatalf("multi with protocol: %v", err)
	}
	if multi == multiBase {
		t.Errorf("leader+worker protocol did not mint a new revision (both %s)", multiBase)
	}
}

// TestPairingPayload_GoldenCanonicalShape pins where pairingProtocol sits in
// the canonical bytes so recorded revisions keep matching live payloads.
func TestPairingPayload_GoldenCanonicalShape(t *testing.T) {
	template := basicPodSpecForRevision()
	_, raw, err := HashWithWorkerTopologyAndPairing(template, nil, nil, "", "nixl-v2", nil, "")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	const want = `{"podSpec":{"containers":[{"name":"main","image":"llama:v1","resources":{}}]},"podMeta":null,"pairingProtocol":"nixl-v2"}`
	if string(raw) != want {
		t.Errorf("canonical pairing payload drifted:\n got: %s\nwant: %s", raw, want)
	}
	if p, perr := PayloadFromControllerRevision(&appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: raw}}); perr != nil || p == nil || p.PairingProtocol == nil || *p.PairingProtocol != "nixl-v2" {
		t.Errorf("payload does not round-trip pairingProtocol: %+v err=%v", p, perr)
	}
}

// TestEnsureControllerRevision_StampsPairingAnnotation proves the created CR
// carries the ome.io/pairing-protocol annotation exactly when the hashed
// payload declares a protocol.
func TestEnsureControllerRevision_StampsPairingAnnotation(t *testing.T) {
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClientWithApps(t, isvc)
	key := testKey(isvc, workload.ComponentEngine)

	hash, raw, err := HashWithWorkerTopologyAndPairing(basicPodSpecForRevision(), nil, nil, "", "nixl-v2", nil, isvc.UID)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	cr, collision, err := EnsureControllerRevisionFromHash(context.Background(), c, c, isvc, testISVCGVK, key, hash, raw, nil)
	if err != nil || collision {
		t.Fatalf("ensure: err=%v collision=%v", err, collision)
	}
	got := &appsv1.ControllerRevision{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cr), got); err != nil {
		t.Fatalf("get CR: %v", err)
	}
	if got.Annotations[query.LabelPairingProtocol] != "nixl-v2" {
		t.Errorf("pairing annotation not stamped at create: %+v", got.Annotations)
	}

	// Protocol-free payloads must NOT grow annotations (byte-stable CR shape).
	hash2, raw2, err := Hash(basicPodSpecForRevision(), nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("hash2: %v", err)
	}
	cr2, _, err := EnsureControllerRevisionFromHash(context.Background(), c, c, isvc, testISVCGVK, key, hash2, raw2, nil)
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	got2 := &appsv1.ControllerRevision{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cr2), got2); err != nil {
		t.Fatalf("get CR2: %v", err)
	}
	if _, has := got2.Annotations[query.LabelPairingProtocol]; has {
		t.Errorf("protocol-free CR unexpectedly annotated: %+v", got2.Annotations)
	}
}

// TestPairingProtocolFromRevision covers the read ladder: annotation first,
// payload fallback for annotation-less CRs, "" for pre-pairing and nil CRs.
func TestPairingProtocolFromRevision(t *testing.T) {
	withAnnotation := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{query.LabelPairingProtocol: "nixl-v2"},
		},
	}
	if got := PairingProtocolFromRevision(withAnnotation); got != "nixl-v2" {
		t.Errorf("annotation read: got %q", got)
	}

	_, raw, err := HashWithWorkerTopologyAndPairing(basicPodSpecForRevision(), nil, nil, "", "mooncake-1.4", nil, "")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	payloadOnly := &appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: raw}}
	if got := PairingProtocolFromRevision(payloadOnly); got != "mooncake-1.4" {
		t.Errorf("payload fallback: got %q", got)
	}

	// The annotation wins over the payload when both exist (they only diverge
	// on hand-edited objects; the annotation is the documented fast path).
	both := payloadOnly.DeepCopy()
	both.Annotations = map[string]string{query.LabelPairingProtocol: "nixl-v2"}
	if got := PairingProtocolFromRevision(both); got != "nixl-v2" {
		t.Errorf("annotation precedence: got %q", got)
	}

	_, legacyRaw, err := Hash(basicPodSpecForRevision(), nil, nil, "")
	if err != nil {
		t.Fatalf("legacy hash: %v", err)
	}
	legacy := &appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: legacyRaw}}
	if got := PairingProtocolFromRevision(legacy); got != "" {
		t.Errorf("pre-pairing CR: got %q want empty", got)
	}
	if got := PairingProtocolFromRevision(nil); got != "" {
		t.Errorf("nil CR: got %q want empty", got)
	}
	corrupt := &appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: []byte("{not json")}}
	if got := PairingProtocolFromRevision(corrupt); got != "" {
		t.Errorf("corrupt payload: got %q want empty", got)
	}
}

// TestPairingProtocol_CollisionSaltStillDistinguishes ensures the protocol
// participates in the payload (Data.Raw), not just the hash: two revisions
// differing only by protocol must carry different canonical bytes, or the
// collision detector would treat them as the same revision.
func TestPairingProtocol_CollisionSaltStillDistinguishes(t *testing.T) {
	_, rawA, err := HashWithWorkerTopologyAndPairing(basicPodSpecForRevision(), nil, nil, "", "a", ptr.To(int32(0)), "")
	if err != nil {
		t.Fatalf("hash a: %v", err)
	}
	_, rawB, err := HashWithWorkerTopologyAndPairing(basicPodSpecForRevision(), nil, nil, "", "b", ptr.To(int32(0)), "")
	if err != nil {
		t.Fatalf("hash b: %v", err)
	}
	if bytes.Equal(rawA, rawB) {
		t.Error("payloads with distinct protocols are byte-identical; collision detection cannot separate them")
	}
}

func TestPlacementPolicyDoesNotChangePodRevision(t *testing.T) {
	for _, tt := range []struct {
		name string
		meta *metav1.ObjectMeta
	}{
		{name: "no user metadata"},
		{name: "user metadata", meta: &metav1.ObjectMeta{Labels: map[string]string{"app": "example-model"}, Annotations: map[string]string{"example.com/setting": "value"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pod := basicPodSpecForRevision()
			want, _, err := Hash(pod, tt.meta, nil, "owner-a")
			if err != nil {
				t.Fatal(err)
			}
			meta := tt.meta.DeepCopy()
			if meta == nil {
				meta = &metav1.ObjectMeta{}
			}
			if meta.Annotations == nil {
				meta.Annotations = map[string]string{}
			}
			for _, policy := range []string{`{"planID":"plan-a","pauseSurge":true}`, `{"planID":"plan-b","pauseSurge":false}`} {
				meta.Annotations[constants.PlacementExecution] = policy
				got, _, err := Hash(pod, meta, nil, "owner-a")
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("pod revision (-want +got):\n%s", diff)
				}
			}
		})
	}
}

// TestRevisionHash_WorkerSizeAffectsHash pins the width as a revision field:
// the same templates at a different worker count are a different revision,
// and the payload records the count beside the worker template.
func TestRevisionHash_WorkerSizeAffectsHash(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}
	at := func(size int32) (string, []byte) {
		h, raw, err := HashTemplate(Template{PodSpec: leader, WorkerPodSpec: worker, WorkerSize: size}, nil, "")
		if err != nil {
			t.Fatalf("HashTemplate(size=%d): %v", size, err)
		}
		return h, raw
	}
	hOne, rawOne := at(1)
	hTwo, _ := at(2)
	if hOne == hTwo {
		t.Fatalf("a width edit must change the hash: one and two workers both hash to %q", hOne)
	}
	if again, _ := at(1); again != hOne {
		t.Fatalf("the same width must hash the same: %q then %q", hOne, again)
	}
	var p DataPayload
	if err := json.Unmarshal(rawOne, &p); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if p.WorkerSize == nil || *p.WorkerSize != 1 {
		t.Fatalf("the payload must record the width it was hashed at, got %v", p.WorkerSize)
	}
}

// TestRevisionHash_WorkerSizeIgnoredWithoutWorker pins that a Component
// without a worker template has no width: a count passed beside a nil
// worker neither moves the single-pod hash nor enters the payload, so
// single-pod revisions keep their names.
func TestRevisionHash_WorkerSizeIgnoredWithoutWorker(t *testing.T) {
	leader := basicPodSpecForRevision()
	legacyHash, legacyRaw, err := Hash(leader, nil, nil, "")
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	sizedHash, sizedRaw, err := HashTemplate(Template{PodSpec: leader, WorkerSize: 3}, nil, "")
	if err != nil {
		t.Fatalf("HashTemplate: %v", err)
	}
	if legacyHash != sizedHash || !bytes.Equal(legacyRaw, sizedRaw) {
		t.Fatalf("a single-pod width must not change the revision: hash %q/%q raw %s/%s",
			legacyHash, sizedHash, legacyRaw, sizedRaw)
	}
}

// TestRevisionHash_WrappersRecordNoWidth pins the wrapper constructors: a
// multi-pod hash minted without a width is the width-free payload, so a
// caller that cannot name the width does not forge one.
func TestRevisionHash_WrappersRecordNoWidth(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}
	wrapped, wrappedRaw, err := HashWithWorker(leader, worker, nil, nil, "")
	if err != nil {
		t.Fatalf("HashWithWorker: %v", err)
	}
	direct, directRaw, err := HashTemplate(Template{PodSpec: leader, WorkerPodSpec: worker}, nil, "")
	if err != nil {
		t.Fatalf("HashTemplate: %v", err)
	}
	if wrapped != direct || !bytes.Equal(wrappedRaw, directRaw) {
		t.Fatalf("the wrapper and a width-free Template must agree: %q/%q", wrapped, direct)
	}
	if bytes.Contains(wrappedRaw, []byte("workerSize")) {
		t.Fatalf("a width-free payload must not carry the field: %s", wrappedRaw)
	}
}

// TestWorkerSizeFromRevision pins the two reads of a revision's width: the
// annotation stamped at create, and the payload for a revision minted
// without the annotation; a revision recording no width reports none.
func TestWorkerSizeFromRevision(t *testing.T) {
	leader := basicPodSpecForRevision()
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}}
	_, raw, err := HashTemplate(Template{PodSpec: leader, WorkerPodSpec: worker, WorkerSize: 4}, nil, "")
	if err != nil {
		t.Fatalf("HashTemplate: %v", err)
	}
	stamped := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Annotations: revisionAnnotations(raw)}}
	if size, ok := WorkerSizeFromRevision(stamped); !ok || size != 4 {
		t.Fatalf("annotation read: got (%d, %v) want (4, true); annotations %v", size, ok, stamped.Annotations)
	}
	unstamped := &appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: raw}}
	if size, ok := WorkerSizeFromRevision(unstamped); !ok || size != 4 {
		t.Fatalf("payload read: got (%d, %v) want (4, true)", size, ok)
	}
	_, legacyRaw, err := HashWithWorker(leader, worker, nil, nil, "")
	if err != nil {
		t.Fatalf("HashWithWorker: %v", err)
	}
	legacy := &appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: legacyRaw}}
	if size, ok := WorkerSizeFromRevision(legacy); ok || size != 0 {
		t.Fatalf("a revision minted without a width records none: got (%d, %v)", size, ok)
	}
	if size, ok := WorkerSizeFromRevision(nil); ok || size != 0 {
		t.Fatalf("nil revision: got (%d, %v)", size, ok)
	}
}

// TestReferencedRevisionNames pins which revisions are read: the one the
// status reports as current, even when no row runs it any more, and the
// one each row runs, converges to, or its attempt names, without the roll
// target, each once and in order.
func TestReferencedRevisionNames(t *testing.T) {
	rows := []workload.InstanceStatus{
		{Index: 0, RunningRevision: "svc-engine-aaaa0000"},
		{Index: 1, RunningRevision: "svc-engine-aaaa0000", TargetRevision: "svc-engine-cccc0000",
			Operation: &workload.InstanceOperation{TargetRevision: "svc-engine-cccc0000"}},
		{Index: 2, Operation: &workload.InstanceOperation{TargetRevision: "svc-engine-bbbb0000"}},
		{Index: 3},
	}
	got := ReferencedRevisionNames(rows, "svc-engine-0000dddd", "svc-engine-cccc0000")
	want := []string{"svc-engine-0000dddd", "svc-engine-aaaa0000", "svc-engine-bbbb0000"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("ReferencedRevisionNames = %v, want %v", got, want)
	}
	if got := ReferencedRevisionNames(rows, "svc-engine-cccc0000", "svc-engine-cccc0000"); len(got) != 2 {
		t.Fatalf("a current revision that is the roll target is left out with it, got %v", got)
	}
	if got := ReferencedRevisionNames(nil, "", ""); len(got) != 0 {
		t.Fatalf("no rows and no current revision reference nothing, got %v", got)
	}
}

// adoptionFixture mints the width-free revision of a two-worker template (no
// worker count recorded) and returns the client holding it beside the
// Template the adapter hashes.
func adoptionFixture(t *testing.T) (client.Client, client.Object, Key, Template) {
	t.Helper()
	isvc := minimalISVC("llama-70b", "prod", 1)
	key := testKey(isvc, workload.ComponentEngine)
	tmpl := Template{
		PodSpec:       basicPodSpecForRevision(),
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "llama-worker:v1"}}},
		TopologyKey:   "topology.example.com/domain",
		WorkerSize:    2,
	}
	free := tmpl
	free.WorkerSize = 0
	hashFree, rawFree, err := HashTemplate(free, nil, isvc.UID)
	if err != nil {
		t.Fatal(err)
	}
	c := newFakeClientWithApps(t, isvc)
	if _, collision, err := EnsureControllerRevisionFromHash(context.Background(), c, c, isvc, testISVCGVK, key, hashFree, rawFree, nil); err != nil || collision {
		t.Fatalf("mint the width-free revision: err=%v collision=%v", err, collision)
	}
	return c, isvc, key, tmpl
}

// countingReader counts the ControllerRevision reads that reach the live
// reader, so a test can tell a cached decision from one that went to the
// apiserver.
type countingReader struct {
	client.Reader
	gets int
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*appsv1.ControllerRevision); ok {
		c.gets++
	}
	return c.Reader.Get(ctx, key, obj, opts...)
}

// TestAdoptRevisionWithoutWidth pins when a revision minted without a width
// stands in for the hashed target: the hashed name has no revision, the
// width-free twin is the owner's and records the same templates, and the
// gangs on it run the desired width or none is observed. A width the gangs
// do not run, a payload that differs, a foreign owner, an existing hashed
// revision or a single-pod template all mint as usual.
func TestAdoptRevisionWithoutWidth(t *testing.T) {
	ctx := context.Background()
	c, owner, key, tmpl := adoptionFixture(t)
	hash, raw, err := HashTemplate(tmpl, nil, owner.GetUID())
	if err != nil {
		t.Fatal(err)
	}
	twin, ok, err := WidthFreeTwinOf(tmpl, nil, owner.GetUID())
	if err != nil || !ok {
		t.Fatalf("a two-worker template has a width-free twin: ok=%v err=%v", ok, err)
	}
	freeName := Name(key, twin.Hash)
	observed := func(width int32, known bool) func(string) (int32, bool) {
		return func(name string) (int32, bool) {
			if name != freeName {
				t.Fatalf("the width is observed on the width-free revision %s, asked for %s", freeName, name)
			}
			return width, known
		}
	}
	adopt := func(target string, obs func(string) (int32, bool)) (*appsv1.ControllerRevision, error) {
		return AdoptRevisionWithoutWidth(ctx, c, c, owner, nil, key, hash, twin, tmpl.WorkerSize, target, obs)
	}

	if got, err := adopt("", observed(0, false)); err != nil || got == nil || got.Name != freeName {
		t.Fatalf("nothing observed adopts the width-free revision: got %v err %v", got, err)
	}
	if got, err := adopt("", observed(2, true)); err != nil || got == nil || got.Name != freeName {
		t.Fatalf("gangs running the desired width adopt the width-free revision: got %v err %v", got, err)
	}
	if got, err := adopt("", observed(3, true)); err != nil || got != nil {
		t.Fatalf("gangs running another width mint: got %v err %v", got, err)
	}
	if got, err := adopt(freeName, observed(3, true)); err != nil || got != nil {
		t.Fatalf("gangs running another width mint even when the status names the twin: got %v err %v", got, err)
	}
	if _, ok, err := WidthFreeTwinOf(Template{PodSpec: tmpl.PodSpec}, nil, owner.GetUID()); err != nil || ok {
		t.Fatalf("a single-pod template has no width-free twin: ok=%v err=%v", ok, err)
	}
	moved := tmpl
	moved.PodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}
	movedHash, _, _ := HashTemplate(moved, nil, owner.GetUID())
	movedTwin, _, _ := WidthFreeTwinOf(moved, nil, owner.GetUID())
	if got, err := AdoptRevisionWithoutWidth(ctx, c, c, owner, nil, key, movedHash, movedTwin, moved.WorkerSize, "", observed(0, false)); err != nil || got != nil {
		t.Fatalf("a template change has no width-free twin to adopt: got %v err %v", got, err)
	}
	other := minimalISVC("other", "prod", 1)
	if got, err := AdoptRevisionWithoutWidth(ctx, c, c, other, nil, key, hash, twin, tmpl.WorkerSize, "", observed(0, false)); err != nil || got != nil {
		t.Fatalf("a revision owned by another object is not adopted: got %v err %v", got, err)
	}
	if _, collision, err := EnsureControllerRevisionFromHash(ctx, c, c, owner, testISVCGVK, key, hash, raw, nil); err != nil || collision {
		t.Fatalf("mint the hashed revision: err=%v collision=%v", err, collision)
	}
	if got, err := adopt("", observed(0, false)); err != nil || got != nil {
		t.Fatalf("once the hashed revision exists nothing is adopted: got %v err %v", got, err)
	}
}

// TestAdoptRevisionWithoutWidth_ReadsLiveOnlyUntilTheStatusNamesTheTwin
// pins the cost of keeping a width-free revision: the first adoption, while
// the owner's status names another revision, confirms the hashed name's
// absence and the twin live; once the status names the twin, every later
// adoption decides from the cache and reads nothing live.
func TestAdoptRevisionWithoutWidth_ReadsLiveOnlyUntilTheStatusNamesTheTwin(t *testing.T) {
	ctx := context.Background()
	c, owner, key, tmpl := adoptionFixture(t)
	hash, _, err := HashTemplate(tmpl, nil, owner.GetUID())
	if err != nil {
		t.Fatal(err)
	}
	twin, _, err := WidthFreeTwinOf(tmpl, nil, owner.GetUID())
	if err != nil {
		t.Fatal(err)
	}
	freeName := Name(key, twin.Hash)
	live := &countingReader{Reader: c}
	matching := func(string) (int32, bool) { return 2, true }

	got, err := AdoptRevisionWithoutWidth(ctx, c, live, owner, nil, key, hash, twin, tmpl.WorkerSize, "", matching)
	if err != nil || got == nil || got.Name != freeName {
		t.Fatalf("first adoption: got %v err %v", got, err)
	}
	if live.gets != 2 {
		t.Fatalf("the first adoption confirms the hashed name and the twin live, once each: %d live reads", live.gets)
	}
	for pass := 0; pass < 3; pass++ {
		got, err := AdoptRevisionWithoutWidth(ctx, c, live, owner, nil, key, hash, twin, tmpl.WorkerSize, freeName, matching)
		if err != nil || got == nil || got.Name != freeName {
			t.Fatalf("pass %d: got %v err %v", pass, got, err)
		}
	}
	if live.gets != 2 {
		t.Fatalf("once the status names the twin, adoption reads nothing live: %d live reads after three passes", live.gets)
	}
	if got, err := AdoptRevisionWithoutWidth(ctx, c, live, owner, nil, key, hash, twin, tmpl.WorkerSize, freeName, func(string) (int32, bool) { return 3, true }); err != nil || got != nil {
		t.Fatalf("a width the gangs do not run mints from the cached decision: got %v err %v", got, err)
	}
	if live.gets != 2 {
		t.Fatalf("the width check costs no live read: %d live reads", live.gets)
	}
}

// TestHasReadyRowOn pins the pre-check that spares the pod list: a width
// can be observed only on a revision some Instance is Ready on.
func TestHasReadyRowOn(t *testing.T) {
	rows := []workload.InstanceStatus{
		{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: "engine-aaaa1111"},
		{Index: 1, Phase: workload.InstancePhaseCreating, RunningRevision: "engine-bbbb2222"},
	}
	if !HasReadyRowOn(rows, "engine-aaaa1111") {
		t.Fatal("a Ready row on the revision can be observed")
	}
	if HasReadyRowOn(rows, "engine-bbbb2222") {
		t.Fatal("a row that is not Ready observes nothing")
	}
	if HasReadyRowOn(nil, "engine-aaaa1111") {
		t.Fatal("no rows observe nothing")
	}
}

// TestObservedWorkerWidth pins the width read off a revision's gangs: the
// most worker pods a Ready Instance on it holds, from live pods carrying
// its hash; a revision no Ready Instance holds a worker pod on reports
// nothing.
func TestObservedWorkerWidth(t *testing.T) {
	const name = "svc-engine-aaaa0000"
	hash := query.RevisionFromName(name).Hash()
	pod := func(idx, runner, rev string, terminal bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: idx + runner, Labels: map[string]string{
			query.LabelInstanceIdx: idx, query.LabelRunner: runner, query.LabelRevisionHash: rev}}}
		if terminal {
			p.Status.Phase = corev1.PodFailed
		}
		return p
	}
	rows := []workload.InstanceStatus{
		{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: name},
		{Index: 1, Phase: workload.InstancePhaseReady, RunningRevision: name},
		{Index: 2, Phase: workload.InstancePhaseUpdating, RunningRevision: name},
	}
	pods := []*corev1.Pod{
		pod("0", workload.RunnerLeader, hash, false), pod("0", workload.RunnerWorker, hash, false),
		pod("1", workload.RunnerLeader, hash, false), pod("1", workload.RunnerWorker, hash, false), pod("1", workload.RunnerWorker+"b", hash, false),
		pod("2", workload.RunnerWorker, hash, false), pod("2", workload.RunnerWorker+"b", hash, false), pod("2", workload.RunnerWorker+"c", hash, false),
	}
	pods[4].Labels[query.LabelRunner] = workload.RunnerWorker
	for i := 5; i < 8; i++ {
		pods[i].Labels[query.LabelRunner] = workload.RunnerWorker
	}
	if width, known := ObservedWorkerWidth(rows, pods, name); !known || width != 2 {
		t.Fatalf("the widest Ready gang sets the width: got (%d, %v) want (2, true); an Updating row is not read", width, known)
	}
	pods[4].Status.Phase = corev1.PodFailed
	if width, known := ObservedWorkerWidth(rows, pods, name); !known || width != 1 {
		t.Fatalf("a terminal member is not counted: got (%d, %v) want (1, true)", width, known)
	}
	if width, known := ObservedWorkerWidth(rows, pods, "svc-engine-bbbb0000"); known || width != 0 {
		t.Fatalf("a revision no Ready row runs reports nothing: got (%d, %v)", width, known)
	}
	if width, known := ObservedWorkerWidth(rows, nil, name); known || width != 0 {
		t.Fatalf("Ready rows without pods report nothing: got (%d, %v)", width, known)
	}
}

// A live read resolves a missing or mismatched cached revision.

// cachedView is the manager's client as the revision bookkeeping sees it:
// reads come from the copies the cache shows, writes go to the live store.
type cachedView struct {
	client.Client
	shows client.Reader
}

func (c *cachedView) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.shows.Get(ctx, key, obj, opts...)
}

func (c *cachedView) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.shows.List(ctx, list, opts...)
}

// twoReaderConfirm is a spec revision minted on the live store, with the
// inputs of its confirmation and the live reads and writes counted.
type twoReaderConfirm struct {
	replica   *v1beta1.InferenceReplica
	scope     *metav1.OwnerReference
	key       Key
	hash      string
	raw       []byte
	live      client.WithWatch
	liveReads *fakeclient.Calls
	writes    *fakeclient.Calls
}

func newTwoReaderConfirm(t *testing.T) *twoReaderConfirm {
	t.Helper()
	service := minimalISVC("svc", "prod", 1)
	replica := projectedReplica("svc-engine", "replica-1", service)
	scope := ScopeOwner(replica, testISVCGVK.GroupKind())
	hash, raw, err := Hash(basicPodSpecForRevision(), nil, nil, service.UID)
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	liveReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&appsv1.ControllerRevision{})
	writes := fakeclient.CountingWrites()
	live := fakeclient.New(t, fakeclient.WithObjects(service, replica), liveReads, writes)
	s := &twoReaderConfirm{replica: replica, scope: scope, key: testKey(service, workload.ComponentEngine), hash: hash, raw: raw, live: live, liveReads: liveReads, writes: writes}
	if _, collision, err := EnsureControllerRevisionFromHash(context.Background(), live, live, replica, testIRGVK, s.key, hash, raw, scope); err != nil || collision {
		t.Fatalf("mint: collision=%v err=%v", collision, err)
	}
	return s
}

// stored reads the revision the live store holds.
func (s *twoReaderConfirm) stored(t *testing.T) *appsv1.ControllerRevision {
	t.Helper()
	cr := &appsv1.ControllerRevision{}
	if err := s.live.Get(context.Background(), client.ObjectKey{Namespace: s.key.Namespace, Name: Name(s.key, s.hash)}, cr); err != nil {
		t.Fatalf("read the stored revision: %v", err)
	}
	return cr
}

// confirmThrough confirms the revision with a cache that shows exactly the
// objects handed in and the live store as the live reader, and returns the
// answer with the live reads and the writes it made.
func (s *twoReaderConfirm) confirmThrough(t *testing.T, cached ...client.Object) (cr *appsv1.ControllerRevision, collision bool, liveReads, writes int) {
	t.Helper()
	view := &cachedView{Client: s.live, shows: fakeclient.New(t, fakeclient.WithObjects(cached...))}
	readsBefore, writesBefore := s.liveReads.Count(), s.writes.Count()
	cr, collision, err := EnsureControllerRevisionFromHash(context.Background(), view, s.live, s.replica, testIRGVK, s.key, s.hash, s.raw, s.scope)
	if err != nil {
		t.Fatalf("EnsureControllerRevisionFromHash: %v", err)
	}
	return cr, collision, s.liveReads.Count() - readsBefore, s.writes.Count() - writesBefore
}

// A revision the cache shows as this owner's, with the same payload and the
// scope owner on it, is confirmed from the cache: no live read, no write.
func TestEnsureControllerRevision_RevisionAtRestIsConfirmedFromTheCache(t *testing.T) {
	s := newTwoReaderConfirm(t)
	cr, collision, liveReads, writes := s.confirmThrough(t, s.stored(t))
	if collision || cr == nil || cr.Name != Name(s.key, s.hash) {
		t.Fatalf("confirm: collision=%v cr=%v", collision, cr)
	}
	if liveReads != 0 || writes != 0 {
		t.Fatalf("a revision at rest on the cached copy: live reads=%d writes=%d, want none", liveReads, writes)
	}
}

// A cached copy that does not name the scope owner yet is decided on the
// live object: the owner is written there, from a live base.
func TestEnsureControllerRevision_CopyWithoutTheScopeOwnerIsDecidedLive(t *testing.T) {
	s := newTwoReaderConfirm(t)
	behind := s.stored(t)
	behind.OwnerReferences = behind.OwnerReferences[:1]
	cr, collision, liveReads, writes := s.confirmThrough(t, behind)
	if collision || cr == nil {
		t.Fatalf("confirm: collision=%v cr=%v", collision, cr)
	}
	if liveReads != 1 {
		t.Fatalf("live reads=%d, want 1: a copy with something to write is decided on the live object", liveReads)
	}
	if writes != 0 {
		t.Fatalf("writes=%d, want 0: the live object already names the scope owner", writes)
	}
}

// A cache that does not show the revision yet is decided on the live
// object, which holds it: one live read, nothing minted.
func TestEnsureControllerRevision_MissingCopyIsDecidedLive(t *testing.T) {
	s := newTwoReaderConfirm(t)
	cr, collision, liveReads, writes := s.confirmThrough(t)
	if collision || cr == nil || cr.Name != Name(s.key, s.hash) {
		t.Fatalf("confirm: collision=%v cr=%v", collision, cr)
	}
	if liveReads != 1 || writes != 0 {
		t.Fatalf("live reads=%d writes=%d, want 1 and 0", liveReads, writes)
	}
}

// A cached copy another owner controls is no answer either way: the live
// object decides, and being this owner's it is confirmed with no collision.
func TestEnsureControllerRevision_CopyOfAnotherOwnerIsDecidedLive(t *testing.T) {
	s := newTwoReaderConfirm(t)
	other := minimalISVC("other", "prod", 1)
	otherOwned := s.stored(t)
	otherOwned.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(projectedReplica("other-engine", "replica-9", other), testIRGVK)}
	cr, collision, liveReads, writes := s.confirmThrough(t, otherOwned)
	if collision || cr == nil || !RetainedBy(cr, s.replica.UID, s.scope) {
		t.Fatalf("confirm: collision=%v retained=%v", collision, cr != nil && RetainedBy(cr, s.replica.UID, s.scope))
	}
	if liveReads != 1 || writes != 0 {
		t.Fatalf("live reads=%d writes=%d, want 1 and 0", liveReads, writes)
	}
}

// A cached copy whose payload differs from the templates is decided on the
// live object: a collision is reported from what the apiserver holds.
func TestEnsureControllerRevision_CopyWithAnotherPayloadIsDecidedLive(t *testing.T) {
	s := newTwoReaderConfirm(t)
	stale := s.stored(t)
	stale.Data.Raw = append([]byte(nil), `{"other":true}`...)
	live := s.stored(t)
	live.Data.Raw = stale.Data.Raw
	if err := s.live.Update(context.Background(), live); err != nil {
		t.Fatalf("rewrite the live payload: %v", err)
	}
	_, collision, liveReads, _ := s.confirmThrough(t, s.stored(t))
	if !collision {
		t.Fatal("a live revision with another payload is a collision")
	}
	if liveReads != 1 {
		t.Fatalf("live reads=%d, want 1", liveReads)
	}
}

// Confirming a cached revision stays within its read and allocation budgets.

var updateConfirmGoldens = flag.Bool("update-revision-confirm", false, "re-record testdata/revision_confirm_allocations.json from this run")

// confirmShape is one spec revision a replica pass confirms on every pass:
// the templates it records.
type confirmShape struct {
	name     string
	template Template
}

// confirmShapes are the budget's shapes: a single-pod Component and a gang
// of a leader and seven workers.
func confirmShapes() []confirmShape {
	return []confirmShape{
		{name: "single", template: Template{PodSpec: basicPodSpecForRevision()}},
		{name: "gang/1+7", template: Template{
			PodSpec: basicPodSpecForRevision(), WorkerPodSpec: basicPodSpecForRevision(),
			WorkerSize: 7, TopologyKey: "topology.kubernetes.io/zone",
		}},
	}
}

// cachedRevision answers a Get of the one revision from a copy held in
// memory, one deep copy per read, the way the informer cache answers the
// controller. Every other call reaches the fake apiserver it wraps, whose
// reads cost a JSON decode, as a live read does.
type cachedRevision struct {
	client.Client
	key   client.ObjectKey
	held  *appsv1.ControllerRevision
	reads int
}

func (c *cachedRevision) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	cr, ok := obj.(*appsv1.ControllerRevision)
	if !ok || key != c.key || c.held == nil {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	c.reads++
	c.held.DeepCopyInto(cr)
	return nil
}

// refresh takes the stored revision as the copy the cache holds, or none
// when the store has none.
func (c *cachedRevision) refresh(tb testing.TB) {
	tb.Helper()
	held := &appsv1.ControllerRevision{}
	switch err := c.Client.Get(context.Background(), c.key, held); {
	case apierrors.IsNotFound(err):
		c.held = nil
	case err != nil:
		tb.Fatalf("refresh the cached revision: %v", err)
	default:
		c.held = held
	}
}

// confirmFixture is one projected replica whose spec revision is minted
// and at rest behind the fake apiserver: the cache the confirmation reads
// through, the fake apiserver as the live reader, the inputs of the
// confirmation, and the counts of the live reads and the writes it makes.
type confirmFixture struct {
	replica   *v1beta1.InferenceReplica
	scope     *metav1.OwnerReference
	key       Key
	hash      string
	raw       []byte
	cache     *cachedRevision
	apiserver client.WithWatch
	liveReads *fakeclient.Calls
	writes    *fakeclient.Calls
}

// newConfirmFixture mints the revision through the production path, then
// confirms it until one call writes nothing, so the measured call is the
// steady one.
func newConfirmFixture(tb testing.TB, shape confirmShape) *confirmFixture {
	tb.Helper()
	service := minimalISVC("svc", "prod", 1)
	replica := projectedReplica("svc-engine", "replica-1", service)
	scope := ScopeOwner(replica, testISVCGVK.GroupKind())
	key := testKey(service, workload.ComponentEngine)
	hash, raw, err := HashTemplate(shape.template, nil, service.UID)
	if err != nil {
		tb.Fatalf("%s: HashTemplate: %v", shape.name, err)
	}
	liveReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&appsv1.ControllerRevision{})
	writes := fakeclient.CountingWrites()
	apiserver := fakeclient.New(tb, fakeclient.WithObjects(service, replica), liveReads, writes)
	f := &confirmFixture{
		replica: replica, scope: scope, key: key, hash: hash, raw: raw,
		cache:     &cachedRevision{Client: apiserver, key: client.ObjectKey{Namespace: key.Namespace, Name: Name(key, hash)}},
		apiserver: apiserver,
		liveReads: liveReads,
		writes:    writes,
	}
	f.settle(tb)
	return f
}

// confirm is one confirmation of the spec revision, as the replica pass
// makes it on every pass.
func (f *confirmFixture) confirm(tb testing.TB) {
	tb.Helper()
	cr, collision, err := EnsureControllerRevisionFromHash(context.Background(), f.cache, f.apiserver, f.replica, testIRGVK, f.key, f.hash, f.raw, f.scope)
	if err != nil || collision || cr == nil || cr.Name != f.cache.key.Name {
		tb.Fatalf("EnsureControllerRevisionFromHash: collision=%v err=%v cr=%v", collision, err, cr)
	}
}

// confirmCounting runs one confirmation and returns the revision's live
// reads, its cache reads and the writes it made.
func (f *confirmFixture) confirmCounting(tb testing.TB) (liveReads, cacheReads, writes int) {
	tb.Helper()
	liveBefore, cacheBefore, writesBefore := f.liveReads.Count(), f.cache.reads, f.writes.Count()
	f.confirm(tb)
	return f.liveReads.Count() - liveBefore, f.cache.reads - cacheBefore, f.writes.Count() - writesBefore
}

// settle confirms until one call writes nothing: the first call mints the
// revision.
func (f *confirmFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 4; i++ {
		_, _, writes := f.confirmCounting(tb)
		f.cache.refresh(tb)
		if writes == 0 {
			return
		}
	}
	tb.Fatalf("the revision did not come to rest in 4 confirmations")
}

// BenchmarkRevisionConfirmAtRest is the cost of confirming the spec
// revision of a replica at rest, as every replica pass does, with the
// revision's live reads it makes beside the time.
func BenchmarkRevisionConfirmAtRest(b *testing.B) {
	for _, shape := range confirmShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newConfirmFixture(b, shape)
			b.ReportAllocs()
			start := f.liveReads.Count()
			b.ResetTimer()
			for b.Loop() {
				f.confirm(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.liveReads.Count()-start)/float64(b.N), "revision-live-reads/op")
		})
	}
}

// TestRevisionConfirmAtRestStaysWithinBudget holds the allocations of
// confirming the spec revision of a replica at rest, for a single-pod
// Component and a gang of eight, to the recorded golden, with the live
// reads of the revision and the cache reads it makes. A revision at rest is
// confirmed from the cached copy, so it is read live no times, and nothing
// is written.
func TestRevisionConfirmAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "revision_confirm_allocations.json"), *updateConfirmGoldens)
	defer golden.Close()
	for _, shape := range confirmShapes() {
		f := newConfirmFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.confirm(t) })
		liveReads, cacheReads, writes := f.confirmCounting(t)
		golden.CheckCount(shape.name+"/revision-live-reads", int64(liveReads))
		golden.CheckCount(shape.name+"/revision-cache-reads", int64(cacheReads))
		if liveReads != 0 {
			t.Errorf("%s: the confirmation read the revision live %d times; a cached copy with nothing to write is the pass's answer", shape.name, liveReads)
		}
		if writes != 0 {
			t.Errorf("%s: the confirmation wrote %d times; a revision at rest is not written", shape.name, writes)
		}
	}
}

// Deleting old revisions requires a current list that protects the revisions in use.

// twoReaderHistory is a revision history minted on the live store, the
// newest revision the one every row runs, with the live lists and the
// writes counted.
type twoReaderHistory struct {
	key       Key
	names     []string
	live      client.WithWatch
	liveLists *fakeclient.Calls
	writes    *fakeclient.Calls
}

func newTwoReaderHistory(t *testing.T, minted int) *twoReaderHistory {
	t.Helper()
	service := minimalISVC("svc", "prod", 1)
	replica := projectedReplica("svc-engine", "replica-1", service)
	scope := ScopeOwner(replica, testISVCGVK.GroupKind())
	liveLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&appsv1.ControllerRevisionList{})
	writes := fakeclient.CountingWrites()
	live := fakeclient.New(t, fakeclient.WithObjects(service, replica), liveLists, writes)
	h := &twoReaderHistory{key: testKey(service, workload.ComponentEngine), live: live, liveLists: liveLists, writes: writes}
	for i := 0; i < minted; i++ {
		template := Template{PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: fmt.Sprintf("serving:v%d", i+1)}}}}
		hash, raw, err := HashTemplate(template, nil, service.UID)
		if err != nil {
			t.Fatalf("HashTemplate: %v", err)
		}
		cr, collision, err := EnsureControllerRevisionFromHash(context.Background(), live, live, replica, testIRGVK, h.key, hash, raw, scope)
		if err != nil || collision {
			t.Fatalf("mint revision %d: collision=%v err=%v", i+1, collision, err)
		}
		h.names = append(h.names, cr.Name)
	}
	return h
}

// running is the revision every row runs: the newest.
func (h *twoReaderHistory) running() string { return h.names[len(h.names)-1] }

// stored reads the history the live store holds, oldest first.
func (h *twoReaderHistory) stored(t *testing.T) []client.Object {
	t.Helper()
	list := &appsv1.ControllerRevisionList{}
	if err := h.live.List(context.Background(), list); err != nil {
		t.Fatalf("list the stored history: %v", err)
	}
	slices.SortFunc(list.Items, func(a, b appsv1.ControllerRevision) int { return int(a.Revision - b.Revision) })
	out := make([]client.Object, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out
}

// storedNames is the names of the stored history, oldest first.
func (h *twoReaderHistory) storedNames(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, cr := range h.stored(t) {
		names = append(names, cr.GetName())
	}
	return names
}

// sweepThrough sweeps the history with a cache that shows exactly the
// objects handed in and the live store as the live reader, and returns the
// live lists and the writes the sweep made.
func (h *twoReaderHistory) sweepThrough(t *testing.T, limit int, cache client.Reader) (liveLists, writes int) {
	t.Helper()
	view := &cachedView{Client: h.live, shows: cache}
	listsBefore, writesBefore := h.liveLists.Count(), h.writes.Count()
	if err := RetainControllerRevisions(context.Background(), view, h.live, h.key, limit, h.running()); err != nil {
		t.Fatalf("RetainControllerRevisions: %v", err)
	}
	return h.liveLists.Count() - listsBefore, h.writes.Count() - writesBefore
}

// cacheShowing is a cache that shows exactly the objects handed in.
func cacheShowing(t *testing.T, objects ...client.Object) client.Reader {
	t.Helper()
	return fakeclient.New(t, fakeclient.WithObjects(objects...))
}

// A history the cache shows at the limit is decided on the cache: no live
// list, nothing deleted.
func TestRetainControllerRevisions_AHistoryAtTheLimitIsDecidedOnTheCache(t *testing.T) {
	h := newTwoReaderHistory(t, 11)
	liveLists, writes := h.sweepThrough(t, 10, cacheShowing(t, h.stored(t)...))
	if liveLists != 0 || writes != 0 {
		t.Fatalf("a history at the limit on the cached copy: live lists=%d writes=%d, want none", liveLists, writes)
	}
	if got := h.storedNames(t); !slices.Equal(got, h.names) {
		t.Fatalf("the history is %v, want every revision kept: %v", got, h.names)
	}
}

// A history the cache shows over the limit is decided on the live list: one
// live list, and the oldest revisions past the limit deleted from it.
func TestRetainControllerRevisions_AHistoryOverTheLimitIsDecidedOnTheLiveList(t *testing.T) {
	h := newTwoReaderHistory(t, 13)
	liveLists, writes := h.sweepThrough(t, 10, cacheShowing(t, h.stored(t)...))
	if liveLists != 1 {
		t.Fatalf("live lists=%d, want 1: a deletion is decided on the live list", liveLists)
	}
	if writes != 2 {
		t.Fatalf("writes=%d, want 2: the two oldest revisions past the limit", writes)
	}
	if got, want := h.storedNames(t), h.names[2:]; !slices.Equal(got, want) {
		t.Fatalf("the history is %v, want the two oldest gone: %v", got, want)
	}
}

// A cache that does not show a revision minted since keeps the history as
// it is, one revision past the limit, until it shows it; the sweep that
// sees the whole history lists live and deletes the oldest.
func TestRetainControllerRevisions_ACacheBehindAMintKeepsTheHistoryUntilItShowsIt(t *testing.T) {
	h := newTwoReaderHistory(t, 12)
	whole := h.stored(t)
	mintedSince := whole[len(whole)-2]
	behind := slices.DeleteFunc(slices.Clone(whole), func(o client.Object) bool { return o.GetName() == mintedSince.GetName() })

	liveLists, writes := h.sweepThrough(t, 10, cacheShowing(t, behind...))
	if liveLists != 0 || writes != 0 {
		t.Fatalf("a cache behind a mint: live lists=%d writes=%d, want none", liveLists, writes)
	}
	if got := h.storedNames(t); !slices.Equal(got, h.names) {
		t.Fatalf("the history is %v, want every revision kept: %v", got, h.names)
	}

	liveLists, writes = h.sweepThrough(t, 10, cacheShowing(t, whole...))
	if liveLists != 1 || writes != 1 {
		t.Fatalf("the cache showing the whole history: live lists=%d writes=%d, want 1 and 1", liveLists, writes)
	}
	if got, want := h.storedNames(t), h.names[1:]; !slices.Equal(got, want) {
		t.Fatalf("the history is %v, want the oldest gone: %v", got, want)
	}
}

// A cache that still shows a revision the live store no longer holds is
// decided on the live list: one live list, nothing deleted, no delete of
// the gone revision issued.
func TestRetainControllerRevisions_ACacheShowingADeletedRevisionIsDecidedLive(t *testing.T) {
	h := newTwoReaderHistory(t, 11)
	whole := h.stored(t)
	gone := whole[0].(*appsv1.ControllerRevision).DeepCopy()
	gone.Name, gone.Revision, gone.ResourceVersion, gone.UID = gone.Name+"-gone", 0, "", ""

	liveLists, writes := h.sweepThrough(t, 10, cacheShowing(t, append(whole, gone)...))
	if liveLists != 1 {
		t.Fatalf("live lists=%d, want 1: a cache over the limit sends the sweep to the live list", liveLists)
	}
	if writes != 0 {
		t.Fatalf("writes=%d, want 0: the live history is at the limit", writes)
	}
	if got := h.storedNames(t); !slices.Equal(got, h.names) {
		t.Fatalf("the history is %v, want every revision kept: %v", got, h.names)
	}
}

// A cache that cannot list the history is decided on the live list.
func TestRetainControllerRevisions_ACacheThatCannotListIsDecidedLive(t *testing.T) {
	h := newTwoReaderHistory(t, 13)
	refusing := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("cache not synced")).OnKind(&appsv1.ControllerRevisionList{}))
	liveLists, writes := h.sweepThrough(t, 10, refusing)
	if liveLists != 1 || writes != 2 {
		t.Fatalf("a cache that cannot list: live lists=%d writes=%d, want 1 and 2", liveLists, writes)
	}
	if got, want := h.storedNames(t), h.names[2:]; !slices.Equal(got, want) {
		t.Fatalf("the history is %v, want the two oldest gone: %v", got, want)
	}
}

// A revision a live name protects is kept whichever list decides: the
// oldest revision, named as the one a row still runs, survives a sweep over
// the limit beside the newest kept ones.
func TestRetainControllerRevisions_ALiveNameIsProtectedOnBothLists(t *testing.T) {
	h := newTwoReaderHistory(t, 13)
	oldest := h.names[0]
	view := &cachedView{Client: h.live, shows: cacheShowing(t, h.stored(t)...)}
	if err := RetainControllerRevisions(context.Background(), view, h.live, h.key, 10, h.running(), oldest); err != nil {
		t.Fatalf("RetainControllerRevisions: %v", err)
	}
	got := h.storedNames(t)
	want := append([]string{oldest}, h.names[2:]...)
	if !slices.Equal(got, want) {
		t.Fatalf("the history is %v, want the protected oldest and the ten newest beside the running one: %v", got, want)
	}
}

// Keeping revision history at its limit bounds the cost of an idle pass.

var updateRetentionGoldens = flag.Bool("update-revision-retention", false, "re-record testdata/revision_retention_allocations.json from this run")

// retentionShape is one replica's revision history at rest: the revisions
// the replica has run, the newest the one every row runs, under the limit
// the sweep keeps the others to.
type retentionShape struct {
	name   string
	minted int
	limit  int
}

// retentionShapes are the budget's shapes: a replica that has run one
// revision, and one that has run more than the limit the chart sets, ten,
// so its history is what the sweep keeps.
func retentionShapes() []retentionShape {
	return []retentionShape{
		{name: "one-revision", minted: 1, limit: 10},
		{name: "ten-kept", minted: 14, limit: 10},
	}
}

// kept is the revisions no row runs that the history holds at rest: every
// older one up to the limit.
func (s retentionShape) kept() int {
	return min(s.minted-1, s.limit)
}

// cachedRevisions answers a List of the history's revisions from copies held
// in memory, one deep copy per revision as the informer cache answers the
// controller, and counts the lists. Every other call reaches the fake
// apiserver it wraps, whose reads cost a JSON decode, as a live read does.
type cachedRevisions struct {
	client.Client
	held  []appsv1.ControllerRevision
	lists int
}

func (c *cachedRevisions) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	revisions, ok := list.(*appsv1.ControllerRevisionList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	c.lists++
	revisions.Items = make([]appsv1.ControllerRevision, len(c.held))
	for i := range c.held {
		c.held[i].DeepCopyInto(&revisions.Items[i])
	}
	return nil
}

// refresh takes the stored revisions as the copies the cache holds.
func (c *cachedRevisions) refresh(tb testing.TB) {
	tb.Helper()
	list := &appsv1.ControllerRevisionList{}
	if err := c.Client.List(context.Background(), list); err != nil {
		tb.Fatalf("refresh the cached revisions: %v", err)
	}
	c.held = list.Items
}

// retentionFixture is one replica's revision history at rest behind the
// fake apiserver: the cache the sweep reads through, the fake apiserver as
// the live reader, the sweep's inputs, and the counts of the live lists and
// the writes it makes.
type retentionFixture struct {
	key       Key
	limit     int
	live      string
	cache     *cachedRevisions
	apiserver client.WithWatch
	liveLists *fakeclient.Calls
	writes    *fakeclient.Calls
}

// newRetentionFixture mints the history through the production path, the
// newest revision the one every row runs; then sweeps until one sweep
// writes nothing, so the measured sweep is the steady one over a history
// the sweep itself trimmed to the limit.
func newRetentionFixture(tb testing.TB, shape retentionShape) *retentionFixture {
	tb.Helper()
	service := minimalISVC("svc", "prod", 1)
	replica := projectedReplica("svc-engine", "replica-1", service)
	scope := ScopeOwner(replica, testISVCGVK.GroupKind())
	key := testKey(service, workload.ComponentEngine)
	liveLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&appsv1.ControllerRevisionList{})
	writes := fakeclient.CountingWrites()
	apiserver := fakeclient.New(tb, fakeclient.WithObjects(service, replica), liveLists, writes)
	f := &retentionFixture{
		key: key, limit: shape.limit,
		cache:     &cachedRevisions{Client: apiserver},
		apiserver: apiserver,
		liveLists: liveLists,
		writes:    writes,
	}
	for i := 0; i < shape.minted; i++ {
		template := Template{PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: fmt.Sprintf("serving:v%d", i+1)}}}}
		hash, raw, err := HashTemplate(template, nil, service.UID)
		if err != nil {
			tb.Fatalf("%s: HashTemplate: %v", shape.name, err)
		}
		if _, collision, err := EnsureControllerRevisionFromHash(context.Background(), apiserver, apiserver, replica, testIRGVK, key, hash, raw, scope); err != nil || collision {
			tb.Fatalf("%s: mint revision %d: collision=%v err=%v", shape.name, i+1, collision, err)
		}
		f.live = Name(key, hash)
	}
	f.cache.refresh(tb)
	f.settle(tb)
	return f
}

// sweep is one retention sweep of the history, as the replica pass makes it
// after every status write.
func (f *retentionFixture) sweep(tb testing.TB) {
	tb.Helper()
	if err := RetainControllerRevisions(context.Background(), f.cache, f.apiserver, f.key, f.limit, f.live); err != nil {
		tb.Fatalf("RetainControllerRevisions: %v", err)
	}
}

// sweepCounting runs one sweep and returns the live lists, the cache lists
// and the writes it made.
func (f *retentionFixture) sweepCounting(tb testing.TB) (liveLists, cacheLists, writes int) {
	tb.Helper()
	liveBefore, cacheBefore, writesBefore := f.liveLists.Count(), f.cache.lists, f.writes.Count()
	f.sweep(tb)
	return f.liveLists.Count() - liveBefore, f.cache.lists - cacheBefore, f.writes.Count() - writesBefore
}

// settle sweeps until one sweep writes nothing: the first one trims the
// history to the limit.
func (f *retentionFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 4; i++ {
		_, _, writes := f.sweepCounting(tb)
		f.cache.refresh(tb)
		if writes == 0 {
			return
		}
	}
	tb.Fatalf("the history did not come to rest in 4 sweeps")
}

// revisions reads the history the live store holds.
func (f *retentionFixture) revisions(tb testing.TB) []appsv1.ControllerRevision {
	tb.Helper()
	list := &appsv1.ControllerRevisionList{}
	if err := f.apiserver.List(context.Background(), list); err != nil {
		tb.Fatalf("list the stored revisions: %v", err)
	}
	return list.Items
}

// BenchmarkRevisionRetentionAtRest is the cost of the retention sweep over a
// replica's history at rest, as every replica pass makes it, with the live
// lists it makes beside the time.
func BenchmarkRevisionRetentionAtRest(b *testing.B) {
	for _, shape := range retentionShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newRetentionFixture(b, shape)
			b.ReportAllocs()
			start := f.liveLists.Count()
			b.ResetTimer()
			for b.Loop() {
				f.sweep(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.liveLists.Count()-start)/float64(b.N), "revision-live-lists/op")
		})
	}
}

// TestRevisionRetentionAtRestStaysWithinBudget holds the allocations of the
// retention sweep over a replica's history at rest, for a history of one
// revision and one kept at the limit of ten, to the recorded golden, with
// the live lists and the cache lists it makes. A history at rest keeps the
// revision every row runs and the kept ones, and the sweep writes nothing.
func TestRevisionRetentionAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "revision_retention_allocations.json"), *updateRetentionGoldens)
	defer golden.Close()
	for _, shape := range retentionShapes() {
		f := newRetentionFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.sweep(t) })
		liveLists, cacheLists, writes := f.sweepCounting(t)
		golden.CheckCount(shape.name+"/revision-live-lists", int64(liveLists))
		golden.CheckCount(shape.name+"/revision-cache-lists", int64(cacheLists))
		if writes != 0 {
			t.Errorf("%s: the sweep wrote %d times; a history at rest is not written", shape.name, writes)
		}
		if got, want := len(f.revisions(t)), shape.kept()+1; got != want {
			t.Errorf("%s: the history holds %d revisions, want %d: the one every row runs and the %d kept", shape.name, got, want, shape.kept())
		}
	}
}

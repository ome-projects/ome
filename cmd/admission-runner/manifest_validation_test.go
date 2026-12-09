package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	admissionapi "k8s.io/api/admission/v1"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/quota/tree"
	quotawebhook "sigs.k8s.io/ome/pkg/webhook/admission/acceleratorquota"
)

func TestAuthoredOrder(t *testing.T) {
	resource := func(kind, name, parent string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ome.io/v1beta1", "kind": kind, "metadata": map[string]any{"name": name, "annotations": map[string]any{"ome.io/inherit-from": parent}}}}
	}
	objects := []*unstructured.Unstructured{resource("InferenceService", "svc", ""), resource("ServingRuntime", "child", "parent"), resource("ClusterServingRuntime", "parent", ""), resource("BaseModel", "model", ""), resource("RolloutPolicy", "rollout", ""), resource("AutoscalerPolicy", "autoscaler", "")}
	authoredOrder(objects)
	want := []string{"autoscaler", "rollout", "model", "parent", "child", "svc"}
	for i, obj := range objects {
		if obj.GetName() != want[i] {
			t.Fatalf("order[%d]=%s, want %s", i, obj.GetName(), want[i])
		}
	}
}

// lockResource is an authored object of the kind with the annotated parent,
// or with no annotation when the parent is empty.
func lockResource(kind, namespace, name, parent string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ome.io/v1beta1", "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": namespace}}}
	if parent != "" {
		obj.SetAnnotations(map[string]string{"ome.io/inherit-from": parent})
	}
	return obj
}

// lockQuota is a quota with the parent reference and the annotated parent.
func lockQuota(name, parentRef, annotated string) *unstructured.Unstructured {
	obj := lockResource("AcceleratorQuota", "", name, annotated)
	if err := unstructured.SetNestedField(obj.Object, parentRef, "spec", "parentRef", "name"); err != nil {
		panic(err)
	}
	return obj
}

// lockOrderCase is one expected probe order.
type lockOrderCase struct {
	name    string
	objects []*unstructured.Unstructured
	want    []string
}

// checkAuthoredOrder sorts each case and compares the kind keys.
func checkAuthoredOrder(t *testing.T, cases []lockOrderCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			authoredOrder(c.objects)
			if len(c.objects) != len(c.want) {
				t.Fatalf("%s: %d objects, want %d", c.name, len(c.objects), len(c.want))
			}
			for i, obj := range c.objects {
				if got := resourceKey(obj); got != c.want[i] {
					t.Fatalf("%s: order[%d]=%s, want %s", c.name, i, got, c.want[i])
				}
			}
		})
	}
}

func TestAuthoredOrderLock(t *testing.T) {
	cases := lockOrderRankCases()
	cases = append(cases, lockOrderParentCases()...)
	checkAuthoredOrder(t, append(cases, lockOrderCycleCases()...))
}

// lockOrderRankCases orders kinds and unknown kinds.
func lockOrderRankCases() []lockOrderCase {
	return []lockOrderCase{
		{"registrations and quotas order before policies, models, runtimes and services",
			[]*unstructured.Unstructured{
				lockResource("InferenceService", "", "svc", ""),
				lockResource("ServingRuntime", "", "runtime", ""),
				lockResource("BaseModel", "", "model", ""),
				lockResource("RolloutPolicy", "", "rollout", ""),
				lockResource("AcceleratorQuota", "", "quota", ""),
				lockResource("WorkloadCluster", "", "member", ""),
				lockResource("AutoscalerPolicy", "", "autoscaler", ""),
				lockResource("ClusterBaseModel", "", "shared-model", ""),
				lockResource("ClusterServingRuntime", "", "shared-runtime", ""),
			},
			[]string{"AcceleratorQuota//quota", "WorkloadCluster//member", "AutoscalerPolicy//autoscaler", "RolloutPolicy//rollout", "BaseModel//model", "ClusterBaseModel//shared-model", "ClusterServingRuntime//shared-runtime", "ServingRuntime//runtime", "InferenceService//svc"}},
		{"unknown kinds share the service rank above runtimes",
			[]*unstructured.Unstructured{
				lockResource("Pod", "default", "pod", ""),
				lockResource("InferenceService", "default", "svc", ""),
				lockResource("ConfigMap", "default", "config", ""),
				lockResource("ServingRuntime", "", "runtime", ""),
			},
			[]string{"ServingRuntime//runtime", "ConfigMap/default/config", "InferenceService/default/svc", "Pod/default/pod"}},
	}
}

// lockOrderParentCases resolves parents, fallbacks and namespaces.
func lockOrderParentCases() []lockOrderCase {
	emptyParent := lockResource("ServingRuntime", "default", "child", "")
	emptyParent.SetAnnotations(map[string]string{"ome.io/inherit-from": ""})
	return []lockOrderCase{
		{"a child follows its annotated parent",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "child", "parent"),
				lockResource("ServingRuntime", "default", "parent", ""),
			},
			[]string{"ServingRuntime/default/parent", "ServingRuntime/default/child"}},
		{"a chain orders grandparent, parent and child",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "child", "parent"),
				lockResource("ServingRuntime", "default", "parent", "grandparent"),
				lockResource("ServingRuntime", "default", "grandparent", ""),
			},
			[]string{"ServingRuntime/default/grandparent", "ServingRuntime/default/parent", "ServingRuntime/default/child"}},
		{"a missing parent keeps depth zero",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "child", "absent"),
				lockResource("ServingRuntime", "default", "second", "parent"),
				lockResource("ServingRuntime", "default", "parent", ""),
			},
			[]string{"ServingRuntime/default/child", "ServingRuntime/default/parent", "ServingRuntime/default/second"}},
		{"a quota reads its parent from the reference, not the annotation",
			[]*unstructured.Unstructured{
				lockQuota("child", "parent", "absent"),
				lockQuota("parent", "", ""),
			},
			[]string{"AcceleratorQuota//parent", "AcceleratorQuota//child"}},
		{"a namespaced runtime falls back to its cluster parent",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "child", "parent"),
				lockResource("ClusterServingRuntime", "", "parent", ""),
				lockResource("ServingRuntime", "default", "zzz", ""),
			},
			[]string{"ClusterServingRuntime//parent", "ServingRuntime/default/zzz", "ServingRuntime/default/child"}},
		{"a runtime checks its namespace first when two possible parents share a name",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "a-child", "parent"),
				lockResource("ClusterServingRuntime", "", "parent", ""),
				lockResource("ServingRuntime", "default", "parent", "root"),
				lockResource("ServingRuntime", "default", "root", ""),
			},
			[]string{"ClusterServingRuntime//parent", "ServingRuntime/default/root", "ServingRuntime/default/parent", "ServingRuntime/default/a-child"}},
		{"only a namespaced runtime falls back to a cluster parent",
			[]*unstructured.Unstructured{
				lockResource("BaseModel", "default", "child", "parent"),
				lockResource("ClusterServingRuntime", "", "parent", ""),
				lockResource("BaseModel", "default", "zzz", ""),
			},
			[]string{"BaseModel/default/child", "BaseModel/default/zzz", "ClusterServingRuntime//parent"}},
		{"a missed cluster fallback keeps depth zero",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "aaa", "absent"),
				lockResource("ClusterServingRuntime", "", "other", ""),
				lockResource("ServingRuntime", "default", "zzz", ""),
				lockResource("ServingRuntime", "default", "mid", "zzz"),
			},
			[]string{"ClusterServingRuntime//other", "ServingRuntime/default/aaa", "ServingRuntime/default/zzz", "ServingRuntime/default/mid"}},
		{"a parent in another namespace does not match",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "member-a", "child", "parent"),
				lockResource("ServingRuntime", "member-b", "parent", ""),
			},
			[]string{"ServingRuntime/member-a/child", "ServingRuntime/member-b/parent"}},
		{"an empty annotation means no parent",
			[]*unstructured.Unstructured{
				emptyParent,
				lockResource("ServingRuntime", "default", "second", "parent"),
				lockResource("ServingRuntime", "default", "parent", ""),
			},
			[]string{"ServingRuntime/default/child", "ServingRuntime/default/parent", "ServingRuntime/default/second"}},
	}
}

func TestAuthoredOrderComparesCycleDepthWithLongChains(t *testing.T) {
	cycle := lockResource("ServingRuntime", "default", "a-cycle", "a-cycle")
	objects := []*unstructured.Unstructured{cycle}
	parent := ""
	for depth := 0; depth <= 102; depth++ {
		name := fmt.Sprintf("runtime-%03d", depth)
		objects = append(objects, lockResource("ServingRuntime", "default", name, parent))
		parent = name
	}
	authoredOrder(objects)
	if objects[100].GetName() != "runtime-100" || objects[101] != cycle || objects[102].GetName() != "runtime-101" {
		t.Fatalf("depths 100 and 101 contain %s, %s, %s", objects[100].GetName(), objects[101].GetName(), objects[102].GetName())
	}
}

// lockOrderCycleCases compares cycles with short inheritance chains.
func lockOrderCycleCases() []lockOrderCase {
	return []lockOrderCase{
		{"a two-object cycle follows a six-object chain",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "loop-b", "loop-a"),
				lockResource("ServingRuntime", "default", "loop-a", "loop-b"),
				lockResource("ServingRuntime", "default", "link-5", "link-4"),
				lockResource("ServingRuntime", "default", "link-4", "link-3"),
				lockResource("ServingRuntime", "default", "link-3", "link-2"),
				lockResource("ServingRuntime", "default", "link-2", "link-1"),
				lockResource("ServingRuntime", "default", "link-1", "link-0"),
				lockResource("ServingRuntime", "default", "link-0", ""),
			},
			[]string{"ServingRuntime/default/link-0", "ServingRuntime/default/link-1", "ServingRuntime/default/link-2", "ServingRuntime/default/link-3", "ServingRuntime/default/link-4", "ServingRuntime/default/link-5", "ServingRuntime/default/loop-a", "ServingRuntime/default/loop-b"}},
		{"a two-object cycle follows a parent and its child",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "beta", "alpha"),
				lockResource("ServingRuntime", "default", "alpha", "beta"),
				lockResource("ServingRuntime", "default", "second", "parent"),
				lockResource("ServingRuntime", "default", "parent", ""),
			},
			[]string{"ServingRuntime/default/parent", "ServingRuntime/default/second", "ServingRuntime/default/alpha", "ServingRuntime/default/beta"}},
		{"a self parent is a cycle",
			[]*unstructured.Unstructured{
				lockResource("ServingRuntime", "default", "self", "self"),
				lockResource("ServingRuntime", "default", "parent", ""),
			},
			[]string{"ServingRuntime/default/parent", "ServingRuntime/default/self"}},
	}
}

func TestAuthoredOrderKeepsIdenticalKeysStable(t *testing.T) {
	first := lockResource("ServingRuntime", "default", "repeated", "")
	first.SetAnnotations(map[string]string{"tag": "first"})
	second := lockResource("ServingRuntime", "default", "repeated", "")
	second.SetAnnotations(map[string]string{"tag": "second"})
	objects := []*unstructured.Unstructured{second, first}
	authoredOrder(objects)
	if objects[0].GetAnnotations()["tag"] != "second" || objects[1].GetAnnotations()["tag"] != "first" {
		t.Fatal("identical keys did not keep their input order")
	}
}

func TestAuthoredOrderKeepsEqualKeysStableInAMixedManifest(t *testing.T) {
	var objects, repeated []*unstructured.Unstructured
	for index := range 20 {
		runtime := lockResource("ServingRuntime", "default", "repeated", "")
		if err := unstructured.SetNestedField(runtime.Object, int64(index+1), "spec", "engineConfig", "minReplicas"); err != nil {
			t.Fatal(err)
		}
		repeated = append(repeated, runtime)
		objects = append(objects, runtime, lockResource("BaseModel", "default", "model", ""))
	}
	authoredOrder(objects)
	for index, original := range repeated {
		if objects[len(objects)-len(repeated)+index] != original {
			t.Fatalf("runtime %d lost its place among objects with the same key", index)
		}
	}
}

// lockScheme carries the core kinds and the webhook configurations.
func lockScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := admissionv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

// lockSeedRoot writes the three seed manifests and returns its directory.
func lockSeedRoot(t *testing.T, baseline, proposed, catalog []*unstructured.Unstructured) string {
	t.Helper()
	root := t.TempDir()
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), baseline...)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), proposed...)
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"), catalog...)
	return root
}

func lockServingRuntime(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ome.io/v1beta1", "kind": "ServingRuntime",
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec":     map[string]any{}}}
}

func lockPod(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec":     map[string]any{}}}
}

func TestSeedBaselineChecksFilesInOrder(t *testing.T) {
	root := t.TempDir()
	api := &lockRecordingClient{Client: fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()}
	for _, name := range []string{"baseline.yaml", "proposed.yaml", "catalog.yaml"} {
		err := seedBaseline(context.Background(), api, root)
		var pathError *os.PathError
		want := filepath.Join(root, name)
		if !errors.As(err, &pathError) || pathError.Path != want || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("first missing file returned %v, want %s", err, want)
		}
		if len(api.writes) != 0 {
			t.Fatalf("missing %s allowed writes %v", name, api.writes)
		}
		writeTestObjects(t, want, lockServingRuntime("default", "runtime"))
	}
}

func TestSeedBaselineReadsThreeFiles(t *testing.T) {
	ctx := context.Background()
	for _, missing := range []string{"baseline.yaml", "proposed.yaml", "catalog.yaml"} {
		root := t.TempDir()
		for _, name := range []string{"baseline.yaml", "proposed.yaml", "catalog.yaml"} {
			if name != missing {
				writeTestObjects(t, filepath.Join(root, name))
			}
		}
		api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
		if err := seedBaseline(ctx, api, root); err == nil || !strings.Contains(err.Error(), missing) {
			t.Errorf("a missing %s: %v, want the file named", missing, err)
		}
	}
}

func TestSeedBaselineKeepsDroppedAndUnknownKindsOut(t *testing.T) {
	ctx := context.Background()
	root := lockSeedRoot(t,
		[]*unstructured.Unstructured{lockServingRuntime("default", "kept"), lockServingRuntime("default", "dropped"), lockPod("default", "stray")},
		[]*unstructured.Unstructured{lockServingRuntime("default", "kept"), lockServingRuntime("default", "brand-new"), lockPod("default", "stray")},
		nil)
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kept", "dropped", "brand-new"} {
		stored := &unstructured.Unstructured{}
		stored.SetAPIVersion("ome.io/v1beta1")
		stored.SetKind("ServingRuntime")
		err := api.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, stored)
		if name == "kept" && err != nil || name != "kept" && !apierrors.IsNotFound(err) {
			t.Fatalf("baseline %s: err=%v, want kept apart from dropped and proposed-only", name, err)
		}
	}
	stored := &unstructured.Unstructured{}
	stored.SetAPIVersion("v1")
	stored.SetKind("Pod")
	if err := api.Get(ctx, client.ObjectKey{Namespace: "default", Name: "stray"}, stored); !apierrors.IsNotFound(err) {
		t.Fatalf("an unknown baseline kind was seeded: %v", err)
	}
}

func TestSeedBaselineCatalogWinsOverBaseline(t *testing.T) {
	ctx := context.Background()
	old := lockServingRuntime("default", "runtime")
	if err := unstructured.SetNestedField(old.Object, "baseline", "spec", "source"); err != nil {
		t.Fatal(err)
	}
	next := lockServingRuntime("default", "runtime")
	if err := unstructured.SetNestedField(next.Object, "catalog", "spec", "source"); err != nil {
		t.Fatal(err)
	}
	root := lockSeedRoot(t,
		[]*unstructured.Unstructured{old},
		[]*unstructured.Unstructured{lockServingRuntime("default", "runtime")},
		[]*unstructured.Unstructured{next, lockPod("member-c", "from-catalog")})
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	stored := &unstructured.Unstructured{}
	stored.SetAPIVersion("ome.io/v1beta1")
	stored.SetKind("ServingRuntime")
	if err := api.Get(ctx, client.ObjectKey{Namespace: "default", Name: "runtime"}, stored); err != nil {
		t.Fatal(err)
	}
	if source, _, _ := unstructured.NestedString(stored.Object, "spec", "source"); source != "catalog" {
		t.Fatalf("the baseline kept its field %q, want the catalog field", source)
	}
	fromCatalog := &unstructured.Unstructured{}
	fromCatalog.SetAPIVersion("v1")
	fromCatalog.SetKind("Pod")
	if err := api.Get(ctx, client.ObjectKey{Namespace: "member-c", Name: "from-catalog"}, fromCatalog); err != nil {
		t.Fatalf("a catalog object of any kind was not seeded: %v", err)
	}
	namespace := &corev1.Namespace{}
	if err := api.Get(ctx, client.ObjectKey{Name: "member-c"}, namespace); err != nil {
		t.Fatalf("a catalog-only namespace was not created: %v", err)
	}
}

func TestSeedBaselineCreatesAllNamespacesBeforeTheirObjects(t *testing.T) {
	first := lockServingRuntime("team-a", "runtime")
	second := lockServingRuntime("team-b", "runtime")
	root := lockSeedRoot(t, nil, nil, []*unstructured.Unstructured{first, second})
	api := &lockRecordingClient{Client: fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()}
	if err := seedBaseline(context.Background(), api, root); err != nil {
		t.Fatal(err)
	}
	phase := map[string]int{"/team-a": 0, "/team-b": 0, resourceKey(first): 1, resourceKey(second): 1}
	if len(api.writes) != len(phase) {
		t.Fatalf("got %d writes, want 2 namespaces and 2 runtimes", len(api.writes))
	}
	for index, write := range api.writes {
		want, exists := phase[write.key]
		if !exists || index/2 != want || write.operation != "create" || write.dryRun {
			t.Fatalf("write %d was %+v, want both namespaces before either runtime", index, write)
		}
		delete(phase, write.key)
	}
}

func TestSeedBaselineToleratesExistingNamespaces(t *testing.T) {
	ctx := context.Background()
	root := lockSeedRoot(t, nil,
		[]*unstructured.Unstructured{lockServingRuntime("member-a", "first"), lockServingRuntime("member-b", "second")},
		nil)
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	if err := api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "member-a"}}); err != nil {
		t.Fatal(err)
	}
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatalf("an existing namespace stopped the seeds: %v", err)
	}
	for _, name := range []string{"member-a", "member-b"} {
		namespace := &corev1.Namespace{}
		if err := api.Get(ctx, client.ObjectKey{Name: name}, namespace); err != nil {
			t.Fatalf("namespace %s: %v", name, err)
		}
	}
}

// lockFailingSeedClient fails the creation of namespaces, of other objects,
// or of nothing, with the held error.
type lockFailingSeedClient struct {
	client.Client
	failNamespace    bool
	failUnstructured bool
	err              error
}

func (c *lockFailingSeedClient) Create(ctx context.Context, obj client.Object, options ...client.CreateOption) error {
	_, isNamespace := obj.(*corev1.Namespace)
	if c.failNamespace && isNamespace || c.failUnstructured && !isNamespace {
		return c.err
	}
	return c.Client.Create(ctx, obj, options...)
}

func TestSeedBaselineReportsFailedWrites(t *testing.T) {
	ctx := context.Background()
	locked := errors.New("locked seed failure")
	inner := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	root := lockSeedRoot(t,
		[]*unstructured.Unstructured{lockServingRuntime("default", "kept")},
		[]*unstructured.Unstructured{lockServingRuntime("default", "kept")},
		nil)
	namespaces := &lockFailingSeedClient{Client: inner, failNamespace: true, err: locked}
	if err := seedBaseline(ctx, namespaces, root); err != locked {
		t.Fatalf("a failed namespace write: %v, want the write error", err)
	}
	seeds := &lockFailingSeedClient{Client: inner, failUnstructured: true, err: locked}
	err := seedBaseline(ctx, seeds, root)
	want := "baseline ServingRuntime/default/kept is incompatible with selected CRD schema: locked seed failure"
	if err == nil || err.Error() != want {
		t.Fatalf("a failed seed write: %v, want %q", err, want)
	}
}

func checkBaselineRefusesUnknownField(t *testing.T, api client.Client) {
	t.Helper()
	bad := lockServingRuntime("default", "bad")
	if err := unstructured.SetNestedField(bad.Object, true, "spec", "unknownField"); err != nil {
		t.Fatal(err)
	}
	root := lockSeedRoot(t,
		[]*unstructured.Unstructured{bad},
		[]*unstructured.Unstructured{lockServingRuntime("default", "bad")},
		nil)
	err := seedBaseline(context.Background(), api, root)
	if err == nil || !strings.Contains(err.Error(), "ServingRuntime/default/bad is incompatible with selected CRD schema") {
		t.Fatalf("a baseline the schema cannot read: %v, want the seed named", err)
	}
}

// lockAuthoredRoot writes the plan and the proposed manifest.
func lockAuthoredRoot(t *testing.T, plan string, proposed ...*unstructured.Unstructured) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(plan), 0600); err != nil {
		t.Fatal(err)
	}
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), proposed...)
	return root
}

func lockWorkloadCluster(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ome.io/v1beta1", "kind": "WorkloadCluster",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{}}}
}

func lockInferenceService(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ome.io/v1beta1", "kind": "InferenceService",
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec":     map[string]any{}}}
}

func TestValidateAuthoredReadsPlanAndProposed(t *testing.T) {
	ctx := context.Background()
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	root := t.TempDir()
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"))
	if _, err := validateAuthored(ctx, api, &trace{}, root, ""); err == nil || !strings.Contains(err.Error(), "plan.json") {
		t.Fatalf("a missing plan: %v, want the plan named", err)
	}
	root = t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"lock-a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := validateAuthored(ctx, api, &trace{}, root, ""); err == nil || !strings.Contains(err.Error(), "proposed.yaml") {
		t.Fatalf("a missing manifest: %v, want the manifest named", err)
	}
}

func TestValidateAuthoredSkipsUnsupportedKinds(t *testing.T) {
	ctx := context.Background()
	root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`,
		lockPod("default", "pod"), lockServingRuntime("default", "runtime"), lockWorkloadCluster("member"))
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	results, err := validateAuthored(ctx, api, &trace{}, root, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].File != "WorkloadCluster//member" || results[1].File != "ServingRuntime/default/runtime" {
		t.Fatalf("unexpected rows: %+v, want the registration then the runtime", results)
	}
	for _, res := range results {
		if res.Case != "lock-a" {
			t.Fatalf("row %+v does not carry the cluster", res)
		}
	}
	refused := &unstructured.Unstructured{}
	refused.SetAPIVersion("ome.io/v1beta1")
	refused.SetKind("ServingRuntime")
	if err := api.Get(ctx, client.ObjectKey{Namespace: "default", Name: "runtime"}, refused); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused probe was stored: %v", err)
	}
}

// lockFailingGetClient fails the numbered lookup with the held error.
type lockFailingGetClient struct {
	client.Client
	failOn int
	calls  int
	err    error
}

func (c *lockFailingGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, options ...client.GetOption) error {
	c.calls++
	if c.calls == c.failOn {
		return c.err
	}
	return c.Client.Get(ctx, key, obj, options...)
}

func TestValidateAuthoredReportsFailedReads(t *testing.T) {
	ctx := context.Background()
	locked := errors.New("locked read failure")
	for _, failOn := range []int{1, 2} {
		root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`, lockWorkloadCluster("member"))
		inner := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
		api := &lockFailingGetClient{Client: inner, failOn: failOn, err: locked}
		if _, err := validateAuthored(ctx, api, &trace{}, root, ""); err != locked {
			t.Fatalf("a failed lookup %d: %v, want the read error", failOn, err)
		}
	}
}

// lockWrite is one recorded stored or dry-run write.
type lockWrite struct {
	operation string
	key       string
	dryRun    bool
}

// lockRecordingClient records every write beside the fake tracker.
type lockRecordingClient struct {
	client.Client
	writes []lockWrite
}

func lockClientKey(obj client.Object) string {
	if stated, ok := obj.(*unstructured.Unstructured); ok {
		return resourceKey(stated)
	}
	return obj.GetNamespace() + "/" + obj.GetName()
}

func (c *lockRecordingClient) Create(ctx context.Context, obj client.Object, options ...client.CreateOption) error {
	request := &client.CreateOptions{}
	request.ApplyOptions(options)
	c.writes = append(c.writes, lockWrite{"create", lockClientKey(obj), len(request.DryRun) > 0})
	return c.Client.Create(ctx, obj, options...)
}

func (c *lockRecordingClient) Update(ctx context.Context, obj client.Object, options ...client.UpdateOption) error {
	request := &client.UpdateOptions{}
	request.ApplyOptions(options)
	c.writes = append(c.writes, lockWrite{"update", lockClientKey(obj), len(request.DryRun) > 0})
	return c.Client.Update(ctx, obj, options...)
}

func TestValidateAuthoredStoresAcceptedDependencies(t *testing.T) {
	ctx := context.Background()
	stale := lockWorkloadCluster("old-member")
	if err := unstructured.SetNestedField(stale.Object, "stale", "spec", "note"); err != nil {
		t.Fatal(err)
	}
	fresh := lockWorkloadCluster("old-member")
	if err := unstructured.SetNestedField(fresh.Object, "fresh", "spec", "note"); err != nil {
		t.Fatal(err)
	}
	created := lockWorkloadCluster("new-member")
	if err := unstructured.SetNestedField(created.Object, "fresh", "spec", "note"); err != nil {
		t.Fatal(err)
	}
	root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`, created, fresh)
	inner := fake.NewClientBuilder().WithScheme(lockScheme(t)).WithObjects(stale).Build()
	api := &lockRecordingClient{Client: inner}
	results, err := validateAuthored(ctx, api, &trace{}, root, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || !results[0].Passed || !results[1].Passed {
		t.Fatalf("unexpected rows: %+v, want two accepted registrations", results)
	}
	if results[0].File != "WorkloadCluster//new-member" || results[1].File != "WorkloadCluster//old-member" {
		t.Fatalf("unexpected order: %+v, want the name order", results)
	}
	want := []lockWrite{
		{"create", "WorkloadCluster//new-member", true},
		{"create", "WorkloadCluster//new-member", false},
		{"update", "WorkloadCluster//old-member", true},
		{"update", "WorkloadCluster//old-member", false},
	}
	if len(api.writes) != len(want) {
		t.Fatalf("writes %+v, want %+v", api.writes, want)
	}
	for i, write := range api.writes {
		if write != want[i] {
			t.Fatalf("write[%d]=%+v, want %+v (all: %+v)", i, write, want[i], api.writes)
		}
	}
	for _, name := range []string{"new-member", "old-member"} {
		stored := &unstructured.Unstructured{}
		stored.SetAPIVersion("ome.io/v1beta1")
		stored.SetKind("WorkloadCluster")
		if err := api.Get(ctx, client.ObjectKey{Name: name}, stored); err != nil {
			t.Fatalf("accepted %s: %v", name, err)
		}
		if note, _, _ := unstructured.NestedString(stored.Object, "spec", "note"); note != "fresh" {
			t.Fatalf("accepted %s carries %q, want the proposed field", name, note)
		}
	}
}

// lockSplitPlanConfiguration is a webhook configuration whose hook answers
// at the Split plan path.
func lockSplitPlanConfiguration(name, rawURL string) *admissionv1.ValidatingWebhookConfiguration {
	return &admissionv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Webhooks: []admissionv1.ValidatingWebhook{{
			Name:         "splitplan",
			ClientConfig: admissionv1.WebhookClientConfig{URL: &rawURL},
		}},
	}
}

type webhookListClient struct {
	client.Client
	listError error
	lists     int
}

func (reader *webhookListClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if _, ok := list.(*admissionv1.ValidatingWebhookConfigurationList); ok {
		reader.lists++
		return reader.listError
	}
	return reader.Client.List(ctx, list, options...)
}

func TestValidateAuthoredReadsWebhooksOnlyOnTheControlPlane(t *testing.T) {
	readError := errors.New("webhook list failed")
	root := lockAuthoredRoot(t, `{"cluster":"member-a"}`, lockWorkloadCluster("member"))
	for _, role := range []string{"", "control-plane"} {
		writes := &lockRecordingClient{Client: fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()}
		api := &webhookListClient{Client: writes, listError: readError}
		rows, err := validateAuthored(context.Background(), api, &trace{}, root, role)
		if role == "control-plane" {
			if err != readError || api.lists != 1 || rows != nil || len(writes.writes) != 0 {
				t.Fatalf("failed webhook list returned %v, %v after %d lists and %d writes", rows, err, api.lists, len(writes.writes))
			}
		} else if err != nil || api.lists != 0 || len(rows) != 1 || !rows[0].Passed {
			t.Fatalf("member returned %v, %v after %d webhook lists", rows, err, api.lists)
		}
	}
}

func TestValidateAuthoredExpectsHooksByKindAndRole(t *testing.T) {
	ctx := context.Background()
	doubled := "https://127.0.0.1:8443//validate-ome-io-v1beta1-inferenceservice-splitplan"
	cases := []struct {
		name      string
		object    *unstructured.Unstructured
		role      string
		installed bool
		want      bool
	}{
		{"a registration on a member expects no hook", lockWorkloadCluster("member"), "", false, true},
		{"a registration on a control plane expects no hook", lockWorkloadCluster("member"), "control-plane", false, true},
		{"a service on a member expects a hook", lockInferenceService("default", "svc"), "", false, false},
		{"a service on a control plane without the planner expects no hook", lockInferenceService("default", "svc"), "control-plane", false, true},
		{"a service on a control plane with the planner expects a hook", lockInferenceService("default", "svc"), "control-plane", true, false},
		{"a runtime on a member expects a hook", lockServingRuntime("default", "runtime"), "", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`, c.object)
			inner := fake.NewClientBuilder().WithScheme(lockScheme(t))
			if c.installed {
				inner = inner.WithObjects(lockSplitPlanConfiguration("splitplan", doubled))
			}
			results, err := validateAuthored(ctx, inner.Build(), &trace{}, root, c.role)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 1 || results[0].Passed != c.want {
				t.Fatalf("%s: %+v, want passed=%v", c.name, results, c.want)
			}
		})
	}
}

func TestValidateAuthoredNeverStoresServices(t *testing.T) {
	ctx := context.Background()
	root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`,
		lockInferenceService("default", "svc"), lockWorkloadCluster("member"))
	api := fake.NewClientBuilder().WithScheme(lockScheme(t)).Build()
	results, err := validateAuthored(ctx, api, &trace{}, root, "control-plane")
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || !results[0].Passed || !results[1].Passed {
		t.Fatalf("unexpected rows: %+v, want two accepted probes", results)
	}
	stored := &unstructured.Unstructured{}
	stored.SetAPIVersion("ome.io/v1beta1")
	stored.SetKind("InferenceService")
	if err := api.Get(ctx, client.ObjectKey{Namespace: "default", Name: "svc"}, stored); !apierrors.IsNotFound(err) {
		t.Fatalf("an accepted service was stored: %v", err)
	}
	member := &unstructured.Unstructured{}
	member.SetAPIVersion("ome.io/v1beta1")
	member.SetKind("WorkloadCluster")
	if err := api.Get(ctx, client.ObjectKey{Name: "member"}, member); err != nil {
		t.Fatalf("an accepted registration was not stored: %v", err)
	}
}

// lockFailingWriteClient fails stored writes and runs dry runs through.
type lockFailingWriteClient struct {
	client.Client
	err error
}

func (c *lockFailingWriteClient) Create(ctx context.Context, obj client.Object, options ...client.CreateOption) error {
	request := &client.CreateOptions{}
	request.ApplyOptions(options)
	if len(request.DryRun) == 0 {
		return c.err
	}
	return c.Client.Create(ctx, obj, options...)
}

func (c *lockFailingWriteClient) Update(ctx context.Context, obj client.Object, options ...client.UpdateOption) error {
	request := &client.UpdateOptions{}
	request.ApplyOptions(options)
	if len(request.DryRun) == 0 {
		return c.err
	}
	return c.Client.Update(ctx, obj, options...)
}

func TestValidateAuthoredReportsFailedStores(t *testing.T) {
	storeError := errors.New("locked store failure")
	root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`, lockWorkloadCluster("member"))
	for _, operation := range []string{"create", "update"} {
		t.Run(operation, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(lockScheme(t))
			if operation == "update" {
				builder.WithObjects(lockWorkloadCluster("member"))
			}
			api := &lockFailingWriteClient{Client: builder.Build(), err: storeError}
			rows, err := validateAuthored(context.Background(), api, &trace{}, root, "")
			want := "store validated dependency WorkloadCluster//member: locked store failure"
			if rows != nil || !errors.Is(err, storeError) || err.Error() != want {
				t.Fatalf("failed %s returned rows %v, error %v, want the named resource and its storage error", operation, rows, err)
			}
		})
	}
}

// lockQuotaTree is a root of 100 over a grouping, a leaf in the grouping and
// a spare leaf, each with one budget line.
func lockQuotaTree(group, leaf, spare string) []*unstructured.Unstructured {
	quota := func(name, parent string, role v1beta1.AcceleratorQuotaRole, nominal string) *unstructured.Unstructured {
		spec := map[string]any{"role": string(role), "budgets": []any{map[string]any{
			"resourceName": "example.com/accelerator", "resourceFlavor": "flavor-a", "nominal": nominal}}}
		if parent != "" {
			spec["parentRef"] = map[string]any{"name": parent}
		}
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ome.io/v1beta1",
			"kind": "AcceleratorQuota", "metadata": map[string]any{"name": name}, "spec": spec}}
	}
	return []*unstructured.Unstructured{
		quota("root", "", v1beta1.AcceleratorQuotaRoleCohort, "100"),
		quota("group", "root", v1beta1.AcceleratorQuotaRoleCohort, group),
		quota("leaf", "group", v1beta1.AcceleratorQuotaRoleClusterQueue, leaf),
		quota("spare", "root", v1beta1.AcceleratorQuotaRoleClusterQueue, spare),
	}
}

// lockQuotaWebhookClient sends each quota write through the quota webhook's
// handler first, as the private API server does, and records the call.
type lockQuotaWebhookClient struct {
	client.Client
	calls     *trace
	validator *quotawebhook.Validator
}

func (c *lockQuotaWebhookClient) admit(ctx context.Context, obj client.Object, operation admissionapi.Operation, dryRun bool) error {
	raw, err := obj.(*unstructured.Unstructured).MarshalJSON()
	if err != nil {
		return err
	}
	c.calls.calls = append(c.calls.calls, hookCall{Path: quotaValidatorPath, Operation: string(operation), DryRun: dryRun})
	answer := c.validator.Handle(ctx, admission.Request{AdmissionRequest: admissionapi.AdmissionRequest{
		Operation: operation, Name: obj.GetName(), Object: runtime.RawExtension{Raw: raw}}})
	if !answer.Allowed {
		return errors.New(answer.Result.Message)
	}
	return nil
}

func (c *lockQuotaWebhookClient) Create(ctx context.Context, obj client.Object, options ...client.CreateOption) error {
	request := &client.CreateOptions{}
	request.ApplyOptions(options)
	if err := c.admit(ctx, obj, admissionapi.Create, len(request.DryRun) > 0); err != nil {
		return err
	}
	return c.Client.Create(ctx, obj, options...)
}

func (c *lockQuotaWebhookClient) Update(ctx context.Context, obj client.Object, options ...client.UpdateOption) error {
	request := &client.UpdateOptions{}
	request.ApplyOptions(options)
	if err := c.admit(ctx, obj, admissionapi.Update, len(request.DryRun) > 0); err != nil {
		return err
	}
	return c.Client.Update(ctx, obj, options...)
}

// The stored tree is a grouping of 60 holding a leaf of 60, and a spare of
// 40. Moving 10 from the spare to the grouping is refused for the grouping
// and its leaf until the spare is stored, and admitted in the next round. An
// overrun is refused in every round and leaves the stored tree as it was.
func TestValidateAuthoredRetriesRefusedQuotas(t *testing.T) {
	cases := []struct {
		name, spare string
		refused     map[string]string
		stored      map[string]string
	}{
		{name: "a budget move", spare: "30", stored: map[string]string{"group": "70", "leaf": "70", "spare": "30"}},
		{name: "an overrun", spare: "40", refused: map[string]string{
			"AcceleratorQuota//group": "root: budget example.com/accelerator on flavor-a is 100 but its children total 110",
			"AcceleratorQuota//leaf":  "group: budget example.com/accelerator on flavor-a is 60 but its children total 70",
		}, stored: map[string]string{"group": "60", "leaf": "60"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scheme := lockScheme(t)
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			var stored []client.Object
			for _, obj := range lockQuotaTree("60", "60", "40") {
				stored = append(stored, obj)
			}
			inner := fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored...).Build()
			calls := &trace{}
			api := &lockQuotaWebhookClient{Client: inner, calls: calls, validator: &quotawebhook.Validator{
				Client: inner, Decoder: admission.NewDecoder(scheme),
				Options: tree.Options{RootName: v1beta1.AcceleratorQuotaRootName}}}
			root := lockAuthoredRoot(t, `{"cluster":"lock-a"}`, lockQuotaTree("70", "70", c.spare)...)
			results, err := validateAuthored(context.Background(), api, calls, root, "")
			if err != nil || len(results) != 4 {
				t.Fatalf("rows %+v, error %v, want one row for each quota", results, err)
			}
			for _, row := range results {
				want, refused := c.refused[row.File]
				if refused == row.Passed || !strings.Contains(row.Error, want) {
					t.Fatalf("%+v, want refused=%v with %q", row, refused, want)
				}
			}
			for name, want := range c.stored {
				quota := &v1beta1.AcceleratorQuota{}
				if err := inner.Get(context.Background(), client.ObjectKey{Name: name}, quota); err != nil {
					t.Fatal(err)
				}
				if got := quota.Spec.Budgets[0].Nominal.String(); got != want {
					t.Fatalf("stored %s holds %s, want %s", name, got, want)
				}
			}
		})
	}
}

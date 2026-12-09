package kindutil

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/managercache"
)

// The KIND manager caches pods as the production manager does: only pods
// carrying the ome.io/inferenceservice label key, and none of their
// managedFields. A controller that reads what production never caches
// therefore fails in the KIND suites too.
func TestManagerOptions_CacheIsTheManagersCache(t *testing.T) {
	got, err := managerOptions(BaseScheme())
	if err != nil {
		t.Fatal(err)
	}
	want, err := managercache.Options()
	if err != nil {
		t.Fatal(err)
	}
	if g, w := podCacheSelector(t, got.Cache), podCacheSelector(t, want); g != w {
		t.Fatalf("pod cache selector = %q, want the manager's %q", g, w)
	}
	if got.Cache.DefaultTransform == nil {
		t.Fatal("the cache keeps every object whole; the manager drops managedFields")
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:          "example",
		ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate}},
	}}
	cached, err := got.Cache.DefaultTransform(pod)
	if err != nil {
		t.Fatal(err)
	}
	if fields := cached.(*corev1.Pod).ManagedFields; len(fields) != 0 {
		t.Fatalf("a cached pod keeps %d managedFields entries, want none", len(fields))
	}
}

// podCacheSelector is the label selector of the pod entry in opts, as a string.
func podCacheSelector(t *testing.T, opts cache.Options) string {
	t.Helper()
	for object, byObject := range opts.ByObject {
		if _, ok := object.(*corev1.Pod); ok && byObject.Label != nil {
			return byObject.Label.String()
		}
	}
	t.Fatal("the cache holds every pod in the cluster; the manager holds only pods with the ome.io/inferenceservice label key")
	return ""
}

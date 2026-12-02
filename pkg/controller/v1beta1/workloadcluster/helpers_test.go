package workloadcluster

import (
	"context"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Cluster tests share registrations and reconciliation fixtures.

func wcWithSecret(name string) *v1beta1.WorkloadCluster {
	return &v1beta1.WorkloadCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
		Spec: v1beta1.WorkloadClusterSpec{ClusterSource: v1beta1.ClusterConnectionSource{
			KubeConfig: &v1beta1.KubeConfigSource{SecretRef: corev1.SecretReference{Name: "kc", Namespace: "ome-system"}, Key: "kubeconfig"},
		}},
	}
}

// validKubeconfig is a minimal, parseable kubeconfig that also passes
// validateRESTConfig (no exec/token-file/insecure) so a reconcile gets past the
// BadKubeConfig gate and reaches the injected Probe.
const validKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    certificate-authority-data: ZHVtbXk=
contexts:
- name: ctx
  context: {cluster: c, user: u}
current-context: ctx
users:
- name: u
  user:
    token: abc123
`

func kcSecret(data string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "kc", Namespace: "ome-system"},
		Data:       map[string][]byte{"kubeconfig": []byte(data)},
	}
}

func newReconciler(t *testing.T, s *runtime.Scheme, probe func(context.Context, []byte) error, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithScheme(s), fakeclient.WithObjects(objs...), fakeclient.WithStatusSubresource(&v1beta1.WorkloadCluster{}))
	return &Reconciler{Client: c, Log: log.Log, Probe: probe}, c
}

// Cluster tests share connection fixtures.

// stubClient is a minimal SelectivelyCachingClient sentinel for identity checks.
type stubClient struct {
	SelectivelyCachingClient
	id string
}

func newTestManager() (*Manager, *[]string) {
	var canceled []string
	m := NewManager(runtime.NewScheme())
	m.newClient = func(_ context.Context, raw []byte, _ *runtime.Scheme) (SelectivelyCachingClient, context.CancelFunc, error) {
		id := string(raw)
		return &stubClient{id: id}, func() { canceled = append(canceled, id) }, nil
	}
	return m, &canceled
}

// Cache tests identify InferenceService objects by their group and kind.

// --- CacheOptions -----------------------------------------------------------

func isvcGK() schema.GroupKind {
	return schema.GroupKind{Group: "ome.io", Kind: "InferenceService"}
}

// Cluster tests share member clients.

// readCalls counts the Gets and Lists one half of a split client served.
type readCalls struct {
	gets, lists *fakeclient.Calls
}

// recordingClient layers read counters over base and answers every Get and
// List with success and no object: these tests only ask which half served a
// read. Watch and the writes still reach base.
func recordingClient(t *testing.T, base client.WithWatch) (client.WithWatch, readCalls) {
	t.Helper()
	calls := readCalls{gets: fakeclient.CountingVerb(fakeclient.Get), lists: fakeclient.CountingVerb(fakeclient.List)}
	return fakeclient.Wrap(t, base, calls.gets, calls.lists, fakeclient.WithInterceptors(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return nil
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return nil
		},
	})), calls
}

type recordingReader struct {
	getCalls  int
	listCalls int
}

func (r *recordingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	r.getCalls++
	return nil
}

func (r *recordingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	r.listCalls++
	return nil
}

// newCachedTestClient builds a selectivelyCachingClient over recording halves,
// caching isvcGK() — the kind the remote cache holds in production
// (cmd/manager) and in the integration suites alike — and reporting the cache
// as already synced.
func newCachedTestClient(t *testing.T, cacheCtx context.Context) (*selectivelyCachingClient, readCalls, *recordingReader) {
	t.Helper()
	direct, directReads := recordingClient(t, fakeclient.New(t))
	cached := &recordingReader{}
	var synced atomic.Bool
	synced.Store(true)
	return &selectivelyCachingClient{
		WithWatch:    direct,
		cachedReader: cached,
		cacheCtx:     cacheCtx,
		scheme:       fakeclient.Scheme(t),
		cachedKinds:  sets.New(isvcGK()),
		synced:       &synced,
	}, directReads, cached
}

// Member watch tests select objects by their origin label.

// originResolver is a test resolver: it accepts objects carrying a non-empty
// "origin" label and maps them to their own namespace/name (mirroring how the
// real derived-ISVC resolver works), and rejects the rest.
func originResolver(obj client.Object) (types.NamespacedName, bool) {
	if obj == nil || obj.GetLabels()["origin"] == "" {
		return types.NamespacedName{}, false
	}
	return types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}, true
}

package workloadcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestDirectClientBypassesInformerReads(t *testing.T) {
	for _, tt := range []struct {
		name string
		wrap func(client.WithWatch, client.Reader) SelectivelyCachingClient
		want bool
	}{
		{name: "uncached transport", wrap: func(c client.WithWatch, _ client.Reader) SelectivelyCachingClient { return NewNeverCachingClient(c) }, want: true},
		{name: "selectively cached transport", wrap: func(c client.WithWatch, cached client.Reader) SelectivelyCachingClient {
			return &selectivelyCachingClient{WithWatch: c, cachedReader: cached}
		}, want: true},
		{name: "nil transport", wrap: func(client.WithWatch, client.Reader) SelectivelyCachingClient { return NewNeverCachingClient(nil) }},
		{name: "unsupported wrapper", wrap: func(c client.WithWatch, _ client.Reader) SelectivelyCachingClient {
			return struct{ SelectivelyCachingClient }{NewNeverCachingClient(c)}
		}},
		{name: "nil client", wrap: func(client.WithWatch, client.Reader) SelectivelyCachingClient { return nil }},
		{name: "nil direct wrapper", wrap: func(client.WithWatch, client.Reader) SelectivelyCachingClient { return (*neverCachingClient)(nil) }},
		{name: "nil cached wrapper", wrap: func(client.WithWatch, client.Reader) SelectivelyCachingClient {
			return (*selectivelyCachingClient)(nil)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			direct, directReads := recordingClient(t, fakeclient.New(t))
			cached := &recordingReader{}
			got, ok := DirectClient(tt.wrap(direct, cached))
			if diff := cmp.Diff(tt.want, ok); diff != "" {
				t.Fatalf("available (-want +got):\n%s", diff)
			}
			if !ok {
				if got != nil {
					t.Fatal("unverified transport returned a client")
				}
				return
			}
			if err := got.Get(t.Context(), client.ObjectKey{Name: "service-a"}, &v1beta1.InferenceService{}); err != nil {
				t.Fatal(err)
			}
			if err := got.List(t.Context(), &corev1.PodList{}); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff([4]int{1, 1, 0, 0}, [4]int{directReads.gets.Count(), directReads.lists.Count(), cached.getCalls, cached.listCalls}); diff != "" {
				t.Errorf("direct and cached read counts (-want +got):\n%s", diff)
			}
		})
	}
}

// blockingReader parks inside the cached read until its context ends, standing
// in for controller-runtime's WaitForCacheSync on an informer that can never
// sync. It signals entry so a test can tear the cache down at exactly the
// moment a read is in flight.
type blockingReader struct {
	entered chan struct{}
	once    sync.Once
}

func (r *blockingReader) enter() {
	r.once.Do(func() { close(r.entered) })
}

func (r *blockingReader) Get(ctx context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	r.enter()
	<-ctx.Done()
	return ctx.Err()
}

func (r *blockingReader) List(ctx context.Context, _ client.ObjectList, _ ...client.ListOption) error {
	r.enter()
	<-ctx.Done()
	return ctx.Err()
}

func TestNeverCachingClient_NoCacheHandler(t *testing.T) {
	fc := fakeclient.New(t)
	c := NewNeverCachingClient(fc)
	if _, err := c.AddCacheEventHandler(context.Background(), &corev1.Pod{}, nil); err == nil {
		t.Errorf("AddCacheEventHandler on NeverCachingClient: got nil error, want error")
	}
}

// NewSelectivelyCachingClient must refuse to cache Pods before any cluster
// contact: a cluster-wide Pod informer is exactly the OOM the remote cache
// guards against. The guard returns before cache.New, so a nil restConfig
// proves it short-circuits.
func TestNewSelectivelyCachingClient_RejectsPodKind(t *testing.T) {
	podGK := schema.GroupKind{Group: "", Kind: "Pod"}
	_, err := NewSelectivelyCachingClient(
		context.Background(),
		(*rest.Config)(nil),
		fakeclient.New(t),
		nil,
		sets.New(podGK),
		nil,
		nil,
		time.Second,
	)
	if err == nil {
		t.Fatalf("NewSelectivelyCachingClient with Pod in cachedKinds: got nil error, want rejection")
	}
}

func TestSelectivelyCachingClient_MetadataOnlyReadsBypassCache(t *testing.T) {
	direct, directReads := recordingClient(t, fakeclient.New(t))
	cached := &recordingReader{}
	metadataGK := schema.GroupKind{Group: "ome.io", Kind: "InferenceService"}
	var synced atomic.Bool
	synced.Store(true)
	c := &selectivelyCachingClient{
		WithWatch:    direct,
		cachedReader: cached,
		cachedKinds:  sets.New(metadataGK),
		synced:       &synced,
	}

	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(metadataGK.WithVersion("v1beta1"))
	if err := c.Get(context.Background(), client.ObjectKey{Name: "example"}, metadata); err != nil {
		t.Fatalf("Get PartialObjectMetadata: %v", err)
	}

	metadataList := &metav1.PartialObjectMetadataList{}
	metadataList.SetGroupVersionKind(metadataGK.WithVersion("v1beta1").GroupVersion().WithKind("InferenceServiceList"))
	if err := c.List(context.Background(), metadataList); err != nil {
		t.Fatalf("List PartialObjectMetadataList: %v", err)
	}

	if directReads.gets.Count() != 1 || directReads.lists.Count() != 1 {
		t.Fatalf("direct metadata reads: got Get=%d List=%d, want Get=1 List=1", directReads.gets.Count(), directReads.lists.Count())
	}
	if cached.getCalls != 0 || cached.listCalls != 0 {
		t.Fatalf("cached metadata reads: got Get=%d List=%d, want Get=0 List=0", cached.getCalls, cached.listCalls)
	}
}

// A stopped cache must not return stale state or start a network read.
func TestSelectivelyCachingClient_StoppedCacheIsUnavailable(t *testing.T) {
	cacheCtx, stopCache := context.WithCancel(t.Context())
	c, directReads, cached := newCachedTestClient(t, cacheCtx)
	stopCache()
	if err := c.Get(t.Context(), client.ObjectKey{Name: "example"}, &v1beta1.InferenceService{}); !errors.Is(err, ErrMemberCacheUnavailable) {
		t.Fatalf("Get on stopped cache: %v", err)
	}
	if err := c.List(t.Context(), &v1beta1.InferenceServiceList{}); !errors.Is(err, ErrMemberCacheUnavailable) {
		t.Fatalf("List on stopped cache: %v", err)
	}
	if directReads.gets.Count()+directReads.lists.Count()+cached.getCalls+cached.listCalls != 0 {
		t.Fatal("unavailable cache must not read from either client")
	}
}

// While the cache is live the cached reader still serves the read — the
// teardown guard must not quietly turn every cached read into a direct one.
func TestSelectivelyCachingClient_LiveCacheReadsUseCache(t *testing.T) {
	c, directReads, cached := newCachedTestClient(t, context.Background())

	if err := c.Get(context.Background(), client.ObjectKey{Name: "example"}, &v1beta1.InferenceService{}); err != nil {
		t.Fatalf("Get on live cache: %v", err)
	}
	if err := c.List(context.Background(), &v1beta1.InferenceServiceList{}); err != nil {
		t.Fatalf("List on live cache: %v", err)
	}

	if cached.getCalls != 1 || cached.listCalls != 1 {
		t.Fatalf("cached reads on live cache: got Get=%d List=%d, want Get=1 List=1", cached.getCalls, cached.listCalls)
	}
	if directReads.gets.Count() != 0 || directReads.lists.Count() != 0 {
		t.Fatalf("direct reads on live cache: got Get=%d List=%d, want Get=0 List=0", directReads.gets.Count(), directReads.lists.Count())
	}
}

// Teardown releases in-flight reads without falling back to network requests.
func TestSelectivelyCachingClient_CacheTeardownReleasesInFlightRead(t *testing.T) {
	cacheCtx, stopCache := context.WithCancel(context.Background())
	direct, directReads := recordingClient(t, fakeclient.New(t))
	blocking := &blockingReader{entered: make(chan struct{})}
	var synced atomic.Bool
	synced.Store(true)
	c := &selectivelyCachingClient{
		WithWatch:    direct,
		cachedReader: blocking,
		cacheCtx:     cacheCtx,
		scheme:       fakeclient.Scheme(t),
		cachedKinds:  sets.New(isvcGK()),
		synced:       &synced,
	}

	done := make(chan error, 1)
	go func() {
		done <- c.Get(context.Background(), client.ObjectKey{Name: "example"}, &v1beta1.InferenceService{})
	}()

	<-blocking.entered
	stopCache() // Disconnect lands while the read is parked inside the cache.

	select {
	case err := <-done:
		if !errors.Is(err, ErrMemberCacheUnavailable) {
			t.Fatalf("in-flight read after cache teardown: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight cached read did not return after the cache was torn down")
	}
	if directReads.gets.Count() != 0 {
		t.Fatalf("direct Get after teardown: got %d, want 0", directReads.gets.Count())
	}
}

// Registering a watch handler on a torn-down cache must report an error rather
// than block in GetInformer, which reaches the same lazily-created-informer
// path as a cached read.
func TestSelectivelyCachingClient_AddCacheEventHandlerOnStoppedCache(t *testing.T) {
	cacheCtx, stopCache := context.WithCancel(context.Background())
	c, _, _ := newCachedTestClient(t, cacheCtx)
	stopCache()

	if _, err := c.AddCacheEventHandler(context.Background(), &v1beta1.InferenceService{}, nil); err == nil {
		t.Fatal("AddCacheEventHandler on a stopped cache: got nil error, want error")
	}
}

// Member informers read objects and report later changes.

// The API serves LIST/WATCH but rejects individual GETs. Informer reads must
// still find shared runtimes and services without placement ownership labels.
func TestMemberInformersReadAndObserveChanges(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(fmt.Sprintf("runtimeDenied=%t", blocked), func(t *testing.T) {

			resources := []metav1.APIResource{
				{Name: "inferenceservices", Kind: "InferenceService", Namespaced: true, Verbs: []string{"get", "list", "watch"}},
				{Name: "servingruntimes", Kind: "ServingRuntime", Namespaced: true, Verbs: []string{"get", "list", "watch"}},
				{Name: "clusterservingruntimes", Kind: "ClusterServingRuntime", Verbs: []string{"get", "list", "watch"}},
			}
			s := fakeclient.Scheme(t)
			kinds := sets.New[schema.GroupKind]()
			objects := make(map[string]client.Object)
			events := make(map[string]chan watch.Event)
			for _, resource := range resources {
				gvk := v1beta1.SchemeGroupVersion.WithKind(resource.Kind)
				kinds.Insert(gvk.GroupKind())
				obj, err := s.New(gvk)
				require.NoError(t, err)
				member := obj.(client.Object)
				member.GetObjectKind().SetGroupVersionKind(gvk)
				member.SetName("shared")
				member.SetResourceVersion("1")
				if resource.Namespaced {
					member.SetNamespace("team-a")
				}
				objects[resource.Name] = member
				events[resource.Name] = make(chan watch.Event, 1)
			}
			var individualGets, watches atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				encoder := json.NewEncoder(w)
				switch r.URL.Path {
				case "/api":
					_ = encoder.Encode(&metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions", APIVersion: "v1"}})
					return
				case "/apis":
					version := metav1.GroupVersionForDiscovery{GroupVersion: "ome.io/v1beta1", Version: "v1beta1"}
					_ = encoder.Encode(&metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}, Groups: []metav1.APIGroup{{Name: "ome.io", Versions: []metav1.GroupVersionForDiscovery{version}, PreferredVersion: version}}})
					return
				case "/apis/ome.io/v1beta1":
					_ = encoder.Encode(&metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: "ome.io/v1beta1", APIResources: resources})
					return
				}
				// Only ome.io API paths can read ome.io objects. Any local process can
				// dial this ephemeral port, so requests to other paths are not counted.
				resource, omeAPI := strings.CutPrefix(r.URL.Path, "/apis/ome.io/v1beta1/")
				if !omeAPI {
					http.NotFound(w, r)
					return
				}
				obj, ok := objects[resource]
				if !ok {
					individualGets.Add(1)
					http.Error(w, "individual GET is unavailable", http.StatusServiceUnavailable)
					return
				}
				if blocked && resource == "servingruntimes" {
					http.Error(w, "runtime watch denied", http.StatusForbidden)
					return
				}
				if r.URL.Query().Get("labelSelector") != "" {
					t.Error("shared objects must not be excluded by an ownership selector")
				}
				if r.URL.Query().Get("watch") != "true" {
					_ = encoder.Encode(map[string]any{"apiVersion": "ome.io/v1beta1", "kind": obj.GetObjectKind().GroupVersionKind().Kind + "List", "metadata": map[string]string{"resourceVersion": "1"}, "items": []client.Object{obj}})
					return
				}
				watches.Add(1)
				if r.URL.Query().Get("sendInitialEvents") == "true" {
					_ = encoder.Encode(watchEvent(watch.Added, obj))
					bookmark := obj.DeepCopyObject().(client.Object)
					bookmark.SetAnnotations(map[string]string{"k8s.io/initial-events-end": "true"})
					_ = encoder.Encode(watchEvent(watch.Bookmark, bookmark))
				}
				w.(http.Flusher).Flush()
				for {
					select {
					case <-r.Context().Done():
						return
					case event := <-events[resource]:
						if err := encoder.Encode(watchEvent(event.Type, event.Object)); err != nil {
							return
						}
						w.(http.Flusher).Flush()
					}
				}
			}))
			t.Cleanup(server.Close)
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			config := &rest.Config{Host: server.URL, Timeout: 250 * time.Millisecond}
			apiClient, err := client.NewWithWatch(config, client.Options{Scheme: s})
			require.NoError(t, err)
			direct, directReads := recordingClient(t, apiClient)
			syncTimeout := 10 * time.Second
			if blocked {
				syncTimeout = time.Second
			}
			c, err := NewSelectivelyCachingClient(ctx, config, direct, s, kinds, nil, nil, syncTimeout)
			if blocked {
				require.ErrorContains(t, err, "synchronizing remote cache")
				require.Nil(t, c, "one unavailable kind must prevent connection publication")
				return
			}
			require.NoError(t, err)

			// A watch must survive the configured deadline for ordinary requests.
			time.Sleep(3 * config.Timeout)
			require.Equal(t, int32(len(resources)), watches.Load())
			for resource, obj := range objects {
				got := obj.DeepCopyObject().(client.Object)
				require.Eventually(t, func() bool { return c.Get(t.Context(), client.ObjectKeyFromObject(obj), got) == nil }, 5*time.Second, time.Millisecond)
				require.Equal(t, "1", got.GetResourceVersion())
				list, err := s.New(obj.GetObjectKind().GroupVersionKind().GroupVersion().WithKind(obj.GetObjectKind().GroupVersionKind().Kind + "List"))
				require.NoError(t, err)
				require.NoError(t, c.List(t.Context(), list.(client.ObjectList)))

				updated := obj.DeepCopyObject().(client.Object)
				updated.SetResourceVersion("2")
				updated.SetLabels(map[string]string{"revision": "new"})
				events[resource] <- watch.Event{Type: watch.Modified, Object: updated}
				require.Eventually(t, func() bool {
					return c.Get(t.Context(), client.ObjectKeyFromObject(obj), got) == nil && got.GetLabels()["revision"] == "new"
				}, 5*time.Second, time.Millisecond)
				events[resource] <- watch.Event{Type: watch.Deleted, Object: updated}
				require.Eventually(t, func() bool {
					return apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(obj), got))
				}, 5*time.Second, time.Millisecond)
			}
			cancel()
			require.ErrorIs(t, c.Get(t.Context(), client.ObjectKey{}, &v1beta1.InferenceService{}), ErrMemberCacheUnavailable)
			require.Zero(t, individualGets.Load())
			require.Zero(t, directReads.gets.Count()+directReads.lists.Count())

		})
	}
}

func watchEvent(eventType watch.EventType, object runtime.Object) map[string]any {
	return map[string]any{"type": eventType, "object": object}
}

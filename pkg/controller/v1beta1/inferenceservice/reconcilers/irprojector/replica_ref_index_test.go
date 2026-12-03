package irprojector

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// An empty engine name builds a service with an inline engine.
func referencingService(name, ns, engine, decoder, router string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	if engine == "" {
		isvc.Spec.Engine = &v1beta1.EngineSpec{}
		return isvc
	}
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{engine}}
	if decoder != "" {
		isvc.Spec.ReplicaRefs.Decoder = []string{decoder}
	}
	if router != "" {
		isvc.Spec.ReplicaRefs.Router = []string{router}
	}
	return isvc
}

func TestReplicaRefIndexExtractor(t *testing.T) {
	withoutEngine := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a"},
		Spec:       v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Router: []string{"router-r"}}},
	}
	for _, tc := range []struct {
		name string
		obj  client.Object
		want []string
	}{
		{"engine and router refs", referencingService("svc", "team-a", "pool-a", "", "router-r"), []string{"pool-a", "router-r"}},
		{"one replica named by two roles", referencingService("svc", "team-a", "pool-a", "pool-a", ""), []string{"pool-a"}},
		{"inline service", referencingService("svc", "team-a", "", "", ""), nil},
		{"replicaRefs without an engine is not in effect", withoutEngine, nil},
		{"not a service", &corev1.Pod{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ReplicaRefIndexExtractor(tc.obj); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("ReplicaRefIndexExtractor = %v, want %v", got, tc.want)
			}
		})
	}
}

// countingIndexer records IndexField calls and fails them on demand.
type countingIndexer struct {
	calls  int
	fields []string
	err    error
}

func (c *countingIndexer) IndexField(_ context.Context, _ client.Object, field string, _ client.IndexerFunc) error {
	c.calls++
	c.fields = append(c.fields, field)
	return c.err
}

// Each cache needs one successful registration, in either controller setup order.
func TestEnsureReplicaRefIndex_Once(t *testing.T) {
	ctx := context.Background()
	first := &countingIndexer{}
	for i := 0; i < 2; i++ {
		if err := EnsureReplicaRefIndex(ctx, first); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}
	if first.calls != 1 || first.fields[0] != ReplicaRefIndexField {
		t.Fatalf("same indexer twice: IndexField calls = %d on %v, want one on %s", first.calls, first.fields, ReplicaRefIndexField)
	}

	second := &countingIndexer{}
	if err := EnsureReplicaRefIndex(ctx, second); err != nil {
		t.Fatalf("distinct indexer: %v", err)
	}
	if second.calls != 1 {
		t.Fatalf("distinct indexer: IndexField calls = %d, want 1", second.calls)
	}

	failing := &countingIndexer{err: errors.New("cache started")}
	if err := EnsureReplicaRefIndex(ctx, failing); err == nil || !errors.Is(err, failing.err) {
		t.Fatalf("failed registration must surface the indexer's error, got %v", err)
	}
	failing.err = nil
	if err := EnsureReplicaRefIndex(ctx, failing); err != nil {
		t.Fatalf("retry after a failure: %v", err)
	}
	if failing.calls != 2 {
		t.Fatalf("failed registration must not count as done: IndexField calls = %d, want 2", failing.calls)
	}
}

func composerNames(composers []v1beta1.InferenceService) []string {
	names := make([]string, 0, len(composers))
	for i := range composers {
		names = append(names, composers[i].Name)
	}
	sort.Strings(names)
	return names
}

// ComposersOf answers through the index, scoped to the replica's namespace.
func TestComposersOf(t *testing.T) {
	ctx := context.Background()
	c := fakeclient.New(t,
		fakeclient.WithIndex(&v1beta1.InferenceService{}, ReplicaRefIndexField, ReplicaRefIndexExtractor),
		fakeclient.WithObjects(
			referencingService("svc", "team-a", "pool-a", "", "router-r"),
			referencingService("other", "team-a", "pool-b", "", ""),
			referencingService("racing", "team-a", "pool-c", "pool-b", ""),
			referencingService("elsewhere", "team-b", "pool-a", "", ""),
			referencingService("inline", "team-a", "", "", ""),
		))
	for _, tc := range []struct {
		name, ns, replica string
		want              []string
	}{
		{"one composer", "team-a", "pool-a", []string{"svc"}},
		{"router reference counts", "team-a", "router-r", []string{"svc"}},
		{"two composers past admission", "team-a", "pool-b", []string{"other", "racing"}},
		{"another namespace does not count", "team-b", "pool-b", []string{}},
		{"replica nobody names", "team-a", "pool-d", []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ComposersOf(ctx, c, tc.ns, tc.replica)
			if err != nil {
				t.Fatalf("ComposersOf: %v", err)
			}
			if names := composerNames(got); !reflect.DeepEqual(names, tc.want) {
				t.Errorf("ComposersOf(%s/%s) = %v, want %v", tc.ns, tc.replica, names, tc.want)
			}
		})
	}

	unindexed := fakeclient.New(t)
	if _, err := ComposersOf(ctx, unindexed, "team-a", "pool-a"); err == nil {
		t.Fatal("a reader without the index must fail the lookup, not answer with nothing")
	}
}

func TestOnlyTheRecreatedServiceMayOwnTheBackend(t *testing.T) {
	previous := referencingService("service", "team-a", "pool-a", "", "")
	previous.UID = "first"
	current := previous.DeepCopy()
	current.UID = "second"
	live := fakeclient.New(t, fakeclient.WithObjects(current))
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: current.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	for _, service := range []*v1beta1.InferenceService{previous, current} {
		allowed, err := CanOwnRevisionServices(t.Context(), live, service, v1beta1.EngineComponent, replica)
		want := service.UID == current.UID
		if err != nil || allowed != want {
			t.Errorf("service UID %q may own the backend = %t, want %t (error %v)", service.UID, allowed, want, err)
		}
	}
}

package replay

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

// TestLaggedClientSeparatesTheTwoReaders pins the stale pass: the cached
// client serves the objects as they stood when the snapshot closed, the
// live reader beside it stays current, and a write through the cached
// client reaches the apiserver.
func TestLaggedClientSeparatesTheTwoReaders(t *testing.T) {
	const ready = `
scenario: ready-pod
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
    events:
      - ctrl.staleRead: {}
`
	ctx := context.Background()
	d := mustDriver(t, ready)
	if !d.usesStaleReads || d.staleCache == nil {
		t.Fatal("a scenario naming ctrl.staleRead snapshots the cluster from the start")
	}
	name := d.podName(PodRef{Index: 0})
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	if err := d.patchPod(ctx, name, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed }); err != nil {
		t.Fatal(err)
	}
	detail, err := applyStaleRead(ctx, d, TimelineEvent{ID: "ctrl.staleRead"})
	if err != nil || detail != "cache=initial" {
		t.Fatalf("stage: (%q, %v)", detail, err)
	}
	cached, live := d.cachedClient(), d.cli
	t.Run("snapshot reuses the listed pod", func(t *testing.T) {
		d.reads.CompareWithStore(t)
		defer d.reads.BeginPass()()
		if err := cached.List(ctx, &corev1.PodList{}); err != nil {
			t.Fatal(err)
		}
		if err := cached.Get(ctx, key, &corev1.Pod{}); err != nil {
			t.Fatal(err)
		}
	})
	stale, fresh := &corev1.Pod{}, &corev1.Pod{}
	if err := cached.Get(ctx, key, stale); err != nil {
		t.Fatal(err)
	}
	if err := live.Get(ctx, key, fresh); err != nil {
		t.Fatal(err)
	}
	if stale.Status.Phase != corev1.PodRunning || fresh.Status.Phase != corev1.PodFailed {
		t.Fatalf("the cache must lag the live reader: cached=%s live=%s", stale.Status.Phase, fresh.Status.Phase)
	}
	pods := &corev1.PodList{}
	if err := cached.List(ctx, pods, client.InNamespace(d.opts.Namespace)); err != nil || len(pods.Items) != 1 || pods.Items[0].Status.Phase != corev1.PodRunning {
		t.Fatalf("a cached list serves the snapshot: err=%v pods=%+v", err, pods.Items)
	}
	fresh.Labels["edited"] = "live"
	if err := cached.Update(ctx, fresh); err != nil {
		t.Fatalf("a write through the cached client reaches the apiserver: %v", err)
	}
	after := &corev1.Pod{}
	if err := live.Get(ctx, key, after); err != nil || after.Labels["edited"] != "live" {
		t.Fatalf("the write must land live: err=%v labels=%v", err, after.Labels)
	}
	if err := refreshStaleCacheAndClear(ctx, d); err != nil {
		t.Fatal(err)
	}
	if _, lagged := d.cachedClient().(*laggedClient); lagged {
		t.Fatal("outside a stale pass the cache is the apiserver itself")
	}
	if detail, err := applyStaleRead(ctx, d, TimelineEvent{ID: "ctrl.staleRead"}); err != nil || detail != "cache=end-of-tick-1" {
		t.Fatalf("the detail names the tick the snapshot closed: (%q, %v)", detail, err)
	}
	if err := cached.Get(ctx, key, stale); err != nil || stale.Status.Phase != corev1.PodRunning {
		t.Fatalf("a staged client keeps its own snapshot: %v %s", err, stale.Status.Phase)
	}
	if _, err := applyStaleRead(ctx, d, TimelineEvent{ID: "ctrl.staleRead", Variant: "deep"}); err == nil || !strings.Contains(err.Error(), "no variant") {
		t.Fatalf("the event takes no variant: %v", err)
	}
}

func refreshStaleCacheAndClear(ctx context.Context, d *driver) error {
	d.stalePass = false
	return d.refreshStaleCache(ctx, 1)
}

// TestScenarioWithoutStaleReadsTakesNoSnapshot keeps the cost where the
// capability is used: a scenario that never stages a stale read never
// copies the cluster.
func TestScenarioWithoutStaleReadsTakesNoSnapshot(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	if d.usesStaleReads || d.staleCache != nil {
		t.Fatal("no stale read staged, no snapshot taken")
	}
	if _, err := applyStaleRead(context.Background(), d, TimelineEvent{ID: "ctrl.staleRead"}); err == nil {
		t.Fatal("a stale read with no snapshot behind it fails the run")
	}
}

// A list snapshot copies objects of each supported kind.

// TestListItemsCopiesEachSupportedKind checks empty lists and independent copies in input order.
func TestListItemsCopiesEachSupportedKind(t *testing.T) {
	for _, test := range []struct {
		name string
		list client.ObjectList
		item client.Object
	}{
		{"pods", &corev1.PodList{}, &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}}},
		{"endpoint slices", &discoveryv1.EndpointSliceList{}, &discoveryv1.EndpointSlice{AddressType: discoveryv1.AddressTypeIPv4}},
		{"services", &corev1.ServiceList{}, &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"role": "worker"}}}},
		{"config maps", &corev1.ConfigMapList{}, &corev1.ConfigMap{Data: map[string]string{"mode": "active"}}},
		{"nodes", &corev1.NodeList{}, &corev1.Node{Spec: corev1.NodeSpec{Unschedulable: true}}},
		{"controller revisions", &appsv1.ControllerRevisionList{}, &appsv1.ControllerRevision{
			Revision: 2,
			Data:     runtime.RawExtension{Raw: []byte(`{"workerSize":2}`)},
		}},
		{"pod groups", &schedulingv1alpha1.PodGroupList{}, &schedulingv1alpha1.PodGroup{Spec: schedulingv1alpha1.PodGroupSpec{MinMember: 2}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			requireNilListItems(t, test.list)
			require.NoError(t, meta.SetList(test.list, []runtime.Object{}))
			requireNilListItems(t, test.list)
			requireIndependentListItems(t, test.list, test.item)
		})
	}
}

// requireNilListItems checks that an empty list returns a nil slice.
func requireNilListItems(t *testing.T, list client.ObjectList) {
	t.Helper()
	items, err := listItems(list)
	require.NoError(t, err)
	require.Nil(t, items)
}

// requireIndependentListItems checks that editing a copy preserves the input and the other copies.
func requireIndependentListItems(t *testing.T, list client.ObjectList, item client.Object) {
	t.Helper()
	item.SetName("b")
	item.SetUID("object-b")
	item.SetResourceVersion("23")
	item.SetLabels(map[string]string{"version": "two"})
	other := item.DeepCopyObject()
	item.SetName("a")
	item.SetUID("object-a")
	item.SetResourceVersion("17")
	item.GetLabels()["version"] = "one"
	want := []runtime.Object{other, item, item}
	require.NoError(t, meta.SetList(list, want))
	before := list.DeepCopyObject()

	items, err := listItems(list)
	require.NoError(t, err)
	require.Len(t, items, len(want))
	for index, object := range items {
		require.Equal(t, want[index], object)
		object.GetLabels()["version"] = "changed"
	}
	require.Equal(t, before, list)
}

// TestListItemsNamesUnsupportedTypes checks the result and error for lists outside the snapshot.
func TestListItemsNamesUnsupportedTypes(t *testing.T) {
	for _, test := range []struct {
		name string
		list client.ObjectList
		want string
	}{
		{"secret list", &corev1.SecretList{}, "replay: snapshot: unhandled list *v1.SecretList"},
		{"namespace list", &corev1.NamespaceList{}, "replay: snapshot: unhandled list *v1.NamespaceList"},
		{"nil secret list", (*corev1.SecretList)(nil), "replay: snapshot: unhandled list *v1.SecretList"},
		{"nil interface", nil, "replay: snapshot: unhandled list <nil>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			items, err := listItems(test.list)
			require.EqualError(t, err, test.want)
			require.Nil(t, items)
		})
	}
}

// TestListItemsRequiresAValueForSupportedLists checks that a typed nil pointer panics when read.
func TestListItemsRequiresAValueForSupportedLists(t *testing.T) {
	for _, list := range []client.ObjectList{
		(*corev1.PodList)(nil), (*discoveryv1.EndpointSliceList)(nil), (*corev1.ServiceList)(nil),
		(*corev1.ConfigMapList)(nil), (*corev1.NodeList)(nil), (*appsv1.ControllerRevisionList)(nil),
		(*schedulingv1alpha1.PodGroupList)(nil),
	} {
		t.Run(fmt.Sprintf("%T", list), func(t *testing.T) {
			require.Panics(t, func() { _, _ = listItems(list) })
		})
	}
}

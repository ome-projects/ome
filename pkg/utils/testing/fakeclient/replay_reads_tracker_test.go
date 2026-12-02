package fakeclient_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReplayReadsSeeDirectTrackerWrites(t *testing.T) {
	scheme := fakeclient.Scheme(t)
	tracker := fakeclient.NewManagedFieldsTracker(scheme)
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(tracker).Build()
	reads := &fakeclient.ReplayReads{}
	c := reads.ClientForExternalTracker(store)
	defer reads.BeginPass()()

	list := &corev1.ConfigMapList{}
	require.NoError(t, c.List(t.Context(), list))
	require.Empty(t, list.Items)
	obj := configMap("inserted", "first")
	obj.ResourceVersion = "2"
	require.NoError(t, tracker.Add(obj))
	require.NoError(t, c.List(t.Context(), list))
	require.Equal(t, []corev1.ConfigMap{*obj}, list.Items)

	key := client.ObjectKeyFromObject(obj)
	got := &corev1.ConfigMap{}
	require.NoError(t, c.Get(t.Context(), key, got))
	resource := corev1.SchemeGroupVersion.WithResource("configmaps")
	obj.Data["k"] = "second"
	require.NoError(t, tracker.Update(resource, obj, key.Namespace))
	require.NoError(t, c.Get(t.Context(), key, got))
	fromStore := &corev1.ConfigMap{}
	require.NoError(t, store.Get(t.Context(), key, fromStore))
	require.Equal(t, fromStore, got)
	require.Equal(t, "second", got.Data["k"])
	require.NoError(t, tracker.Delete(resource, key.Namespace, key.Name))
	require.NoError(t, c.List(t.Context(), list))
	require.Empty(t, list.Items)
}

type reverseListTracker struct{ clienttesting.ObjectTracker }

func (r reverseListTracker) List(resource schema.GroupVersionResource, kind schema.GroupVersionKind, namespace string, opts ...metav1.ListOptions) (runtime.Object, error) {
	list, err := r.ObjectTracker.List(resource, kind, namespace, opts...)
	if maps, ok := list.(*corev1.ConfigMapList); ok {
		slices.Reverse(maps.Items)
	}
	return list, err
}

func TestReplayReadsKeepTheSuppliedTrackersOrder(t *testing.T) {
	scheme := fakeclient.Scheme(t)
	tracker := clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(reverseListTracker{tracker}).
		WithObjects(configMap("a", "1"), configMap("b", "2"), configMap("c", "3")).Build()
	reads := &fakeclient.ReplayReads{}
	c := reads.Client(store)
	defer reads.BeginPass()()
	ctx := t.Context()
	var warm, live, got corev1.ConfigMapList
	require.NoError(t, c.List(ctx, &warm))
	require.Equal(t, "c", warm.Items[0].Name)
	b := warm.Items[1].DeepCopy()
	b.Data["k"] = "new"
	require.NoError(t, c.Update(ctx, b))
	require.NoError(t, store.List(ctx, &live))
	require.NoError(t, c.List(ctx, &got))
	require.Equal(t, live, got)
}

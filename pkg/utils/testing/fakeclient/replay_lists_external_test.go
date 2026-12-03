package fakeclient_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Replay lists preserve the results from the object store.

func TestReplayReadsMatchStoredVersionsAndFieldOwners(t *testing.T) {
	for _, tc := range []struct {
		name       string
		showFields bool
	}{{"field owners visible", true}, {"field owners hidden", false}} {
		t.Run(tc.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(fakeclient.Scheme(t))
			if tc.showFields {
				builder.WithReturnManagedFields()
			}
			reads := &fakeclient.ReplayReads{}
			c := reads.OwnClient(builder.Build())
			reads.CompareWithStore(t)
			defer reads.BeginPass()()
			comparePodWrites(t, c)
		})
	}
}

func comparePodWrites(t *testing.T, c client.Client) {
	t.Helper()
	ctx := t.Context()
	a, b, other := pod("a", "node-a"), pod("b", "node-b"), pod("a", "node-c")
	other.Namespace = "other"
	for _, p := range []*corev1.Pod{other, b, a} {
		require.NoError(t, c.Create(ctx, p, client.FieldOwner("creator")))
	}
	check := func() {
		t.Helper()
		for _, options := range [][]client.ListOption{nil, {client.InNamespace(a.Namespace)}, {client.MatchingLabels{"version": "two"}}} {
			list := &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "incoming"}}
			require.NoError(t, c.List(ctx, list, options...))
			for i := range list.Items {
				list.Items[i].Spec.NodeName = "caller-copy"
			}
		}
		got := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), got))
		got.Spec.NodeName = "caller-copy"
	}
	check()
	first := a.DeepCopy()
	a.Labels = map[string]string{"version": "two"}
	require.NoError(t, c.Update(ctx, a, client.FieldOwner("editor")))
	require.True(t, apierrors.IsConflict(c.Update(ctx, first)))
	check()
	a.Status.Phase = corev1.PodRunning
	require.NoError(t, c.Status().Update(ctx, a))
	check()
	require.NoError(t, c.Delete(ctx, a))
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(a), &corev1.Pod{})))
	a = pod(a.Name, "replacement")
	a.UID = "second"
	require.NoError(t, c.Create(ctx, a, client.FieldOwner("new-owner")))
	check()
}

// A list copies only pods matching its label selector.

type countedPodList struct {
	corev1.PodList
	copied *int
}

func (l *countedPodList) DeepCopyObject() runtime.Object {
	*l.copied += len(l.Items)
	next := &countedPodList{copied: l.copied}
	l.PodList.DeepCopyInto(&next.PodList)
	return next
}

type podCopyStore struct {
	client.WithWatch
	copied *int
}

func (s podCopyStore) GroupVersionKindFor(obj runtime.Object) (schema.GroupVersionKind, error) {
	if list, ok := obj.(*countedPodList); ok {
		return s.WithWatch.GroupVersionKindFor(&list.PodList)
	}
	return s.WithWatch.GroupVersionKindFor(obj)
}

func (s podCopyStore) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	pods := list.(*countedPodList)
	pods.copied = s.copied
	return s.WithWatch.List(ctx, &pods.PodList, opts...)
}

func TestReplayListCopiesOnlyPodsWithTheSelectedLabel(t *testing.T) {
	keep, skip := pod("a", "node-a"), pod("b", "node-b")
	keep.Labels = map[string]string{"role": "runner"}
	store := fakeclient.New(t, fakeclient.WithObjects(keep, skip))
	reads := &fakeclient.ReplayReads{}
	copied := 0
	c := reads.OwnClient(podCopyStore{WithWatch: store, copied: &copied})
	defer reads.BeginPass()()

	for _, source := range []string{"first list", "saved list"} {
		list := &countedPodList{}
		copied = 0
		require.NoError(t, c.List(t.Context(), list, client.MatchingLabels{"role": "runner"}))
		require.Len(t, list.Items, 1)
		require.Equal(t, keep.Name, list.Items[0].Name)
		require.Equal(t, 1, copied, source)
	}
}

// Lists reflect resource changes made through metadata.

func TestReplayReadsFollowTheResourceOfADelete(t *testing.T) {
	first := pod("runner", "node-a")
	first.UID = "first"
	reads := &fakeclient.ReplayReads{}
	c := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(first))
	defer reads.BeginPass()()
	checkDeletedPod(t, c, first)
}

func checkDeletedPod(t *testing.T, c client.Client, first *corev1.Pod) {
	t.Helper()
	ctx := t.Context()
	key := client.ObjectKeyFromObject(first)
	var list corev1.PodList
	require.NoError(t, c.List(ctx, &list))
	require.Len(t, list.Items, 1)
	require.Equal(t, first.UID, list.Items[0].UID)
	request := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	request.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("POD"))
	require.NoError(t, c.Delete(ctx, request))
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, &corev1.Pod{})))
	require.NoError(t, c.List(ctx, &list))
	require.Empty(t, list.Items)
}

func TestReplayListSeesTheReplacementAfterAMetadataDelete(t *testing.T) {
	first := pod("runner", "node-a")
	first.UID = "first"
	reads := &fakeclient.ReplayReads{}
	c := reads.OwnClient(metadataTestStore(t, first))
	defer reads.BeginPass()()
	checkDeletedPod(t, c, first)
	next := pod(first.Name, "node-b")
	next.UID = "second"
	require.NoError(t, c.Create(t.Context(), next))
	var list corev1.PodList
	require.NoError(t, c.List(t.Context(), &list))
	require.Len(t, list.Items, 1)
	require.Equal(t, next.UID, list.Items[0].UID)
}

func metadataTestStore(t *testing.T, objects ...client.Object) client.WithWatch {
	t.Helper()
	scheme := fakeclient.Scheme(t)
	tracker := clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	return fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(tracker).WithObjects(objects...).Build()
}

func TestReplayListReportsTheStoreErrorAfterAMetadataWrite(t *testing.T) {
	store := metadataTestStore(t, configMap("a", "one"), configMap("b", "two"))
	reads := &fakeclient.ReplayReads{}
	c := reads.OwnClient(store)
	defer reads.BeginPass()()
	ctx := t.Context()
	require.NoError(t, c.List(ctx, &corev1.ConfigMapList{}))

	request := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"}}
	request.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMap"))
	require.NoError(t, c.Create(ctx, request))
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(request), &corev1.ConfigMap{}))
	var want, got corev1.ConfigMapList
	directErr := store.List(ctx, &want)
	require.Error(t, directErr)
	require.Equal(t, directErr, c.List(ctx, &got))
	require.Equal(t, want, got)
}

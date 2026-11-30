package fakeclient_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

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

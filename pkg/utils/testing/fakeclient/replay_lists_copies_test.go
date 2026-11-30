package fakeclient_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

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

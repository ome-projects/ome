package fakeclient_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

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

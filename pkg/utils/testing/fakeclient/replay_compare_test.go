package fakeclient_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReplayComparisonIncludesIndexedLists(t *testing.T) {
	first, second := configMap("a", "one"), configMap("b", "two")
	lists := fakeclient.CountingVerb(fakeclient.List)
	index := fakeclient.WithIndex(first, "value", func(obj client.Object) []string {
		return []string{obj.(*corev1.ConfigMap).Data["k"]}
	})
	reads := &fakeclient.ReplayReads{}
	store := fakeclient.New(t, fakeclient.WithObjects(first, second), index, lists)
	c := reads.Client(store)
	reads.CompareWithStore(t)
	defer reads.BeginPass()()
	ctx := t.Context()
	for range 2 {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(first), &corev1.ConfigMap{}))
	}

	var matches corev1.ConfigMapList
	require.NoError(t, c.List(ctx, &matches, client.MatchingFields{"value": "two"}))
	require.Len(t, matches.Items, 1)
	require.Equal(t, second.Name, matches.Items[0].Name)
	require.Equal(t, 1, lists.Count())
}

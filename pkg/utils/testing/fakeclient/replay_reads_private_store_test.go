package fakeclient_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReplayClientKeepsPrivateReadsDuringAPass(t *testing.T) {
	calls := fakeclient.CountingVerb(fakeclient.Get)
	obj := configMap("a", "one")
	reads := &fakeclient.ReplayReads{}
	c := reads.Client(fakeclient.New(t, fakeclient.WithObjects(obj), calls))
	defer reads.BeginPass()()
	ctx := t.Context()
	key := client.ObjectKeyFromObject(obj)
	for range 2 {
		require.NoError(t, c.Get(ctx, key, obj))
	}
	require.Equal(t, 1, calls.Count())
	obj.Data["k"] = "two"
	require.NoError(t, c.Update(ctx, obj))
	var got corev1.ConfigMap
	require.NoError(t, c.Get(ctx, key, &got))
	require.Equal(t, "two", got.Data["k"])
	require.Equal(t, 2, calls.Count())
}

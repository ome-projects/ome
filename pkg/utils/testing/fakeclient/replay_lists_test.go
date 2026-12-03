package fakeclient

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A list reads the object that changed.

func TestReplayListReadsOnlyTheWrittenObject(t *testing.T) {
	lists, gets := CountingVerb(List), CountingVerb(Get)
	object := func(name, value string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Data:       map[string]string{"k": value},
		}
	}
	a, b, c := object("a", "one"), object("b", "two"), object("c", "three")
	reads := &ReplayReads{}
	cl := New(t, WithObjects(c, a, b), WithReplayReads(reads))
	configured, ok := cl.(*replayReadClient)
	require.True(t, ok, "the private store must supply the replay reader")
	store := configured.WithWatch
	configured.WithWatch = Wrap(t, store, lists, gets)
	defer reads.BeginPass()()

	list := &corev1.ConfigMapList{}
	require.NoError(t, cl.List(t.Context(), list))
	before := list.DeepCopy()
	b = list.Items[1].DeepCopy()
	b.Data["k"] = "changed"
	require.NoError(t, cl.Update(t.Context(), b))
	require.NoError(t, cl.List(t.Context(), list))
	require.Equal(t, 1, lists.Count())
	require.Equal(t, []client.ObjectKey{client.ObjectKeyFromObject(b)}, gets.Keys())
	want := before.DeepCopy()
	require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(b), &want.Items[1]))
	require.Equal(t, want, list)
	require.Equal(t, "two", before.Items[1].Data["k"])
}

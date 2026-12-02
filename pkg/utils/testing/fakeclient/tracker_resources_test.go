package fakeclient

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestManagedFieldsTrackerRegistersKindsOnWrite(t *testing.T) {
	for _, useTracker := range []bool{false, true} {
		scheme := trackerTestScheme(t)
		b := fake.NewClientBuilder().WithScheme(scheme)
		if useTracker {
			b = b.WithObjectTracker(NewManagedFieldsTracker(scheme))
		}
		c := b.Build()
		gvk := schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		obj.SetName("widget-a")
		require.NoError(t, c.Create(t.Context(), obj))
		copy := &unstructured.Unstructured{}
		copy.SetGroupVersionKind(gvk)
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(obj), copy))
		require.Equal(t, obj.GetResourceVersion(), copy.GetResourceVersion())
		applied := &unstructured.Unstructured{}
		applied.SetGroupVersionKind(gvk.GroupVersion().WithKind("Example"))
		applied.SetName("example-a")
		require.NoError(t, c.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner(testManager)))
		read := &unstructured.Unstructured{}
		read.SetGroupVersionKind(applied.GroupVersionKind())
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(applied), read))
	}
}

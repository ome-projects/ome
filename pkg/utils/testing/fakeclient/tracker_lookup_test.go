package fakeclient

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/meta/testrestmapper"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestManagedFieldsTrackerResolvesSchemeResources(t *testing.T) {
	scheme := trackerTestScheme(t)
	for _, kind := range []string{"Y", "NodeOptions", "Status", "Résumé"} {
		scheme.AddKnownTypeWithName(schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: kind}, &unstructured.Unstructured{})
	}
	for _, version := range []string{"v1", "v2"} {
		scheme.AddKnownTypeWithName(schema.GroupVersionKind{Group: "example.com", Version: version, Kind: "Widget"}, &unstructured.Unstructured{})
	}
	tracker := NewManagedFieldsTracker(scheme).(*managedFieldsTracker)
	for _, version := range []string{"v2", "v1"} {
		gv := schema.GroupVersion{Group: "example.com", Version: version}
		require.NoError(t, scheme.SetVersionPriority(gv))
		library := testrestmapper.TestOnlyStaticRESTMapper(scheme)
		compare := func(gvr schema.GroupVersionResource) {
			t.Helper()
			want, err := library.KindFor(gvr)
			got, ours := tracker.kindFor(gvr)
			if err != nil {
				require.EqualError(t, ours, err.Error(), "%v", gvr)
				return
			}
			require.NoError(t, ours, "%v", gvr)
			require.Equal(t, want, got, "%v", gvr)
		}
		for kind := range scheme.AllKnownTypes() {
			plural, singular := meta.UnsafeGuessKindToResource(kind)
			compare(plural)
			compare(singular)
		}
		for _, v := range []string{"", runtime.APIVersionInternal} {
			compare(schema.GroupVersionResource{Group: gv.Group, Version: v, Resource: "widgets"})
		}
	}
}

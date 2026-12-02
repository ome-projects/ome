package replay

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

// TestListItemsCopiesEachSupportedKind checks empty lists and independent copies in input order.
func TestListItemsCopiesEachSupportedKind(t *testing.T) {
	for _, test := range []struct {
		name string
		list client.ObjectList
		item client.Object
	}{
		{"pods", &corev1.PodList{}, &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}}},
		{"endpoint slices", &discoveryv1.EndpointSliceList{}, &discoveryv1.EndpointSlice{AddressType: discoveryv1.AddressTypeIPv4}},
		{"services", &corev1.ServiceList{}, &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"role": "worker"}}}},
		{"config maps", &corev1.ConfigMapList{}, &corev1.ConfigMap{Data: map[string]string{"mode": "active"}}},
		{"nodes", &corev1.NodeList{}, &corev1.Node{Spec: corev1.NodeSpec{Unschedulable: true}}},
		{"controller revisions", &appsv1.ControllerRevisionList{}, &appsv1.ControllerRevision{
			Revision: 2,
			Data:     runtime.RawExtension{Raw: []byte(`{"workerSize":2}`)},
		}},
		{"pod groups", &schedulingv1alpha1.PodGroupList{}, &schedulingv1alpha1.PodGroup{Spec: schedulingv1alpha1.PodGroupSpec{MinMember: 2}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			requireNilListItems(t, test.list)
			require.NoError(t, meta.SetList(test.list, []runtime.Object{}))
			requireNilListItems(t, test.list)
			requireIndependentListItems(t, test.list, test.item)
		})
	}
}

// requireNilListItems checks that an empty list returns a nil slice.
func requireNilListItems(t *testing.T, list client.ObjectList) {
	t.Helper()
	items, err := listItems(list)
	require.NoError(t, err)
	require.Nil(t, items)
}

// requireIndependentListItems checks that editing a copy preserves the input and the other copies.
func requireIndependentListItems(t *testing.T, list client.ObjectList, item client.Object) {
	t.Helper()
	item.SetName("b")
	item.SetUID("object-b")
	item.SetResourceVersion("23")
	item.SetLabels(map[string]string{"version": "two"})
	other := item.DeepCopyObject()
	item.SetName("a")
	item.SetUID("object-a")
	item.SetResourceVersion("17")
	item.GetLabels()["version"] = "one"
	want := []runtime.Object{other, item, item}
	require.NoError(t, meta.SetList(list, want))
	before := list.DeepCopyObject()

	items, err := listItems(list)
	require.NoError(t, err)
	require.Len(t, items, len(want))
	for index, object := range items {
		require.Equal(t, want[index], object)
		object.GetLabels()["version"] = "changed"
	}
	require.Equal(t, before, list)
}

// TestListItemsNamesUnsupportedTypes checks the result and error for lists outside the snapshot.
func TestListItemsNamesUnsupportedTypes(t *testing.T) {
	for _, test := range []struct {
		name string
		list client.ObjectList
		want string
	}{
		{"secret list", &corev1.SecretList{}, "replay: snapshot: unhandled list *v1.SecretList"},
		{"namespace list", &corev1.NamespaceList{}, "replay: snapshot: unhandled list *v1.NamespaceList"},
		{"nil secret list", (*corev1.SecretList)(nil), "replay: snapshot: unhandled list *v1.SecretList"},
		{"nil interface", nil, "replay: snapshot: unhandled list <nil>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			items, err := listItems(test.list)
			require.EqualError(t, err, test.want)
			require.Nil(t, items)
		})
	}
}

// TestListItemsRequiresAValueForSupportedLists checks that a typed nil pointer panics when read.
func TestListItemsRequiresAValueForSupportedLists(t *testing.T) {
	for _, list := range []client.ObjectList{
		(*corev1.PodList)(nil), (*discoveryv1.EndpointSliceList)(nil), (*corev1.ServiceList)(nil),
		(*corev1.ConfigMapList)(nil), (*corev1.NodeList)(nil), (*appsv1.ControllerRevisionList)(nil),
		(*schedulingv1alpha1.PodGroupList)(nil),
	} {
		t.Run(fmt.Sprintf("%T", list), func(t *testing.T) {
			require.Panics(t, func() { _, _ = listItems(list) })
		})
	}
}

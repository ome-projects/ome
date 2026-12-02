package fakeclient

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestManagedFieldsTrackerValidatesInitialPod(t *testing.T) {
	refusal := func(useTracker bool) (message string) {
		defer func() {
			if reason := recover(); reason != nil {
				message = fmt.Sprint(reason)
			}
		}()
		scheme := trackerTestScheme(t)
		b := fake.NewClientBuilder().WithScheme(scheme)
		if useTracker {
			b = b.WithObjectTracker(NewManagedFieldsTracker(scheme))
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "pod-a", ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "writer"}},
		}}
		b.WithObjects(pod).Build()
		return ""
	}
	want := refusal(false)
	require.Contains(t, want, "invalid managedFields")
	require.Equal(t, want, refusal(true))
}

func TestManagedFieldsTrackerPreservesInitialPodFields(t *testing.T) {
	fields := []metav1.ManagedFieldsEntry{{
		Manager: testManager, Operation: metav1.ManagedFieldsOperationApply, APIVersion: "v1",
		FieldsType: "FieldsV1", FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:spec":{}}`)},
	}}
	for _, useTracker := range []bool{false, true} {
		scheme := trackerTestScheme(t)
		b := fake.NewClientBuilder().WithScheme(scheme).WithReturnManagedFields()
		if useTracker {
			b = b.WithObjectTracker(NewManagedFieldsTracker(scheme))
		}
		pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-a", ManagedFields: fields}}
		c := b.WithLists(&corev1.PodList{Items: []corev1.Pod{pod}}).Build()
		var stored corev1.Pod
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(&pod), &stored))
		require.Equal(t, fields, stored.ManagedFields)
	}
}

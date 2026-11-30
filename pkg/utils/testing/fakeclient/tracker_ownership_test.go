package fakeclient

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	coreapply "k8s.io/client-go/applyconfigurations/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestManagedFieldsTrackerAppliesSeparateContainerOwners(t *testing.T) {
	want := podAfterForcedApply(t, false)
	got := podAfterForcedApply(t, true)
	require.Equal(t, want.Spec.Containers, got.Spec.Containers)
	require.Equal(t, want.ManagedFields, got.ManagedFields)
}

func podAfterForcedApply(t *testing.T, useTracker bool) corev1.Pod {
	t.Helper()
	scheme := trackerTestScheme(t)
	b := fake.NewClientBuilder().WithScheme(scheme).WithReturnManagedFields()
	if useTracker {
		b = b.WithObjectTracker(NewManagedFieldsTracker(scheme))
	}
	c := b.Build()
	for _, name := range []string{"first", "second"} {
		container := coreapply.Container().WithName(name).WithImage("example-image")
		pod := coreapply.Pod("pod-a", testNamespace).WithSpec(coreapply.PodSpec().WithContainers(container))
		require.NoError(t, c.Apply(t.Context(), pod, client.FieldOwner(name)))
	}
	var stored corev1.Pod
	key := client.ObjectKey{Namespace: testNamespace, Name: "pod-a"}
	require.NoError(t, c.Get(t.Context(), key, &stored))
	require.Len(t, stored.Spec.Containers, 2)
	require.Len(t, stored.ManagedFields, 2)

	changed := coreapply.Container().WithName("first").WithImage("next-image")
	pod := coreapply.Pod("pod-a", testNamespace).WithSpec(coreapply.PodSpec().WithContainers(changed))
	require.True(t, apierrors.IsConflict(c.Apply(t.Context(), pod, client.FieldOwner("third"))))
	var afterConflict corev1.Pod
	require.NoError(t, c.Get(t.Context(), key, &afterConflict))
	require.Equal(t, stored, afterConflict)

	require.NoError(t, c.Apply(t.Context(), pod, client.FieldOwner("third"), client.ForceOwnership))
	var afterForce corev1.Pod
	require.NoError(t, c.Get(t.Context(), key, &afterForce))
	for i := range afterForce.ManagedFields {
		afterForce.ManagedFields[i].Time = nil
	}
	return afterForce
}

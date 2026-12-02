package podscheduler

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/constants"
)

func TestRuntimeSchedulerReadsOnlyLiveServicePods(t *testing.T) {
	service := client.ObjectKey{Namespace: "ns-a", Name: "svc-a"}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: service.Namespace, Name: "runner",
		Labels: map[string]string{constants.InferenceServicePodLabelKey: service.Name},
	}}
	deleting := pod.DeepCopy()
	deleting.Finalizers = []string{metav1.FinalizerDeleteDependents}
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	otherService := pod.DeepCopy()
	otherService.Name = "another-runner"
	otherService.Labels[constants.InferenceServicePodLabelKey] = "svc-b"
	otherNamespace := pod.DeepCopy()
	otherNamespace.Namespace = "ns-b"
	reader := fake.NewClientBuilder().WithObjects(deleting, otherService, otherNamespace).Build()
	require.NoError(t, Check(t.Context(), reader, service, "example-scheduler", 2))

	unavailable := errors.New("pod list unavailable")
	reader = interceptor.NewClient(reader, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return unavailable
		},
	})
	require.ErrorIs(t, Check(t.Context(), reader, service, "example-scheduler", 3), unavailable)
	require.NoError(t, Check(t.Context(), reader, service, "", 3))
}

func TestRuntimeSchedulerReadsTheAPIDefault(t *testing.T) {
	service := client.ObjectKey{Namespace: "ns-a", Name: "svc-a"}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: service.Namespace, Name: "runner",
		Labels: map[string]string{constants.InferenceServicePodLabelKey: service.Name},
	}}
	reader := fake.NewClientBuilder().WithObjects(pod).Build()
	require.NoError(t, Check(t.Context(), reader, service, corev1.DefaultSchedulerName, 1))
	err := Check(t.Context(), reader, service, "example-scheduler", 2)
	require.ErrorContains(t, err, `requests scheduler "default-scheduler", runtime names "example-scheduler"`)
}

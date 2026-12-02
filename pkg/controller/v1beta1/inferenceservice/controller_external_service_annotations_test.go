package inferenceservice

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

func TestExternalServiceHonorsPodOnlyAnnotationPrefixes(t *testing.T) {
	const podKey = "service.kubernetes.io/pod-setting"
	const serviceKey = "service.kubernetes.io/topology-mode"
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "service", Namespace: "team-a", UID: "service-uid",
			Annotations: map[string]string{podKey: "from-owner", serviceKey: "Auto"},
		},
		Spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}},
	}
	r, _ := newReferencedReconciler(t, isvc)
	p := servicePass{
		isvc: isvc, reconciler: r,
		isvcConfig:            &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: []string{podKey}},
		resolvedIngressConfig: &controllerconfig.IngressConfig{DisableIngressCreation: true},
	}
	reconcile := func() *corev1.Service {
		t.Helper()
		_, err := p.reconcileExternalService(t.Context())
		require.NoError(t, err)
		stored := &corev1.Service{}
		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(isvc), stored))
		return stored
	}

	stored := reconcile()
	t.Run("new Service", func(t *testing.T) {
		require.NotContains(t, stored.Annotations, podKey)
		require.Equal(t, "Auto", stored.Annotations[serviceKey])
	})
	stored.Annotations[podKey] = "set-on-service"
	require.NoError(t, r.Update(t.Context(), stored))
	isvc.Annotations[constants.ServiceType] = string(corev1.ServiceTypeNodePort)
	stored = reconcile()
	require.Equal(t, corev1.ServiceTypeNodePort, stored.Spec.Type)
	require.Equal(t, "set-on-service", stored.Annotations[podKey])
}

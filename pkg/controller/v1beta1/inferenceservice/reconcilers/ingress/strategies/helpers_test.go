package strategies

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// Ingress strategies share fixtures for backend services and their ports.

// targetServiceRaw is the Service the Kubernetes Ingress pass reads the URL's
// port from: the router's when the service declares a router, else the
// engine's, declaring the given port.
func targetServiceRaw(isvc *v1beta1.InferenceService, port int32) *corev1.Service {
	name := constants.EngineServiceName(isvc.Name)
	if isvc.Spec.Router != nil {
		name = constants.RouterServiceName(isvc.Name)
	}
	return testServingService(isvc.Namespace, name, port)
}

func testServingService(namespace, name string, port int32) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: port}}},
	}
}

func backendServices(isvc *v1beta1.InferenceService) []client.Object {
	var services []client.Object
	for _, role := range v1beta1.ServiceRoles(&isvc.Spec).Declared() {
		services = append(services, testServingService(isvc.Namespace, isvc.Name+"-"+string(role.Type), 8080))
	}
	return services
}

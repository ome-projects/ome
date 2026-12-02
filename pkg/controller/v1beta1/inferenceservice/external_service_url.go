package inferenceservice

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	knapis "knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/network"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

// setExternalServiceURL publishes the Service address when ingress creation is disabled.
// Callers use the Kubernetes lookup error to tell when the Service is still missing.
func (r *InferenceServiceReconciler) setExternalServiceURL(ctx context.Context, isvc *v1beta1.InferenceService, ingressConfig *controllerconfig.IngressConfig) error {
	externalService := &v1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, externalService); err != nil {
		return err
	}

	if len(externalService.Spec.Ports) == 0 {
		return fmt.Errorf("external service %s/%s has no ports", externalService.Namespace, externalService.Name)
	}
	port := externalService.Spec.Ports[0].Port

	host := network.GetServiceHostname(externalService.Name, externalService.Namespace)
	hostWithPort := fmt.Sprintf("%s:%d", host, port)

	isvc.Status.URL = &knapis.URL{
		Host:   hostWithPort,
		Scheme: ingressConfig.UrlScheme,
	}
	isvc.Status.Address = &duckv1.Addressable{
		URL: &knapis.URL{
			Host:   hostWithPort,
			Scheme: ingressConfig.UrlScheme,
		},
	}

	return nil
}

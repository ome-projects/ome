package components

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	v1beta1servingruntimecontroller "sigs.k8s.io/ome/pkg/controller/v1beta1/servingruntime"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	servingruntimewebhook "sigs.k8s.io/ome/pkg/webhook/admission/servingruntime"
)

// SetupServingRuntimeWebhooks registers both validators with the operator's inheritance limit.
func SetupServingRuntimeWebhooks(mgr ctrl.Manager) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupServingRuntimeWebhooks: manager has no webhook server (set Framework.WebhookPath)")
	}
	settings, err := runtimeInheritanceSettings(mgr)
	if err != nil {
		return err
	}
	decoder := admission.NewDecoder(mgr.GetScheme())

	server.Register("/validate-ome-io-v1beta1-servingruntime", &webhook.Admission{
		Handler: &servingruntimewebhook.ServingRuntimeValidator{
			Client: mgr.GetAPIReader(), Decoder: decoder, InheritMaxDepth: settings.InheritMaxDepth,
		},
	})
	server.Register("/validate-ome-io-v1beta1-clusterservingruntime", &webhook.Admission{
		Handler: &servingruntimewebhook.ClusterServingRuntimeValidator{
			Client: mgr.GetAPIReader(), Decoder: decoder, InheritMaxDepth: settings.InheritMaxDepth,
		},
	})
	return nil
}

// SetupServingRuntimeInheritanceControllers wires the unified
// inheritance reconciler (one source per GVK; reconciles both CSR + SR
// types by branching on request namespace).
func SetupServingRuntimeInheritanceControllers(ctx context.Context, mgr ctrl.Manager) error {
	settings, err := runtimeInheritanceSettings(mgr)
	if err != nil {
		return err
	}
	r := &v1beta1servingruntimecontroller.InheritanceReconciler{
		InheritMaxDepth: settings.InheritMaxDepth,
		Client:          mgr.GetClient(),
		Log:             logr.Discard(),
		Recorder:        mgr.GetEventRecorderFor("ServingRuntimeInheritance"),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup ServingRuntime inheritance reconciler: %w", err)
	}
	return nil
}

func runtimeInheritanceSettings(mgr ctrl.Manager) (*controllerconfig.ServingRuntimeConfig, error) {
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return nil, err
	}
	return controllerconfig.NewServingRuntimeConfig(clientset)
}

func managerRuntimeSelector(mgr ctrl.Manager) (runtimeselector.Selector, error) {
	settings, err := runtimeInheritanceSettings(mgr)
	if err != nil {
		return nil, err
	}
	config := runtimeselector.NewConfig(mgr.GetClient())
	config.InheritMaxDepth = settings.InheritMaxDepth
	return runtimeselector.NewWithConfig(config), nil
}

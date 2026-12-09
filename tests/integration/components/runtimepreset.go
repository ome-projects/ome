package components

import (
	"fmt"

	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/webhook/admission/runtimepreset"
)

// SetupRuntimePresetWebhooks registers the engine-preset
// mutators (namespaced + cluster scope). Paths must match the installed
// MutatingWebhookConfiguration.
func SetupRuntimePresetWebhooks(mgr ctrl.Manager) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupRuntimePresetWebhooks: manager has no webhook server (set Framework.WebhookPath)")
	}
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("SetupRuntimePresetWebhooks: build clientset: %w", err)
	}
	decoder := admission.NewDecoder(mgr.GetScheme())
	server.Register("/mutate-ome-io-v1beta1-servingruntime-preset", &webhook.Admission{
		Handler: &runtimepreset.ServingRuntimeMutator{Decoder: decoder, Clientset: clientset},
	})
	server.Register("/mutate-ome-io-v1beta1-clusterservingruntime-preset", &webhook.Admission{
		Handler: &runtimepreset.ClusterServingRuntimeMutator{Decoder: decoder, Clientset: clientset},
	})
	return nil
}

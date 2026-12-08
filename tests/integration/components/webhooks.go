package components

import (
	"fmt"

	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/quota/tree"
	quotawebhook "sigs.k8s.io/ome/pkg/webhook/admission/acceleratorquota"
	basemodelwebhook "sigs.k8s.io/ome/pkg/webhook/admission/basemodel"
	irwebhook "sigs.k8s.io/ome/pkg/webhook/admission/inferencereplica"
	isvcwebhook "sigs.k8s.io/ome/pkg/webhook/admission/isvc"
	podwebhook "sigs.k8s.io/ome/pkg/webhook/admission/pod"
)

// SetupBaseModelWebhooks registers BOTH the BaseModel and
// ClusterBaseModel ValidatingWebhook handlers on the supplied
// manager's webhook server. The manager must have been constructed
// with a webhook server (Framework.WebhookPath set on Init).
//
// Path strings here MUST match the corresponding rule paths in the
// installed ValidatingWebhookConfiguration YAML — a mismatch yields
// "no path matches" 404s from the apiserver and silently-passing
// admission, which would defeat the test.
func SetupBaseModelWebhooks(mgr ctrl.Manager) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupBaseModelWebhooks: manager has no webhook server (set Framework.WebhookPath)")
	}
	decoder := admission.NewDecoder(mgr.GetScheme())

	server.Register("/validate-ome-io-v1beta1-basemodel",
		&webhook.Admission{Handler: &basemodelwebhook.BaseModelValidator{Decoder: decoder}})
	server.Register("/validate-ome-io-v1beta1-clusterbasemodel",
		&webhook.Admission{Handler: &basemodelwebhook.ClusterBaseModelValidator{Decoder: decoder}})
	return nil
}

// SetupAcceleratorQuotaWebhook registers the AcceleratorQuota validating
// webhook, wired exactly as cmd/ome-quota-manager does it.
//
// The reader is the manager's APIReader rather than its cache: admission has to
// assemble the tree from live state, and a cache lagging by one write is a tree
// that admits the second half of a racing pair.
//
// maxDepth is a parameter only so a suite can exercise the bound without
// authoring six levels; the root name is not, being a wire-contract identity.
func SetupAcceleratorQuotaWebhook(mgr ctrl.Manager, maxDepth int) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupAcceleratorQuotaWebhook: manager has no webhook server (set Framework.WebhookPath)")
	}
	server.Register("/validate-ome-io-v1beta1-acceleratorquota", &webhook.Admission{
		Handler: &quotawebhook.Validator{
			Client:  mgr.GetAPIReader(),
			Decoder: admission.NewDecoder(mgr.GetScheme()),
			Options: tree.Options{
				RootName: v1beta1.AcceleratorQuotaRootName,
				MaxDepth: maxDepth,
			},
		},
	})
	return nil
}

// SetupInferenceServiceWebhook registers the ISVC validating webhook
// on the supplied manager via ctrl.NewWebhookManagedBy — the same
// path cmd/manager/main.go uses, so the registered URL paths match
// what the apiserver dials. The validator carries no ingress config,
// so the route-provider capability gate is off.
func SetupInferenceServiceWebhook(mgr ctrl.Manager) error {
	return SetupInferenceServiceWebhookWithIngressConfig(mgr, nil)
}

// SetupInferenceServiceWebhookWithIngressConfig is
// SetupInferenceServiceWebhook with the ingress config the validator
// resolves each InferenceService's route provider — and that provider's
// declared capabilities — from, the way cmd/manager/main.go passes the
// startup-loaded config. nil leaves the gate off.
func SetupInferenceServiceWebhookWithIngressConfig(mgr ctrl.Manager, ingressConfig *controllerconfig.IngressConfig) error {
	selector, err := managerRuntimeSelector(mgr)
	if err != nil {
		return fmt.Errorf("SetupInferenceServiceWebhook: load runtime inheritance limit: %w", err)
	}
	return ctrl.NewWebhookManagedBy(mgr, &v1beta1.InferenceService{}).
		WithValidator(&isvcwebhook.InferenceServiceValidator{
			Client:          mgr.GetClient(),
			Reader:          mgr.GetAPIReader(),
			RuntimeSelector: selector,
			IngressConfig:   ingressConfig,
		}).
		Complete()
}

// SetupPodMutatorWebhook registers the pod mutator on the supplied
// manager's webhook server. Path "/mutate-pods" must match the
// kubebuilder marker in pkg/webhook/admission/pod/mutator.go. The pod mutator
// chains 5 injectors at admission time:
// metricsAggregator → modelInit → fineTunedAdapter → servingSidecar
// → rdma. Each injector reads its config from the
// inferenceservice-config ConfigMap in the OME namespace; suites
// that exercise injection paths must seed that CM with the
// per-injector keys their specs need.
//
// Clientset is built from the manager's rest.Config — same pattern
// as SetupInferenceService — because the mutator does a typed Get
// for the inferenceservice-config CM, which goes through the
// clientset rather than the controller-runtime cache.
func SetupPodMutatorWebhook(mgr ctrl.Manager) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupPodMutatorWebhook: manager has no webhook server (set Framework.WebhookPath)")
	}
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("SetupPodMutatorWebhook: build clientset: %w", err)
	}
	server.Register("/mutate-pods", &webhook.Admission{Handler: &podwebhook.Mutator{
		Client:    mgr.GetClient(),
		Clientset: clientset,
		Decoder:   admission.NewDecoder(mgr.GetScheme()),
	}})
	return nil
}

// SetupInferenceReplicaWebhook registers the InferenceReplica validating
// webhook on the supplied manager's webhook server, wired as
// cmd/manager/main.go wires it. The ConfigCache TTL is zero so a suite that
// edits the inferenceReplica config block sees the change on the next
// request.
func SetupInferenceReplicaWebhook(mgr ctrl.Manager) error {
	server := mgr.GetWebhookServer()
	if server == nil {
		return fmt.Errorf("SetupInferenceReplicaWebhook: manager has no webhook server (set Framework.WebhookPath)")
	}
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("SetupInferenceReplicaWebhook: build clientset: %w", err)
	}
	runtimeSettings, err := controllerconfig.NewServingRuntimeConfig(clientset)
	if err != nil {
		return fmt.Errorf("SetupInferenceReplicaWebhook: load servingRuntime configuration: %w", err)
	}
	server.Register("/validate-ome-io-v1beta1-inferencereplica", &webhook.Admission{Handler: &irwebhook.Validator{
		InheritMaxDepth: runtimeSettings.InheritMaxDepth,
		Decoder:         admission.NewDecoder(mgr.GetScheme()),
		Reader:          mgr.GetAPIReader(),
		Clientset:       clientset,
		ConfigCache:     controllerconfig.NewConfigCache(0),
	}})
	return nil
}

package main

import (
	"fmt"
	"path/filepath"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/quota/tree"
	quotawebhook "sigs.k8s.io/ome/pkg/webhook/admission/acceleratorquota"
)

const quotaValidatorPath = "/validate-ome-io-v1beta1-acceleratorquota"

type quotaValidationOptions struct {
	MaxTreeDepth *int `json:"maxTreeDepth"`
}

// Quota admission uses the quota manager's handler and uncached read-only
// identity. Its reserved root name is the API's wire-contract identity.
func quotaWebhook(options *quotaValidationOptions, kubeconfig string) (*admission.Webhook, error) {
	if options == nil {
		return nil, nil
	}
	if options.MaxTreeDepth == nil || *options.MaxTreeDepth < 0 {
		return nil, fmt.Errorf("quotaValidation.maxTreeDepth must be supplied and nonnegative")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	reader, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, err
	}
	return &admission.Webhook{Handler: &quotawebhook.Validator{
		Client: reader, Decoder: admission.NewDecoder(scheme),
		Options: tree.Options{RootName: v1beta1.AcceleratorQuotaRootName, MaxDepth: *options.MaxTreeDepth},
	}}, nil
}

// probedKinds are the manifest kinds plus the requested kinds.
func probedKinds(root, requested string) (map[string]bool, error) {
	objects, err := documents(filepath.Join(root, "proposed.yaml"))
	if err != nil {
		return nil, err
	}
	kinds := map[string]bool{}
	for _, obj := range objects {
		kinds[obj.GetKind()] = true
	}
	for _, kind := range strings.Split(requested, ",") {
		kinds[kind] = true
	}
	return kinds, nil
}

// requireSelectedSchemas refuses a probed extra kind the selected schemas
// do not carry.
func requireSelectedSchemas(env *envtest.Environment, kinds map[string]bool) error {
	for kind := range additionalProbeKinds {
		if !kinds[kind] {
			continue
		}
		found := false
		for _, crd := range env.CRDs {
			found = found || crd.Spec.Names.Kind == kind
		}
		if !found {
			return fmt.Errorf("missing selected CRD for required kind %q", kind)
		}
	}
	return nil
}

// countQuotaWebhooks counts the selected hooks serving the quota path.
func countQuotaWebhooks(env *envtest.Environment) int {
	quotaHooks := 0
	for _, config := range env.WebhookInstallOptions.ValidatingWebhooks {
		for _, hook := range config.Webhooks {
			if path, ok := servicePath(hook.ClientConfig); ok && path == quotaValidatorPath {
				quotaHooks++
			}
		}
	}
	return quotaHooks
}

// A plan that uses quota validation needs one quota webhook and a nonnegative depth.
func requireQuotaSetup(plan clusterPlan, kinds map[string]bool, quotaHooks int) error {
	if !kinds["AcceleratorQuota"] && quotaHooks == 0 && plan.QuotaValidation == nil {
		return nil
	}
	if quotaHooks != 1 {
		return fmt.Errorf("expected one selected quota-manager webhook, got %d", quotaHooks)
	}
	if plan.QuotaValidation == nil || plan.QuotaValidation.MaxTreeDepth == nil || *plan.QuotaValidation.MaxTreeDepth < 0 {
		return fmt.Errorf("quotaValidation.maxTreeDepth must match the selected quota manager")
	}
	return nil
}

// checkAdditionalProbeCoverage refuses a run whose extra probes lack their
// schema or whose quota setup disagrees with the plan.
func checkAdditionalProbeCoverage(env *envtest.Environment, plan clusterPlan, root, requested string) error {
	kinds, err := probedKinds(root, requested)
	if err != nil {
		return err
	}
	if err := requireSelectedSchemas(env, kinds); err != nil {
		return err
	}
	return requireQuotaSetup(plan, kinds, countQuotaWebhooks(env))
}

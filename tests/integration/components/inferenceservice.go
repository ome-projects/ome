package components

import (
	"context"
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	v1beta1isvccontroller "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic"
	trafficfactory "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic/factory"
)

// InferenceServiceOption mutates the ISVC reconciler before it is
// registered. Functional-options pattern keeps SetupInferenceService's
// signature stable as the reconciler accumulates dependencies.
type InferenceServiceOption func(*inferenceServiceOpts)

type inferenceServiceOpts struct {
	trafficTranslator         traffic.Translator
	quotaAcceleratorResources []string
	recorder                  record.EventRecorder
	// configure adjusts the reconciler once SetupInferenceService has built
	// it and before it registers it.
	configure []func(*v1beta1isvccontroller.InferenceServiceReconciler)
}

// WithTrafficTranslator pins the active traffic translator
// for the test. When unset, SetupInferenceService runs the factory
// against the manager's rest.Config so the translator matches what
// the cluster's installed CRDs would yield in production (Envoy
// Gateway when the BTP CRD is loaded via framework.EnvoyGateway,
// Noop otherwise).
func WithTrafficTranslator(tr traffic.Translator) InferenceServiceOption {
	return func(o *inferenceServiceOpts) { o.trafficTranslator = tr }
}

// WithISVCRecorder sets the recorder the ISVC reconciler raises its Events
// through. Unset, the reconciler records through the manager's own
// recorder, which runs under client-go's default per-object event budget;
// a suite that counts Events on a churning object supplies a recorder
// built under the configured budget (util.EventRecorderConfigJSON).
func WithISVCRecorder(recorder record.EventRecorder) InferenceServiceOption {
	return func(o *inferenceServiceOpts) { o.recorder = recorder }
}

// WithQuotaAcceleratorResources names the resources that put a Component under
// the quota backend, mirroring the manager's --accelerator-resources flag. Only
// a suite asserting that a cpu-only Component sheds its Kueue queue-name label
// needs it; unset governs every Component, which is what every other suite
// expects.
func WithQuotaAcceleratorResources(names ...string) InferenceServiceOption {
	return func(o *inferenceServiceOpts) { o.quotaAcceleratorResources = names }
}

// SetupInferenceService registers the InferenceServiceReconciler with
// the supplied manager. Constructs a kubernetes.Clientset from the
// manager's rest.Config (the reconciler reads ConfigMaps via Clientset
// rather than the cached client). Events go through the recorder
// WithISVCRecorder supplies, else through mgr.GetEventRecorderFor.
//
// The reconciler fetches DeployConfig / IngressConfig from in-cluster
// ConfigMaps on each reconcile; tests do not pre-build those configs
// here.
func SetupInferenceService(ctx context.Context, mgr ctrl.Manager, opts ...InferenceServiceOption) error {
	cfg := &inferenceServiceOpts{}
	for _, o := range opts {
		o(cfg)
	}

	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("SetupInferenceService: build clientset: %w", err)
	}

	translator := cfg.trafficTranslator
	if translator == nil {
		// The Istio translator renders its route host under the cluster
		// domain the seeded ConfigMap names, as the manager binary does.
		clusterDomain, err := controllerconfig.ClusterDomainCached(nil, clientset)
		if err != nil {
			return fmt.Errorf("SetupInferenceService: read ingress.clusterDomain: %w", err)
		}
		tr, err := trafficfactory.New(mgr.GetConfig(), clusterDomain)
		if err != nil {
			return fmt.Errorf("SetupInferenceService: traffic factory: %w", err)
		}
		translator = tr
	}
	trafficReconciler := traffic.NewReconciler(mgr.GetClient(), mgr.GetScheme(), translator)
	decoder, err := InstanceStatusDecoderFromConfig(clientset)
	if err != nil {
		return fmt.Errorf("SetupInferenceService: load status representation settings: %w", err)
	}

	runtimeSettings, err := controllerconfig.NewServingRuntimeConfig(clientset)
	if err != nil {
		return fmt.Errorf("SetupInferenceService: load servingRuntime configuration: %w", err)
	}

	recorder := cfg.recorder
	if recorder == nil {
		recorder = mgr.GetEventRecorderFor("InferenceService")
	}
	r := &v1beta1isvccontroller.InferenceServiceReconciler{
		InheritMaxDepth:       runtimeSettings.InheritMaxDepth,
		Client:                mgr.GetClient(),
		Clientset:             clientset,
		Log:                   ctrl.Log.WithName("InferenceService"),
		Scheme:                mgr.GetScheme(),
		Recorder:              recorder,
		InstanceStatusDecoder: decoder,
		TrafficReconciler:     trafficReconciler,

		QuotaAcceleratorResources: cfg.quotaAcceleratorResources,
	}
	for _, configure := range cfg.configure {
		configure(r)
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SetupInferenceService: SetupWithManager: %w", err)
	}
	return nil
}

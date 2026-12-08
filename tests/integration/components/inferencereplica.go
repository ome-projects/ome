package components

import (
	"context"
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	inferencereplica "sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
)

// InferenceReplicaOption mutates the IR reconciler before it is
// registered. Functional-options pattern mirrors
// SetupInferenceService so the signature stays stable as the
// reconciler accumulates dependencies.
type InferenceReplicaOption func(*inferenceReplicaOpts)

type inferenceReplicaOpts struct {
	maxConcurrentReconciles int
	recorder                record.EventRecorder
}

// WithIRRecorder sets the recorder the IR reconciler raises its Events
// through. Unset, the reconciler records through the manager's own
// recorder, which runs under client-go's default per-object event budget;
// a suite that counts Events on a churning object supplies a recorder
// built under the configured budget (util.EventRecorderConfigJSON).
func WithIRRecorder(recorder record.EventRecorder) InferenceReplicaOption {
	return func(o *inferenceReplicaOpts) { o.recorder = recorder }
}

// SetupInferenceReplica registers the InferenceReplica reconciler with
// the supplied manager. Mirrors SetupInferenceService and the
// production wiring in cmd/manager/main.go: the reconciler is a plain
// struct carrying Client / Log / APIReader / Recorder, and every suite
// with an in-process manager wires it through here.
//
// The IR reconciler is the second half of the OMENative path: the ISVC
// controller projects a per-Component InferenceReplica object, and this
// controller turns it into pods + status (and flips
// InstanceStatus.Admitted once the pods are created and not admission-
// gated). SetupWithManager discovers the scheduler-plugins PodGroup CRD
// and seeds an Expectations cache. TPU slices are provisioned only when
// the ConfigMap carries a tpuSliceProvisioning block and the Slice CRD is
// served, as in production.
func SetupInferenceReplica(ctx context.Context, mgr ctrl.Manager, opts ...InferenceReplicaOption) error {
	r, err := newInferenceReplicaReconciler(mgr, opts...)
	if err != nil {
		return err
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SetupInferenceReplica: SetupWithManager: %w", err)
	}
	return nil
}

// newInferenceReplicaReconciler builds the reconciler SetupInferenceReplica
// registers: the startup-scoped settings (pod batch sizes, the status
// representation, TPU slice provisioning) come from the seeded
// inferenceservice-config through a clientset, as in cmd/manager.
func newInferenceReplicaReconciler(mgr ctrl.Manager, opts ...InferenceReplicaOption) (*inferencereplica.Reconciler, error) {
	cfg := &inferenceReplicaOpts{}
	for _, o := range opts {
		o(cfg)
	}
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return nil, fmt.Errorf("SetupInferenceReplica: create clientset: %w", err)
	}
	podBatchSizes, err := controllerconfig.LoadPodBatchSizes(clientset)
	if err != nil {
		return nil, fmt.Errorf("SetupInferenceReplica: load lifecycle scale settings: %w", err)
	}
	statusConfig, err := controllerconfig.NewOMENativeStatusConfig(clientset)
	if err != nil {
		return nil, fmt.Errorf("SetupInferenceReplica: load omenativeStatus configuration: %w", err)
	}
	tpuSliceConfig, err := controllerconfig.NewTPUSliceProvisioningConfig(clientset)
	if err != nil {
		return nil, fmt.Errorf("SetupInferenceReplica: load tpuSliceProvisioning configuration: %w", err)
	}
	selector, err := managerRuntimeSelector(mgr)
	if err != nil {
		return nil, fmt.Errorf("SetupInferenceReplica: load runtime inheritance limit: %w", err)
	}

	recorder := cfg.recorder
	if recorder == nil {
		recorder = mgr.GetEventRecorderFor("InferenceReplica")
	}
	return &inferencereplica.Reconciler{
		Client:                   mgr.GetClient(),
		Clientset:                clientset,
		Log:                      ctrl.Log.WithName("InferenceReplica"),
		APIReader:                mgr.GetAPIReader(),
		RuntimeSelector:          selector,
		InstanceStatusDecoder:    irstatus.NewDecoder(statusConfig.DecodeBound()),
		InstanceStatusTarget:     statusConfig.InstanceStatusEncoding,
		Recorder:                 recorder,
		MaxConcurrentReconciles:  cfg.maxConcurrentReconciles,
		ScaleUpPodBatchSize:      podBatchSizes.ScaleUp,
		ScaleDownPodBatchSize:    podBatchSizes.ScaleDown,
		ScaleDownRequeueInterval: podBatchSizes.ScaleDownRequeueInterval,
		RepairBatchSize:          podBatchSizes.Repair,
		TPUSliceProvisioning:     tpuSliceConfig,
	}, nil
}

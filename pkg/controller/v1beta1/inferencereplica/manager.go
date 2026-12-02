package inferencereplica

import (
	"context"
	"fmt"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/tpuslice/gke"
	"sigs.k8s.io/ome/pkg/utils"
)

// controllerOptions configures the replica work queue.
//
// MaxConcurrentReconciles parallelizes reconciles for distinct replicas; zero
// (unset) falls back to controller-runtime's single-worker default.
//
// The queue is first in, first out. A priority queue would put every replica
// the manager lists at startup below every replica with a fresh event, and a
// requeue keeps the priority it had. A replica whose progress comes only from
// its own requeues, such as a teardown or scale-down wave in flight when the
// manager restarts, would then wait for as long as other replicas keep the
// queue busy.
func (r *Reconciler) controllerOptions() controller.Options {
	return controller.Options{
		MaxConcurrentReconciles: r.MaxConcurrentReconciles,
		UsePriorityQueue:        ptr.To(false),
	}
}

// SetupWithManager wires the Reconciler into the controller manager.
//
// Watches:
//   - InferenceReplica (primary): re-enqueue on spec / status changes.
//   - InferenceReplica (peers): a replica's generation, projected parent
//     generation or revision status changing enqueues the serving peers
//     of its parent, which pair their pods on its roll target and hold
//     while it lags.
//   - InferenceReplica (held peers): a replica's serving counters changing
//     enqueues the serving peers whose recorded RolloutHold waits on them
//     (a pairing or ratio denial); a peer nothing is held on wakes no one.
//   - Pods: a custom handler that BOTH updates the Expectations cache
//     (ObservedCreate / ObservedDelete) AND re-enqueues the owning IR.
//     The expectations update is load-bearing: the workload dispatcher's
//     destructive steps (surge-pod create, old-pod delete during
//     SurgeThenDrain / RecreatePod / Migrate) gate on
//     ExpectationsCache().Satisfied(). Without an observer feeding the
//     SAME cache the dispatcher reads, those gates only release on the
//     2-minute TTL — every rollout stalls with the Instance pinned at
//     Phase=Updating and readyReplicas=0. Owns(Pod) alone would
//     re-enqueue but never feed the cache, so we use Watches with the
//     observe-then-enqueue handler instead.
//   - ControllerRevisions (owned): re-enqueue on revision GC so the
//     workload-side retention sweep doesn't fight a manual delete.
//   - HorizontalPodAutoscaler (owned): re-enqueue when the dispatcher-
//     emitted HPA changes — the status writer mirrors
//     HPA.Status.Conditions onto the IR / ISVC status surface.
//   - ScaledObject (owned): watched only when the KEDA CRD is present
//     (probed at setup); an unconditional watch would fail manager
//     startup when KEDA is absent (cache-sync timeout).
//   - TPU slices: watched only when TPU slice provisioning is configured
//     and the Slice CRD is present (probed at setup). A slice event
//     enqueues the InferenceReplica it was provisioned for, so a slice
//     turning ready releases its withheld pods and a released slice
//     completes teardown. The leader also reports the slices by state.
//   - Kueue Workloads: watched only when TPU slices are provisioned, a TPU
//     slice admission check is configured and the Workload CRD is present
//     (probed at setup). A reserved quota or a moved check state enqueues
//     the InferenceReplica whose pods own the Workload, which answers the
//     check from its slice's state.
//   - ServingRuntime / ClusterServingRuntime / BaseModel / ClusterBaseModel:
//     mapped through the reference indexes onto the replicas that render
//     their pods from modelRef or runtimeRef (watches.go).
//   - InferenceService events enqueue the standalone replicas named in
//     either the old or the new service spec.
//
// Services / PodMonitor are NOT watched: the IR re-reconciles its
// headless Service unconditionally every pass (drift self-heals on the
// next reconcile), and the routing Services / PodMonitor belong to the
// ISVC controller — the IR controller can't observe-only on resources
// it doesn't manage without confusing the owner-ref shape.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Own an Expectations cache so this controller is self-consistent:
	// the same instance is read by the workload dispatcher (via
	// Deps.Expectations below — Reconcile threads r.Expectations) and
	// written by the pod event handler. Mirrors how the ISVC controller
	// seeds workloadtypes.NewExpectations(). When nil the workload dispatcher
	// would fall back to the global singleton, which the pod handler does
	// not feed.
	if r.Expectations == nil {
		r.Expectations = workloadtypes.NewExpectations()
	}
	if r.Clock == nil {
		r.Clock = clock.RealClock{}
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	// Cache dynamically resolved lifecycle settings with the shared controller
	// cache. The flag-driven TTL keeps those ConfigMap edits applying without a
	// restart.
	if r.ConfigCache == nil {
		r.ConfigCache = controllerconfig.NewConfigCache(r.ConfigCacheTTL)
	}
	// Discover the scheduler-plugins PodGroup CRD once at setup (mirrors the
	// ISVC controller). Gates per-Instance PodGroup creation for multi-pod
	// Instances; absence is a degradation surface, not a hard fail (the
	// reconciler stamps GangSchedulingUnavailable and skips PodGroup creation).
	podGroupFound, err := utils.IsCrdAvailable(mgr.GetConfig(), schedulingv1alpha1.SchemeGroupVersion.String(), constants.PodGroupKind)
	if err != nil {
		return err
	}
	r.GangSchedulingAvailable = podGroupFound
	if podGroupFound {
		if err := workloadgang.RegisterPodGroupControllerUIDIndex(context.Background(), mgr.GetFieldIndexer()); err != nil {
			return fmt.Errorf("inferencereplica: register PodGroup controller UID index: %w", err)
		}
	}
	if err := r.validateWiring(); err != nil {
		return err
	}

	// Optional CRD (mirrors the ISVC controller): only watch ScaledObject when
	// present, else manager startup fails on cache sync when KEDA is absent.
	kedaFound, err := utils.IsCrdAvailable(mgr.GetConfig(), kedav1.SchemeGroupVersion.String(), constants.KEDAScaledObjectKind)
	if err != nil {
		return err
	}
	// TPU slices are provisioned only when configured and the Slice CRD is
	// installed at setup: a watch on an absent CRD fails manager startup.
	sliceFound := false
	if r.TPUSliceProvisioning != nil {
		if err := sliceprovision.CheckConfig(r.TPUSliceProvisioning); err != nil {
			return fmt.Errorf("inferencereplica: TPU slice provisioning: %w", err)
		}
		if sliceFound, err = utils.IsCrdAvailable(mgr.GetConfig(), gke.GroupVersion.String(), gke.Kind); err != nil {
			return err
		}
		if sliceFound {
			r.sliceReader = mgr.GetCache()
			sliceprovision.InitSeries(r.TPUSliceProvisioning)
			if err := mgr.GetFieldIndexer().IndexField(context.Background(), &v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor); err != nil {
				return fmt.Errorf("inferencereplica: register InferenceReplica UID index: %w", err)
			}
			if err := mgr.Add(r.reportSliceStates(mgr.GetCache(), mgr.GetCache())); err != nil {
				return fmt.Errorf("inferencereplica: add TPU slice state reporting: %w", err)
			}
		} else {
			r.Log.Info("The InferenceReplica controller won't provision TPU slices because the " + gke.GroupVersion.String() + " " + gke.Kind + " CRD is not available; pods are created without slices until it is installed and the manager restarts.")
		}
	}

	watchWorkloads := false
	if sliceFound && r.TPUSliceProvisioning.AdmissionCheck != nil {
		workloadFound, err := utils.IsCrdAvailable(mgr.GetConfig(), kueue.SchemeGroupVersion.String(), "Workload")
		if err != nil {
			return err
		}
		if watchWorkloads, err = r.setupSliceAdmission(context.Background(), mgr.GetFieldIndexer(), mgr.GetCache(), workloadFound); err != nil {
			return err
		}
	}

	b := ctrl.NewControllerManagedBy(mgr).
		WithOptions(r.controllerOptions()).
		For(&v1beta1.InferenceReplica{}).
		Owns(&appsv1.ControllerRevision{}).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{})
	if podGroupFound {
		b = b.Owns(&schedulingv1alpha1.PodGroup{}, builder.WithPredicates(podGroupPredicate()))
	}
	if kedaFound {
		b = b.Owns(&kedav1.ScaledObject{})
	} else {
		r.Log.Info("The InferenceReplica controller does not watch keda.sh/v1alpha1/ScaledObject because the CRD is not installed; ScaledObject changes will not trigger replica reconciles until KEDA is installed and the manager restarts.")
	}
	if sliceFound {
		b = b.Watches(gke.NewObject(), r.tpuSliceEventHandler())
	}
	if watchWorkloads {
		b = b.Watches(&kueue.Workload{}, handler.EnqueueRequestsFromMapFunc(r.workloadToIR), builder.WithPredicates(workloadAdmissionPredicate()))
	}
	if err := b.
		Watches(
			&corev1.Pod{},
			newPodEventHandler(r.Expectations),
			builder.WithPredicates(managedByOMENativePredicate()),
		).
		// A serving peer's roll target and status freshness gate what this
		// replica renders (resolvePeerRevisions), so the peer's projection
		// and status transitions enqueue its siblings: a pass held on a
		// lagging peer is released by the catch-up it waits for.
		Watches(
			&v1beta1.InferenceReplica{},
			handler.EnqueueRequestsFromMapFunc(r.peerReplicasOf),
			builder.WithPredicates(peerRevisionPredicate()),
		).
		// A peer's progress can release a hold or open a batch during a pause.
		Watches(
			&v1beta1.InferenceReplica{},
			handler.EnqueueRequestsFromMapFunc(r.heldPeerReplicasOf),
			builder.WithPredicates(peerCounterPredicate()),
		).
		// EndpointSlice events for OMENative drain Services (per-Component
		// headless + per-revision routed) enqueue the owning IR so the
		// SurgeThenDrain / RecreatePod drain step reacts to kube-proxy
		// convergence immediately instead of waiting on the
		// workloadops.UpdateRequeueInterval poll tick. The mapper rejects
		// slices that don't target an OMENative drain Service.
		Watches(
			&discoveryv1.EndpointSlice{},
			handler.EnqueueRequestsFromMapFunc(r.endpointSliceToIR),
		).
		// A Node deleted under a replica's pods raises no pod event, and
		// the pods on it are read as gone only by a pass; the deletion
		// enqueues every replica with a pod on it so that pass runs now.
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.replicasOnNode),
			builder.WithPredicates(nodeDeletePredicate()),
		).
		// A replica that renders from modelRef or runtimeRef re-renders when
		// the runtime it names (or one it inherits from), any runtime it may
		// select, or its model changes. Status changes count: a sharded model
		// turning Ready is what lets a blocked replica render.
		Watches(&v1beta1.ServingRuntime{}, handler.EnqueueRequestsFromMapFunc(r.runtimeToReplicas)).
		Watches(&v1beta1.ClusterServingRuntime{}, handler.EnqueueRequestsFromMapFunc(r.runtimeToReplicas)).
		Watches(&v1beta1.BaseModel{}, handler.EnqueueRequestsFromMapFunc(r.modelToReplicas)).
		Watches(&v1beta1.ClusterBaseModel{}, handler.EnqueueRequestsFromMapFunc(r.modelToReplicas)).
		// Status writes leave the service generation unchanged.
		Watches(
			&v1beta1.InferenceService{},
			handler.EnqueueRequestsFromMapFunc(composerToReplicas),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Complete(r); err != nil {
		return err
	}
	// The mappers of the runtime and model watches list through these
	// indexes; the cache accepts them until the manager starts.
	if err := RegisterReferenceIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return fmt.Errorf("inferencereplica: %w", err)
	}
	// A scale-down reads the cordoned nodes through this index, so the
	// read costs the cordoned nodes, not every Node in the cluster.
	if err := query.RegisterNodeUnschedulableIndex(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return fmt.Errorf("inferencereplica: register Node unschedulable index: %w", err)
	}
	// The Node watch maps a deleted Node to the replicas with a pod on it
	// through this index, so the read costs those pods, not every pod.
	if err := query.RegisterPodNodeNameIndex(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return fmt.Errorf("inferencereplica: register Pod node-name index: %w", err)
	}
	if err := irprojector.EnsureReplicaRefIndex(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return fmt.Errorf("inferencereplica: %w", err)
	}
	return nil
}

// validateWiring rejects a mis-wired reconciler at setup. The
// authoritative (live) reader is a correctness dependency — see
// workload/types AuthoritativeReader. The status write target has no
// default, so a reconciler constructed without one must not register.
func (r *Reconciler) validateWiring() error {
	if r.APIReader == nil {
		return fmt.Errorf("inferencereplica: APIReader (AuthoritativeReader) must be wired")
	}
	switch r.InstanceStatusTarget {
	case irstatus.EncodingDenseV1:
		return nil
	case irstatus.EncodingColumnarV2:
		if r.InstanceStatusDecoder.MaxDecodedInstances() == 0 {
			return fmt.Errorf("inferencereplica: a %s InstanceStatusTarget requires the maxDecodedInstances bound on InstanceStatusDecoder", irstatus.EncodingColumnarV2)
		}
		return nil
	default:
		return fmt.Errorf("inferencereplica: InstanceStatusTarget must be %s or %s from the omenativeStatus configuration, got %q",
			irstatus.EncodingDenseV1, irstatus.EncodingColumnarV2, r.InstanceStatusTarget)
	}
}

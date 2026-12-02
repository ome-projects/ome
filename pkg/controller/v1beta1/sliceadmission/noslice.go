package sliceadmission

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
)

const (
	// noSliceMessage is the message of the Ready state NoSliceReconciler
	// writes.
	noSliceMessage = "The workload's pods need no TPU slice from OME"
	// replicaKind is the kind of the object whose pods run on the slices
	// OME provisions.
	replicaKind = "InferenceReplica"
)

// NoSliceReconciler answers Ready on each Workload that lists one of the
// AdmissionChecks Checks finds, unless a pod that owns the Workload is an
// InferenceReplica's pod confined to a slice by the node label SliceLabel:
// that Workload belongs to the replica's pass, which answers from the
// slice's state. Every other Workload gets Ready: a Job, plain pods on a
// slice or not, or a replica's pods on a static pool. Kueue accepts Ready
// before it reserves quota, so the answer does not wait for one.
type NoSliceReconciler struct {
	Client client.Client
	// APIReader reads live the owner pods the manager's cache does not
	// hold: the cache holds only OME's pods.
	APIReader  client.Reader
	Checks     Checks
	SliceLabel string
	Clock      clock.PassiveClock
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads/status,verbs=get;patch

// Reconcile answers Ready on the Workload when its pods need no slice.
func (r *NoSliceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	wl := &kueue.Workload{}
	if err := r.Client.Get(ctx, req.NamespacedName, wl); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ours, err := r.Checks.Names(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	d, ok := Decide(wl, ours)
	if !ok || d.State == kueue.CheckStateReady {
		return ctrl.Result{}, nil
	}
	confined, err := r.confined(ctx, wl)
	if err != nil || confined {
		return ctrl.Result{}, err
	}
	err = Answer(ctx, r.Client, wl, d,
		sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: noSliceMessage}, 0, r.Clock.Now())
	switch {
	case apierrors.IsConflict(err):
		// Kueue wrote the Workload since the cache read it: decide again
		// from the newer copy.
		return ctrl.Result{Requeue: true}, nil
	case apierrors.IsNotFound(err):
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, err
}

// confined reports whether one of the pods that own wl is an
// InferenceReplica's pod confined to a slice, or may be: an owner pod that
// is gone leaves the Workload alone, as Kueue finishes it.
func (r *NoSliceReconciler) confined(ctx context.Context, wl *kueue.Workload) (bool, error) {
	for _, ref := range wl.OwnerReferences {
		if ref.Kind != "Pod" || ref.APIVersion != corev1.SchemeGroupVersion.String() {
			continue
		}
		pod, found, err := r.ownerPod(ctx, wl.Namespace, ref.Name)
		if err != nil {
			return false, err
		}
		if !found || pod.UID != ref.UID || (pod.Spec.NodeSelector[r.SliceLabel] != "" && controlledByReplica(pod)) {
			return true, nil
		}
	}
	return false, nil
}

// controlledByReplica reports whether an InferenceReplica controls pod.
func controlledByReplica(pod *corev1.Pod) bool {
	owner := metav1.GetControllerOf(pod)
	return owner != nil && owner.Kind == replicaKind &&
		schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).Group == v1beta1.SchemeGroupVersion.Group
}

// ownerPod reads the pod from the cache, and live when the cache lacks it.
func (r *NoSliceReconciler) ownerPod(ctx context.Context, namespace, name string) (*corev1.Pod, bool, error) {
	key := client.ObjectKey{Namespace: namespace, Name: name}
	pod := &corev1.Pod{}
	err := r.Client.Get(ctx, key, pod)
	if apierrors.IsNotFound(err) {
		err = r.APIReader.Get(ctx, key, pod)
	}
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read pod %s/%s: %w", namespace, name, err)
	}
	return pod, true, nil
}

// SetupWithManager watches the Workloads with a check that is not Ready.
func (r *NoSliceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	waiting := predicate.NewPredicateFuncs(func(o client.Object) bool {
		wl, ok := o.(*kueue.Workload)
		if !ok {
			return false
		}
		for _, s := range wl.Status.AdmissionChecks {
			if s.State != kueue.CheckStateReady {
				return true
			}
		}
		return false
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&kueue.Workload{}, builder.WithPredicates(waiting)).
		Named("tpuslice-noslice").
		Complete(r)
}

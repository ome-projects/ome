// Package sliceadmission answers the Kueue admission checks that hold a
// queued workload until its TPU slices are provisioned.
package sliceadmission

import (
	"context"
	"fmt"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const (
	// ReasonActive is the reason of the Active condition the reconciler sets.
	ReasonActive = "Active"
)

// AdmissionCheckReconciler keeps every AdmissionCheck whose controllerName is
// ControllerName marked Active. Kueue admits no workload through a
// ClusterQueue while one of its admission checks is not active, so without
// this every such queue stays closed.
type AdmissionCheckReconciler struct {
	client.Client
	ControllerName string
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=admissionchecks,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=admissionchecks/status,verbs=get;update;patch

// Reconcile marks the AdmissionCheck Active when it is one of ours.
func (r *AdmissionCheckReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ac := &kueue.AdmissionCheck{}
	if err := r.Get(ctx, req.NamespacedName, ac); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if ac.Spec.ControllerName != r.ControllerName {
		return ctrl.Result{}, nil
	}
	changed := apimeta.SetStatusCondition(&ac.Status.Conditions, metav1.Condition{
		Type:               kueue.AdmissionCheckActive,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonActive,
		Message:            "The controller provisions TPU slices for this admission check",
		ObservedGeneration: ac.Generation,
	})
	if !changed {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Update(ctx, ac); err != nil {
		return ctrl.Result{}, fmt.Errorf("mark admission check %s active: %w", ac.Name, err)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager watches only the AdmissionChecks named for ControllerName.
func (r *AdmissionCheckReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ours := predicate.NewPredicateFuncs(func(o client.Object) bool {
		ac, ok := o.(*kueue.AdmissionCheck)
		return ok && ac.Spec.ControllerName == r.ControllerName
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&kueue.AdmissionCheck{}, builder.WithPredicates(ours)).
		Named("tpuslice-admissioncheck").
		Complete(r)
}

package inferenceservicekeda

import (
	"context"
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	// kedaFinalizer is the finalizer KEDA's operator puts on every
	// ScaledObject; it removes it once the ScaledObject's scaling stopped.
	kedaFinalizer = "finalizer.keda.sh"
	// kedaDefaultHPANamePrefix is the prefix KEDA puts in front of the
	// ScaledObject name when the ScaledObject configures no HPA name.
	kedaDefaultHPANamePrefix = "keda-hpa-"
	// pausedPoll is how often a paused stand-in looks again, so a resumed
	// stand-in reaches every ScaledObject without a new event.
	pausedPoll = 100 * time.Millisecond
)

// kedaOperatorStandIn reconciles ScaledObjects the way KEDA's operator does
// for everything an HPA takeover touches. It adds KEDA's finalizer and
// ScaledObject label. It keeps the HPA the ScaledObject names: an existing HPA
// is updated in place, so it keeps its UID and gets the ScaledObject as its
// controller, and a configured name that changes replaces the HPA. It records
// status.hpaName and reports the ScaledObject Ready. It does not scale
// anything: envtest runs no HPA controller.
//
// The rules follow KEDA's ScaledObject controller (ensureHPAForScaledObjectExists,
// isHpaRenamed, updateHPAIfNeeded) in the github.com/kedacore/keda/v2 version
// go.mod pins.
type kedaOperatorStandIn struct {
	client client.Client
	scheme *runtime.Scheme
	// paused stops the stand-in, modelling a KEDA operator that is slow or
	// down. A paused stand-in neither takes HPAs over nor removes its
	// finalizer from ScaledObjects being deleted.
	paused atomic.Bool
}

// SetupWithManager registers the stand-in on mgr. A suite calls it again on
// every manager restart; the paused state carries over.
func (k *kedaOperatorStandIn) SetupWithManager(mgr ctrl.Manager) error {
	k.client = mgr.GetClient()
	k.scheme = mgr.GetScheme()
	return ctrl.NewControllerManagedBy(mgr).
		Named("keda-operator-stand-in").
		For(&kedav1.ScaledObject{}).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{}).
		Complete(k)
}

func (k *kedaOperatorStandIn) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if k.paused.Load() {
		return ctrl.Result{RequeueAfter: pausedPoll}, nil
	}
	so := &kedav1.ScaledObject{}
	if err := k.client.Get(ctx, req.NamespacedName, so); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if so.DeletionTimestamp != nil {
		if controllerutil.RemoveFinalizer(so, kedaFinalizer) {
			return retryOnConflict(k.client.Update(ctx, so))
		}
		return ctrl.Result{}, nil
	}

	changed := controllerutil.AddFinalizer(so, kedaFinalizer)
	if so.Labels[kedav1.ScaledObjectOwnerAnnotation] != so.Name {
		if so.Labels == nil {
			so.Labels = map[string]string{}
		}
		so.Labels[kedav1.ScaledObjectOwnerAnnotation] = so.Name
		changed = true
	}
	if changed {
		return retryOnConflict(k.client.Update(ctx, so))
	}

	hpaName, err := k.ensureHPA(ctx, so)
	if err != nil {
		return retryOnConflict(err)
	}
	ready := so.Status.Conditions.GetReadyCondition()
	if so.Status.HpaName == hpaName && ready.IsTrue() {
		return ctrl.Result{}, nil
	}
	conditions := kedav1.GetInitializedConditions()
	conditions.SetReadyCondition(metav1.ConditionTrue, kedav1.ScaledObjectConditionReadySuccessReason, kedav1.ScaledObjectConditionReadySuccessMessage)
	so.Status.Conditions = *conditions
	so.Status.HpaName = hpaName
	return retryOnConflict(k.client.Status().Update(ctx, so))
}

// ensureHPA keeps the HPA the ScaledObject names and returns its name.
func (k *kedaOperatorStandIn) ensureHPA(ctx context.Context, so *kedav1.ScaledObject) (string, error) {
	lookup := so.Status.HpaName
	if lookup == "" {
		lookup = kedaHPAName(so)
	}
	desired, err := k.desiredHPA(so)
	if err != nil {
		return "", err
	}
	found := &autoscalingv2.HorizontalPodAutoscaler{}
	err = k.client.Get(ctx, types.NamespacedName{Namespace: so.Namespace, Name: lookup}, found)
	switch {
	case apierrors.IsNotFound(err):
		return desired.Name, k.client.Create(ctx, desired)
	case err != nil:
		return "", err
	case found.Name != desired.Name:
		if err := k.client.Delete(ctx, found); err != nil && !apierrors.IsNotFound(err) {
			return "", err
		}
		return desired.Name, k.client.Create(ctx, desired)
	}
	if len(desired.Spec.Metrics) != len(found.Spec.Metrics) ||
		!equality.Semantic.DeepEqual(desired.Spec.Behavior, found.Spec.Behavior) ||
		!equality.Semantic.DeepDerivative(desired.Spec, found.Spec) ||
		!equality.Semantic.DeepDerivative(desired.Labels, found.Labels) ||
		!equality.Semantic.DeepDerivative(desired.Annotations, found.Annotations) {
		// KEDA updates the HPA without a resourceVersion: the object, and so
		// its UID, stays, and the ScaledObject becomes its only owner.
		return desired.Name, k.client.Update(ctx, desired)
	}
	return desired.Name, nil
}

// desiredHPA is the HPA KEDA builds for the ScaledObject.
func (k *kedaOperatorStandIn) desiredHPA(so *kedav1.ScaledObject) (*autoscalingv2.HorizontalPodAutoscaler, error) {
	name := kedaHPAName(so)
	labels := map[string]string{
		"app.kubernetes.io/name":       name,
		"app.kubernetes.io/part-of":    so.Name,
		"app.kubernetes.io/managed-by": "keda-operator",
	}
	maps.Copy(labels, so.Labels)
	minReplicas := int32(1)
	if so.Spec.MinReplicaCount != nil && *so.Spec.MinReplicaCount > 0 {
		minReplicas = *so.Spec.MinReplicaCount
	}
	maxReplicas := int32(100)
	if so.Spec.MaxReplicaCount != nil {
		maxReplicas = *so.Spec.MaxReplicaCount
	}
	var metrics []autoscalingv2.MetricSpec
	for i, trigger := range so.Spec.Triggers {
		threshold := resource.MustParse("1")
		if value, ok := trigger.Metadata["threshold"]; ok {
			parsed, err := resource.ParseQuantity(value)
			if err != nil {
				return nil, fmt.Errorf("trigger %d threshold %q: %w", i, value, err)
			}
			threshold = parsed
		}
		metrics = append(metrics, autoscalingv2.MetricSpec{
			Type: autoscalingv2.ExternalMetricSourceType,
			External: &autoscalingv2.ExternalMetricSource{
				Metric: autoscalingv2.MetricIdentifier{Name: fmt.Sprintf("s%d-%s", i, trigger.Type)},
				Target: autoscalingv2.MetricTarget{Type: autoscalingv2.AverageValueMetricType, AverageValue: &threshold},
			},
		})
	}
	var behavior *autoscalingv2.HorizontalPodAutoscalerBehavior
	if so.Spec.Advanced != nil && so.Spec.Advanced.HorizontalPodAutoscalerConfig != nil {
		behavior = so.Spec.Advanced.HorizontalPodAutoscalerConfig.Behavior
	}
	hpa := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   so.Namespace,
			Labels:      labels,
			Annotations: so.Annotations,
		},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{
				APIVersion: so.Spec.ScaleTargetRef.APIVersion,
				Kind:       so.Spec.ScaleTargetRef.Kind,
				Name:       so.Spec.ScaleTargetRef.Name,
			},
			MinReplicas: &minReplicas,
			MaxReplicas: maxReplicas,
			Metrics:     metrics,
			Behavior:    behavior,
		},
	}
	if err := controllerutil.SetControllerReference(so, hpa, k.scheme); err != nil {
		return nil, err
	}
	return hpa, nil
}

// kedaHPAName is the HPA name KEDA uses for the ScaledObject.
func kedaHPAName(so *kedav1.ScaledObject) string {
	if so.Spec.Advanced != nil && so.Spec.Advanced.HorizontalPodAutoscalerConfig != nil && so.Spec.Advanced.HorizontalPodAutoscalerConfig.Name != "" {
		return so.Spec.Advanced.HorizontalPodAutoscalerConfig.Name
	}
	return kedaDefaultHPANamePrefix + so.Name
}

// retryOnConflict requeues on an optimistic-lock conflict instead of
// reporting it, as KEDA's operator does: another writer changed the object,
// and the next pass works from the fresh copy.
func retryOnConflict(err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		return ctrl.Result{Requeue: true}, nil
	}
	return ctrl.Result{}, err
}

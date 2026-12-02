package hpa

import (
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ownedscaler"
)

// HPAReconciler brings a Component's HorizontalPodAutoscaler to the desired
// shape.
type HPAReconciler = ownedscaler.Reconciler[*autoscalingv2.HorizontalPodAutoscaler]

// kind is the HorizontalPodAutoscaler as an owned scaler. Its one rule of its
// own: a behavior block OME does not set is left out of the comparison,
// because the apiserver fills one in on every live HPA.
var kind = ownedscaler.Kind[*autoscalingv2.HorizontalPodAutoscaler]{
	Name:      "HorizontalPodAutoscaler",
	Class:     constants.AutoscalerClassHPA,
	Log:       logf.Log.WithName("HPAReconciler").V(1),
	New:       func() *autoscalingv2.HorizontalPodAutoscaler { return &autoscalingv2.HorizontalPodAutoscaler{} },
	SpecEqual: specEqual,
	CopySpec:  func(from, to *autoscalingv2.HorizontalPodAutoscaler) { to.Spec = from.Spec },
}

// NewHPAReconcilerForTarget builds an HPA for a Deployment or an InferenceReplica.
func NewHPAReconcilerForTarget(
	client client.Client,
	componentMeta metav1.ObjectMeta,
	scaleTargetRef autoscalingv2.CrossVersionObjectReference,
	hpaSpec *v1beta1.HPAAutoscaler,
	minReplicas int32,
	maxReplicas int32,
	cpuUtilizationPercent *int32,
) *HPAReconciler {
	return ownedscaler.New(client, kind, createHPA(componentMeta, scaleTargetRef, hpaSpec, minReplicas, maxReplicas, cpuUtilizationPercent))
}

// createHPA prefers explicit metrics over the configured CPU target.
// Without either, Kubernetes supplies the metrics.
func createHPA(
	componentMeta metav1.ObjectMeta,
	scaleTargetRef autoscalingv2.CrossVersionObjectReference,
	hpaSpec *v1beta1.HPAAutoscaler,
	minReplicas int32,
	maxReplicas int32,
	cpuUtilizationPercent *int32,
) *autoscalingv2.HorizontalPodAutoscaler {
	metrics := defaultHPAMetrics(cpuUtilizationPercent)
	var behavior *autoscalingv2.HorizontalPodAutoscalerBehavior
	if hpaSpec != nil {
		if len(hpaSpec.Metrics) > 0 {
			metrics = hpaSpec.Metrics
		}
		if hpaSpec.Behavior != nil {
			behavior = hpaSpec.Behavior
		}
	}
	if behavior == nil {
		behavior = &autoscalingv2.HorizontalPodAutoscalerBehavior{}
	}

	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: componentMeta,
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: scaleTargetRef,
			MinReplicas:    &minReplicas,
			MaxReplicas:    maxReplicas,
			Metrics:        metrics,
			Behavior:       behavior,
		},
	}
}

// defaultHPAMetrics builds a CPU metric when the operator has set a target.
func defaultHPAMetrics(cpuUtilizationPercent *int32) []autoscalingv2.MetricSpec {
	if cpuUtilizationPercent == nil {
		return nil
	}
	utilization := *cpuUtilizationPercent
	return []autoscalingv2.MetricSpec{
		{
			Type: autoscalingv2.ResourceMetricSourceType,
			Resource: &autoscalingv2.ResourceMetricSource{
				Name: corev1.ResourceCPU,
				Target: autoscalingv2.MetricTarget{
					Type:               autoscalingv2.UtilizationMetricType,
					AverageUtilization: &utilization,
				},
			},
		},
	}
}

// specEqual compares the HPA specs, leaving the behavior block out when OME
// does not set one, because the apiserver fills it in on the live object and
// a full comparison would update the HPA on every pass.
func specEqual(desired, existing *autoscalingv2.HorizontalPodAutoscaler) bool {
	desiredSpec := desired.Spec
	existingSpec := existing.Spec
	if behaviorUnmanaged(desiredSpec.Behavior) {
		desiredSpec.Behavior = nil
		existingSpec.Behavior = nil
	}
	// Kubernetes fills an omitted metric on write. Ignore that metric on subsequent reads.
	if len(desiredSpec.Metrics) == 0 {
		existingSpec.Metrics = nil
	}
	return equality.Semantic.DeepEqual(desiredSpec, existingSpec)
}

// behaviorUnmanaged reports whether OME sets no HPA behavior: no block, or
// the empty block createHPA emits when the caller supplies none.
func behaviorUnmanaged(b *autoscalingv2.HorizontalPodAutoscalerBehavior) bool {
	if b == nil {
		return true
	}
	return equality.Semantic.DeepEqual(b, &autoscalingv2.HorizontalPodAutoscalerBehavior{})
}

package autoscaler

import (
	"context"
	"testing"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/keda"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
)

// Autoscaler tests use the same workload and autoscaler ownership fixtures.

// scaledObjectControllerRef is the controller reference KEDA stamps on the
// HPAs it manages.
func scaledObjectControllerRef(so *kedav1.ScaledObject) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion:         kedav1.GroupVersion.String(),
		Kind:               "ScaledObject",
		Name:               so.Name,
		UID:                so.UID,
		Controller:         ptr.To(true),
		BlockOwnerDeletion: ptr.To(true),
	}
}

// simulateKEDATakeover does what KEDA's ScaledObject controller does to the
// HPA a ScaledObject names: it updates that HPA in place, so the UID stays,
// replacing the controller with the ScaledObject and the metrics with the
// ScaledObject's triggers.
func simulateKEDATakeover(t *testing.T, c client.Client, so *kedav1.ScaledObject, hpa *autoscalingv2.HorizontalPodAutoscaler) {
	t.Helper()
	live := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(hpa), live))
	live.OwnerReferences = []metav1.OwnerReference{scaledObjectControllerRef(so)}
	live.Labels = map[string]string{"app.kubernetes.io/managed-by": "keda-operator"}
	live.Annotations = so.Annotations
	live.Spec.ScaleTargetRef = autoscalingv2.CrossVersionObjectReference{
		APIVersion: so.Spec.ScaleTargetRef.APIVersion,
		Kind:       so.Spec.ScaleTargetRef.Kind,
		Name:       so.Spec.ScaleTargetRef.Name,
	}
	live.Spec.Metrics = []autoscalingv2.MetricSpec{{
		Type: autoscalingv2.ExternalMetricSourceType,
		External: &autoscalingv2.ExternalMetricSource{
			Metric: autoscalingv2.MetricIdentifier{Name: "s0-cron"},
			Target: autoscalingv2.MetricTarget{Type: autoscalingv2.AverageValueMetricType},
		},
	}}
	require.NoError(t, c.Update(context.Background(), live))
}

func markScaledObjectReady(t *testing.T, c client.Client, key types.NamespacedName) {
	t.Helper()
	so := &kedav1.ScaledObject{}
	require.NoError(t, c.Get(context.Background(), key, so))
	so.Status.Conditions = kedav1.Conditions{
		{Type: kedav1.ConditionReady, Status: metav1.ConditionTrue, Reason: kedav1.ScaledObjectConditionReadySuccessReason},
	}
	so.Status.HpaName = keda.ConfiguredHPAName(so.Spec.Advanced)
	require.NoError(t, c.Status().Update(context.Background(), so))
}

// Component tests share the autoscaler inputs and default settings.

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// Autoscaler tests share a client and the objects it manages.

// dispatchScheme registers autoscalingv2 + kedav1 so the fake client can
// store both kinds. Mirrors the manager-startup scheme (KEDA is a
// hard dependency; always registered).
func dispatchScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	// The RawDeployment dispatch reads and patches the component Deployment.
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, autoscalingv2.AddToScheme(scheme))
	require.NoError(t, kedav1.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	return scheme
}

// dispatchOwner is the canonical owner-ref the dispatch test fixtures
// stamp on emitted HPAs / SOs. The IR-managed path supplies the live
// InferenceReplica's owner-ref; here we synthesize a stable one so
// assertions on OwnerReferences are deterministic.
func dispatchOwner(name string) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: v1beta1.SchemeGroupVersion.String(),
		Kind:       "InferenceReplica",
		Name:       name,
		UID:        "ir-uid-12345",
		Controller: ptr.To(true),
	}
}

func dispatchISVCOwner(name string) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: v1beta1.SchemeGroupVersion.String(),
		Kind:       "InferenceService",
		Name:       name,
		UID:        "isvc-uid-12345",
		Controller: ptr.To(true),
	}
}

func dispatchManagementLabels(isvcName string, component v1beta1.ComponentType) map[string]string {
	return map[string]string{
		constants.InferenceServicePodLabelKey: isvcName,
		constants.OMEComponentLabel:           string(component),
	}
}

func dispatchModeBridgeIR(namespace, isvcName, name string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       namespace,
			UID:             dispatchOwner(name).UID,
			Labels:          dispatchManagementLabels(isvcName, v1beta1.EngineComponent),
			OwnerReferences: []metav1.OwnerReference{dispatchISVCOwner(isvcName)},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: isvcName},
			Component: v1beta1.EngineComponent,
		},
	}
}

func dispatchDeploymentTargetRef(name string) autoscalingv2.CrossVersionObjectReference {
	return autoscalingv2.CrossVersionObjectReference{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Name:       name,
	}
}

func foreignDispatchOwner(name string) metav1.OwnerReference {
	owner := dispatchOwner(name)
	owner.Name = "other-owner"
	owner.UID = "other-owner-uid"
	return owner
}

// dispatchScaleTargetRef builds the autoscalingv2 ref the IR-managed
// path supplies on every dispatch. Both HPA + KEDA branches pass this
// through to their generators verbatim.
func dispatchScaleTargetRef(name string) autoscalingv2.CrossVersionObjectReference {
	return autoscalingv2.CrossVersionObjectReference{
		APIVersion: v1beta1.SchemeGroupVersion.String(),
		Kind:       "InferenceReplica",
		Name:       name,
	}
}

// existingHPA materializes a stand-in HPA at the canonical key for a
// given Component (Namespace, Name) so cross-class delete tests can
// assert it gets removed.
func existingHPA(namespace, name string, owners ...metav1.OwnerReference) *autoscalingv2.HorizontalPodAutoscaler {
	maxR := int32(3)
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, OwnerReferences: owners},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: dispatchScaleTargetRef(name),
			MaxReplicas:    maxR,
		},
	}
}

// existingScaledObject materializes a stand-in ScaledObject at the
// canonical KEDA key (utils.GetScaledObjectName(name)) for cross-class
// delete tests.
func existingScaledObject(namespace, name string, owners ...metav1.OwnerReference) *kedav1.ScaledObject {
	maxR := int32(3)
	return &kedav1.ScaledObject{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       namespace,
			Name:            utils.GetScaledObjectName(name),
			OwnerReferences: owners,
		},
		Spec: kedav1.ScaledObjectSpec{
			ScaleTargetRef: &kedav1.ScaleTarget{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceReplica",
				Name:       name,
			},
			MaxReplicaCount: &maxR,
			Triggers: []kedav1.ScaleTriggers{
				{Type: "cron", Metadata: map[string]string{"timezone": "UTC", "start": "0 0 * * *", "end": "0 12 * * *", "desiredReplicas": "2"}},
			},
		},
	}
}

// kedaAutoscalerBlock builds a minimal KedaAutoscaler with one trigger
// — the KEDA generator's shouldCreateScaledObject gate rejects a zero-
// trigger SO, so every "create SO" case must supply at least one.
func kedaAutoscalerBlock() *v1beta1.KedaAutoscaler {
	return &v1beta1.KedaAutoscaler{
		Triggers: []kedav1.ScaleTriggers{
			{Type: "cron", Metadata: map[string]string{"timezone": "UTC", "start": "0 9 * * *", "end": "0 17 * * *", "desiredReplicas": "2"}},
		},
	}
}

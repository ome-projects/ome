package hpa

import (
	"testing"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestCreateHPA_CPUTargetFromTheDeployBlock(t *testing.T) {
	componentMeta := metav1.ObjectMeta{Name: "foo-engine", Namespace: "ns"}
	scaleTargetRef := autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "foo-engine"}

	got := createHPA(componentMeta, scaleTargetRef, nil, 1, 5, ptr.To[int32](60))
	if len(got.Spec.Metrics) != 1 || got.Spec.Metrics[0].Resource == nil || got.Spec.Metrics[0].Resource.Name != v1.ResourceCPU ||
		*got.Spec.Metrics[0].Resource.Target.AverageUtilization != 60 {
		t.Fatalf("configured target 60: got metrics %+v", got.Spec.Metrics)
	}

	bare := createHPA(componentMeta, scaleTargetRef, nil, 1, 5, nil)
	if len(bare.Spec.Metrics) != 0 {
		t.Fatalf("no configured target: want no metric, got %+v", bare.Spec.Metrics)
	}
	live := bare.DeepCopy()
	live.Spec.Metrics = defaultHPAMetrics(ptr.To[int32](80))
	if !specEqual(bare, live) {
		t.Fatal("a server-defaulted metric must not read as a change when OME writes none")
	}
}

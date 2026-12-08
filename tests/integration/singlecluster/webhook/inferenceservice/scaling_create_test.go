package inferenceservice

import (
	"strings"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

var _ = ginkgo.Describe("Admission for two engines with scaling enabled", ginkgo.Ordered, func() {
	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.DescribeTable("refuses the create and returns its reason", func(edit func(*v1beta1.InferenceService), reason string) {
		service := v1beta1testing.MakeInferenceService("invalid-scaling", "isvc-webhook").
			Model(coordCBMName).Runtime(coordCSRName).AutoSync(true).
			Engine(&v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
				MinReplicas: ptr.To(2),
				MaxReplicas: 2,
				Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
			}}).Obj()
		edit(service)
		err := k8sClient.Create(suiteCtx, service)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(reason))
		err = k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(service), &v1beta1.InferenceService{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "reading the refused service returned %v", err)
	},
		ginkgo.Entry("the scaling mode is unsupported", func(s *v1beta1.InferenceService) {
			s.Spec.ScalingPolicy = &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}
		}, "ScalingModeNotImplemented"),
		ginkgo.Entry("KEDA has no triggers", func(s *v1beta1.InferenceService) {
			s.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerKEDA}
		}, "KedaTriggersRequired"),
		ginkgo.Entry("the HPA resource metric has no source", func(s *v1beta1.InferenceService) {
			s.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{
				Class: v1beta1.AutoscalerHPA,
				HPA:   &v1beta1.HPAAutoscaler{Metrics: []autoscalingv2.MetricSpec{{Type: autoscalingv2.ResourceMetricSourceType}}},
			}
		}, "HPAMetricMalformed"),
		ginkgo.Entry("the KEDA idle count equals the minimum", func(s *v1beta1.InferenceService) {
			s.Spec.Engine.Autoscaler = cpuAutoscaler()
			s.Spec.Engine.Autoscaler.Keda.IdleReplicaCount = ptr.To[int32](2)
		}, "KedaIdleBelowMin"),
		ginkgo.Entry("the service annotation and the engine both select an autoscaler", func(s *v1beta1.InferenceService) {
			s.Annotations = map[string]string{constants.AutoscalerClass: "hpa"}
			s.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
		}, "AutoscalerAnnotationConflict"),
		ginkgo.Entry("the engine refers to a policy while the feature is disabled", func(s *v1beta1.InferenceService) {
			s.Spec.Engine.AutoscalerPolicyRef = &v1beta1.AutoscalerPolicyRef{Name: "example-policy"}
		}, "AutoscalerPolicyFeatureDisabled"),
		ginkgo.Entry("the HPA name on KEDA has 64 characters", func(s *v1beta1.InferenceService) {
			s.Spec.Engine.Autoscaler = cpuAutoscaler()
			s.Spec.Engine.Autoscaler.Keda.Advanced = &kedav1.AdvancedConfig{
				HorizontalPodAutoscalerConfig: &kedav1.HorizontalPodAutoscalerConfig{Name: strings.Repeat("a", 64)},
			}
		}, "KedaHPANameInvalid"),
	)
})

func cpuAutoscaler() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerKEDA,
		Keda: &v1beta1.KedaAutoscaler{Triggers: []kedav1.ScaleTriggers{{
			Type: "cpu", Metadata: map[string]string{"type": "Utilization", "value": "50"},
		}}},
	}
}

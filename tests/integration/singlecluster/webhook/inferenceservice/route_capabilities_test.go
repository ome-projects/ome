package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/pkg/validation"
)

// Route-provider capability admission specs. The suite's validator carries
// an ingress config that renders Gateway API routes, declared able to weight
// revisions, and declares the None provider — what an InferenceService that
// disables its own ingress creation resolves to — unable. A canary's traffic
// percentages need weighted revision routing on the externally routed unit,
// so the same plan admits or is rejected depending on the provider the
// InferenceService's own annotations resolve it to.

// routeCanaryISVC is an OMENative engine canary with a 10% traffic step.
func routeCanaryISVC(name string, annotations map[string]string) *v1beta1.InferenceService {
	isvc := v1beta1testing.MakeInferenceService(name, "isvc-webhook").
		Model(coordCBMName).Runtime(coordCSRName).
		DeploymentMode(constants.OMENative).
		Engine(omeNativeEngine()).
		Obj()
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	for k, v := range annotations {
		isvc.Annotations[k] = v
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			}},
		}},
	}
	return isvc
}

var _ = ginkgo.Describe("InferenceService webhook validation — route provider capabilities", ginkgo.Ordered, func() {

	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.BeforeEach(ensureNamespace)

	ingressDisabled := map[string]string{constants.IngressDisableCreation: "true"}

	ginkgo.It("rejects a canary whose traffic percentages the resolved provider cannot carry → RouteProviderUnsupported", func() {
		err := k8sClient.Create(suiteCtx, routeCanaryISVC("route-caps-none", ingressDisabled))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonRouteProviderUnsupported))
		Expect(err.Error()).To(ContainSubstring(`"None"`))
		Expect(err.Error()).To(ContainSubstring(constants.RouteCapabilityWeightedRevisionRouting))
		Expect(err.Error()).To(ContainSubstring("spec.rollout.groups[0].canary.steps[].traffic"))
	})

	ginkgo.It("admits the same canary on the provider declared able to weight revisions", func() {
		Expect(k8sClient.Create(suiteCtx, routeCanaryISVC("route-caps-gateway", nil))).To(Succeed())
	})

	ginkgo.It("admits an engine canary behind a router on a provider that cannot weight revisions", func() {
		isvc := routeCanaryISVC("route-caps-router", ingressDisabled)
		isvc.Spec.Router = omeNativeRouter()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
	})

	ginkgo.It("admits an unrelated edit to a stored canary the provider cannot carry, and gates a rollout edit", func() {
		isvc := routeCanaryISVC("route-caps-ratchet", nil)
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())

		// Moving the InferenceService onto the None provider is a provider
		// change and is gated.
		moved := isvc.DeepCopy()
		moved.Annotations[constants.IngressDisableCreation] = "true"
		err := k8sClient.Update(suiteCtx, moved)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonRouteProviderUnsupported))

		// An edit that changes neither the intent nor the provider is admitted.
		scaled := isvc.DeepCopy()
		one := 2
		scaled.Spec.Engine.MinReplicas = &one
		Expect(k8sClient.Update(suiteCtx, scaled)).To(Succeed())
	})
})

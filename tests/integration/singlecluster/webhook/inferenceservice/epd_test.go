package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/validation"
)

// omeNativeEncoder mirrors omeNativeEngine for the encoder Component.
func omeNativeEncoder() *v1beta1.EncoderSpec {
	return &v1beta1.EncoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
		PodSpec: v1beta1.PodSpec{Containers: coordRunner()},
	}
}

// chainGroup is one blueGreen group over the encoder, the engine and the
// decoder.
func chainGroup() v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EncoderComponent, v1beta1.EngineComponent, v1beta1.DecoderComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	}
}

// epdISVC is coordISVC with an encoder beside the engine and the decoder.
func epdISVC(name string, groups ...v1beta1.RolloutGroup) *v1beta1.InferenceService {
	isvc := coordISVC(name, groups...)
	isvc.Spec.Encoder = omeNativeEncoder()
	return isvc
}

// Admission for encoder-prefill-decode (EPD) services, end to end through
// the real apiserver and webhook: the shapes an encoder is admitted in, the
// rules it needs (an engine, rollout groups, OMENative for every role, a
// single cluster), and the pairing-protocol and canary rules it widens.
var _ = ginkgo.Describe("InferenceService webhook validation — EPD encoder", ginkgo.Ordered, func() {

	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.BeforeEach(ensureNamespace)

	create := func(isvc *v1beta1.InferenceService) error {
		err := k8sClient.Create(suiteCtx, isvc)
		if err == nil {
			ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, isvc) })
		}
		return err
	}

	ginkgo.It("admits encoder, engine and decoder under one group", func() {
		Expect(create(epdISVC("epd-chain", chainGroup()))).To(Succeed())
	})

	ginkgo.It("admits encoder and engine without a decoder", func() {
		isvc := epdISVC("epd-ep", v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EncoderComponent, v1beta1.EngineComponent},
			BlueGreen:  &v1beta1.GroupBlueGreen{},
		})
		isvc.Spec.Decoder = nil
		Expect(create(isvc)).To(Succeed())
	})

	ginkgo.It("admits four single-role groups, router, decoder, engine, encoder, as one sequence", func() {
		single := func(c v1beta1.ComponentType) v1beta1.RolloutGroup {
			return v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{c}, BlueGreen: &v1beta1.GroupBlueGreen{}}
		}
		isvc := epdISVC("epd-four-groups",
			single(v1beta1.RouterComponent), single(v1beta1.DecoderComponent),
			single(v1beta1.EngineComponent), single(v1beta1.EncoderComponent))
		isvc.Spec.Router = omeNativeRouter()
		Expect(create(isvc)).To(Succeed())
	})

	ginkgo.It("rejects an encoder with no engine", func() {
		isvc := epdISVC("epd-no-engine", chainGroup())
		isvc.Spec.Engine, isvc.Spec.Decoder = nil, nil
		isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EncoderComponent}
		err := create(isvc)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("encoder cannot be specified without engine"))
	})

	ginkgo.It("rejects an encoder on a service without rollout groups", func() {
		err := create(epdISVC("epd-no-groups"))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonEncoderRequiresRolloutGroups))
	})

	ginkgo.It("rejects an encoder beside a RawDeployment router", func() {
		isvc := epdISVC("epd-raw-router", chainGroup())
		router := omeNativeRouter()
		router.Annotations[constants.DeploymentMode] = string(constants.RawDeployment)
		isvc.Spec.Router = router
		err := create(isvc)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonEncoderRequiresOMENative))
		Expect(err.Error()).To(ContainSubstring("spec.router"))
	})

	ginkgo.It("rejects an encoder beside spec.routing", func() {
		isvc := epdISVC("epd-routing", chainGroup())
		isvc.Spec.Routing = &v1beta1.RoutingSpec{}
		err := create(isvc)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonEncoderNotPlaceable))
	})

	ginkgo.It("rejects a canary group that names the engine and the decoder but not the encoder", func() {
		isvc := epdISVC("epd-canary-partial", v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}},
		})
		err := create(isvc)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("declares engine, decoder and encoder, so a canary group naming any of them must name all of them"))
	})

	ginkgo.It("keeps the pairing protocol to the same value or empty while an encoder is declared", func() {
		isvc := epdISVC("epd-protocol", chainGroup())
		isvc.Spec.Rollout.PairingProtocol = ptr.To("embeddings-v1")
		got := pairingBaseline(isvc)

		ginkgo.By("a change to another value is refused")
		got.Spec.Rollout.PairingProtocol = ptr.To("embeddings-v2")
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonPairingProtocolChangeWithEncoder))

		ginkgo.By("clearing the value is admitted")
		got = pairingFetch(isvc.Namespace, isvc.Name)
		got.Spec.Rollout.PairingProtocol = nil
		Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())

		ginkgo.By("setting a value from empty is refused: an earlier value may still serve")
		got = pairingFetch(isvc.Namespace, isvc.Name)
		got.Spec.Rollout.PairingProtocol = ptr.To("embeddings-v2")
		err = k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonPairingProtocolChangeWithEncoder))
	})

	ginkgo.It("adds an encoder to a running service only with an empty pairing protocol", func() {
		isvc := coordISVC("epd-add-encoder", v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			BlueGreen:  &v1beta1.GroupBlueGreen{},
		})
		isvc.Spec.Rollout.PairingProtocol = ptr.To("kv-v1")
		got := pairingBaseline(isvc)
		addEncoder := func(svc *v1beta1.InferenceService) {
			svc.Spec.Encoder = omeNativeEncoder()
			svc.Spec.Rollout.Groups[0].Components = append(svc.Spec.Rollout.Groups[0].Components, v1beta1.EncoderComponent)
		}

		ginkgo.By("adding the encoder while the value stays set is refused: an earlier change may still be rolling")
		addEncoder(got)
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(validation.ReasonEncoderAddedWithPairingProtocol))

		ginkgo.By("adding the encoder while clearing the value is admitted")
		got = pairingFetch(isvc.Namespace, isvc.Name)
		addEncoder(got)
		got.Spec.Rollout.PairingProtocol = nil
		Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())
	})
})

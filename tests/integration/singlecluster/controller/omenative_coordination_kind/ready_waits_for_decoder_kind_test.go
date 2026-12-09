package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	knapis "knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A prefill/decode service whose decoder image cannot be pulled: the engines
// serve, the decoder never does, and the service must not read Ready until
// the operator fixes the image and the decoder comes up. Ingress creation is
// disabled in this suite, so the route reads up from the first pass and Ready
// follows the Components alone.
//
// The decoder's InstanceReadyTimeout is short (45s) so the failed first
// attempt ends inside the suite budget; the invariant does not depend on it.
var _ = ginkgo.Describe("behavior — Ready waits for the decoder", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ready-dec-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("a decoder that never comes up holds Ready; the fixed image releases it", func() {
		const name = "ready-dec"
		shortTimeout := metav1.Duration{Duration: 45 * time.Second}
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithEngineReplicas(2), WithDecoderReplicas(1),
			WithEngineImage("fake-serving:v1"),
			WithDecoderImage("ghcr.io/ome-projects/this-image-does-not-exist:v0"))
		fix.ISVC.Spec.Decoder.Lifecycle = &v1beta1.LifecycleSpec{InstanceReadyTimeout: &shortTimeout}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			engine := c.Status.Components[v1beta1.EngineComponent].Lifecycle
			g.Expect(engine).NotTo(BeNil())
			g.Expect(engine.ServingReplicas).To(Equal(int32(2)), "both engines serve")
			decoder := c.Status.Components[v1beta1.DecoderComponent].Lifecycle
			g.Expect(decoder).NotTo(BeNil())
			g.Expect(decoder.ServingReplicas).To(BeZero(), "the decoder's image cannot be pulled")
			g.Expect(c.Status.IsConditionReady(v1beta1.EngineReady)).To(BeTrue())
			g.Expect(c.Status.IsConditionReady(v1beta1.IngressReady)).To(BeTrue())
			decoderCond := c.Status.GetCondition(v1beta1.DecoderReady)
			g.Expect(decoderCond).NotTo(BeNil())
			g.Expect(decoderCond.Status).To(Equal(corev1.ConditionFalse))
			ready := c.Status.GetCondition(knapis.ConditionReady)
			g.Expect(ready).NotTo(BeNil())
			g.Expect(ready.Status).To(Equal(corev1.ConditionFalse), "no decoder serves, so the service is not Ready")
			g.Expect(ready.Reason).To(Equal(decoderCond.Reason), "Ready names the Component it waits on")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.IsReady()).To(BeFalse(), "the service must not read Ready while the decoder is down")
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v1"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.IsConditionReady(v1beta1.DecoderReady)).To(BeTrue(), "the decoder serves on the fixed image")
			g.Expect(c.Status.IsReady()).To(BeTrue(), "every declared Component serves")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

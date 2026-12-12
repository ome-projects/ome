package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

func scaleCoordinatorAnchor(namespace, isvcName string, desired int32) {
	ginkgo.GinkgoHelper()
	Eventually(func(g Gomega) {
		engine := freshInferenceReplica(g, namespace, isvcName, v1beta1.EngineComponent)
		scale := &autoscalingv1.Scale{}
		g.Expect(k8sClient.SubResource("scale").Get(suiteCtx, engine, scale)).To(Succeed())
		scale.Spec.Replicas = desired
		g.Expect(k8sClient.SubResource("scale").Update(suiteCtx, engine,
			client.WithSubResourceBody(scale))).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

func expectCoordinatorCounts(namespace, isvcName string, anchor, follower int32) {
	ginkgo.GinkgoHelper()
	Eventually(func(g Gomega) {
		engine := freshInferenceReplica(g, namespace, isvcName, v1beta1.EngineComponent)
		decoder := freshInferenceReplica(g, namespace, isvcName, v1beta1.DecoderComponent)
		g.Expect(engine.Spec.Replicas).To(HaveValue(Equal(anchor)))
		g.Expect(decoder.Spec.Replicas).To(HaveValue(Equal(follower)))
		g.Expect(instanceStatuses(g, namespace, isvcName, v1beta1.DecoderComponent)).To(HaveLen(int(follower)))
		for _, instance := range instanceStatuses(g, namespace, isvcName, v1beta1.DecoderComponent) {
			g.Expect(instance.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
		}
		g.Expect(readyEndpointCount(g, namespace, isvcName+"-decoder")).To(Equal(int(follower)))
		service := freshISVC(g, namespace, isvcName)
		g.Expect(service.Status.ScalingPolicy).NotTo(BeNil())
		g.Expect(service.Status.ScalingPolicy.AnchorDesired).To(Equal(anchor))
		g.Expect(service.Status.ScalingPolicy.Followers).To(ContainElement(
			And(HaveField("Component", v1beta1.DecoderComponent), HaveField("Target", follower))))
	}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// expectFollowerClamped reads the decoder's follower entry and the Ready
// condition: a clamped follower names its bound, a free one carries no note.
func expectFollowerClamped(namespace, isvcName string, clamped bool) {
	ginkgo.GinkgoHelper()
	Eventually(func(g Gomega) {
		service := freshISVC(g, namespace, isvcName)
		g.Expect(service.Status.ScalingPolicy).NotTo(BeNil())
		g.Expect(service.Status.ScalingPolicy.Followers).To(ContainElement(
			And(HaveField("Component", v1beta1.DecoderComponent), HaveField("Clamped", clamped))))
		ready := apimeta.FindStatusCondition(service.Status.ScalingPolicy.Conditions, "Ready")
		g.Expect(ready).NotTo(BeNil())
		g.Expect(ready.Reason).To(Equal("Applied"))
		if clamped {
			g.Expect(ready.Message).To(ContainSubstring("maxReplicas"))
		} else {
			g.Expect(ready.Message).NotTo(ContainSubstring("maxReplicas"))
		}
	}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

var _ = ginkgo.Describe("OMENative proportional scaling coordinator (KIND)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "coordinator-scale-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("follows engine scale-up and scale-down through Ready endpoints", func() {
		const name = "paired"
		fix := newCoordFixture(ns.Name, WithISVCName(name))
		fix.ISVC.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
		fix.ISVC.Spec.Engine.MaxReplicas = 8
		// The decoder declares no maximum: its only ceiling is the anchor's.
		fix.ISVC.Spec.ScalingPolicy = &v1beta1.ScalingPolicy{
			Mode: v1beta1.ScalingProportional,
			Proportional: &v1beta1.ProportionalPolicy{
				Anchor: v1beta1.EngineComponent,
				Ratios: map[v1beta1.ComponentType]resource.Quantity{
					v1beta1.DecoderComponent: resource.MustParse("1"),
				},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		expectCoordinatorCounts(ns.Name, name, 1, 1)
		scaleCoordinatorAnchor(ns.Name, name, 3)
		expectCoordinatorCounts(ns.Name, name, 3, 3)

		ginkgo.By("correcting an operator's manual follower scale")
		Eventually(func(g Gomega) {
			decoder := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			scale := &autoscalingv1.Scale{}
			g.Expect(k8sClient.SubResource("scale").Get(suiteCtx, decoder, scale)).To(Succeed())
			scale.Spec.Replicas = 4
			g.Expect(k8sClient.SubResource("scale").Update(suiteCtx, decoder,
				client.WithSubResourceBody(scale))).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		expectCoordinatorCounts(ns.Name, name, 3, 3)

		ginkgo.By("scaling back down after Kubernetes has published all three endpoints")
		scaleCoordinatorAnchor(ns.Name, name, 1)
		expectCoordinatorCounts(ns.Name, name, 1, 1)
	})

	ginkgo.It("rounds a fractional follower ratio up across anchor changes", func() {
		const name = "fractional"
		fix := newCoordFixture(ns.Name, WithISVCName(name))
		fix.ISVC.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
		fix.ISVC.Spec.Engine.MaxReplicas = 8
		fix.ISVC.Spec.Decoder.MaxReplicas = 8
		fix.ISVC.Spec.ScalingPolicy = &v1beta1.ScalingPolicy{
			Mode: v1beta1.ScalingProportional,
			Proportional: &v1beta1.ProportionalPolicy{
				Anchor: v1beta1.EngineComponent,
				Ratios: map[v1beta1.ComponentType]resource.Quantity{
					v1beta1.DecoderComponent: resource.MustParse("0.25"),
				},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		for _, step := range []struct{ anchor, decoder int32 }{
			{1, 1}, {4, 1}, {5, 2}, {8, 2}, {1, 1},
		} {
			scaleCoordinatorAnchor(ns.Name, name, step.anchor)
			expectCoordinatorCounts(ns.Name, name, step.anchor, step.decoder)
		}
	})

	ginkgo.It("holds a follower at its declared maximum and says so", func() {
		const name = "capped"
		fix := newCoordFixture(ns.Name, WithISVCName(name))
		fix.ISVC.Spec.Engine.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
		fix.ISVC.Spec.Engine.MaxReplicas = 8
		fix.ISVC.Spec.Decoder.MaxReplicas = 2
		fix.ISVC.Spec.ScalingPolicy = &v1beta1.ScalingPolicy{
			Mode: v1beta1.ScalingProportional,
			Proportional: &v1beta1.ProportionalPolicy{
				Anchor: v1beta1.EngineComponent,
				Ratios: map[v1beta1.ComponentType]resource.Quantity{
					v1beta1.DecoderComponent: resource.MustParse("1"),
				},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		expectCoordinatorCounts(ns.Name, name, 1, 1)
		scaleCoordinatorAnchor(ns.Name, name, 3)
		expectCoordinatorCounts(ns.Name, name, 3, 2)
		expectFollowerClamped(ns.Name, name, true)
		Eventually(func(g Gomega) {
			eventHasReasonInvolving(g, ns.Name, "ScalingTargetClamped", "InferenceService", name)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("releasing the follower once the anchor fits under its maximum")
		scaleCoordinatorAnchor(ns.Name, name, 1)
		expectCoordinatorCounts(ns.Name, name, 1, 1)
		expectFollowerClamped(ns.Name, name, false)
	})
})

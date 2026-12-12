package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A forced promote (ome.io/rollout-promote-force) opens a canary step's
// gate without waiting for its capacity. While the rollout is paused the
// force has nothing to act on, so the engine removes it and says why with
// a CanaryForceIgnored Warning instead of leaving it to open the first gate
// the resumed ladder meets. The paused step keeps its index and its split.
var _ = ginkgo.Describe("OMENative forced promote ignored under a pause (KIND)", ginkgo.Ordered, func() {
	const name = "canary-force-ignored"
	var ns *corev1.Namespace

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "canary-force-ignored-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineReplicas(2),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	ginkgo.It("parks a manual canary at its first step", func() {
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty())
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
					{Capacity: intstr.FromString("50%"), Traffic: 25, Pause: &v1beta1.RolloutPause{}},
					{Capacity: intstr.FromString("100%"), Traffic: 100},
				}},
			}}}
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.Canary).NotTo(BeNil())
			g.Expect(c.Status.Canary.CanaryRevisionHash).NotTo(BeEmpty())
			g.Expect(c.Status.Canary.CurrentStep).To(Equal(int32(0)))
			g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhasePaused))
			expectIRStagedAt(g, ns.Name, name, v1beta1.EngineComponent, 1)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("removes a forced promote written under a global pause, says why, and keeps the step", func() {
		canaryHash := freshISVC(Default, ns.Name, name).Status.Canary.CanaryRevisionHash
		Expect(canaryHash).NotTo(BeEmpty())
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			if cur.Annotations == nil {
				cur.Annotations = map[string]string{}
			}
			cur.Annotations[constants.PausedRolloutAnnotation] = "true"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		since := eventsSince()
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Annotations[constants.RolloutPromoteForceAnnotation] = canaryHash
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			ignored := eventsRecorded(ns.Name, name, canary.EventReasonCanaryForceIgnored, since)
			g.Expect(ignored).To(HaveLen(1), "the force is announced as ignored exactly once")
			g.Expect(ignored[0]).To(ContainSubstring("paused"))
			g.Expect(ignored[0]).To(ContainSubstring(canaryHash))
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Annotations).NotTo(HaveKey(constants.RolloutPromoteForceAnnotation), "the ignored force is removed")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.Canary).NotTo(BeNil())
			g.Expect(c.Status.Canary.CurrentStep).To(Equal(int32(0)), "an ignored force moves no step")
			g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhasePaused))
		}, kindSteadyStateWindow, kindPollInterval).Should(Succeed())
		Expect(eventsRecorded(ns.Name, name, canary.EventReasonCanaryStepForced, since)).To(BeEmpty(),
			"nothing was forced")
	})
})

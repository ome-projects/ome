package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// InPlaceOnly + env-only change.
//
// chooseUpdateMode rejects InPlaceOnly when the diff exceeds image-only
// (an env-var change requires recreate to take effect). The runtime
// path records a Warning event with reason InPlaceUpdateNotPossible
// and refuses to advance the Component's CurrentRevision.
//
// This spec pins both halves of the per-Instance contract — no coord
// group is wired (a single-Component RollingUpdate group is rejected by
// ValidateGroupShape with "RollingUpdate requires at least 2 components",
// and the env-reject behavior is per-Instance and independent of
// coordination policy):
//
//   - InPlaceUpdateNotPossible event is recorded.
//   - Engine CurrentRevision does NOT advance off v1.
var _ = ginkgo.Describe("InPlaceOnly env-change rejects without Failed", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ru-iponly-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("InPlaceOnly + env-change emits InPlaceUpdateNotPossible event and holds CurrentRevision", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("ru-iponly"),
			WithoutDecoder(),
			WithEngineReplicas(2),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyInPlaceOnly),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for v1 convergence.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-iponly")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// CurrentRevision is promoted on a later reconcile than the one that
		// reports ServingReplicas, so poll for it: a bare read here races the
		// promotion and observes the empty pre-promotion value. The value is
		// load-bearing — the Consistently below asserts the revision never
		// moves off it — so an empty capture would make that check vacuous.
		var v1EngineRev string
		Eventually(func(g Gomega) {
			preBump := freshISVC(g, ns.Name, "ru-iponly")
			g.Expect(preBump.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
			v1EngineRev = preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision
			g.Expect(v1EngineRev).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the env-change bump")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Inject an env-var change — this is exactly the diff
		// chooseUpdateMode rejects for InPlaceOnly (env requires
		// recreate to take effect).
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "ru-iponly")
			cur.Spec.Engine.PodSpec.Containers[0].Env = append(
				cur.Spec.Engine.PodSpec.Containers[0].Env,
				corev1.EnvVar{Name: "IPONLY_ENV_TRIGGER", Value: "1"},
			)
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// InPlaceUpdateNotPossible warning event is recorded on the ISVC.
		Eventually(func(g Gomega) {
			eventHasReasonInvolving(g, ns.Name, "InPlaceUpdateNotPossible", "InferenceService", "ru-iponly")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Engine CurrentRevision does NOT advance off v1 (recreate
		// blocked by InPlaceOnly + ineligible diff).
		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-iponly")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).To(Equal(v1EngineRev),
				"InPlaceOnly + env-change must NOT advance CurrentRevision off v1")
		}, 5*time.Second, kindPollInterval).Should(Succeed())
	})
})

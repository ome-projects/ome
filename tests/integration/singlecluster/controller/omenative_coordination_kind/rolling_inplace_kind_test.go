package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	corev1apis "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// RollingUpdate coordination + InPlaceIfPossible per-Component.
//
// Covers the RollingUpdate coordination policy paired with the
// InPlaceIfPossible update strategy on every Component in the group. The in-place patch path keeps the same
// pod object (image-only patch via strategic-merge) and the Rolling
// policy lets multiple Components proceed in parallel — so we expect
// concurrent in-place patches across engine + decoder.
//
// Invariants:
//   - Pod identity: pod UIDs preserved on the in-place mutation (proves
//     in-place, not recreate).
//   - Convergence: both Components advance to a new CurrentRevision
//     while the group returns to Idle.
//   - Serving budget: MaxUnavailable=1 — engine and decoder each keep
//     at least N-1 pods serving across the rollout.
var _ = ginkgo.Describe("RollingUpdate + InPlaceIfPossible", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ru-inplace-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("RollingUpdate + InPlace per-Component patches both Components in place", func() {
		maxUnavail := intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName("ru-inplace"),
			WithEngineReplicas(2),
			WithDecoderReplicas(2),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyInPlaceIfPossible),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategyInPlaceIfPossible),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:           v1beta1.CoordinationPacingPerComponent,
					MaxUnavailable: &maxUnavail,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for v1 convergence.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-inplace")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			engCS := c.Status.Components[v1beta1.EngineComponent]
			decCS := c.Status.Components[v1beta1.DecoderComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(decCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
			g.Expect(decCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Capture v1 pod UIDs.
		engineV1UIDs := map[string]corev1apis.UID{}
		decoderV1UIDs := map[string]corev1apis.UID{}
		Eventually(func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "ru-inplace")
			g.Expect(err).NotTo(HaveOccurred())
			engPods := snap.ByComponent[v1beta1.EngineComponent]
			decPods := snap.ByComponent[v1beta1.DecoderComponent]
			g.Expect(engPods).To(HaveLen(2))
			g.Expect(decPods).To(HaveLen(2))
			for _, p := range engPods {
				engineV1UIDs[p.Name] = p.UID
			}
			for _, p := range decPods {
				decoderV1UIDs[p.Name] = p.UID
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// CurrentRevision is promoted on a later reconcile than the one the wait
		// above gates on, so poll for it: a bare read races the promotion and
		// captures the empty pre-promotion value.
		var v1EngineRev, v1DecoderRev string
		Eventually(func(g Gomega) {
			preBump := freshISVC(g, ns.Name, "ru-inplace")
			g.Expect(preBump.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
			v1EngineRev = preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision
			g.Expect(preBump.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(BeNil())
			v1DecoderRev = preBump.Status.Components[v1beta1.DecoderComponent].Lifecycle.CurrentRevision
			g.Expect(v1EngineRev).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the bump")
			g.Expect(v1DecoderRev).NotTo(BeEmpty(),
				"decoder CurrentRevision must be promoted before the bump")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Sampler: serving budget invariant across the rollout. Both
		// Components must keep >= 1 of 2 pods serving (MaxUnavailable=1).
		stop := util.StartSampler(suiteCtx, 100*time.Millisecond, func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "ru-inplace")
			if err != nil {
				return
			}
			g.Expect(snap.Serving(v1beta1.EngineComponent)).To(BeNumerically(">=", 1),
				"engine MaxUnavailable=1 — at least 1 of 2 pods must stay serving")
			g.Expect(snap.Serving(v1beta1.DecoderComponent)).To(BeNumerically(">=", 1),
				"decoder MaxUnavailable=1 — at least 1 of 2 pods must stay serving")
		})
		defer stop()

		// Bump both engine + decoder image. RollingUpdate + InPlace allows
		// both Components to roll concurrently with no Sequential gate.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "ru-inplace")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-inplace")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			decCS := c.Status.Components[v1beta1.DecoderComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(Equal(v1EngineRev),
				"engine CurrentRevision must advance off v1")
			g.Expect(decCS.Lifecycle).NotTo(BeNil())
			g.Expect(decCS.Lifecycle.CurrentRevision).NotTo(Equal(v1DecoderRev),
				"decoder CurrentRevision must advance off v1")
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
			g.Expect(decCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle),
					"rollout must return to Idle")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		stop()

		// Pod UID preservation across the in-place rollout. In-place
		// patches the same pod object; UIDs must match the v1 capture.
		// A non-matching UID would indicate the path fell back to
		// recreate (e.g., if the diff exceeded image-only).
		snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "ru-inplace")
		Expect(err).NotTo(HaveOccurred())
		for _, p := range snap.ByComponent[v1beta1.EngineComponent] {
			origUID, ok := engineV1UIDs[p.Name]
			Expect(ok).To(BeTrue(),
				"post-bump engine pod %s should have been present at v1 (same name)", p.Name)
			Expect(p.UID).To(Equal(origUID),
				"in-place must preserve engine pod UID for %s (got %s, want %s) — recreate would mint a new UID",
				p.Name, p.UID, origUID)
		}
		for _, p := range snap.ByComponent[v1beta1.DecoderComponent] {
			origUID, ok := decoderV1UIDs[p.Name]
			Expect(ok).To(BeTrue(),
				"post-bump decoder pod %s should have been present at v1 (same name)", p.Name)
			Expect(p.UID).To(Equal(origUID),
				"in-place must preserve decoder pod UID for %s (got %s, want %s)",
				p.Name, p.UID, origUID)
		}
	})
})

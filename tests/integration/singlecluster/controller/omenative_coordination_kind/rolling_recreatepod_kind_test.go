package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// RollingUpdate + RecreatePod: unavailable budget, no surge, convergence.
//
// Runs against real kubelet so the MaxUnavailable + no-surge invariants
// are observed with the real pod-lifecycle timing window.
//
// Default pacing is SurgeThenDrain; this spec opts engine into the
// explicit RecreatePod path so the no-surge invariant is exercised
// against the recreate dispatcher.
var _ = ginkgo.Describe("behavior — RollingUpdate + RecreatePod", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "recreate-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("RecreatePod respects unavailable budget, no surge, converges", func() {
		// Config: 4 prefill + 2 decode, RollingUpdate, sync: PerComponent,
		// maxUnavailable: 1, maxSurge: 0, updateStrategy.type: RecreatePod.
		// Action: bump engine image v1 -> v2.
		//
		// Unavailable budget: on every 100ms sample,
		//        (4 - Serving(engine))  <= 1
		//        (2 - Serving(decoder)) <= 1
		// No surge: on every sample,
		//        Alive(engine)  <= 4
		//        Alive(decoder) <= 2
		// Converges: engine CurrentRevision advances off v1; both
		//        components return to full serving on v2.
		maxUnavail := intstr.FromInt(1)
		maxSurge := intstr.FromInt(0)
		fix := newCoordFixture(ns.Name, WithISVCName("recreate"),
			WithEngineReplicas(4),
			WithDecoderReplicas(2),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:           v1beta1.CoordinationPacingPerComponent,
					MaxSurge:       &maxSurge,
					MaxUnavailable: &maxUnavail,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategyRecreatePod,
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for v1 convergence: both components fully serving.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "recreate")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			engCS := c.Status.Components[v1beta1.EngineComponent]
			decCS := c.Status.Components[v1beta1.DecoderComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(decCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(4)))
			g.Expect(decCS.Lifecycle.ServingReplicas).To(Equal(int32(2)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// CurrentRevision is promoted on a later reconcile than the one the wait
		// above gates on, so poll for it: a bare read races the promotion and
		// captures the empty pre-promotion value.
		var v1EngineRev string
		Eventually(func(g Gomega) {
			preBump := freshISVC(g, ns.Name, "recreate")
			g.Expect(preBump.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
			v1EngineRev = preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision
			g.Expect(v1EngineRev).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the bump")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The sampler asserts the budget and no surge on every 100ms tick.
		stop := util.StartSampler(suiteCtx, 100*time.Millisecond, func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "recreate")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(4-snap.Serving(v1beta1.EngineComponent)).To(BeNumerically("<=", 1),
				"engine MaxUnavailable=1 — at most 1 of 4 prefill pods missing from serving")
			g.Expect(2-snap.Serving(v1beta1.DecoderComponent)).To(BeNumerically("<=", 1),
				"decoder MaxUnavailable=1 — at most 1 of 2 decode pods missing from serving")
			g.Expect(snap.Existing(v1beta1.EngineComponent)).To(BeNumerically("<=", 4),
				"RecreatePod must not surge — engine alive count <= replicas")
			g.Expect(snap.Existing(v1beta1.DecoderComponent)).To(BeNumerically("<=", 2),
				"RecreatePod must not surge — decoder alive count <= replicas")
		})
		defer stop()

		// Bump engine image.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "recreate")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Convergence. Engine recreates 4 pods at MaxUnavailable=1
		// cadence — ~4 sequential drain/create cycles under real kubelet.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "recreate")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(Equal(v1EngineRev),
				"engine CurrentRevision must advance off v1")
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(4)),
				"engine returns to full serving on v2")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		samples := stop()
		Expect(samples).To(BeNumerically(">=", 2),
			"sampler should observe at least 2 ticks during the rollout — proves the invariant block actually ran")
	})
})

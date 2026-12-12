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

const loadRolloutTimeout = 8 * time.Minute

// Load spec that exercises RatioBalanced + the
// MaxUnavailable gate at scale on KIND.
//
// Config: 15 prefill + 5 decode, RollingUpdate + RatioBalanced (tol
// 20%), MaxUnavailable=3. Original ratio 15/5 = 3.0, band [2.4, 3.6].
// Exercises "3 parallel drains gated by RatioBalanced" against real
// kubelet so the gate's in-flight projection actually matters.
//
// Why this is the heaviest spec in the suite: 20 pods on a two-worker
// KIND cluster takes minutes to schedule + reach ContainersReady, and
// the rollout itself recreates 15 pods sequentially-ish (gated to
// MaxUnavailable=3 concurrent). Budget for ~6-8 minutes wall.
var _ = ginkgo.Describe("behavior — load test (15 prefill + 5 decode, tol 20%)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "load-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("RatioBalanced at scale: no mass drain, ratio in band, no deadlock", func() {
		tol := int32(20)
		maxUnavail := intstr.FromInt(3)
		fix := newCoordFixture(ns.Name, WithISVCName("load"),
			WithEngineReplicas(15),
			WithDecoderReplicas(5),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:                  v1beta1.CoordinationPacingRatioBalanced,
					RatioTolerancePercent: &tol,
					MaxUnavailable:        &maxUnavail,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for v1 convergence. 20 pods on a two-worker KIND cluster can
		// take a few minutes to all reach Ready; budget generously.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "load")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			engCS := c.Status.Components[v1beta1.EngineComponent]
			decCS := c.Status.Components[v1beta1.DecoderComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(decCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(15)))
			g.Expect(decCS.Lifecycle.ServingReplicas).To(Equal(int32(5)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// CurrentRevision is promoted on a later reconcile than the one the wait
		// above gates on, so poll for it: a bare read races the promotion and
		// captures the empty pre-promotion value.
		var v1EngineRev string
		Eventually(func(g Gomega) {
			preBump := freshISVC(g, ns.Name, "load")
			g.Expect(preBump.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
			v1EngineRev = preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision
			g.Expect(v1EngineRev).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the bump")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Sampler: serving floor on each side + ratio in band.
		// Failure messages name the observed counts so a band violation
		// is debuggable from the test log.
		stop := util.StartSampler(suiteCtx, 100*time.Millisecond, func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "load")
			g.Expect(err).NotTo(HaveOccurred())
			eng := snap.Serving(v1beta1.EngineComponent)
			dec := snap.Serving(v1beta1.DecoderComponent)
			g.Expect(eng).To(BeNumerically(">=", 12),
				"engine serving must stay >= 12 (within 20%% of 15); got %d", eng)
			g.Expect(dec).To(BeNumerically(">=", 4),
				"decoder serving must stay >= 4 (within 20%% of 5); got %d", dec)
			if dec == 0 {
				return
			}
			ratio := float64(eng) / float64(dec)
			g.Expect(ratio).To(BeNumerically(">=", 2.4),
				"live ratio must stay >= 2.4 (orig 3.0 - 20%%); got %.3f (eng=%d dec=%d)", ratio, eng, dec)
			g.Expect(ratio).To(BeNumerically("<=", 3.6),
				"live ratio must stay <= 3.6 (orig 3.0 + 20%%); got %.3f (eng=%d dec=%d)", ratio, eng, dec)
		})
		defer stop()

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "load")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// rollout converges. 15 sequential-ish recreates —
		// budget generously.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "load")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(Equal(v1EngineRev),
				"engine CurrentRevision must advance off v1")
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(15)),
				"engine returns to full 15 serving after rollout")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
		}).WithTimeout(loadRolloutTimeout).WithPolling(kindPollInterval).Should(Succeed())

		stop()
	})
})

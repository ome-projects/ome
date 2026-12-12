package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior: the batch step of a prefill/decode roll under SurgeThenDrain.
//
// Twelve engines beside eight decoders, both SurgeThenDrain, in one
// rollingUpdate group paced PerComponent that names no budget, so each
// side's step is a quarter of its count rounded up: three engines and two
// decoders. A version 2 engine only works with a version 2 decoder, so the
// two sides roll in step: the first batch surges three engines and two
// decoders together, and nobody opens its second batch until everybody's
// first batch has handed over. The decoder's containers start 45 s late, so
// the engine's fourth surge is the one that waits, with the hold saying why,
// while every engine of the later batches keeps serving version 1.

// newSurgeBatchStepFixture is the 12:8 SurgeThenDrain shape: engine and
// decoder alone in one PerComponent rollingUpdate group with no budget named.
func newSurgeBatchStepFixture(namespace, name string, opts ...FixtureOption) *coordFixture {
	return newCoordFixture(namespace, append([]FixtureOption{
		WithISVCName(name),
		WithEngineReplicas(12),
		WithDecoderReplicas(8),
		WithEngineUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
		WithDecoderUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
		WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Policy:     v1beta1.CoordinationPolicyRollingUpdate,
			Pacing:     &v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingPerComponent},
		}),
		WithEngineImage("fake-serving:v1"),
	}, opts...)...)
}

var _ = ginkgo.Describe("behavior — PD SurgeThenDrain batch step", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "pd-surge-batch-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	// settled asserts both sides fully serving with the group Idle.
	settled := func(g Gomega, name string) {
		c := freshISVC(g, ns.Name, name)
		g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
		g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
		g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
		g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle.ServingReplicas).To(Equal(int32(12)))
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle.ServingReplicas).To(Equal(int32(8)))
	}

	ginkgo.It("the engine's fourth surge waits for the first decoder batch to serve", func() {
		// Config: the 12:8 shape with the decoder's containers starting 45 s
		// late, so the first three new engines are Ready long before new
		// decode pods 0 and 1. Action: push version 2 on both templates.
		// Invariants: the engine replica reports the Ratio hold with the
		// batch reason; at most three new engines serve, and at least nine
		// old ones keep serving, until a new decoder serves; full convergence
		// on version 2 with the hold gone.
		const name = "pd-surge-batch-slow-decoder"
		fix := newSurgeBatchStepFixture(ns.Name, name, WithDecoderStartupDelay(45))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) { settled(g, name) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The first three new engines are Ready within seconds and hand over;
		// the engine's fourth surge opens engine batch 2, which waits for
		// decode batch 1 to serve.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "the engine's fourth surge must be held while decode batch 1 starts")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateRatio))
			g.Expect(ir.Status.RolloutHold.Reason).To(ContainSubstring("engine batch 2 waits for decoder batch 1 to serve"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Until a new decoder serves, no fourth new engine serves and the nine
		// old engines of the later batches stay in rotation. The first clause
		// ends the check once the decoders are up, whatever the window length.
		Consistently(func(g Gomega) {
			if readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false) > 0 {
				return
			}
			g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false)).To(BeNumerically("<=", 3),
				"a fourth new engine served before any new decoder did")
			g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, true)).To(BeNumerically(">=", 9),
				"an old engine of a later batch left rotation before any new decoder served")
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Four decode batches, each 45 s late to start, then the engine's last
		// batches: the roll takes longer than one long timeout.
		Eventually(func(g Gomega) {
			settled(g, name)
			g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false)).To(Equal(12), "every engine must serve version 2")
			g.Expect(readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false)).To(Equal(8), "every decoder must serve version 2")
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				ir := freshInferenceReplica(g, ns.Name, name, comp)
				if ir.Status.RolloutHold != nil {
					g.Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGateRatio),
						"the %s batch hold must clear once the roll converged", comp)
				}
			}
		}).WithTimeout(2 * kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

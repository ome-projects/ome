package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior: the batch step of a prefill/decode roll under RecreatePod.
//
// Six engines rolled three at a time beside two decoders rolled one at a
// time, both RecreatePod, in one rollingUpdate group paced PerComponent with
// maxUnavailable 3 and no pairing protocol. A version 2 engine only works
// with a version 2 decoder, so the two sides roll in step: the first batch
// takes three engines and one decoder together, and nobody opens its second
// batch until everybody's first batch serves. One walk makes the engine 45 s
// slower to start, so the decoder's second drain is the one that waits; the
// other makes the decoder slower, so the engine's fourth drain waits. A
// third lists two routers under SurgeThenDrain in the same group: they roll
// on their own surge budget while the engine and decoder keep their batches.
// A fourth walk changes the pairing protocol with the push under the same
// group, and both gates keep the second old decoder serving until a new
// engine serves.

// readyPods counts the Ready, non-terminating pods of one Component that
// carry the revision hash (on) or any other (off).
func readyPods(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType, hash string, on bool) int {
	n := 0
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] != string(comp) || pod.DeletionTimestamp != nil {
			continue
		}
		if (pod.Labels[query.LabelRevisionHash] == hash) != on {
			continue
		}
		if podIsReady(&pod) {
			n++
		}
	}
	return n
}

// revisionHashOf reads the one revision hash a settled Component's pods
// carry.
func revisionHashOf(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType) string {
	hashes := map[string]bool{}
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] == string(comp) && pod.DeletionTimestamp == nil {
			hashes[pod.Labels[query.LabelRevisionHash]] = true
		}
	}
	g.Expect(hashes).To(HaveLen(1), "%s pods must share one revision before the push", comp)
	for h := range hashes {
		return h
	}
	return ""
}

// batchStepFixture is the 6:2 RecreatePod shape: engines at a step of
// three, decoders at a step of one, one PerComponent rollingUpdate group
// over the listed Components with maxUnavailable 3 and the given surge room.
func batchStepFixture(namespace, name string, components []v1beta1.ComponentType, maxSurge int, opts ...FixtureOption) *coordFixture {
	three, one, surge := intstr.FromInt(3), intstr.FromInt(1), intstr.FromInt(maxSurge)
	fix := newCoordFixture(namespace, append([]FixtureOption{
		WithISVCName(name),
		WithEngineReplicas(6),
		WithDecoderReplicas(2),
		WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
		WithDecoderUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
		WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
			Components: components,
			Policy:     v1beta1.CoordinationPolicyRollingUpdate,
			Pacing: &v1beta1.CoordinationPacing{
				Type:           v1beta1.CoordinationPacingPerComponent,
				MaxSurge:       &surge,
				MaxUnavailable: &three,
			},
		}),
		WithEngineImage("fake-serving:v1"),
	}, opts...)...)
	fix.ISVC.Spec.Engine.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &three}
	fix.ISVC.Spec.Decoder.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &one}
	return fix
}

// newBatchStepFixture is the shape with engine and decoder alone in the
// group and no surge room.
func newBatchStepFixture(namespace, name string, opts ...FixtureOption) *coordFixture {
	return batchStepFixture(namespace, name, []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, 0, opts...)
}

// newBatchStepRouterFixture adds two routers under SurgeThenDrain to the
// group, with a surge room of one so they can roll on their own budget.
func newBatchStepRouterFixture(namespace, name string, opts ...FixtureOption) *coordFixture {
	return batchStepFixture(namespace, name,
		[]v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}, 1,
		append([]FixtureOption{WithRouterReplicas(2), WithRouterUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain)}, opts...)...)
}

var _ = ginkgo.Describe("behavior — PD RecreatePod batch step", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "pd-batch-")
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
		g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle.ServingReplicas).To(Equal(int32(6)))
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle.ServingReplicas).To(Equal(int32(2)))
	}

	// pushVersionTwo moves both templates to version 2 in one update.
	pushVersionTwo := func(name string) {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	// converged asserts every pod on version 2, both sides fully serving,
	// and no batch hold left on either replica.
	converged := func(g Gomega, name, engineV1, decoderV1 string) {
		settled(g, name)
		g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false)).To(Equal(6), "every engine must serve version 2")
		g.Expect(readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false)).To(Equal(2), "every decoder must serve version 2")
		for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			ir := freshInferenceReplica(g, ns.Name, name, comp)
			if ir.Status.RolloutHold != nil {
				g.Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGateRatio),
					"the %s batch hold must clear once the roll converged", comp)
			}
		}
	}

	ginkgo.It("the decoder's second drain waits for the first engine batch to serve", func() {
		// Config: the 6:2 shape with the engine's containers starting 45 s
		// late, so new decode pod 1 is Ready long before any new engine.
		// Action: push version 2 on both templates.
		// Invariants: the decoder replica reports the Ratio hold with the
		// batch reason; the second old decoder keeps serving until a new
		// engine serves; full convergence on version 2 with the hold gone.
		const name = "pd-batch-slow-engine"
		fix := newBatchStepFixture(ns.Name, name, WithEngineStartupDelay(45))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) { settled(g, name) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		pushVersionTwo(name)

		// New decode pod 1 is Ready within seconds; the decoder's second
		// drain opens decode batch 2, which waits for engine batch 1.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "the decoder's second drain must be held while engine batch 1 starts")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateRatio))
			g.Expect(ir.Status.RolloutHold.Reason).To(ContainSubstring("decoder batch 2 waits for engine batch 1 to serve"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Until a new engine serves, the second old decoder stays in
		// rotation. The first clause ends the check once the engines are
		// up, whatever the window length.
		Consistently(func(g Gomega) {
			if readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false) > 0 {
				return
			}
			g.Expect(readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, true)).To(BeNumerically(">=", 1),
				"the second old decoder left rotation before any new engine served")
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) { converged(g, name, engineV1, decoderV1) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("the engine's fourth drain waits for the first decoder to serve", func() {
		// Config: the 6:2 shape with the decoder's containers starting 45 s
		// late, so the first three new engines are Ready long before new
		// decode pod 1. Action: push version 2 on both templates.
		// Invariants: the engine replica reports the Ratio hold with the
		// batch reason; the three old engines of the second batch keep
		// serving until a new decoder serves; full convergence on version 2.
		const name = "pd-batch-slow-decoder"
		fix := newBatchStepFixture(ns.Name, name, WithDecoderStartupDelay(45))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) { settled(g, name) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		pushVersionTwo(name)

		// The first three new engines are Ready within seconds; the engine's
		// fourth drain opens engine batch 2, which waits for decode batch 1.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "the engine's fourth drain must be held while decode batch 1 starts")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateRatio))
			g.Expect(ir.Status.RolloutHold.Reason).To(ContainSubstring("engine batch 2 waits for decoder batch 1 to serve"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Until a new decoder serves, the three old engines of the second
		// batch stay in rotation.
		Consistently(func(g Gomega) {
			if readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false) > 0 {
				return
			}
			g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, true)).To(BeNumerically(">=", 3),
				"an old engine of the second batch left rotation before any new decoder served")
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) { converged(g, name, engineV1, decoderV1) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
	ginkgo.It("two surging routers in the group leave the batch step on", func() {
		// Config: the 6:2 shape beside two routers under SurgeThenDrain in
		// the same group, the engine's containers starting 45 s late.
		// Action: push version 2 on all three templates.
		// Invariants: the decoder replica reports the Ratio hold with the
		// batch reason; the second old decoder keeps serving until a new
		// engine serves; the routers are never batch-held and finish their
		// own roll; full convergence on version 2 with the hold gone.
		const name = "pd-batch-routers"
		fix := newBatchStepRouterFixture(ns.Name, name, WithEngineStartupDelay(45))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			settled(g, name)
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.Components[v1beta1.RouterComponent].Lifecycle).NotTo(BeNil())
			g.Expect(c.Status.Components[v1beta1.RouterComponent].Lifecycle.ServingReplicas).To(Equal(int32(2)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1, routerV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
			routerV1 = revisionHashOf(g, ns.Name, name, v1beta1.RouterComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Router.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// New decode pod 1 is Ready within seconds; the decoder's second
		// drain opens decode batch 2, which waits for engine batch 1 whatever
		// the routers do.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "the decoder's second drain must be held while engine batch 1 starts")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateRatio))
			g.Expect(ir.Status.RolloutHold.Reason).To(ContainSubstring("decoder batch 2 waits for engine batch 1 to serve"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Until a new engine serves, the second old decoder stays in
		// rotation, and no router hold reads as a batch: the routers roll on
		// their own surge budget.
		Consistently(func(g Gomega) {
			if hold := freshInferenceReplica(g, ns.Name, name, v1beta1.RouterComponent).Status.RolloutHold; hold != nil {
				g.Expect(hold.Reason).NotTo(ContainSubstring("batch"), "a surging router must not be batch-held")
			}
			if readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false) > 0 {
				return
			}
			g.Expect(readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, true)).To(BeNumerically(">=", 1),
				"the second old decoder left rotation before any new engine served")
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The routers finish their own roll.
		Eventually(func(g Gomega) {
			g.Expect(readyPods(g, ns.Name, name, v1beta1.RouterComponent, routerV1, false)).To(Equal(2), "every router must serve version 2")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			converged(g, name, engineV1, decoderV1)
			g.Expect(readyPods(g, ns.Name, name, v1beta1.RouterComponent, routerV1, false)).To(Equal(2), "every router must serve version 2")
			if ir := freshInferenceReplica(g, ns.Name, name, v1beta1.RouterComponent); ir.Status.RolloutHold != nil {
				g.Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGateRatio),
					"the router must carry no batch hold once the roll converged")
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("a protocol change under the rollingUpdate group keeps the second old decoder serving until a new engine serves", func() {
		// Config: the 6:2 shape under pairing protocol v1, the engine's
		// containers starting 45 s late. Action: push version 2 on both
		// templates and change the protocol to v2 in the same update.
		const name = "pd-batch-protocol"
		fix := newBatchStepFixture(ns.Name, name, WithEngineStartupDelay(45), WithPairingProtocol("nixl-v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) { settled(g, name) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			assertPairingSurface(g, ns.Name, name, "nixl-v1")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The KIND suite runs no webhook, so admission of this shape is
		// proven by the envtest webhook suite; the push itself is the action.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Rollout.PairingProtocol = ptr.To("nixl-v2")
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed(), "the protocol change under a rollingUpdate group must be admitted")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// New decode pod 1 is Ready within seconds. The decoder's second drain
		// would leave the v1 engines no v1 decoder and opens decode batch 2
		// before engine batch 1 serves, so one of the two gates holds it.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "the decoder's second drain must be held while engine batch 1 starts")
			g.Expect(ir.Status.RolloutHold.Gate).To(BeElementOf(v1beta1.RolloutHoldGatePairing, v1beta1.RolloutHoldGateRatio),
				"hold reason: %s", ir.Status.RolloutHold.Reason)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Until a v2 engine serves, the second old decoder stays in rotation
		// and the consumer view keeps a pairable pair. The first clause ends
		// the check once the engines are up, whatever the window length.
		Consistently(func(g Gomega) {
			if servingPodsOfCohort(g, ns.Name, name, v1beta1.EngineComponent, "nixl-v2") > 0 {
				return
			}
			g.Expect(servingPodsOfCohort(g, ns.Name, name, v1beta1.DecoderComponent, "nixl-v1")).To(BeNumerically(">=", 1),
				"the second old decoder left rotation before any v2 engine served")
			c := freshISVC(g, ns.Name, name)
			g.Expect(pairableTrafficPairExists(c)).To(BeTrue(),
				"no pairable engine+decoder traffic pair: engine=%v decoder=%v",
				c.Status.Components[v1beta1.EngineComponent].Traffic,
				c.Status.Components[v1beta1.DecoderComponent].Traffic)
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The second old decoder leaves only once engine batch 1 serves: its
		// three v2 engines are Ready by the time the last v1 decoder is gone.
		Eventually(func(g Gomega) {
			g.Expect(servingPodsOfCohort(g, ns.Name, name, v1beta1.DecoderComponent, "nixl-v1")).To(Equal(0))
			g.Expect(servingPodsOfCohort(g, ns.Name, name, v1beta1.EngineComponent, "nixl-v2")).To(BeNumerically(">=", 3),
				"the last v1 decoder left before the first engine batch served")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Convergence: every pod on version 2 and protocol v2 on every pod,
		// Service and traffic target, with no Pairing hold left.
		Eventually(func(g Gomega) {
			converged(g, name, engineV1, decoderV1)
			c := freshISVC(g, ns.Name, name)
			g.Expect(pairableTrafficPairExists(c)).To(BeTrue(),
				"a pairable pair must keep serving to the end: engine=%v decoder=%v",
				c.Status.Components[v1beta1.EngineComponent].Traffic,
				c.Status.Components[v1beta1.DecoderComponent].Traffic)
			assertPairingSurface(g, ns.Name, name, "nixl-v2")
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				ir := freshInferenceReplica(g, ns.Name, name, comp)
				if ir.Status.RolloutHold != nil {
					g.Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGatePairing),
						"the %s Pairing hold must clear once the transition converged", comp)
				}
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

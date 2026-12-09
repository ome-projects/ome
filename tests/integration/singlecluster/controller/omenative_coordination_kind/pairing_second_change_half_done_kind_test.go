package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A pairing protocol changed again while the first change is half done
// converges, and every engine keeps a decoder partner through both changes.
//
// Two engines and two decoders pair on protocol v1 in one blueGreen group.
// The engines update by SurgeThenDrain one at a time, with one allowed out
// of rotation (maxUnavailable 1); the decoders are rebuilt one at a time
// (RecreatePod), and their containers start late. The operator changes the
// protocol to v2. The first engine's v2 pod serves within seconds, but no
// decoder serves v2 yet, so its v1 pod stays in rotation: the old pod of a
// surge leaves only once its replacement has a partner, whatever the
// engine's own budget allows. The decoder's v2 pod is still starting. The
// operator then changes the protocol to v3. The engine's v2 pod pairs with
// nothing, so it is removed and a v3 pod serves in its place beside the
// kept v1 pod; the decoder builds a v3 pod. Both v1 engine pods stay in
// rotation until a decoder serves v3; then the first engine's old pod
// leaves, the second engine moves, and the second decoder is rebuilt.
//
// The spec asserts: after the first change an engine serves v2 while both
// v1 engine pods stay in rotation, no engine is promoted on v2, and the
// engine's hold names the pairing gate; after the second change no engine
// pod on v2 remains, an engine serves v3, and both v1 engine pods stay in
// rotation under the pairing gate until a decoder serves v3; a pairable
// engine+decoder traffic pair stands at every sample; and both Components
// converge on v3 on every surface.
const (
	secondChangeISVC = "pairing-second-change"
	// secondChangeDecoderDelaySec keeps a new decoder pod NotReady long
	// enough for the first engine's new pod to serve beside its kept old
	// pod, and for the protocol to change again, before any decoder serves
	// the protocol of the first change.
	secondChangeDecoderDelaySec = 60
)

var _ = ginkgo.Describe("behavior — a pairing protocol changed again while the first change is half done converges", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "pairing-second-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("keeps every engine paired through both changes and lands both sides on the final protocol", func() {
		fix := newCoordFixture(ns.Name, WithISVCName(secondChangeISVC),
			WithEngineReplicas(2),
			WithDecoderReplicas(2),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithBlueGreenGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent),
			WithPairingProtocol("nixl-v1"),
			WithEngineImage("fake-serving:v1"),
			WithDecoderStartupDelay(secondChangeDecoderDelaySec))
		// Engines surge one at a time with one allowed out of rotation. The
		// budget has no say in when a surge's old pod may leave during a
		// protocol change: that pod stays until its replacement has a
		// partner. Decoders are rebuilt one at a time.
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{
					MaxSurge:       ptr.To(intstr.FromInt(1)),
					MaxUnavailable: ptr.To(intstr.FromInt(1)),
				},
			},
		}
		fix.ISVC.Spec.Decoder.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{
			MaxUnavailable: ptr.To(intstr.FromInt(1)),
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// expectSteadyOn asserts the group idle with both Components fully
		// serving, a pairable pair published, and every surface on protocol.
		expectSteadyOn := func(g Gomega, protocol string) {
			c := freshISVC(g, ns.Name, secondChangeISVC)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				g.Expect(c.Status.Components[comp].Lifecycle).NotTo(BeNil())
				g.Expect(c.Status.Components[comp].Lifecycle.ServingReplicas).To(Equal(int32(2)),
					"%s must serve on both Instances", comp)
			}
			g.Expect(pairableTrafficPairExists(c)).To(BeTrue(),
				"no pairable engine+decoder traffic pair: engine=%v decoder=%v",
				c.Status.Components[v1beta1.EngineComponent].Traffic,
				c.Status.Components[v1beta1.DecoderComponent].Traffic)
			assertPairingSurface(g, ns.Name, secondChangeISVC, protocol)
		}

		setProtocol := func(protocol string) {
			Eventually(func(g Gomega) {
				cur := freshISVC(g, ns.Name, secondChangeISVC)
				cur.Spec.Rollout.PairingProtocol = ptr.To(protocol)
				g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
			}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		}

		// expectEngineHeldOnPairing asserts the engine replica reports a
		// Pairing hold: the kept old pod's drain is the hold the replica
		// reports while it waits for a decoder of the new protocol.
		expectEngineHeldOnPairing := func(g Gomega, why string) {
			ir := freshInferenceReplica(g, ns.Name, secondChangeISVC, v1beta1.EngineComponent)
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), why)
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGatePairing), why)
		}

		ginkgo.By("waiting for both Components to serve on v1")
		Eventually(func(g Gomega) {
			expectSteadyOn(g, "nixl-v1")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// A pairable traffic pair must be published at every sample of the
		// whole walk, through both changes.
		stop := util.StartSampler(suiteCtx, kindPollInterval, func(g Gomega) {
			c := freshISVC(g, ns.Name, secondChangeISVC)
			g.Expect(pairableTrafficPairExists(c)).To(BeTrue(),
				"no pairable engine+decoder traffic pair: engine=%v decoder=%v",
				c.Status.Components[v1beta1.EngineComponent].Traffic,
				c.Status.Components[v1beta1.DecoderComponent].Traffic)
		})
		defer stop()

		ginkgo.By("changing the protocol to v2")
		setProtocol("nixl-v2")

		// The two v1 engine pods are identified while both are in rotation
		// beside the first engine's v2 pod, and watched by identity from
		// here on.
		var oldEngines []types.UID
		ginkgo.By("waiting for the first engine's v2 pod to serve beside its kept v1 pod while no decoder serves v2")
		Eventually(func(g Gomega) {
			g.Expect(servingPodsOfCohort(g, ns.Name, secondChangeISVC, v1beta1.DecoderComponent, "nixl-v2")).To(BeZero(),
				"a decoder served v2 before the first engine's v2 pod was seen serving beside its kept v1 pod; the story needs the decoder's new pod still coming up")
			g.Expect(servingPodsOfCohort(g, ns.Name, secondChangeISVC, v1beta1.EngineComponent, "nixl-v2")).To(BeNumerically(">=", 1),
				"no engine serves v2 yet")
			inRotation := enginePodsInRotation(g, ns.Name, secondChangeISVC, "nixl-v1")
			g.Expect(inRotation).To(HaveLen(2), "both v1 engine pods must stay in rotation while no decoder serves v2")
			oldEngines = podUIDs(inRotation)
			promoted := promotedEngineCohorts(g, ns.Name, secondChangeISVC)
			g.Expect(promoted).NotTo(ContainElement("nixl-v2"),
				"an engine was promoted on v2 before any decoder served v2: %v", promoted)
			expectEngineHeldOnPairing(g, "the first engine's old pod must be held while no decoder serves v2")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("changing the protocol to v3 while the decoder's v2 pod is still coming up")
		setProtocol("nixl-v3")

		ginkgo.By("expecting the engine's v2 pod to be removed and a v3 pod to serve while both v1 engine pods stay in rotation")
		Eventually(func(g Gomega) {
			g.Expect(servingPodsOfCohort(g, ns.Name, secondChangeISVC, v1beta1.DecoderComponent, "nixl-v3")).To(BeZero(),
				"a decoder served v3 before an engine's v3 pod was seen serving beside the kept v1 pods")
			g.Expect(cohortPods(g, ns.Name, secondChangeISVC, v1beta1.EngineComponent, "nixl-v2")).To(BeEmpty(),
				"the engine's v2 pod pairs with nothing once the protocol moved on and must be removed")
			g.Expect(servingPodsOfCohort(g, ns.Name, secondChangeISVC, v1beta1.EngineComponent, "nixl-v3")).To(BeNumerically(">=", 1),
				"no engine serves v3: the first engine must surge again toward v3")
			for _, uid := range oldEngines {
				g.Expect(podInRotationByUID(g, ns.Name, secondChangeISVC, uid)).To(BeTrue(),
					"a v1 engine pod left rotation before any decoder served v3")
			}
			expectEngineHeldOnPairing(g, "the kept v1 pod's drain must be held while no decoder serves v3")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("holding both v1 engine pods in rotation under the pairing gate until a decoder serves v3")
		Consistently(func(g Gomega) {
			if servingPodsOfCohort(g, ns.Name, secondChangeISVC, v1beta1.DecoderComponent, "nixl-v3") > 0 {
				return
			}
			for _, uid := range oldEngines {
				g.Expect(podInRotationByUID(g, ns.Name, secondChangeISVC, uid)).To(BeTrue(),
					"a v1 engine pod left rotation before any decoder served v3")
			}
			promoted := promotedEngineCohorts(g, ns.Name, secondChangeISVC)
			g.Expect(promoted).NotTo(ContainElement("nixl-v3"),
				"an engine was promoted on v3 before any decoder served v3: %v", promoted)
			expectEngineHeldOnPairing(g, "the kept v1 pod's drain must be held while no decoder serves v3")
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("converging both Components on v3")
		Eventually(func(g Gomega) {
			expectSteadyOn(g, "nixl-v3")
			ir := freshInferenceReplica(g, ns.Name, secondChangeISVC, v1beta1.EngineComponent)
			if ir.Status.RolloutHold != nil {
				g.Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGatePairing),
					"the Pairing hold must clear once the transition converged")
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		samples := stop()
		Expect(samples).To(BeNumerically(">", 0), "the pairable-pair invariant must have been sampled during the walk")
	})
})

// cohortPods lists the live pods of one Component that carry protocol.
func cohortPods(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType, protocol string) []corev1.Pod {
	var out []corev1.Pod
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] != string(comp) ||
			pod.Labels[query.LabelPairingProtocol] != protocol || pod.DeletionTimestamp != nil {
			continue
		}
		out = append(out, pod)
	}
	return out
}

// enginePodsInRotation lists the engine pods that carry protocol and are
// Ready with the serving gate.
func enginePodsInRotation(g Gomega, namespace, isvcName, protocol string) []corev1.Pod {
	var out []corev1.Pod
	for _, pod := range cohortPods(g, namespace, isvcName, v1beta1.EngineComponent, protocol) {
		if podIsReady(&pod) && podreadiness.IsServing(&pod) {
			out = append(out, pod)
		}
	}
	return out
}

// promotedEngineCohorts lists, per engine Instance that is Ready with no
// attempt open, the pairing protocol its live Ready pod carries.
func promotedEngineCohorts(g Gomega, namespace, isvcName string) map[int32]string {
	byIndex := map[int32]string{}
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] != string(v1beta1.EngineComponent) ||
			pod.DeletionTimestamp != nil || !podIsReady(&pod) {
			continue
		}
		if idx, ok := query.InstanceIdxFromLabels(&pod); ok {
			byIndex[idx] = pod.Labels[query.LabelPairingProtocol]
		}
	}
	out := map[int32]string{}
	for _, row := range instanceStatuses(g, namespace, isvcName, v1beta1.EngineComponent) {
		if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil {
			continue
		}
		if protocol, ok := byIndex[row.Index]; ok {
			out[row.Index] = protocol
		}
	}
	return out
}

// podInRotationByUID reports whether the pod with uid still exists, is not
// on its way out, and is Ready with the serving gate.
func podInRotationByUID(g Gomega, namespace, isvcName string, uid types.UID) bool {
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.UID != uid {
			continue
		}
		return pod.DeletionTimestamp == nil && podIsReady(&pod) && podreadiness.IsServing(&pod)
	}
	return false
}

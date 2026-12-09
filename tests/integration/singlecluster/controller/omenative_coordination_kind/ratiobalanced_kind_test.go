package omenative_coordination_kind

import (
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/tests/integration/util"
)

// BlueGreen + RatioBalanced pacing.
//
// The serving-ratio semantic says the live engine:decoder ratio must
// stay within the original ratio × (1 ± tolerance). On real kubelet
// the pod-lifecycle window is long enough that the sampler actually
// observes the gate at work.
var _ = ginkgo.Describe("behavior — BlueGreen + RatioBalanced", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "rbal-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("live serving ratio stays in band; rollout converges", func() {
		// Config: 4 prefill + 2 decode, BlueGreen + RatioBalanced
		// pacing, tolerance 25%. Original ratio = 4/2 = 2.0,
		// band = [1.5, 2.5].
		tol := int32(25)
		maxUnavail := intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName("ratio-c"),
			WithEngineReplicas(4),
			WithDecoderReplicas(2),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyBlueGreen,
				Pacing: &v1beta1.CoordinationPacing{
					Type:                  v1beta1.CoordinationPacingRatioBalanced,
					RatioTolerancePercent: &tol,
					MaxUnavailable:        &maxUnavail,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for v1 convergence.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ratio-c")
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
			preBump := freshISVC(g, ns.Name, "ratio-c")
			g.Expect(preBump.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
			v1EngineRev = preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision
			g.Expect(v1EngineRev).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the bump")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The sampler asserts the live serving ratio stays in band [1.5, 2.5].
		// Failure messages name the observed counts so a band violation
		// is debuggable from the test log (no need to re-instrument).
		var samples atomic.Int64
		stop := util.StartSampler(suiteCtx, 100*time.Millisecond, func(g Gomega) {
			// Tolerant snapshot: a late tick can race the ISVC deletion
			// during teardown — skip rather than fail the spec on a
			// transient list error.
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "ratio-c")
			if err != nil {
				return
			}
			eng := snap.Serving(v1beta1.EngineComponent)
			dec := snap.Serving(v1beta1.DecoderComponent)
			samples.Add(1)
			g.Expect(dec).To(BeNumerically(">=", 1),
				"decoder serving=%d (would zero-out and violate band)", dec)
			if dec == 0 {
				return
			}
			ratio := float64(eng) / float64(dec)
			g.Expect(ratio).To(BeNumerically(">=", 1.5),
				"live engine/decoder ratio %.2f (eng=%d dec=%d) below band lower 1.5 (orig 2.0 - 25%%)", ratio, eng, dec)
			g.Expect(ratio).To(BeNumerically("<=", 2.5),
				"live engine/decoder ratio %.2f (eng=%d dec=%d) above band upper 2.5 (orig 2.0 + 25%%)", ratio, eng, dec)
		})
		defer stop()

		// Bump engine image.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "ratio-c")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The rollout converges. 4-prefill + 2-decode under
		// RatioBalanced + MaxUnavailable=1 produces ~6 sequential
		// recreate cycles on real kubelet.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ratio-c")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(Equal(v1EngineRev),
				"engine CurrentRevision must advance off v1")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Stop the sampler. A band violation would have surfaced via the
		// GinkgoRecover→Fail path inside the goroutine. We also assert the
		// sampler actually observed the rollout: without this, a sampler
		// that never ticked during the in-flight window would pass the
		// spec WITHOUT ever checking the ratio band (vacuous). The count
		// is tracked via an atomic incremented per sample — NOT stop()'s
		// return, which can spuriously report 0 via its 2×interval timeout
		// escape under load. The rollout is ~6 sequential recreate cycles
		// (seconds) at 100ms cadence, so >=3 samples is a wide margin.
		stop()
		Expect(samples.Load()).To(BeNumerically(">=", 3),
			"sampler observed only %d samples during the rollout; the serving-ratio band was not meaningfully checked in-flight", samples.Load())
	})

	// PIt: covered by unit test TestEvaluateSurge_RejectsWhenPeerSerivngWouldBeZero plus the serving-ratio sampler above.
	ginkgo.PIt("mass-drain blocked", func() {})

	// The new-revision lockstep across the whole service under a drain-first roll.
	// 4 engine and 4 decoder Instances in one RatioBalanced group with a
	// tolerance of 20 percent, both RecreatePod with maxUnavailable 1; the
	// decoder's pods sleep before they bind, the engine's do not. Both images
	// are bumped at once. Serving is back at 4:4 between any two steps, so the
	// serving band alone would let the engine finish while the decoder is
	// still on its first replacement; the lockstep must not. After the
	// engine's first replacement is Ready it is 1 of 4 against the decoder's
	// 0 of 4, a 25-point lead past the band, so its next step waits with a
	// hold naming the Ratio gate until the decoder catches up, the engine is
	// never two Instances ahead, and both Components end on the new revision.
	ginkgo.It("RecreatePod lockstep: the engine waits on gate Ratio while the slow decoder catches up", func() {
		const (
			name            = "ratio-c3"
			replicas        = 4
			decoderDelaySec = 30
		)
		tol := int32(20)
		maxUnavail := intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithEngineReplicas(replicas),
			WithDecoderReplicas(replicas),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithDecoderStartupDelay(decoderDelaySec),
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

		// v1 convergence, then the promoted v1 revisions of both Components.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				cs := c.Status.Components[comp]
				g.Expect(cs.Lifecycle).NotTo(BeNil())
				g.Expect(cs.Lifecycle.ServingReplicas).To(Equal(int32(replicas)), "%s must serve %d before the bump", comp, replicas)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var v1Engine, v1Decoder string
		Eventually(func(g Gomega) {
			eng := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			dec := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			v1Engine, v1Decoder = eng.Status.CurrentRevision, dec.Status.CurrentRevision
			g.Expect(v1Engine).NotTo(BeEmpty(), "engine CurrentRevision must be promoted before the bump")
			g.Expect(v1Decoder).NotTo(BeEmpty(), "decoder CurrentRevision must be promoted before the bump")
			g.Expect(eng.Status.UpdateRevision).To(Equal(v1Engine))
			g.Expect(dec.Status.UpdateRevision).To(Equal(v1Decoder))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Sampler: once both Components roll, the engine is never two
		// Instances ahead on the new revision. At 4:4 with a 20 percent band
		// the gate admits one step of lead (25 points past a level pair would
		// be two) and holds the next, so a lead of two is the lockstep failing.
		bothRolling := func(eng, dec *v1beta1.InferenceReplica) bool {
			return eng.Status.UpdateRevision != v1Engine && dec.Status.UpdateRevision != v1Decoder
		}
		var samples atomic.Int64
		stop := util.StartSampler(suiteCtx, 500*time.Millisecond, func(g Gomega) {
			eng, dec := &v1beta1.InferenceReplica{}, &v1beta1.InferenceReplica{}
			// Tolerant snapshot: a late tick can race teardown; skip rather
			// than fail the spec on a transient read error.
			if err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: irprojector.InferenceReplicaName(name, v1beta1.EngineComponent)}, eng); err != nil {
				return
			}
			if err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: irprojector.InferenceReplicaName(name, v1beta1.DecoderComponent)}, dec); err != nil {
				return
			}
			if !bothRolling(eng, dec) {
				return
			}
			samples.Add(1)
			g.Expect(eng.Status.UpdatedReplicas-dec.Status.UpdatedReplicas).To(BeNumerically("<=", 1),
				"engine %d of %d on the new revision against decoder %d of %d: the lockstep let the engine run two steps ahead",
				eng.Status.UpdatedReplicas, replicas, dec.Status.UpdatedReplicas, replicas)
		})
		defer stop()

		// Bump both images in one generation.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The engine, ahead after its first fast replacement, waits on the
		// Ratio gate while the decoder is still on its slow first one: both
		// sides roll drain-first, so the batch step paces them.
		Eventually(func(g Gomega) {
			eng := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			dec := freshInferenceReplica(g, ns.Name, name, v1beta1.DecoderComponent)
			g.Expect(bothRolling(eng, dec)).To(BeTrue(), "both Components must be rolling toward v2")
			g.Expect(eng.Status.UpdatedReplicas).To(BeNumerically(">", dec.Status.UpdatedReplicas),
				"the engine must be ahead for the hold to be the lockstep's")
			g.Expect(eng.Status.RolloutHold).NotTo(BeNil(), "the engine's status.rolloutHold must say why its roll waits")
			g.Expect(eng.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateRatio))
			g.Expect(eng.Status.RolloutHold.Reason).To(ContainSubstring("waits for decoder batch"),
				"the hold must name the batch step, not the serving band")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Both Components converge on v2 and the group goes Idle: the lagging
		// decoder was never held by the lockstep, so nothing deadlocked.
		Eventually(func(g Gomega) {
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				ir := freshInferenceReplica(g, ns.Name, name, comp)
				g.Expect(ir.Status.UpdateRevision).NotTo(BeElementOf(v1Engine, v1Decoder), "%s must roll off v1", comp)
				g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision), "%s must be promoted on v2", comp)
				g.Expect(ir.Status.UpdatedReplicas).To(Equal(int32(replicas)), "%s must have every Instance on v2", comp)
				g.Expect(ir.Status.RolloutHold).To(BeNil(), "%s: status.rolloutHold must clear once the rollout converges", comp)
			}
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		stop()
		Expect(samples.Load()).To(BeNumerically(">=", 3),
			"the sampler read only %d ticks with both Components rolling; the lockstep bound was not meaningfully checked", samples.Load())
	})
})

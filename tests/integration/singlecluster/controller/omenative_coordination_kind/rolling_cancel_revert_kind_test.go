package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Revert mid-rollout under RollingUpdate coord (the
// operator panic-button workflow under RollingUpdate).
//
// cancel_midrollout_kind covers the same cancel-via-revert workflow
// under BlueGreen. This spec covers it under RollingUpdate (parallel
// per-Component rollouts, no atomic gang flip). The contract: after a
// v1 → v2 rollout is mid-flight, reverting the image back to v1 must
// drive the cluster state machine BACK to v1 with no v2 stragglers.
//
// Setup: engine MinReplicas=3 + MaxUnavailable=1 under RollingUpdate
// — multiple recreate cycles per Component give the revert plenty of
// time to land mid-rollout.
var _ = ginkgo.Describe("RollingUpdate cancel via revert", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ru-revert-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("RollingUpdate v1 → v2 → v1 revert converges back to v1 with no v2 stragglers", func() {
		maxUnavail := intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName("ru-revert"),
			WithEngineReplicas(3),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{
					v1beta1.EngineComponent, v1beta1.DecoderComponent,
				},
				Policy: v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:           v1beta1.CoordinationPacingPerComponent,
					MaxUnavailable: &maxUnavail,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// The service's copy of the engine lifecycle names the version 1
		// revision as both current and target once the creation settles;
		// the gates below read the roll and the revert against that name.
		var v1EngineRev string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-revert")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(3)))
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(BeEmpty())
			g.Expect(engCS.Lifecycle.UpdateRevision).To(Equal(engCS.Lifecycle.CurrentRevision),
				"the service must record the engine settled on version 1 before the image changes")
			v1EngineRev = engCS.Lifecycle.CurrentRevision
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("bumping engine v1 → v2 (start the rollout we'll cancel)")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "ru-revert")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Revert only once the service has recorded the version 2 target
		// for the engine, read in the same object as the non-Idle phase.
		// The phase alone is not enough: a pass that read a stale copy of
		// the service writes the previous phase back for a moment, and a
		// revert applied on that reading lands before the push has
		// reached the engine.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-revert")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.UpdateRevision).NotTo(BeEmpty())
			g.Expect(engCS.Lifecycle.UpdateRevision).NotTo(Equal(v1EngineRev),
				"the service must record a target other than version 1 for the engine before the revert is applied")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				NotTo(Equal(v1beta1.CoordinationPhaseIdle),
					"rollout must enter non-Idle before revert is applied")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("reverting engine image back to v1 mid-rollout")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "ru-revert")
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v1"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Converge back to 3 alive engine pods, all on v1.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-revert")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(3)),
				"engine must be back to 3 serving replicas after revert")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle),
					"rollout must return to Idle after revert converges")

			pods := listOMENativePods(g, ns.Name, "ru-revert")
			engCount, v1Count := 0, 0
			for _, pod := range pods {
				if string(v1beta1.ComponentType(pod.Labels["component"])) != string(v1beta1.EngineComponent) {
					continue
				}
				if pod.DeletionTimestamp != nil {
					continue
				}
				engCount++
				for _, ctr := range pod.Spec.Containers {
					if ctr.Name == "ome-container" && ctr.Image == "fake-serving:v1" {
						v1Count++
					}
				}
			}
			g.Expect(engCount).To(Equal(3),
				"expected 3 alive engine pods, got %d", engCount)
			g.Expect(v1Count).To(Equal(3),
				"every alive engine pod must be on fake-serving:v1 after revert (got %d/%d v1 pods); a non-v1 pod = v2 straggler", v1Count, engCount)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Pod-image convergence leads the rollout bookkeeping: the run closes
		// and the group walks down to Idle a few reconciles later. Wait for
		// that settle first — the no-flap invariant is about the SETTLED
		// state, not the tail of the revert itself.
		//
		// The settled state is read with the service's copy of the engine
		// revisions: version 1 as target and as current again. An Idle read
		// without them is a pass that ran before the push reached the
		// engine, and the pass that first sees the version 2 target would
		// still move the phase.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-revert")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.UpdateRevision).To(Equal(v1EngineRev),
				"the service must record version 1 as the engine's target again")
			g.Expect(engCS.Lifecycle.CurrentRevision).To(Equal(v1EngineRev),
				"the service must record version 1 as the engine's current revision again")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle))
			if c.Status.Rollout != nil {
				g.Expect(c.Status.Rollout.ActiveRun).To(BeNil(), "the run must close once the revert converges")
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Final no-flap check: 2s of stable Idle with no run reopening — a
		// reopen here would mean the straggler trigger is churning on a
		// converged workload.
		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, "ru-revert")
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).
				To(Equal(v1beta1.CoordinationPhaseIdle),
					"post-revert state must be stable at Idle")
			if c.Status.Rollout != nil {
				g.Expect(c.Status.Rollout.ActiveRun).To(BeNil(), "no run may reopen on a converged workload")
			}
		}, kindShortTimeout, kindPollInterval).Should(Succeed())
	})
})

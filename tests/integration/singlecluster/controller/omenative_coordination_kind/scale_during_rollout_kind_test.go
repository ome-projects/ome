package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// scale-out of brand-new instance indices during an in-flight rollout.
//
// Pins that a scale-out does not wait for a rollout: with instance-0 mid-
// update (a revision bump in flight), a concurrent scale-up of engine
// MinReplicas 1 → 3 must materialize the brand-new gangs (indices 1,2)
// immediately instead of serializing them behind instance-0's rollout.
// On accelerators with long cold-start compiles a rollout can take
// tens of minutes, so a stalled scale-out is a real outage; the
// surge-free new indices legitimately
// bypass the dispatcher's skip-Create-while-updating gate (genuine
// ActiveOrdinal=0, no RunningRevision to mis-stamp).
//
// Invariants asserted:
//   - instances 1,2 reach Ready WITHOUT waiting on instance-0's rollout
//     to finish.
//   - instance-0 is never duplicated (exactly one live pod under index 0;
//     no stray pod at a phantom ordinal).
//   - the whole Component converges to 3 Ready instances on v2.
var _ = ginkgo.Describe("scale-out new indices during in-flight rollout", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "scale-rollout-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("indices 1,2 reach Ready without waiting on instance-0's rollout", func() {
		// Single-Component engine, SurgeThenDrain (the default), no
		// coordination group — the bypass under test is in the per-
		// Component dispatcher, independent of cross-Component pacing.
		fix := newCoordFixture(ns.Name, WithISVCName("scale-rollout"),
			WithoutDecoder(),
			WithEngineReplicas(1),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// Wait for the single v1 instance to converge.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "scale-rollout")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(BeEmpty())
			insts := instanceStatuses(g, ns.Name, "scale-rollout", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).
				To(Equal(v1beta1.OMENativeInstanceReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		preBump := freshISVC(Default, ns.Name, "scale-rollout")
		v1EngineRev := preBump.Status.Components[v1beta1.EngineComponent].Lifecycle.CurrentRevision

		// Combined update: bump the image (rollout on instance-0) AND
		// scale 1 → 3 in the SAME spec edit. The reconciler must not
		// stall the new indices behind instance-0's surge.
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "scale-rollout")
			three := 3
			cur.Spec.Engine.MinReplicas = &three
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The load-bearing assertion: indices 1 and 2 reach Ready while
		// instance-0 is still rolling. They must not wait for its rollout
		// to complete.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "scale-rollout")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "scale-rollout", v1beta1.EngineComponent)
			seen := map[int32]v1beta1.OMENativeInstancePhase{}
			for _, s := range insts {
				seen[s.Index] = s.Phase
			}
			g.Expect(seen).To(HaveKeyWithValue(int32(1), v1beta1.OMENativeInstanceReady),
				"index 1 must reach Ready without waiting on instance-0's rollout; statuses=%v", seen)
			g.Expect(seen).To(HaveKeyWithValue(int32(2), v1beta1.OMENativeInstanceReady),
				"index 2 must reach Ready without waiting on instance-0's rollout; statuses=%v", seen)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Full convergence: 3 engine instances Ready on v2, group settled.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "scale-rollout")
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(Equal(v1EngineRev),
				"engine CurrentRevision must advance off v1")
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(3)),
				"engine must converge to 3 serving replicas on v2")
			insts := instanceStatuses(g, ns.Name, "scale-rollout", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(3))
			for _, s := range insts {
				g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceReady),
					"instance %d must be Ready; got %q", s.Index, s.Phase)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Pod-level invariant: exactly one live pod per instance index.
		// A stale-ordinal DUPLICATE of instance-0 — one of the two
		// corruption modes the surge-free bypass must avoid — shows up as a
		// second live pod under index 0, and pushes the total to 4.
		//
		// Assert per-index occupancy rather than a literal pod name: which
		// of the two naming slots an instance occupies is surge state, not
		// an invariant. SurgeThenDrain alternates the ordinal (the surge pod
		// is created at 1-ActiveOrdinal and promotion moves ActiveOrdinal to
		// it), so instance-0 legitimately settles at ordinal 1 after its
		// roll while the fresh surge-free indices sit at ordinal 0.
		Eventually(func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, "scale-rollout")
			g.Expect(err).NotTo(HaveOccurred())
			live := []*corev1.Pod{}
			for _, p := range snap.ByComponent[v1beta1.EngineComponent] {
				if p.DeletionTimestamp != nil {
					continue
				}
				live = append(live, p)
			}
			g.Expect(live).To(HaveLen(3),
				"expected exactly 3 alive engine pods post-converge, got %d (a 4th = stale-ordinal duplicate of instance-0)", len(live))
			byIdx := query.BucketPodsByInstanceIdx(live)
			for _, idx := range []int32{0, 1, 2} {
				names := []string{}
				for _, p := range byIdx[idx] {
					names = append(names, p.Name)
				}
				g.Expect(names).To(HaveLen(1),
					"instance %d must have exactly one live pod (two = stale-ordinal duplicate); got %v", idx, names)
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

package scaleout_kind

import (
	"github.com/google/go-cmp/cmp"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/multicluster"
)

// Per-cluster replica ratios divide the source's engine minReplicas and
// maxReplicas across the members: each member copy's bounds are its ratio share
// of the two totals, and dropping a cluster from the affinity hands both totals
// to the clusters that remain.
var _ = ginkgo.Describe("Split with per-cluster replica ratios (KIND)", func() {
	var env *specEnv
	ginkgo.BeforeEach(func() {
		env = setupSpecEnv()
	})

	ginkgo.It("divides both engine totals by ratio and re-divides them when a cluster leaves", func() {
		const (
			sourceMin = 12
			sourceMax = 40
		)
		model, runtime := env.seedModelRuntimeOnMembers()
		clusterA, clusterB := env.members[0], env.members[1]

		ratioTerm := func(wcName string, minRatio, maxRatio int32) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{
				Weights: &v1beta1.ClusterAffinityWeights{
					Engine: &v1beta1.ReplicaRatio{Min: ptr.To(minRatio), Max: ptr.To(maxRatio)},
				},
				MatchFields: []v1beta1.ClusterSelectorRequirement{{
					Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{wcName},
				}},
			}
		}

		env.createSource(model, runtime, v1beta1.PlacementModeSplit, sourceMin, func(src *v1beta1.InferenceService) {
			src.Spec.Engine.MaxReplicas = sourceMax
			// The suite runs no routing controller, so a cluster asked to drain
			// would wait for a TrafficMap that never appears; this spec checks
			// member bounds, not traffic drain.
			src.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
			src.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{
				ratioTerm(clusterA.wcName, 2, 3),
				ratioTerm(clusterB.wcName, 1, 1),
			}
		})

		// memberBounds reads the engine minReplicas and maxReplicas the placer
		// wrote on a member's copy of the source.
		memberBounds := func(g gomega.Gomega, m memberReg) [2]int {
			derived, found, err := multicluster.GetDerived(m.c.ctx, m.c.client, env.isvcNS, env.isvcName)
			g.Expect(err).NotTo(gomega.HaveOccurred(), "get member copy on %s", m.wcName)
			g.Expect(found).To(gomega.BeTrue(), "member copy on %s", m.wcName)
			g.Expect(derived.DeletionTimestamp).To(gomega.BeNil(), "member copy on %s is being deleted", m.wcName)
			g.Expect(derived.Spec.Engine).NotTo(gomega.BeNil())
			g.Expect(derived.Spec.Engine.MinReplicas).NotTo(gomega.BeNil())
			return [2]int{*derived.Spec.Engine.MinReplicas, derived.Spec.Engine.MaxReplicas}
		}

		// expectEnginePods asserts a member runs exactly want engine pods and
		// no other live ones. The member's HPA cannot grow past minReplicas:
		// the engine requests no CPU and the suite installs no metrics server.
		expectEnginePods := func(g gomega.Gomega, m memberReg, want int) {
			live, running := 0, 0
			for _, pod := range enginePodsOn(g, m.c, env.isvcNS, env.isvcName) {
				if !pod.DeletionTimestamp.IsZero() {
					continue
				}
				live++
				if pod.Status.Phase == corev1.PodRunning {
					running++
				}
			}
			g.Expect(cmp.Diff([2]int{want, want}, [2]int{live, running})).To(gomega.BeEmpty(), "live, running engine pods on %s", m.wcName)
		}

		ginkgo.By("waiting for cluster-a to get engines 8..30 and cluster-b 4..10")
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(cmp.Diff([2]int{8, 30}, memberBounds(g, clusterA))).To(gomega.BeEmpty(), "cluster-a bounds")
			g.Expect(cmp.Diff([2]int{4, 10}, memberBounds(g, clusterB))).To(gomega.BeEmpty(), "cluster-b bounds")
			expectEnginePods(g, clusterA, 8)
			expectEnginePods(g, clusterB, 4)
		}).WithTimeout(longTimeout).WithPolling(pollInterval).Should(gomega.Succeed())

		ginkgo.By("dropping cluster-b from the affinity")
		gomega.Eventually(func(g gomega.Gomega) {
			src := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKey{Namespace: env.isvcNS, Name: env.isvcName}, src)).To(gomega.Succeed())
			src.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{ratioTerm(clusterA.wcName, 2, 3)}
			g.Expect(controlCluster.client.Update(controlCluster.ctx, src)).To(gomega.Succeed())
		}).WithTimeout(mediumTimeout).WithPolling(pollInterval).Should(gomega.Succeed())

		// Only the end state is asserted: cluster-b's copy is gone and
		// cluster-a holds both full totals.
		ginkgo.By("waiting for cluster-b's copy to go and cluster-a to get engines 12..40")
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(derivedSweptOn(clusterB.c, env.isvcNS, env.isvcName)).To(gomega.BeTrue(), "cluster-b copy swept")
			g.Expect(cmp.Diff([2]int{sourceMin, sourceMax}, memberBounds(g, clusterA))).To(gomega.BeEmpty(), "cluster-a bounds")
			expectEnginePods(g, clusterA, sourceMin)
		}).WithTimeout(longTimeout).WithPolling(pollInterval).Should(gomega.Succeed())
	})
})

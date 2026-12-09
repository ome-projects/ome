package acceleratorquota_materialize

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

var _ = ginkgo.Describe("AcceleratorQuota preemption materialization", func() {
	ginkgo.It("updates and removes preemption without replacing the queue", func() {
		leaf := uniqueName("leaf-preemption")
		mustCreateQuota(cohortNode(v1beta1.AcceleratorQuotaRootName, ""))
		mustCreateQuota(leafNode(leaf, v1beta1.AcceleratorQuotaRootName, gpuFlavor, "8"))
		original := getCQ(leaf)
		expectPreemption(leaf, defaultPreemption())

		for _, tc := range []struct {
			name   string
			policy *v1beta1.AcceleratorQuotaPreemption
			want   *kueuev1beta2.ClusterQueuePreemption
		}{
			{
				name: "all policies and a zero priority threshold",
				policy: &v1beta1.AcceleratorQuotaPreemption{
					ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionAny,
					WithinClusterQueue:  v1beta1.AcceleratorQuotaPreemptionLowerOrNewerEqualPriority,
					BorrowWithinCohort: &v1beta1.AcceleratorQuotaBorrowWithinCohort{
						Policy: v1beta1.AcceleratorQuotaPreemptionLowerPriority, MaxPriorityThreshold: ptr.To(int32(0)),
					},
				},
				want: &kueuev1beta2.ClusterQueuePreemption{
					ReclaimWithinCohort: kueuev1beta2.PreemptionPolicyAny,
					WithinClusterQueue:  kueuev1beta2.PreemptionPolicyLowerOrNewerEqualPriority,
					BorrowWithinCohort: &kueuev1beta2.BorrowWithinCohort{
						Policy: kueuev1beta2.BorrowWithinCohortPolicyLowerPriority, MaxPriorityThreshold: ptr.To(int32(0)),
					},
				},
			},
			{
				name:   "only reclaim remains configured",
				policy: &v1beta1.AcceleratorQuotaPreemption{ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionLowerPriority},
				want: &kueuev1beta2.ClusterQueuePreemption{
					ReclaimWithinCohort: kueuev1beta2.PreemptionPolicyLowerPriority,
					WithinClusterQueue:  kueuev1beta2.PreemptionPolicyNever,
					BorrowWithinCohort:  &kueuev1beta2.BorrowWithinCohort{Policy: kueuev1beta2.BorrowWithinCohortPolicyNever},
				},
			},
			{name: "empty policy", policy: &v1beta1.AcceleratorQuotaPreemption{}, want: defaultPreemption()},
			{name: "removed policy", want: defaultPreemption()},
		} {
			ginkgo.By(tc.name)
			setPreemption(leaf, tc.policy)
			expectPreemption(leaf, tc.want)
			gomega.Expect(getCQ(leaf).UID).To(gomega.Equal(original.UID))
		}
	})

	ginkgo.It("preserves a separately owned policy and reports conflicting customization", func() {
		leaf := uniqueName("leaf-policy-owner")
		mustCreateQuota(cohortNode(v1beta1.AcceleratorQuotaRootName, ""))
		mustCreateQuota(leafNode(leaf, v1beta1.AcceleratorQuotaRootName, gpuFlavor, "8"))
		getCQ(leaf)
		otherManagerConfig := kueueac.ClusterQueue(leaf).WithSpec(kueueac.ClusterQueueSpec().WithPreemption(
			kueueac.ClusterQueuePreemption().WithWithinClusterQueue(kueuev1beta2.PreemptionPolicyLowerPriority)))
		gomega.Expect(k8sClient.Apply(suiteCtx, otherManagerConfig,
			client.FieldOwner("operator-preemption"), client.ForceOwnership)).To(gomega.Succeed())

		want := defaultPreemption()
		want.WithinClusterQueue = kueuev1beta2.PreemptionPolicyLowerPriority
		setPreemption(leaf, &v1beta1.AcceleratorQuotaPreemption{ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionAny})
		want.ReclaimWithinCohort = kueuev1beta2.PreemptionPolicyAny
		expectPreemption(leaf, want)
		setPreemption(leaf, nil)
		want.ReclaimWithinCohort = kueuev1beta2.PreemptionPolicyNever
		expectPreemption(leaf, want)

		setPreemption(leaf, &v1beta1.AcceleratorQuotaPreemption{
			WithinClusterQueue: v1beta1.AcceleratorQuotaPreemptionLowerOrNewerEqualPriority,
		})
		gomega.Eventually(func(g gomega.Gomega) {
			var quota v1beta1.AcceleratorQuota
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: leaf}, &quota)).To(gomega.Succeed())
			condition := apimeta.FindStatusCondition(quota.Status.Conditions, v1beta1.AcceleratorQuotaMaterialized)
			g.Expect(condition).NotTo(gomega.BeNil())
			g.Expect(condition.ObservedGeneration).To(gomega.Equal(quota.Generation))
			g.Expect(condition.Reason).To(gomega.Equal(v1beta1.AcceleratorQuotaReasonMaterializationFailed))
		}, timeout, interval).Should(gomega.Succeed())
		expectPreemption(leaf, want)
	})
})

func defaultPreemption() *kueuev1beta2.ClusterQueuePreemption {
	return &kueuev1beta2.ClusterQueuePreemption{
		ReclaimWithinCohort: kueuev1beta2.PreemptionPolicyNever,
		WithinClusterQueue:  kueuev1beta2.PreemptionPolicyNever,
		BorrowWithinCohort:  &kueuev1beta2.BorrowWithinCohort{Policy: kueuev1beta2.BorrowWithinCohortPolicyNever},
	}
}

func setPreemption(name string, policy *v1beta1.AcceleratorQuotaPreemption) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func() error {
		var quota v1beta1.AcceleratorQuota
		if err := k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, &quota); err != nil {
			return err
		}
		quota.Spec.Preemption = policy.DeepCopy()
		return k8sClient.Update(suiteCtx, &quota)
	}, timeout, interval).Should(gomega.Succeed())
}

func expectPreemption(name string, want *kueuev1beta2.ClusterQueuePreemption) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		var cq kueuev1beta2.ClusterQueue
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, &cq)).To(gomega.Succeed())
		g.Expect(cq.Spec.Preemption).To(gomega.Equal(want))
	}, timeout, interval).Should(gomega.Succeed())
}

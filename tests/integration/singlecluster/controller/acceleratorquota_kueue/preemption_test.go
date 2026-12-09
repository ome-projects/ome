package acceleratorquota_kueue

import (
	"fmt"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	podtesting "sigs.k8s.io/kueue/pkg/util/testingjobs/pod"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The borrower has two admitted Pods and a third waiting. Its idle sibling
// later requests its entire nominal share, requiring the loan to be returned.
func expectBorrowingAndReclamation() {
	ginkgo.GinkgoHelper()
	ginkgo.By("admitting the waiting Pod against an explicitly allowed loan")
	updateQuotaPolicy(leafName, func(q *v1beta1.AcceleratorQuota) {
		q.Spec.Budgets[0].BorrowingLimit = resource.NewQuantity(perPod, resource.DecimalSI)
	})
	expectAdmitted(leafName, 3*perPod)

	ginkgo.By("keeping the owner's request gated while reclaim defaults to Never")
	owner := podtesting.MakePod("quota-owner", idleNS).Queue(idleName).
		RequestAndLimit(acceleratorResource, fmt.Sprintf("%d", nominal)).Obj()
	gomega.Expect(k8sClient.Create(suiteCtx, owner)).To(gomega.Succeed())
	gomega.Consistently(func(g gomega.Gomega) {
		var pod corev1.Pod
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(owner), &pod)).To(gomega.Succeed())
		g.Expect(pod.Spec.SchedulingGates).NotTo(gomega.BeEmpty())
		g.Expect(admittedOn(g, leafName)).To(gomega.Equal(int64(3 * perPod)))
	}, "5s", interval).Should(gomega.Succeed())

	ginkgo.By("reclaiming the loan when the owner's AcceleratorQuota enables Any")
	updateQuotaPolicy(idleName, func(q *v1beta1.AcceleratorQuota) {
		q.Spec.Preemption = &v1beta1.AcceleratorQuotaPreemption{
			ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionAny,
		}
	})
	gomega.Eventually(func(g gomega.Gomega) {
		var pod corev1.Pod
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(owner), &pod)).To(gomega.Succeed())
		g.Expect(pod.Spec.SchedulingGates).To(gomega.BeEmpty())
	}, timeout, interval).Should(gomega.Succeed())
	expectAdmitted(leafName, nominal)
	expectAdmitted(idleName, nominal)
	expectAdmitted(tenantsName, tierNominal)
	gomega.Eventually(remainingBorrowerPods, timeout, interval).Should(gomega.Equal(2),
		"Kueue must delete one borrower Pod to release the owner's share")
}

func updateQuotaPolicy(name string, update func(*v1beta1.AcceleratorQuota)) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func() error {
		var quota v1beta1.AcceleratorQuota
		if err := k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, &quota); err != nil {
			return err
		}
		update(&quota)
		return k8sClient.Update(suiteCtx, &quota)
	}, timeout, interval).Should(gomega.Succeed())
}

func remainingBorrowerPods() (int, error) {
	remaining := 0
	for _, name := range []string{"w1", "w2", "w3"} {
		var pod corev1.Pod
		err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: tenantNS, Name: name}, &pod)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if pod.DeletionTimestamp.IsZero() {
			remaining++
		}
	}
	return remaining, nil
}

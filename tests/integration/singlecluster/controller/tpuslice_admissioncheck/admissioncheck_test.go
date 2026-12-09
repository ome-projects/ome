package tpusliceadmissioncheck

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const (
	timeout  = "30s"
	interval = "200ms"
)

// clusterQueueListing is a ClusterQueue whose only admission check is check.
func clusterQueueListing(name, check string) *kueue.ClusterQueue {
	return &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueue.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{},
			AdmissionChecksStrategy: &kueue.AdmissionChecksStrategy{
				AdmissionChecks: []kueue.AdmissionCheckStrategyRule{{Name: kueue.AdmissionCheckReference(check)}},
			},
		},
	}
}

func activeCondition(obj client.Object, conditions func() []metav1.Condition) func(gomega.Gomega) *metav1.Condition {
	return func(g gomega.Gomega) *metav1.Condition {
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(obj), obj)).To(gomega.Succeed())
		return apimeta.FindStatusCondition(conditions(), "Active")
	}
}

var _ = ginkgo.Describe("TPU slice admission check", func() {
	ginkgo.It("opens a ClusterQueue that lists an admission check the controller answers", func() {
		ac := &kueue.AdmissionCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "tpu-slices"},
			Spec:       kueue.AdmissionCheckSpec{ControllerName: controllerName},
		}
		gomega.Expect(k8sClient.Create(suiteCtx, ac)).To(gomega.Succeed())
		cq := clusterQueueListing("tpu-queue", ac.Name)
		gomega.Expect(k8sClient.Create(suiteCtx, cq)).To(gomega.Succeed())

		gomega.Eventually(activeCondition(ac, func() []metav1.Condition { return ac.Status.Conditions }), timeout, interval).
			Should(gomega.HaveField("Status", metav1.ConditionTrue))
		gomega.Eventually(activeCondition(cq, func() []metav1.Condition { return cq.Status.Conditions }), timeout, interval).
			Should(gomega.HaveField("Status", metav1.ConditionTrue))
	})

	ginkgo.It("leaves another controller's admission check, and its ClusterQueue, inactive", func() {
		ac := &kueue.AdmissionCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "other-check"},
			Spec:       kueue.AdmissionCheckSpec{ControllerName: "example.com/other"},
		}
		gomega.Expect(k8sClient.Create(suiteCtx, ac)).To(gomega.Succeed())
		cq := clusterQueueListing("other-queue", ac.Name)
		gomega.Expect(k8sClient.Create(suiteCtx, cq)).To(gomega.Succeed())

		gomega.Eventually(activeCondition(cq, func() []metav1.Condition { return cq.Status.Conditions }), timeout, interval).
			Should(gomega.HaveField("Reason", kueue.ClusterQueueActiveReasonAdmissionCheckInactive))
		gomega.Consistently(activeCondition(ac, func() []metav1.Condition { return ac.Status.Conditions }), "2s", interval).
			Should(gomega.BeNil())
	})
})

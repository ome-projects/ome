package inferencereplicasliceadmission

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/tpuslice/gke"
)

// longWait is how long a spec allows Kueue and OME to act after a timeout.
const longWait = 90 * time.Second

// answersCounted reads how many state answers OME has written.
func answersCounted(g Gomega, state kueue.CheckState) float64 {
	families, err := ctrlmetrics.Registry.Gather()
	g.Expect(err).NotTo(HaveOccurred())
	for _, f := range families {
		if f.GetName() != "ome_tpu_slice_admission_answers_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "state" && l.GetValue() == string(state) {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

var _ = ginkgo.Describe("A slow slice hands its quota back", func() {
	ginkgo.It("answers Retry when the slice is not ready in time, then provisions again", func() {
		ns := "retry-slow"
		applyQueue(ns, chips)
		retriesBefore := answersCounted(Default, kueue.CheckStateRetry)
		ir := queuedSliceReplica(ns, "llama-engine")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		pod := awaitOnePod(ns)

		ginkgo.By("provisioning a slice that never becomes ready")
		first := gke.NewObject()
		Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: awaitSlice(ir)}, first)).To(Succeed())

		ginkgo.By("answering Retry past the provision timeout, so Kueue hands the quota back and the slice is released")
		Eventually(func(g Gomega) {
			g.Expect(answersCounted(g, kueue.CheckStateRetry)).To(BeNumerically(">", retriesBefore))
			current := gke.NewObject()
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(first), current)
			g.Expect(err != nil || current.GetUID() != first.GetUID()).To(BeTrue(), "the slow slice must be released")
		}, provisionTimeout+longWait, interval).Should(Succeed())

		ginkgo.By("provisioning again once Kueue queues the workload again, and admitting it once the slice is ready")
		var second string
		Eventually(func(g Gomega) {
			current := gke.NewObject()
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(first), current)).To(Succeed())
			g.Expect(current.GetUID()).NotTo(Equal(first.GetUID()))
			second = current.GetName()
		}, timeout, interval).Should(Succeed())
		readySlice(second)
		awaitAdmitted(client.ObjectKeyFromObject(&pod))
	})
})

package scheduler_failover_kind

import (
	"fmt"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/tests/integration/util"
)

// Gang preemption on a real kubelet. Domain A runs two low-priority gangs of
// one pod each, domain B a medium-priority gang of two. A high-priority gang of
// two fits in neither, so the scheduler evicts both low-priority gangs and the
// high gang takes domain A once their pods have really shut down. The medium
// gang is never touched.
var _ = ginkgo.Describe("Gang preemption (KIND)", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "gang-preemption-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		// Evicted pods may still sleep in preStop; nothing here waits for them.
		Expect(k8sClient.DeleteAllOf(suiteCtx, &corev1.Pod{},
			client.InNamespace(ns.Name), client.GracePeriodSeconds(0))).To(Succeed())
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("evicts the lowest-priority gangs whole and keeps their domain for the new gang while their pods shut down", func() {
		s := startPreemptionStory(ns.Name, firstLowShutdownSeconds, secondLowShutdownSeconds)
		stop := s.watch()
		defer stop()

		ginkgo.By("creating a standalone pod while the evicted pods shut down")
		const standalone = "standalone"
		Expect(k8sClient.Create(suiteCtx, preemptionPod(ns.Name, standalone, s.classes.low, "", 0))).To(Succeed())

		// Once the first evicted pod is gone its node has room, but the high gang
		// still waits for the second; only the reservation keeps the standalone
		// pod off that node.
		ginkgo.By("expecting the standalone pod refused the free node of domain " + domainA + " while the high gang waits")
		Eventually(func(g Gomega) {
			g.Expect(scheduledMessage(g, ns.Name, standalone)).To(ContainSubstring("reserved for a forming gang"))
			for _, name := range s.high {
				g.Expect(nodeOf(g, ns.Name, name)).To(BeEmpty(), "high-gang pod %s must wait while an evicted pod shuts down", name)
			}
			g.Expect(s.lowStillShuttingDown(g)).To(BeTrue(), "the second evicted pod must still be shutting down")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the high gang running in domain " + domainA + " once the evicted pods are gone")
		s.waitForHighGangInDomainA()

		Expect(stop()).To(BeNumerically(">", 0), "the held-domain invariant must have been sampled")
		Expect(nodeOf(Default, ns.Name, standalone)).To(BeEmpty(), "the standalone pod has no room and must stay pending")

		ginkgo.By("expecting an event on each evicted pod and the eviction named on the high gang")
		for _, pod := range s.low {
			expectEvent(ns.Name, []string{pod.Name}, "Preempted", "to free domain "+domainA)
		}
		expectEvent(ns.Name, s.high, "FailedScheduling",
			fmt.Sprintf("evicted %d lower-priority pods", len(s.low)))
	})

	ginkgo.It("a new scheduler leader keeps the domain the old leader freed and evicts nothing more", func() {
		s := startPreemptionStory(ns.Name, leaderChangeShutdownSeconds, leaderChangeShutdownSeconds)
		stop := s.watch()
		defer stop()

		ginkgo.By("deleting the scheduler leader while the evicted pods shut down")
		var leader *corev1.Pod
		var firstHolder string
		Eventually(func(g Gomega) {
			firstHolder = leaseHolder(g)
			leader = holderPod(firstHolder, schedulerPods(g))
			g.Expect(leader).NotTo(BeNil(), "the Lease holder %q must be one of the scheduler pods", firstHolder)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Expect(k8sClient.Delete(suiteCtx, leader)).To(Succeed())

		ginkgo.By("expecting another replica to take the Lease before the evicted pods are gone")
		Eventually(func(g Gomega) {
			holder := leaseHolder(g)
			g.Expect(holder).NotTo(Equal(firstHolder), "the Lease must leave the deleted leader")
			next := holderPod(holder, schedulerPods(g))
			g.Expect(next).NotTo(BeNil(), "the new holder %q must be one of the scheduler pods", holder)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Expect(s.lowStillShuttingDown(Default)).To(BeTrue(),
			"the new leader must take over while the evicted pods still shut down, or this spec proves nothing")

		ginkgo.By("expecting the new leader to hold domain " + domainA + " without evicting anything")
		expectEvent(ns.Name, s.high, "FailedScheduling", "holding domain "+domainA)

		ginkgo.By("expecting the high gang running in domain " + domainA + " once the evicted pods are gone")
		s.waitForHighGangInDomainA()
		Expect(stop()).To(BeNumerically(">", 0), "the held-domain invariant must have been sampled")
	})
})

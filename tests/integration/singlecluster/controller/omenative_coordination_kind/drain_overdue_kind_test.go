package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// drainOverdueReadyTimeout is the Instance readiness deadline the spec sets
// on the Component; a scale-down's Delete operation takes it as its own
// deadline, so the drain is overdue once it has run this long.
const drainOverdueReadyTimeout = 45 * time.Second

// A scale-down drains the Instance it removes and then deletes its pods. A
// pod on a node whose kubelet stopped never leaves, so the drain outlives
// the operation's deadline. With no force-delete policy configured nothing
// automated removes the pod; the engine says so once, with a DrainOverdue
// Warning naming the Instance, how far past the deadline it is and the pod
// still Terminating, and force-deletes nothing.
var _ = ginkgo.Describe("OMENative drain overdue on a dead node (KIND)", ginkgo.Ordered, func() {
	const name = "drain-overdue"
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "drain-overdue-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("announces the overdue drain once and force-deletes nothing while no policy is configured", func() {
		configureLifecycleConfig(lifecycleNoForceDeleteJSON)

		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineReplicas(2))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			InstanceReadyTimeout: &metav1.Duration{Duration: drainOverdueReadyTimeout},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(2))
			for _, s := range insts {
				g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		victim := aliveEnginePodForInstance(Default, ns.Name, name, 1)
		Expect(victim.Spec.NodeName).NotTo(BeEmpty(), "the victim pod must be scheduled")
		pauseKindNode(victim.Spec.NodeName)

		since := eventsSince()
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			one := 1
			cur.Spec.Engine.MinReplicas = &one
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The Delete operation opens with the Component's readiness deadline;
		// the frozen kubelet never acknowledges the termination, so the
		// drain runs past it and is announced once, naming the pod.
		Eventually(func(g Gomega) {
			overdue := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonDrainOverdue), since)
			g.Expect(overdue).To(HaveLen(1), "the overdue drain is announced once")
			g.Expect(overdue[0]).To(ContainSubstring("instance=1"))
			g.Expect(overdue[0]).To(ContainSubstring("drain overdue by"))
			g.Expect(overdue[0]).To(ContainSubstring(victim.Name))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Visibility only: the row keeps its Delete operation, the pod stays
		// (the original object, Terminating), and nothing force-deletes it.
		Consistently(func(g Gomega) {
			cur := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: victim.Name}, cur)).To(Succeed())
			g.Expect(cur.UID).To(Equal(victim.UID))
			g.Expect(eventsWithReason(g, ns.Name, string(workloadtypes.EventReasonPodForceDeleted))).To(BeEmpty(),
				"no force-delete may fire while no policy is configured")
			g.Expect(eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonDrainOverdue), since)).To(HaveLen(1),
				"the announcement is not repeated")
		}, kindSteadyStateWindow, kindPollInterval).Should(Succeed())
	})
})

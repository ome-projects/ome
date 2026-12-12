package scheduler_failover_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/kindutil"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Two scheduler replicas on two workers elect a leader through a Lease. The
// node under the leader is paused, a gang is created, and the standby must
// take the Lease and place the gang on live nodes while that node is down.
var _ = ginkgo.Describe("Gang scheduler leader failover (KIND)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "scheduler-failover-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("the standby takes over when the leader's node dies and places a new gang on live nodes", func() {
		const isvcName = "failover-gang"
		const gangSize = gangWorkerSize + 1

		ginkgo.By("finding the scheduler leader through its Lease")
		var replicas []corev1.Pod
		var leader *corev1.Pod
		var firstHolder string
		Eventually(func(g Gomega) {
			replicas = schedulerPods(g)
			g.Expect(replicas).To(HaveLen(schedulerReplicas), "the chart must run one leader and one standby")
			firstHolder = leaseHolder(g)
			g.Expect(firstHolder).NotTo(BeEmpty(), "a replica must have won the Lease")
			leader = holderPod(firstHolder, replicas)
			g.Expect(leader).NotTo(BeNil(), "the Lease holder %q must be one of the scheduler pods", firstHolder)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		deadNode := leader.Spec.NodeName
		Expect(deadNode).NotTo(BeEmpty(), "the leader must be bound to a node")
		Expect(isControlPlaneNode(Default, deadNode)).To(BeFalse(),
			"two replicas must run on worker nodes, not on the control-plane node")
		for i := range replicas {
			if replicas[i].Name != leader.Name {
				Expect(replicas[i].Spec.NodeName).NotTo(Equal(deadNode),
					"the standby %s must live on another node than the leader", replicas[i].Name)
			}
		}

		// From the moment the node dies until the gang serves, no pod of the
		// spec's namespace may be bound to it: a frozen kubelet never runs one.
		stop := util.StartSampler(suiteCtx, kindPollInterval, func(g Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(ns.Name))).To(Succeed())
			for i := range pods.Items {
				g.Expect(pods.Items[i].Spec.NodeName).NotTo(Equal(deadNode),
					"pod %s was bound to the dead node %s", pods.Items[i].Name, deadNode)
			}
		})
		defer stop()

		ginkgo.By("pausing node " + deadNode + " under the leader")
		pauseKindNode(deadNode)

		ginkgo.By("waiting for the cluster to mark " + deadNode + " NotReady")
		Eventually(func(g Gomega) {
			node := &corev1.Node{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: deadNode}, node)).To(Succeed())
			g.Expect(nodeIsReady(node)).To(BeFalse(), "the paused node must stop reporting Ready")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("creating a gang of one leader and one worker while the scheduler leader is frozen")
		fix := newGangFixture(ns.Name, isvcName)
		kindfix.ApplyFixture(Default, fix)
		kindfix.DeferFixtureCleanup(fix)

		ginkgo.By("expecting the Lease to pass to the standby within the lease window")
		var newLeader *corev1.Pod
		Eventually(func(g Gomega) {
			holder := leaseHolder(g)
			g.Expect(holder).NotTo(Equal(firstHolder), "the Lease must leave the frozen leader")
			newLeader = holderPod(holder, schedulerPods(g))
			g.Expect(newLeader).NotTo(BeNil(), "the new holder %q must be one of the scheduler pods", holder)
			g.Expect(newLeader.Spec.NodeName).NotTo(Equal(deadNode), "the new leader must run on a live node")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting both gang members Ready on live nodes while " + deadNode + " is still NotReady")
		Eventually(func(g Gomega) {
			node := &corev1.Node{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: deadNode}, node)).To(Succeed())
			g.Expect(nodeIsReady(node)).To(BeFalse(), "the placement must not wait for the dead node to return")

			insts := engineInstances(g, ns.Name, isvcName)
			g.Expect(insts).To(HaveLen(1), "the gang is one Instance")
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the controller must report the gang Ready")

			pods := gangPods(g, ns.Name, isvcName)
			g.Expect(pods).To(HaveLen(gangSize), "the gang must be whole")
			runners := map[string]int{}
			for i := range pods {
				pod := &pods[i]
				g.Expect(pod.Spec.SchedulerName).To(Equal(kindfix.SchedulerName()), "member %s must select the gang scheduler", pod.Name)
				g.Expect(pod.Spec.NodeName).NotTo(BeEmpty(), "member %s must be bound", pod.Name)
				g.Expect(pod.Spec.NodeName).NotTo(Equal(deadNode), "member %s must be placed away from the dead node", pod.Name)
				g.Expect(kindutil.PodIsReady(pod)).To(BeTrue(), "member %s must be Ready", pod.Name)
				runners[pod.Labels[query.LabelRunner]]++
			}
			g.Expect(runners).To(Equal(map[string]int{
				string(v1beta1.RunnerNameLeader): 1,
				string(v1beta1.RunnerNameWorker): gangWorkerSize,
			}), "the gang must have one leader and its workers")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		samples := stop()
		Expect(samples).To(BeNumerically(">", 0), "the no-binding-to-the-dead-node invariant must have been sampled while the node was down")
		Expect(newLeader.Name).NotTo(Equal(leader.Name), "the pod that placed the gang must be the standby, not the frozen leader")
	})
})

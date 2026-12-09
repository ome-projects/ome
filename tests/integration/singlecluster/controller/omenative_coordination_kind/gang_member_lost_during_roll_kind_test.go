package omenative_coordination_kind

import (
	"sync/atomic"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// evictionTolerationSeconds is how long the pods of this story tolerate an
// unreachable node before the taint manager evicts them, so a dead node
// turns a lost member into a Terminating one inside the suite's budget.
// The chain the long waits below follow: the node turns Unknown after the
// node-monitor grace, the unreachable taint lands, the taint manager
// evicts the member after this many seconds, the member sticks
// Terminating on the dead kubelet, and the force-delete sweep frees it
// once it is past its own deletion deadline by the policy's slack
// (forceDeleteLifecycleJSON) with the node unreachable for the policy's
// threshold.
const evictionTolerationSeconds = int64(30)

// A gang that loses its worker to a dead node mid-roll is replaced by the
// roll onto the new revision, not left half-built behind the budget.
//
// Two leader+worker engine gangs roll by recreate under an unavailability
// budget of one, in a rolling group with a decoder, under
// RecreateInstanceOnPodRestart with the force-delete policy on. Version 1
// pins every leader to one worker node and every worker to the other; the
// push to version 2 moves the image and pins both runners to the leaders'
// node, so every rebuild lands there. While the first gang is being
// recreated, the workers' node is cordoned and paused: the second gang,
// still on version 1, loses its worker, keeps its leader, and serves
// nothing as a whole. The group's serving count already carries it as the
// one Instance unavailable, and its repair is left to the roll because the
// gang is off the roll target. OME must replace that gang onto version 2
// while the node is still down: the dead worker is force-deleted once it is
// past its own deletion deadline, the healthy gang is never taken down for
// it, no repair is recorded for it, and the roll finishes with both gangs
// serving version 2 away from the dead node.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/pod.nodeLost/before
var _ = ginkgo.Describe("OMENative replaces a gang short of a member during a recreate roll (KIND)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "omenative-gang-lost-roll-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("rolls the gang whose worker died onto the new revision and finishes the roll", func() {
		const isvcName = "gang-lost-roll"
		const engineReplicas = 2
		const podsPerGang = 2
		const healthyIndex, brokenIndex = "0", "1"
		configureLifecycleConfig(forceDeleteLifecycleJSON)

		workers := schedulableWorkerNodes(Default)
		Expect(len(workers)).To(BeNumerically(">=", 2),
			"the story needs a node for the leaders and a node to lose the workers on; got %v", workers)
		leaderNode, workerNode := workers[0], workers[1]

		maxUnavail := intstr.FromInt(1)
		restartPolicy := v1beta1.InstanceRestartPolicyRecreateInstance
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithEngineReplicas(engineReplicas),
			WithEngineWorkerSize(podsPerGang-1),
			WithEngineImage("fake-serving:v1"),
			WithEngineStartupDelay(20),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:           v1beta1.CoordinationPacingPerComponent,
					MaxUnavailable: &maxUnavail,
				},
			}))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			RestartPolicy: &restartPolicy,
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategyRecreatePod,
				RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &maxUnavail},
			},
		}
		// Every leader on one node, every worker on the other, so pausing
		// the workers' node takes exactly the workers. The decoder stays
		// beside the leaders, out of the story.
		pinTo := func(spec *v1beta1.PodSpec, node string) {
			spec.NodeSelector = map[string]string{corev1.LabelHostname: node}
			spec.Tolerations = []corev1.Toleration{
				{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: ptr.To(evictionTolerationSeconds)},
				{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: ptr.To(evictionTolerationSeconds)},
			}
		}
		pinTo(&fix.ISVC.Spec.Engine.Leader.PodSpec, leaderNode)
		pinTo(&fix.ISVC.Spec.Engine.Worker.PodSpec, workerNode)
		pinTo(&fix.ISVC.Spec.Decoder.PodSpec, leaderNode)
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for both gangs to serve version 1 with the workers on " + workerNode)
		var v1Hash, v1Target string
		original := map[types.UID]string{}
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, isvcName)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(engineReplicas)))
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(BeEmpty(), "engine CurrentRevision must be promoted before the push")
			v1Hash = query.RevisionHashFromControllerRevisionName(engCS.Lifecycle.CurrentRevision)
			v1Target = engineTargetRevision(g, ns.Name, isvcName)
			original = map[types.UID]string{}
			for _, idx := range []int32{0, 1} {
				members := liveEnginePodsOfInstance(g, ns.Name, isvcName, idx)
				g.Expect(members).To(HaveLen(podsPerGang), "gang %d must be whole", idx)
				for _, pod := range members {
					want := leaderNode
					if pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
						want = workerNode
					}
					g.Expect(pod.Spec.NodeName).To(Equal(want), "member %s must sit on its pinned node", pod.Name)
					g.Expect(podreadiness.ReadyAndServing(&pod)).To(BeTrue(), "member %s must be in rotation", pod.Name)
					original[pod.UID] = pod.Name
				}
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("pushing version 2, which pins every runner to " + leaderNode)
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.Leader.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Engine.Worker.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Engine.Worker.PodSpec.NodeSelector = map[string]string{corev1.LabelHostname: leaderNode}
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		pushSeenAt := awaitEngineTargetMoved(ns.Name, isvcName, v1Target)

		ginkgo.By("waiting for the first gang's recreate to open while the second gang is untouched")
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(engineReplicas))
			g.Expect(insts[0].Operation).NotTo(BeNil(), "the first gang's recreate must be in flight")
			g.Expect(insts[0].Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
			g.Expect(insts[1].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[1].Operation).To(BeNil(), "the second gang must still be untouched on version 1")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("cordoning and pausing " + workerNode + " under the second gang's worker")
		cordonNode(workerNode)
		pauseKindNode(workerNode)
		lostWorker := query.PodName(isvcName, workloadtypes.ComponentEngine, 1, workloadtypes.RunnerWorker, 0)
		Expect(original).To(ContainElement(lostWorker), "the second gang's worker must be among the original pods")

		// The healthy gang's members, once they serve version 2, stay in
		// rotation for the rest of the story: replacing a gang that is
		// already down costs no serving capacity.
		var healthyOnV2 atomic.Pointer[map[types.UID]bool]
		stop := util.StartSampler(suiteCtx, kindPollInterval, func(g Gomega) {
			members := healthyOnV2.Load()
			if members == nil {
				return
			}
			for _, pod := range listOMENativePods(g, ns.Name, isvcName) {
				if (*members)[pod.UID] {
					g.Expect(pod.DeletionTimestamp).To(BeNil(), "healthy gang member %s was deleted while the broken gang was replaced", pod.Name)
					g.Expect(podreadiness.IsServing(&pod)).To(BeTrue(), "healthy gang member %s left rotation while the broken gang was replaced", pod.Name)
				}
			}
		})
		defer stop()

		ginkgo.By("the first gang lands on version 2 and the second gang's worker is force-deleted off the dead node")
		Eventually(func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, isvcName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(servingEnginePodOfInstance(snap, healthyIndex, v1Hash)).To(BeTrue(), "the first gang must serve version 2")
			members := liveEnginePodsOfInstance(g, ns.Name, isvcName, 0)
			g.Expect(members).To(HaveLen(podsPerGang))
			onV2 := map[types.UID]bool{}
			for _, pod := range members {
				g.Expect(pod.Labels[query.LabelRevisionHash]).NotTo(Equal(v1Hash))
				g.Expect(podreadiness.ReadyAndServing(&pod)).To(BeTrue())
				onV2[pod.UID] = true
			}
			healthyOnV2.Store(&onV2)
			cur := &corev1.Pod{}
			err = k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: lostWorker}, cur)
			if err == nil {
				g.Expect(original[cur.UID]).To(BeEmpty(),
					"the lost worker %s must leave the API despite the paused kubelet: the taint manager evicts it %ds after the unreachable taint lands, and the force-delete sweep frees it once it is past its deletion deadline by the policy's slack",
					lostWorker, evictionTolerationSeconds)
			} else {
				g.Expect(client.IgnoreNotFound(err)).To(Succeed())
			}
			events := eventsWithReason(g, ns.Name, "PodForceDeleted")
			named := false
			for _, e := range events {
				if containsAll(e.Message, lostWorker, workerNode) {
					named = true
				}
			}
			g.Expect(named).To(BeTrue(), "PodForceDeleted must name the lost worker %s on %s once the node has been unreachable for the policy's threshold", lostWorker, workerNode)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("the second gang is replaced onto version 2 while " + workerNode + " is still down, and the roll finishes")
		Eventually(func(g Gomega) {
			node := &corev1.Node{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: workerNode}, node)).To(Succeed())
			g.Expect(nodeIsReady(node)).To(BeFalse(), "the replacement must not wait for the dead node to return")

			c := freshISVC(g, ns.Name, isvcName)
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(engineReplicas)),
				"both gangs must be serving again: the second gang's recreate opens as soon as its worker is gone, without waiting on the unavailability budget its own outage fills")
			g.Expect(engCS.Lifecycle.RolloutHold).To(BeNil(), "nothing may hold the roll once both gangs serve version 2")
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, isvcName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(servingEnginePodsOffRevision(snap, v1Hash)).To(Equal(engineReplicas*podsPerGang),
				"every member of both gangs must be serving on version 2")
			g.Expect(snap.OnRevision(v1beta1.EngineComponent, v1Hash)).To(Equal(0), "no pod may still carry version 1")
			members := liveEnginePodsOfInstance(g, ns.Name, isvcName, 1)
			g.Expect(members).To(HaveLen(podsPerGang), "the second gang must be rebuilt whole")
			runners := map[string]int{}
			for _, pod := range members {
				_, old := original[pod.UID]
				g.Expect(old).To(BeFalse(), "member %s is an original pod; the roll must create new ones", pod.Name)
				g.Expect(pod.Spec.NodeName).NotTo(Equal(workerNode), "member %s must be rebuilt away from the dead node", pod.Name)
				runners[pod.Labels[query.LabelRunner]]++
			}
			g.Expect(runners).To(Equal(map[string]int{workloadtypes.RunnerLeader: 1, workloadtypes.RunnerWorker: podsPerGang - 1}),
				"the rebuilt gang must have one leader and its worker")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		samples := stop()
		Expect(samples).To(BeNumerically(">", 0), "the healthy gang's rotation must have been sampled while the broken gang was replaced")
		Expect(restartsRecordedForInstance(ns.Name, isvcName, brokenIndex, pushSeenAt)).To(BeEmpty(),
			"the gang short of its worker is the roll's to replace; a repair on version 1 is the defect")
	})
})

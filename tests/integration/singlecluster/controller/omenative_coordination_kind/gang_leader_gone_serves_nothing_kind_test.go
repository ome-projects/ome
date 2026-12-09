package omenative_coordination_kind

import (
	"sort"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A gang whose leader is gone serves nothing and goes first on a scale-down.
//
// Three engine gangs, a leader and one worker each, serve one revision.
// Traffic reaches a gang only through its leader: the per-revision Service
// publishes the leader and never a worker. The leader pod of gang 1 is
// deleted by hand while its worker keeps running, Ready, with the readiness
// gate OME writes on a pod it counts as serving (the serving gate). The gang
// then serves nothing, and its row must say so: Restarting, servingPodCount
// 0, podCount 1 for the worker that is left, and no operation open. Gangs 0
// and 2 keep publishing servingPodCount 2. A scale-down from three gangs to
// two then removes gang 1, the gang out of rotation, instead of the highest
// index; gangs 0 and 2 keep their pods and keep serving throughout.
//
// Two settings hold the picture still long enough to read it. Restart
// policy None keeps OME from rebuilding the whole gang the moment a member
// is lost, so the worker stays. The rollout pause, set once every gang
// serves, keeps OME from bringing the leader back during the observation: a
// pause withholds new work but still lets a scale-down release capacity, so
// the scale-down runs under it.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Ready/spec.replicasDown/before
const (
	leaderGoneISVC     = "gang-leader-gone"
	leaderGoneGangs    = 3
	leaderGoneGangSize = 2
	// leaderGoneLostGang is the gang that loses its leader. The other two
	// must not be touched by the loss or by the scale-down.
	leaderGoneLostGang = int32(1)
)

var _ = ginkgo.Describe("behavior — a gang whose leader is gone serves nothing and goes first on a scale-down (KIND)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "gang-leader-gone-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("publishes gang 1 as serving nothing while its worker holds its gate, then removes gang 1 first on a scale-down", func() {
		none := v1beta1.InstanceRestartPolicyNone
		fix := newCoordFixture(ns.Name, WithISVCName(leaderGoneISVC),
			WithoutDecoder(),
			WithEngineReplicas(leaderGoneGangs),
			WithEngineWorkerSize(leaderGoneGangSize-1),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: &none}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		// rowsByIndex reads the engine's rows keyed by Instance index.
		rowsByIndex := func(g Gomega) map[int32]v1beta1.OMENativeInstanceStatus {
			rows := instanceStatuses(g, ns.Name, leaderGoneISVC, v1beta1.EngineComponent)
			out := make(map[int32]v1beta1.OMENativeInstanceStatus, len(rows))
			for _, row := range rows {
				out[row.Index] = row
			}
			return out
		}

		ginkgo.By("waiting for the three gangs to serve")
		original := map[int32]map[types.UID]string{}
		revision := map[int32]string{}
		incarnation := map[int32]int64{}
		var leader, worker corev1.Pod
		Eventually(func(g Gomega) {
			rows := rowsByIndex(g)
			g.Expect(rows).To(HaveLen(leaderGoneGangs))
			for idx := int32(0); idx < leaderGoneGangs; idx++ {
				row, ok := rows[idx]
				g.Expect(ok).To(BeTrue(), "instance %d must have a row", idx)
				g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "instance %d", idx)
				g.Expect(row.Operation).To(BeNil(), "instance %d", idx)
				g.Expect(row.PodCount).To(Equal(int32(leaderGoneGangSize)), "instance %d", idx)
				g.Expect(row.ServingPodCount).To(Equal(int32(leaderGoneGangSize)), "instance %d", idx)
				g.Expect(row.RunningRevision).NotTo(BeEmpty(), "instance %d", idx)
				revision[idx], incarnation[idx] = row.RunningRevision, row.Incarnation
				members := liveEnginePodsOfInstance(g, ns.Name, leaderGoneISVC, idx)
				g.Expect(members).To(HaveLen(leaderGoneGangSize), "gang %d must be whole", idx)
				original[idx] = map[types.UID]string{}
				for _, pod := range members {
					g.Expect(podIsReady(&pod)).To(BeTrue(), "member %s must be Ready", pod.Name)
					g.Expect(podreadiness.IsServing(&pod)).To(BeTrue(), "member %s must be in rotation", pod.Name)
					original[idx][pod.UID] = pod.Name
					if idx != leaderGoneLostGang {
						continue
					}
					switch pod.Labels[query.LabelRunner] {
					case workloadtypes.RunnerLeader:
						leader = pod
					case workloadtypes.RunnerWorker:
						worker = pod
					}
				}
			}
			g.Expect(leader.Name).NotTo(BeEmpty(), "gang %d must have a leader to lose", leaderGoneLostGang)
			g.Expect(worker.Name).NotTo(BeEmpty(), "gang %d must have a worker to keep", leaderGoneLostGang)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("pausing the rollout so nothing brings the leader back during the observation")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, leaderGoneISVC)
			if cur.Annotations == nil {
				cur.Annotations = map[string]string{}
			}
			cur.Annotations[constants.PausedRolloutAnnotation] = "true"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, leaderGoneISVC, v1beta1.EngineComponent)
			g.Expect(ir.Spec.Paused).To(BeTrue(), "the pause must reach the engine before the leader is lost")
			g.Expect(ir.Status.ObservedGeneration).To(Equal(ir.Generation))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// keptGangsServe is the standing invariant from here to the end:
		// gangs 0 and 2 keep the very pods they serve through, in
		// rotation, their rows keep saying so, and no fourth Instance
		// appears.
		keptGangsServe := func(g Gomega) {
			rows := rowsByIndex(g)
			for idx := range rows {
				g.Expect(idx).To(BeNumerically("<", leaderGoneGangs), "no Instance beyond the three may appear")
			}
			for _, idx := range []int32{0, 2} {
				row, ok := rows[idx]
				g.Expect(ok).To(BeTrue(), "gang %d must keep its row", idx)
				g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "gang %d must stay Ready", idx)
				g.Expect(row.Operation).To(BeNil(), "gang %d must have nothing opened on it: %+v", idx, row.Operation)
				g.Expect(row.ServingPodCount).To(Equal(int32(leaderGoneGangSize)), "gang %d must keep both pods in rotation", idx)
				members := liveEnginePodsOfInstance(g, ns.Name, leaderGoneISVC, idx)
				g.Expect(members).To(HaveLen(leaderGoneGangSize), "gang %d must keep both pods", idx)
				for _, pod := range members {
					_, kept := original[idx][pod.UID]
					g.Expect(kept).To(BeTrue(), "gang %d member %s is not an original pod", idx, pod.Name)
					g.Expect(podreadiness.IsServing(&pod)).To(BeTrue(), "gang %d member %s must stay in rotation", idx, pod.Name)
				}
			}
		}
		stop := util.StartSampler(suiteCtx, kindPollInterval, keptGangsServe)
		defer stop()

		ginkgo.By("deleting the leader of gang 1 and keeping its worker")
		grace := int64(0)
		Expect(k8sClient.Delete(suiteCtx, &leader, &client.DeleteOptions{GracePeriodSeconds: &grace})).To(Succeed())

		// lostGangServesNothing is what the loss leaves: the worker alone,
		// Ready and in rotation on its gate, and a row that counts it but
		// publishes the gang as serving nothing, with nothing working on
		// it.
		lostGangServesNothing := func(g Gomega) {
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(&leader), &corev1.Pod{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the leader must be gone; err=%v", err)
			members := liveEnginePodsOfInstance(g, ns.Name, leaderGoneISVC, leaderGoneLostGang)
			g.Expect(members).To(HaveLen(1), "only the worker of gang %d may remain while the rollout is paused", leaderGoneLostGang)
			g.Expect(members[0].UID).To(Equal(worker.UID), "the worker of gang %d must be the original pod", leaderGoneLostGang)
			g.Expect(podIsReady(&members[0])).To(BeTrue(), "the worker must stay Ready")
			g.Expect(podreadiness.IsServing(&members[0])).To(BeTrue(), "the worker must keep its serving gate")
			row, ok := rowsByIndex(g)[leaderGoneLostGang]
			g.Expect(ok).To(BeTrue(), "gang %d must keep its row", leaderGoneLostGang)
			g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceRestarting), "a gang short of its leader is not Ready")
			g.Expect(row.Operation).To(BeNil(), "nothing may work on the gang while the rollout is paused: %+v", row.Operation)
			g.Expect(row.PodCount).To(Equal(int32(1)), "the row counts the worker that is left")
			g.Expect(row.ServingPodCount).To(BeZero(), "a gang nobody can reach serves nothing, whatever its worker reads")
			g.Expect(row.RunningRevision).To(Equal(revision[leaderGoneLostGang]), "the row keeps its revision")
			g.Expect(row.Incarnation).To(Equal(incarnation[leaderGoneLostGang]), "the row keeps its incarnation")
		}

		ginkgo.By("expecting gang 1 published as serving nothing while its worker holds its gate")
		Eventually(lostGangServesNothing).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		ginkgo.By("holding that picture for a steady window")
		Consistently(lostGangServesNothing).WithTimeout(kindSteadyStateWindow).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("scaling the engine from three gangs to two")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, leaderGoneISVC)
			two := leaderGoneGangs - 1
			cur.Spec.Engine.MinReplicas = &two
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting gang 1, the gang out of rotation, to be the one removed")
		Eventually(func(g Gomega) {
			rows := rowsByIndex(g)
			kept := make([]int32, 0, len(rows))
			for idx := range rows {
				kept = append(kept, idx)
			}
			sort.Slice(kept, func(i, j int) bool { return kept[i] < kept[j] })
			g.Expect(kept).To(Equal([]int32{0, 2}), "the gang that serves nothing must leave, not the highest index")
			g.Expect(liveEnginePodsOfInstance(g, ns.Name, leaderGoneISVC, leaderGoneLostGang)).To(BeEmpty(),
				"no pod of gang %d may be left", leaderGoneLostGang)
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(&worker), &corev1.Pod{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the worker of gang %d must be deleted with its gang; err=%v", leaderGoneLostGang, err)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("resuming the rollout: two serving gangs leave nothing to do")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, leaderGoneISVC)
			delete(cur.Annotations, constants.PausedRolloutAnnotation)
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Consistently(func(g Gomega) {
			keptGangsServe(g)
			g.Expect(rowsByIndex(g)).To(HaveLen(leaderGoneGangs-1), "nothing may be rebuilt once the pause lifts")
		}).WithTimeout(kindSteadyStateWindow).WithPolling(kindPollInterval).Should(Succeed())

		samples := stop()
		Expect(samples).To(BeNumerically(">", 0), "the loss and the scale-down must have been sampled")
	})
})

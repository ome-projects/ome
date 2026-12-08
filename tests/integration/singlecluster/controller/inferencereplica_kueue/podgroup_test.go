package inferencereplicakueue

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const (
	queueName = "team-queue"
	// chipsPerPod is what every pod of an Instance requests. A queue funding
	// one pod's worth could admit half an Instance at most.
	chipsPerPod = 4
	// settle is how long a spec watches for an admission that must not come.
	settle = 10 * time.Second
)

// gangReplica is a standalone InferenceReplica of one Instance: a leader and
// one worker, each requesting chipsPerPod chips from queueName. A non-empty
// priority names the Kueue priority class of both pods.
func gangReplica(ns, name, priority string) *v1beta1.InferenceReplica {
	labels := map[string]string{constants.KueueQueueLabelKey: queueName}
	if priority != "" {
		labels[constants.KueueWorkloadPriorityClassLabelKey] = priority
	}
	template := func(image string) corev1.PodTemplateSpec {
		return corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: labels},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:  "server",
				Image: image,
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					acceleratorResource: *resource.NewQuantity(chipsPerPod, resource.DecimalSI),
				}},
			}}},
		}
	}
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: v1beta1.EngineComponent,
			Replicas:  ptr.To(int32(1)),
			Runners: []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template("registry.example.com/serving-leader:1.0")},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template("registry.example.com/serving-worker:1.0")},
			},
		},
	}
}

// applyQueue creates a namespace and a queue in it funding chips chips. With
// preempt set, a pending Workload may preempt a lower-priority one admitted
// in the same queue.
func applyQueue(ns string, chips int64, preempt bool) {
	Expect(k8sClient.Create(suiteCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
	wrapper := utiltesting.MakeClusterQueue(ns + "-cq").
		ResourceGroup(*utiltesting.MakeFlavorQuotas(flavorName).
			Resource(acceleratorResource, resource.NewQuantity(chips, resource.DecimalSI).String()).Obj())
	if preempt {
		wrapper = wrapper.Preemption(kueue.ClusterQueuePreemption{WithinClusterQueue: kueue.PreemptionPolicyLowerPriority})
	}
	cq := wrapper.Obj()
	Expect(k8sClient.Create(suiteCtx, cq)).To(Succeed())
	Expect(k8sClient.Create(suiteCtx, utiltesting.MakeLocalQueue(queueName, ns).ClusterQueue(cq.Name).Obj())).To(Succeed())
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(cq), cq)).To(Succeed())
		g.Expect(isActive(cq)).To(BeTrue(), "ClusterQueue %s must be active", cq.Name)
	}, timeout, interval).Should(Succeed())
}

// setQuota changes the chips the namespace's queue funds.
func setQuota(ns string, chips int64) {
	Eventually(func(g Gomega) {
		cq := &kueue.ClusterQueue{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: ns + "-cq"}, cq)).To(Succeed())
		cq.Spec.ResourceGroups[0].Flavors[0].Resources[0].NominalQuota = *resource.NewQuantity(chips, resource.DecimalSI)
		g.Expect(k8sClient.Update(suiteCtx, cq)).To(Succeed())
	}, timeout, interval).Should(Succeed())
}

// replicaPods lists the pods ir controls that are not being deleted.
func replicaPods(g Gomega, ir *v1beta1.InferenceReplica) []corev1.Pod {
	list := &corev1.PodList{}
	g.Expect(k8sClient.List(suiteCtx, list, client.InNamespace(ir.Namespace))).To(Succeed())
	var out []corev1.Pod
	for _, pod := range list.Items {
		if ref := metav1.GetControllerOf(&pod); ref != nil && ref.Name == ir.Name && pod.DeletionTimestamp == nil {
			out = append(out, pod)
		}
	}
	return out
}

func gated(pod corev1.Pod) bool { return len(pod.Spec.SchedulingGates) > 0 }

// admittedGang waits until both pods of ir's Instance exist and Kueue has
// admitted them, and returns them.
func admittedGang(ir *v1beta1.InferenceReplica) []corev1.Pod {
	var pods []corev1.Pod
	Eventually(func(g Gomega) {
		pods = replicaPods(g, ir)
		g.Expect(pods).To(HaveLen(2))
		for _, pod := range pods {
			g.Expect(gated(pod)).To(BeFalse(), "pod %s must be admitted", pod.Name)
		}
	}, timeout, interval).Should(Succeed())
	return pods
}

// groupWorkload reads the Kueue Workload of the pod group the pods share.
func groupWorkload(g Gomega, ns string, pods []corev1.Pod) *kueue.Workload {
	group := pods[0].Labels[constants.KueuePodGroupNameLabelKey]
	g.Expect(group).NotTo(BeEmpty(), "pod %s carries no Kueue pod group", pods[0].Name)
	for _, pod := range pods {
		g.Expect(pod.Labels).To(HaveKeyWithValue(constants.KueuePodGroupNameLabelKey, group), pod.Name)
	}
	wl := &kueue.Workload{}
	g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns, Name: group}, wl)).To(Succeed())
	return wl
}

var _ = ginkgo.Describe("Kueue pod group per multi-pod Instance", func() {
	ginkgo.It("admits the leader and the worker together or not at all, then releases them", func() {
		ns := "podgroup-gang"
		// Quota for one pod: without the group Kueue would admit the leader alone.
		applyQueue(ns, chipsPerPod, false)
		ir := gangReplica(ns, "gang", "")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		ginkgo.By("one Workload for the Instance, with a role per runner, waiting for quota for both pods")
		Eventually(func(g Gomega) {
			pods := replicaPods(g, ir)
			g.Expect(pods).To(HaveLen(2))
			for _, pod := range pods {
				g.Expect(pod.Annotations).To(HaveKeyWithValue(constants.KueuePodGroupTotalCountAnnotationKey, "2"), pod.Name)
				g.Expect(pod.Annotations).To(HaveKeyWithValue(constants.KueuePodGroupServingAnnotationKey, "true"), pod.Name)
				g.Expect(pod.Annotations).To(HaveKeyWithValue(constants.KueuePodRoleAnnotationKey, pod.Labels[query.LabelRunner]), pod.Name)
			}
			wl := groupWorkload(g, ns, pods)
			roles := map[string]int32{}
			for _, ps := range wl.Spec.PodSets {
				roles[string(ps.Name)] = ps.Count
			}
			g.Expect(roles).To(Equal(map[string]int32{"leader": 1, "worker": 1}))
		}, timeout, interval).Should(Succeed())
		Consistently(func(g Gomega) {
			for _, pod := range replicaPods(g, ir) {
				g.Expect(gated(pod)).To(BeTrue(), "pod %s must stay gated while the queue funds only one pod", pod.Name)
			}
		}, settle, interval).Should(Succeed())

		ginkgo.By("quota for both pods admits both")
		setQuota(ns, 2*chipsPerPod)
		pods := admittedGang(ir)
		group := pods[0].Labels[constants.KueuePodGroupNameLabelKey]

		ginkgo.By("deleting the replica releases its pods and the Workload")
		Expect(k8sClient.Delete(suiteCtx, ir)).To(Succeed())
		Eventually(func(g Gomega) {
			list := &corev1.PodList{}
			g.Expect(k8sClient.List(suiteCtx, list, client.InNamespace(ns))).To(Succeed())
			g.Expect(list.Items).To(BeEmpty(), "Kueue must not hold the deleted Instance's pods")
			err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns, Name: group}, &kueue.Workload{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Instance's Workload must be deleted, got %v", err)
			err = k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the replica's teardown must finish, got %v", err)
		}, timeout, interval).Should(Succeed())
	})

	ginkgo.It("evicts both pods of a lower-priority Instance when a higher-priority Instance needs its quota", func() {
		ns := "podgroup-preempt"
		// Quota for exactly one Instance.
		applyQueue(ns, 2*chipsPerPod, true)
		low := gangReplica(ns, "low", lowPriority)
		Expect(k8sClient.Create(suiteCtx, low)).To(Succeed())
		lowPods := admittedGang(low)
		lowUIDs := map[types.UID]bool{lowPods[0].UID: true, lowPods[1].UID: true}
		var lowWorkload *kueue.Workload
		Eventually(func(g Gomega) { lowWorkload = groupWorkload(g, ns, lowPods) }, timeout, interval).Should(Succeed())

		ginkgo.By("the higher-priority Instance is admitted whole")
		high := gangReplica(ns, "high", highPriority)
		Expect(k8sClient.Create(suiteCtx, high)).To(Succeed())
		highPods := admittedGang(high)

		ginkgo.By("Kueue took both pods of the lower-priority Instance, not one, and its quota with them")
		Eventually(func(g Gomega) {
			for _, pod := range replicaPods(g, low) {
				g.Expect(lowUIDs).NotTo(HaveKey(pod.UID), "pod %s of the preempted Instance is still running", pod.Name)
			}
			// The rebuilt pods may form a new group or rejoin the old one,
			// which Kueue requeued; either way it must hold no quota.
			wl := &kueue.Workload{}
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(lowWorkload), wl)
			if apierrors.IsNotFound(err) {
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(wl.Status.Admission).To(BeNil(),
				"the preempted Instance's Workload still holds quota: deleting=%v conditions=%+v", wl.DeletionTimestamp, wl.Status.Conditions)
		}, timeout, interval).Should(Succeed())

		ginkgo.By("the rebuilt lower-priority Instance waits for quota as a whole")
		Consistently(func(g Gomega) {
			for _, pod := range replicaPods(g, low) {
				g.Expect(gated(pod)).To(BeTrue(), "pod %s of the rebuilt Instance must wait with its siblings", pod.Name)
			}
			for _, pod := range replicaPods(g, high) {
				g.Expect(gated(pod)).To(BeFalse(), "pod %s of the higher-priority Instance must stay admitted", pod.Name)
			}
		}, settle, interval).Should(Succeed())

		ginkgo.By("removing the higher-priority Instance admits the rebuilt one whole")
		Expect(k8sClient.Delete(suiteCtx, high)).To(Succeed())
		Eventually(func(g Gomega) {
			for _, pod := range highPods {
				err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(&pod), &corev1.Pod{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pod %s of the deleted Instance must be gone, got %v", pod.Name, err)
			}
		}, timeout, interval).Should(Succeed())
		admittedGang(low)
	})

	ginkgo.It("admits a pod recreated inside a running Instance at once", func() {
		ns := "podgroup-replace"
		applyQueue(ns, 2*chipsPerPod, false)
		ir := gangReplica(ns, "replace", "")
		// Under restart policy None OME recreates only the lost pod, inside
		// the same build of the Instance.
		ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyNone)}
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		pods := admittedGang(ir)
		var wl *kueue.Workload
		Eventually(func(g Gomega) { wl = groupWorkload(g, ns, pods) }, timeout, interval).Should(Succeed())

		var leader, worker corev1.Pod
		for _, pod := range pods {
			if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
				worker = pod
			} else {
				leader = pod
			}
		}

		ginkgo.By("losing the worker")
		Expect(k8sClient.Delete(suiteCtx, &worker)).To(Succeed())

		ginkgo.By("the recreated worker rejoins the group and Kueue admits it at once")
		Eventually(func(g Gomega) {
			current := replicaPods(g, ir)
			g.Expect(current).To(HaveLen(2))
			for _, pod := range current {
				g.Expect(gated(pod)).To(BeFalse(), "pod %s must be admitted", pod.Name)
				g.Expect(pod.Labels).To(HaveKeyWithValue(constants.KueuePodGroupNameLabelKey, wl.Name), pod.Name)
				switch pod.Name {
				case leader.Name:
					g.Expect(pod.UID).To(Equal(leader.UID), "the leader must keep running")
				case worker.Name:
					g.Expect(pod.UID).NotTo(Equal(worker.UID), "the worker must be a new pod")
				}
			}
			got := &kueue.Workload{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(wl), got)).To(Succeed())
			g.Expect(got.UID).To(Equal(wl.UID), "the Instance must keep its Workload")
			g.Expect(got.Status.Admission).NotTo(BeNil(), "the Instance's Workload must stay admitted")
		}, timeout, interval).Should(Succeed())
	})

	ginkgo.It("gives a rebuilt Instance the quota its first build held", func() {
		ns := "podgroup-rebuild"
		// Quota for exactly one Instance: the rebuilt Instance starts only
		// once the first build's Workload has given the quota back.
		applyQueue(ns, 2*chipsPerPod, false)
		ir := gangReplica(ns, "rebuild", "")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		pods := admittedGang(ir)
		firstUIDs := map[types.UID]bool{pods[0].UID: true, pods[1].UID: true}

		ginkgo.By("losing one pod, so OME rebuilds the whole Instance, and Kueue admits both new pods")
		Expect(k8sClient.Delete(suiteCtx, &pods[0])).To(Succeed())
		Eventually(func(g Gomega) {
			rebuilt := replicaPods(g, ir)
			g.Expect(rebuilt).To(HaveLen(2))
			for _, pod := range rebuilt {
				g.Expect(firstUIDs).NotTo(HaveKey(pod.UID), "pod %s must be a new pod", pod.Name)
				g.Expect(gated(pod)).To(BeFalse(), "pod %s of the rebuilt Instance must be admitted", pod.Name)
			}
		}, timeout, interval).Should(Succeed())
	})
})

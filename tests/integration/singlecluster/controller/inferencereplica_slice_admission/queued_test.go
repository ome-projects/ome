package inferencereplicasliceadmission

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/tpuslice/gke"
)

// awaitPods waits until ns has n pods not being deleted and returns them.
func awaitPods(ns string, n int) []corev1.Pod {
	var live []corev1.Pod
	Eventually(func(g Gomega) {
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(ns))).To(Succeed())
		live = live[:0]
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp == nil {
				live = append(live, pod)
			}
		}
		g.Expect(live).To(HaveLen(n))
	}, timeout, interval).Should(Succeed())
	return live
}

func gated(pod corev1.Pod) bool { return len(pod.Spec.SchedulingGates) > 0 }

var _ = ginkgo.Describe("Queued pods wait for quota, not for a slice", func() {
	ginkgo.It("holds no slice for an Instance Kueue has not reserved quota for", func() {
		ns := "queued-two"
		applyQueue(ns, chips)
		ir := sliceReplica(ns, "llama-engine", 2, 0)
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		ginkgo.By("creating both Instances' pods at once, held by Kueue")
		for _, pod := range awaitPods(ns, 2) {
			Expect(pod.Annotations).To(HaveKeyWithValue(sliceprovision.AnnotationAfterQuota, "true"))
		}

		ginkgo.By("provisioning a slice only for the Instance the queue funds")
		name := awaitSlice(ir)
		Consistently(func(g Gomega) {
			g.Expect(ownedSliceNames(g, ir)).To(ConsistOf(name))
		}, settle, interval).Should(Succeed())

		ginkgo.By("admitting the funded Instance once its slice is ready, and still holding no slice for the other")
		readySlice(name)
		Eventually(func(g Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(ns))).To(Succeed())
			var admitted, waiting int
			for _, pod := range pods.Items {
				if gated(pod) {
					waiting++
					g.Expect(conditionStatus(podWorkload(g, &pod).Status.Conditions, kueue.WorkloadQuotaReserved)).NotTo(Equal(metav1.ConditionTrue))
				} else {
					admitted++
					g.Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(sliceConfig.NodeLabels.Slice, name))
				}
			}
			g.Expect([]int{admitted, waiting}).To(Equal([]int{1, 1}))
		}, timeout, interval).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(ownedSliceNames(g, ir)).To(ConsistOf(name))
		}, settle, interval).Should(Succeed())
	})

	ginkgo.It("provisions at once for an ungated pod in a namespace Kueue ignores", func() {
		// Kueue's pod webhook leaves this namespace alone, so the pod is
		// never gated and no Workload exists for it.
		ns := "kueue-system"
		applyQueue(ns, chips)
		ir := queuedSliceReplica(ns, "llama-engine")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		pod := awaitOnePod(ns)
		Expect(pod.Annotations).To(HaveKeyWithValue(sliceprovision.AnnotationAfterQuota, "true"))
		Expect(gated(pod)).To(BeFalse())
		name := awaitSlice(ir)
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(sliceConfig.NodeLabels.Slice, name))
		readySlice(name)
		Consistently(func(g Gomega) {
			g.Expect(awaitPods(ns, 1)[0].UID).To(Equal(pod.UID), "the pod must not be rebuilt while its slice provisions")
		}, settle, interval).Should(Succeed())
	})

	ginkgo.It("provisions the slice before any pod when the ClusterQueue lists no OME check", func() {
		ns := "queued-unlisted"
		applyQueueListing(ns, chips)
		ir := queuedSliceReplica(ns, "llama-engine")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		name := awaitSlice(ir)
		Consistently(func(g Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(ns))).To(Succeed())
			g.Expect(pods.Items).To(BeEmpty(), "no pod may exist before its slice is ready")
		}, settle, interval).Should(Succeed())
		readySlice(name)
		pod := awaitAdmitted(client.ObjectKeyFromObject(func() *corev1.Pod { p := awaitOnePod(ns); return &p }()))
		Expect(pod.Annotations).NotTo(HaveKey(sliceprovision.AnnotationAfterQuota))
	})

	ginkgo.It("keeps a rebuilt gang's ready slice when Kueue reserves its quota at once", func() {
		ns := "queued-rebuild"
		applyQueue(ns, 4*chips)
		ir := sliceReplica(ns, "llama-engine", 1, 1)
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		ginkgo.By("admitting the gang once its slice is ready")
		first := awaitPods(ns, 2)
		name := awaitSlice(ir)
		readySlice(name)
		slice := gke.NewObject()
		Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, slice)).To(Succeed())
		var worker corev1.Pod
		Eventually(func(g Gomega) {
			for _, pod := range awaitPods(ns, 2) {
				g.Expect(gated(pod)).To(BeFalse(), "pod %s must be admitted", pod.Name)
				if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
					worker = pod
				}
			}
		}, timeout, interval).Should(Succeed())

		ginkgo.By("rebuilding the gang as a new Kueue pod group after it loses a pod, on the same slice")
		Expect(k8sClient.Delete(suiteCtx, &worker)).To(Succeed())
		old := map[string]bool{string(first[0].UID): true, string(first[1].UID): true}
		Eventually(func(g Gomega) {
			for _, pod := range awaitPods(ns, 2) {
				g.Expect(old).NotTo(HaveKey(string(pod.UID)), "the whole gang must be rebuilt")
				g.Expect(pod.Annotations).To(HaveKeyWithValue(sliceprovision.AnnotationAfterQuota, "true"))
				g.Expect(gated(pod)).To(BeFalse(), "pod %s must be admitted", pod.Name)
				g.Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(sliceConfig.NodeLabels.Slice, name))
			}
		}, timeout, interval).Should(Succeed())
		current := gke.NewObject()
		Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, current)).To(Succeed())
		Expect(current.GetUID()).To(Equal(slice.GetUID()), "the ready slice must be reused, not provisioned again")
	})

	ginkgo.It("replaces a lost pod of an admitted gang on its slice", func() {
		ns := "queued-gang"
		applyQueue(ns, 2*chips)
		ir := sliceReplica(ns, "llama-engine", 1, 1)
		// Under restart policy None OME recreates only the lost pod, inside
		// the same build of the Instance, so the pod rejoins the gang's
		// admitted Kueue pod group.
		ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyNone)}
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		ginkgo.By("admitting the gang once its slice is ready")
		awaitPods(ns, 2)
		name := awaitSlice(ir)
		readySlice(name)
		var worker corev1.Pod
		Eventually(func(g Gomega) {
			for _, pod := range awaitPods(ns, 2) {
				g.Expect(gated(pod)).To(BeFalse(), "pod %s must be admitted", pod.Name)
				if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
					worker = pod
				}
			}
			g.Expect(worker.Name).NotTo(BeEmpty())
		}, timeout, interval).Should(Succeed())

		ginkgo.By("replacing the lost worker on the gang's slice, admitted at once")
		Expect(k8sClient.Delete(suiteCtx, &worker)).To(Succeed())
		Eventually(func(g Gomega) {
			var replacement *corev1.Pod
			for _, pod := range awaitPods(ns, 2) {
				if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) && pod.UID != worker.UID {
					replacement = &pod
				}
			}
			g.Expect(replacement).NotTo(BeNil(), "the worker must be replaced")
			g.Expect(replacement.Annotations).NotTo(HaveKey(sliceprovision.AnnotationAfterQuota))
			g.Expect(replacement.Spec.NodeSelector).To(HaveKeyWithValue(sliceConfig.NodeLabels.Slice, name))
			g.Expect(gated(*replacement)).To(BeFalse(), "Kueue admits a replacement into an admitted group at once")
		}, timeout, interval).Should(Succeed())
		Expect(ownedSliceNames(Default, ir)).To(ConsistOf(name))
	})
})

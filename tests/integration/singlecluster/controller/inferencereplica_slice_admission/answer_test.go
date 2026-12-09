package inferencereplicasliceadmission

import (
	"fmt"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/tpuslice/gke"
)

const (
	queueName = "team-queue"
	// chips is what every pod requests: one host of a 2x2x1 slice.
	chips = 4
	// checkFieldOwner is the server-side apply identity OME writes check
	// states with.
	checkFieldOwner = "ome-tpu-slice-admission"
	// settle is how long a spec watches for an answer that must not come.
	settle = 10 * time.Second
)

// setQuota changes the chips the namespace's queue funds.
func setQuota(ns string, quota int64) {
	Eventually(func(g Gomega) {
		cq := &kueue.ClusterQueue{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: ns + "-cq"}, cq)).To(Succeed())
		cq.Spec.ResourceGroups[0].Flavors[0].Resources[0].NominalQuota = *resource.NewQuantity(quota, resource.DecimalSI)
		g.Expect(k8sClient.Update(suiteCtx, cq)).To(Succeed())
	}, timeout, interval).Should(Succeed())
}

// queuedSliceReplica is a standalone InferenceReplica of one single-pod
// Instance, opted in to TPU slices, whose pod asks the queue for chips.
func queuedSliceReplica(ns, name string) *v1beta1.InferenceReplica {
	return sliceReplica(ns, name, 1, 0)
}

// sliceReplica is a standalone InferenceReplica of replicas Instances, opted
// in to TPU slices, whose pods ask the queue for chips each: one default pod
// per Instance, or a leader and workers workers when workers > 0, sharing
// one slice of a host per pod.
func sliceReplica(ns, name string, replicas, workers int32) *v1beta1.InferenceReplica {
	topology := "2x2x1"
	if workers > 0 {
		topology = fmt.Sprintf("2x2x%d", workers+1)
	}
	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{constants.KueueQueueLabelKey: queueName},
			Annotations: map[string]string{constants.TPUSliceProvisioningAnnotationKey: "true"},
		},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				sliceConfig.NodeLabels.Accelerator: accelerator,
				sliceConfig.NodeLabels.Topology:    topology,
			},
			Containers: []corev1.Container{chipContainer()},
		},
	}
	runners := []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1, Template: template}}
	if workers > 0 {
		runners = []v1beta1.Runner{
			{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
			{Name: v1beta1.RunnerNameWorker, Size: workers, Template: *template.DeepCopy()},
		}
	}
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: v1beta1.EngineComponent,
			Replicas:  ptr.To(replicas),
			Runners:   runners,
		},
	}
}

func chipContainer() corev1.Container {
	return corev1.Container{
		Name:  "server",
		Image: "registry.example.com/serving:1.0",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceName(sliceConfig.ChipResource): *resource.NewQuantity(chips, resource.DecimalSI),
		}},
	}
}

// ownedSliceNames lists the names of the slices provisioned for ir.
func ownedSliceNames(g Gomega, ir *v1beta1.InferenceReplica) []string {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gke.GroupVersion.WithKind(gke.Kind + "List"))
	g.Expect(k8sClient.List(suiteCtx, list, client.MatchingLabels{sliceprovision.LabelOwnerUID: string(ir.UID)})).To(Succeed())
	names := make([]string, 0, len(list.Items))
	for i := range list.Items {
		names = append(names, list.Items[i].GetName())
	}
	return names
}

// awaitSlice waits until one slice is provisioned for ir and returns its
// name.
func awaitSlice(ir *v1beta1.InferenceReplica) string {
	var name string
	Eventually(func(g Gomega) {
		names := ownedSliceNames(g, ir)
		g.Expect(names).To(HaveLen(1))
		name = names[0]
	}, timeout, interval).Should(Succeed())
	return name
}

// awaitOnePod waits until ns has exactly one pod and returns it.
func awaitOnePod(ns string) corev1.Pod {
	var pod corev1.Pod
	Eventually(func(g Gomega) {
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(ns))).To(Succeed())
		g.Expect(pods.Items).To(HaveLen(1))
		pod = pods.Items[0]
	}, timeout, interval).Should(Succeed())
	return pod
}

// readySlice acts as the provider: it labels the slice's hosts, one per
// layer of its 2x2xN topology, and then reports the slice ready.
func readySlice(name string) {
	slice := gke.NewObject()
	Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, slice)).To(Succeed())
	topology, _, err := unstructured.NestedString(slice.Object, "spec", "topology")
	Expect(err).NotTo(HaveOccurred())
	var layers int
	_, err = fmt.Sscanf(topology, "2x2x%d", &layers)
	Expect(err).NotTo(HaveOccurred(), "slice %s has topology %q", name, topology)
	for i := range layers {
		host := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-host-%d", name, i), Labels: map[string]string{
			sliceConfig.NodeLabels.Accelerator: accelerator,
			sliceConfig.NodeLabels.Topology:    topology,
			sliceConfig.NodeLabels.Slice:       name,
		}}}
		Expect(k8sClient.Create(suiteCtx, host)).To(Succeed())
		host.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		Expect(k8sClient.Status().Update(suiteCtx, host)).To(Succeed())
	}
	Eventually(func(g Gomega) {
		slice := gke.NewObject()
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, slice)).To(Succeed())
		slice.Object["status"] = map[string]interface{}{"conditions": []interface{}{map[string]interface{}{
			"type": "Ready", "status": "True", "reason": stateActive, "message": "",
			"lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339),
		}}}
		g.Expect(k8sClient.Status().Update(suiteCtx, slice)).To(Succeed())
	}, timeout, interval).Should(Succeed())
}

// awaitAdmitted waits until the pod exists with no scheduling gate and
// returns it.
func awaitAdmitted(key client.ObjectKey) *corev1.Pod {
	pod := &corev1.Pod{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(suiteCtx, key, pod)).To(Succeed())
		g.Expect(pod.Spec.SchedulingGates).To(BeEmpty(), "pod %s must be admitted", key.Name)
	}, timeout, interval).Should(Succeed())
	return pod
}

// podWorkload finds the Workload pod owns.
func podWorkload(g Gomega, pod *corev1.Pod) *kueue.Workload {
	list := &kueue.WorkloadList{}
	g.Expect(k8sClient.List(suiteCtx, list, client.InNamespace(pod.Namespace))).To(Succeed())
	for i := range list.Items {
		for _, ref := range list.Items[i].OwnerReferences {
			if ref.UID == pod.UID {
				return &list.Items[i]
			}
		}
	}
	g.Expect(false).To(BeTrue(), "no Workload is owned by pod %s", pod.Name)
	return nil
}

func checkStateOf(wl *kueue.Workload) kueue.AdmissionCheckState {
	for _, s := range wl.Status.AdmissionChecks {
		if s.Name == checkName {
			return s
		}
	}
	return kueue.AdmissionCheckState{}
}

// ownsCheckEntry reports whether OME's field owner holds wl's state for
// OME's check as its own map entry: the API server merges the check states
// entry by entry, so OME's writes leave every other check's state alone.
func ownsCheckEntry(wl *kueue.Workload) bool {
	entry := fmt.Sprintf(`"k:{\"name\":\"%s\"}"`, checkName)
	for _, mf := range wl.ManagedFields {
		if mf.Manager == checkFieldOwner && mf.Subresource == "status" && mf.FieldsV1 != nil &&
			strings.Contains(string(mf.FieldsV1.Raw), entry) {
			return true
		}
	}
	return false
}

var _ = ginkgo.Describe("TPU slice admission check", func() {
	ginkgo.It("marks a ClusterQueue that lists OME's check Active", func() {
		cq := applyQueue("slice-check-active", chips)
		Expect(conditionStatus(cq.Status.Conditions, kueue.ClusterQueueActive)).To(Equal(metav1.ConditionTrue))
	})

	ginkgo.It("creates a queued pod first and provisions its slice once Kueue reserves quota", func() {
		ns := "slice-check-pod"
		applyQueue(ns, 2*chips)
		ir := queuedSliceReplica(ns, "llama-engine")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		ginkgo.By("creating the pod before its slice, held by Kueue")
		pod := awaitOnePod(ns)
		Expect(pod.Annotations).To(HaveKeyWithValue(sliceprovision.AnnotationAfterQuota, "true"))
		Expect(pod.Spec.SchedulingGates).NotTo(BeEmpty())

		ginkgo.By("provisioning the slice the pod is confined to once Kueue reserves quota")
		name := awaitSlice(ir)
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(sliceConfig.NodeLabels.Slice, name))

		ginkgo.By("answering Ready once the slice is ready, so Kueue admits the pod")
		readySlice(name)
		awaitAdmitted(client.ObjectKeyFromObject(&pod))
		Eventually(func(g Gomega) {
			wl := podWorkload(g, &pod)
			state := checkStateOf(wl)
			g.Expect(state.State).To(Equal(kueue.CheckStateReady))
			g.Expect(state.Message).To(ContainSubstring(name))
			g.Expect(ownsCheckEntry(wl)).To(BeTrue(), "OME must own only its own check's entry")
		}, timeout, interval).Should(Succeed())
	})

	ginkgo.It("holds no slice while the queue has no quota, and answers once it does", func() {
		ns := "slice-check-quota"
		applyQueue(ns, 0)
		ir := queuedSliceReplica(ns, "llama-engine")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		pod := awaitOnePod(ns)

		ginkgo.By("leaving the check Pending, with no slice, while the Workload waits for quota")
		// Kueue adds the check's entry to a new Workload's status a moment
		// after it creates the Workload.
		Eventually(func(g Gomega) {
			g.Expect(checkStateOf(podWorkload(g, &pod)).State).To(Equal(kueue.CheckStatePending))
		}, timeout, interval).Should(Succeed())
		Consistently(func(g Gomega) {
			wl := podWorkload(g, &pod)
			g.Expect(checkStateOf(wl).State).To(Equal(kueue.CheckStatePending))
			g.Expect(conditionStatus(wl.Status.Conditions, kueue.WorkloadQuotaReserved)).NotTo(Equal(metav1.ConditionTrue))
			g.Expect(ownedSliceNames(g, ir)).To(BeEmpty())
		}, settle, interval).Should(Succeed())

		ginkgo.By("provisioning the slice and answering Ready once the queue funds the pod")
		setQuota(ns, chips)
		readySlice(awaitSlice(ir))
		awaitAdmitted(client.ObjectKeyFromObject(&pod))
		Eventually(func(g Gomega) {
			g.Expect(checkStateOf(podWorkload(g, &pod)).State).To(Equal(kueue.CheckStateReady))
		}, timeout, interval).Should(Succeed())
	})

	ginkgo.It("admits a pod that needs no OME slice on the same kind of queue", func() {
		ns := "slice-check-plain"
		applyQueue(ns, chips)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "batch", Namespace: ns, Labels: map[string]string{constants.KueueQueueLabelKey: queueName}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{chipContainer()}},
		}
		Expect(k8sClient.Create(suiteCtx, pod)).To(Succeed())

		awaitAdmitted(client.ObjectKeyFromObject(pod))
		Eventually(func(g Gomega) {
			g.Expect(checkStateOf(podWorkload(g, pod)).State).To(Equal(kueue.CheckStateReady))
		}, timeout, interval).Should(Succeed())
	})
})

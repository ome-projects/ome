package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The operator's reset mailbox. The ome.io/reset-instances annotation on an
// InferenceReplica names Failed Instances the operator wants torn down and
// rebuilt: "all", or a list of indices. Every request is answered on the
// InferenceService and then consumed: InstancesResetRejected for a value
// the engine cannot read, InstancesResetSkipped for an Instance it cannot
// reset (one that does not exist, is not Failed, or has nothing left to
// tear down), and InstancesReset once a Failed Instance's pods are deleted
// and its parked attempt is cleared, so the lifecycle passes rebuild it.
//
// The Failed Instance is built the way the parked-repair spec builds one:
// the engine pod takes an env value from a ConfigMap key; with the key
// gone, the rebuild after a pod loss cannot create its container and the
// stuck-pod grace parks the repair at Failed with the wedged pod in place.
var _ = ginkgo.Describe("OMENative reset-instances mailbox (KIND)", ginkgo.Ordered, func() {
	const (
		name   = "reset-mailbox"
		cmName = "reset-mailbox-env"
	)
	var (
		ns *corev1.Namespace
		cm *corev1.ConfigMap
	)

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "reset-mailbox-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureLifecycleConfig(failedRepairHealLifecycleJSON)

		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: ns.Name},
			Data:       map[string]string{"mode": "serve"},
		}
		Expect(k8sClient.Create(suiteCtx, cm)).To(Succeed())

		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		policy := v1beta1.InstanceRestartPolicyRecreateInstance
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: &policy}
		engine := &fix.ISVC.Spec.Engine.PodSpec.Containers[0]
		engine.Env = append(engine.Env, corev1.EnvVar{
			Name: "ENGINE_MODE",
			ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: cmName},
				Key:                  "mode",
			}},
		})
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	// setKey writes the ConfigMap data the engine pod reads its env from.
	setKey := func(data map[string]string) {
		Eventually(func(g Gomega) {
			fresh := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(cm), fresh)).To(Succeed())
			fresh.Data = data
			g.Expect(k8sClient.Update(suiteCtx, fresh)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	// request writes the mailbox on the engine InferenceReplica and waits
	// until the engine has consumed it.
	request := func(value string) {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			if ir.Annotations == nil {
				ir.Annotations = map[string]string{}
			}
			ir.Annotations[constants.ResetInstancesAnnotationKey] = value
			g.Expect(k8sClient.Update(suiteCtx, ir)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Annotations).NotTo(HaveKey(constants.ResetInstancesAnnotationKey),
				"the mailbox is consumed once it is answered")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	ginkgo.It("converges Ready", func() {
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("refuses a value it cannot read, says so once, and resets nothing", func() {
		before := listOMENativePods(Default, ns.Name, name)
		Expect(before).To(HaveLen(1))
		since := eventsSince()
		request("garbage")
		Eventually(func(g Gomega) {
			rejected := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstancesResetRejected), since)
			g.Expect(rejected).To(HaveLen(1), "one Warning names the value the engine could not read")
			g.Expect(rejected[0]).To(ContainSubstring("garbage"))
			g.Expect(rejected[0]).To(ContainSubstring("nothing reset"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		pods := listOMENativePods(Default, ns.Name, name)
		Expect(pods).To(HaveLen(1))
		Expect(pods[0].UID).To(Equal(before[0].UID), "a refused request touches no pod")
	})

	ginkgo.It("skips an Instance that does not exist and names it", func() {
		since := eventsSince()
		request("7")
		Eventually(func(g Gomega) {
			skipped := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstancesResetSkipped), since)
			g.Expect(skipped).To(HaveLen(1), "one event names the Instance the request could not reset")
			g.Expect(skipped[0]).To(ContainSubstring("7 (no such instance)"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		insts := instanceStatuses(Default, ns.Name, name, v1beta1.EngineComponent)
		Expect(insts).To(HaveLen(1))
		Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the Ready Instance is left alone")
	})

	ginkgo.It("resets a Failed Instance whose repair is parked: its pod goes, the parked attempt clears, and the rebuild lands once the cause is gone", func() {
		// The cause: the key the container needs is gone; the running pod
		// keeps its value and only a rebuild feels it.
		setKey(map[string]string{})
		for _, pod := range listOMENativePods(Default, ns.Name, name) {
			pod := pod
			Expect(client.IgnoreNotFound(k8sClient.Delete(suiteCtx, &pod))).To(Succeed())
		}
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceFailed),
				"the rebuild parks at Failed once its pod is wedged past the stuck-pod grace")
			g.Expect(insts[0].Operation).NotTo(BeNil())
			g.Expect(insts[0].Operation.Type).To(Equal(v1beta1.InstanceOperationRestart))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		parkedPods := listOMENativePods(Default, ns.Name, name)
		Expect(parkedPods).To(HaveLen(1))
		parkedUID := parkedPods[0].UID

		since := eventsSince()
		request(constants.ResetInstancesAll)
		Eventually(func(g Gomega) {
			reset := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstancesReset), since)
			g.Expect(reset).To(HaveLen(1), "one event says which Instances were reset")
			g.Expect(reset[0]).To(ContainSubstring("instance(s) 0"))
			for _, pod := range listOMENativePods(g, ns.Name, name) {
				g.Expect(pod.UID).NotTo(Equal(parkedUID), "the wedged pod is deleted by the reset")
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Expect(eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstancesResetSkipped), since)).To(BeEmpty(),
			"a request every named Instance answers skips nothing")

		// The cause disappears; the rebuilt Instance returns to Ready on a
		// pod that is not the one the reset removed.
		setKey(map[string]string{"mode": "serve"})
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].Operation).To(BeNil())
			pods := listOMENativePods(g, ns.Name, name)
			g.Expect(pods).To(HaveLen(1))
			g.Expect(pods[0].UID).NotTo(Equal(parkedUID))
			g.Expect(podIsReady(&pods[0])).To(BeTrue())
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

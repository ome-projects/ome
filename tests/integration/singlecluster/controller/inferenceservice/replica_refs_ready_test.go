package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The readiness of a service over replicas the user created
// (spec.replicaRefs) follows the replicas: the counters each one publishes,
// and whether the named replica exists at all. No InferenceReplica controller
// runs in this suite, so the specs write the replicas' status themselves, as
// the replica controller would.
var _ = ginkgo.Describe("InferenceService readiness over referenced replicas", ginkgo.Ordered, func() {
	const engine, decoder, name = "pool-a", "pool-d", "follow"
	var ns *corev1.Namespace
	var engineSpec v1beta1.InferenceReplicaSpec

	replica := func(replicaName string, c v1beta1.ComponentType) *v1beta1.InferenceReplica {
		return &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: replicaName, Namespace: ns.Name},
			Spec: v1beta1.InferenceReplicaSpec{
				Component: c,
				Runners: []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "server", Image: "example.com/serving:1.0", Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}}},
				}}}},
			},
		}
	}
	// publish writes one replica's counters as its controller would: n
	// Instances, of which ready are Ready and serving.
	publish := func(replicaName string, n, ready int32) {
		Eventually(func(g Gomega) {
			fresh := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: replicaName}, fresh)).To(Succeed())
			fresh.Status = v1beta1.InferenceReplicaStatus{ObservedGeneration: fresh.Generation, Replicas: n, ReadyReplicas: ready, ServingReplicas: ready, AvailableReplicas: ready}
			g.Expect(k8sClient.Status().Update(suiteCtx, fresh)).To(Succeed())
		}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}
	// expectRole waits for the role's ready condition to carry the status and
	// reason, and for the service's own Ready to read ready. When a caller asks
	// for a scale target, the same status must name the replica.
	expectRole := func(c v1beta1.ComponentType, status corev1.ConditionStatus, reason string, ready bool, targetName string) *v1beta1.InferenceService {
		roleReady, ok := v1beta1.ReadyConditionOf(c)
		Expect(ok).To(BeTrue())
		var isvc *v1beta1.InferenceService
		Eventually(func(g Gomega) {
			isvc = &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name}, isvc)).To(Succeed())
			cond := isvc.Status.GetCondition(roleReady)
			g.Expect(cond).NotTo(BeNil(), "%s is not on the status", roleReady)
			g.Expect(cond.Status).To(Equal(status), "%s: %+v", roleReady, cond)
			g.Expect(cond.Reason).To(Equal(reason), "%s: %+v", roleReady, cond)
			g.Expect(isvc.Status.IsConditionReady(knapis.ConditionReady)).To(Equal(ready), "Ready: %+v", isvc.Status.GetCondition(knapis.ConditionReady))
			if targetName != "" {
				target := isvc.Status.Components[c].ScaleTargetRef
				g.Expect(target).NotTo(BeNil(), "%s has no scale target yet", c)
				g.Expect(target.Name).To(Equal(targetName), "%s", c)
			}
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		return isvc
	}
	// expectEngineUntouched asserts the service wrote nothing on the engine
	// replica: its spec is the user's and nothing owns it.
	expectEngineUntouched := func() {
		fresh := &v1beta1.InferenceReplica{}
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: engine}, fresh)).To(Succeed())
		Expect(equality.Semantic.DeepEqual(fresh.Spec, engineSpec)).To(BeTrue(), "spec of %s changed", engine)
		Expect(fresh.OwnerReferences).To(BeEmpty())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-refs-ready-")
		Expect(err).NotTo(HaveOccurred())
		engineReplica := replica(engine, v1beta1.EngineComponent)
		Expect(k8sClient.Create(suiteCtx, engineReplica)).To(Succeed())
		// The spec as stored, with the schema's defaults applied.
		engineSpec = *engineReplica.Spec.DeepCopy()
		Expect(k8sClient.Create(suiteCtx, replica(decoder, v1beta1.DecoderComponent))).To(Succeed())
		isvc := v1beta1testing.MakeInferenceService(name, ns.Name).Obj()
		isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{engine}, Decoder: []string{decoder}}
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
	})
	ginkgo.AfterAll(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("is Ready once both replicas publish serving Instances", func() {
		publish(engine, 2, 2)
		publish(decoder, 1, 1)
		isvc := expectRole(v1beta1.DecoderComponent, corev1.ConditionTrue, "Ready", true, decoder)
		Expect(isvc.Status.IsConditionReady(v1beta1.EngineReady)).To(BeTrue())
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			svc := &corev1.Service{}
			Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name + "-" + string(c)}, svc)).To(Succeed())
			Expect(svc.Spec.Selector[constants.OMEComponentLabel]).To(Equal(string(c)))
		}
	})

	ginkgo.It("loses Ready while the decoder's Instances stop serving and regains it when they serve again", func() {
		publish(decoder, 1, 0)
		expectRole(v1beta1.DecoderComponent, corev1.ConditionFalse, "InsufficientAvailable", false, "")
		publish(decoder, 1, 1)
		expectRole(v1beta1.DecoderComponent, corev1.ConditionTrue, "Ready", true, "")
	})

	ginkgo.It("reports a decoder replica that is gone and follows it back once it exists again", func() {
		gone := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: decoder, Namespace: ns.Name}}
		Expect(k8sClient.Delete(suiteCtx, gone)).To(Succeed())
		isvc := expectRole(v1beta1.DecoderComponent, corev1.ConditionFalse, "ReplicaRefMissing", false, "")
		Expect(isvc.Status.GetCondition(v1beta1.DecoderReady).Message).To(ContainSubstring("InferenceReplica pool-d named by spec.replicaRefs.decoder does not exist"))
		Expect(isvc.Status.Components[v1beta1.DecoderComponent].ScaleTargetRef).To(BeNil())
		Expect(isvc.Status.IsConditionReady(v1beta1.EngineReady)).To(BeTrue(), "the engine role is unaffected")

		// The report is also an event on the service, and the decoder's stable
		// Service stays in place for the replica's return.
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(events.Items).To(ContainElement(SatisfyAll(
				HaveField("InvolvedObject.Name", name),
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Reason", "ReplicaRefMissing"),
			)))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name + "-decoder"}, &corev1.Service{})).To(Succeed())

		Expect(k8sClient.Create(suiteCtx, replica(decoder, v1beta1.DecoderComponent))).To(Succeed())
		publish(decoder, 1, 1)
		expectRole(v1beta1.DecoderComponent, corev1.ConditionTrue, "Ready", true, decoder)
		expectEngineUntouched()
	})

	ginkgo.It("leaves both replicas standing when the service is deleted", func() {
		isvc := &v1beta1.InferenceService{}
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name}, isvc)).To(Succeed())
		Expect(k8sClient.Delete(suiteCtx, isvc)).To(Succeed())
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name}, &v1beta1.InferenceService{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		expectEngineUntouched()
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: decoder}, &v1beta1.InferenceReplica{})).To(Succeed())
	})
})

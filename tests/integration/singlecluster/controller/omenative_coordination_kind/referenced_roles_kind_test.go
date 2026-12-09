package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// standaloneRoleReplica is a user-created InferenceReplica of one role with
// the fixture engine container as its single-pod runner.
func standaloneRoleReplica(namespace, name string, c v1beta1.ComponentType, image string, replicas int32) *v1beta1.InferenceReplica {
	ir := standaloneReplica(namespace, name, image, replicas)
	ir.Spec.Component = c
	return ir
}

// A service over three replicas the user created (spec.replicaRefs): a
// router, an engine and a decoder. The service keeps one stable Service per
// role in front of that replica's pods and routes to the router; its
// readiness follows the replicas, and it writes nothing on them. The seeded
// ingress config disables ingress creation, so the route is the external
// Service named after the service, and the top-level Ready condition follows
// the three role conditions.
var _ = ginkgo.Describe("InferenceService over referenced router, engine and decoder replicas", ginkgo.Ordered, func() {
	const serviceName = "svc"
	type role struct {
		name     string
		c        v1beta1.ComponentType
		replicas int32
	}
	roles := []role{
		{"router-a", v1beta1.RouterComponent, 1},
		{"pool-a", v1beta1.EngineComponent, 2},
		{"pool-d", v1beta1.DecoderComponent, 1},
	}
	var (
		ns *corev1.Namespace
		// wantSpec is each replica's spec as the user wrote it.
		wantSpec = map[string]v1beta1.InferenceReplicaSpec{}
	)

	stableService := func(c v1beta1.ComponentType) string { return serviceName + "-" + string(c) }

	// expectReplicaPods asserts a replica runs n Ready pods of its own.
	expectReplicaPods := func(g Gomega, r role) {
		pods := listOMENativePods(g, ns.Name, r.name)
		g.Expect(pods).To(HaveLen(int(r.replicas)), "pods of %s", r.name)
		for i := range pods {
			pod := &pods[i]
			g.Expect(pod.DeletionTimestamp).To(BeNil(), "pod %s is terminating", pod.Name)
			g.Expect(podIsReady(pod)).To(BeTrue(), "pod %s should be Ready", pod.Name)
			g.Expect(pod.Labels[constants.OMEComponentLabel]).To(Equal(string(r.c)), "pod %s", pod.Name)
		}
	}
	// expectReplicaUntouched asserts the service wrote nothing on a replica:
	// its spec is the user's, and nothing owns or annotates it.
	expectReplicaUntouched := func(g Gomega, r role) *v1beta1.InferenceReplica {
		fresh := &v1beta1.InferenceReplica{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: r.name}, fresh)).To(Succeed())
		g.Expect(equality.Semantic.DeepEqual(fresh.Spec, wantSpec[r.name])).To(BeTrue(), "spec of %s changed", r.name)
		g.Expect(fresh.OwnerReferences).To(BeEmpty(), "a standalone replica has no owner")
		g.Expect(fresh.Annotations).To(BeEmpty(), "a standalone replica carries only the user's annotations")
		return fresh
	}
	// expectFronted asserts the role's stable Service selects the replica's
	// pods and has one ready endpoint per pod.
	expectFronted := func(g Gomega, isvc *v1beta1.InferenceService, r role) {
		svc := &corev1.Service{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: stableService(r.c)}, svc)).To(Succeed())
		owner := metav1.GetControllerOf(svc)
		g.Expect(owner).NotTo(BeNil(), "Service %s has no controller", svc.Name)
		g.Expect(owner.UID).To(Equal(isvc.UID), "Service %s must be controlled by the service", svc.Name)
		g.Expect(svc.Spec.Selector).To(Equal(map[string]string{
			constants.InferenceServicePodLabelKey: r.name,
			constants.OMEComponentLabel:           string(r.c),
			query.LabelManagedBy:                  query.ManagedByOMENative,
		}))
		g.Expect(svc.Spec.Ports).To(HaveLen(1))
		g.Expect(svc.Spec.Ports[0].Port).To(Equal(fakeServingPorts()[0].ContainerPort))
		g.Expect(readyEndpointCount(g, ns.Name, svc.Name)).To(Equal(int(r.replicas)), "endpoints of %s", svc.Name)
	}
	// expectRoleStatus asserts the service mirrors the replica's counters on
	// the role and the role's condition is True.
	expectRoleStatus := func(g Gomega, isvc *v1beta1.InferenceService, r role) {
		cs := isvc.Status.Components[r.c]
		g.Expect(cs.Lifecycle).NotTo(BeNil(), string(r.c))
		g.Expect(cs.Lifecycle.ReadyReplicas).To(Equal(r.replicas), string(r.c))
		g.Expect(cs.ScaleTargetRef).NotTo(BeNil(), string(r.c))
		g.Expect(cs.ScaleTargetRef.Name).To(Equal(r.name), string(r.c))
		roleReady, _ := v1beta1.ReadyConditionOf(r.c)
		g.Expect(isvc.Status.IsConditionReady(roleReady)).To(BeTrue(), "%s: %+v", roleReady, isvc.Status.GetCondition(roleReady))
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "referenced-roles-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
	})

	ginkgo.It("runs the three replicas to Ready with no service in front of them", func() {
		for _, r := range roles {
			ir := standaloneRoleReplica(ns.Name, r.name, r.c, "fake-serving:v1", r.replicas)
			Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
			wantSpec[r.name] = *ir.Spec.DeepCopy()
		}
		Eventually(func(g Gomega) {
			for _, r := range roles {
				expectReplicaPods(g, r)
				fresh := expectReplicaUntouched(g, r)
				g.Expect(fresh.Status.ReadyReplicas).To(Equal(r.replicas), r.name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("fronts each role with its stable Service, routes to the router and reads Ready", func() {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: ns.Name},
			Spec: v1beta1.InferenceServiceSpec{
				DeploymentMode: ptr.To(constants.OMENative),
				ReplicaRefs:    &v1beta1.ReplicaRefs{Router: []string{"router-a"}, Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}},
			},
		}
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())

		ginkgo.By("keeping one stable Service per role selecting that replica's pods")
		Eventually(func(g Gomega) {
			for _, r := range roles {
				expectFronted(g, isvc, r)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("routing to the router through the external Service named after the service")
		Eventually(func(g Gomega) {
			external := &corev1.Service{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: serviceName}, external)).To(Succeed())
			g.Expect(external.Spec.Selector[constants.InferenceServicePodLabelKey]).To(Equal("router-a"))
			g.Expect(external.Spec.Selector[constants.OMEComponentLabel]).To(Equal(string(v1beta1.RouterComponent)))
			g.Expect(external.Spec.Ports[0].Port).To(Equal(fakeServingPorts()[0].ContainerPort))
			g.Expect(readyEndpointCount(g, ns.Name, serviceName)).To(Equal(1))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("mirroring the three replicas' counters and reading Ready")
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, serviceName)
			for _, r := range roles {
				expectRoleStatus(g, c, r)
			}
			g.Expect(c.Status.IsConditionReady(knapis.ConditionReady)).To(BeTrue(), "Ready: %+v", c.Status.GetCondition(knapis.ConditionReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The service projects no replica of its own; the ones it fronts are
		// as the user wrote them.
		for _, r := range roles {
			projected := client.ObjectKey{Namespace: ns.Name, Name: irprojector.InferenceReplicaName(serviceName, r.c)}
			err := k8sClient.Get(suiteCtx, projected, &v1beta1.InferenceReplica{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the service must project no InferenceReplica %s; got err=%v", projected.Name, err)
			expectReplicaUntouched(Default, r)
		}
	})

	ginkgo.It("loses Ready while the decoder replica is gone and regains it when the replica is back", func() {
		decoderRole := roles[2]
		Expect(k8sClient.Delete(suiteCtx, &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: decoderRole.name, Namespace: ns.Name}})).To(Succeed())

		ginkgo.By("reporting the missing replica on the decoder role and on Ready")
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, serviceName)
			cond := c.Status.GetCondition(v1beta1.DecoderReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(corev1.ConditionFalse), "DecoderReady: %+v", cond)
			g.Expect(cond.Reason).To(Equal("ReplicaRefMissing"), "DecoderReady: %+v", cond)
			g.Expect(c.Status.IsConditionReady(knapis.ConditionReady)).To(BeFalse(), "Ready: %+v", c.Status.GetCondition(knapis.ConditionReady))
			g.Expect(c.Status.IsConditionReady(v1beta1.EngineReady)).To(BeTrue(), "the engine role is unaffected")
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(events.Items).To(ContainElement(SatisfyAll(
				HaveField("InvolvedObject.Name", serviceName),
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Reason", "ReplicaRefMissing"),
			)))
			// The decoder's stable Service stays, owned by the service, with
			// no pod behind it.
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: stableService(v1beta1.DecoderComponent)}, &corev1.Service{})).To(Succeed())
			g.Expect(readyEndpointCount(g, ns.Name, stableService(v1beta1.DecoderComponent))).To(Equal(0))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("following the replica back once the user recreates it")
		ir := standaloneRoleReplica(ns.Name, decoderRole.name, decoderRole.c, "fake-serving:v1", decoderRole.replicas)
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, serviceName)
			expectFronted(g, c, decoderRole)
			expectRoleStatus(g, c, decoderRole)
			g.Expect(c.Status.IsConditionReady(knapis.ConditionReady)).To(BeTrue(), "Ready: %+v", c.Status.GetCondition(knapis.ConditionReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		for _, r := range roles {
			expectReplicaUntouched(Default, r)
		}
	})

	ginkgo.It("leaves the three replicas serving when the service is deleted", func() {
		isvc := &v1beta1.InferenceService{}
		Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: serviceName}, isvc)).To(Succeed())
		Expect(k8sClient.Delete(suiteCtx, isvc)).To(Succeed())

		// The Services go with their controller owner; the pods are the
		// replicas' and stay.
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(isvc), &v1beta1.InferenceService{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the service should be fully deleted; got err=%v", err)
			for _, svcName := range []string{serviceName, stableService(v1beta1.RouterComponent), stableService(v1beta1.EngineComponent), stableService(v1beta1.DecoderComponent)} {
				err = k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: svcName}, &corev1.Service{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "Service %s should be garbage-collected with the service; got err=%v", svcName, err)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Consistently(func(g Gomega) {
			for _, r := range roles {
				expectReplicaPods(g, r)
			}
		}).WithTimeout(kindSteadyStateWindow).WithPolling(kindPollInterval).Should(Succeed())
		for _, r := range roles {
			fresh := expectReplicaUntouched(Default, r)
			Expect(fresh.Status.ReadyReplicas).To(Equal(r.replicas), r.name)
		}
	})
})

package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// An Instance readiness deadline comes from the Component's lifecycle or
// from the operator's lifecycle.instanceReadyTimeout. With neither set,
// every operation opens with no deadline: legal, but an Instance that never
// becomes Ready then waits for an operator instead of failing. The engine
// says so once per Component, as a Warning on the InferenceService and as
// the InstanceReadyTimeoutUnconfigured condition on the InferenceReplica,
// and says the opposite once a deadline is configured again.
var _ = ginkgo.Describe("OMENative readiness deadline unconfigured (KIND)", ginkgo.Ordered, func() {
	const name = "ready-timeout-unset"
	var (
		ns    *corev1.Namespace
		since time.Time
	)

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ready-timeout-unset-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		// An empty value is not a duration, so the operator level resolves
		// to no deadline; the Component sets none of its own. The service
		// is created once for the whole container: the second spec edits
		// the one the first spec watched.
		configureLifecycleConfig(`{"instanceReadyTimeout":""}`)
		since = eventsSince()
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	ginkgo.It("warns once that operations open with no readiness deadline when neither level sets one", func() {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			cond := apimeta.FindStatusCondition(ir.Status.Conditions, string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured))
			g.Expect(cond).NotTo(BeNil(), "the condition must be written while no deadline is configured")
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(cond.Reason).To(Equal(string(workloadtypes.ReasonInstanceReadyTimeoutUnconfigured)))
			warned := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstanceReadyTimeoutUnconfigured), since)
			g.Expect(warned).To(HaveLen(1), "the missing deadline is reported once")
			g.Expect(warned[0]).To(ContainSubstring("no readiness deadline"))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The service still comes up: an unset deadline removes a backstop,
		// not the roll.
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The warning is edge-triggered: further passes add nothing.
		Consistently(func(g Gomega) {
			g.Expect(eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonInstanceReadyTimeoutUnconfigured), since)).To(HaveLen(1))
		}, kindSteadyStateWindow, kindPollInterval).Should(Succeed())
	})

	ginkgo.It("clears the condition once the Component sets its own deadline", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			if cur.Spec.Engine.Lifecycle == nil {
				cur.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{}
			}
			cur.Spec.Engine.Lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 10 * time.Minute}
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			cond := apimeta.FindStatusCondition(ir.Status.Conditions, string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured))
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(string(workloadtypes.ReasonInstanceReadyTimeoutConfigured)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

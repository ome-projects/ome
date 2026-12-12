package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A runtime the service names explicitly serves its model even when the
// runtime's declared formats do not list the model's: the mismatch is an
// advisory, not a refusal. The service controller resolves the runtime,
// warns on the InferenceService with RuntimeCompatibilityAdvisory naming
// the runtime and the model, and renders the pods; the Instance comes up
// Ready. The replica controller raises the same Warning only for a
// standalone InferenceReplica that renders from its own model and runtime
// references; a replica projected from a service carries rendered runners
// and resolves no runtime.
var _ = ginkgo.Describe("OMENative runtime compatibility advisory (KIND)", ginkgo.Ordered, func() {
	const name = "runtime-advisory"
	var ns *corev1.Namespace

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "runtime-advisory-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
	})

	ginkgo.It("warns on the InferenceService that the named runtime does not declare the model's format, and serves anyway", func() {
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		// The model is safetensors; the runtime declares another format only.
		csr := v1beta1testing.MakeClusterServingRuntime(fix.CSR.Name).
			SupportsModelFormat("gguf", true, 10).
			Obj()
		csr.Spec.SchedulerName = kindfix.SchedulerName()
		fix.CSR = csr
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			eventHasReasonInvolving(g, ns.Name, inferencereplica.EventReasonRuntimeCompatibilityAdvisory, "InferenceService", name)
			for _, e := range eventsWithReason(g, ns.Name, inferencereplica.EventReasonRuntimeCompatibilityAdvisory) {
				g.Expect(e.Type).To(Equal(corev1.EventTypeWarning))
				g.Expect(e.Message).To(ContainSubstring(fix.CSR.Name))
				g.Expect(e.Message).To(ContainSubstring(fix.CBM.Name))
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady), "an advisory never stops the roll")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/tests/integration/util"
)

// spec.pacing.rollbackToRevision on an InferenceReplica points a rollback
// at a ControllerRevision. A revision this replica does not own (one of
// another workload, or of nobody) must never render another workload's
// pod template, so the engine ignores it, rolls to the spec, and says so
// with a RollbackRevisionForeign Warning. The running Instance is untouched.
var _ = ginkgo.Describe("OMENative rollback to a revision this replica does not own is refused (KIND)", ginkgo.Ordered, func() {
	const (
		name       = "rollback-unowned"
		unownedRev = "rollback-unowned-revision"
	)
	var ns *corev1.Namespace

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "rollback-unowned-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	ginkgo.It("ignores a rollback target nobody controls, warns once, and keeps serving the spec", func() {
		var runningRevision string
		var podUID string
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].RunningRevision).NotTo(BeEmpty())
			runningRevision = insts[0].RunningRevision
			pods := listOMENativePods(g, ns.Name, name)
			g.Expect(pods).To(HaveLen(1))
			podUID = string(pods[0].UID)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// A ControllerRevision no InferenceReplica owns.
		unowned := &appsv1.ControllerRevision{
			ObjectMeta: metav1.ObjectMeta{Name: unownedRev, Namespace: ns.Name},
			Data:       runtime.RawExtension{Raw: []byte("{}")},
			Revision:   1,
		}
		Expect(k8sClient.Create(suiteCtx, unowned)).To(Succeed())

		// No canary governs this Component, so the InferenceService's next
		// projection clears the rollback target again. Whether the replica's
		// own pass reads the target first is a race, so each poll writes the
		// target back while the refusal has not been reported yet.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			if ir.Spec.Pacing == nil || ir.Spec.Pacing.RollbackToRevision == nil || *ir.Spec.Pacing.RollbackToRevision != unownedRev {
				if ir.Spec.Pacing == nil {
					ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{}
				}
				target := unownedRev
				ir.Spec.Pacing.RollbackToRevision = &target
				g.Expect(k8sClient.Update(suiteCtx, ir)).To(Succeed())
			}
			warned := eventsWithReason(g, ns.Name, inferencereplica.EventReasonRollbackRevisionForeign)
			g.Expect(warned).NotTo(BeEmpty(), "the rejected target must be reported")
			g.Expect(warned[0].Type).To(Equal(corev1.EventTypeWarning))
			g.Expect(warned[0].Message).To(ContainSubstring(unownedRev))
			g.Expect(warned[0].Message).To(ContainSubstring("rolling to the spec instead"))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Nothing rolls: the Instance keeps its revision and its pod.
		Consistently(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].RunningRevision).To(Equal(runningRevision))
			pods := listOMENativePods(g, ns.Name, name)
			g.Expect(pods).To(HaveLen(1))
			g.Expect(string(pods[0].UID)).To(Equal(podUID))
		}, kindSteadyStateWindow, kindPollInterval).Should(Succeed())
	})
})

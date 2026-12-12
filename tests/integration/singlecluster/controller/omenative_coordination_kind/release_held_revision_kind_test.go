package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The operator's release request. A revision whose retries are spent is
// Held: no attempt at it opens again until a new revision arrives or the
// operator releases it. The ome.io/release-held-revision annotation on an
// InferenceReplica names the revision to release. Every request is
// answered on the InferenceService and then consumed: RetryBlockReleased
// once a Held block is removed, RetryBlockReleaseSkipped when the value
// names no block or a block that is not Held.
//
// The Held revision is built the way the crash-loop bound spec builds one:
// two single-pod engine Instances rolling SurgeThenDrain under maxSurge 1
// toward a revision that crashes at every start, with two attempts allowed
// and a short grace for a pod that never starts.
var _ = ginkgo.Describe("OMENative release-held-revision request (KIND)", ginkgo.Ordered, func() {
	const name = "release-held"
	var (
		ns      *corev1.Namespace
		goodRev string
		badRev  string
	)

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "release-held-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureLifecycleConfig(crashLoopBoundLifecycleJSON)

		maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
		// The pushed revision crashes at start and must never read Ready:
		// without a probe the kubelet reports the pod Ready the instant its
		// process starts, and the engine would act on that instant.
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineReplicas(2),
			WithEngineImage("fake-serving:v1"),
			WithReadinessProbe())
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	// request writes the release annotation on the engine InferenceReplica
	// and waits until the engine has consumed it.
	request := func(value string) {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			if ir.Annotations == nil {
				ir.Annotations = map[string]string{}
			}
			ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = value
			g.Expect(k8sClient.Update(suiteCtx, ir)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Annotations).NotTo(HaveKey(constants.ReleaseHeldRevisionAnnotationKey),
				"the request is consumed once it is answered")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	ginkgo.It("holds a revision that crashes at every start once its retries are spent", func() {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision))
			for _, row := range decodedInstanceStatuses(g, ir) {
				g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			}
			goodRev = ir.Status.CurrentRevision
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			engine := &cur.Spec.Engine.PodSpec.Containers[0]
			engine.Env = append(engine.Env, corev1.EnvVar{Name: "FAIL_AT", Value: "startup"})
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(goodRev))
			badRev = ir.Status.UpdateRevision
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			b := findRetryBlock(retryBlocks(g, ns.Name, name, v1beta1.EngineComponent), badRev)
			g.Expect(b).NotTo(BeNil(), "a retry block must be recorded for the crashing revision %s", badRev)
			g.Expect(b.State).To(Equal(v1beta1.RetryBlockHeld))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("answers a release that names no retry block with RetryBlockReleaseSkipped and keeps the hold", func() {
		since := eventsSince()
		request("no-such-revision")
		Eventually(func(g Gomega) {
			skipped := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonRetryBlockReleaseSkipped), since)
			g.Expect(skipped).To(HaveLen(1), "one event says the release named nothing releasable")
			g.Expect(skipped[0]).To(ContainSubstring("no-such-revision"))
			g.Expect(skipped[0]).To(ContainSubstring("nothing to release"))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		b := findRetryBlock(retryBlocks(Default, ns.Name, name, v1beta1.EngineComponent), badRev)
		Expect(b).NotTo(BeNil())
		Expect(b.State).To(Equal(v1beta1.RetryBlockHeld), "a release that names nothing leaves the hold in place")
		Expect(eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonRetryBlockReleased), since)).To(BeEmpty())
	})

	ginkgo.It("releases the Held revision at the operator's request and records RetryBlockReleased", func() {
		since := eventsSince()
		request(badRev)
		Eventually(func(g Gomega) {
			released := eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonRetryBlockReleased), since)
			g.Expect(released).To(HaveLen(1), "one event says which Held block the operator released")
			g.Expect(released[0]).To(ContainSubstring(badRev))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			b := findRetryBlock(ir.Status.RetryBlocks, badRev)
			reopened := b == nil || b.State != v1beta1.RetryBlockHeld
			for _, row := range decodedInstanceStatuses(g, ir) {
				if row.Operation != nil && row.Operation.TargetRevision == badRev {
					reopened = true
				}
			}
			g.Expect(reopened).To(BeTrue(), "the release removes the Held block and admits a fresh attempt, got %+v", b)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Expect(eventsRecorded(ns.Name, name, string(workloadtypes.EventReasonRetryBlockReleaseSkipped), since)).To(BeEmpty(),
			"a release that finds its Held block skips nothing")
	})
})

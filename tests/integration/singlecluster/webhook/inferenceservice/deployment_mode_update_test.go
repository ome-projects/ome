package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// UPDATE-path admission for a Component leaving OMENative: while a rollout
// run is open on a Component, the write that moves it to another backend is
// refused with the run named; the same write on a service with no run open
// is admitted. Runs against the real apiserver and webhook, so the status
// the webhook reads the open run from is the stored one.
var _ = ginkgo.Describe("InferenceService webhook validation (UPDATE) — a Component leaving OMENative", ginkgo.Ordered, func() {

	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.BeforeEach(ensureNamespace)

	engineGroup := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}}

	// leaveOMENative moves the engine and the decoder to RawDeployment
	// together, as the engine and decoder mode rule requires, and takes
	// the engine out of its group, as the group rules require.
	leaveOMENative := func(isvc *v1beta1.InferenceService) {
		isvc.Spec.Engine.Annotations[constants.DeploymentMode] = string(constants.RawDeployment)
		isvc.Spec.Decoder.Annotations[constants.DeploymentMode] = string(constants.RawDeployment)
		isvc.Spec.Rollout = nil
	}

	ginkgo.It("refuses the engine leaving OMENative while a run is open on it and names the run", func() {
		got := pairingBaseline(coordISVC("mode-dm1", engineGroup))
		now := metav1.Now()
		got.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID:    "run-dm1",
			OpenedAt: now,
			PinnedAt: now,
			Plan:     v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: engineGroup}}},
		}}
		Expect(k8sClient.Status().Update(suiteCtx, got)).To(Succeed())
		got = pairingFetch(got.Namespace, got.Name)
		Expect(got.Status.Rollout).NotTo(BeNil(), "the run is stored before the write is tried")
		leaveOMENative(got)
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("engine cannot leave OMENative while rollout run run-dm1 is open on it"))
		Expect(err.Error()).To(ContainSubstring("(DeploymentModeChangeUnderOpenRun)"))
	})

	ginkgo.It("admits the engine leaving OMENative when no run is open", func() {
		got := pairingBaseline(coordISVC("mode-dm2", engineGroup))
		leaveOMENative(got)
		Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())
	})
})

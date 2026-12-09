package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/validation"
)

// UPDATE-path admission for spec.placement.mode: a service keeps the mode it
// was created with. A change to another mode, or a placement block added to
// a service created without one, is refused with both values and the reason
// code named; the block removed is refused by the schema; an edit that keeps
// the mode is admitted. Runs against the real apiserver and
// webhook so the wiring in ValidateUpdate is what is proven, not just the
// pure rule.
var _ = ginkgo.Describe("InferenceService webhook validation (UPDATE) — spec.placement.mode", ginkgo.Ordered, func() {

	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.BeforeEach(ensureNamespace)

	placedIn := func(mode v1beta1.PlacementMode) *v1beta1.PlacementSpec {
		p := &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: mode}
		if mode == v1beta1.PlacementModeSplit {
			p.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
		}
		return p
	}

	ginkgo.It("refuses a change from All to Split and names both modes", func() {
		isvc := coordISVC("placement-pm1")
		isvc.Spec.Placement = placedIn(v1beta1.PlacementModeAll)
		got := pairingBaseline(isvc)
		got.Spec.Placement = placedIn(v1beta1.PlacementModeSplit)
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.placement.mode is fixed for the life of the service"))
		Expect(err.Error()).To(ContainSubstring("from All to Split"))
		Expect(err.Error()).To(ContainSubstring(validation.ReasonPlacementModeImmutable))
	})

	ginkgo.It("refuses a placement block added to a service created without one", func() {
		got := pairingBaseline(coordISVC("placement-pm2"))
		got.Spec.Placement = placedIn(v1beta1.PlacementModeSingle)
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.placement.mode is fixed for the life of the service"))
		Expect(err.Error()).To(ContainSubstring("from unset (no spec.placement block) to Single"))
		Expect(err.Error()).To(ContainSubstring(validation.ReasonPlacementModeImmutable))
	})

	// The CRD's own rule on the placement policy answers a removed block at
	// the apiserver, before the webhook runs, so this refusal carries no
	// reason code; the webhook's rule covers the same change only where the
	// schema rule is absent.
	ginkgo.It("refuses the placement block removed from a placed service by the schema rule", func() {
		isvc := coordISVC("placement-pm4")
		isvc.Spec.Placement = placedIn(v1beta1.PlacementModeAll)
		got := pairingBaseline(isvc)
		got.Spec.Placement = nil
		err := k8sClient.Update(suiteCtx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("the placement policy cannot be removed"))
	})

	ginkgo.It("admits an edit of the placement block that keeps the mode", func() {
		isvc := coordISVC("placement-pm3")
		isvc.Spec.Placement = placedIn(v1beta1.PlacementModeAll)
		got := pairingBaseline(isvc)
		got.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{{MatchFields: []v1beta1.ClusterSelectorRequirement{
			{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"member-a"}},
		}}}
		Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())
	})
})

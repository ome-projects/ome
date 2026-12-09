// Package tpusliceadmissioncheck runs the TPU slice admission check
// controller beside Kueue's core controllers against envtest, so the specs
// read the Active condition Kueue itself sets on a ClusterQueue that lists
// the check.
package tpusliceadmissioncheck

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// controllerName is the admission check controller name the suite's
// controller answers.
const controllerName = "ome.io/tpu-slice"

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
)

func TestTPUSliceAdmissionCheck(t *testing.T) {
	util.RunSuite(t, "TPU slice admission check Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()
	s, err := framework.NewSuite(&framework.Framework{
		OptionalCRDs:           []framework.OptionalCRDBundle{framework.Kueue},
		SkipWriteConflictCheck: true,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, func(ctx context.Context, mgr ctrl.Manager) error {
		if err := (&sliceadmission.AdmissionCheckReconciler{
			Client:         mgr.GetClient(),
			ControllerName: controllerName,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
		return framework.StartKueueCore(ctx, mgr)
	})).To(gomega.Succeed())
})

var _ = ginkgo.AfterSuite(func() {
	if suiteCancel != nil {
		suiteCancel()
	}
	if suiteFwk != nil {
		_ = suiteFwk.StopManager(context.Background())
		_ = suiteFwk.Teardown()
	}
})

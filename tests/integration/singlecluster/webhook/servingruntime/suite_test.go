// Package servingruntime hosts integration tests for the
// ServingRuntime + ClusterServingRuntime ValidatingWebhook handlers,
// focused on inheritance + profile invariants.
//
// Suite boots envtest with the testdata/webhooks.yaml fixture
// (NOT the full config/webhook/manifests.yaml) so only the two
// runtime validators are exercised.
package servingruntime

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

func TestServingRuntimeWebhook(t *testing.T) {
	util.RunSuite(t, "ServingRuntime Webhook Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	s, err := framework.NewSuite(&framework.Framework{
		WebhookPath: "tests/integration/singlecluster/webhook/servingruntime/testdata",
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	ginkgo.By("loading the shipped runtime inheritance limit for admission")
	gomega.Expect(util.SeedDefaultConfigMaps(suiteCtx, k8sClient)).To(gomega.Succeed())

	mgrSetup := func(ctx context.Context, mgr ctrl.Manager) error {
		return components.SetupServingRuntimeWebhooks(mgr)
	}
	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, mgrSetup)).To(gomega.Succeed())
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

// Package inferenceservice hosts integration tests for the
// InferenceService validating webhook. Boots envtest with the
// testdata/webhooks.yaml fixture (validator only, no pod mutator) so we
// don't have to register every other admission handler in this manager.
package inferenceservice

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

func TestInferenceServiceWebhook(t *testing.T) {
	util.RunSuite(t, "InferenceService Webhook Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
	// suiteCfg reaches the suite's apiserver; a spec that reads the warnings
	// a write returns builds its own client from it.
	suiteCfg *rest.Config
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	s, err := framework.NewSuite(&framework.Framework{
		WebhookPath: "tests/integration/singlecluster/webhook/inferenceservice/testdata",
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCfg = s.Cfg
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)
	gomega.Expect(util.SeedDefaultConfigMaps(suiteCtx, k8sClient)).To(gomega.Succeed())

	// The suite's cluster renders Gateway API routes and declares that
	// provider able to weight revisions, so the canary specs elsewhere in
	// the suite are admitted; an InferenceService that disables its own
	// ingress creation resolves to the None provider, declared unable, which
	// the route-capability specs rely on.
	ingressConfig := &controllerconfig.IngressConfig{
		EnableGatewayAPI: true,
		RouteProviderCapabilities: map[string][]string{
			string(controllerconfig.RouteProviderGatewayAPI): {constants.RouteCapabilityWeightedRevisionRouting},
			string(controllerconfig.RouteProviderNone):       {},
		},
	}
	mgrSetup := func(ctx context.Context, mgr ctrl.Manager) error {
		return components.SetupInferenceServiceWebhookWithIngressConfig(mgr, ingressConfig)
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

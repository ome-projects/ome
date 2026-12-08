// Package inferenceservicekeda runs the InferenceService controller next to
// KEDA's own ScaledObject admission webhook, served in process from the
// github.com/kedacore/keda/v2 module, and a stand-in for KEDA's operator that
// takes HPAs over the way KEDA does. It covers switching a Component between
// an OME HPA and a KEDA ScaledObject, which the fake-client unit tests
// cannot: KEDA's webhook refuses a ScaledObject for a workload another HPA
// already scales.
package inferenceservicekeda

import (
	"context"
	"path/filepath"
	"testing"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// TestInferenceServiceControllerKEDA is the Go entrypoint Ginkgo hooks into.
func TestInferenceServiceControllerKEDA(t *testing.T) {
	util.RunSuite(t, "InferenceService Controller KEDA Admission Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	suiteCfg    *rest.Config
	k8sClient   client.Client

	// kedaOperator is shared across manager restarts so a spec can pause it
	// before a restart and resume it after.
	kedaOperator = &kedaOperatorStandIn{}
	// modelCacheOptions is an optional hook: when set, it returns the options
	// that give both reconcilers a model cache provider. A file of this
	// package that builds a provider sets it; while it is nil the
	// reconcilers run with no provider.
	modelCacheOptions func() ([]components.BaseModelOption, []components.InferenceServiceOption)
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	webhookDir, err := filepath.Abs(filepath.Join("testdata", "keda-webhook"))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	s, err := framework.NewSuite(&framework.Framework{
		OptionalCRDs: []framework.OptionalCRDBundle{
			framework.KEDA,
			framework.LWS,
			framework.EnvoyGateway,
			framework.GatewayAPI,
			framework.PrometheusOperator,
		},
		ExtraWebhookPaths: []string{webhookDir},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	suiteCfg = s.Cfg
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	ginkgo.By("seeding inferenceservice-config so the reconciler can read it at reconcile time")
	gomega.Expect(util.SeedDefaultConfigMaps(suiteCtx, k8sClient)).To(gomega.Succeed())

	gomega.Expect(suiteFwk.StartManager(suiteCtx, suiteCfg, setupManager)).To(gomega.Succeed())
})

// setupManager registers OME's reconcilers, KEDA's ScaledObject webhook and
// the KEDA operator stand-in on one manager, so restarting the manager also
// restarts OME's controller.
func setupManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
		return err
	}
	var baseModelOpts []components.BaseModelOption
	var isvcOpts []components.InferenceServiceOption
	if modelCacheOptions != nil {
		baseModelOpts, isvcOpts = modelCacheOptions()
	}
	if err := components.SetupBaseModel(ctx, mgr, baseModelOpts...); err != nil {
		return err
	}
	if err := components.SetupInferenceService(ctx, mgr, isvcOpts...); err != nil {
		return err
	}
	if err := (&kedav1.ScaledObject{}).SetupWebhookWithManager(mgr, false); err != nil {
		return err
	}
	return kedaOperator.SetupWithManager(mgr)
}

var _ = ginkgo.AfterSuite(func() {
	if suiteCancel != nil {
		suiteCancel()
	}
	if suiteFwk != nil {
		_ = suiteFwk.StopManager(context.Background())
		_ = suiteFwk.Teardown()
	}
})

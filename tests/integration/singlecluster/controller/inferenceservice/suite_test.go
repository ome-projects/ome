// Package inferenceservice hosts integration tests for the
// InferenceService reconciler driven against envtest via the shared
// framework.
package inferenceservice

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// TestInferenceServiceController is the Go entrypoint Ginkgo hooks into.
func TestInferenceServiceController(t *testing.T) {
	util.RunSuite(t, "InferenceService Controller Integration Suite")
}

// Suite-wide state populated by BeforeSuite, used by every Describe.
var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
	// modelCacheOptions is an optional hook: when set, it returns the options
	// that give both reconcilers a model cache provider. A file of this
	// package that builds a provider sets it; while it is nil the
	// reconcilers run with no provider.
	modelCacheOptions func() ([]components.BaseModelOption, []components.InferenceServiceOption)
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	// Optional bundles allow each deployment mode's spec to run in the
	// same suite. Bundles are mode-orthogonal: installing LWS does not
	// change RawDeployment behavior (annotation + Leader/Worker presence
	// are the controller-side mode triggers).
	s, err := framework.NewSuite(&framework.Framework{
		OptionalCRDs: []framework.OptionalCRDBundle{
			framework.LWS,
			framework.KEDA,
			// EnvoyGateway gives the traffic translator a
			// real BackendTrafficPolicy CRD to write against. Tests
			// without spec.traffic / ome.io/* annotations see
			// HasIntent=false and the translator is never invoked,
			// so other suites in this directory are unaffected.
			framework.EnvoyGateway,
			// GatewayAPI registers HTTPRoute (scheme + CRD) so specs
			// that apply HTTPRoute objects produced by the builder
			// can read them back from envtest.
			framework.GatewayAPI,
			// PrometheusOperator registers PodMonitor (scheme + CRD).
			// The ISVC RawDeployment path unconditionally reconciles a
			// PodMonitor — without this the SetControllerReference
			// call fails with "no kind is registered for the type v1.PodMonitor".
			framework.PrometheusOperator,
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	ginkgo.By("seeding inferenceservice-config so the reconciler can read it at reconcile time")
	gomega.Expect(util.SeedDefaultConfigMaps(suiteCtx, k8sClient)).To(gomega.Succeed())

	ginkgo.By("registering the BaseModel and InferenceService reconcilers")
	var baseModelOpts []components.BaseModelOption
	// The chart's accelerator list, so the queue-label specs see a
	// production-shaped manager. Every other spec here is unaffected: this
	// only decides which Components carry the Kueue queue-name label, and
	// nothing else in this suite sets one.
	isvcOpts := []components.InferenceServiceOption{
		components.WithQuotaAcceleratorResources(constants.NvidiaGPUResourceType, constants.GoogleTPUResourceType),
	}
	if modelCacheOptions != nil {
		baseModel, isvc := modelCacheOptions()
		baseModelOpts = append(baseModelOpts, baseModel...)
		isvcOpts = append(isvcOpts, isvc...)
	}
	mgrSetup := func(ctx context.Context, mgr ctrl.Manager) error {
		// Register the OMENative pod field-index on the manager cache,
		// exactly as cmd/manager does. Without it every OMENative ISVC
		// reconcile fails at the coordination step's indexed pod lookup
		// and status never converges.
		if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
			return err
		}
		// SetupBaseModel without WithOmeAgentConfig is fine — PVC tests
		// pre-bind their PVCs by hand and never invoke the metadata Job.
		if err := components.SetupBaseModel(ctx, mgr, baseModelOpts...); err != nil {
			return err
		}
		return components.SetupInferenceService(ctx, mgr, isvcOpts...)
	}
	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, mgrSetup)).To(gomega.Succeed())
})

func updateInferenceService(key types.NamespacedName, mutate func(*v1beta1.InferenceService)) {
	gomega.Eventually(func(g gomega.Gomega) {
		latest := &v1beta1.InferenceService{}
		g.Expect(k8sClient.Get(suiteCtx, key, latest)).To(gomega.Succeed())
		mutate(latest)
		g.Expect(k8sClient.Update(suiteCtx, latest)).To(gomega.Succeed())
	}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(gomega.Succeed())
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

// Package smallcontrollers runs five small controllers against one envtest
// control plane: AcceleratorClass discovery, the ClusterServingRuntime and
// ServingRuntime inheritance reconcilers, the runtime-revision GC controller
// beside its immutability webhook, and the RolloutPolicy and AutoscalerPolicy
// status controllers. One more file checks the InferenceService canary
// analysis status schema against the same apiserver with no controller
// behind it. Each spec file is named for the controller it drives. The specs
// share the apiserver and the manager but no objects: every spec works in
// its own namespace or on objects only its controller reads, so the suite
// holds no order between files.
package smallcontrollers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	autoscalerpolicycontroller "sigs.k8s.io/ome/pkg/controller/v1beta1/autoscalerpolicy"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	rolloutpolicycontroller "sigs.k8s.io/ome/pkg/controller/v1beta1/rolloutpolicy"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

func TestSmallControllers(t *testing.T) {
	util.RunSuite(t, "Small Controllers Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
)

// The policy status specs share one settle budget and one poll interval.
const (
	settleTimeout = 10 * time.Second
	pollInterval  = 200 * time.Millisecond
)

// The metric-provider names the policy specs reference. The seeded operator
// config binds boundProvider for both policy kinds. unboundName is never
// bound, so a policy naming it reports ProviderUnbound (rollout) or
// ProviderUnknown (autoscaler) for the whole suite. lateBoundName starts
// unbound and the autoscaler binding-flip spec binds it; it is its own name so
// that flip never changes what the rollout specs observe.
const (
	boundProvider = "llm-metrics"
	unboundName   = "spike-metrics"
	lateBoundName = "late-metrics"
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	// The runtime-revision immutability webhook runs beside the GC
	// controller: the webhook denies UPDATEs on ControllerRevisions and
	// GC's Mark is an UPDATE, so the GC specs see the production
	// interaction. The webhook suite's testdata is the one source of the
	// ValidatingWebhookConfiguration shape.
	s, err := framework.NewSuite(&framework.Framework{
		WebhookPath: "tests/integration/singlecluster/webhook/runtimerevision/testdata",
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	// The operator config must exist before the manager starts: a policy
	// referencing a provider reconciles against it, and both policy status
	// controllers treat a missing ConfigMap as transient (error-requeue)
	// rather than a condition.
	seedOperatorConfig()
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: canaryStatusNamespace},
	})).To(gomega.Succeed())

	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, setupControllers)).To(gomega.Succeed())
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

// setupControllers registers the five controllers on the one manager.
func setupControllers(ctx context.Context, mgr ctrl.Manager) error {
	if err := components.SetupAcceleratorClass(mgr); err != nil {
		return err
	}
	if err := components.SetupServingRuntimeInheritanceControllers(ctx, mgr); err != nil {
		return err
	}
	if err := components.SetupRuntimeRevisionWebhooks(mgr); err != nil {
		return err
	}
	// Compressed retention + grace so specs can observe Mark → Wait →
	// Delete transitions in seconds. Grace is long enough that specs can
	// reliably catch the marked state before delete races them, but short
	// enough that the delete spec doesn't stretch the suite by minutes.
	if err := components.SetupRuntimeRevisionGC(ctx, mgr,
		components.WithRetention(2),
		components.WithGracePeriod(10*time.Second),
		components.WithResync(1*time.Second),
	); err != nil {
		return err
	}
	return setupPolicyStatusControllers(ctx, mgr)
}

// setupPolicyStatusControllers boots the RolloutPolicy and AutoscalerPolicy
// status controllers. Only the status controllers run here: the run layer a
// consuming InferenceService opens over a rollout policy and the
// render/resolve path it takes over an autoscaler policy live in the
// InferenceService reconciler and are covered by that package's unit tests;
// booting the full reconciler here would drag in its entire dependency
// surface to test none of it.
func setupPolicyStatusControllers(ctx context.Context, mgr ctrl.Manager) error {
	// The consumers-by-policy field indexes are owned by the manager wiring
	// in production; with only the status controllers booted, the suite
	// registers each controller's own extractor.
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1beta1.InferenceService{},
		rolloutpolicycontroller.PolicyRefIndexField, rolloutpolicycontroller.PolicyRefIndexer); err != nil {
		return fmt.Errorf("register rollout policy-ref index: %w", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1beta1.InferenceService{},
		autoscalerpolicycontroller.PolicyRefIndexField, autoscalerpolicycontroller.PolicyRefIndexer); err != nil {
		return fmt.Errorf("register autoscalerPolicyRefs index: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("build clientset: %w", err)
	}
	// TTL 0 disables config caching, so every reconcile reads the ConfigMap
	// live: a spec's ConfigMap edit is visible to the very next reconcile and
	// no periodic re-check is scheduled (the requeue sizing is unit-tested on
	// the reconcilers).
	if err := rolloutpolicycontroller.SetupWithManager(mgr, clientset, controllerconfig.NewConfigCache(0)); err != nil {
		return err
	}
	return autoscalerpolicycontroller.SetupWithManager(mgr, clientset, controllerconfig.NewConfigCache(0))
}

// seedOperatorConfig creates the OME namespace and the operator ConfigMap
// with one bound metric provider under the shared metricProviders key, which
// both policy status controllers read. bindProvider rewrites that key.
func seedOperatorConfig() {
	ginkgo.GinkgoHelper()
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: constants.OMENamespace},
	})).To(gomega.Succeed())
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      constants.InferenceServiceConfigMapName,
			Namespace: constants.OMENamespace,
		},
		Data: map[string]string{
			controllerconfig.MetricProvidersConfigName: fmt.Sprintf(
				`{%q:{"serverAddress":"http://prometheus.example.com:9090"}}`, boundProvider),
			controllerconfig.OMENativeStatusConfigName: util.OMENativeStatusConfigJSON(),
		},
	})).To(gomega.Succeed())
}

// newTestNamespace gives a spec its own namespace so consumer counts never
// leak across specs (attachment is namespace-scoped by design).
func newTestNamespace(prefix string) string {
	ginkgo.GinkgoHelper()
	ns, err := util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, prefix)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return ns.Name
}

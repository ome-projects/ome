package framework_test

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"

	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// TestFramework is the Ginkgo entrypoint for self-tests of the
// framework package. We test the framework via Ginkgo on purpose —
// the alternative (plain testing.T) would mean the framework tests
// reject -ginkgo.v / -ginkgo.trace flags and split the make target.
//
// Each It constructs its own Framework so failures isolate cleanly.
func TestFramework(t *testing.T) {
	util.RunSuite(t, "Integration Framework Self-Test Suite")
}

var _ = ginkgo.Describe("Framework lifecycle", func() {

	ginkgo.It("Init / Teardown round-trip starts envtest cleanly", func() {
		f := &framework.Framework{}
		cfg, err := f.Init()
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).NotTo(BeNil())
		Expect(cfg.Host).NotTo(BeEmpty())
		Expect(f.Teardown()).To(Succeed())
	})

	ginkgo.It("Teardown without Init is a no-op (foot-gun guard for AfterSuite after BeforeSuite panic)", func() {
		f := &framework.Framework{}
		Expect(f.Teardown()).To(Succeed())
	})
})

var _ = ginkgo.Describe("Framework SetupClient + NewSuite", func() {

	ginkgo.It("SetupClient(nil) errors instead of nil-deref", func() {
		f := &framework.Framework{}
		_, _, err := f.SetupClient(nil)
		Expect(err).To(HaveOccurred())
	})

	ginkgo.It("NewSuite happy path: creates Namespace AND BaseModel through the returned client", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })

		ginkgo.By("creating a core type — proves clientgo + corev1 schemes are wired")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fw-smoke"}}
		Expect(s.Client.Create(context.Background(), ns)).To(Succeed())

		ginkgo.By("creating an OME type — proves v1beta1 scheme + envtest CRD install landed on the apiserver")
		storageURI := "pvc://my-pvc/some/path"
		bm := &v1beta1.BaseModel{
			ObjectMeta: metav1.ObjectMeta{Name: "smoke", Namespace: "fw-smoke"},
			Spec: v1beta1.BaseModelSpec{
				Storage: &v1beta1.StorageSpec{StorageUri: &storageURI},
			},
		}
		Expect(s.Client.Create(context.Background(), bm)).To(Succeed())
	})
})

var _ = ginkgo.Describe("Framework optional CRD bundles", func() {

	ginkgo.It("KEDA bundle: CRDs install and the scheme registers", func() {
		// Smoke-shape: if the keda.sh CRDs failed to install or
		// kedav1.AddToScheme errored, NewSuite would have errored
		// above. Keeps framework_test independent of keda's typed
		// Go API (which lives behind a separate import path and
		// would couple this package to it).
		s, err := framework.NewSuite(&framework.Framework{
			OptionalCRDs: []framework.OptionalCRDBundle{framework.KEDA},
		})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })
	})
})

var _ = ginkgo.Describe("Framework StartManager / StopManager", func() {

	ginkgo.It("StartManager with a no-op ManagerSetup and StopManager exit cleanly", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })

		noop := func(ctx context.Context, mgr ctrl.Manager) error { return nil }
		Expect(s.Fwk.StartManager(s.Ctx, s.Cfg, noop)).To(Succeed())
		Expect(s.Fwk.StopManager(s.Ctx)).To(Succeed())
	})

	ginkgo.It("registered reconciler observes a watched create within 15 seconds", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })

		var observed bool
		setup := func(ctx context.Context, mgr ctrl.Manager) error {
			return ctrl.NewControllerManagedBy(mgr).
				Named("framework-test-namespace-counter").
				For(&corev1.Namespace{}).
				Complete(reconcile.Func(func(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
					if req.Name == "fw-target" {
						observed = true
					}
					return ctrl.Result{}, nil
				}))
		}
		Expect(s.Fwk.StartManager(s.Ctx, s.Cfg, setup)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.StopManager(s.Ctx) })

		Expect(s.Client.Create(s.Ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "fw-target"},
		})).To(Succeed())

		Eventually(func() bool { return observed }).WithTimeout(util.MediumTimeout).
			WithPolling(util.PollInterval).Should(BeTrue(),
			"reconciler never saw the target namespace")
	})

	ginkgo.It("StopManager before StartManager is a no-op (foot-gun guard for AfterSuite after BeforeSuite panic)", func() {
		f := &framework.Framework{}
		Expect(f.StopManager(context.Background())).To(Succeed())
	})
})

// The manager's client is what every controller reads through, and its cache
// is the production cache. These two specs hold that a pod field production
// never caches, and a pod production never caches, are as invisible to a
// controller here as they are in production.
var _ = ginkgo.Describe("Framework StartManager cache", func() {

	ginkgo.It("the manager's client reads a pod without the managedFields production never caches", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })
		noop := func(ctx context.Context, mgr ctrl.Manager) error { return nil }
		Expect(s.Fwk.StartManager(s.Ctx, s.Cfg, noop)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.StopManager(s.Ctx) })

		Expect(s.Client.Create(s.Ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fw-cache-fields"}})).To(Succeed())
		pod := cachePod("fw-cache-fields", "served", map[string]string{constants.InferenceServicePodLabelKey: "example"})
		Expect(s.Client.Create(s.Ctx, pod)).To(Succeed())
		Expect(pod.ManagedFields).NotTo(BeEmpty(), "the apiserver records who wrote each field of the live pod")

		cached := &corev1.Pod{}
		Eventually(func() error {
			return s.Fwk.Manager().GetClient().Get(s.Ctx, client.ObjectKeyFromObject(pod), cached)
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed(),
			"the manager's cache never served the labeled pod")
		Expect(cached.ManagedFields).To(BeEmpty(),
			"the manager's cache keeps managedFields; production drops them, so a controller reading them would pass here and fail in production")
	})

	ginkgo.It("the manager's client reads a pod without the container environment production never caches", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })
		noop := func(ctx context.Context, mgr ctrl.Manager) error { return nil }
		Expect(s.Fwk.StartManager(s.Ctx, s.Cfg, noop)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.StopManager(s.Ctx) })

		Expect(s.Client.Create(s.Ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fw-cache-env"}})).To(Succeed())
		pod := cachePod("fw-cache-env", "served", map[string]string{constants.InferenceServicePodLabelKey: "example"})
		Expect(s.Client.Create(s.Ctx, pod)).To(Succeed())
		Expect(pod.Spec.Containers[0].Env).NotTo(BeEmpty(), "the live pod carries its container environment")

		cached := &corev1.Pod{}
		Eventually(func() error {
			return s.Fwk.Manager().GetClient().Get(s.Ctx, client.ObjectKeyFromObject(pod), cached)
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed(),
			"the manager's cache never served the labeled pod")
		Expect(cached.Spec.Containers).To(HaveLen(1), "the cache keeps each container's name, image, ports and resources")
		Expect(cached.Spec.Containers[0].Env).To(BeEmpty(),
			"the manager's cache keeps the container environment; production drops it, so a controller reading it would pass here and fail in production")
	})

	ginkgo.It("the manager's client does not see a pod without the ome.io/inferenceservice label", func() {
		s, err := framework.NewSuite(&framework.Framework{})
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.Teardown() })
		noop := func(ctx context.Context, mgr ctrl.Manager) error { return nil }
		Expect(s.Fwk.StartManager(s.Ctx, s.Cfg, noop)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = s.Fwk.StopManager(s.Ctx) })

		Expect(s.Client.Create(s.Ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fw-cache-scope"}})).To(Succeed())
		unlabeled := cachePod("fw-cache-scope", "unlabeled", nil)
		Expect(s.Client.Create(s.Ctx, unlabeled)).To(Succeed())
		labeled := cachePod("fw-cache-scope", "labeled", map[string]string{constants.InferenceServicePodLabelKey: "example"})
		Expect(s.Client.Create(s.Ctx, labeled)).To(Succeed())

		// The watch delivers pods in the order they were written, so once the
		// labeled pod is in the cache the earlier unlabeled pod has either been
		// cached or filtered out by the apiserver.
		Eventually(func() error {
			return s.Fwk.Manager().GetClient().Get(s.Ctx, client.ObjectKeyFromObject(labeled), &corev1.Pod{})
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed(),
			"the manager's cache never served the labeled pod")
		err = s.Fwk.Manager().GetClient().Get(s.Ctx, client.ObjectKeyFromObject(unlabeled), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(),
			"the manager's cache holds a pod without the OME label (err=%v); production never caches it, so a controller reading it would pass here and fail in production", err)
	})
})

// cachePod is a pod with one container, enough for the apiserver to accept it.
// The container carries one environment variable, a field production never
// caches.
func cachePod(namespace, name string, labels map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "serving",
				Image: "serving:v1",
				Env:   []corev1.EnvVar{{Name: "MODEL_PATH", Value: "/models/example"}},
			}},
		},
	}
}

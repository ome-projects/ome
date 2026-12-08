package inferenceservice

import (
	"fmt"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

func waitForClusterServingRuntimeCache(runtime *v1beta1.ClusterServingRuntime) {
	ginkgo.GinkgoHelper()
	cachedRuntime := &v1beta1.ClusterServingRuntime{}
	Eventually(func() error {
		return suiteFwk.Manager().GetClient().Get(suiteCtx, client.ObjectKey{Name: runtime.Name}, cachedRuntime)
	}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
}

var _ = ginkgo.Describe("Runtime-only runtime validation", func() {
	ginkgo.BeforeEach(ensureNamespace)

	ginkgo.It("refuses a service whose runtime exceeds the shipped inheritance limit", func() {
		parent := ""
		for i := 0; i < 6; i++ {
			rt := v1beta1testing.MakeClusterServingRuntime(fmt.Sprintf("runtime-depth-%d", i)).Obj()
			if parent != "" {
				rt.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: parent}
			}
			Expect(k8sClient.Create(suiteCtx, rt)).To(Succeed())
			ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, rt) })
			waitForClusterServingRuntimeCache(rt)
			parent = rt.Name
		}
		service := v1beta1testing.MakeInferenceService("runtime-depth", "isvc-webhook").
			Runtime(parent).AutoSync(true).Engine(&v1beta1.EngineSpec{}).Obj()
		err := k8sClient.Create(suiteCtx, service)
		Expect(err).To(MatchError(ContainSubstring("max depth 5")))
	})

	ginkgo.It("accepts an enabled live-synced runtime", func() {
		runtime := v1beta1testing.MakeClusterServingRuntime("runtime-only-enabled").Obj()
		Expect(k8sClient.Create(suiteCtx, runtime)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, runtime) })
		waitForClusterServingRuntimeCache(runtime)

		isvc := v1beta1testing.MakeInferenceService("runtime-only-enabled", "isvc-webhook").
			Runtime(runtime.Name).
			Engine(&v1beta1.EngineSpec{}).
			Obj()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, isvc) })
	})

	ginkgo.It("rejects a disabled live-synced runtime", func() {
		runtime := v1beta1testing.MakeClusterServingRuntime("runtime-only-disabled").
			Disabled(true).
			Obj()
		Expect(k8sClient.Create(suiteCtx, runtime)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, runtime) })
		waitForClusterServingRuntimeCache(runtime)

		isvc := v1beta1testing.MakeInferenceService("runtime-only-disabled", "isvc-webhook").
			Runtime(runtime.Name).
			AutoSync(true).
			Engine(&v1beta1.EngineSpec{}).
			Obj()
		err := k8sClient.Create(suiteCtx, isvc)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("disabled"))
	})

	ginkgo.It("accepts a missing live-synced runtime", func() {
		isvc := v1beta1testing.MakeInferenceService("runtime-only-missing", "isvc-webhook").
			Runtime("runtime-only-missing").
			Engine(&v1beta1.EngineSpec{}).
			Obj()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, isvc) })
	})

	ginkgo.It("accepts a disabled source when autoSync is false", func() {
		runtime := v1beta1testing.MakeClusterServingRuntime("runtime-only-pinned").
			Disabled(true).
			Obj()
		Expect(k8sClient.Create(suiteCtx, runtime)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, runtime) })
		waitForClusterServingRuntimeCache(runtime)

		isvc := v1beta1testing.MakeInferenceService("runtime-only-pinned", "isvc-webhook").
			Runtime(runtime.Name).
			AutoSync(false).
			Engine(&v1beta1.EngineSpec{}).
			Obj()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, isvc) })
	})
})

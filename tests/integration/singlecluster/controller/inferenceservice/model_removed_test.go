package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"

	"sigs.k8s.io/ome/tests/integration/util"
)

// A service that names a model carries a ConfigMap (modelconfig-<service>)
// with that model's entry. The ConfigMap follows spec.model: when the
// operator removes the model and keeps the named runtime, the service goes
// on as a runtime-only service and the ConfigMap is deleted with the field.
var _ = ginkgo.Describe("InferenceService model removed", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-model-removed-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("removing spec.model deletes the model ConfigMap the service wrote", func() {
		cbm := v1beta1testing.MakeClusterBaseModel("removed-model-base").
			StorageURI("oci://n/test/b/models/o/removed-model").
			ModelFormat("safetensors").
			ModelType("llama").
			ModelArchitecture("LlamaForCausalLM").
			ModelFramework("Transformers").
			Obj()
		Expect(k8sClient.Create(suiteCtx, cbm)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, cbm) })

		csr := v1beta1testing.MakeClusterServingRuntime("removed-model-runtime").
			SupportsModelFormat("safetensors", true, 10).
			WithLastFormatArchitecture("LlamaForCausalLM").
			EngineRunner(corev1.Container{
				Name:  "ome-container",
				Image: "ghcr.io/test/runtime:test",
				Ports: []corev1.ContainerPort{{ContainerPort: 8080, Name: "http1"}},
			}).Obj()
		Expect(k8sClient.Create(suiteCtx, csr)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, csr) })

		isvc := v1beta1testing.MakeInferenceService("removed-model-isvc", ns.Name).
			Model("removed-model-base").
			Runtime("removed-model-runtime").
			DeploymentMode(constants.RawDeployment).
			Engine(&v1beta1.EngineSpec{}).Obj()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())

		key := types.NamespacedName{Name: constants.ModelConfigName(isvc.Name), Namespace: ns.Name}
		ginkgo.By("expecting the model ConfigMap with the model's entry")
		Eventually(func(g Gomega) {
			cm := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, key, cm)).To(Succeed())
			entries := unmarshalModelConfigEntries(g, cm)
			g.Expect(entries).To(HaveLen(1))
			g.Expect(entries[0].ModelName).To(Equal("removed-model-base"))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())

		ginkgo.By("removing spec.model; the named runtime keeps the service valid")
		// Retry the Get then Update on a conflict: the controller writes the
		// service's status and finalizer between the read and the write.
		Eventually(func(g Gomega) {
			got := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(isvc), got)).To(Succeed())
			got.Spec.Model = nil
			g.Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())

		ginkgo.By("expecting the model ConfigMap to be gone")
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, key, &corev1.ConfigMap{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the ConfigMap outlives the model field")
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})
})

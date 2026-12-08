package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	multimodelconfig "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/modelconfig"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"

	"sigs.k8s.io/ome/tests/integration/util"
)

// createModelAndRuntime creates a cluster model and a runtime that serves
// it, named after the stem, and removes both with the spec.
func createModelAndRuntime(stem string) (modelName, runtimeName string) {
	cbm := v1beta1testing.MakeClusterBaseModel(stem + "-base").
		StorageURI("oci://n/test/b/models/o/" + stem).
		ModelFormat("safetensors").
		ModelType("llama").
		ModelArchitecture("LlamaForCausalLM").
		ModelFramework("Transformers").
		Obj()
	Expect(k8sClient.Create(suiteCtx, cbm)).To(Succeed())
	ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, cbm) })

	csr := v1beta1testing.MakeClusterServingRuntime(stem+"-runtime").
		SupportsModelFormat("safetensors", true, 10).
		WithLastFormatArchitecture("LlamaForCausalLM").
		EngineRunner(corev1.Container{
			Name:  "ome-container",
			Image: "ghcr.io/test/runtime:test",
			Ports: []corev1.ContainerPort{{ContainerPort: 8080, Name: "http1"}},
		}).Obj()
	Expect(k8sClient.Create(suiteCtx, csr)).To(Succeed())
	ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, csr) })
	return cbm.Name, csr.Name
}

// createRawService creates a raw-deployment service of the name in the
// namespace, over the model and the runtime.
func createRawService(namespace, name, modelName, runtimeName string) *v1beta1.InferenceService {
	isvc := v1beta1testing.MakeInferenceService(name, namespace).
		Model(modelName).
		Runtime(runtimeName).
		DeploymentMode(constants.RawDeployment).
		Engine(&v1beta1.EngineSpec{}).Obj()
	Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
	return isvc
}

// A ConfigMap that already exists under a service's model ConfigMap name is
// taken over when nobody controls it: it gets the service's controller
// reference and the model's entry, and keeps its other keys. One another
// controller holds is left as it is, an event on the service names that
// controller, and the service runs on without a model ConfigMap.
var _ = ginkgo.Describe("InferenceService model ConfigMap adoption", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-model-adoption-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("takes over a ConfigMap nobody controls and keeps its other keys", func() {
		modelName, runtimeName := createModelAndRuntime("adopted-model")
		handMade := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: constants.ModelConfigName("adopting-isvc"), Namespace: ns.Name},
			Data:       map[string]string{"notes": "written by hand"},
		}
		Expect(k8sClient.Create(suiteCtx, handMade)).To(Succeed())
		isvc := createRawService(ns.Name, "adopting-isvc", modelName, runtimeName)

		Eventually(func(g Gomega) {
			cm := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(handMade), cm)).To(Succeed())
			g.Expect(cm.UID).To(Equal(handMade.UID), "the ConfigMap is taken over, not replaced")
			g.Expect(metav1.IsControlledBy(cm, isvc)).To(BeTrue(), "the service is not the ConfigMap's controller")
			g.Expect(cm.Data).To(HaveKeyWithValue("notes", "written by hand"))
			entries := unmarshalModelConfigEntries(g, cm)
			g.Expect(entries).To(HaveLen(1))
			g.Expect(entries[0].ModelName).To(Equal(modelName))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("leaves a ConfigMap another controller holds, says so in an event and runs on", func() {
		modelName, runtimeName := createModelAndRuntime("refused-model")
		app := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "other-app", Namespace: ns.Name},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other-app"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "other-app"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ghcr.io/test/app:test"}}},
				},
			},
		}
		Expect(k8sClient.Create(suiteCtx, app)).To(Succeed())
		held := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      constants.ModelConfigName("refused-isvc"),
				Namespace: ns.Name,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "Deployment", Name: app.Name, UID: app.UID, Controller: ptr.To(true),
				}},
			},
			Data: map[string]string{"notes": "the app's"},
		}
		Expect(k8sClient.Create(suiteCtx, held)).To(Succeed())
		isvc := createRawService(ns.Name, "refused-isvc", modelName, runtimeName)

		ginkgo.By("expecting the event that names the controller")
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name), client.MatchingFields{
				"involvedObject.name": isvc.Name, "reason": multimodelconfig.ModelConfigNotAdoptedReason,
			})).To(Succeed())
			g.Expect(events.Items).NotTo(BeEmpty())
			g.Expect(events.Items[0].Type).To(Equal(corev1.EventTypeWarning))
			g.Expect(events.Items[0].Message).To(ContainSubstring("Deployment " + app.Name + " controls it"))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())

		ginkgo.By("expecting the service to run on: its engine Deployment appears")
		Eventually(func(g Gomega) {
			engine := &appsv1.Deployment{}
			g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Name: isvc.Name + "-engine", Namespace: ns.Name}, engine)).To(Succeed())
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())

		ginkgo.By("expecting the ConfigMap as it was")
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(held), cm)).To(Succeed())
		Expect(cm.OwnerReferences).To(HaveLen(1))
		Expect(cm.OwnerReferences[0].UID).To(Equal(app.UID))
		Expect(cm.Data).To(Equal(map[string]string{"notes": "the app's"}))

		ginkgo.By("deleting the ConfigMap; the service's next pass writes its own")
		Expect(k8sClient.Delete(suiteCtx, held)).To(Succeed())
		// Another controller's ConfigMap does not reach the service's watch,
		// so a change to the service brings the pass that writes the ConfigMap.
		Eventually(func(g Gomega) {
			got := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(isvc), got)).To(Succeed())
			if got.Annotations == nil {
				got.Annotations = map[string]string{}
			}
			got.Annotations["test.ome.io/model-config-freed"] = "true"
			g.Expect(k8sClient.Update(suiteCtx, got)).To(Succeed())
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			own := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(held), own)).To(Succeed())
			g.Expect(own.UID).NotTo(Equal(held.UID))
			g.Expect(metav1.IsControlledBy(own, isvc)).To(BeTrue())
			entries := unmarshalModelConfigEntries(g, own)
			g.Expect(entries).To(HaveLen(1))
			g.Expect(entries[0].ModelName).To(Equal(modelName))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})
})

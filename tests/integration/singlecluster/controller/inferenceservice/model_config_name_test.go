package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"

	"sigs.k8s.io/ome/tests/integration/util"
)

// A service's model ConfigMap is named after the whole service name. Two
// services whose names share a long tail each keep a ConfigMap of their own,
// controlled by its service and holding its model.
var _ = ginkgo.Describe("InferenceService model ConfigMap name", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-model-name-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("gives two services whose names share a long tail a ConfigMap each", func() {
		blueModel, blueRuntime := createModelAndRuntime("blue-tail-model")
		greenModel, greenRuntime := createModelAndRuntime("green-tail-model")
		blue := createRawService(ns.Name, "blue-llama-70b-instruct-chat-v2", blueModel, blueRuntime)
		green := createRawService(ns.Name, "green-llama-70b-instruct-chat-v2", greenModel, greenRuntime)

		for isvc, modelName := range map[*v1beta1.InferenceService]string{blue: blueModel, green: greenModel} {
			Eventually(func(g Gomega) {
				cm := &corev1.ConfigMap{}
				key := types.NamespacedName{Name: constants.ModelConfigName(isvc.Name), Namespace: ns.Name}
				g.Expect(k8sClient.Get(suiteCtx, key, cm)).To(Succeed())
				g.Expect(cm.Name).To(HaveSuffix(isvc.Name), "the ConfigMap is not named after the whole service name")
				g.Expect(metav1.IsControlledBy(cm, isvc)).To(BeTrue(), "the service is not the ConfigMap's controller")
				entries := unmarshalModelConfigEntries(g, cm)
				g.Expect(entries).To(HaveLen(1))
				g.Expect(entries[0].ModelName).To(Equal(modelName))
			}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		}
	})
})

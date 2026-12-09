package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A prefill/decode service of 2 engines and 1 decoder whose decoder is later
// removed from the spec. No InferenceReplica controller runs in this suite,
// so the specs write each replica's counters themselves.
var _ = ginkgo.Describe("InferenceService status of a Component removed from the spec", ginkgo.Ordered, func() {
	const name = "removed-dec"
	var ns *corev1.Namespace
	var isvcKey, engineKey, decoderKey types.NamespacedName

	reportReplicaCounters := func(key types.NamespacedName, replicas int32) {
		Eventually(func(g Gomega) {
			ir := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, key, ir)).To(Succeed())
			ir.Status.ObservedGeneration = ir.Generation
			ir.Status.Replicas = replicas
			ir.Status.ReadyReplicas = replicas
			ir.Status.ServingReplicas = replicas
			ir.Status.AvailableReplicas = replicas
			ir.Status.UpdatedReplicas = replicas
			ir.Status.UpdatedReadyReplicas = replicas
			ir.Status.CurrentRevision = key.Name + "-v1"
			ir.Status.UpdateRevision = ir.Status.CurrentRevision
			g.Expect(k8sClient.Status().Update(suiteCtx, ir)).To(Succeed())
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-removed-")
		Expect(err).NotTo(HaveOccurred())

		cbm := v1beta1testing.MakeClusterBaseModel(name + "-model").
			StorageURI("oci://n/test/b/models/o/" + name).
			ModelFormat("safetensors").
			ModelArchitecture("LlamaForCausalLM").
			ModelFramework("Transformers").Obj()
		Expect(k8sClient.Create(suiteCtx, cbm)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, cbm) })

		port := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
		csr := v1beta1testing.MakeClusterServingRuntime(name+"-runtime").
			SupportsModelFormat("safetensors", true, 10).
			WithLastFormatArchitecture("LlamaForCausalLM").
			EngineRunner(corev1.Container{Name: constants.MainContainerName, Image: "example.com/runtime:engine", Ports: port}).
			DecoderRunner(corev1.Container{Name: constants.MainContainerName, Image: "example.com/runtime:decoder", Ports: port}).Obj()
		Expect(k8sClient.Create(suiteCtx, csr)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, csr) })

		engines, decoders := 2, 1
		none := &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}
		isvc := v1beta1testing.MakeInferenceService(name, ns.Name).
			Model(cbm.Name).
			Runtime(csr.Name).
			Engine(&v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &engines, Autoscaler: none}}).
			Decoder(&v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &decoders, Autoscaler: none}}).Obj()
		omeNativeMode := constants.OMENative
		isvc.Spec.DeploymentMode = &omeNativeMode
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())

		isvcKey = types.NamespacedName{Namespace: ns.Name, Name: name}
		engineKey = types.NamespacedName{Namespace: ns.Name, Name: name + "-engine"}
		decoderKey = types.NamespacedName{Namespace: ns.Name, Name: name + "-decoder"}
	})
	ginkgo.AfterAll(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("reports both Components' lifecycle while both are declared", func() {
		reportReplicaCounters(engineKey, 2)
		reportReplicaCounters(decoderKey, 1)
		Eventually(func(g Gomega) {
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, isvcKey, isvc)).To(Succeed())
			g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil(), "2 of 2 engines serve")
			g.Expect(isvc.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(BeNil(), "1 of 1 decoders serve")
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("drops the decoder's status entry when the decoder leaves the spec", func() {
		updateInferenceService(isvcKey, func(isvc *v1beta1.InferenceService) { isvc.Spec.Decoder = nil })
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, decoderKey, &v1beta1.InferenceReplica{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the decoder's replica is removed, got %v", err)
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, isvcKey, isvc)).To(Succeed())
			g.Expect(isvc.Status.Components).NotTo(HaveKey(v1beta1.DecoderComponent), "a removed decoder keeps no status entry")
			g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil(), "the engine keeps its lifecycle")
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})
})

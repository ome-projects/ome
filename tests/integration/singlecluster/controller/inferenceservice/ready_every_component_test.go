package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	knapis "knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A prefill/decode service of 12 engines and 8 decoders. No InferenceReplica
// controller runs in this suite, so the specs write each replica's counters
// themselves and read what the service derives from them. The seeded ingress
// config disables ingress creation, so the route reads up from the first pass
// and the service's Ready follows its Components alone.
var _ = ginkgo.Describe("InferenceService Ready waits for every declared Component", ginkgo.Ordered, func() {
	const name = "ready-pd"
	var ns *corev1.Namespace
	var isvcKey, engineKey, decoderKey types.NamespacedName

	// reportReplicaCounters reports a replica of the given size with the given
	// number of Instances serving; the rest never came up. The first call waits
	// for the service's first pass, which follows the model becoming Ready.
	reportReplicaCounters := func(key types.NamespacedName, replicas, serving int32) {
		Eventually(func(g Gomega) {
			ir := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, key, ir)).To(Succeed())
			ir.Status.ObservedGeneration = ir.Generation
			ir.Status.Replicas = replicas
			ir.Status.ReadyReplicas = serving
			ir.Status.ServingReplicas = serving
			ir.Status.AvailableReplicas = serving
			ir.Status.UpdatedReplicas = replicas
			ir.Status.UpdatedReadyReplicas = serving
			ir.Status.CurrentRevision = key.Name + "-v1"
			ir.Status.UpdateRevision = ir.Status.CurrentRevision
			g.Expect(k8sClient.Status().Update(suiteCtx, ir)).To(Succeed())
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-ready-")
		Expect(err).NotTo(HaveOccurred())

		cbm := v1beta1testing.MakeClusterBaseModel("ready-pd-model").
			StorageURI("oci://n/test/b/models/o/ready-pd").
			ModelFormat("safetensors").
			ModelArchitecture("LlamaForCausalLM").
			ModelFramework("Transformers").Obj()
		Expect(k8sClient.Create(suiteCtx, cbm)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, cbm) })

		port := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
		csr := v1beta1testing.MakeClusterServingRuntime("ready-pd-runtime").
			SupportsModelFormat("safetensors", true, 10).
			WithLastFormatArchitecture("LlamaForCausalLM").
			EngineRunner(corev1.Container{Name: constants.MainContainerName, Image: "example.com/runtime:engine", Ports: port}).
			DecoderRunner(corev1.Container{Name: constants.MainContainerName, Image: "example.com/runtime:decoder", Ports: port}).Obj()
		Expect(k8sClient.Create(suiteCtx, csr)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, csr) })

		engines, decoders := 12, 8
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

	expectReadyHeldByTheDecoder := func() {
		Eventually(func(g Gomega) {
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, isvcKey, isvc)).To(Succeed())
			g.Expect(isvc.Status.IsConditionReady(v1beta1.IngressReady)).To(BeTrue(), "ingress creation is disabled, so the route reads up")
			g.Expect(isvc.Status.IsConditionReady(v1beta1.EngineReady)).To(BeTrue(), "12 of 12 engines serve")
			decoder := isvc.Status.GetCondition(v1beta1.DecoderReady)
			g.Expect(decoder).NotTo(BeNil())
			g.Expect(decoder.Status).To(Equal(corev1.ConditionFalse), "0 of 8 decoders serve")
			ready := isvc.Status.GetCondition(knapis.ConditionReady)
			g.Expect(ready).NotTo(BeNil())
			g.Expect(ready.Status).To(Equal(corev1.ConditionFalse), "the service cannot answer a request without a decoder")
			g.Expect(ready.Reason).To(Equal(decoder.Reason), "Ready names the Component it waits on")
			g.Expect(ready.Message).To(Equal(decoder.Message))
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}

	ginkgo.It("is not Ready while the engines serve and no decoder does", func() {
		reportReplicaCounters(engineKey, 12, 12)
		reportReplicaCounters(decoderKey, 8, 0)
		expectReadyHeldByTheDecoder()
	})

	ginkgo.It("reads Ready once the decoders serve", func() {
		reportReplicaCounters(decoderKey, 8, 8)
		Eventually(func(g Gomega) {
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, isvcKey, isvc)).To(Succeed())
			g.Expect(isvc.Status.IsConditionReady(v1beta1.DecoderReady)).To(BeTrue(), "8 of 8 decoders serve")
			g.Expect(isvc.Status.IsReady()).To(BeTrue(), "every declared Component serves and the route is up")
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("loses Ready when the decoders stop serving, and stops waiting on a decoder removed from the spec", func() {
		reportReplicaCounters(decoderKey, 8, 0)
		expectReadyHeldByTheDecoder()

		updateInferenceService(isvcKey, func(isvc *v1beta1.InferenceService) { isvc.Spec.Decoder = nil })
		Eventually(func(g Gomega) {
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, isvcKey, isvc)).To(Succeed())
			g.Expect(isvc.Status.GetCondition(v1beta1.DecoderReady)).To(BeNil(), "a removed decoder takes its condition with it")
			g.Expect(isvc.Status.IsReady()).To(BeTrue(), "Ready is read again from the ingress and the engine")
			err := k8sClient.Get(suiteCtx, decoderKey, &v1beta1.InferenceReplica{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the decoder's replica is removed, got %v", err)
		}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})
})

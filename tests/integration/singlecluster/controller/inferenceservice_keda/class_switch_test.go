package inferenceservicekeda

import (
	"context"
	"fmt"
	"slices"
	"strings"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"

	"sigs.k8s.io/ome/tests/integration/util"
)

var _ = ginkgo.Describe("Switching a component between an OME HPA and a KEDA ScaledObject", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		kedaOperator.paused.Store(false)
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "keda-switch-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		kedaOperator.paused.Store(false)
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("runs KEDA's real webhook, which refuses a ScaledObject for a workload another HPA scales unless it names that HPA", func() {
		target := autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "web"}
		Expect(k8sClient.Create(suiteCtx, &autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "plain-hpa"},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: target, MaxReplicas: 3},
		})).To(Succeed())

		plain := webhookProbeScaledObject(ns.Name, target.Name, nil, "")
		err := k8sClient.Create(suiteCtx, plain)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("is already managed by the hpa 'plain-hpa'"))

		unnamed := webhookProbeScaledObject(ns.Name, target.Name, transferAnnotation(), "")
		err = k8sClient.Create(suiteCtx, unnamed)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("must be specified by name"))

		Expect(k8sClient.Create(suiteCtx, webhookProbeScaledObject(ns.Name, target.Name, transferAnnotation(), "plain-hpa"))).To(Succeed())
	})

	ginkgo.It("hands the HPA to KEDA in place, survives restarts and reconciles, and removes KEDA's objects before switching back", func() {
		fixture := createSwitchFixture(ns.Name, "lifecycle", constants.OMENative, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		ir := expectIR(fixture)
		working := expectHPAControlledBy(fixture, "InferenceReplica", ir.Name, ir.UID)

		ginkgo.By("switching to KEDA while KEDA's operator is paused")
		kedaOperator.paused.Store(true)
		updateAutoscaler(fixture, kedaAutoscaler())
		so := expectScaledObject(fixture)
		Expect(so.Annotations).To(HaveKeyWithValue(kedav1.ScaledObjectTransferHpaOwnershipAnnotation, "true"))
		Expect(so.Spec.Advanced).NotTo(BeNil())
		Expect(so.Spec.Advanced.HorizontalPodAutoscalerConfig).NotTo(BeNil())
		Expect(so.Spec.Advanced.HorizontalPodAutoscalerConfig.Name).To(Equal(fixture.scalerName))
		expectSwitched(fixture, metav1.ConditionFalse, v1beta1.AutoscalerSwitchedReasonWaitingForKEDA)
		expectHPAKept(fixture, working)
		expectNoComponentErrors(fixture)

		ginkgo.By("restarting OME's controller before KEDA takes the HPA over")
		recorded := restartManager(fixture, nil)
		expectHPAKept(fixture, working)
		Expect(scaledObjectGeneration(fixture)).To(Equal(so.Generation), "the restarted controller leaves the ScaledObject as it was")

		ginkgo.By("letting KEDA take the HPA over")
		kedaOperator.paused.Store(false)
		taken := expectHPAControlledBy(fixture, "ScaledObject", so.Name, so.UID)
		Expect(taken.UID).To(Equal(working.UID), "KEDA reuses the HPA OME created")
		expectSwitched(fixture, metav1.ConditionTrue, v1beta1.AutoscalerSwitchedReasonHPAControlledByKEDA)

		ginkgo.By("reconciling again and restarting once the switch is complete")
		for i := 0; i < 3; i++ {
			nudge(fixture, fmt.Sprintf("%d", i))
		}
		expectNoComponentErrorsBeyond(fixture, recorded)
		recorded = restartManager(fixture, nil)
		Consistently(func(g Gomega) {
			hpa := getHPA(g, fixture)
			g.Expect(hpa.UID).To(Equal(working.UID))
			g.Expect(metav1.GetControllerOf(hpa).UID).To(Equal(so.UID))
			g.Expect(scaledObjectGenerationG(g, fixture)).To(Equal(so.Generation))
		}).WithTimeout(util.ShortTimeout / 2).WithPolling(util.PollInterval).Should(Succeed())
		expectSwitched(fixture, metav1.ConditionTrue, v1beta1.AutoscalerSwitchedReasonHPAControlledByKEDA)
		expectNoComponentErrorsBeyond(fixture, recorded)

		ginkgo.By("switching back to an HPA while KEDA's operator is paused")
		kedaOperator.paused.Store(true)
		updateAutoscaler(fixture, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		Eventually(func(g Gomega) {
			live := &kedav1.ScaledObject{}
			g.Expect(k8sClient.Get(suiteCtx, soKey(fixture), live)).To(Succeed())
			g.Expect(live.DeletionTimestamp).NotTo(BeNil(), "OME deleted the ScaledObject; KEDA's finalizer holds it")
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		expectSwitched(fixture, metav1.ConditionFalse, v1beta1.AutoscalerSwitchedReasonWaitingForScaledObjectDeletion)
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(suiteCtx, hpaKey(fixture), &autoscalingv2.HorizontalPodAutoscaler{}))
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(BeTrue(), "OME deletes the HPA KEDA took over")
		Consistently(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, hpaKey(fixture), &autoscalingv2.HorizontalPodAutoscaler{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "OME deleted KEDA's HPA and creates its own only after the ScaledObject is gone, got %v", err)
		}).WithTimeout(util.ShortTimeout / 3).WithPolling(util.PollInterval).Should(Succeed())

		ginkgo.By("letting KEDA finish deleting the ScaledObject")
		kedaOperator.paused.Store(false)
		replacement := expectHPAControlledBy(fixture, "InferenceReplica", ir.Name, ir.UID)
		Expect(replacement.UID).NotTo(Equal(working.UID), "OME creates its own HPA instead of reusing KEDA's")
		expectScaledObjectGone(fixture)
		expectSwitched(fixture, metav1.ConditionTrue, v1beta1.AutoscalerSwitchedReasonScaledObjectRemoved)
	})

	ginkgo.It("hands a RawDeployment HPA to KEDA in place and back", func() {
		fixture := createSwitchFixture(ns.Name, "raw", constants.RawDeployment, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		working := expectHPAControlledBy(fixture, "InferenceService", fixture.isvc.Name, fixture.isvc.UID)
		Expect(working.Spec.ScaleTargetRef.Kind).To(Equal("Deployment"))

		updateAutoscaler(fixture, kedaAutoscaler())
		so := expectScaledObject(fixture)
		Expect(so.Annotations).To(HaveKeyWithValue(kedav1.ScaledObjectTransferHpaOwnershipAnnotation, "true"))
		taken := expectHPAControlledBy(fixture, "ScaledObject", so.Name, so.UID)
		Expect(taken.UID).To(Equal(working.UID), "KEDA reuses the HPA OME created")
		Expect(taken.Spec.ScaleTargetRef.Kind).To(Equal("Deployment"))
		expectSwitched(fixture, metav1.ConditionTrue, v1beta1.AutoscalerSwitchedReasonHPAControlledByKEDA)

		updateAutoscaler(fixture, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		replacement := expectHPAControlledBy(fixture, "InferenceService", fixture.isvc.Name, fixture.isvc.UID)
		Expect(replacement.UID).NotTo(Equal(working.UID))
		expectScaledObjectGone(fixture)
		expectSwitched(fixture, metav1.ConditionTrue, v1beta1.AutoscalerSwitchedReasonScaledObjectRemoved)
		expectNoComponentErrors(fixture)
	})

	ginkgo.It("keeps its HPA when KEDA refuses the ScaledObject because another HPA scales the workload", func() {
		fixture := createSwitchFixture(ns.Name, "foreign-hpa", constants.OMENative, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		ir := expectIR(fixture)
		working := expectHPAControlledBy(fixture, "InferenceReplica", ir.Name, ir.UID)
		Expect(k8sClient.Create(suiteCtx, &autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "operator-hpa"},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				ScaleTargetRef: working.Spec.ScaleTargetRef,
				MaxReplicas:    3,
			},
		})).To(Succeed())

		updateAutoscaler(fixture, kedaAutoscaler())
		expectComponentError(fixture, "existing hpa 'operator-hpa'")
		Consistently(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, soKey(fixture), &kedav1.ScaledObject{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "KEDA admitted the ScaledObject: %v", err)
		}).WithTimeout(util.ShortTimeout / 3).WithPolling(util.PollInterval).Should(Succeed())
		expectHPAKept(fixture, working)
	})

	ginkgo.It("refuses to switch when an HPA it does not control carries the component's name", func() {
		irName := "foreign-owner-isvc-engine"
		Expect(k8sClient.Create(suiteCtx, &autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: irName},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceReplica", Name: irName},
				MaxReplicas:    3,
			},
		})).To(Succeed())
		foreign := &autoscalingv2.HorizontalPodAutoscaler{}
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: irName}, foreign)).To(Succeed())

		fixture := createSwitchFixture(ns.Name, "foreign-owner", constants.OMENative, kedaAutoscaler())
		Expect(fixture.scalerName).To(Equal(irName))
		expectComponentError(fixture, "not controlled by expected owner")
		Consistently(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(suiteCtx, soKey(fixture), &kedav1.ScaledObject{}))).To(BeTrue())
			hpa := getHPA(g, fixture)
			g.Expect(hpa.UID).To(Equal(foreign.UID))
			g.Expect(hpa.ResourceVersion).To(Equal(foreign.ResourceVersion))
		}).WithTimeout(util.ShortTimeout / 3).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("replaces, rather than hands over, an HPA that scales a different target", func() {
		fixture := createSwitchFixture(ns.Name, "stale-target", constants.OMENative, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		ir := expectIR(fixture)
		stale := expectHPAControlledBy(fixture, "InferenceReplica", ir.Name, ir.UID)
		expectNoComponentErrors(fixture)

		ginkgo.By("with OME stopped, pointing its HPA at another workload, as a leftover from an earlier deployment mode would, and switching to KEDA")
		recorded := restartManager(fixture, func() {
			Eventually(func() error {
				live := &autoscalingv2.HorizontalPodAutoscaler{}
				if err := k8sClient.Get(suiteCtx, hpaKey(fixture), live); err != nil {
					return err
				}
				live.Spec.ScaleTargetRef = autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: fixture.scalerName}
				return k8sClient.Update(suiteCtx, live)
			}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
			updateAutoscaler(fixture, kedaAutoscaler())
		})

		so := expectScaledObject(fixture)
		Expect(so.Annotations).NotTo(HaveKey(kedav1.ScaledObjectTransferHpaOwnershipAnnotation))
		Eventually(func(g Gomega) {
			live := &autoscalingv2.HorizontalPodAutoscaler{}
			err := k8sClient.Get(suiteCtx, hpaKey(fixture), live)
			g.Expect(apierrors.IsNotFound(err) || live.UID != stale.UID).To(BeTrue(), "the HPA for another target is deleted")
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		expectNoComponentErrorsBeyond(fixture, recorded)
	})

	ginkgo.It("keeps KEDA scaling when the replacement HPA is invalid", func() {
		fixture := createSwitchFixture(ns.Name, "invalid-hpa", constants.OMENative, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})
		ir := expectIR(fixture)
		working := expectHPAControlledBy(fixture, "InferenceReplica", ir.Name, ir.UID)
		updateAutoscaler(fixture, kedaAutoscaler())
		so := expectScaledObject(fixture)
		expectHPAControlledBy(fixture, "ScaledObject", so.Name, so.UID)

		ginkgo.By("switching back to an HPA whose metric the API server rejects")
		updateAutoscaler(fixture, &v1beta1.ComponentAutoscaler{
			Class: v1beta1.AutoscalerHPA,
			HPA: &v1beta1.HPAAutoscaler{Metrics: []autoscalingv2.MetricSpec{{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name:   corev1.ResourceCPU,
					Target: autoscalingv2.MetricTarget{Type: autoscalingv2.UtilizationMetricType},
				},
			}}},
		})
		expectComponentError(fixture, "validate the replacement HPA")
		Consistently(func(g Gomega) {
			live := &kedav1.ScaledObject{}
			g.Expect(k8sClient.Get(suiteCtx, soKey(fixture), live)).To(Succeed())
			g.Expect(live.DeletionTimestamp).To(BeNil())
			hpa := getHPA(g, fixture)
			g.Expect(hpa.UID).To(Equal(working.UID))
			g.Expect(metav1.GetControllerOf(hpa).UID).To(Equal(so.UID))
		}).WithTimeout(util.ShortTimeout / 3).WithPolling(util.PollInterval).Should(Succeed())
	})
})

type switchFixture struct {
	isvc *v1beta1.InferenceService
	// scalerName names the engine's HPA and InferenceReplica (OMENative) or
	// Deployment (RawDeployment).
	scalerName string
}

// createSwitchFixture creates a ClusterBaseModel + ClusterServingRuntime +
// InferenceService whose engine runs the given autoscaler in the given
// deployment mode.
func createSwitchFixture(namespace, prefix string, mode constants.DeploymentModeType, autoscaler *v1beta1.ComponentAutoscaler) switchFixture {
	modelName := prefix + "-model"
	runtimeName := prefix + "-runtime"
	isvcName := prefix + "-isvc"

	model := v1beta1testing.MakeClusterBaseModel(modelName).
		StorageURI("oci://n/example/b/models/o/" + prefix).
		ModelFormat("safetensors").
		ModelArchitecture("LlamaForCausalLM").
		ModelFramework("Transformers").Obj()
	Expect(k8sClient.Create(suiteCtx, model)).To(Succeed())
	ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, model) })

	runtime := v1beta1testing.MakeClusterServingRuntime(runtimeName).
		SupportsModelFormat("safetensors", true, 10).
		WithLastFormatArchitecture("LlamaForCausalLM").
		EngineConfig(&v1beta1.EngineSpec{
			Runner: &v1beta1.RunnerSpec{
				Container: corev1.Container{
					Name:  constants.MainContainerName,
					Image: "example.com/runtime:test",
					Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
				},
			},
		}).Obj()
	Expect(k8sClient.Create(suiteCtx, runtime)).To(Succeed())
	ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, runtime) })

	isvc := v1beta1testing.MakeInferenceService(isvcName, namespace).
		Model(modelName).
		Runtime(runtimeName).
		Engine(&v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
				MinReplicas: ptr.To(1),
				MaxReplicas: 3,
				Autoscaler:  autoscaler.DeepCopy(),
			},
		}).Obj()
	isvc.Spec.DeploymentMode = &mode
	Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
	return switchFixture{isvc: isvc, scalerName: isvcName + "-engine"}
}

func kedaAutoscaler() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerKEDA,
		Keda: &v1beta1.KedaAutoscaler{
			Triggers: []kedav1.ScaleTriggers{{
				Type: "prometheus",
				Metadata: map[string]string{
					"serverAddress": "https://metrics.example.com",
					"query":         "requests_in_flight",
					"threshold":     "5",
				},
			}},
		},
	}
}

func transferAnnotation() map[string]string {
	return map[string]string{kedav1.ScaledObjectTransferHpaOwnershipAnnotation: "true"}
}

// webhookProbeScaledObject is a ScaledObject for a Deployment, used to probe
// KEDA's webhook directly.
func webhookProbeScaledObject(namespace, deployment string, annotations map[string]string, hpaName string) *kedav1.ScaledObject {
	so := &kedav1.ScaledObject{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: deployment + "-so", Annotations: annotations},
		Spec: kedav1.ScaledObjectSpec{
			ScaleTargetRef: &kedav1.ScaleTarget{APIVersion: "apps/v1", Kind: "Deployment", Name: deployment},
			Triggers:       kedaAutoscaler().Keda.Triggers,
		},
	}
	if hpaName != "" {
		so.Spec.Advanced = &kedav1.AdvancedConfig{HorizontalPodAutoscalerConfig: &kedav1.HorizontalPodAutoscalerConfig{Name: hpaName}}
	}
	return so
}

func hpaKey(fixture switchFixture) types.NamespacedName {
	return types.NamespacedName{Namespace: fixture.isvc.Namespace, Name: fixture.scalerName}
}

func soKey(fixture switchFixture) types.NamespacedName {
	return types.NamespacedName{Namespace: fixture.isvc.Namespace, Name: isvcutils.GetScaledObjectName(fixture.scalerName)}
}

func expectIR(fixture switchFixture) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{}
	Eventually(func() error {
		return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: fixture.isvc.Namespace, Name: fixture.scalerName}, ir)
	}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	return ir
}

func getHPA(g Gomega, fixture switchFixture) *autoscalingv2.HorizontalPodAutoscaler {
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	g.Expect(k8sClient.Get(suiteCtx, hpaKey(fixture), hpa)).To(Succeed())
	return hpa
}

// expectHPAControlledBy waits until the HPA named after the component has the
// given controller and returns it.
func expectHPAControlledBy(fixture switchFixture, kind, name string, uid types.UID) *autoscalingv2.HorizontalPodAutoscaler {
	var hpa *autoscalingv2.HorizontalPodAutoscaler
	Eventually(func(g Gomega) {
		hpa = getHPA(g, fixture)
		controller := metav1.GetControllerOf(hpa)
		g.Expect(controller).NotTo(BeNil())
		g.Expect(controller.Kind).To(Equal(kind))
		g.Expect(controller.Name).To(Equal(name))
		g.Expect(controller.UID).To(Equal(uid))
	}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
	return hpa
}

// expectHPAKept asserts the HPA stays the object OME created, under the same
// controller and unwritten.
func expectHPAKept(fixture switchFixture, working *autoscalingv2.HorizontalPodAutoscaler) {
	Consistently(func(g Gomega) {
		hpa := getHPA(g, fixture)
		g.Expect(hpa.UID).To(Equal(working.UID))
		g.Expect(hpa.ResourceVersion).To(Equal(working.ResourceVersion), "OME does not write the HPA it hands over")
		g.Expect(metav1.GetControllerOf(hpa).UID).To(Equal(metav1.GetControllerOf(working).UID))
	}).WithTimeout(util.ShortTimeout / 3).WithPolling(util.PollInterval).Should(Succeed())
}

func expectScaledObject(fixture switchFixture) *kedav1.ScaledObject {
	so := &kedav1.ScaledObject{}
	Eventually(func() error {
		return k8sClient.Get(suiteCtx, soKey(fixture), so)
	}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	return so
}

func expectScaledObjectGone(fixture switchFixture) {
	Eventually(func() bool {
		return apierrors.IsNotFound(k8sClient.Get(suiteCtx, soKey(fixture), &kedav1.ScaledObject{}))
	}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(BeTrue())
}

func scaledObjectGeneration(fixture switchFixture) int64 {
	so := &kedav1.ScaledObject{}
	Expect(k8sClient.Get(suiteCtx, soKey(fixture), so)).To(Succeed())
	return so.Generation
}

func scaledObjectGenerationG(g Gomega, fixture switchFixture) int64 {
	so := &kedav1.ScaledObject{}
	g.Expect(k8sClient.Get(suiteCtx, soKey(fixture), so)).To(Succeed())
	return so.Generation
}

// expectSwitched waits until the engine's AutoscalerSwitched condition has the
// given status and reason.
func expectSwitched(fixture switchFixture, status metav1.ConditionStatus, reason string) {
	Eventually(func(g Gomega) {
		latest := &v1beta1.InferenceService{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(fixture.isvc), latest)).To(Succeed())
		component, ok := latest.Status.Components[v1beta1.EngineComponent]
		g.Expect(ok).To(BeTrue())
		g.Expect(component.Autoscaler).NotTo(BeNil())
		cond := meta.FindStatusCondition(component.Autoscaler.Conditions, v1beta1.AutoscalerSwitchedCondition)
		g.Expect(cond).NotTo(BeNil())
		g.Expect(cond.Status).To(Equal(status))
		g.Expect(cond.Reason).To(Equal(reason))
	}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
}

func updateAutoscaler(fixture switchFixture, autoscaler *v1beta1.ComponentAutoscaler) {
	Eventually(func() error {
		latest := &v1beta1.InferenceService{}
		if err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(fixture.isvc), latest); err != nil {
			return err
		}
		latest.Spec.Engine.ComponentExtensionSpec.Autoscaler = autoscaler.DeepCopy()
		return k8sClient.Update(suiteCtx, latest)
	}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
}

// nudge changes a declared engine annotation, which forces a full reconcile
// and reaches the runner template, and waits until the reconcile reaches the
// InferenceReplica. A service annotation would stay off the template, so the
// wait could not read it.
func nudge(fixture switchFixture, value string) {
	const key = "example.com/keda-switch-nudge"
	Eventually(func() error {
		latest := &v1beta1.InferenceService{}
		if err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(fixture.isvc), latest); err != nil {
			return err
		}
		if latest.Spec.Engine.Annotations == nil {
			latest.Spec.Engine.Annotations = map[string]string{}
		}
		latest.Spec.Engine.Annotations[key] = value
		return k8sClient.Update(suiteCtx, latest)
	}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
	Eventually(func(g Gomega) {
		ir := &v1beta1.InferenceReplica{}
		g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: fixture.isvc.Namespace, Name: fixture.scalerName}, ir)).To(Succeed())
		g.Expect(ir.Spec.Runners).NotTo(BeEmpty())
		g.Expect(ir.Spec.Runners[0].Template.Annotations).To(HaveKeyWithValue(key, value))
	}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
}

// restartManager stops OME's controller, runs whileStopped, and starts a new
// one. It returns the component errors recorded before the new one starts: a
// stop cuts the reconcile in flight short, and OME reports that as an error.
func restartManager(fixture switchFixture, whileStopped func()) map[types.UID]string {
	Expect(suiteFwk.StopManager(context.Background())).To(Succeed())
	if whileStopped != nil {
		whileStopped()
	}
	recorded := componentErrors(Default, fixture)
	Expect(suiteFwk.StartManager(suiteCtx, suiteCfg, setupManager)).To(Succeed())
	return recorded
}

// componentErrors returns the ComponentReconcileError events recorded on the
// fixture's InferenceService, by event UID.
func componentErrors(g Gomega, fixture switchFixture) map[types.UID]string {
	events := &corev1.EventList{}
	g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(fixture.isvc.Namespace))).To(Succeed())
	found := map[types.UID]string{}
	for _, event := range events.Items {
		if event.InvolvedObject.Name == fixture.isvc.Name && event.Reason == "ComponentReconcileError" {
			found[event.UID] = event.Message
		}
	}
	return found
}

// messagesOf returns the messages of the given events, sorted.
func messagesOf(events map[types.UID]string) []string {
	messages := make([]string, 0, len(events))
	for _, message := range events {
		messages = append(messages, message)
	}
	slices.Sort(messages)
	return messages
}

func expectComponentError(fixture switchFixture, substring string) {
	Eventually(func(g Gomega) {
		g.Expect(strings.Join(messagesOf(componentErrors(g, fixture)), "\n")).To(ContainSubstring(substring))
	}).WithTimeout(util.LongTimeout).WithPolling(util.PollInterval).Should(Succeed())
}

// expectNoComponentErrors asserts that OME has recorded no component error on
// the fixture's InferenceService.
func expectNoComponentErrors(fixture switchFixture) {
	expectNoComponentErrorsBeyond(fixture, nil)
}

// expectNoComponentErrorsBeyond asserts that OME has recorded no component
// error on the fixture's InferenceService other than the given ones.
func expectNoComponentErrorsBeyond(fixture switchFixture, recorded map[types.UID]string) {
	Consistently(func(g Gomega) {
		fresh := componentErrors(g, fixture)
		for uid := range recorded {
			delete(fresh, uid)
		}
		g.Expect(messagesOf(fresh)).To(BeEmpty())
	}).WithTimeout(util.ShortTimeout / 5).WithPolling(util.PollInterval).Should(Succeed())
}

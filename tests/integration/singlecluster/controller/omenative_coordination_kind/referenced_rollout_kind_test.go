package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A service over an engine replica and a router replica the user created
// (spec.replicaRefs) that declares a rollout group over the engine. The
// service writes the rollout-control fields of both replicas from its own
// spec and records itself as their holder; the owner's fields stay. A router
// rolled under the service carries the engine's endpoints; the engine rolled
// by its owner rolls under the service's group with per-revision Services
// named after the replica and owned by the service. The service's
// rollout-pause annotation pauses both replicas, and deleting the service
// gives both back as the owner wrote them, pods and all.
var _ = ginkgo.Describe("InferenceService rollout over a referenced engine and router", ginkgo.Ordered, func() {
	const serviceName, engineName, routerName = "svc", "pool-a", "router-a"
	var (
		ns *corev1.Namespace
		// userSpec is each replica's spec as its owner wrote it, with the
		// rollout-control fields cleared.
		userSpec = map[string]v1beta1.InferenceReplicaSpec{}
	)

	freshReplica := func(g Gomega, name string) *v1beta1.InferenceReplica {
		ir := &v1beta1.InferenceReplica{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: name}, ir)).To(Succeed())
		return ir
	}
	userFieldsOf := func(ir *v1beta1.InferenceReplica) v1beta1.InferenceReplicaSpec {
		spec := *ir.Spec.DeepCopy()
		spec.ClearRolloutControl()
		return spec
	}
	// expectHeld asserts the service holds the replica's rollout-control
	// fields with the given pause state and left the owner's fields alone.
	expectHeld := func(g Gomega, name string, paused bool) {
		ir := freshReplica(g, name)
		g.Expect(irprojector.ComposedFieldsHolder(ir)).To(Equal(serviceName), "holder of %s", name)
		g.Expect(ir.Spec.Paused).To(Equal(paused), "paused on %s", name)
		g.Expect(ir.OwnerReferences).To(BeEmpty(), "%s has no owner", name)
		g.Expect(equality.Semantic.DeepEqual(userFieldsOf(ir), userSpec[name])).To(BeTrue(), "the owner's fields of %s changed: %+v", name, ir.Spec)
	}
	// expectReleased asserts the replica is as its owner wrote it.
	expectReleased := func(g Gomega, name string) {
		ir := freshReplica(g, name)
		g.Expect(ir.Annotations).NotTo(HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey), "%s", name)
		g.Expect(equality.Semantic.DeepEqual(ir.Spec, userSpec[name])).To(BeTrue(), "the spec of %s is not the owner's: %+v", name, ir.Spec)
	}
	// readyPods asserts the replica runs n Ready pods, all on image, and
	// returns their one revision hash.
	readyPods := func(g Gomega, name, image string, n int) string {
		pods := listOMENativePods(g, ns.Name, name)
		g.Expect(pods).To(HaveLen(n), "pods of %s", name)
		hashes := map[string]struct{}{}
		for i := range pods {
			pod := &pods[i]
			g.Expect(pod.DeletionTimestamp).To(BeNil(), "pod %s is terminating", pod.Name)
			g.Expect(pod.Spec.Containers[0].Image).To(Equal(image), "pod %s", pod.Name)
			g.Expect(podIsReady(pod)).To(BeTrue(), "pod %s should be Ready", pod.Name)
			hashes[pod.Labels[query.LabelRevisionHash]] = struct{}{}
		}
		g.Expect(hashes).To(HaveLen(1), "the pods of %s run one revision", name)
		for h := range hashes {
			return h
		}
		return ""
	}
	setImage := func(name, image string) {
		Eventually(func(g Gomega) {
			ir := freshReplica(g, name)
			ir.Spec.Runners[0].Template.Spec.Containers[0].Image = image
			g.Expect(k8sClient.Update(suiteCtx, ir)).To(Succeed())
			userSpec[name] = userFieldsOf(ir)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}
	updateService := func(mutate func(*v1beta1.InferenceService)) {
		Eventually(func(g Gomega) {
			isvc := freshISVC(g, ns.Name, serviceName)
			mutate(isvc)
			g.Expect(k8sClient.Update(suiteCtx, isvc)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "referenced-rollout-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		for _, ir := range []*v1beta1.InferenceReplica{
			standaloneRoleReplica(ns.Name, engineName, v1beta1.EngineComponent, "fake-serving:v1", 2),
			standaloneRoleReplica(ns.Name, routerName, v1beta1.RouterComponent, "fake-serving:v1", 1),
		} {
			Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
			userSpec[ir.Name] = *ir.Spec.DeepCopy()
		}
		Eventually(func(g Gomega) {
			readyPods(g, engineName, "fake-serving:v1", 2)
			readyPods(g, routerName, "fake-serving:v1", 1)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("holds the rollout-control fields of both replicas and leaves the owner's fields", func() {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: ns.Name},
			Spec: v1beta1.InferenceServiceSpec{
				DeploymentMode: ptr.To(constants.OMENative),
				ReplicaRefs:    &v1beta1.ReplicaRefs{Engine: []string{engineName}, Router: []string{routerName}},
				Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					BlueGreen:  &v1beta1.GroupBlueGreen{},
				}}},
			},
		}
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
		Eventually(func(g Gomega) {
			expectHeld(g, engineName, false)
			expectHeld(g, routerName, false)
			g.Expect(freshReplica(g, routerName).Spec.PairingProtocol).To(BeNil(), "the router does not pair")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("rolls the router under the service: its new pods carry the engine's endpoints", func() {
		engineHash := readyPods(Default, engineName, "fake-serving:v1", 2)
		setImage(routerName, "fake-serving:v2")
		Eventually(func(g Gomega) {
			readyPods(g, routerName, "fake-serving:v2", 1)
			pod := listOMENativePods(g, ns.Name, routerName)[0]
			ctr := pod.Spec.Containers[0]
			g.Expect(ctr.Env).To(ContainElement(SatisfyAll(
				HaveField("Name", "OME_ENGINE_ENDPOINT"),
				HaveField("Value", HavePrefix(serviceName+"-engine."+ns.Name)),
			)), "the generic endpoint is the service's stable engine Service")
			g.Expect(ctr.Env).To(ContainElement(SatisfyAll(
				HaveField("Name", "OME_ENGINE_REVISION_ENDPOINT"),
				HaveField("Value", HavePrefix(coordination.PerRevisionServiceName(engineName, v1beta1.EngineComponent, engineHash)+"."+ns.Name)),
			)), "the revision endpoint is keyed on the engine replica")
			expectHeld(g, routerName, false)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("rolls the engine under the service's group with per-revision Services named after the replica", func() {
		v1Hash := readyPods(Default, engineName, "fake-serving:v1", 2)
		setImage(engineName, "fake-serving:v2")
		var v2Hash string
		Eventually(func(g Gomega) {
			v2Hash = readyPods(g, engineName, "fake-serving:v2", 2)
			g.Expect(v2Hash).NotTo(Equal(v1Hash), "the image change makes a new revision")
			expectHeld(g, engineName, false)

			svc := &corev1.Service{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: coordination.PerRevisionServiceName(engineName, v1beta1.EngineComponent, v2Hash)}, svc)).To(Succeed())
			owner := metav1.GetControllerOf(svc)
			g.Expect(owner).NotTo(BeNil(), "Service %s has no controller", svc.Name)
			g.Expect(owner.Kind).To(Equal("InferenceService"))
			g.Expect(owner.Name).To(Equal(serviceName))
			g.Expect(svc.Spec.Selector).To(HaveKeyWithValue(constants.InferenceServicePodLabelKey, engineName))
			g.Expect(svc.Spec.Selector).To(HaveKeyWithValue(query.LabelRevisionHash, v2Hash))
			g.Expect(readyEndpointCount(g, ns.Name, svc.Name)).To(Equal(2))

			c := freshISVC(g, ns.Name, serviceName)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
			g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle.ReadyReplicas).To(Equal(int32(2)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The retired revision's Services go once no pod carries its hash.
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: coordination.PerRevisionServiceName(engineName, v1beta1.EngineComponent, v1Hash)}, &corev1.Service{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the retired revision's Service should be gone; got err=%v", err)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("pauses both replicas through its rollout-pause annotation and resumes them", func() {
		updateService(func(isvc *v1beta1.InferenceService) {
			if isvc.Annotations == nil {
				isvc.Annotations = map[string]string{}
			}
			isvc.Annotations[constants.PausedRolloutAnnotation] = "true"
		})
		Eventually(func(g Gomega) {
			expectHeld(g, engineName, true)
			expectHeld(g, routerName, true)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		updateService(func(isvc *v1beta1.InferenceService) { delete(isvc.Annotations, constants.PausedRolloutAnnotation) })
		Eventually(func(g Gomega) {
			expectHeld(g, engineName, false)
			expectHeld(g, routerName, false)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("gives both replicas back as the owner wrote them when it is deleted", func() {
		isvc := freshISVC(Default, ns.Name, serviceName)
		Expect(k8sClient.Delete(suiteCtx, isvc)).To(Succeed())
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(isvc), &v1beta1.InferenceService{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the service should be fully deleted; got err=%v", err)
			expectReleased(g, engineName)
			expectReleased(g, routerName)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Consistently(func(g Gomega) {
			readyPods(g, engineName, "fake-serving:v2", 2)
			readyPods(g, routerName, "fake-serving:v2", 1)
		}).WithTimeout(kindSteadyStateWindow).WithPolling(kindPollInterval).Should(Succeed())
	})
})

// Two referenced roles under one sequential order: the service's groups put
// the decoder before the engine. The owner changes both images at once; the
// decoder finishes its roll while the engine is still on its first revision,
// and the engine rolls after it. Both replicas stay the owner's.
var _ = ginkgo.Describe("InferenceService sequential order over a referenced decoder and engine", ginkgo.Ordered, func() {
	const serviceName, engineName, decoderName = "seq", "pool-a", "pool-d"
	var ns *corev1.Namespace

	currentRevisions := func(g Gomega) (decoder, engine string) {
		c := freshISVC(g, ns.Name, serviceName)
		dec := c.Status.Components[v1beta1.DecoderComponent].Lifecycle
		eng := c.Status.Components[v1beta1.EngineComponent].Lifecycle
		g.Expect(dec).NotTo(BeNil(), "the decoder's lifecycle is mirrored")
		g.Expect(eng).NotTo(BeNil(), "the engine's lifecycle is mirrored")
		return dec.CurrentRevision, eng.CurrentRevision
	}
	setImage := func(name, image string) {
		Eventually(func(g Gomega) {
			ir := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: name}, ir)).To(Succeed())
			ir.Spec.Runners[0].Template.Spec.Containers[0].Image = image
			g.Expect(k8sClient.Update(suiteCtx, ir)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "referenced-order-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		for _, ir := range []*v1beta1.InferenceReplica{
			standaloneRoleReplica(ns.Name, engineName, v1beta1.EngineComponent, "fake-serving:v1", 1),
			standaloneRoleReplica(ns.Name, decoderName, v1beta1.DecoderComponent, "fake-serving:v1", 1),
		} {
			Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		}
		Eventually(func(g Gomega) {
			for _, name := range []string{engineName, decoderName} {
				pods := listOMENativePods(g, ns.Name, name)
				g.Expect(pods).To(HaveLen(1), "pods of %s", name)
				g.Expect(podIsReady(&pods[0])).To(BeTrue(), "pod %s should be Ready", pods[0].Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("rolls the decoder before the engine when the owner changes both images", func() {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: ns.Name},
			Spec: v1beta1.InferenceServiceSpec{
				DeploymentMode: ptr.To(constants.OMENative),
				ReplicaRefs:    &v1beta1.ReplicaRefs{Engine: []string{engineName}, Decoder: []string{decoderName}},
				Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
					{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
					{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
				}},
			},
		}
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())

		var v1Decoder, v1Engine string
		Eventually(func(g Gomega) {
			for _, name := range []string{engineName, decoderName} {
				ir := &v1beta1.InferenceReplica{}
				g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: name}, ir)).To(Succeed())
				g.Expect(irprojector.ComposedFieldsHolder(ir)).To(Equal(serviceName), "holder of %s", name)
			}
			v1Decoder, v1Engine = currentRevisions(g)
			g.Expect(v1Decoder).NotTo(BeEmpty())
			g.Expect(v1Engine).NotTo(BeEmpty())
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The order's observable invariant, both halves: a window in which
		// the decoder has rolled off its first revision while the engine is
		// still on its own, and never a moment in which the engine has
		// rolled while the decoder is still on its first revision. The
		// sampler starts before the change so the window cannot be missed.
		sawDecoderDoneWhileEngineV1 := false
		sawEngineRolledWhileDecoderV1 := false
		var lastDecoder, lastEngine string
		stop := util.StartSampler(suiteCtx, kindPollInterval, func(_ Gomega) {
			c := &v1beta1.InferenceService{}
			if err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: serviceName}, c); err != nil {
				return
			}
			dec := c.Status.Components[v1beta1.DecoderComponent].Lifecycle
			eng := c.Status.Components[v1beta1.EngineComponent].Lifecycle
			if dec == nil || eng == nil {
				return
			}
			lastDecoder, lastEngine = dec.CurrentRevision, eng.CurrentRevision
			if dec.CurrentRevision != v1Decoder && eng.CurrentRevision == v1Engine {
				sawDecoderDoneWhileEngineV1 = true
			}
			if dec.CurrentRevision == v1Decoder && eng.CurrentRevision != v1Engine {
				sawEngineRolledWhileDecoderV1 = true
			}
		})
		defer stop()

		setImage(engineName, "fake-serving:v2")
		setImage(decoderName, "fake-serving:v2")

		Eventually(func(g Gomega) {
			decoder, engine := currentRevisions(g)
			g.Expect(decoder).NotTo(Equal(v1Decoder), "the decoder's current revision advances")
			g.Expect(engine).NotTo(Equal(v1Engine), "the engine's current revision advances")
			c := freshISVC(g, ns.Name, serviceName)
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
			for _, name := range []string{engineName, decoderName} {
				pods := listOMENativePods(g, ns.Name, name)
				g.Expect(pods).To(HaveLen(1), "pods of %s", name)
				g.Expect(pods[0].Spec.Containers[0].Image).To(Equal("fake-serving:v2"))
				g.Expect(podIsReady(&pods[0])).To(BeTrue(), "pod %s should be Ready", pods[0].Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		stop()

		Expect(sawDecoderDoneWhileEngineV1).To(BeTrue(),
			"the decoder, first in the order, must finish while the engine is still on its first revision; last seen decoder=%s engine=%s", lastDecoder, lastEngine)
		Expect(sawEngineRolledWhileDecoderV1).To(BeFalse(),
			"the engine, second in the order, rolled while the decoder was still on its first revision: the order did not hold")
	})
})

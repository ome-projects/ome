package inferenceservice

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A service over replicas the user created (spec.replicaRefs) that declares
// a rollout writes the rollout-control fields of those replicas from its own
// spec: the pause from its rollout-pause annotation, the pairing protocol on
// the engine and the decoder, and the composed-fields annotation naming
// itself. It writes nothing else, releases the fields when it stops
// declaring a rollout, and releases them when it is deleted. No
// InferenceReplica controller runs in this suite, so the specs write the
// replicas' status themselves.
var _ = ginkgo.Describe("InferenceService rollout control over referenced replicas", ginkgo.Ordered, func() {
	const engine, decoder, router, name = "pool-a", "pool-d", "router-a", "steer"
	var ns *corev1.Namespace
	var owned = map[string]v1beta1.InferenceReplicaSpec{}

	replica := func(replicaName string, c v1beta1.ComponentType, port int32) *v1beta1.InferenceReplica {
		return &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: replicaName, Namespace: ns.Name, Annotations: map[string]string{"team.example.com/owner": "pool-team"}},
			Spec: v1beta1.InferenceReplicaSpec{
				Component: c,
				Replicas:  ptr.To(int32(2)),
				Runners: []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "server", Image: "example.com/serving:1.0", Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: port}}}},
				}}}},
			},
		}
	}
	fresh := func(g Gomega, replicaName string) *v1beta1.InferenceReplica {
		ir := &v1beta1.InferenceReplica{}
		g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: replicaName}, ir)).To(Succeed())
		return ir
	}
	// userFieldsOf is a replica's spec with the rollout-control fields
	// cleared: what the owner wrote and the service must not touch.
	userFieldsOf := func(ir *v1beta1.InferenceReplica) v1beta1.InferenceReplicaSpec {
		spec := *ir.Spec.DeepCopy()
		spec.ClearRolloutControl()
		return spec
	}
	expectHeld := func(g Gomega, replicaName string, protocol *string, paused bool) {
		ir := fresh(g, replicaName)
		g.Expect(irprojector.ComposedFieldsHolder(ir)).To(Equal(name), "%s holder", replicaName)
		g.Expect(ir.Annotations["team.example.com/owner"]).To(Equal("pool-team"), "%s keeps the owner's annotation", replicaName)
		g.Expect(ir.Spec.Paused).To(Equal(paused), "%s paused", replicaName)
		g.Expect(ptr.Equal(ir.Spec.PairingProtocol, protocol)).To(BeTrue(), "%s pairingProtocol = %v", replicaName, ir.Spec.PairingProtocol)
		g.Expect(equality.Semantic.DeepEqual(userFieldsOf(ir), owned[replicaName])).To(BeTrue(), "the owner's fields of %s changed: %+v", replicaName, ir.Spec)
	}
	waitForRolloutControl := func() {
		Eventually(func(g Gomega) {
			expectHeld(g, engine, ptr.To("nixl-v2"), false)
			expectHeld(g, decoder, ptr.To("nixl-v2"), false)
			expectHeld(g, router, nil, false)
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}
	expectReleased := func(g Gomega, replicaName string) {
		ir := fresh(g, replicaName)
		g.Expect(ir.Annotations).NotTo(HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey), "%s", replicaName)
		g.Expect(ir.Spec.Paused).To(BeFalse(), "%s", replicaName)
		want := owned[replicaName]
		if replicaName == engine || replicaName == decoder {
			want.PairingProtocol = ptr.To("nixl-v2")
		}
		g.Expect(ir.Spec.PairingProtocol).To(Equal(want.PairingProtocol), "%s", replicaName)
		g.Expect(equality.Semantic.DeepEqual(ir.Spec, want)).To(BeTrue(), "the spec of %s is not the owner's: %+v", replicaName, ir.Spec)
	}
	updateService := func(mutate func(*v1beta1.InferenceService)) {
		Eventually(func(g Gomega) {
			isvc := &v1beta1.InferenceService{}
			g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name}, isvc)).To(Succeed())
			mutate(isvc)
			g.Expect(k8sClient.Update(suiteCtx, isvc)).To(Succeed())
		}).WithTimeout(util.ShortTimeout).WithPolling(util.PollInterval).Should(Succeed())
	}
	rollout := func() *v1beta1.RolloutSpec {
		return &v1beta1.RolloutSpec{
			PairingProtocol: ptr.To("nixl-v2"),
			Groups:          []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}}},
		}
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "isvc-refs-rollout-")
		Expect(err).NotTo(HaveOccurred())
		for _, ir := range []*v1beta1.InferenceReplica{
			replica(engine, v1beta1.EngineComponent, 8080),
			replica(decoder, v1beta1.DecoderComponent, 8081),
			replica(router, v1beta1.RouterComponent, 8000),
		} {
			Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
			// The stored spec carries the schema's defaults, so the owner's
			// fields are read back after the create.
			owned[ir.Name] = *ir.Spec.DeepCopy()
		}
		isvc := v1beta1testing.MakeInferenceService(name, ns.Name).Obj()
		isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{engine}, Decoder: []string{decoder}, Router: []string{router}}
		isvc.Spec.Rollout = rollout()
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
	})
	ginkgo.AfterAll(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("writes the pairing protocol on the engine and the decoder, nothing on the router's, and names itself the holder", func() {
		waitForRolloutControl()
		for _, replicaName := range []string{engine, decoder, router} {
			Expect(fresh(Default, replicaName).OwnerReferences).To(BeEmpty(), "%s has no owner", replicaName)
		}
	})

	ginkgo.It("pauses and resumes the replicas through its rollout-pause annotation", func() {
		updateService(func(isvc *v1beta1.InferenceService) {
			if isvc.Annotations == nil {
				isvc.Annotations = map[string]string{}
			}
			isvc.Annotations[constants.PausedRolloutAnnotation] = "true"
		})
		Eventually(func(g Gomega) {
			expectHeld(g, engine, ptr.To("nixl-v2"), true)
			expectHeld(g, decoder, ptr.To("nixl-v2"), true)
			expectHeld(g, router, nil, true)
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
		updateService(func(isvc *v1beta1.InferenceService) { delete(isvc.Annotations, constants.PausedRolloutAnnotation) })
		Eventually(func(g Gomega) {
			expectHeld(g, engine, ptr.To("nixl-v2"), false)
			expectHeld(g, router, nil, false)
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("releases the fields when it stops declaring a rollout", func() {
		waitForRolloutControl()
		updateService(func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout = nil })
		Eventually(func(g Gomega) {
			for _, replicaName := range []string{engine, decoder, router} {
				expectReleased(g, replicaName)
			}
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})

	ginkgo.It("releases the fields when it is deleted", func() {
		updateService(func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout = rollout() })
		waitForRolloutControl()
		isvc := &v1beta1.InferenceService{}
		Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: name}, isvc)).To(Succeed())
		Expect(k8sClient.Delete(suiteCtx, isvc)).To(Succeed())
		Eventually(func(g Gomega) {
			err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(isvc), &v1beta1.InferenceService{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the service is gone")
			for _, replicaName := range []string{engine, decoder, router} {
				expectReleased(g, replicaName)
			}
		}).WithTimeout(util.MediumTimeout).WithPolling(util.PollInterval).Should(Succeed())
	})
})

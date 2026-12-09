package inferencereplicastandalone

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A service that names standalone replicas through spec.replicaRefs and
// declares a rollout is the service whose rollout steers them. No
// InferenceService controller runs in this suite, so nothing writes on the
// replicas; the replica controller finds the service through the
// replica-ref index as the one service naming each replica. The pods it
// renders carry the peer endpoints of the service's other roles: the
// service's stable Service for the role, and the peer replica's own
// per-revision Service, which exists before the pod does.
var _ = ginkgo.Describe("standalone InferenceReplica named by a service with a rollout", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ir-referenced-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		if ns != nil {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		}
	})

	ginkgo.It("releases the rollout-control fields of a service that is gone", func() {
		// The annotation names a service that does not exist, as a forced
		// deletion or a refused release leaves it; no webhook runs here, so
		// the spec writes it the way the controller identity would.
		ir := bareIR(ns.Name, "pool-a", v1beta1.EngineComponent)
		ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: constants.InferenceReplicaComposedFieldsValue("gone")}
		ir.Spec.Paused = true
		ir.Spec.PairingProtocol = ptr.To("v1")
		Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())

		Eventually(func(g Gomega) {
			fresh := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(ir), fresh)).To(Succeed())
			g.Expect(fresh.Annotations).NotTo(HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey))
			g.Expect(fresh.Spec.Paused).To(BeFalse())
			g.Expect(fresh.Spec.PairingProtocol).To(HaveValue(Equal("v1")))
			g.Expect(fresh.Spec.Runners).To(HaveLen(1), "the owner's fields stay")
		}).WithTimeout(timeout).WithPolling(interval).Should(Succeed())

		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(events.Items).To(ContainElement(SatisfyAll(
				HaveField("InvolvedObject.Name", "pool-a"),
				HaveField("Reason", "RolloutControlReleased"),
			)))
		}).WithTimeout(timeout).WithPolling(interval).Should(Succeed())
	})

	ginkgo.It("renders its pods with the peer endpoints of the service's other roles", func() {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: ns.Name},
			Spec: v1beta1.InferenceServiceSpec{
				DeploymentMode: ptr.To(constants.OMENative),
				ReplicaRefs:    &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Router: []string{"router-a"}},
				Rollout:        &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}}}},
			},
		}
		Expect(k8sClient.Create(suiteCtx, isvc)).To(Succeed())
		// Each replica serves on a named port: the per-revision routing
		// Service of a peer publishes it, and is skipped without one.
		engine := bareIR(ns.Name, "pool-a", v1beta1.EngineComponent)
		router := bareIR(ns.Name, "router-a", v1beta1.RouterComponent)
		for _, ir := range []*v1beta1.InferenceReplica{engine, router} {
			ir.Spec.Runners[0].Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
			Expect(k8sClient.Create(suiteCtx, ir)).To(Succeed())
		}

		// The router's pods pair with the engine's roll target, the revision
		// the engine's status reports as its update revision.
		var engineTarget string
		Eventually(func(g Gomega) {
			fresh := &v1beta1.InferenceReplica{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(engine), fresh)).To(Succeed())
			g.Expect(fresh.Status.UpdateRevision).To(HavePrefix("pool-a-engine-"))
			engineTarget = query.RevisionFromName(fresh.Status.UpdateRevision).Hash()
		}).WithTimeout(timeout).WithPolling(interval).Should(Succeed())
		engineRevisionService := coordination.PerRevisionServiceName("pool-a", v1beta1.EngineComponent, engineTarget)

		Eventually(func(g Gomega) {
			pods := replicaPods(g, ns.Name, "router-a")
			g.Expect(pods).To(HaveLen(1))
			ctr := pods[0].Spec.Containers[0]
			generic, _ := envValue(ctr, "OME_ENGINE_ENDPOINT")
			g.Expect(generic).To(HavePrefix("svc-engine."+ns.Name), "the generic endpoint is the service's stable engine Service")
			revision, _ := envValue(ctr, "OME_ENGINE_REVISION_ENDPOINT")
			g.Expect(revision).To(HavePrefix(engineRevisionService+"."+ns.Name), "the revision endpoint is keyed on the engine replica")
			_, found := envValue(ctr, "OME_ROUTER_ENDPOINT")
			g.Expect(found).To(BeFalse(), "the router does not name itself")
		}).WithTimeout(timeout).WithPolling(interval).Should(Succeed())

		Eventually(func(g Gomega) {
			pods := replicaPods(g, ns.Name, "pool-a")
			g.Expect(pods).To(HaveLen(1))
			generic, _ := envValue(pods[0].Spec.Containers[0], "OME_ROUTER_ENDPOINT")
			g.Expect(generic).To(HavePrefix("svc-router."+ns.Name), "the engine names the service's stable router Service")

			svc := &corev1.Service{}
			g.Expect(k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns.Name, Name: engineRevisionService}, svc)).To(Succeed())
			owner := metav1.GetControllerOf(svc)
			g.Expect(owner).NotTo(BeNil(), "the per-revision Service has no controller")
			g.Expect(owner.Kind).To(Equal("InferenceService"))
			g.Expect(owner.Name).To(Equal("svc"))
			g.Expect(svc.Spec.Selector[constants.InferenceServicePodLabelKey]).To(Equal("pool-a"))
		}).WithTimeout(timeout).WithPolling(interval).Should(Succeed())
	})
})

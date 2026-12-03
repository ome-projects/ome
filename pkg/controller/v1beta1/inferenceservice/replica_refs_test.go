package inferenceservice

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	testutil "sigs.k8s.io/ome/pkg/utils/testing"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// referencingService is a service whose engine (and, when set, router) are
// standalone replicas.
func referencingService(engine, router string) *v1beta1.InferenceService {
	return v1beta1testing.ReferencingService(engine, router)
}

// runnersReplica is a standalone replica with one runner serving on port.
func runnersReplica(name string, c v1beta1.ComponentType, port int32) *v1beta1.InferenceReplica {
	return v1beta1testing.RunnerReplica(name, c, port)
}

func TestFrontReferencedReplicaFromRunners(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	r, _ := newReferencedReconciler(t, isvc, runnersReplica("pool-a", v1beta1.EngineComponent, 9000), runnersReplica("router-a", v1beta1.RouterComponent, 8000))
	cfg := &controllerconfig.InferenceServicesConfig{}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent} {
		ir, ports, err := r.frontReferencedReplica(context.Background(), isvc, cfg, nil, c)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ir).NotTo(gomega.BeNil())
		g.Expect(ports).To(gomega.HaveLen(1), "the serving ports of %s", c)
	}
	svc := &corev1.Service{}
	g.Expect(r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-engine"}, svc)).To(gomega.Succeed())
	g.Expect(svc.Spec.Selector).To(gomega.Equal(map[string]string{
		constants.InferenceServicePodLabelKey: "pool-a",
		constants.OMEComponentLabel:           "engine",
		query.LabelManagedBy:                  query.ManagedByOMENative,
	}))
	g.Expect(svc.Spec.Ports).To(gomega.HaveLen(1))
	g.Expect(svc.Spec.Ports[0].Port).To(gomega.Equal(int32(9000)))
	g.Expect(metav1.IsControlledBy(svc, isvc)).To(gomega.BeTrue())
	router := &corev1.Service{}
	g.Expect(r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-router"}, router)).To(gomega.Succeed())
	g.Expect(router.Spec.Selector[constants.InferenceServicePodLabelKey]).To(gomega.Equal("router-a"))
	g.Expect(router.Spec.Ports[0].Port).To(gomega.Equal(int32(8000)))
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].ScaleTargetRef.Name).To(gomega.Equal("pool-a"))

	// The service projects nothing and scales nothing: no replica of its own
	// name, no disruption budget, no autoscaler.
	err := r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-engine"}, &v1beta1.InferenceReplica{})
	g.Expect(client.IgnoreNotFound(err)).To(gomega.Succeed())
	g.Expect(err).To(gomega.HaveOccurred())
	pdbs := &policyv1.PodDisruptionBudgetList{}
	g.Expect(r.List(context.Background(), pdbs)).To(gomega.Succeed())
	g.Expect(pdbs.Items).To(gomega.BeEmpty())
	hpas := &autoscalingv2.HorizontalPodAutoscalerList{}
	g.Expect(r.List(context.Background(), hpas)).To(gomega.Succeed())
	g.Expect(hpas.Items).To(gomega.BeEmpty())
}

func TestFrontReferencedReplicasRouterEngineDecoder(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	isvc.Spec.ReplicaRefs.Decoder = []string{"pool-d"}
	r, _ := newReferencedReconciler(t, isvc,
		runnersReplica("pool-a", v1beta1.EngineComponent, 9000),
		runnersReplica("pool-d", v1beta1.DecoderComponent, 9001),
		runnersReplica("router-a", v1beta1.RouterComponent, 8000))
	replicas := map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "pool-a", v1beta1.DecoderComponent: "pool-d", v1beta1.RouterComponent: "router-a"}
	roles := irprojector.ReferencedRoles(isvc)
	g.Expect(roles).To(gomega.HaveLen(3))
	for _, c := range roles {
		ir, _, err := r.frontReferencedReplica(context.Background(), isvc, &controllerconfig.InferenceServicesConfig{}, nil, c)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ir).NotTo(gomega.BeNil())
		g.Expect(ir.Name).To(gomega.Equal(replicas[c]))
		svc := &corev1.Service{}
		g.Expect(r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-" + string(c)}, svc)).To(gomega.Succeed())
		g.Expect(svc.Spec.Selector).To(gomega.Equal(map[string]string{
			constants.InferenceServicePodLabelKey: replicas[c],
			constants.OMEComponentLabel:           string(c),
			query.LabelManagedBy:                  query.ManagedByOMENative,
		}), string(c))
		g.Expect(metav1.IsControlledBy(svc, isvc)).To(gomega.BeTrue())
	}
}

func TestReferencedReplicaServiceUsesConfiguredPort(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "")
	ir := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Ports = nil
	r := newReplicaPortWaitReconciler(t, isvc, ir)

	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(isvc)})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for _, name := range []string{constants.EngineServiceName(isvc.Name), isvc.Name} {
		svc := &corev1.Service{}
		g.Expect(r.Get(t.Context(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, svc)).To(gomega.Succeed())
		g.Expect(svc.Spec.Ports).To(gomega.HaveLen(1))
		g.Expect(svc.Spec.Ports[0].Port).To(gomega.Equal(int32(9200)))
		g.Expect(svc.Spec.Ports[0].TargetPort.IntVal).To(gomega.Equal(int32(9200)))
	}
}

func TestMissingReferencedReplicaReportsItsConditionBeforeItsServiceExists(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "")
	r := newReplicaPortWaitReconciler(t, isvc)
	key := client.ObjectKeyFromObject(isvc)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).To(gomega.HaveOccurred())
	stored := &v1beta1.InferenceService{}
	g.Expect(r.Get(t.Context(), key, stored)).To(gomega.Succeed())
	condition := stored.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(condition).NotTo(gomega.BeNil())
	g.Expect(condition.Reason).To(gomega.Equal(ReasonReplicaRefMissing))
	g.Expect(stored.Status.URL).To(gomega.BeNil())
}

func newReplicaPortWaitReconciler(t *testing.T, objects ...client.Object) *InferenceServiceReconciler {
	t.Helper()
	r, _ := newReferencedReconciler(t, objects...)
	r.Clientset = kubefake.NewClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data: map[string]string{
			controllerconfig.DeployConfigName:     `{"defaultDeploymentMode":"RawDeployment","defaultContainerPort":9200}`,
			controllerconfig.IngressConfigKeyName: `{"disableIngressCreation":true,"urlScheme":"http"}`,
		},
	})
	return r
}

func TestReplicaPortWaitKeepsStatusForTheCurrentReference(t *testing.T) {
	for _, tc := range []struct {
		name       string
		uid        types.UID
		generation int64
	}{
		{"edited service", "svc-uid", 4},
		{"recreated service", "second-uid", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			cached := referencingService("pool-a", "")
			cached.Finalizers = []string{inferenceServiceFinalizer}
			live := referencingService("pool-b", "")
			live.Finalizers = []string{inferenceServiceFinalizer}
			live.UID, live.Generation = tc.uid, tc.generation
			live.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
				Type: v1beta1.EngineReady, Status: corev1.ConditionTrue, Message: "pool-b is ready",
			})
			r := newReplicaPortWaitReconciler(t, live, runnersReplica("pool-b", v1beta1.EngineComponent, 9200))
			key := client.ObjectKeyFromObject(live)
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, requested client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if service, ok := obj.(*v1beta1.InferenceService); ok && requested == key {
						cached.DeepCopyInto(service)
						return nil
					}
					return c.Get(ctx, requested, obj, opts...)
				},
			})
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(constants.EngineServiceName(live.Name))))
			stored := &v1beta1.InferenceService{}
			g.Expect(r.APIReader.Get(t.Context(), key, stored)).To(gomega.Succeed())
			condition := stored.Status.GetCondition(v1beta1.EngineReady)
			g.Expect(condition).NotTo(gomega.BeNil())
			g.Expect(condition.Message).To(gomega.Equal("pool-b is ready"))
			g.Expect(condition.Status).To(gomega.Equal(corev1.ConditionTrue))
		})
	}
}

func TestFrontReferencedReplicaFromRevision(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-m", "")
	// A replica rendered from refs stores no runners; its current revision
	// carries the leader and worker templates.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-m", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent, ModelRef: &v1beta1.ModelRef{Name: "example-model"}},
		Status:     v1beta1.InferenceReplicaStatus{CurrentRevision: "pool-m-engine-0a1b2c3d"},
	}
	raw, err := json.Marshal(revision.DataPayload{
		PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "server", Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 9100}}}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "server"}}},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	cr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "pool-m-engine-0a1b2c3d", Namespace: "team-a"}, Data: runtime.RawExtension{Raw: raw}}
	r, _ := newReferencedReconciler(t, isvc, ir, cr)
	fronted, ports, err := r.frontReferencedReplica(context.Background(), isvc, &controllerconfig.InferenceServicesConfig{}, nil, v1beta1.EngineComponent)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(fronted).NotTo(gomega.BeNil())
	g.Expect(ports).To(gomega.Equal([]corev1.ContainerPort{{Name: "http", ContainerPort: 9100}}), "the ports come from the revision's leader template")
	svc := &corev1.Service{}
	g.Expect(r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-engine"}, svc)).To(gomega.Succeed())
	g.Expect(svc.Spec.Ports[0].Port).To(gomega.Equal(int32(9100)))
	// A leader-fronted set selects the leader only.
	g.Expect(svc.Spec.Selector[query.LabelRunner]).To(gomega.Equal(string(v1beta1.RunnerNameLeader)))
	g.Expect(svc.Spec.Selector[query.LabelPodOrdinal]).To(gomega.Equal("0"))
}

func TestFrontReferencedReplicaKeepsServiceWhileRevisionUnread(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-m", "")
	// The replica names a revision the client does not hold; the Service
	// from an earlier pass keeps its ports instead of falling back to the
	// default port.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-m", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent, ModelRef: &v1beta1.ModelRef{Name: "example-model"}},
		Status:     v1beta1.InferenceReplicaStatus{CurrentRevision: "pool-m-engine-0a1b2c3d"},
	}
	existing := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 8080}}},
	}
	r, _ := newReferencedReconciler(t, isvc, ir, existing)
	deploy := &controllerconfig.DeployConfig{DefaultContainerPort: ptr.To[int32](9200)}
	fronted, ports, err := r.frontReferencedReplica(context.Background(), isvc, &controllerconfig.InferenceServicesConfig{}, deploy, v1beta1.EngineComponent)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(fronted).NotTo(gomega.BeNil())
	g.Expect(ports).To(gomega.BeEmpty(), "no ports are known while the revision cannot be read")
	svc := &corev1.Service{}
	g.Expect(r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-engine"}, svc)).To(gomega.Succeed())
	g.Expect(svc.Spec.Ports).To(gomega.HaveLen(1))
	g.Expect(svc.Spec.Ports[0].Port).To(gomega.Equal(int32(8080)))
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].ScaleTargetRef.Name).To(gomega.Equal("pool-m"))
}

func TestFrontReferencedReplicaMissingOrInvalid(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	// The router reference names an engine replica.
	r, recorder := newReferencedReconciler(t, isvc, runnersReplica("router-a", v1beta1.EngineComponent, 8000))
	cfg := &controllerconfig.InferenceServicesConfig{}
	for _, tc := range []struct {
		c      v1beta1.ComponentType
		cond   knapis.ConditionType
		reason string
	}{
		{v1beta1.EngineComponent, v1beta1.EngineReady, ReasonReplicaRefMissing},
		{v1beta1.RouterComponent, v1beta1.RouterReady, ReasonReplicaRefInvalid},
	} {
		fronted, _, err := r.frontReferencedReplica(context.Background(), isvc, cfg, nil, tc.c)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(fronted).To(gomega.BeNil())
		cond := isvc.Status.GetCondition(tc.cond)
		g.Expect(cond).NotTo(gomega.BeNil())
		g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionFalse))
		g.Expect(cond.Reason).To(gomega.Equal(tc.reason))
		g.Expect(<-recorder.Events).To(gomega.ContainSubstring(tc.reason))
	}
	err := r.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "svc-engine"}, &corev1.Service{})
	g.Expect(err).To(gomega.HaveOccurred(), "no Service is created for a role without a replica")
}

// referencedPass is a pass over isvc with a fake client holding isvc and
// objs, as the referenced steps read it: the fronting fills the roles the
// rollout-control write reads.
func referencedPass(t *testing.T, isvc *v1beta1.InferenceService, objs ...client.Object) (*servicePass, *record.FakeRecorder) {
	t.Helper()
	r, recorder := newReferencedReconciler(t, append(objs, isvc)...)
	return &servicePass{reconciler: r, isvc: isvc, log: ctrl.Log.WithName("test"), isvcConfig: &controllerconfig.InferenceServicesConfig{}}, recorder
}

// rolloutOverReferenced gives a referencing service a rollout block over
// the engine with the pairing protocol.
func rolloutOverReferenced(isvc *v1beta1.InferenceService, protocol string) {
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}}}}
	if protocol != "" {
		isvc.Spec.Rollout.PairingProtocol = ptr.To(protocol)
	}
}

func readReferenced(t *testing.T, p *servicePass, name string) *v1beta1.InferenceReplica {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := p.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: name}, ir); err != nil {
		t.Fatal(err)
	}
	return ir
}

// A service that declares a rollout writes its pause and pairing protocol
// onto the fronted replicas and records itself as their holder; the router
// gets no protocol; a role without a replica is skipped; the user's fields
// stand.
func TestComposeReferencedReplicas_WritesTheServicesRolloutControl(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	isvc.Spec.ReplicaRefs.Decoder = []string{"pool-d"}
	isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	rolloutOverReferenced(isvc, "nixl-v2")
	p, _ := referencedPass(t, isvc,
		runnersReplica("pool-a", v1beta1.EngineComponent, 9000),
		runnersReplica("router-a", v1beta1.RouterComponent, 8000))
	next, err := runPassSteps(context.Background(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	g.Expect(p.resolved.Modes).To(gomega.Equal(map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.RouterComponent: constants.OMENative,
	}), "the decoder has no replica and takes no mode")
	g.Expect(p.componentRunnerPorts[v1beta1.EngineComponent]).To(gomega.Equal([]corev1.ContainerPort{{Name: "http", ContainerPort: 9000}}))
	g.Expect(p.ingressDeploymentMode).To(gomega.Equal(constants.OMENative))

	engine := readReferenced(t, p, "pool-a")
	g.Expect(irprojector.ComposedFieldsHolder(engine)).To(gomega.Equal("svc"))
	g.Expect(engine.Spec.Paused).To(gomega.BeTrue())
	g.Expect(engine.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("nixl-v2")))
	g.Expect(engine.Spec.Runners).To(gomega.HaveLen(1))
	router := readReferenced(t, p, "router-a")
	g.Expect(irprojector.ComposedFieldsHolder(router)).To(gomega.Equal("svc"))
	g.Expect(router.Spec.Paused).To(gomega.BeTrue())
	g.Expect(router.Spec.PairingProtocol).To(gomega.BeNil(), "the router does not pair")
	g.Expect(isvc.Status.GetCondition(v1beta1.DecoderReady).Reason).To(gomega.Equal(ReasonReplicaRefMissing))
}

// otherService is a second service of the namespace, with a rollout, naming
// the router replica: a holder whose hold stands.
func otherService() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "team-a", UID: types.UID("other-uid")},
		Spec: v1beta1.InferenceServiceSpec{
			ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"pool-z"}, Router: []string{"router-a"}},
			Rollout:     &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}}}},
		},
	}
}

func TestReferencingServiceKeepsTheHoldersRevisionServices(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		rollout, held, canary, removed bool
		newHolder, claim               bool
	}{
		{name: "another service holds the router", rollout: true, held: true},
		{name: "a service without a rollout fronts the held router", held: true},
		{name: "two services front an unclaimed router"},
		{name: "the router disappears before the claim", rollout: true, removed: true},
		{name: "a canary names the held router", rollout: true, held: true, canary: true},
		{name: "the router changes holder during the pass", rollout: true, newHolder: true},
		{name: "the new holder takes over a backend", rollout: true, claim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			holder := otherService()
			isvc := referencingService("pool-a", "router-a")
			if tc.rollout {
				rolloutOverReferenced(isvc, "")
			}
			role := v1beta1.RouterComponent
			if tc.canary {
				group := &isvc.Spec.Rollout.Groups[0]
				group.Components = []v1beta1.ComponentType{role}
				group.Canary = &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}}
			}
			ir := runnersReplica("router-a", role, 8000)
			if tc.held {
				ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(holder.Name)}
			}
			if tc.newHolder || tc.claim {
				ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(isvc.Name)}
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "router-0", Namespace: isvc.Namespace, Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ir.Name, constants.OMEComponentLabel: string(role),
				query.LabelRevisionHash: "aaaaaaaa", query.LabelManagedBy: query.ManagedByOMENative,
			}}}
			backend, err := coordination.BuildPerRevisionRoutingService(holder, role, "aaaaaaaa", coordination.RevisionRoutingSelector{}, ir.Spec.Runners[0].Template.Spec.Containers[0].Ports, nil)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			p, _ := referencedPass(t, isvc, holder, ir, pod, backend)
			p.reconciler.Clientset = kubefake.NewClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
				Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName,
			}})
			_, err = p.frontReferencedRoles(t.Context())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if tc.removed {
				g.Expect(p.reconciler.Delete(t.Context(), ir)).To(gomega.Succeed())
			}
			if tc.newHolder {
				changeRouterHolder(t, p, ir.Name, holder.Name)
			}
			next, err := runPassSteps(t.Context(), []passStep{p.composeReferencedReplicas, p.dispatchCanaryGroups, p.reconcileCoordination})
			if tc.removed {
				g.Expect(next).To(gomega.BeFalse())
				g.Expect(p.result.Requeue).To(gomega.BeTrue())
			}
			if tc.newHolder {
				g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(backend), backend)).To(gomega.Succeed())
			want := holder
			if tc.claim {
				want = isvc
			}
			g.Expect(metav1.IsControlledBy(backend, want)).To(gomega.BeTrue(), "the service controlling the router keeps its backend")
		})
	}
}

func changeRouterHolder(t *testing.T, p *servicePass, replica, holder string) {
	t.Helper()
	g := gomega.NewWithT(t)
	service := &v1beta1.InferenceService{}
	g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(p.isvc), service)).To(gomega.Succeed())
	service.Spec.Rollout = nil
	g.Expect(p.reconciler.Update(t.Context(), service)).To(gomega.Succeed())
	ir := readReferenced(t, p, replica)
	ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = irprojector.ComposedFieldsAnnotationValue(holder)
	g.Expect(p.reconciler.Update(t.Context(), ir)).To(gomega.Succeed())
}

func TestOneReferencingServiceMaintainsRevisionBackendsWithoutARollout(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "")
	ir := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pool-0", Namespace: isvc.Namespace, Labels: map[string]string{
		constants.InferenceServicePodLabelKey: ir.Name, constants.OMEComponentLabel: string(ir.Spec.Component),
		query.LabelRevisionHash: "aaaaaaaa", query.LabelManagedBy: query.ManagedByOMENative,
	}}}
	p, _ := referencedPass(t, isvc, ir, pod)
	p.reconciler.Clientset = kubefake.NewClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName,
	}})
	_, err := runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas, p.reconcileCoordination})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	backend := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: coordination.PerRevisionServiceName(ir.Name, ir.Spec.Component, "aaaaaaaa")}
	g.Expect(p.reconciler.Get(t.Context(), key, backend)).To(gomega.Succeed())
	g.Expect(metav1.IsControlledBy(backend, isvc)).To(gomega.BeTrue())
}

func TestEachServiceReportsTheReplicaHolderOnce(t *testing.T) {
	makeService := func(name string) *v1beta1.InferenceService {
		svc := referencingService("pool-a", "")
		svc.Name, svc.UID = name, types.UID(name)
		rolloutOverReferenced(svc, "")
		return svc
	}
	holder, first, second := makeService("owner"), makeService("first"), makeService("second")
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	p, recorder := referencedPass(t, holder, first, second, engine)
	run := func(service *v1beta1.InferenceService, want int) {
		t.Helper()
		p.isvc = service.DeepCopy()
		p.isvc.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
		next, err := runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
		if err != nil || !next {
			t.Fatalf("%s failed to front the replica: %v", service.Name, err)
		}
		if got := heldEvents(recorder); got != want {
			t.Errorf("%s got %d holder warnings, want %d", service.Name, got, want)
		}
	}
	run(holder, 0)
	run(first, 1)
	run(second, 1)
	run(holder, 0)
	run(first, 0)
	run(second, 0)

	g := gomega.NewWithT(t)
	g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(holder), holder)).To(gomega.Succeed())
	holder.Spec.Rollout = nil
	g.Expect(p.reconciler.Update(t.Context(), holder)).To(gomega.Succeed())
	run(holder, 0)
	run(second, 0)
	run(first, 1)
	run(second, 0)
	run(first, 0)
	g.Expect(p.reconciler.Delete(t.Context(), first)).To(gomega.Succeed())
	replacement := makeService(first.Name)
	replacement.UID = "replacement"
	g.Expect(p.reconciler.Create(t.Context(), replacement)).To(gomega.Succeed())
	run(replacement, 1)

	g.Expect(p.reconciler.Delete(t.Context(), engine)).To(gomega.Succeed())
	nextEngine := runnersReplica(engine.Name, v1beta1.EngineComponent, 9000)
	nextEngine.UID = "next-replica"
	g.Expect(p.reconciler.Create(t.Context(), nextEngine)).To(gomega.Succeed())
	run(second, 0)
	run(replacement, 1)
	run(replacement, 0)
}

func heldEvents(recorder *record.FakeRecorder) int {
	n := 0
	for {
		select {
		case e := <-recorder.Events:
			if strings.Contains(e, ReasonReplicaRefHeld) {
				n++
			}
		default:
			return n
		}
	}
}

// A service without a rollout block releases the fields it held, and a
// replica another standing service holds is reported once and left as it
// is.
func TestComposeReferencedReplicas_ReleasesWithoutARolloutAndLeavesAnotherHolders(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	held := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	held.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue("svc")}
	held.Spec.Paused = true
	held.Spec.PairingProtocol = ptr.To("nixl-v2")
	other := runnersReplica("router-a", v1beta1.RouterComponent, 8000)
	other.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue("other")}
	other.Spec.Paused = true
	p, recorder := referencedPass(t, isvc, held, other, otherService())
	next, err := runPassSteps(context.Background(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	engine := readReferenced(t, p, "pool-a")
	g.Expect(engine.Annotations).NotTo(gomega.HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey))
	g.Expect(engine.Spec.Paused).To(gomega.BeFalse())
	g.Expect(engine.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("nixl-v2")))
	router := readReferenced(t, p, "router-a")
	g.Expect(irprojector.ComposedFieldsHolder(router)).To(gomega.Equal("other"))
	g.Expect(router.Spec.Paused).To(gomega.BeTrue())

	// With a rollout declared, the other holder's replica is reported once,
	// not on every pass.
	rolloutOverReferenced(isvc, "")
	saved := &v1beta1.InferenceService{}
	g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(isvc), saved)).To(gomega.Succeed())
	saved.Spec.Rollout = isvc.Spec.Rollout.DeepCopy()
	g.Expect(p.reconciler.Update(t.Context(), saved)).To(gomega.Succeed())
	for range 3 {
		next, err = runPassSteps(context.Background(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(next).To(gomega.BeTrue())
	}
	g.Expect(irprojector.ComposedFieldsHolder(readReferenced(t, p, "pool-a"))).To(gomega.Equal("svc"))
	g.Expect(irprojector.ComposedFieldsHolder(readReferenced(t, p, "router-a"))).To(gomega.Equal("other"))
	g.Expect(heldEvents(recorder)).To(gomega.Equal(1), "one ReplicaRefHeld event per holder")
}

// A replica held by a service that is gone is taken over by the service
// that names it, with no held report.
func TestComposeReferencedReplicas_TakesOverAHoldWhoseServiceIsGone(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	rolloutOverReferenced(isvc, "")
	stale := runnersReplica("router-a", v1beta1.RouterComponent, 8000)
	stale.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue("gone")}
	stale.Spec.Paused = true
	p, recorder := referencedPass(t, isvc, runnersReplica("pool-a", v1beta1.EngineComponent, 9000), stale)
	next, err := runPassSteps(context.Background(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	router := readReferenced(t, p, "router-a")
	g.Expect(irprojector.ComposedFieldsHolder(router)).To(gomega.Equal("svc"))
	g.Expect(router.Spec.Paused).To(gomega.BeFalse(), "the pause follows the service that took the replica over")
	g.Expect(heldEvents(recorder)).To(gomega.BeZero())
}

// A deleted service releases the fields it holds on every replica it names,
// skips a replica that is gone, and goes on past a release the webhook
// refuses, which it reports.
func TestReleaseReferencedReplicas_OnDeletion(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	isvc.Spec.ReplicaRefs.Decoder = []string{"pool-d"}
	rolloutOverReferenced(isvc, "nixl-v2")
	held := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	held.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue("svc")}
	held.Spec.PairingProtocol = ptr.To("nixl-v2")
	refused := runnersReplica("router-a", v1beta1.RouterComponent, 8000)
	refused.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue("svc")}
	refused.Spec.Paused = true
	p, recorder := referencedPass(t, isvc, held, refused)
	base := p.reconciler.Client.(client.WithWatch)
	p.reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if obj.GetName() == "router-a" {
				return apierrors.NewForbidden(v1beta1.Resource("inferencereplicas"), "router-a", fmt.Errorf("the webhook refuses"))
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	g.Expect(p.releaseReferencedReplicas(context.Background())).To(gomega.Succeed())
	engine := readReferenced(t, p, "pool-a")
	g.Expect(engine.Annotations).NotTo(gomega.HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey))
	g.Expect(engine.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("nixl-v2")))
	router := readReferenced(t, p, "router-a")
	g.Expect(irprojector.ComposedFieldsHolder(router)).To(gomega.Equal("svc"), "the refused release leaves the fields")
	g.Expect(recorder.Events).To(gomega.Receive(gomega.ContainSubstring(ReasonReplicaRefReleaseDenied)))
}

// A canary group over the referenced engine sizes the step's partition on
// the replica's own count and writes it; a rollback target the canary wrote
// on the replica survives the service's next pass.
func TestComposeReferencedReplicas_CanaryPartitionAndRollbackTargetOnTheReferencedEngine(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := referencingService("pool-a", "router-a")
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 50},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}},
	}}}
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	engine.Spec.Replicas = ptr.To(int32(4))
	engine.Spec.Pacing = &v1beta1.InferenceReplicaPacing{RollbackToRevision: ptr.To("pool-a-engine-rev1")}
	p, _ := referencedPass(t, isvc, engine, runnersReplica("router-a", v1beta1.RouterComponent, 8000))
	next, err := runPassSteps(context.Background(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	got := readReferenced(t, p, "pool-a")
	g.Expect(got.Spec.Pacing).NotTo(gomega.BeNil())
	g.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(2))), "step 0 at 50%% of the replica's 4 holds 2")
	g.Expect(got.Spec.Pacing.RollbackToRevision).To(gomega.HaveValue(gomega.Equal("pool-a-engine-rev1")), "the canary's rollback target stays")
	g.Expect(irprojector.ComposedFieldsHolder(got)).To(gomega.Equal("svc"))
	router := readReferenced(t, p, "router-a")
	g.Expect(router.Spec.Pacing).To(gomega.BeNil(), "no canary governs the router")
}

func TestServiceKeepsThePauseWhenItsRolloutResumes(t *testing.T) {
	service := referencingService("pool-a", "")
	before := service.DeepCopy()
	service.Generation++
	rolloutOverReferenced(service, "")
	service.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	engine.Spec.Replicas = ptr.To(int32(4))
	engine.Spec.Paused = true
	engine.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(service.Name)}
	p, _ := referencedPass(t, service, engine)
	p.isvc = before
	next, err := runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	got := readReferenced(t, p, engine.Name)
	if err != nil || !got.Spec.Paused || irprojector.ComposedFieldsHolder(got) != service.Name {
		t.Fatalf("the service resumed with four instances: paused=%t holder=%q err=%v", got.Spec.Paused, irprojector.ComposedFieldsHolder(got), err)
	}
	if next || !p.result.Requeue {
		t.Fatalf("expected a fresh pass for the resumed rollout, got next=%t result=%+v", next, p.result)
	}
}

func TestReferencedCanaryReadsTheStepOnEachWrite(t *testing.T) {
	for _, tc := range []struct {
		name      string
		partition int32
		patches   int
	}{
		{"current step", 1, 1},
		{"failed before write", 4, 0},
		{"failed before retry", 4, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			service := referencingService("pool-a", "")
			role := v1beta1.EngineComponent
			service.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{role},
				Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
					{Capacity: intstr.FromInt(1), Traffic: 25}, {Capacity: intstr.FromString("100%"), Traffic: 100},
				}},
			}}}
			service.Status.Components[role] = v1beta1.ComponentStatusSpec{
				RolloutPhase: v1beta1.RolloutPhaseCanarying, Canary: &v1beta1.CanaryStatus{CurrentStep: 1},
			}
			engine := runnersReplica("pool-a", role, 9000)
			engine.Spec.Replicas = ptr.To(int32(4))
			engine.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(int32(4))}
			engine.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(service.Name)}
			p, _ := referencedPass(t, service, engine)
			store := p.reconciler.Client.(client.WithWatch)
			p.isvc = service.DeepCopy()
			failStep := func() {
				current := &v1beta1.InferenceService{}
				g.Expect(store.Get(t.Context(), client.ObjectKeyFromObject(service), current)).To(gomega.Succeed())
				status := current.Status.Components[role]
				status.RolloutPhase = v1beta1.RolloutPhaseFailed
				current.Status.Components[role] = status
				g.Expect(store.Status().Update(t.Context(), current)).To(gomega.Succeed())
			}
			if tc.name == "failed before write" {
				failStep()
			}
			patches := 0
			p.reconciler.Client = interceptor.NewClient(store, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*v1beta1.InferenceReplica); ok {
						patches++
						if tc.name == "failed before retry" && patches == 1 {
							failStep()
							return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), engine.Name, fmt.Errorf("replica changed"))
						}
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			next, err := runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(next).To(gomega.BeTrue())
			got := readReferenced(t, p, engine.Name)
			g.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(tc.partition)))
			g.Expect(patches).To(gomega.Equal(tc.patches))
		})
	}
}

func routerBackendPass(t *testing.T, service *v1beta1.InferenceService, router *v1beta1.InferenceReplica, objects ...client.Object) *servicePass {
	t.Helper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "router-0", Namespace: service.Namespace, Labels: map[string]string{
		constants.InferenceServicePodLabelKey: router.Name, constants.OMEComponentLabel: string(router.Spec.Component),
		query.LabelRevisionHash: "aaaaaaaa", query.LabelManagedBy: query.ManagedByOMENative,
	}}}
	p, _ := referencedPass(t, service, append(objects, router, pod)...)
	p.reconciler.Clientset = kubefake.NewClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName,
	}})
	return p
}

func TestTwoServicesLeaveAnUnclaimedRoutersBackendAlone(t *testing.T) {
	g := gomega.NewWithT(t)
	service, other := referencingService("pool-a", "router-a"), otherService()
	role := v1beta1.RouterComponent
	router := runnersReplica("router-a", role, 8000)
	ports := router.Spec.Runners[0].Template.Spec.Containers[0].Ports
	backend, err := coordination.BuildPerRevisionRoutingService(other, role, "aaaaaaaa", coordination.RevisionRoutingSelector{}, ports, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	p := routerBackendPass(t, service, router, other, backend)

	// The cache has seen one service. The API server holds both services that reference the router.
	earlier, _ := newReferencedReconciler(t, service)
	p.reconciler.Client = interceptor.NewClient(p.reconciler.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1beta1.InferenceServiceList); ok {
				return earlier.List(ctx, list, opts...)
			}
			return c.List(ctx, list, opts...)
		},
	})
	_, err = runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas, p.reconcileCoordination})
	g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(backend), backend)).To(gomega.Succeed())
	g.Expect(metav1.GetControllerOf(backend).UID).To(gomega.Equal(other.UID), "two services reference the router and neither has claimed it")
	g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
}

func TestRouterBackendCreationChecksTheCurrentHolder(t *testing.T) {
	t.Run("coordination", func(t *testing.T) { checkRouterBackendCreation(t, false) })
	t.Run("canary", func(t *testing.T) { checkRouterBackendCreation(t, true) })
}

func checkRouterBackendCreation(t *testing.T, canary bool) {
	t.Helper()
	g := gomega.NewWithT(t)
	service, holder := referencingService("pool-a", "router-a"), otherService()
	rolloutOverReferenced(service, "")
	role := v1beta1.RouterComponent
	if canary {
		group := &service.Spec.Rollout.Groups[0]
		group.Components = []v1beta1.ComponentType{role}
		group.Canary = &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}}
	}
	router := runnersReplica("router-a", role, 8000)
	router.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(service.Name)}
	headless, err := coordination.BuildPerRevisionHeadlessService(holder, role, "aaaaaaaa")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	p := routerBackendPass(t, service, router, holder, headless)
	_, err = runPassSteps(t.Context(), []passStep{p.frontReferencedRoles, p.composeReferencedReplicas})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	earlier, _ := newReferencedReconciler(t, service, readReferenced(t, p, router.Name))
	changeRouterHolder(t, p, router.Name, holder.Name)
	p.reconciler.Client = interceptor.NewClient(p.reconciler.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *v1beta1.InferenceService, *v1beta1.InferenceReplica:
				return earlier.Get(ctx, key, obj, opts...)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	_, err = runPassSteps(t.Context(), []passStep{p.dispatchCanaryGroups, p.reconcileCoordination})
	g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
	g.Expect(p.reconciler.Get(t.Context(), client.ObjectKeyFromObject(headless), headless)).To(gomega.Succeed())
	g.Expect(metav1.IsControlledBy(headless, holder)).To(gomega.BeTrue())
	routing := &corev1.Service{}
	key := client.ObjectKey{Namespace: service.Namespace, Name: coordination.PerRevisionServiceName(router.Name, role, "aaaaaaaa")}
	err = p.reconciler.Get(t.Context(), key, routing)
	g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "the old service created the routing backend with owners %v", routing.OwnerReferences)
}

func TestDeletingServiceKeepsThePauseOfItsReplacement(t *testing.T) {
	before := referencingService("pool-a", "")
	current := before.DeepCopy()
	current.UID = "second"
	rolloutOverReferenced(current, "")
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	engine.Spec.Paused = true
	engine.Spec.Replicas = ptr.To(int32(4))
	engine.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(current.Name)}
	p, _ := referencedPass(t, current, engine)
	p.isvc = before
	if err := p.releaseReferencedReplicas(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := readReferenced(t, p, engine.Name)
	if !got.Spec.Paused || irprojector.ComposedFieldsHolder(got) != current.Name {
		t.Fatalf("the deleted service changed the four-instance engine: paused=%v holder=%q", got.Spec.Paused, irprojector.ComposedFieldsHolder(got))
	}
}

func TestDeletionRetriesAnUnreadableService(t *testing.T) {
	service := referencingService("pool-a", "")
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	engine.Spec.Paused = true
	engine.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(service.Name)}
	p, recorder := referencedPass(t, service, engine)
	p.reconciler.APIReader = interceptor.NewClient(p.reconciler.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok {
				return apierrors.NewForbidden(v1beta1.Resource("inferenceservices"), key.Name, fmt.Errorf("service read refused"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	err := p.releaseReferencedReplicas(t.Context())
	if !apierrors.IsForbidden(err) || !readReferenced(t, p, engine.Name).Spec.Paused || len(recorder.Events) != 0 {
		t.Fatalf("a refused service read should leave the replica paused and retry, got %v and %d events", err, len(recorder.Events))
	}
}

func TestDeletionReadsTheServiceAgainAfterAConflict(t *testing.T) {
	service := referencingService("pool-a", "")
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	engine.Spec.Paused = true
	engine.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: irprojector.ComposedFieldsAnnotationValue(service.Name)}
	p, _ := referencedPass(t, service, engine)
	store := p.reconciler.Client.(client.WithWatch)
	writes := 0
	p.reconciler.Client = interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			writes++
			if writes > 1 {
				return c.Patch(ctx, obj, patch, opts...)
			}
			if err := c.Delete(ctx, service); err != nil {
				return err
			}
			replacement := service.DeepCopy()
			replacement.UID = "second"
			replacement.ResourceVersion = ""
			rolloutOverReferenced(replacement, "")
			if err := c.Create(ctx, replacement); err != nil {
				return err
			}
			return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), engine.Name, fmt.Errorf("replica changed during cleanup"))
		},
	})
	if err := p.releaseReferencedReplicas(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := readReferenced(t, p, engine.Name)
	if writes != 1 || !got.Spec.Paused || irprojector.ComposedFieldsHolder(got) != service.Name {
		t.Fatalf("expected one refused patch and a paused engine after replacement, got %d patches and paused=%v", writes, got.Spec.Paused)
	}
}

func TestReferencedServiceUsesCurrentReadinessForItsRoute(t *testing.T) {
	g := gomega.NewWithT(t)
	service := referencingService("pool-a", "")
	engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	r := reconcilerForReferencedIngress(t, service, engine)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(service)}
	for range 2 {
		_, err := r.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(r.Get(t.Context(), req.NamespacedName, service)).To(gomega.Succeed())
		ready := service.Status.GetCondition(knapis.ConditionReady)
		g.Expect(ready).NotTo(gomega.BeNil())
		g.Expect(ready.Reason).To(gomega.Equal("ComponentNotReady"))
	}
	route := &networkingv1.Ingress{}
	g.Expect(apierrors.IsNotFound(r.Get(t.Context(), req.NamespacedName, route))).To(gomega.BeTrue())

	g.Expect(r.Get(t.Context(), client.ObjectKeyFromObject(engine), engine)).To(gomega.Succeed())
	engine.Status.Replicas, engine.Status.AvailableReplicas = 1, 1
	engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 1, 1
	g.Expect(r.Update(t.Context(), engine)).To(gomega.Succeed())
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(r.Get(t.Context(), req.NamespacedName, route)).To(gomega.Succeed())
	g.Expect(route.Spec.Rules).NotTo(gomega.BeEmpty())
}

func reconcilerForReferencedIngress(t *testing.T, service *v1beta1.InferenceService, engine *v1beta1.InferenceReplica) *InferenceServiceReconciler {
	t.Helper()
	r, _ := newReferencedReconciler(t, service, engine)
	r.Clientset = kubefake.NewClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName},
		Data: map[string]string{
			controllerconfig.DeployConfigName:     `{"defaultDeploymentMode":"RawDeployment"}`,
			controllerconfig.IngressConfigKeyName: `{"ingressDomain":"example.com","domainTemplate":"{{ .Name }}.{{ .Namespace }}.{{ .IngressDomain }}","urlScheme":"http"}`,
		},
	})
	return r
}

func TestReferencedRolloutUsesCurrentReadinessForItsRoute(t *testing.T) {
	for _, tc := range []struct {
		name     string
		previous corev1.ConditionStatus
		ready    bool
	}{
		{name: "engine became ready", previous: corev1.ConditionFalse, ready: true},
		{name: "engine lost readiness", previous: corev1.ConditionTrue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			service := referencingService("pool-a", "")
			service.Finalizers = []string{inferenceServiceFinalizer}
			service.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{v1beta1testing.RoleGroup(v1beta1.EngineComponent, false)}}
			engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
			engine.Generation = 1
			engine.Spec.Replicas = ptr.To(int32(1))
			engine.Status.Replicas, engine.Status.UpdatedReplicas = 1, 1
			engine.Status.CurrentRevision, engine.Status.UpdateRevision = "pool-a-aaaaaaaa", "pool-a-aaaaaaaa"
			engine.Status.ObservedGeneration = engine.Generation
			r := reconcilerForReferencedIngress(t, service, engine)
			key := client.ObjectKeyFromObject(service)
			for range 2 {
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			g.Expect(apierrors.IsNotFound(r.Get(t.Context(), key, &networkingv1.Ingress{}))).To(gomega.BeTrue())
			g.Expect(r.Get(t.Context(), key, service)).To(gomega.Succeed())
			service.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Type: v1beta1.EngineReady, Status: tc.previous})
			g.Expect(r.Status().Update(t.Context(), service)).To(gomega.Succeed())
			if tc.ready {
				g.Expect(r.Get(t.Context(), client.ObjectKeyFromObject(engine), engine)).To(gomega.Succeed())
				engine.Status.Replicas, engine.Status.AvailableReplicas = 1, 1
				engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 1, 1
				g.Expect(r.Update(t.Context(), engine)).To(gomega.Succeed())
			}
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			var route networkingv1.Ingress
			err = r.Get(t.Context(), key, &route)
			if tc.ready {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(route.Spec.Rules).NotTo(gomega.BeEmpty())
			} else {
				g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "the engine cannot serve this route")
			}
		})
	}
}

func TestReferencedRouteKeepsTheNewerReadyReason(t *testing.T) {
	g := gomega.NewWithT(t)
	cached, desired := serviceWaitingForItsRoute()
	live := cached.DeepCopy()
	live.ResourceVersion = "2"
	live.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Status: corev1.ConditionFalse, Reason: "InsufficientAvailable"})
	r, _ := newReferencedReconciler(t, live)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if svc, ok := obj.(*v1beta1.InferenceService); ok && key == client.ObjectKeyFromObject(cached) {
				cached.DeepCopyInto(svc)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	err := r.FlushStatusThenConsume(t.Context(), desired, constants.OMENative, nil, canary.NewBase(cached))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(r.APIReader.Get(t.Context(), client.ObjectKeyFromObject(live), live)).To(gomega.Succeed())
	g.Expect(live.Status.GetCondition(knapis.ConditionReady).Reason).To(gomega.Equal("InsufficientAvailable"))
}

func TestReferencedRouteKeepsTheReasonWrittenBeforeTheFlush(t *testing.T) {
	g := gomega.NewWithT(t)
	service, desired := serviceWaitingForItsRoute()
	stored := service.DeepCopy()
	stored.ResourceVersion = "2"
	r, _ := newReferencedReconciler(t, stored)
	g.Expect(r.FlushStatusThenConsume(t.Context(), desired, constants.OMENative, nil, canary.NewBase(service))).To(gomega.Succeed())
	g.Expect(r.APIReader.Get(t.Context(), client.ObjectKeyFromObject(stored), stored)).To(gomega.Succeed())
	g.Expect(stored.Status.GetCondition(knapis.ConditionReady).Reason).To(gomega.Equal("NoReplicas"))
}

func serviceWaitingForItsRoute() (*v1beta1.InferenceService, *v1beta1.InferenceService) {
	cached := referencingService("pool-a", "")
	cached.ResourceVersion = "1"
	wait := &knapis.Condition{Status: corev1.ConditionFalse, Reason: "ComponentNotReady", Message: "route waits for the engine"}
	cached.Status.SetCondition(v1beta1.IngressReady, wait)
	cached.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Status: corev1.ConditionFalse, Reason: "NoReplicas"})
	desired := cached.DeepCopy()
	desired.Status.SetCondition(v1beta1.IngressReady, wait)
	return cached, desired
}

func TestReferencedPodsKeepTheirRevisionOnRelease(t *testing.T) {
	for _, action := range []string{"remove rollout", "delete service", "transfer without protocol"} {
		t.Run(action, func(t *testing.T) {
			g := gomega.NewWithT(t)
			service := referencingService("pool-a", "")
			rolloutOverReferenced(service, "pair-v1")
			service.Finalizers = []string{inferenceServiceFinalizer}
			engine := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
			engine.UID, engine.Generation = "engine-uid", 1
			engine.Spec.Replicas = ptr.To(int32(4))
			c, sr, rr := controllersForReferencedPods(t, service, engine)
			reconcile := func(r reconcile.Reconciler, obj client.Object) {
				t.Helper()
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(obj)})
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			reconcile(sr, service)
			g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(engine), engine)).To(gomega.Succeed())
			g.Expect(irprojector.ComposedFieldsHolder(engine)).To(gomega.Equal(service.Name))
			g.Expect(engine.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("pair-v1")))
			for range 4 {
				reconcile(rr, engine)
			}
			readyReferencedPods(t, c, engine, rr.Expectations)
			reconcile(rr, engine)
			revisionUID, before := referencedPodRevisions(t, c, engine)
			g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(service), service)).To(gomega.Succeed())
			holder := ""
			if action == "delete service" {
				g.Expect(c.Delete(t.Context(), service)).To(gomega.Succeed())
			} else {
				service.Spec.Rollout = nil
				g.Expect(c.Update(t.Context(), service)).To(gomega.Succeed())
			}
			if action == "transfer without protocol" {
				next := referencingService(engine.Name, "")
				next.Name, next.UID = "next", "next-uid"
				rolloutOverReferenced(next, "")
				g.Expect(c.Create(t.Context(), next)).To(gomega.Succeed())
				reconcile(sr, next)
				holder = next.Name
			} else {
				reconcile(sr, service)
			}
			// The API server advances the generation on a spec edit. The fake client stores it as supplied.
			originalSpec := engine.Spec.DeepCopy()
			g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(engine), engine)).To(gomega.Succeed())
			if !reflect.DeepEqual(&engine.Spec, originalSpec) {
				engine.Generation++
				g.Expect(c.Update(t.Context(), engine)).To(gomega.Succeed())
			}
			for range 4 {
				reconcile(rr, engine)
				currentRevisionUID, after := referencedPodRevisions(t, c, engine)
				g.Expect(currentRevisionUID).To(gomega.Equal(revisionUID))
				if !maps.Equal(before, after) {
					t.Fatalf("pod UIDs and revisions changed from %v to %v", before, after)
				}
			}
			g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(engine), engine)).To(gomega.Succeed())
			g.Expect(irprojector.ComposedFieldsHolder(engine)).To(gomega.Equal(holder))
			g.Expect(engine.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("pair-v1")))
		})
	}
}

func referencedPodRevisions(t *testing.T, c client.Reader, ir *v1beta1.InferenceReplica) (types.UID, map[types.UID]string) {
	t.Helper()
	g := gomega.NewWithT(t)
	pods := &corev1.PodList{}
	revisions := &appsv1.ControllerRevisionList{}
	g.Expect(c.List(t.Context(), revisions, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	g.Expect(revisions.Items).To(gomega.HaveLen(1), "a release must keep the same ControllerRevision")
	g.Expect(revisions.Items[0].UID).NotTo(gomega.BeEmpty())
	g.Expect(metav1.IsControlledBy(&revisions.Items[0], ir)).To(gomega.BeTrue())
	g.Expect(c.List(t.Context(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	g.Expect(pods.Items).To(gomega.HaveLen(4))
	result := map[types.UID]string{}
	for _, pod := range pods.Items {
		g.Expect(metav1.IsControlledBy(&pod, ir)).To(gomega.BeTrue())
		g.Expect(pod.DeletionTimestamp).To(gomega.BeNil())
		g.Expect(pod.UID).NotTo(gomega.BeEmpty())
		hash := pod.Labels[query.LabelRevisionHash]
		g.Expect(hash).NotTo(gomega.BeEmpty())
		g.Expect(revisions.Items[0].Name).To(gomega.HaveSuffix("-" + hash))
		result[pod.UID] = hash
	}
	g.Expect(result).To(gomega.HaveLen(4), "each pod has its own UID")
	return revisions.Items[0].UID, result
}

func readyReferencedPods(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, expectations *workloadtypes.Expectations) {
	t.Helper()
	g := gomega.NewWithT(t)
	pods := &corev1.PodList{}
	g.Expect(c.List(t.Context(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	for i := range pods.Items {
		pod := &pods.Items[i]
		idx, ok := query.InstanceIdxFromLabels(pod)
		g.Expect(ok).To(gomega.BeTrue())
		expectations.ObservedCreate(ir.Namespace, ir.Name, workloadtypes.ComponentType(ir.Spec.Component), idx)
		pod.Spec.NodeName = "node-a"
		g.Expect(c.Update(t.Context(), pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady, query.ServingConditionType} {
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: kind, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()})
		}
		g.Expect(c.Status().Update(t.Context(), pod)).To(gomega.Succeed())
	}
}

func TestReferencedWriteAfterServiceOrReplicaChanges(t *testing.T) {
	count := 0
	for _, row := range testutil.Combinations(
		"claim delete",
		"same recreated removed-role gone stopped paused",
		"same new-uid new-role gone",
		"free self other",
	) {
		if row[0] == "delete" && row[1] != "same" && row[1] != "gone" && row[1] != "recreated" {
			continue
		}
		if row[2] == "gone" && row[3] != "free" {
			continue
		}
		count++
		action, service, replica, holder := row[0], row[1], row[2], row[3]
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			want := "intact"
			switch {
			case replica == "gone":
				want = "absent"
			case replica == "same" && action == "claim" && service == "same" && holder != "other":
				want = "claimed"
			case replica == "same" && action == "delete" && (service == "same" || service == "gone") && holder == "self":
				want = "cleared"
			}
			if got := serviceWriteResult(t, row); got != want {
				t.Fatalf("stored fields=%s, want %s", got, want)
			}
		})
	}
	if count != 90 {
		t.Fatalf("ran %d cases, want 90", count)
	}
}

func serviceWriteResult(t *testing.T, a []string) string {
	call, serviceState, replicaState, holder := a[0], a[1], a[2], a[3]
	cachedService := referencingService("pool-a", "")
	cachedService.Finalizers = []string{inferenceServiceFinalizer}
	cachedService.ResourceVersion = "30"
	cachedService.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{v1beta1testing.RoleGroup(v1beta1.EngineComponent, false)}}
	if call == "delete" {
		now := metav1.Now()
		cachedService.DeletionTimestamp = &now
	}
	current := cachedService.DeepCopy()
	if serviceState != "same" {
		current.ResourceVersion = "31"
	}
	switch serviceState {
	case "recreated":
		current.UID = "replacement-service"
		current.DeletionTimestamp = nil
		current.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	case "removed-role":
		current.Generation++
		current.Spec.ReplicaRefs.Engine = []string{"pool-b"}
	case "stopped":
		current.Generation++
		current.Spec.Rollout = nil
	case "paused":
		current.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	}
	snapshot := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	snapshot.UID = "original-engine"
	snapshot.ResourceVersion = "20"
	pauseFourInstances(snapshot)
	names := map[string]string{"free": "", "self": cachedService.Name, "other": "other"}
	setReplicaHolder(snapshot, names[holder])
	ir := snapshot.DeepCopy()
	if replicaState == "new-uid" || replicaState == "new-role" {
		ir.UID = "replacement-replica"
		ir.ResourceVersion = "21"
	}
	if replicaState == "new-role" {
		ir.Spec.Component = v1beta1.RouterComponent
	}
	var objects []client.Object
	if serviceState != "gone" {
		objects = append(objects, current)
	}
	if replicaState != "gone" {
		objects = append(objects, ir)
	}
	if holder == "other" {
		rival := referencingService("pool-a", "")
		rival.Name, rival.UID = "other", "other-uid"
		rival.Spec.Rollout = cachedService.Spec.Rollout.DeepCopy()
		objects = append(objects, rival)
	}
	r := newReplicaPortWaitReconciler(t, objects...)
	live := r.Client.(client.WithWatch)
	r.APIReader = live
	r.Client = fakeclient.Wrap(t, live, fakeclient.StaleRead(cachedService, snapshot))
	_, _ = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cachedService)})
	return referencedFieldsAfterWrite(t, live, ir, cachedService.Name)
}

func referencedFieldsAfterWrite(t *testing.T, c client.Reader, original *v1beta1.InferenceReplica, service string) string {
	t.Helper()
	got := &v1beta1.InferenceReplica{}
	err := c.Get(t.Context(), client.ObjectKeyFromObject(original), got)
	if apierrors.IsNotFound(err) {
		return "absent"
	}
	if err != nil {
		t.Fatal(err)
	}
	if got.UID != original.UID {
		t.Fatalf("replica UID=%s, want %s", got.UID, original.UID)
	}
	if reflect.DeepEqual(got.Spec, original.Spec) && reflect.DeepEqual(got.Annotations, original.Annotations) {
		return "intact"
	}
	want := original.Spec.DeepCopy()
	want.Paused, want.PauseMode = false, ""
	want.Pacing.Partition, want.Pacing.RollbackToRevision = nil, nil
	if !reflect.DeepEqual(got.Spec, *want) {
		t.Fatalf("stored spec=%+v, want %+v", got.Spec, want)
	}
	mark, held := got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]
	if !held {
		return "cleared"
	}
	if mark == constants.InferenceReplicaComposedFieldsValue(service) {
		return "claimed"
	}
	return fmt.Sprintf("unexpected holder %q", mark)
}

func setReplicaHolder(ir *v1beta1.InferenceReplica, name string) {
	if name != "" {
		ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: constants.InferenceReplicaComposedFieldsValue(name)}
	}
}

func TestReferencedOwnerBeforeAWriteAndOnRetry(t *testing.T) {
	count := 0
	include := v1beta1testing.SelectOwnershipCases()
	for _, write := range testutil.Combinations("compose delete", "before retry", "self free other", "accepted forbidden") {
		states := testutil.Combinations("same recreated", "active deleting", "same edited removed", "same elsewhere", "off on "+constants.PausedRolloutFreezeValue)
		states = append(states, []string{"gone", "-", "-", "-", "-"}, []string{"unreadable", "-", "-", "-", "-"})
		for _, state := range states {
			identity, lifecycle, ref := state[0], state[1], state[3]
			if identity == "same" && (ref == "elsewhere" || (write[0] == "delete" && lifecycle == "active")) {
				continue
			}
			row := append(slices.Clone(write), state...)
			count++
			want := "intact"
			switch {
			case write[3] == "forbidden":
			case write[0] == "delete" && write[2] == "self" && (identity == "same" || identity == "gone"):
				want = "cleared"
			case write[0] == "compose" && write[2] != "other" && identity == "same" && lifecycle == "active" && state[2] == "same" && ref == "same" && state[4] == "off":
				want = "claimed"
			}
			if !include(row) && want == "intact" {
				continue
			}
			t.Run(strings.Join(row, "/"), func(t *testing.T) {
				if got := attemptedReplicaWrite(t, row); got != want {
					t.Fatalf("stored fields=%s, want %s", got, want)
				}
			})
		}
	}
	if count != 1236 {
		t.Fatalf("generated %d cases, want 1236", count)
	}
}

func attemptedReplicaWrite(t *testing.T, a []string) string {
	action, timing, holder, patch := a[0], a[1], a[2], a[3]
	identity, lifecycle, rollout, ref, pause := a[4], a[5], a[6], a[7], a[8]
	svc := referencingService("pool-a", "")
	svc.ResourceVersion = "30"
	svc.Finalizers = []string{inferenceServiceFinalizer}
	svc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{v1beta1testing.RoleGroup(v1beta1.EngineComponent, false)}}
	dt := metav1.Now()
	if action == "delete" {
		svc.DeletionTimestamp = &dt
	}
	current := serviceDuringWrite(svc, dt, identity, lifecycle, rollout, ref, pause)
	ir := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	ir.UID, ir.ResourceVersion = "ir-a", "20"
	pauseFourInstances(ir)
	setReplicaHolder(ir, map[string]string{"self": svc.Name, "other": "rival", "free": ""}[holder])
	objects := []client.Object{svc, ir}
	if holder == "other" {
		rival := svc.DeepCopy()
		rival.Name, rival.UID, rival.DeletionTimestamp = "rival", "rival-uid", nil
		objects = append(objects, rival)
	}
	r := newReplicaPortWaitReconciler(t, objects...)
	store := r.Client.(client.WithWatch)
	retried := false
	r.APIReader = interceptor.NewClient(store, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		got, ok := obj.(*v1beta1.InferenceService)
		if ok && key == client.ObjectKeyFromObject(svc) && (timing == "before" || retried) {
			switch identity {
			case "gone":
				return apierrors.NewNotFound(v1beta1.Resource("inferenceservices"), svc.Name)
			case "unreadable":
				return apierrors.NewForbidden(v1beta1.Resource("inferenceservices"), svc.Name, fmt.Errorf("read refused"))
			}
			current.DeepCopyInto(got)
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	r.Client = interceptor.NewClient(store, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
		if _, ok := obj.(*v1beta1.InferenceReplica); ok {
			if timing == "retry" && !retried {
				retried = true
				return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), ir.Name, fmt.Errorf("version changed"))
			}
			if patch == "forbidden" {
				return apierrors.NewForbidden(v1beta1.Resource("inferencereplicas"), ir.Name, fmt.Errorf("patch refused"))
			}
		}
		return c.Patch(ctx, obj, p, opts...)
	}})
	_, _ = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)})
	return referencedFieldsAfterWrite(t, store, ir, svc.Name)
}

func serviceDuringWrite(svc *v1beta1.InferenceService, dt metav1.Time, identity, lifecycle, rollout, ref, pause string) *v1beta1.InferenceService {
	current := svc.DeepCopy()
	current.DeletionTimestamp = nil
	if lifecycle == "deleting" {
		current.DeletionTimestamp = &dt
	}
	if identity == "recreated" {
		current.UID = "new-service"
	}
	if rollout == "edited" {
		current.Generation++
		current.Spec.Rollout.PairingProtocol = ptr.To("v2")
	} else if rollout == "removed" {
		current.Generation++
		current.Spec.Rollout = nil
	}
	if ref == "elsewhere" {
		current.Spec.ReplicaRefs.Engine = []string{"pool-b"}
	}
	if pause == constants.PausedRolloutFreezeValue {
		current.Annotations = map[string]string{constants.PausedRolloutAnnotation: constants.PausedRolloutFreezeValue}
	} else if pause == "on" {
		current.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	}
	return current
}

func TestReferencedCanaryPartitionOnEachWrite(t *testing.T) {
	count := 0
	include := v1beta1testing.SelectOwnershipCases()
	for _, row := range testutil.Combinations("first last failed timeout", "first last failed timeout", "0 1 2 3 4", "0 1 2 3 4", "before retry") {
		count++
		if !include(row) {
			continue
		}
		cachedStep, liveStep, cachedPartition, storedPartition := row[0], row[1], row[2], row[3]
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			target := map[string]string{"first": "3", "last": "1", "failed": "4", "timeout": "4"}[liveStep]
			got := storedCanaryPartition(t, row)
			// A pass that sees the current step and a different partition must correct it.
			// A stale or already satisfied pass may leave the stored value for the next pass.
			mustWrite := cachedStep == liveStep && cachedPartition != target
			if got != target && (mustWrite || got != storedPartition) {
				t.Fatalf("stored partition=%s, target=%s, started at %s", got, target, storedPartition)
			}
		})
	}
	if count != 800 {
		t.Fatalf("generated %d cases, want 800", count)
	}
}

func storedCanaryPartition(t *testing.T, a []string) string {
	role := v1beta1.EngineComponent
	group := v1beta1testing.RoleGroup(role, true)
	group.Canary.Steps = []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromInt(1), Traffic: 25},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	cached := referencingService("pool-a", "")
	cached.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}
	cached.Finalizers = []string{inferenceServiceFinalizer}
	cached.ResourceVersion = "30"
	cached.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-a", Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: group}}},
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: role, Revision: "bbbbbbbb", StableRevision: "aaaaaaaa"}},
	}}
	setEngineCanaryStep(cached, a[0])
	current := cached.DeepCopy()
	retry := a[4] == "retry"
	if !retry {
		setEngineCanaryStep(current, a[1])
	}
	current.ResourceVersion = "31"
	cachedReplica := runnersReplica("pool-a", role, 9000)
	cachedReplica.UID = "ir-a"
	cachedReplica.Generation = 2
	cachedReplica.Spec.Replicas = ptr.To(int32(4))
	cachedReplica.Status.ObservedGeneration = 1
	cachedReplica.Status.CurrentRevision, cachedReplica.Status.UpdateRevision = "pool-a-aaaaaaaa", "pool-a-bbbbbbbb"
	setReplicaHolder(cachedReplica, cached.Name)
	old, _ := strconv.Atoi(a[2])
	cachedReplica.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(int32(old))}
	ir := cachedReplica.DeepCopy()
	live, _ := strconv.Atoi(a[3])
	ir.Spec.Pacing.Partition = ptr.To(int32(live))
	r := newReplicaPortWaitReconciler(t, current, ir)
	store := r.Client.(client.WithWatch)
	r.APIReader = store
	write := func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if _, ok := obj.(*v1beta1.InferenceReplica); ok && retry {
			retry = false
			service := &v1beta1.InferenceService{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(cached), service); err != nil {
				t.Fatal(err)
			}
			setEngineCanaryStep(service, a[1])
			if err := c.Status().Update(ctx, service); err != nil {
				t.Fatal(err)
			}
			return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), ir.Name, fmt.Errorf("owner updated the replica"))
		}
		return c.Patch(ctx, obj, patch, opts...)
	}
	r.Client = fakeclient.Wrap(t, store, fakeclient.StaleRead(cached, cachedReplica),
		fakeclient.WithInterceptors(interceptor.Funcs{Patch: write}))
	_, _ = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cached)})
	got := &v1beta1.InferenceReplica{}
	if err := store.Get(t.Context(), client.ObjectKeyFromObject(ir), got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Pacing == nil || got.Spec.Pacing.Partition == nil {
		return "no partition"
	}
	return strconv.Itoa(int(*got.Spec.Pacing.Partition))
}

func setEngineCanaryStep(svc *v1beta1.InferenceService, step string) {
	cs := v1beta1.ComponentStatusSpec{
		RolloutPhase: v1beta1.RolloutPhaseCanarying,
		Canary:       &v1beta1.CanaryStatus{CurrentStep: 0, ObservedTrafficWeight: 25, CanaryRevisionHash: "bbbbbbbb", StableRevisionHash: "aaaaaaaa"},
	}
	if step == "last" {
		cs.Canary.CurrentStep = 1
	} else if step == "failed" || step == "timeout" {
		cs.RolloutPhase = v1beta1.RolloutPhaseFailed
		if step == "timeout" {
			cs.Canary.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureCapacityTimeout}
		}
	}
	svc.Status.Components[v1beta1.EngineComponent] = cs
}

func TestReferencedServiceWithOmittedSettings(t *testing.T) {
	count := 0
	for _, row := range testutil.Combinations("configured empty", "no-rollout no-count missing-replica no-port") {
		count++
		config, omitted := row[0], row[1]
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			want := "ready-to-front"
			if omitted == "missing-replica" {
				want = "missing"
			} else if omitted == "no-port" && config == "empty" {
				want = "needs-port"
			}
			if got := frontWithOptionalSettings(t, row); got != want {
				t.Fatalf("service=%s, want %s", got, want)
			}
		})
	}
	if count != 8 {
		t.Fatalf("ran %d cases, want 8", count)
	}
}

func frontWithOptionalSettings(t *testing.T, a []string) string {
	svc := referencingService("pool-a", "")
	ir := runnersReplica("pool-a", v1beta1.EngineComponent, 9000)
	var obj = []client.Object{svc}
	if a[1] != "no-count" {
		ir.Spec.Replicas = ptr.To(int32(2))
	}
	if a[1] == "no-port" {
		ir.Spec.Runners[0].Template.Spec.Containers[0].Ports = nil
	}
	if a[1] != "missing-replica" {
		obj = append(obj, ir)
	}
	r := newReplicaPortWaitReconciler(t, obj...)
	if a[0] == "empty" {
		r.Clientset = kubefake.NewClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
			Data: map[string]string{
				controllerconfig.DeployConfigName:     `{"defaultDeploymentMode":"RawDeployment"}`,
				controllerconfig.IngressConfigKeyName: `{"disableIngressCreation":true,"urlScheme":"http"}`,
			},
		})
	}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)})
	stored := &v1beta1.InferenceService{}
	if e := r.Get(t.Context(), client.ObjectKeyFromObject(svc), stored); e != nil {
		t.Fatal(e)
	}
	if cond := stored.Status.GetCondition(v1beta1.EngineReady); cond != nil && cond.Reason == ReasonReplicaRefMissing {
		return "missing"
	}
	if err != nil {
		if strings.Contains(err.Error(), "deploy.defaultContainerPort") {
			return "needs-port"
		}
		return "error " + err.Error()
	}
	for _, n := range []string{svc.Name, constants.EngineServiceName(svc.Name)} {
		got := &corev1.Service{}
		if e := r.Get(t.Context(), client.ObjectKey{Namespace: svc.Namespace, Name: n}, got); e != nil {
			return "service absent " + n
		}
		want := int32(9000)
		if a[1] == "no-port" {
			want = 9200
		}
		if len(got.Spec.Ports) != 1 || got.Spec.Ports[0].Port != want {
			return "wrong port " + n
		}
	}
	return "ready-to-front"
}

func pauseFourInstances(ir *v1beta1.InferenceReplica) {
	ir.Spec.Replicas = ptr.To(int32(4))
	ir.Spec.Paused = true
	ir.Spec.PauseMode = v1beta1.PauseModeFreeze
	ir.Spec.PairingProtocol = ptr.To("pair-v1")
	ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(int32(2)), RollbackToRevision: ptr.To("version1"), MaxUnavailable: ptr.To(intstr.FromInt(1))}
}

func controllersForReferencedPods(t *testing.T, service *v1beta1.InferenceService, engine *v1beta1.InferenceReplica) (client.WithWatch, *InferenceServiceReconciler, *inferencereplica.Reconciler) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.UIDsOnCreate(), fakeclient.WithObjects(service, engine),
		fakeclient.WithStatusSubresource(service, engine),
		fakeclient.WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&corev1.Pod{}, query.PodNodeNameField, query.PodNodeNameIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor))
	sr := newReplicaPortWaitReconciler(t)
	sr.Client, sr.APIReader = c, c
	rr := &inferencereplica.Reconciler{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(100),
		InstanceStatusTarget: irstatus.EncodingDenseV1, Expectations: workloadtypes.NewExpectations(), ScaleUpPodBatchSize: ptr.To(int32(4))}
	return c, sr, rr
}

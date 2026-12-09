package inferenceservice

import (
	"context"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestComponentRouteChangeEnqueuesTheServiceWhoseHostItCanTake(t *testing.T) {
	service := "model-engine"
	for _, name := range []string{constants.EngineServiceName(service), constants.RouterServiceName(service), constants.DecoderServiceName(service)} {
		route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: name}}
		want := []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: route.Namespace, Name: service}}}
		require.Equal(t, want, componentRouteToISVC(t.Context(), route))
	}
	route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "another-model"}}
	require.Empty(t, componentRouteToISVC(t.Context(), route))
}

func indexedReconciler(t *testing.T, objs ...client.Object) *InferenceServiceReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, discoveryv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).
		WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor).
		WithObjects(objs...).Build()
	return &InferenceServiceReconciler{Client: c, Log: logr.Discard()}
}

func referencingEngine(name, replica string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"}}
	if replica == "" {
		isvc.Spec.Engine = &v1beta1.EngineSpec{}
	} else {
		isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{replica}}
	}
	return isvc
}

func engineReplica(name, parent string) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", UID: types.UID(name + "-uid")},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	if parent != "" {
		ir.Spec.ParentRef = &v1beta1.ParentReference{Name: parent}
	}
	return ir
}

func requestNames(reqs []reconcile.Request) []string {
	names := make([]string, 0, len(reqs))
	for _, req := range reqs {
		names = append(names, req.NamespacedName.String())
	}
	sort.Strings(names)
	return names
}

func endpointWatchReconciler(t *testing.T) *InferenceServiceReconciler {
	t.Helper()
	isController := true
	ownedBy := func(name, apiVersion, kind, owner string) *corev1.Service {
		return &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: apiVersion, Kind: kind,
				Name: owner, UID: types.UID(owner + "-uid"), Controller: &isController,
			}},
		}}
	}
	ome := v1beta1.SchemeGroupVersion.String()
	stale := ownedBy("stale-engine-headless", ome, "InferenceReplica", "pool-a")
	stale.OwnerReferences[0].UID = "retired-uid"
	return indexedReconciler(t, stale,
		referencingEngine("svc", "pool-a"),
		referencingEngine("inline", ""),
		engineReplica("pool-a", ""),
		engineReplica("pool-b", ""),
		engineReplica("inline-engine", "inline"),
		ownedBy("pool-a-engine-headless", ome, "InferenceReplica", "pool-a"),
		ownedBy("pool-b-engine-headless", ome, "InferenceReplica", "pool-b"),
		ownedBy("pool-d-decoder-headless", ome, "InferenceReplica", "pool-d"),
		ownedBy("inline-engine-headless", ome, "InferenceReplica", "inline-engine"),
		ownedBy("pool-a-decoder-headless", ome, "InferenceService", "svc"),
		ownedBy("other-engine-headless", "serving.example.com/v1", "InferenceService", "foreign"),
		ownedBy("pool-a-engine-rev-abc", ome, "InferenceService", "svc"),
		ownedBy("pool-a-engine-rev-def", ome, "InferenceReplica", "pool-a"),
		ownedBy("custom-service", ome, "InferenceService", "svc"),
		ownedBy("custom-replica-service", ome, "InferenceReplica", "pool-a"),
		ownedBy("another-engine-headless", "serving.example.com/v1", "InferenceReplica", "pool-a"),
	)
}

func TestEndpointSliceToISVC(t *testing.T) {
	r := endpointWatchReconciler(t)
	slice := func(service string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
			Name: service + "-x7k2p", Namespace: "team-a",
			Labels: map[string]string{discoveryv1.LabelServiceName: service},
		}}
	}
	want := func(isvc string) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: isvc}}}
	}
	for _, tc := range []struct {
		name    string
		service string
		want    []reconcile.Request
	}{
		{"headless Service controlled by an InferenceService, by owner", "pool-a-decoder-headless", want("svc")},
		{"standalone replica, by reference", "pool-a-engine-headless", want("svc")},
		{"standalone replica nobody references", "pool-b-engine-headless", nil},
		{"replica that cannot be read, by name", "pool-d-decoder-headless", want("pool-d")},
		{"replica with the same name but a different UID, by name", "stale-engine-headless", want("stale")},
		{"projected replica, by parent reference", "inline-engine-headless", want("inline")},
		{"replica owner from another group, by name", "another-engine-headless", want("another")},
		{"headless Service controlled by a same-kind owner of another group, by name", "other-engine-headless", want("other")},
		{"headless Service that cannot be read, by name", "svc-engine-headless", want("svc")},
		{"routed per-revision Service controlled by an InferenceService, by owner", "pool-a-engine-rev-abc", want("svc")},
		{"routed per-revision Service controlled by a referenced replica", "pool-a-engine-rev-def", want("svc")},
		{"routed per-revision Service that cannot be read, by name", "svc-engine-rev-abc12345", want("svc")},
		{"per-revision headless Service that cannot be read, by name", "svc-engine-rev-abc12345-headless", want("svc")},
		{"custom Service controlled by an InferenceService, by owner", "custom-service", want("svc")},
		{"unrelated Service name with a replica owner", "custom-replica-service", nil},
		{"foreign Service", "kube-dns", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := r.endpointSliceToISVC(context.Background(), slice(tc.service))
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("endpointSliceToISVC(%s) = %v, want %v", tc.service, got, tc.want)
			}
		})
	}
	if got := r.endpointSliceToISVC(context.Background(), &corev1.Pod{}); got != nil {
		t.Fatalf("non-slice object: got %v, want nil", got)
	}
}

// The replica still names its parent when OME shortens the headless Service name to fit a DNS label.
func TestEndpointSliceToISVCResolvesTheParentOfABoundedService(t *testing.T) {
	parent := referencingEngine(strings.Repeat("a", 50), "")
	parent.UID = "service-uid"
	ir := engineReplica(irprojector.InferenceReplicaName(parent.Name, v1beta1.EngineComponent), parent.Name)
	ir.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(parent, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      query.HeadlessServiceName(ir.NamePrefix(), workloadtypes.ComponentEngine),
		Namespace: ir.Namespace,
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica")),
		},
	}}
	r := indexedReconciler(t, parent, ir, service)
	slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
		Namespace: service.Namespace,
		Labels:    map[string]string{discoveryv1.LabelServiceName: service.Name},
	}}
	got := requestNames(r.endpointSliceToISVC(t.Context(), slice))
	want := []string{parent.Namespace + "/" + parent.Name}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("endpoints of Service %q queued %v, want %v", service.Name, got, want)
	}
}

func TestReferencedReplicaToISVC(t *testing.T) {
	r := indexedReconciler(t,
		referencingEngine("svc", "pool-a"),
		referencingEngine("svc-b", "pool-b"),
		referencingEngine("svc-c", "pool-b"),
		referencingEngine("inline", ""),
	)
	deleting := engineReplica("pool-a", "")
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{"ome.io/finalizer"}
	owned := engineReplica("pool-a", "")
	owned.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(referencingEngine("other", ""), v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
	for _, tc := range []struct {
		name string
		obj  client.Object
		want []string
	}{
		{"referenced replica", engineReplica("pool-a", ""), []string{"team-a/svc"}},
		{"referenced replica held by its finalizer", deleting, []string{"team-a/svc"}},
		{"replica named by two services", engineReplica("pool-b", ""), []string{"team-a/svc-b", "team-a/svc-c"}},
		{"standalone replica nobody names", engineReplica("pool-c", ""), []string{}},
		{"replica with a parent reference", engineReplica("pool-a", "inline"), []string{}},
		{"replica with an InferenceService controller owner", owned, []string{}},
		{"not a replica", &corev1.Pod{}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := requestNames(r.referencedReplicaToISVC(context.Background(), tc.obj))
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("referencedReplicaToISVC = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("delete event enqueues the composer", func(t *testing.T) {
		q := newWatchTestQueue()
		defer q.ShutDown()
		handler.EnqueueRequestsFromMapFunc(r.referencedReplicaToISVC).Delete(context.Background(), event.DeleteEvent{Object: engineReplica("pool-a", "")}, q)
		if got := requestNames(drainRequests(q)); !reflect.DeepEqual(got, []string{"team-a/svc"}) {
			t.Fatalf("delete event enqueued %v, want the composer", got)
		}
	})

	t.Run("failed lookup enqueues nothing", func(t *testing.T) {
		unindexed := &InferenceServiceReconciler{
			Client: fakeclient.NewClientBuilder().WithScheme(r.Client.Scheme()).WithObjects(referencingEngine("svc", "pool-a")).Build(),
			Log:    logr.Discard(),
		}
		if got := unindexed.referencedReplicaToISVC(context.Background(), engineReplica("pool-a", "")); got != nil {
			t.Fatalf("failed lookup: got %v, want nil", got)
		}
	})
}

// TestISVCReconcileTriggerPredicate_DropsStatusOnlyUpdate pins the For()
// watch filter that breaks the HPA-status reconcile loop: a status-only ISVC
// update (resourceVersion bumped, generation/labels/annotations unchanged)
// must be dropped, while a generation change AND an annotation change must
// pass. The annotation case is load-bearing — OME drives canary
// promote/rollback through annotations that do NOT bump generation, so a
// blanket GenerationChangedPredicate would silently break rollouts.
func TestISVCReconcileTriggerPredicate_DropsStatusOnlyUpdate(t *testing.T) {
	g := gomega.NewWithT(t)
	p := isvcReconcileTriggerPredicate()

	base := func() *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   "ns1",
				Name:        "isvc1",
				Generation:  3,
				Labels:      map[string]string{"app": "x"},
				Annotations: map[string]string{"ome.io/canary": "stable"},
			},
		}
	}

	cases := []struct {
		name     string
		mutate   func(newObj *v1beta1.InferenceService)
		wantPass bool
	}{
		{
			name: "status-only update (rv bump, no gen/meta change) → dropped",
			mutate: func(o *v1beta1.InferenceService) {
				o.ResourceVersion = "999"
				o.Status.URL = nil // status churn
			},
			wantPass: false,
		},
		{
			name: "generation change (spec) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				o.Generation = 4
			},
			wantPass: true,
		},
		{
			// A canary record is the executor's state; a write to it, from a
			// hand edit of the status subresource or the controller's own
			// flush, is a fact only the next pass can read back.
			name: "canary record written (status only) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				o.ResourceVersion = "999"
				o.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {Canary: &v1beta1.CanaryStatus{CurrentStep: -1}},
				}
			},
			wantPass: true,
		},
		{
			name: "legacy canary alias written (status only) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				o.ResourceVersion = "999"
				o.Status.Canary = &v1beta1.CanaryStatus{StableRevisionHash: "stable"}
			},
			wantPass: true,
		},
		{
			name: "component status without a record change (status only) → dropped",
			mutate: func(o *v1beta1.InferenceService) {
				o.ResourceVersion = "999"
				o.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhaseStable},
				}
			},
			wantPass: false,
		},
		{
			name: "annotation change (no gen bump) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				o.Annotations["ome.io/canary"] = "promote"
			},
			wantPass: true,
		},
		{
			name: "label change (no gen bump) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				o.Labels["app"] = "y"
			},
			wantPass: true,
		},
		{
			// Deleting an ISVC that carries the controller finalizer is an
			// UPDATE (deletionTimestamp set), not a Delete event. Dropping
			// it stalls finalizer teardown until an unrelated event wakes
			// the reconciler.
			name: "deletionTimestamp set (finalizer-held delete) → passes",
			mutate: func(o *v1beta1.InferenceService) {
				now := metav1.Now()
				o.DeletionTimestamp = &now
				o.Finalizers = []string{"ome.io/finalizer"}
			},
			wantPass: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			oldObj := base()
			newObj := base()
			newObj.ResourceVersion = "2"
			tc.mutate(newObj)
			got := p.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: newObj})
			g.Expect(got).To(gomega.Equal(tc.wantPass))
		})
	}

	// Create / Delete / Generic always pass — lifecycle transitions must
	// reach the reconciler.
	g.Expect(p.Create(event.CreateEvent{Object: base()})).To(gomega.BeTrue())
	g.Expect(p.Delete(event.DeleteEvent{Object: base()})).To(gomega.BeTrue())
	g.Expect(p.Generic(event.GenericEvent{Object: base()})).To(gomega.BeTrue())
}

// TestOwnedStatusIgnoringPredicate_DropsHPAStatusOnly pins the Owns(HPA)
// filter: an HPA status-only update (the metrics controller rewriting
// .status.conditions, no generation/metadata change) must be dropped so it
// does not re-reconcile the owning ISVC; an HPA spec change (generation bump)
// must pass.
func TestOwnedStatusIgnoringPredicate_DropsHPAStatusOnly(t *testing.T) {
	g := gomega.NewWithT(t)
	p := ownedStatusIgnoringPredicate()

	base := func() *autoscalingv2.HorizontalPodAutoscaler {
		return &autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: "hpa1", Generation: 1},
		}
	}

	// Status-only update: generation unchanged, only .status churns → drop.
	oldHPA := base()
	newHPA := base()
	newHPA.ResourceVersion = "2"
	newHPA.Status.CurrentReplicas = 5
	newHPA.Status.Conditions = []autoscalingv2.HorizontalPodAutoscalerCondition{
		{Type: autoscalingv2.ScalingActive, Reason: "FailedGetResourceMetric"},
	}
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: oldHPA, ObjectNew: newHPA})).To(gomega.BeFalse(),
		"HPA status-only churn must not re-reconcile the ISVC")

	// Spec change: generation bumped → pass.
	specOld := base()
	specNew := base()
	specNew.Generation = 2
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: specOld, ObjectNew: specNew})).To(gomega.BeTrue(),
		"HPA spec change must re-reconcile the ISVC")

	// Metadata change with no generation bump → pass.
	metaOld := base()
	metaNew := base()
	metaNew.Annotations = map[string]string{"k": "v"}
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: metaOld, ObjectNew: metaNew})).To(gomega.BeTrue())

	// Create / Delete / Generic always pass.
	g.Expect(p.Create(event.CreateEvent{Object: base()})).To(gomega.BeTrue())
	g.Expect(p.Delete(event.DeleteEvent{Object: base()})).To(gomega.BeTrue())
}

// isvcWatchFixture is an InferenceService as the For() watch sees it once the
// controller finalizer has landed.
func isvcWatchFixture() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "isvc1",
			UID:             types.UID("isvc1-uid"),
			ResourceVersion: "1",
			Generation:      3,
			Labels:          map[string]string{"app": "x"},
			Annotations:     map[string]string{"ome.io/canary": "stable"},
			Finalizers:      []string{inferenceServiceFinalizer},
		},
	}
}

// markDeleting stamps the fixture the way an accepted delete does: the
// deletionTimestamp is set and the finalizers stay.
func markDeleting(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	ts := metav1.NewTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	isvc.DeletionTimestamp = &ts
	return isvc
}

// isvcReq is the reconcile key the ISVC fixture must enqueue under.
var isvcReq = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns1", Name: "isvc1"}}

func newWatchTestQueue() workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return workqueue.NewTypedRateLimitingQueueWithConfig(
		workqueue.DefaultTypedControllerRateLimiter[reconcile.Request](),
		workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{})
}

// drainRequests returns every request the handler put on the queue.
func drainRequests(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []reconcile.Request {
	var out []reconcile.Request
	for q.Len() > 0 {
		item, shutdown := q.Get()
		if shutdown {
			break
		}
		q.Done(item)
		out = append(out, item)
	}
	return out
}

// TestISVCReconcileTriggerPredicate_AdmitsEveryUpdateOfDeletingISVC pins the
// deletion contract of the For() watch: an InferenceService whose
// deletionTimestamp is set passes on every update, not only on the update
// that set it. The delete of a finalizer-bearing object is an UPDATE, and the
// reconciler's finalizer pass is what the deletion waits on, so the watch
// stays level-triggered while the object is deleting: a later write by any
// other actor (a foreign finalizer dropping, a status write, a resync replay)
// re-enqueues it. The status-only filter still holds for a live object.
func TestISVCReconcileTriggerPredicate_AdmitsEveryUpdateOfDeletingISVC(t *testing.T) {
	deleting := func() *v1beta1.InferenceService { return markDeleting(isvcWatchFixture()) }

	cases := []struct {
		name     string
		oldObj   func() *v1beta1.InferenceService
		newObj   func() *v1beta1.InferenceService
		wantPass bool
	}{
		{
			name:   "delete accepted: deletionTimestamp appears, finalizer held",
			oldObj: isvcWatchFixture,
			newObj: func() *v1beta1.InferenceService {
				o := deleting()
				o.ResourceVersion = "2"
				return o
			},
			wantPass: true,
		},
		{
			name: "already deleting: a foreign finalizer is removed",
			oldObj: func() *v1beta1.InferenceService {
				o := deleting()
				o.Finalizers = append(o.Finalizers, "example.com/other")
				return o
			},
			newObj: func() *v1beta1.InferenceService {
				o := deleting()
				o.ResourceVersion = "2"
				return o
			},
			wantPass: true,
		},
		{
			name:   "already deleting: status-only write",
			oldObj: deleting,
			newObj: func() *v1beta1.InferenceService {
				o := deleting()
				o.ResourceVersion = "2"
				o.Status.PinnedRevisionName = "rev-1"
				return o
			},
			wantPass: true,
		},
		{
			name:     "already deleting: resync replays the same object",
			oldObj:   deleting,
			newObj:   deleting,
			wantPass: true,
		},
		{
			name:   "live object: status-only write stays filtered",
			oldObj: isvcWatchFixture,
			newObj: func() *v1beta1.InferenceService {
				o := isvcWatchFixture()
				o.ResourceVersion = "2"
				o.Status.PinnedRevisionName = "rev-1"
				return o
			},
			wantPass: false,
		},
	}

	p := isvcReconcileTriggerPredicate()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			got := p.Update(event.UpdateEvent{ObjectOld: tc.oldObj(), ObjectNew: tc.newObj()})
			g.Expect(got).To(gomega.Equal(tc.wantPass))
		})
	}
}

// TestISVCForWatch_DeletionUpdateEnqueuesObject drives the For() watch the way
// the controller wires it — the trigger predicate, then the object handler —
// and asserts the deleting InferenceService's own key lands on the queue,
// both when the deletionTimestamp appears and on a later update of the
// already-deleting object.
func TestISVCForWatch_DeletionUpdateEnqueuesObject(t *testing.T) {
	deliver := func(oldObj, newObj client.Object) []reconcile.Request {
		q := newWatchTestQueue()
		defer q.ShutDown()
		evt := event.UpdateEvent{ObjectOld: oldObj, ObjectNew: newObj}
		if isvcReconcileTriggerPredicate().Update(evt) {
			(&handler.EnqueueRequestForObject{}).Update(context.Background(), evt, q)
		}
		return drainRequests(q)
	}

	t.Run("deletionTimestamp appears", func(t *testing.T) {
		g := gomega.NewWithT(t)
		newObj := markDeleting(isvcWatchFixture())
		newObj.ResourceVersion = "2"
		g.Expect(deliver(isvcWatchFixture(), newObj)).To(gomega.ConsistOf(isvcReq))
	})

	t.Run("already deleting, foreign finalizer removed", func(t *testing.T) {
		g := gomega.NewWithT(t)
		oldObj := markDeleting(isvcWatchFixture())
		oldObj.Finalizers = append(oldObj.Finalizers, "example.com/other")
		newObj := markDeleting(isvcWatchFixture())
		newObj.ResourceVersion = "2"
		g.Expect(deliver(oldObj, newObj)).To(gomega.ConsistOf(isvcReq))
	})
}

// TestISVCOwnsWatch_ChildEventsEnqueueDeletingParent drives the Owns() handler
// the controller registers — owner-reference mapping restricted to the
// controller owner — with children whose controller owner is an
// InferenceService under deletion. The mapping reads only the child's owner
// reference, so create, update and delete of every owned kind enqueue the
// parent whatever the parent's own deletion state; a child under deletion
// (finalizer held, deletionTimestamp set) maps the same way.
func TestISVCOwnsWatch_ChildEventsEnqueueDeletingParent(t *testing.T) {
	g := gomega.NewWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(gomega.Succeed())
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v1beta1.SchemeGroupVersion})
	isvcGVK := v1beta1.SchemeGroupVersion.WithKind("InferenceService")
	mapper.Add(isvcGVK, meta.RESTScopeNamespace)
	ownerHandler := handler.EnqueueRequestForOwner(scheme, mapper, &v1beta1.InferenceService{}, handler.OnlyControllerOwner())

	parent := markDeleting(isvcWatchFixture())
	ownedMeta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{
			Namespace:       parent.Namespace,
			Name:            name,
			ResourceVersion: "1",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(parent, isvcGVK)},
		}
	}
	// deletingChild is a child mid-teardown: its own finalizer holds it while
	// its deletionTimestamp is set.
	deletingChild := func(obj client.Object) client.Object {
		obj.SetResourceVersion("2")
		obj.SetFinalizers([]string{"example.com/child-finalizer"})
		ts := metav1.NewTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
		obj.SetDeletionTimestamp(&ts)
		return obj
	}

	children := []struct {
		name      string
		live      func() client.Object
		predicate predicate.Predicate
	}{
		{
			name: "InferenceReplica",
			live: func() client.Object {
				return &v1beta1.InferenceReplica{ObjectMeta: ownedMeta("isvc1-engine")}
			},
		},
		{
			name: "Deployment",
			live: func() client.Object {
				return &appsv1.Deployment{ObjectMeta: ownedMeta("isvc1-engine")}
			},
		},
		{
			name: "ControllerRevision",
			live: func() client.Object {
				return &appsv1.ControllerRevision{ObjectMeta: ownedMeta("isvc1-engine-rev-1")}
			},
		},
		{
			// The HPA watch carries the status-ignoring predicate; a child
			// deletion is a metadata transition it admits.
			name: "HorizontalPodAutoscaler",
			live: func() client.Object {
				return &autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: ownedMeta("isvc1-engine")}
			},
			predicate: ownedStatusIgnoringPredicate(),
		},
	}

	for _, child := range children {
		t.Run(child.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx := context.Background()

			q := newWatchTestQueue()
			defer q.ShutDown()

			create := event.CreateEvent{Object: child.live()}
			if child.predicate == nil || child.predicate.Create(create) {
				ownerHandler.Create(ctx, create, q)
			}
			g.Expect(drainRequests(q)).To(gomega.ConsistOf(isvcReq), "create must enqueue the parent")

			update := event.UpdateEvent{ObjectOld: child.live(), ObjectNew: deletingChild(child.live())}
			if child.predicate == nil || child.predicate.Update(update) {
				ownerHandler.Update(ctx, update, q)
			}
			g.Expect(drainRequests(q)).To(gomega.ConsistOf(isvcReq), "a child's deletion update must enqueue the parent")

			del := event.DeleteEvent{Object: deletingChild(child.live())}
			if child.predicate == nil || child.predicate.Delete(del) {
				ownerHandler.Delete(ctx, del, q)
			}
			g.Expect(drainRequests(q)).To(gomega.ConsistOf(isvcReq), "delete must enqueue the parent")
		})
	}
}

// EndpointSliceToISVC, the name parse under endpointSliceToISVC, admits
// `<isvc>-<component>-headless`, `<isvc>-<component>-rev-<hash>` and
// `<isvc>-<component>-rev-<hash>-headless`, and spells the InferenceService
// key from the prefix.
func TestEndpointSliceToISVC_ParsesHeadlessServiceNames(t *testing.T) {
	cases := []struct {
		name        string
		serviceName string
		ns          string
		wantISVC    string
		wantOK      bool
	}{
		{"empty service-name", "", "prod", "", false},
		{"non-headless", "foo-bar", "prod", "", false},
		{"foreign suffix", "foo-bar-headless", "prod", "", false},
		{"engine headless", "llama-70b-engine-headless", "prod", "llama-70b", true},
		{"decoder headless", "llama-70b-decoder-headless", "prod", "llama-70b", true},
		{"router headless", "llama-70b-router-headless", "prod", "llama-70b", true},
		{"missing isvc name", "engine-headless", "prod", "", false},
		{"isvc name with dashes", "my-fancy-llama-engine-headless", "prod", "my-fancy-llama", true},
		{"routed per-revision", "llama-70b-engine-rev-abc12345", "prod", "llama-70b", true},
		{"per-revision headless", "llama-70b-decoder-rev-abc12345-headless", "prod", "llama-70b", true},
		{"isvc name with a revision infix of its own", "my-rev-llama-engine-rev-abc12345", "prod", "my-rev-llama", true},
		{"revision infix with no component", "llama-rev-abc12345", "prod", "", false},
		{"revision infix with no isvc name", "engine-rev-abc12345", "prod", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			slice := &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: tc.ns,
					Labels:    map[string]string{discoveryv1.LabelServiceName: tc.serviceName},
				},
			}
			got := EndpointSliceToISVC(context.Background(), slice)
			if !tc.wantOK {
				if len(got) != 0 {
					t.Errorf("expected no requests, got %v", got)
				}
				return
			}
			want := []reconcile.Request{{
				NamespacedName: types.NamespacedName{Namespace: tc.ns, Name: tc.wantISVC},
			}}
			if len(got) != 1 || got[0] != want[0] {
				t.Errorf("request mismatch: got=%v want=%v", got, want)
			}
		})
	}
}

func TestEndpointSliceToISVC_NonSliceObject(t *testing.T) {
	got := EndpointSliceToISVC(context.Background(), &corev1.Pod{})
	if len(got) != 0 {
		t.Errorf("expected no requests for non-EndpointSlice object, got %v", got)
	}
}

// EndpointSlice updates enqueue their service so it can publish current traffic counts.

// The traffic table (Status.Components.<c>.Traffic) is written by the
// coordination pass from the pods the routed per-revision Services list as
// Ready endpoints. A pod that serves but is not listed yet carries nothing
// and the status names the wait. The pass that re-reads the list runs when
// an event enqueues the service; the EndpointSlice watch enqueues it
// through endpointSliceToISVC. This file reads that the slices of every
// Service the InferenceService controls enqueue it, and what the table
// does when the listing lands.

// sliceEventService is a service with two prefill Instances, OMENative, the
// per-revision Services the coordination pass creates, their slices, and
// the replica the pass reads the revision pair from.
type sliceEventService struct {
	t    *testing.T
	ctx  context.Context
	c    client.Client
	r    *InferenceServiceReconciler
	isvc *v1beta1.InferenceService
	pods map[string]*corev1.Pod
}

func newSliceEventService(t *testing.T) *sliceEventService {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, discoveryv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pool", Namespace: "team-a", UID: types.UID("pool-uid")},
		Spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)}},
		}},
	}
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-engine", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Replicas: ptr.To(int32(2))},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 2, ReadyReplicas: 2, ServingReplicas: 2,
			CurrentRevision: "pool-engine-v1", UpdateRevision: "pool-engine-v2",
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(replica).Build()
	s := &sliceEventService{t: t, ctx: context.Background(), c: c, r: &InferenceServiceReconciler{Client: c}, isvc: isvc, pods: map[string]*corev1.Pod{}}
	for idx := 0; idx < 2; idx++ {
		s.pods[s.podName(idx)] = s.createPod(idx, "v1")
	}
	return s
}

func (s *sliceEventService) podName(idx int) string { return "pool-engine-" + strconv.Itoa(idx) }

// createPod creates a Running pod of one Instance on a revision, Ready
// with the serving gate on.
func (s *sliceEventService) createPod(idx int, revision string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: s.podName(idx), Namespace: s.isvc.Namespace,
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: s.isvc.Name,
			constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRevisionHash:               revision,
			query.LabelInstanceIdx:                strconv.Itoa(idx),
		},
	}}
	if err := s.c.Create(s.ctx, pod); err != nil {
		s.t.Fatalf("create pod %d: %v", idx, err)
	}
	s.setPod(idx, revision, true)
	return pod
}

// setPod writes a pod's revision label and whether it serves.
func (s *sliceEventService) setPod(idx int, revision string, serving bool) {
	key := client.ObjectKey{Namespace: s.isvc.Namespace, Name: s.podName(idx)}
	pod := &corev1.Pod{}
	if err := s.c.Get(s.ctx, key, pod); err != nil {
		s.t.Fatalf("get pod %d: %v", idx, err)
	}
	pod.Labels[query.LabelRevisionHash] = revision
	if err := s.c.Update(s.ctx, pod); err != nil {
		s.t.Fatalf("relabel pod %d: %v", idx, err)
	}
	if err := s.c.Get(s.ctx, key, pod); err != nil {
		s.t.Fatalf("get pod %d: %v", idx, err)
	}
	status := corev1.ConditionFalse
	if serving {
		status = corev1.ConditionTrue
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
		{Type: corev1.PodReady, Status: status},
		{Type: podreadiness.ConditionType, Status: status},
	}}
	if err := s.c.Status().Update(s.ctx, pod); err != nil {
		s.t.Fatalf("write pod %d status: %v", idx, err)
	}
}

func (s *sliceEventService) routedService(revision string) string {
	return coordination.PerRevisionServiceName(s.isvc.Name, v1beta1.EngineComponent, revision)
}

// list writes the EndpointSlice the endpoints controller keeps for one
// revision's routed Service, listing the pods given as Ready endpoints,
// and returns the slice as the watch would see it.
func (s *sliceEventService) list(revision string, idx ...int) *discoveryv1.EndpointSlice {
	service := s.routedService(revision)
	slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
		Name: service + "-x7k2p", Namespace: s.isvc.Namespace,
		Labels: map[string]string{discoveryv1.LabelServiceName: service},
	}, AddressType: discoveryv1.AddressTypeIPv4}
	for i, idx := range idx {
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0." + strconv.Itoa(i+1)},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: s.isvc.Namespace, Name: s.podName(idx)},
		})
	}
	stored := &discoveryv1.EndpointSlice{}
	err := s.c.Get(s.ctx, client.ObjectKeyFromObject(slice), stored)
	switch {
	case err == nil:
		stored.Endpoints = slice.Endpoints
		if err := s.c.Update(s.ctx, stored); err != nil {
			s.t.Fatalf("update slice of %s: %v", revision, err)
		}
		return stored
	default:
		if err := s.c.Create(s.ctx, slice); err != nil {
			s.t.Fatalf("create slice of %s: %v", revision, err)
		}
		return slice
	}
}

// enqueues reports whether a slice event enqueues the service, by the
// controller's own mapper.
func (s *sliceEventService) enqueues(slice *discoveryv1.EndpointSlice) bool {
	for _, req := range s.r.endpointSliceToISVC(s.ctx, slice) {
		if req.Name == s.isvc.Name && req.Namespace == s.isvc.Namespace {
			return true
		}
	}
	return false
}

// pass is one coordination pass, as the service controller runs it.
func (s *sliceEventService) pass() {
	if _, err := coordination.Reconcile(s.ctx, coordination.ReconcileInputs{
		ISVC: s.isvc, Client: s.c, Reader: s.c, Now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		ComponentDeploymentModes: map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative},
		ComponentRunnerPorts:     map[v1beta1.ComponentType][]corev1.ContainerPort{v1beta1.EngineComponent: {{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}},
	}); err != nil {
		s.t.Fatalf("pass: %v", err)
	}
}

func (s *sliceEventService) table() map[string]int32 {
	out := map[string]int32{}
	for _, target := range s.isvc.Status.Components[v1beta1.EngineComponent].Traffic {
		out[query.RevisionFromName(target.RevisionName).Hash()] = target.Percent
	}
	return out
}

func (s *sliceEventService) wait() string {
	cond := s.isvc.Status.GetCondition(apis.ConditionType(v1beta1.TrafficEndpointsReady))
	if cond == nil || cond.Status != corev1.ConditionFalse {
		return ""
	}
	return cond.Message
}

// TestTrafficTable_TheRoutedListingThatLandsAfterThePassStartsThePass: two
// prefill Instances serve version 1. The operator pushes version 2 in
// place. Instance 0's pod comes back on version 2 and serves; Instance 1's
// old pod is between two exits and serves nothing. The pass the readiness
// enqueued runs before the endpoints controller lists the relabelled pod
// in version 2's routed Service, so it keeps version 1 at 100 and names
// the wait. The listing lands next and enqueues the service, because the
// routed Service's slice belongs to a Service the InferenceService
// controls; the pass it starts moves everything to version 2 and clears
// the wait.
func TestTrafficTable_TheRoutedListingThatLandsAfterThePassStartsThePass(t *testing.T) {
	s := newSliceEventService(t)
	s.list("v1", 0, 1)
	s.pass()
	if got := s.table(); len(got) != 1 || got["v1"] != 100 {
		t.Fatalf("at rest version 1 carries everything, got %v", got)
	}

	// Instance 0 is back on version 2 and serves; its old listing is gone.
	// Instance 1's old pod is between two exits.
	s.setPod(0, "v2", true)
	s.setPod(1, "v1", false)
	s.list("v1")
	s.pass()
	if got := s.table(); len(got) != 1 || got["v1"] != 100 {
		t.Fatalf("before the listing the table stands on version 1, got %v", got)
	}
	if msg := s.wait(); !strings.Contains(msg, "engine revision v2: waiting for endpoints: 1 pod Ready, 0 listed") {
		t.Fatalf("the status must name the wait, got %q", msg)
	}

	// The endpoints controller lists the relabelled pod in version 2's
	// routed Service, and the slice enqueues the service.
	slice := s.list("v2", 0)
	if !s.enqueues(slice) {
		t.Fatalf("the routed per-revision Service's slice must enqueue the service; the mapper enqueued %v", s.r.endpointSliceToISVC(s.ctx, slice))
	}

	// The pass the listing started reads it.
	s.pass()
	if got := s.table(); len(got) != 1 || got["v2"] != 100 {
		t.Fatalf("the pass must move everything to version 2, got %v", got)
	}
	if msg := s.wait(); msg != "" {
		t.Fatalf("the wait must clear, got %q", msg)
	}
}

// TestEndpointSliceToISVC_EveryServiceTheServiceControlsEnqueuesIt: the
// per-Component headless Service, the routed per-revision Service and its
// headless twin all belong to the InferenceService, and a slice of any of
// them enqueues it.
func TestEndpointSliceToISVC_EveryServiceTheServiceControlsEnqueuesIt(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, discoveryv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	owned := func(name string) *corev1.Service {
		return &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService",
				Name: "pool", UID: types.UID("pool-uid"), Controller: ptr.To(true),
			}},
		}}
	}
	r := &InferenceServiceReconciler{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(
		owned("pool-engine-headless"),
		owned("pool-engine-rev-abc12345"),
		owned("pool-engine-rev-abc12345-headless"),
	).Build()}
	slice := func(service string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
			Name: service + "-x7k2p", Namespace: "team-a",
			Labels: map[string]string{discoveryv1.LabelServiceName: service},
		}}
	}
	for _, tc := range []struct {
		service  string
		enqueues bool
	}{
		{"pool-engine-headless", true},
		{"pool-engine-rev-abc12345", true},
		{"pool-engine-rev-abc12345-headless", true},
	} {
		got := r.endpointSliceToISVC(context.Background(), slice(tc.service))
		if (len(got) == 1 && got[0].Name == "pool") != tc.enqueues {
			t.Errorf("a slice of %s: enqueued %v, want enqueues=%v", tc.service, got, tc.enqueues)
		}
	}
}

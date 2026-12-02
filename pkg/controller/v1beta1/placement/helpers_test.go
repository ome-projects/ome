package placement

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/affinity"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	quotacapacity "sigs.k8s.io/ome/pkg/quota/capacity"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// isvcWithInstances builds a derived ISVC declaring `component` with an empty
// Lifecycle summary. Used by the controller reconcile tests that seed a derived
// ISVC on a worker cluster; the per-instance data lives on the paired
// InferenceReplica (see irWithInstances), which the predicates read via
// DecodedComponentIRFor. The variadic arg exists only for call-site symmetry with
// irWithInstances; it does not populate the ISVC.
func isvcWithInstances(component v1beta1.ComponentType, _ ...bool) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				component: {Lifecycle: &v1beta1.LifecycleStatus{}},
			},
		},
	}
	declareComponent(isvc, component)
	return isvc
}

// irWithInstances builds an InferenceReplica named "svc-<component>" in "prod"
// (matching the derived ISVC the reconcile tests use) whose status carries the
// given admitted instances, for seeding on a worker fake client so the reconcile
// reads it via DecodedComponentIRFor.
func irWithInstances(component v1beta1.ComponentType, admitted ...bool) *v1beta1.InferenceReplica {
	insts := make([]v1beta1.OMENativeInstanceStatus, len(admitted))
	for i, a := range admitted {
		insts[i] = v1beta1.OMENativeInstanceStatus{Index: int32(i), Admitted: a}
	}
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-" + string(component)},
		Status:     v1beta1.InferenceReplicaStatus{InstanceStatuses: insts},
	}
}

// declareComponent adds a minimal spec block for component so AllComponentsAdmitted
// (which reads declared components off the spec) sees it as declared.
func declareComponent(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) {
	switch component {
	case v1beta1.EngineComponent:
		isvc.Spec.Engine = &v1beta1.EngineSpec{}
	case v1beta1.DecoderComponent:
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	case v1beta1.RouterComponent:
		isvc.Spec.Router = &v1beta1.RouterSpec{}
	}
}

// columnarTwin stores the same logical rows as ir in the ColumnarV2
// representation, exactly as a ColumnarV2-target writer would persist them.
func columnarTwin(t *testing.T, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	twin := ir.DeepCopy()
	columns, err := irstatus.EncodeColumns(twin.Status.InstanceStatuses, uint64(len(twin.Status.InstanceStatuses)))
	if err != nil {
		t.Fatalf("encode columns: %v", err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	twin.Status.InstanceStatuses = nil
	twin.Status.InstanceStatusEncoding = &encoding
	twin.Status.InstanceStatusColumns = columns
	return twin
}

// placementIR is irWithInstances with the lifecycle phase every controller
// row carries, so the rows are eligible for the ColumnarV2 representation.
func placementIR(component v1beta1.ComponentType, phase v1beta1.OMENativeInstancePhase, admitted ...bool) *v1beta1.InferenceReplica {
	ir := irWithInstances(component, admitted...)
	for i := range ir.Status.InstanceStatuses {
		ir.Status.InstanceStatuses[i].Phase = phase
	}
	return ir
}

// autoscaledAllRunning is what each member of the autoscaled All service runs:
// 6 engines, 4 decoders and 2 routers, its first minimums. Under load each
// member's autoscaler asks for autoscaledAllBusy.
var (
	autoscaledAllRunning = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2}
	autoscaledAllBusy    = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 9, v1beta1.DecoderComponent: 6, v1beta1.RouterComponent: 2}
)

// autoscaledAllFixture converges an All service with an engine, a decoder and a
// router on member-a and member-b at minimums of 6, 4 and 2. Each member runs
// exactly those replicas.
func autoscaledAllFixture(t *testing.T) *backendFixture {
	t.Helper()
	f := singleFixture(t, true)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeAll
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(6), 18
	f.source.Spec.Decoder.MinReplicas, f.source.Spec.Decoder.MaxReplicas = ptr.To(4), 12
	f.source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2), MaxReplicas: 2}, Runner: f.source.Spec.Engine.Runner.DeepCopy()}
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	if settled := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllRunning, autoscaledAllConverged); !autoscaledAllConverged(settled) || settled.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first minimums: %s", describeAutoscaledAll(t, f, settled))
	}
	return f
}

// setAutoscaledAll writes the source's engine and decoder minimums and its
// cluster affinity; an empty selector matches every member.
func setAutoscaledAll(t *testing.T, f *backendFixture, engine, decoder int, selector string) {
	t.Helper()
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Engine.MinReplicas, source.Spec.Decoder.MinReplicas = ptr.To(engine), ptr.To(decoder)
	source.Spec.Placement.ClusterAffinity = testAffinity(selector)
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
}

// serveAutoscaledAll runs up to twelve passes and stops after the first one for
// which stop reports true. Before each pass members run running[c] while asking
// for requested[c], a deleted member's objects go, and routing follows the plan.
func serveAutoscaledAll(t *testing.T, f *backendFixture, running, requested map[v1beta1.ComponentType]int32, stop func(*v1beta1.InferenceService) bool) *v1beta1.InferenceService {
	t.Helper()
	var got *v1beta1.InferenceService
	for range 12 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			if _, ok := allMemberOn(t, f, name); ok {
				runAutoscaledAllMember(t, f, name, running, requested)
				continue
			}
			for _, kind := range []client.Object{&v1beta1.InferenceReplica{}, &corev1.Pod{}} {
				if err := f.workers[name].DeleteAllOf(t.Context(), kind, client.InNamespace(f.source.Namespace)); err != nil {
					t.Fatal(err)
				}
			}
		}
		routeAutoscaledAll(t, f)
		if got = f.reconcile(t); stop(got) {
			break
		}
	}
	return got
}

// runAutoscaledAllMember acknowledges the member's policy with each component
// running running[c] while asking for requested[c]. A paused component's limit
// follows the projector: max(minimum, request), then max(minimum, min(limit, request)).
func runAutoscaledAllMember(t *testing.T, f *backendFixture, name string, running, requested map[v1beta1.ComponentType]int32) {
	t.Helper()
	worker := f.workers[name]
	member, _ := allMemberOn(t, f, name)
	policy, err := protocol.FromDerived(member)
	if err != nil || policy == nil {
		t.Fatalf("%s has no member execution policy: %v", name, err)
	}
	minimums := map[v1beta1.ComponentType]int32{}
	for _, m := range policy.ReplicaFloors {
		minimums[m.Component] = m.Replicas
	}
	for _, component := range declaredComponents(f.source) {
		ir := sizeAutoscaledAllComponent(t, worker, member, component, running[component])
		wasPaused, limit := ir.Spec.PlacementExecution != nil && ir.Spec.PlacementExecution.PauseSurge, ir.Spec.PlacementReplicaLimit
		ir.Generation++
		ir.Spec.Replicas, ir.Spec.PlacementExecution, ir.Spec.PlacementReplicaLimit = ptr.To(requested[component]), policy.DeepCopy(), nil
		if policy.PauseSurge {
			next := max(minimums[component], requested[component])
			if wasPaused && limit != nil {
				next = max(minimums[component], min(*limit, requested[component]))
			}
			ir.Spec.PlacementReplicaLimit = ptr.To(next)
		}
		if ir.Annotations == nil {
			ir.Annotations = map[string]string{}
		}
		ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(member.Generation, 10)
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
	member.Status.URL = &apis.URL{Scheme: "https", Host: name + ".example.com"}
	member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	if err := worker.Status().Update(t.Context(), member); err != nil {
		t.Fatal(err)
	}
}

// sizeAutoscaledAllComponent returns the member's component with count ready
// instances, each served by one Pod. It creates the component, or replaces its
// instances and Pods when it runs a different count.
func sizeAutoscaledAllComponent(t *testing.T, worker client.Client, member *v1beta1.InferenceService, component v1beta1.ComponentType, count int32) *v1beta1.InferenceReplica {
	t.Helper()
	key := client.ObjectKey{Namespace: member.Namespace, Name: member.Name + "-" + string(component)}
	ir := &v1beta1.InferenceReplica{}
	err := worker.Get(t.Context(), key, ir)
	fresh := apierrors.IsNotFound(err)
	if err != nil && !fresh {
		t.Fatal(err)
	}
	if !fresh && int32(len(ir.Status.InstanceStatuses)) == count {
		return ir
	}
	sized := irWithInstances(component, slices.Repeat([]bool{true}, int(count))...)
	sized.Name, sized.Namespace, sized.Status.ReadyReplicas = key.Name, key.Namespace, count
	objects := observedWorkerObjects(member.DeepCopy(), sized)[2:]
	if !fresh {
		// Each instance's Pod is named after the component and the instance index.
		for _, row := range ir.Status.InstanceStatuses {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: fmt.Sprintf("%s-%d", key.Name, row.Index)}}
			if err := worker.Delete(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
		}
		ir.Status.InstanceStatuses, ir.Status.ReadyReplicas = sized.Status.InstanceStatuses, count
		objects = objects[:len(objects)-1]
	}
	for _, obj := range objects {
		if err := worker.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if fresh {
		if err := worker.Get(t.Context(), key, ir); err != nil {
			t.Fatal(err)
		}
	}
	return ir
}

// routeAutoscaledAll publishes routing the way the routing controller does: a
// member in the stored plan keeps a positive weight until placement asks it to
// drain, and then has weight 0. A cluster the plan no longer tracks gets none.
func routeAutoscaledAll(t *testing.T, f *backendFixture) {
	t.Helper()
	current := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), current); err != nil {
		t.Fatal(err)
	}
	weights := map[string]int32{}
	for _, candidate := range current.Status.Placement.Candidates {
		switch a := candidate.Allocation; {
		case a.CurrentReplicas == 0 && a.DesiredReplicas == 0 && a.CurrentHome == nil && a.DesiredHome == nil:
		case a.DrainRequested:
			weights[candidate.Cluster] = 0
		default:
			weights[candidate.Cluster] = 1
		}
	}
	publishAllRouting(t, f, weights)
}

// autoscaledAllConverged reports whether the members have applied the accepted
// allocation.
func autoscaledAllConverged(source *v1beta1.InferenceService) bool {
	condition := source.Status.GetCondition(v1beta1.PlacementConverged)
	return condition != nil && condition.Status == corev1.ConditionTrue
}

// describeAutoscaledAll reports the pause and each member's engine minimums with
// the engine replicas placement counts on it.
func describeAutoscaledAll(t *testing.T, f *backendFixture, source *v1beta1.InferenceService) string {
	t.Helper()
	accepted := source.Status.Placement.Plan
	out := fmt.Sprintf("pauseSurge=%t assignedReplicas=%d", accepted.PauseSurge, accepted.AssignedReplicas)
	observed := f.reconciler.observeSplitMembers(t.Context(), source, slices.Sorted(maps.Keys(f.workers)))
	for _, candidate := range source.Status.Placement.Candidates {
		a := candidate.Allocation
		out += fmt.Sprintf("; %s original=%d current=%d desired=%d drain=%t occupied=%d", candidate.Cluster, a.OriginalReplicas, a.CurrentReplicas, a.DesiredReplicas, a.DrainRequested, observed[candidate.Cluster].MemberState.Occupied)
	}
	if condition := source.Status.GetCondition(v1beta1.PlacementConverged); condition != nil {
		out += fmt.Sprintf("; %s=%s %s", v1beta1.PlacementConverged, condition.Status, condition.Reason)
	}
	return out
}

// settleAllServingMembers converges two serving members on an All source and
// returns the fixture with its settled status.
func settleAllServingMembers(t *testing.T, replicas int32) (*backendFixture, *v1beta1.InferenceService) {
	t.Helper()
	names := []string{"member-a", "member-b"}
	f := newBackendFixture(t, v1beta1.PlacementModeAll)
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas = ptr.To(int(replicas))
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	for _, name := range names {
		projectAllModeMember(t, f, name, replicas)
		serveAllModeMember(t, f, name, replicas)
	}
	weights := map[string]int32{"member-a": replicas, "member-b": replicas}
	var settled *v1beta1.InferenceService
	for range 8 {
		for _, name := range names {
			projectAllModeMember(t, f, name, replicas)
		}
		publishAllRouting(t, f, weights)
		settled = f.reconcile(t)
		if condition := settled.Status.GetCondition(v1beta1.PlacementConverged); condition != nil && condition.Status == corev1.ConditionTrue {
			break
		}
	}
	if condition := settled.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
		t.Fatalf("serving members did not settle: %+v", condition)
	}
	return f, settled
}

// candidateOf returns the status candidate recorded for name.
func candidateOf(t *testing.T, source *v1beta1.InferenceService, name string) v1beta1.CandidatePlacement {
	t.Helper()
	for _, candidate := range source.Status.Placement.Candidates {
		if candidate.Cluster == name {
			return candidate
		}
	}
	t.Fatalf("%s has no candidate", name)
	return v1beta1.CandidatePlacement{}
}

// allMemberOn reads the member copy of the source on the named member.
func allMemberOn(t *testing.T, f *backendFixture, name string) (*v1beta1.InferenceService, bool) {
	t.Helper()
	member := &v1beta1.InferenceService{}
	err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), member)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return member, true
}

func allEngineKey(f *backendFixture) client.ObjectKey {
	return client.ObjectKey{Namespace: f.source.Namespace, Name: f.source.Name + "-engine"}
}

// projectAllModeMember acknowledges the member's current execution policy on its
// engine component, creating the component without any serving instance first.
func projectAllModeMember(t *testing.T, f *backendFixture, name string, replicas int32) {
	t.Helper()
	member, ok := allMemberOn(t, f, name)
	if !ok {
		t.Fatalf("%s has no member to project", name)
	}
	policy, err := protocol.FromDerived(member)
	if err != nil {
		t.Fatal(err)
	}
	irKey := allEngineKey(f)
	ir := &v1beta1.InferenceReplica{}
	err = f.workers[name].Get(t.Context(), irKey, ir)
	fresh := apierrors.IsNotFound(err)
	if err != nil && !fresh {
		t.Fatal(err)
	}
	if fresh {
		ir = &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: irKey.Namespace, Name: irKey.Name, UID: types.UID("engine-" + name),
				Labels:          map[string]string{constants.InferenceServicePodLabelKey: f.source.Name},
				Annotations:     map[string]string{},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(member, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
			},
			Spec: v1beta1.InferenceReplicaSpec{
				Component: v1beta1.EngineComponent, ParentRef: &v1beta1.ParentReference{Name: f.source.Name},
				Replicas: ptr.To(replicas), Runners: []v1beta1.Runner{{Name: "default", Size: 1}},
			},
		}
		for index := range replicas {
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceCreating})
		}
	}
	ir.Generation++
	ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
	ir.Spec.PlacementExecution, ir.Spec.PlacementReplicaLimit = policy, ptr.To(replicas)
	ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(member.Generation, 10)
	if fresh {
		err = f.workers[name].Create(t.Context(), ir)
	} else {
		err = f.workers[name].Update(t.Context(), ir)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// serveAllModeMember materializes every engine instance as a ready, serving Pod and
// publishes the member's endpoint.
func serveAllModeMember(t *testing.T, f *backendFixture, name string, replicas int32) {
	t.Helper()
	member, ok := allMemberOn(t, f, name)
	if !ok {
		t.Fatalf("%s has no member to serve", name)
	}
	irKey := allEngineKey(f)
	ir := &v1beta1.InferenceReplica{}
	if err := f.workers[name].Get(t.Context(), irKey, ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.ReadyReplicas = replicas
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		row.Phase, row.Admitted, row.RunningRevision, row.PodCount, row.ServingPodCount = v1beta1.OMENativeInstanceReady, true, irKey.Name+"-a", 1, 1
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: irKey.Namespace, Name: fmt.Sprintf("%s-%d", irKey.Name, row.Index), UID: types.UID(fmt.Sprintf("pod-%s-%d", name, row.Index)),
				Labels:          map[string]string{constants.InferenceServicePodLabelKey: f.source.Name, query.LabelInstanceIdx: strconv.Itoa(int(row.Index)), query.LabelRevisionHash: "a"},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
			}},
		}
		if err := f.workers[name].Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.workers[name].Update(t.Context(), ir); err != nil {
		t.Fatal(err)
	}
	member.Status.URL = &apis.URL{Scheme: "https", Host: name + ".example.com"}
	member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	if err := f.workers[name].Status().Update(t.Context(), member); err != nil {
		t.Fatal(err)
	}
}

// publishAllRouting writes the routing intent for the accepted plan: every
// listed member that reports an endpoint carries the given weight.
func publishAllRouting(t *testing.T, f *backendFixture, weights map[string]int32) {
	t.Helper()
	key := client.ObjectKeyFromObject(f.source)
	current := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), key, current); err != nil {
		t.Fatal(err)
	}
	trafficMap := &v1beta1.TrafficMap{}
	err := f.reconciler.Get(t.Context(), key, trafficMap)
	fresh := apierrors.IsNotFound(err)
	if err != nil && !fresh {
		t.Fatal(err)
	}
	if fresh {
		trafficMap.ObjectMeta = metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, UID: "traffic-map", OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(current, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}}
	}
	trafficMap.Generation++
	trafficMap.Spec.PlacementPlanID, trafficMap.Spec.ObservedISVCGeneration, trafficMap.Spec.Entries = current.Status.Placement.Plan.ID, current.Generation, nil
	for _, candidate := range current.Status.Placement.Candidates {
		weight, listed := weights[candidate.Cluster]
		if !listed || candidate.Endpoint == nil {
			continue
		}
		trafficMap.Spec.Entries = append(trafficMap.Spec.Entries, v1beta1.TrafficMapEntry{Cluster: candidate.Cluster, Weight: weight, Endpoint: candidate.Endpoint.DeepCopy()})
	}
	trafficMap.Status.Published, trafficMap.Status.SourceUID, trafficMap.Status.ObservedTrafficMapGeneration = true, current.UID, trafficMap.Generation
	if fresh {
		err = f.reconciler.Create(t.Context(), trafficMap)
	} else {
		err = f.reconciler.Update(t.Context(), trafficMap)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// unreadableAllMember returns a connection to the named member whose component
// inventory cannot be listed, so every planned observation of it is unknown.
func unreadableAllMember(f *backendFixture, name string) workloadcluster.SelectivelyCachingClient {
	unreadable := fakeclient.Wrap(f.t, f.workers[name], fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("member inventory unavailable")).OnKind(&v1beta1.InferenceReplicaList{}))
	return workloadcluster.NewNeverCachingClient(unreadable)
}

func (f *backendFixture) runtimeMode(t *testing.T, name string, mode constants.DeploymentModeType) {
	t.Helper()
	runtime := backendTestRuntime()
	if err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(runtime), runtime); err != nil {
		t.Fatal(err)
	}
	runtime.Spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: map[string]string{constants.DeploymentMode: string(mode)}}}
	if err := f.workers[name].Update(t.Context(), runtime); err != nil {
		t.Fatal(err)
	}
}

func (f *backendFixture) reconcile(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	key := client.ObjectKeyFromObject(f.source)
	if _, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	got := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), key, got); err != nil {
		t.Fatal(err)
	}
	return got
}

type backendFixture struct {
	t           testing.TB
	source      *v1beta1.InferenceService
	clusters    []v1beta1.WorkloadCluster
	connections fakeClusters
	workers     map[string]client.WithWatch
	reconciler  *Reconciler
}

func newBackendFixture(t *testing.T, mode v1beta1.PlacementMode) *backendFixture {
	t.Helper()
	source := srcISVC("")
	source.Name, source.Namespace = "service", "team-a"
	source.Spec.Placement.Mode = mode
	if mode == v1beta1.PlacementModeSplit || mode == v1beta1.PlacementModeSplitByCapacity {
		source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
	}
	f := &backendFixture{t: t, source: source, connections: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, workers: map[string]client.WithWatch{}}
	objects := []client.Object{source}
	scheme := testScheme(t)
	for _, name := range []string{"member-a", "member-b"} {
		cluster := readyWC(name, nil)
		f.clusters = append(f.clusters, *cluster)
		objects = append(objects, cluster)
		f.workers[name] = emptyWorker(scheme)
		f.connections.m[name] = workloadcluster.NewNeverCachingClient(f.workers[name])
	}
	f.reconciler, _ = newPlacer(scheme, f.connections, objects...)
	return f
}

func attachCapacityContract(t *testing.T, source *v1beta1.InferenceService) {
	t.Helper()
	source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
	sample := plannedCapacitySample(*plannedTestRegistration(), 4)
	evidence, err := recordedCapacitySample(sample)
	if err != nil {
		t.Fatal(err)
	}
	source.Status.Placement.Candidates[0].Allocation.Capacity = evidence
}

type capacityProviderFixture struct {
	r        *Reconciler
	source   *v1beta1.InferenceService
	clusters []v1beta1.WorkloadCluster
	workers  map[string]client.WithWatch
	clock    *clocktesting.FakeClock
}

func providerConfig() *CapacityConfig {
	return &CapacityConfig{RootName: "capacity-root", MaxAge: 5 * time.Minute, StabilityWindow: time.Minute, RefreshInterval: 10 * time.Second}
}

func capacityMemberObjects(name string, demand, available int64, now time.Time) []client.Object {
	resources := corev1.ResourceList{"example.com/gpu": *resource.NewQuantity(demand, resource.DecimalSI)}
	flavor := &kueuev1beta2.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: "gpu-a", UID: types.UID(name + "-flavor"), ResourceVersion: "1"}, Spec: kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"hardware": "a"}}}
	hash := quotacapacity.MappingFingerprint([]string{"example.com/gpu"}, []quotacapacity.Flavor{{Name: flavor.Name, UID: flavor.UID, NodeLabels: flavor.Spec.NodeLabels}})
	root := &v1beta1.AcceleratorQuota{ObjectMeta: metav1.ObjectMeta{Name: providerConfig().RootName, UID: types.UID(name + "-root"), ResourceVersion: "1"}, Spec: v1beta1.AcceleratorQuotaSpec{Role: v1beta1.AcceleratorQuotaRoleCohort}, Status: v1beta1.AcceleratorQuotaStatus{Capacity: []v1beta1.AcceleratorCapacityStatus{{
		ResourceName: "example.com/gpu", ResourceFlavor: flavor.Name, Allocatable: *resource.NewQuantity(available, resource.DecimalSI), ObservedAt: ptr.To(metav1.NewTime(now)),
		Attribution: &v1beta1.AcceleratorCapacityAttribution{Complete: true, FlavorUID: flavor.UID, NodeLabels: flavor.Spec.NodeLabels, FlavorSetHash: hash},
	}}}}
	runtime := &v1beta1.ClusterServingRuntime{ObjectMeta: metav1.ObjectMeta{Name: "runtime-a", UID: types.UID(name + "-runtime"), ResourceVersion: "1"}, Spec: v1beta1.ServingRuntimeSpec{EngineConfig: &v1beta1.EngineSpec{PodSpec: v1beta1.PodSpec{NodeSelector: map[string]string{"hardware": "a"}}, Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1", Resources: corev1.ResourceRequirements{Requests: resources.DeepCopy(), Limits: resources}}}}}}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: "operator-system", UID: types.UID(name + "-config"), ResourceVersion: "1"}, Data: map[string]string{controllerconfig.AcceleratorResourcesConfigName: `["example.com/gpu"]`}}
	return []client.Object{flavor, root, runtime, cm}
}

func newCapacityProviderFixture(t *testing.T) *capacityProviderFixture {
	t.Helper()
	scheme := testScheme(t)
	if err := kueuev1beta2.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0).UTC()
	f := &capacityProviderFixture{source: srcISVCSplit("", 12), workers: map[string]client.WithWatch{}, clock: clocktesting.NewFakeClock(now)}
	f.source.Namespace = "team-a"
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
	f.source.Spec.Engine = &v1beta1.EngineSpec{}
	f.source.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "runtime-a", Kind: ptr.To(runtimeselector.KindClusterServingRuntime)}
	f.source.Spec.DeploymentMode = ptr.To(constants.OMENative)
	connections := splitTestClusters{fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}}
	objects := []client.Object{f.source, &v1beta1.AcceleratorQuota{ObjectMeta: metav1.ObjectMeta{Name: providerConfig().RootName, UID: "fleet-root"}, Spec: v1beta1.AcceleratorQuotaSpec{Role: v1beta1.AcceleratorQuotaRoleCohort}}}
	for i, name := range []string{"member-a", "member-b", "member-c"} {
		registration := wc(name, true, nil)
		f.clusters = append(f.clusters, registration)
		objects = append(objects, registration.DeepCopy())
		worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}),
			fakeclient.WithObjects(capacityMemberObjects(name, []int64{2, 4, 2}[i], []int64{16, 16, 0}[i], now)...),
			fakeclient.WithInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*v1beta1.InferenceService); ok {
					obj.SetUID(types.UID("derived-" + name))
					obj.SetGeneration(1)
				}
				return c.Create(ctx, obj, opts...)
			}}))
		f.workers[name] = worker
		connections.m[name] = workloadcluster.NewNeverCachingClient(worker)
	}
	f.r, _ = newPlacer(scheme, connections, objects...)
	f.r.Capacity, f.r.CapacityClock = providerConfig(), f.clock
	f.r.MemberOperatorNamespace = "operator-system"
	f.syncFleet(t)
	return f
}

func (f *capacityProviderFixture) syncFleet(t *testing.T) {
	t.Helper()
	root := &v1beta1.AcceleratorQuota{}
	key := client.ObjectKey{Name: providerConfig().RootName}
	if err := f.r.Get(t.Context(), key, root); err != nil {
		t.Fatal(err)
	}
	root.Status.Capacity = []v1beta1.AcceleratorCapacityStatus{{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a"}}
	for _, cluster := range f.clusters {
		member := &v1beta1.AcceleratorQuota{}
		if err := f.workers[cluster.Name].Get(t.Context(), key, member); err != nil {
			t.Fatal(err)
		}
		row := member.Status.Capacity[0]
		root.Status.Capacity[0].PerCluster = append(root.Status.Capacity[0].PerCluster, v1beta1.AcceleratorClusterCapacityStatus{Cluster: cluster.Name, ClusterUID: cluster.UID, ReportUID: member.UID, ReportResourceVersion: member.ResourceVersion, ReportAvailable: true, Allocatable: row.Allocatable.DeepCopy(), ObservedAt: row.ObservedAt.DeepCopy(), Attribution: row.Attribution.DeepCopy()})
	}
	if err := f.r.Update(t.Context(), root); err != nil {
		t.Fatal(err)
	}
}

// recordedEvents drains the events the recorder holds.
func recordedEvents(recorder *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case event := <-recorder.Events:
			out = append(out, event)
		default:
			return out
		}
	}
}

// A routing publisher option annotation configures how the control plane's
// TrafficMap publisher publishes the service. It never makes a new placement
// plan and never reaches a member.

var routingPublisherOptionKey = constants.RoutingPublisherOptionAnnotationPrefix + "routingClass"

func withRoutingPublisherOption(s *v1beta1.InferenceService) *v1beta1.InferenceService {
	out := s.DeepCopy()
	if out.Annotations == nil {
		out.Annotations = map[string]string{}
	}
	out.Annotations[routingPublisherOptionKey] = "premium"
	return out
}

// dividedRouterSource adds a router with router weights to a Split source,
// which divides router.minReplicas across the members. A member missing from
// routerWeights gets no router weight on its term.
func dividedRouterSource(routers int, routerWeights map[string]int32) *v1beta1.InferenceService {
	threeToOne := map[string]int32{"member-a": 3, "member-b": 1}
	source := componentSplitSource(4, 12, threeToOne, threeToOne)
	source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(routers), MaxReplicas: 8}}
	for i, name := range []string{"member-a", "member-b"} {
		if weight, set := routerWeights[name]; set {
			source.Spec.Placement.ClusterAffinity[i].Weights.Router = &v1beta1.ReplicaRatio{Min: ptr.To(weight)}
		}
	}
	return source
}

// engineWeightToDefault moves each term's engine weight into weights.default,
// which also weighs the routers and divides them.
func engineWeightToDefault(source *v1beta1.InferenceService) *v1beta1.InferenceService {
	for i := range source.Spec.Placement.ClusterAffinity {
		w := source.Spec.Placement.ClusterAffinity[i].Weights
		w.Default, w.Engine = w.Engine, nil
	}
	return source
}

// withoutWeights clears every term's weights block, so every component
// splits evenly over the matched clusters.
func withoutWeights(source *v1beta1.InferenceService) *v1beta1.InferenceService {
	for i := range source.Spec.Placement.ClusterAffinity {
		source.Spec.Placement.ClusterAffinity[i].Weights = nil
	}
	return source
}

// componentSplitSource declares static Split over member-a and member-b, one
// term each, with the engine weight in weight and the decoder's in weights.
func componentSplitSource(engine, decoder int, engineWeights, decoderWeights map[string]int32) *v1beta1.InferenceService {
	source := ratioSplitSource(engine, ptr.To(decoder))
	source.Spec.Placement.ClusterAffinity = weightedAffinity(engineWeights)
	for i, name := range []string{"member-a", "member-b"} {
		source.Spec.Placement.ClusterAffinity[i].Weights.Decoder = &v1beta1.ReplicaRatio{Min: ptr.To(decoderWeights[name])}
	}
	return source
}

func twoMembers() []v1beta1.WorkloadCluster {
	return []v1beta1.WorkloadCluster{wc("member-a", true, map[string]string{"accelerator": "gpu-a"}), wc("member-b", true, map[string]string{"accelerator": "gpu-a"})}
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(s))
	require.NoError(t, clientgoscheme.AddToScheme(s))
	return s
}

type fakeClusters struct {
	m map[string]workloadcluster.SelectivelyCachingClient
}

func (f fakeClusters) ClientFor(name string) (workloadcluster.SelectivelyCachingClient, bool) {
	c, ok := f.m[name]
	return c, ok
}

func (f fakeClusters) ClientForUID(name string, uid types.UID) (workloadcluster.SelectivelyCachingClient, bool) {
	if uid != types.UID(name+"-uid") {
		return nil, false
	}
	return f.ClientFor(name)
}

func (f fakeClusters) Connected() []string {
	names := make([]string, 0, len(f.m))
	for n := range f.m {
		names = append(names, n)
	}
	return names
}

func readyWC(name string, labels map[string]string) *v1beta1.WorkloadCluster {
	return &v1beta1.WorkloadCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Labels: labels},
		Status: v1beta1.WorkloadClusterStatus{Conditions: []metav1.Condition{
			{Type: v1beta1.WorkloadClusterReady, Status: metav1.ConditionTrue, Reason: "Reachable"},
		}},
	}
}

func srcISVC(selector string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod", UID: "uid-1", Generation: 1,
			Annotations: map[string]string{},
		},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "placement-runtime"},
			Placement:      &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle, ClusterAffinity: testAffinity(selector)},
			Engine:         &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}},
		},
	}
}

func backendTestRuntime() *v1beta1.ClusterServingRuntime {
	return &v1beta1.ClusterServingRuntime{ObjectMeta: metav1.ObjectMeta{Name: "placement-runtime", UID: "runtime-uid"}, Spec: v1beta1.ServingRuntimeSpec{EngineConfig: &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}}}}
}

// emptyWorker is a fresh fake worker client (status subresource registered).
func emptyWorker(s *runtime.Scheme) client.WithWatch {
	return fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(backendTestRuntime()).WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*v1beta1.InferenceService); ok && obj.GetUID() == "" {
			obj.SetUID(types.UID("member-" + obj.GetName()))
			obj.SetGeneration(1)
		}
		return cl.Create(ctx, obj, opts...)
	}}).Build()
}

// workerWithAdmittedDerived returns a worker whose derived ISVC already reports
// an admitted engine instance (it won the race).
func workerWithAdmittedDerived(t *testing.T, s *runtime.Scheme) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent, true) // from admission_test.go
	derived.UID = "member-uid"
	derived.Namespace = "prod"
	derived.Name = "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	// The reconcile reads admission from the authoritative IR on the worker
	// cluster, so seed it alongside the derived ISVC.
	engineIR := irWithInstances(v1beta1.EngineComponent, true)
	w := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(observedWorkerObjects(derived, engineIR)...).Build()
	// Ensure the admitted status is stored (if the builder didn't persist it).
	cur := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, cur))
	if len(cur.Status.Components) == 0 {
		cur.Status = derived.Status
		require.NoError(t, w.Status().Update(context.Background(), cur))
	}
	return w
}

func newPlacer(s *runtime.Scheme, clusters ClusterClients, objs ...client.Object) (*Reconciler, client.Client) {
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	return &Reconciler{Client: c, APIReader: c, Log: log.Log, Clusters: clusters, Requeue: time.Second}, c
}

func req() ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "prod", Name: "svc"}}
}

func hasDerived(t *testing.T, w client.Client) bool {
	t.Helper()
	o := &v1beta1.InferenceService{}
	err := w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, o)
	if apierrors.IsNotFound(err) {
		return false
	}
	require.NoError(t, err)
	return true
}

func cpPlacement(t *testing.T, cp client.Client) *v1beta1.PlacementStatus {
	t.Helper()
	o := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, o))
	return o.Status.Placement
}

func workerWithReplicaCounts(t *testing.T, s *runtime.Scheme, host string, admitted, ready int32) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent, true)
	derived.UID = "member-uid"
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	derived.Status.URL = &apis.URL{Scheme: "https", Host: host}
	if ready > 0 && host != "" {
		derived.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	}
	instances := make([]bool, admitted)
	for i := range instances {
		instances[i] = true
	}
	engineIR := irWithInstances(v1beta1.EngineComponent, instances...)
	engineIR.Status.ReadyReplicas = ready
	return fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(observedWorkerObjects(derived, engineIR)...).Build()
}

func cpStatusURL(t *testing.T, cp client.Client) *apis.URL {
	t.Helper()
	o := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, o))
	return o.Status.URL
}

// irGetFailClient allows derived-ISVC reads but fails authoritative IR reads.
type irGetFailClient struct {
	client.WithWatch
}

func (c irGetFailClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceReplica); ok {
		return apierrors.NewInternalError(errors.New("IR get rejected"))
	}
	return c.WithWatch.Get(ctx, key, obj, opts...)
}

// indexedPlacementClient builds a fake control-plane client with the placement-
// eligible field index registered (mirroring what cmd/manager installs on the
// manager cache), so isvcsForClusterChange's MatchingFields list resolves.
func indexedPlacementClient(t *testing.T, s *runtime.Scheme, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1beta1.InferenceService{}, placementEligibleIndexField, placementEligibleIndexExtractor).
		WithObjects(objs...).
		Build()
}

// srcISVCMode builds a source ISVC that drives placement through the structured
// spec.placement field with the given mode + requirement selector.
func srcISVCMode(mode v1beta1.PlacementMode, requirements string) *v1beta1.InferenceService {
	i := srcISVC("")
	i.Annotations = nil
	i.Spec.Placement = &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: mode, ClusterAffinity: testAffinity(requirements)}
	return i
}

// workerWithGatedDerived returns a worker whose derived ISVC exists but whose
// engine IR reports no admitted instance — a member that fanned out but is still
// gated behind Kueue admission.
func workerWithGatedDerived(t *testing.T, s *runtime.Scheme) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent)
	derived.UID = "member-uid"
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	engineIR := irWithInstances(v1beta1.EngineComponent, false) // present, NOT admitted
	return fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(observedWorkerObjects(derived, engineIR)...).Build()
}

func candidatesByCluster(cs []v1beta1.CandidatePlacement) map[string]v1beta1.CandidatePlacement {
	m := map[string]v1beta1.CandidatePlacement{}
	for _, c := range cs {
		m[c.Cluster] = c
	}
	return m
}

// srcISVCSplit builds a Split-mode source ISVC with the fleet-wide desired
// replica count set via spec.placement.split.replicas.
func srcISVCSplit(requirements string, replicas int32) *v1beta1.InferenceService {
	i := srcISVC("")
	i.Annotations = nil
	i.Spec.Placement = &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity,
		Mode:            v1beta1.PlacementModeSplit,
		ClusterAffinity: testAffinity(requirements),
		Split:           &v1beta1.SplitSpec{Replicas: &replicas},
	}
	return i
}

// workerWithReplicas returns a worker whose derived engine IR reports `admitted`
// admitted instances and `ready` ready replicas, with an addressable status.URL.
// Models a member that Kueue admitted a fraction of the requested replicas.
func workerWithReplicas(t *testing.T, s *runtime.Scheme, host string, admitted, ready int32) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent)
	derived.UID = "member-uid"
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	derived.Status.URL = &apis.URL{Scheme: "https", Host: host}
	if ready > 0 && host != "" {
		derived.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	}
	flags := make([]bool, admitted)
	for i := range flags {
		flags[i] = true
	}
	ir := irWithInstances(v1beta1.EngineComponent, flags...)
	ir.Status.ReadyReplicas = ready
	w := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(observedWorkerObjects(derived, ir)...).Build()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, cur))
	if cur.Status.URL == nil {
		cur.Status = derived.Status
		require.NoError(t, w.Status().Update(context.Background(), cur))
	}
	return w
}

func wc(name string, ready bool, labels map[string]string) v1beta1.WorkloadCluster {
	st := metav1.ConditionFalse
	if ready {
		st = metav1.ConditionTrue
	}
	return v1beta1.WorkloadCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Labels: labels},
		Status:     v1beta1.WorkloadClusterStatus{Conditions: []metav1.Condition{{Type: v1beta1.WorkloadClusterReady, Status: st, Reason: "Observed"}}},
	}
}

// testAffinity expresses a conjunction compactly in controller fixtures.
func testAffinity(selectors ...string) []v1beta1.ClusterAffinityTerm {
	var term v1beta1.ClusterAffinityTerm
	for _, input := range selectors {
		if input == "" {
			continue
		}
		selector, err := labels.Parse(input)
		if err != nil {
			return []v1beta1.ClusterAffinityTerm{{MatchExpressions: []v1beta1.ClusterSelectorRequirement{{Key: "invalid", Operator: "Invalid"}}}}
		}
		requirements, _ := selector.Requirements()
		for _, req := range requirements {
			op := map[selection.Operator]corev1.NodeSelectorOperator{
				selection.Equals: corev1.NodeSelectorOpIn, selection.DoubleEquals: corev1.NodeSelectorOpIn, selection.In: corev1.NodeSelectorOpIn,
				selection.NotEquals: corev1.NodeSelectorOpNotIn, selection.NotIn: corev1.NodeSelectorOpNotIn,
				selection.Exists: corev1.NodeSelectorOpExists, selection.DoesNotExist: corev1.NodeSelectorOpDoesNotExist,
				selection.GreaterThan: corev1.NodeSelectorOpGt, selection.LessThan: corev1.NodeSelectorOpLt,
			}[req.Operator()]
			r := v1beta1.ClusterSelectorRequirement{Key: req.Key(), Operator: op, Values: req.Values().List()}
			if req.Key() == metav1.ObjectNameField {
				term.MatchFields = append(term.MatchFields, r)
			} else {
				term.MatchExpressions = append(term.MatchExpressions, r)
			}
		}
	}
	if len(term.MatchExpressions)+len(term.MatchFields) == 0 {
		return nil
	}
	return []v1beta1.ClusterAffinityTerm{term}
}

type memberResourceFixture struct {
	ir        *v1beta1.InferenceReplica
	pods      []corev1.Pod
	gangSizes map[string]int32
}

func resourceFixture() memberResourceFixture {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", UID: "engine-uid"},
		Spec:       v1beta1.InferenceReplicaSpec{Runners: []v1beta1.Runner{{Name: "default", Size: 1}}},
		Status: v1beta1.InferenceReplicaStatus{
			ReadyReplicas:    1,
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{readyMemberRow()},
		},
	}
	pod := readyMemberLivePod("engine-0")
	pod.UID = "pod-a"
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceReplica", Name: ir.Name, UID: ir.UID, Controller: ptr.To(true),
	}}
	return memberResourceFixture{ir: ir, pods: []corev1.Pod{*pod}}
}

func (f *memberResourceFixture) addSurge() {
	f.ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: "service-engine-b",
	}
}

func (f *memberResourceFixture) addGang() {
	f.gangSizes = map[string]int32{"engine-0-a": 2}
	f.ir.Spec.Runners = []v1beta1.Runner{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	f.ir.Status.InstanceStatuses[0].PodCount = 2
	f.ir.Status.InstanceStatuses[0].ServingPodCount = 2
	f.pods[0].Labels[query.LabelPodGroup] = "engine-0-a"
	f.pods[0].Labels[query.LabelRunner] = "leader"
	worker := *f.pods[0].DeepCopy()
	worker.UID, worker.Name = "pod-worker", "engine-worker-0"
	worker.Labels[query.LabelRunner] = "worker"
	f.pods = append(f.pods, worker)
}

func testMemberPodGroup(ir *v1beta1.InferenceReplica) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "scheduling.x-k8s.io/v1alpha1", "kind": "PodGroup",
		"metadata": map[string]interface{}{"name": "engine-0-a", "namespace": ir.Namespace, "uid": "group-a", "ownerReferences": []interface{}{map[string]interface{}{
			"apiVersion": v1beta1.SchemeGroupVersion.String(), "kind": "InferenceReplica", "name": ir.Name, "uid": string(ir.UID), "controller": true,
		}}},
		"spec": map[string]interface{}{"minMember": int64(2)},
	}}
}

func readyMemberRow() v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Phase: v1beta1.OMENativeInstanceReady, Admitted: true,
		RunningRevision: "service-engine-a", PodCount: 1, ServingPodCount: 1,
	}
}

func readyMemberLivePod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("pod-" + name), Labels: map[string]string{
			query.LabelInstanceIdx: "0", query.LabelRevisionHash: "a",
		}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}},
	}
}

var memberKey = types.NamespacedName{Namespace: "prod", Name: "svc"}

// memberWorker is a member cluster's client: its store holds the backend
// runtime beside the objects an option seeds, under the behaviours and raw
// hooks the test lays over it.
func memberWorker(t *testing.T, s *runtime.Scheme, opts ...fakeclient.Option) client.WithWatch {
	t.Helper()
	return fakeclient.New(t, append([]fakeclient.Option{
		fakeclient.WithScheme(s),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}),
		fakeclient.WithObjects(backendTestRuntime()),
	}, opts...)...)
}

// staleCacheClient serves a fixed stale member service from its cached reads
// while its direct client reaches the live object.
type staleCacheClient struct {
	client.WithWatch
	stale *v1beta1.InferenceService
}

func (c *staleCacheClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if member, ok := obj.(*v1beta1.InferenceService); ok && (c.stale == nil || key == memberKey) {
		if c.stale == nil {
			return apierrors.NewNotFound(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, key.Name)
		}
		c.stale.DeepCopyInto(member)
		return nil
	}
	return c.WithWatch.Get(ctx, key, obj, opts...)
}

func (c *staleCacheClient) AddCacheEventHandler(context.Context, client.Object, toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	return nil, nil
}

func (c *staleCacheClient) DirectClient() client.WithWatch {
	return c.WithWatch
}

func assertCandidateObservationMetrics(t *testing.T, source *v1beta1.InferenceService, cluster string, ready, known, failingSince float64) {
	t.Helper()
	registry := prometheus.NewRegistry()
	registry.MustRegister(placementCandidateReady, placementCandidateObservationKnown, placementCandidateObservationFailingSince)
	families, err := registry.Gather()
	require.NoError(t, err)
	want := map[string]float64{
		"ome_isvc_placement_candidate_ready_replicas":                              ready,
		"ome_isvc_placement_candidate_observation_known":                           known,
		"ome_isvc_placement_candidate_observation_failing_since_timestamp_seconds": failingSince,
	}
	for _, family := range families {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["namespace"] != source.Namespace || labels["isvc"] != source.Name || labels["cluster"] != cluster {
				continue
			}
			expected, ok := want[family.GetName()]
			require.True(t, ok, "unexpected or duplicate metric %s", family.GetName())
			require.Equal(t, expected, metric.GetGauge().GetValue(), "%s for %s/%s on %s", family.GetName(), source.Namespace, source.Name, cluster)
			delete(want, family.GetName())
		}
	}
	require.Empty(t, want, "candidate metrics must exist for %s/%s on %s", source.Namespace, source.Name, cluster)
}

// observedWorkerObjects pairs admission reports with their owned physical
// resources so placement can independently verify serving and budget evidence.
func observedWorkerObjects(member *v1beta1.InferenceService, components ...*v1beta1.InferenceReplica) []client.Object {
	member.Spec.DeploymentMode = ptr.To(constants.OMENative)
	member.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: backendTestRuntime().Name}
	for _, ext := range []*v1beta1.ComponentExtensionSpec{componentExtension(member, v1beta1.EngineComponent), componentExtension(member, v1beta1.DecoderComponent), componentExtension(member, v1beta1.RouterComponent)} {
		if ext != nil && ext.MinReplicas == nil {
			ext.MinReplicas = ptr.To(1)
		}
	}
	objects := []client.Object{member, backendTestRuntime()}
	for _, ir := range components {
		ir.UID = types.UID(ir.Name + "-uid")
		ir.Labels = map[string]string{constants.InferenceServicePodLabelKey: member.Name}
		ir.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(member, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
		role := v1beta1.EngineComponent
		if ir.Name == member.Name+"-decoder" {
			role = v1beta1.DecoderComponent
		}
		if ir.Name == member.Name+"-router" {
			role = v1beta1.RouterComponent
		}
		ir.Spec.Component = role
		if ir.Spec.ParentRef == nil {
			ir.Spec.ParentRef = &v1beta1.ParentReference{}
		}
		ir.Spec.ParentRef.Name = member.Name
		ir.Spec.Replicas = ptr.To(int32(len(ir.Status.InstanceStatuses)))
		ir.Spec.Runners = []v1beta1.Runner{{Name: "default", Size: 1}}
		for i := range ir.Status.InstanceStatuses {
			row := &ir.Status.InstanceStatuses[i]
			pod := resourceFixture().pods[0].DeepCopy()
			pod.Namespace = member.Namespace
			pod.Name = fmt.Sprintf("%s-%d", ir.Name, i)
			pod.UID = types.UID(pod.Name + "-uid")
			pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))}
			pod.Labels[constants.InferenceServicePodLabelKey] = member.Name
			pod.Labels[query.LabelInstanceIdx] = fmt.Sprint(i)
			row.RunningRevision = ir.Name + "-a"
			row.PodCount = 1
			if int32(i) < ir.Status.ReadyReplicas {
				row.Phase = v1beta1.OMENativeInstanceReady
				row.ServingPodCount = 1
			} else {
				pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
			}
			objects = append(objects, pod)
		}
		objects = append(objects, ir)
	}
	return objects
}

func componentExtension(member *v1beta1.InferenceService, role v1beta1.ComponentType) *v1beta1.ComponentExtensionSpec {
	switch role {
	case v1beta1.EngineComponent:
		if member.Spec.Engine != nil {
			return &member.Spec.Engine.ComponentExtensionSpec
		}
	case v1beta1.DecoderComponent:
		if member.Spec.Decoder != nil {
			return &member.Spec.Decoder.ComponentExtensionSpec
		}
	case v1beta1.RouterComponent:
		if member.Spec.Router != nil {
			return &member.Spec.Router.ComponentExtensionSpec
		}
	}
	return nil
}

type identifiedTestClusters struct {
	fakeClusters
	uid types.UID
}

func (c identifiedTestClusters) ClientForUID(name string, uid types.UID) (workloadcluster.SelectivelyCachingClient, bool) {
	if uid != c.uid {
		return nil, false
	}
	return c.ClientFor(name)
}

func plannedTestSource() *v1beta1.InferenceService {
	source := srcISVCSplit("", 2)
	source.Namespace = "team-a"
	source.Generation = 1
	source.Status.Placement = &v1beta1.PlacementStatus{
		Plan:       &v1beta1.PlacementPlanStatus{ID: "plan-a", Revision: 2, SourceUID: source.UID, ObservedGeneration: source.Generation},
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "member-a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "member-a-uid", CurrentReplicas: 2, DesiredReplicas: 2}}},
	}
	return source
}

func plannedTestRegistration() *v1beta1.WorkloadCluster {
	registration := readyWC("member-a", nil)
	registration.UID = "member-a-uid"
	return registration
}

type plannedObservationFixture struct {
	source       *v1beta1.InferenceService
	member       *v1beta1.InferenceService
	resources    memberResourceFixture
	components   []v1beta1.ComponentType
	intercept    interceptor.Funcs
	decodeBound  uint64
	extraObjects []client.Object
}

func observationFixture(t *testing.T) plannedObservationFixture {
	t.Helper()
	source := plannedTestSource()
	source.Status.Placement.Plan.PauseSurge = true
	source.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 1
	source.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 1
	member := DeriveISVC(source, "", "")
	member.UID, member.Generation = "member-service", 3
	member.Status.URL = &apis.URL{Scheme: "https", Host: "member.example.com"}
	member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	policy := executionPolicy(source, source.Status.Placement.Candidates[0].Allocation)
	raw, err := protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	member.Annotations[constants.PlacementExecution] = raw
	resources := resourceFixture()
	ir := resources.ir
	ir.Namespace, ir.Generation = source.Namespace, 5
	ir.Labels = map[string]string{constants.InferenceServicePodLabelKey: source.Name}
	ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: "3"}
	ir.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(member, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
	ir.Spec.Component, ir.Spec.ParentRef = v1beta1.EngineComponent, &v1beta1.ParentReference{Name: source.Name}
	ir.Spec.Replicas, ir.Spec.PlacementExecution = ptr.To[int32](1), policy
	ir.Spec.PlacementReplicaLimit = ptr.To[int32](1)
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.PlacementObservedGeneration = ir.Generation
	ir.Status.InstanceStatuses[0].Admitted = true
	resources.pods[0].Namespace = source.Namespace
	resources.pods[0].Labels[constants.InferenceServicePodLabelKey] = source.Name
	return plannedObservationFixture{source: source, member: member, resources: resources, components: []v1beta1.ComponentType{v1beta1.EngineComponent}}
}

// afterFirstComponentRead applies effect to the member right after its first
// component read, so the Pod inventory listed afterwards differs from the
// inventory at the time of that component snapshot.
func (f *plannedObservationFixture) afterFirstComponentRead(effect func(context.Context, client.WithWatch) error) {
	applied := false
	f.intercept.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if _, component := obj.(*v1beta1.InferenceReplica); component && !applied {
			applied = true
			return effect(ctx, c)
		}
		return nil
	}
}

// busyReads returns every matching object with a resourceVersion that is new on
// each read after its first `stable` reads: a member whose objects are rewritten
// between any two reads of them.
func busyReads(stable int, matches func(client.Object) bool) interceptor.Funcs {
	reads := map[string]int{}
	total := 0
	return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if !matches(obj) {
			return nil
		}
		id := fmt.Sprintf("%T/%s", obj, key)
		reads[id]++
		total++
		if reads[id] > stable {
			obj.SetResourceVersion(fmt.Sprintf("busy-%d", total))
		}
		return nil
	}}
}

const testPolicyName = "request-activity-v1"

// srcISVCWithRef is srcISVC plus an engine autoscalerPolicyRef, the input that
// activates the whole preflight/lift surface.
func srcISVCWithRef(selector string) *v1beta1.InferenceService {
	isvc := srcISVC(selector)
	isvc.Spec.Engine.AutoscalerPolicyRef = &v1beta1.AutoscalerPolicyRef{Name: testPolicyName}
	return isvc
}

// hpaPolicy is a minimal valid anchor/member policy fixture.
func hpaPolicy(name string) *v1beta1.AutoscalerPolicy {
	return &v1beta1.AutoscalerPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name},
		Spec:       v1beta1.AutoscalerPolicySpec{Class: v1beta1.AutoscalerHPA},
	}
}

// capabilityLabels returns candidate WorkloadCluster labels that satisfy both
// the match selector and the autoscaler-policy capability gate.
func capabilityLabels() map[string]string {
	return map[string]string{
		"gpu": "gb300",
		constants.WorkloadClusterAutoscalerPolicyLabel: WorkloadClusterAutoscalerPolicyCapability,
	}
}

// flakyAnchorReader fails control-plane AutoscalerPolicy reads with a plain
// error while *fail is set — a transient apiserver blip on the anchor GET.
type flakyAnchorReader struct {
	client.Reader
	fail *bool
}

func (f flakyAnchorReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.AutoscalerPolicy); ok && *f.fail {
		return errors.New("etcdserver: request timed out")
	}
	return f.Reader.Get(ctx, key, obj, opts...)
}

// placedSrcISVCWithRef is srcISVCWithRef already Placed on cluster "a" with a
// published URL — the standing-winner shape the preflight must never evict.
func placedSrcISVCWithRef(selector string) *v1beta1.InferenceService {
	isvc := srcISVCWithRef(selector)
	url := &apis.URL{Scheme: "https", Host: "svc.example.com"}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Endpoint: url,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: url, AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	isvc.Status.URL = url
	isvc.Status.SetConditions([]apis.Condition{{
		Type: apis.ConditionReady, Status: corev1.ConditionTrue, Reason: placementReadyReasonReady,
	}})
	return isvc
}

// ensurePlacedStatus re-applies the source's status on the control-plane copy
// when the fake client builder did not persist it at seed time.
func ensurePlacedStatus(t *testing.T, cp client.Client, src *v1beta1.InferenceService) {
	t.Helper()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: src.Namespace, Name: src.Name}, cur))
	if cur.Status.Placement == nil {
		cur.Status = src.Status
		require.NoError(t, cp.Status().Update(context.Background(), cur))
	}
}

type bounds = map[v1beta1.ComponentType]plannedBound

// weightedTermsOn builds one term per named member with the given weights.
func weightedTermsOn(weights map[string]v1beta1.ClusterAffinityWeights) []v1beta1.ClusterAffinityTerm {
	var out []v1beta1.ClusterAffinityTerm
	for _, name := range sortedKeys(weights) {
		w := weights[name]
		out = append(out, v1beta1.ClusterAffinityTerm{
			Weights:     &w,
			MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}},
		})
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	var out []string
	for name := range m {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// engineRatios gives each named member the given engine ratio.
func engineRatios(ratios map[string]*v1beta1.ReplicaRatio) []v1beta1.ClusterAffinityTerm {
	weights := map[string]v1beta1.ClusterAffinityWeights{}
	for name, r := range ratios {
		weights[name] = v1beta1.ClusterAffinityWeights{Engine: r}
	}
	return weightedTermsOn(weights)
}

// engineRatioSource is an engine-only ratio-form Split source.
func engineRatioSource(minimum, maximum int, terms []v1beta1.ClusterAffinityTerm) *v1beta1.InferenceService {
	source := ratioSplitSource(minimum, nil)
	source.Spec.Decoder = nil
	source.Spec.Engine.MaxReplicas = maximum
	source.Spec.Placement.ClusterAffinity = terms
	return source
}

// settledOn plans the source over the clusters and settles every member at its
// desired share.
func settledOn(t *testing.T, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster) []v1beta1.CandidatePlacement {
	t.Helper()
	proposal, err := desiredSplitPlan(source, clusters, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []v1beta1.CandidatePlacement
	for _, name := range sortedKeys(proposal.Assignments) {
		a := proposal.Assignments[name]
		a.CurrentReplicas = a.DesiredReplicas
		out = append(out, v1beta1.CandidatePlacement{Cluster: name, Allocation: &a})
	}
	return out
}

// boundsOf returns the planned bounds of each named member.
func boundsOf(t *testing.T, source *v1beta1.InferenceService, candidates []v1beta1.CandidatePlacement, names ...string) map[string]bounds {
	t.Helper()
	out := map[string]bounds{}
	for _, candidate := range candidates {
		if !slices.Contains(names, candidate.Cluster) {
			continue
		}
		got, err := splitPlannedBounds(source, candidates, candidate, nil)
		if err != nil {
			t.Fatalf("%s: %v", candidate.Cluster, err)
		}
		out[candidate.Cluster] = got
	}
	return out
}

func checkBounds(t *testing.T, want, got map[string]bounds) {
	t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("bounds mismatch (-want +got):\n%s", diff)
	}
}

// ratioSplitSource declares a static Split source whose engine and decoder
// minimums set the per-member ratio.
func ratioSplitSource(engine int, decoder *int) *v1beta1.InferenceService {
	source := srcISVCSplit("accelerator=gpu-a", 0)
	source.Spec.Placement.Split = nil
	source.Spec.Engine.MinReplicas = ptr.To(engine)
	source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: decoder}, Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}}
	return source
}

func weightedAffinity(weights map[string]int32) []v1beta1.ClusterAffinityTerm {
	var out []v1beta1.ClusterAffinityTerm
	for _, name := range []string{"member-a", "member-b"} {
		out = append(out, v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(weights[name])}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}})
	}
	return out
}

// settledCandidates turns a proposal into the accepted plan's candidates with
// every member at its desired share.
func settledCandidates(assignments map[string]v1beta1.CandidateAllocationStatus) []v1beta1.CandidatePlacement {
	var out []v1beta1.CandidatePlacement
	for _, name := range []string{"member-a", "member-b"} {
		a := assignments[name]
		a.CurrentReplicas = a.DesiredReplicas
		out = append(out, v1beta1.CandidatePlacement{Cluster: name, Allocation: &a})
	}
	return out
}

const testRolloutPolicyName = "canary-std-v1"

// canaryPolicyBody is a valid, portable canary progression (percent-only, no
// analysis, final step at 100/100).
func canaryPolicyBody() *v1beta1.GroupCanary {
	return &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 10,
			Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Minute}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}}
}

func canaryRolloutPolicy(name string) *v1beta1.RolloutPolicy {
	return &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryPolicyBody()},
	}
}

// srcISVCWithRolloutRef is srcISVC plus a single ref-only rollout group — the
// input that activates the rollout preflight and derive-time inflation.
func srcISVCWithRolloutRef(selector string) *v1beta1.InferenceService {
	isvc := srcISVC(selector)
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef: &v1beta1.RolloutPolicyRef{
			Name: testRolloutPolicyName, Progression: v1beta1.RolloutProgressionCanary,
		},
	}}}
	return isvc
}

// rolloutCapabilityLabels satisfies both the match selector and the
// rollout-policy capability gate.
func rolloutCapabilityLabels() map[string]string {
	return map[string]string{
		"gpu": "gb300",
		constants.WorkloadClusterRolloutPolicyLabel: WorkloadClusterRolloutPolicyCapability,
	}
}

func replacementRaceFixture() (*v1beta1.InferenceService, plan.Proposal, map[string]plannedMemberObservation) {
	source := srcISVCMode(v1beta1.PlacementModeSingle, "")
	policy := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 3}}}
	p := plan.Proposal{Mode: v1beta1.PlacementModeSingle, Winner: "member-a", PauseSurge: true, SingleMove: &v1beta1.PlacementSingleMoveStatus{}, InputDigest: "intent", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"member-a": {ClusterUID: "member-a-uid", OriginalReplicas: 3, CurrentReplicas: 3, CurrentHome: policy.DeepCopy()},
		"member-b": {ClusterUID: "member-b-uid", DesiredReplicas: 3, DesiredHome: policy.DeepCopy(), RaceCandidate: true},
		"member-c": {ClusterUID: "member-c-uid", DesiredReplicas: 3, DesiredHome: policy.DeepCopy(), RaceCandidate: true},
	}}
	o := map[string]plannedMemberObservation{
		"member-a": {MemberState: allocation.MemberState{Known: true, Applied: true, Ready: 3, Occupied: 3, Routable: true}, PauseAcknowledged: true, FullPolicyReady: true},
		"member-b": {MemberState: allocation.MemberState{Known: true, Absent: true, Eligible: true}},
		"member-c": {MemberState: allocation.MemberState{Known: true, Absent: true, Eligible: true}},
	}
	return source, p, o
}

func activeReplacement(p *plan.Proposal, o map[string]plannedMemberObservation, name string, admitted bool) {
	a := p.Assignments[name]
	a.CurrentReplicas, a.CurrentHome = a.DesiredReplicas, a.DesiredHome.DeepCopy()
	p.Assignments[name] = a
	phase := v1beta1.CandidatePhaseAdmitting
	if admitted {
		phase = v1beta1.CandidatePhaseAdmitted
	}
	o[name] = plannedMemberObservation{Candidate: v1beta1.CandidatePlacement{Cluster: name, Phase: phase}, MemberState: allocation.MemberState{Known: true, Applied: true, Eligible: true, Occupied: a.CurrentReplicas}, PauseAcknowledged: true}
}

func singleFixture(t *testing.T, pd bool) *backendFixture {
	t.Helper()
	f := newBackendFixture(t, v1beta1.PlacementModeSingle)
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(3), 9
	if pd {
		f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 9}, Runner: f.source.Spec.Engine.Runner.DeepCopy()}
	}
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	return f
}

func seedSingleAdmission(t *testing.T, f *backendFixture, name string, components ...v1beta1.ComponentType) {
	t.Helper()
	member := &v1beta1.InferenceService{}
	if err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), member); err != nil {
		t.Fatal(err)
	}
	for _, component := range components {
		ir := irWithInstances(component, true, false, false)
		ir.Name, ir.Namespace = member.Name+"-"+string(component), member.Namespace
		objects := observedWorkerObjects(member.DeepCopy(), ir)
		for _, obj := range objects[2:] {
			if err := f.workers[name].Create(t.Context(), obj); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func acknowledgeSingleFloor(t *testing.T, f *backendFixture, name string, replicas int32) {
	t.Helper()
	worker := f.workers[name]
	member := &v1beta1.InferenceService{}
	if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), member); err != nil {
		t.Fatal(err)
	}
	p, err := protocol.FromDerived(member)
	if err != nil {
		t.Fatal(err)
	}
	for _, component := range declaredComponents(f.source) {
		ir := &v1beta1.InferenceReplica{}
		if err := worker.Get(t.Context(), client.ObjectKey{Namespace: member.Namespace, Name: member.Name + "-" + string(component)}, ir); err != nil {
			t.Fatal(err)
		}
		ir.Generation++
		ir.Spec.Replicas, ir.Spec.PlacementExecution = ptr.To(replicas), p.DeepCopy()
		ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(member.Generation, 10)}
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if replicas == 0 {
			ir.Status.InstanceStatuses, ir.Status.ReadyReplicas = nil, 0
		}
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
	if replicas == 0 {
		pods := &corev1.PodList{}
		if err := worker.List(t.Context(), pods, client.InNamespace(member.Namespace)); err != nil {
			t.Fatal(err)
		}
		for i := range pods.Items {
			if err := worker.Delete(t.Context(), &pods.Items[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// unreadablePodInventory returns a connection to the named member whose Pod
// inventory cannot be listed while its component inventory stays readable, so
// only the planned observation of that member fails.
func unreadablePodInventory(f *backendFixture, name string) workloadcluster.SelectivelyCachingClient {
	unreadable := fakeclient.Wrap(f.t, f.workers[name], fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, fmt.Errorf("inventory unavailable")).OnKind(&corev1.PodList{}))
	return workloadcluster.NewNeverCachingClient(unreadable)
}

type splitTestClusters struct{ fakeClusters }

func (c splitTestClusters) ClientForUID(name string, uid types.UID) (workloadcluster.SelectivelyCachingClient, bool) {
	if uid != types.UID(name+"-uid") {
		return nil, false
	}
	return c.ClientFor(name)
}

// changeAutoscaledSplit applies change to the stored source. Weights replace
// the split block, so a change that sets weights drops it; each member's
// maximum then comes from the source's maxReplicas and the max ratios.
func changeAutoscaledSplit(t *testing.T, f *backendFixture, change func(*v1beta1.InferenceService)) {
	t.Helper()
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	change(source)
	if affinity.UsesRatios(source.Spec.Placement.ClusterAffinity) {
		source.Spec.Placement.Split = nil
	}
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
}

// autoscaledSplitFixture converges a Split service with an engine, a decoder
// and a router over member-a and member-b at equal weights: fleet minimums of
// 12 engines and 8 decoders give each member 6 and 4, plus 2 routers. A local
// ceiling of 18 engines lets each member's autoscaler scale above its share.
func autoscaledSplitFixture(t *testing.T) *backendFixture {
	t.Helper()
	return autoscaledSplitFixtureWith(t, &v1beta1.SplitSpec{MaxPerCluster: engineCap(18)})
}

// autoscaledSplitFixtureWith is autoscaledSplitFixture with the given split
// block, which must let each member's autoscaler scale above its share.
func autoscaledSplitFixtureWith(t *testing.T, split *v1beta1.SplitSpec) *backendFixture {
	t.Helper()
	f := singleFixture(t, true)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.Split = split
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(12), 36
	f.source.Spec.Decoder.MinReplicas, f.source.Spec.Decoder.MaxReplicas = ptr.To(8), 24
	f.source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2), MaxReplicas: 2}, Runner: f.source.Spec.Engine.Runner.DeepCopy()}
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	if settled := serveAutoscaledSplit(t, f, autoscaledAllRunning, autoscaledAllRunning, autoscaledAllConverged); !autoscaledAllConverged(settled) || settled.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first shares: %s", describeAutoscaledAll(t, f, settled))
	}
	return f
}

// serveAutoscaledSplit is serveAutoscaledAll with each member run by
// runAutoscaledSplitMember.
func serveAutoscaledSplit(t *testing.T, f *backendFixture, running, requested map[v1beta1.ComponentType]int32, stop func(*v1beta1.InferenceService) bool) *v1beta1.InferenceService {
	t.Helper()
	return serveSplitMembers(t, f, func(string) map[v1beta1.ComponentType]int32 { return running }, requested, stop)
}

// serveSplitMembers is serveAutoscaledSplit with each member running
// running(name) while it asks for requested.
func serveSplitMembers(t *testing.T, f *backendFixture, running func(string) map[v1beta1.ComponentType]int32, requested map[v1beta1.ComponentType]int32, stop func(*v1beta1.InferenceService) bool) *v1beta1.InferenceService {
	t.Helper()
	var got *v1beta1.InferenceService
	for range 12 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			if _, ok := allMemberOn(t, f, name); ok {
				runAutoscaledSplitMember(t, f, name, running(name), requested)
				continue
			}
			for _, kind := range []client.Object{&v1beta1.InferenceReplica{}, &corev1.Pod{}} {
				if err := f.workers[name].DeleteAllOf(t.Context(), kind, client.InNamespace(f.source.Namespace)); err != nil {
					t.Fatal(err)
				}
			}
		}
		routeAutoscaledAll(t, f)
		if got = f.reconcile(t); stop(got) {
			break
		}
	}
	return got
}

// runAutoscaledSplitMember is runAutoscaledAllMember for a Split member, whose
// minimums are in its spec rather than in its execution policy: each component
// runs running[c] while asking for requested[c], and a paused component's limit
// follows the projector from the member's minimums.
func runAutoscaledSplitMember(t *testing.T, f *backendFixture, name string, running, requested map[v1beta1.ComponentType]int32) {
	t.Helper()
	worker := f.workers[name]
	member, _ := allMemberOn(t, f, name)
	policy, err := protocol.FromDerived(member)
	if err != nil || policy == nil {
		t.Fatalf("%s has no member execution policy: %v", name, err)
	}
	minimums := memberMinimums(member)
	for _, component := range declaredComponents(f.source) {
		ir := sizeAutoscaledAllComponent(t, worker, member, component, running[component])
		wasPaused, limit := ir.Spec.PlacementExecution != nil && ir.Spec.PlacementExecution.PauseSurge, ir.Spec.PlacementReplicaLimit
		ir.Generation++
		ir.Spec.Replicas, ir.Spec.PlacementExecution, ir.Spec.PlacementReplicaLimit = ptr.To(max(minimums[component], requested[component])), policy.DeepCopy(), nil
		if policy.PauseSurge {
			next := max(minimums[component], requested[component])
			if wasPaused && limit != nil {
				next = max(minimums[component], min(*limit, requested[component]))
			}
			ir.Spec.PlacementReplicaLimit = ptr.To(next)
		}
		if ir.Annotations == nil {
			ir.Annotations = map[string]string{}
		}
		ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(member.Generation, 10)
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
	member.Status.URL = &apis.URL{Scheme: "https", Host: name + ".example.com"}
	member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	if err := worker.Status().Update(t.Context(), member); err != nil {
		t.Fatal(err)
	}
}

func plannedCapacitySample(cluster v1beta1.WorkloadCluster, weight int64) capacity.Sample {
	return capacity.Sample{ClusterUID: cluster.UID, Weight: weight, DemandFingerprint: strings.Repeat("a", 64),
		DemandContract: &v1beta1.PlacementDemandContract{Fingerprint: strings.Repeat("a", 64), Components: []v1beta1.PlacementComponentDemand{{Component: v1beta1.EngineComponent, RenderingHash: strings.Repeat("b", 64)}}},
		Pools: []capacity.Evidence{{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a", Demand: 2, Allocatable: weight * 2,
			ReportUID: "report-a", ReportResourceVersion: "1", ObservedAt: metav1.NewTime(time.Unix(100, 0)),
			Attribution: v1beta1.AcceleratorCapacityAttribution{FlavorUID: "flavor-a", FlavorSetHash: "mapping-a", Complete: true},
		}},
	}
}

// engineCap is split.maxPerCluster with only an engine key, so the other
// components take the engine's cap in their ratio. Zero declares no cap.
func engineCap(n int32) *v1beta1.SplitCeilings {
	if n == 0 {
		return nil
	}
	return &v1beta1.SplitCeilings{Engine: ptr.To(n)}
}

func ratio(min int32, max ...int32) *v1beta1.ReplicaRatio {
	r := &v1beta1.ReplicaRatio{Min: ptr.To(min)}
	if len(max) > 0 {
		r.Max = ptr.To(max[0])
	}
	return r
}

// ratioTerms builds one term per member, each setting the given ratios.
func ratioTerms(engine, decoder map[string]*v1beta1.ReplicaRatio) []v1beta1.ClusterAffinityTerm {
	var out []v1beta1.ClusterAffinityTerm
	for _, name := range []string{"member-a", "member-b"} {
		out = append(out, v1beta1.ClusterAffinityTerm{
			Weights:     &v1beta1.ClusterAffinityWeights{Engine: engine[name], Decoder: decoder[name]},
			MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}},
		})
	}
	return out
}

// ratioPlanSource is an engine and decoder source of 12 minimum and 40 maximum
// replicas, divided by the given engine and decoder ratios.
func ratioPlanSource(engine, decoder map[string]*v1beta1.ReplicaRatio) *v1beta1.InferenceService {
	source := ratioSplitSource(12, ptr.To(12))
	source.Spec.Engine.MaxReplicas = 40
	source.Spec.Decoder.MaxReplicas = 40
	source.Spec.Placement.ClusterAffinity = ratioTerms(engine, decoder)
	return source
}

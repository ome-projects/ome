package ops_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Test file is in package ops_test so tests only see the workload.*
// API surface — no privileged access to ops/ internals.

// newFakeClient builds a controller-runtime fake client with the
// scheme the workload reconciler needs.
func newFakeClient(t *testing.T, initObjs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add discoveryv1: %v", err)
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(initObjs...).
		Build()
}

// irName is the InferenceReplica name the ops_test helpers persist per-instance
// status on (matches irprojector.InferenceReplicaName: isvcName-component).
func irName(isvc *v1beta1.InferenceService, component workload.ComponentType) string {
	return isvc.Name + "-" + string(component)
}

// instanceIR builds the InferenceReplica carrying the given per-instance
// statuses for (isvc, component). The IR is the source of truth for
// per-instance detail (the ISVC carries none), so fixtures seed it here
// and pass the returned IR to newFakeClient alongside the ISVC.
func instanceIR(isvc *v1beta1.InferenceService, component workload.ComponentType, insts ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: isvc.Namespace, Name: irName(isvc, component)},
		Status:     v1beta1.InferenceReplicaStatus{InstanceStatuses: insts},
	}
}

// instanceStatusesOnIR re-reads the InferenceReplica and returns its persisted
// per-instance statuses, the authoritative copy assertions check. Returns nil
// when the IR does not exist.
func instanceStatusesOnIR(c client.Client, isvc *v1beta1.InferenceService, component workload.ComponentType) []v1beta1.OMENativeInstanceStatus {
	ir := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: isvc.Namespace, Name: irName(isvc, component)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		return nil
	}
	return ir.Status.InstanceStatuses
}

// minimalISVC builds an ISVC with the minimum metadata Create() needs.
// The fake-client status-write path needs a concrete owner object to
// round-trip; workload code reads the resulting ReconcileInput
// opaquely.
func minimalISVC(name, ns string, replicas int) *v1beta1.InferenceService {
	mr := replicas
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID(name + "-uid"),
		},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas: &mr,
				},
			},
		},
	}
}

// testRevisionHash is the synthetic revision hash stamped on test
// pods (matches what production Render emits via ome.io/revision-hash).
const testRevisionHash = "testrev1"

// fixtureTemplate is the pod template buildTestInput renders.
func fixtureTemplate() *corev1.PodSpec {
	return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
}

// storedRevision is the ControllerRevision named name whose payload records
// spec (and workerSpec, for a gang) as its template. A rebuild renders the
// template of the revision it stamps, so a fixture row naming a revision
// seeds it for the engine to read.
func storedRevision(t *testing.T, isvc *v1beta1.InferenceService, name string, spec, workerSpec *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(revision.DataPayload{PodSpec: spec, WorkerPodSpec: workerSpec})
	if err != nil {
		t.Fatalf("marshal revision payload: %v", err)
	}
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       isvc.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Data: runtime.RawExtension{Raw: raw},
	}
}

// fixtureRevision is the engine revision the fixture rows name by default
// (testRevisionHash), recording the template buildTestInput renders.
func fixtureRevision(t *testing.T, isvc *v1beta1.InferenceService) *appsv1.ControllerRevision {
	t.Helper()
	return storedRevision(t, isvc, isvc.Name+"-"+string(workload.ComponentEngine)+"-"+testRevisionHash, fixtureTemplate(), nil)
}

// testPodLabels reproduces the label set workload/ops.Render stamps
// on every emitted pod. Duplicated here because Render's helper is
// private to ops/; tests in ops_test fabricate pods directly.
func testPodLabels(isvc string, component workload.ComponentType, instanceIdx int32, runner string, incarnation int64, ordinal int32) map[string]string {
	return map[string]string{
		constants.InferenceServicePodLabelKey: isvc,
		constants.OMEComponentLabel:           string(component),
		query.LabelInstanceIdx:                fmt.Sprintf("%d", instanceIdx),
		query.LabelInstanceIncarnation:        fmt.Sprintf("%d", incarnation),
		query.LabelRunner:                     runner,
		query.LabelManagedBy:                  query.ManagedByOMENative,
		query.LabelPodOrdinal:                 fmt.Sprintf("%d", ordinal),
	}
}

// buildTestInput projects the ISVC under test onto a
// workload.ReconcileInput. MutateInstance round-trips through the
// fake client's Status().Update so tests can assert on the persisted
// ISVC.Status.
// testRequeueIntervals is the dispatcher cadence the ops tests run
// under, standing in for the operator config a deployed chart supplies.
// A test pinning the unconfigured path clears ReconcileInput.Requeue.
var testRequeueIntervals = workload.RequeueIntervals{
	Operation: 5 * time.Second,
	Gate:      3 * time.Second,
}

func buildTestInput(isvc *v1beta1.InferenceService, c client.Client, component workload.ComponentType) workload.ReconcileInput {
	// Delegate to the production converter rather than re-listing fields:
	// a field the reconciler reads but the helper forgets to copy is a
	// silently-passing test.
	instances := v1beta1convert.InstanceStatusSliceToWorkload(instanceStatusesOnIR(c, isvc, component))
	return workload.ReconcileInput{
		OwnerObject: isvc,
		OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget: isvc,
		Key: workload.Key{
			Namespace: isvc.Namespace,
			OwnerName: isvc.Name,
			Component: workload.ComponentType(component),
		},
		DesiredSpec: workload.WorkloadDesiredSpec{
			PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
		},
		ObservedState: workload.WorkloadObservedState{
			InstanceStatuses: instances,
		},
		MutateInstance: testMutateInstance(c, isvc, component),
		Requeue:        testRequeueIntervals,
	}
}

// testMutateInstance is the test-side persistence layer for
// ReconcileInput.MutateInstance. Skips retry.RetryOnConflict (fake
// client has no optimistic-concurrency failures to retry).
func testMutateInstance(c client.Client, isvc *v1beta1.InferenceService, component workload.ComponentType) func(ctx context.Context, idx int32, mutate func(*workload.InstanceStatus) bool) error {
	return func(ctx context.Context, idx int32, mutate func(*workload.InstanceStatus) bool) error {
		ir := &v1beta1.InferenceReplica{}
		key := types.NamespacedName{Namespace: isvc.Namespace, Name: irName(isvc, component)}
		create := false
		if err := c.Get(ctx, key, ir); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("get IR: %w", err)
			}
			ir = &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
			create = true
		}
		pos := -1
		for i, s := range ir.Status.InstanceStatuses {
			if s.Index == idx {
				pos = i
				break
			}
		}
		// The production converters carry every field the engine reads
		// and writes; a hand-listed copy that forgot one would hide a
		// stamp the engine relies on across passes.
		w := workload.InstanceStatus{Index: idx}
		if pos != -1 {
			w = v1beta1convert.InstanceStatusToWorkload(ir.Status.InstanceStatuses[pos])
		}
		if !mutate(&w) {
			return nil
		}
		updated := v1beta1convert.InstanceStatusFromWorkload(w)
		if pos == -1 {
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, updated)
		} else {
			ir.Status.InstanceStatuses[pos] = updated
		}
		if create {
			bare := &v1beta1.InferenceReplica{ObjectMeta: ir.ObjectMeta}
			if err := c.Create(ctx, bare); err != nil {
				return fmt.Errorf("create IR: %w", err)
			}
			bare.Status = ir.Status
			ir = bare
		}
		return c.Status().Update(ctx, ir)
	}
}

// fromV1beta1Op delegates to the production converter for the reason
// buildTestInput does: a field the reconciler writes but a hand-listed
// helper forgets to copy is a silently-passing test.
func fromV1beta1Op(op *v1beta1.InstanceOperation) *workload.InstanceOperation {
	return v1beta1convert.InstanceOperationToWorkload(op)
}

// findInstanceStatusOnIR looks up the InstanceStatus by (component, idx) on the
// authoritative InferenceReplica (the ISVC carries no per-instance detail).
// Returns nil when the IR or the instance is absent.
func findInstanceStatusOnIR(c client.Client, isvc *v1beta1.InferenceService, component workload.ComponentType, idx int32) *v1beta1.OMENativeInstanceStatus {
	if isvc == nil {
		return nil
	}
	ir := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: isvc.Namespace, Name: irName(isvc, component)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		return nil
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == idx {
			return &ir.Status.InstanceStatuses[i]
		}
	}
	return nil
}

// buildPlanSinglePodEngine builds the workload.ComponentPlan a
// single-pod engine reconcile uses. Replicas drives the count.
func buildPlanSinglePodEngine(replicas int32) workload.ComponentPlan {
	instances := make([]workload.InstancePlan, replicas)
	for i := int32(0); i < replicas; i++ {
		instances[i] = workload.InstancePlan{
			Index:       i,
			Incarnation: 1,
			Runners:     []workload.RunnerPlan{{Name: "default", Size: 1}},
		}
	}
	return workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		Replicas:             replicas,
		Instances:            instances,
		InstanceReadyTimeout: 30 * time.Minute,
	}
}

// resetExpectations re-seats the expectations singleton so back-to-
// back tests don't observe prior ExpectCreates entries.
func resetExpectations(t *testing.T) {
	t.Helper()
	workload.DefaultExpectations = workload.NewExpectations()
}

// promotablePodForInstance is podForInstance in the state the shared promote
// bar accepts: ContainersReady, the serving gate satisfied, and kubelet's
// PodReady folded from that gate — the state a pass that wrote the gate
// leaves behind for the next one.
func promotablePodForInstance(isvc *v1beta1.InferenceService, instanceIdx int32) *corev1.Pod {
	pod := podForInstance(isvc, instanceIdx, true /* ready */, true /* serving */)
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:               corev1.PodReady,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	return pod
}

// podForInstance fabricates a pod matching what RenderWithRevision would
// produce for the given (ISVC, instance) pair. The `ready` knob
// synthesizes ContainersReady=True, not PodReady=True — PodReady
// requires every readiness gate (including ome.io/serving), which is
// exactly what the controller is about to write.
func podForInstance(isvc *v1beta1.InferenceService, instanceIdx int32, ready, serving bool) *corev1.Pod {
	labels := testPodLabels(isvc.Name, workload.ComponentEngine, instanceIdx, "default", 1, 0)
	labels[query.LabelRevisionHash] = testRevisionHash
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, instanceIdx, "default", 0),
			Namespace: isvc.Namespace,
			UID:       types.UID(fmt.Sprintf("%s-engine-%d-uid", isvc.Name, instanceIdx)),
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
		},
	}
	now := metav1.NewTime(time.Now())
	if ready {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.ContainersReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
		})
	}
	if serving {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               query.ServingConditionType,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
		})
	}
	return pod
}

func TestCreate_NilClient(t *testing.T) {
	resetExpectations(t)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	_, err := ops.Create(context.Background(), workload.Deps{}, workload.ReconcileInput{}, plan, nil)
	if err == nil {
		t.Fatal("expected error for nil client")
	}
}

// TestCreate_UnconfiguredCadenceUsesBackoff pins the unset path: with
// no operator cadence a pass that is still converging asks for the
// controller's rate-limited backoff instead of an interval the binary
// invented, and an explicit wait — here a promote window still open —
// supersedes that backoff.
func TestCreate_UnconfiguredCadenceUsesBackoff(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.Requeue = workload.RequeueIntervals{}
	plan := buildPlanSinglePodEngine(2)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter: got %v want 0 (no configured cadence to wait)", result.RequeueAfter)
	}
	if !result.Requeue { //nolint:staticcheck // the bare backoff is what this asserts
		t.Fatalf("a converging pass with no cadence must ride the rate-limited backoff; got %+v", result)
	}

	// An explicit wait wins over the bare backoff.
	resetExpectations(t)
	explicit := buildTestInput(isvc, c, workload.ComponentEngine)
	explicit.Requeue = workload.RequeueIntervals{}
	explicit.PromoteWindow = &workload.PromoteWindow{}
	explicit.PromoteWindow.Observe(90 * time.Second)
	result, err = ops.Create(context.Background(), workload.Deps{Client: c}, explicit, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create with a pending promote window: %v", err)
	}
	if result.RequeueAfter != 90*time.Second {
		t.Fatalf("RequeueAfter: got %v want 90s (the explicit wait)", result.RequeueAfter)
	}
	if result.Requeue { //nolint:staticcheck // an explicit wait must not also set the bare flag
		t.Errorf("an explicit wait must supersede the bare backoff; got %+v", result)
	}
}

func TestCreate_EmptyClusterCreatesPodsAndRequeues(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(2)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Errorf("expected Requeue, got %+v", result)
	}

	// Assert two pods exist with the expected stable names.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("expected 2 pods, got %d", len(pods.Items))
	}
	want := map[string]bool{
		"llama-70b-engine-0-default-0": true,
		"llama-70b-engine-1-default-0": true,
	}
	for _, pod := range pods.Items {
		if !want[pod.Name] {
			t.Errorf("unexpected pod: %s", pod.Name)
		}
		delete(want, pod.Name)
		// Initial create stamps Incarnation=1 on every pod.
		if got := pod.Labels[query.LabelInstanceIncarnation]; got != "1" {
			t.Errorf("pod %s %s label: got %q want 1", pod.Name, query.LabelInstanceIncarnation, got)
		}
	}
	if len(want) > 0 {
		t.Errorf("missing pods: %v", want)
	}

	// InstanceStatus for each Instance should be Creating with an Operation.
	insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)
	if len(insts) != 2 {
		t.Fatalf("InstanceStatuses: got %d want 2", len(insts))
	}
	for _, s := range insts {
		if s.Phase != v1beta1.OMENativeInstanceCreating {
			t.Errorf("instance %d Phase: got %q want Creating", s.Index, s.Phase)
		}
		if s.Incarnation != 1 {
			t.Errorf("instance %d Incarnation: got %d want 1", s.Index, s.Incarnation)
		}
		if s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationCreate {
			t.Errorf("instance %d Operation: %+v", s.Index, s.Operation)
			continue
		}
		// Deadline must be a strictly future time — proves InstanceReadyTimeout
		// is being threaded through to the status anchor and isn't left zero.
		if !s.Operation.Deadline.After(s.Operation.StartedAt.Time) {
			t.Errorf("instance %d Operation.Deadline: got %v, want > StartedAt %v",
				s.Index, s.Operation.Deadline, s.Operation.StartedAt)
		}
	}
}

func TestCreate_AllPodsExistButNotReady_HoldsCreating(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	pod := podForInstance(isvc, 0, false /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Errorf("expected Requeue while waiting for Ready")
	}
	// Pod should not have been re-created (still 1).
	pods := &corev1.PodList{}
	_ = c.List(context.Background(), pods, client.InNamespace("prod"))
	if len(pods.Items) != 1 {
		t.Errorf("pods: got %d want 1", len(pods.Items))
	}
}

// TestCreate_AllPodsReady_FlipsServingAndMarksReady: ContainersReady buys the
// serving-gate write and nothing more — the Ready stamp waits for the pass
// that observes kubelet folding that gate into PodReady.
//
// Cells: instance/Create/CreatePods/pod.containersReady[source]/before, instance/Create/CreatePods/pod.ready[source]/before
func TestCreate_AllPodsReady_FlipsServingAndMarksReady(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	pod := podForInstance(isvc, 0, true /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Errorf("expected a requeue while the pod is not PodReady yet, got %+v", result)
	}
	if insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine); len(insts) != 0 {
		t.Errorf("Ready stamped before the pod became PodReady: %+v", insts)
	}

	// Pod should have ome.io/serving=True now.
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if !podreadiness.IsServing(got) {
		t.Errorf("pod %s ome.io/serving not flipped: conditions=%+v", got.Name, got.Status.Conditions)
	}

	makeNewPodReady(t, c, isvc.Namespace, pod.Name, 1)
	result, err = ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create after PodReady: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Errorf("expected no Requeue once the pod cleared the promote bar, got %+v", result)
	}

	// InstanceStatus should be Ready with Operation=nil.
	insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)
	if len(insts) != 1 {
		t.Fatalf("status missing: %+v", insts)
	}
	is := insts[0]
	if is.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("Phase: got %q want Ready", is.Phase)
	}
	if is.Operation != nil {
		t.Errorf("Operation: want nil, got %+v", is.Operation)
	}
}

func TestCreate_PartialPods_CreatesOnlyMissing(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	// Instance 0 already exists; Instance 1 missing.
	existing := podForInstance(isvc, 0, false, false)
	c := newFakeClient(t, isvc, existing)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(2)

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	pods := &corev1.PodList{}
	_ = c.List(context.Background(), pods, client.InNamespace("prod"))
	if len(pods.Items) != 2 {
		t.Fatalf("expected 2 pods, got %d", len(pods.Items))
	}
}

// A corrective edit can advance the live target while an initial gang Create
// is only partially materialized. The surviving pod still belongs to the
// pinned Create attempt, so backfilling the missing member from the new target
// would produce a mixed-revision gang that can never converge as one attempt.
func TestCreate_CorrectiveEditDuringPartialGangDoesNotMixRevisions(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	const priorRevision = "llama-70b-engine-bad0bad0"
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-good0bad", Namespace: "prod"},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		PodCount:    1,
		Operation: &v1beta1.InstanceOperation{
			ID:             "create-0-1",
			Type:           v1beta1.InstanceOperationCreate,
			Step:           "CreatePods",
			TargetRevision: priorRevision,
		},
	})
	leader := gangPod(isvc, 0, "leader", 0, 1, false, false)
	leader.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRevision)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("superseded Create retirement must requeue immediately: %+v", result)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("superseded partial Create must not mix revisions: got %d pods, want the one prior-revision survivor", len(pods.Items))
	}
	requireRetiredIntoFreshAttempt(t, findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0),
		"create-0-1", target.Name)
}

func TestCreate_CorrectiveEditDoesNotAdoptUnpinnedPartialGang(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	const priorRevision = "llama-70b-engine-bad0bad0"
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-good0bad", Namespace: "prod"},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		PodCount:    1,
		Operation: &v1beta1.InstanceOperation{
			ID:   "create-0-1",
			Type: v1beta1.InstanceOperationCreate,
			Step: "CreatePods",
		},
	})
	leader := gangPod(isvc, 0, "leader", 0, 1, false, false)
	leader.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRevision)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("superseded Create retirement must requeue immediately: %+v", result)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("unpinned partial Create must not mix revisions: got %d pods, want the one prior-revision survivor", len(pods.Items))
	}
	requireRetiredIntoFreshAttempt(t, findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0),
		"create-0-1", target.Name)
}

func TestCreate_CorrectiveEditRetiresFullyMaterializedGatedGang(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	const priorRevision = "llama-70b-engine-bad0bad0"
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-good0bad", Namespace: "prod"},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			ID:             "create-0-1",
			Type:           v1beta1.InstanceOperationCreate,
			Step:           "CreatePods",
			TargetRevision: priorRevision,
		},
	})
	leader := gangPod(isvc, 0, "leader", 0, 1, false, false)
	worker := gangPod(isvc, 0, "worker", 0, 1, false, false)
	leader.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRevision)
	worker.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRevision)
	leader.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
	worker.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
	c := newFakeClient(t, isvc, ir, leader, worker)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("superseded gated Create must requeue immediately: %+v", result)
	}
	requireRetiredIntoFreshAttempt(t, findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0),
		"create-0-1", target.Name)
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("retirement must not mutate the live pod set: got %d pods want 2", len(pods.Items))
	}
}

func TestCreate_AdoptsUnpinnedAttemptWithoutPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-good0bad", Namespace: "prod"},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			ID:   "create-0-1",
			Type: v1beta1.InstanceOperationCreate,
			Step: "CreatePods",
		},
	})
	c := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Operation == nil || s.Operation.TargetRevision != target.Name {
		t.Fatalf("safe persisted attempt must be pinned to %q; got %+v", target.Name, s)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("adopted Create must materialize the gang: got %d pods, want 2", len(pods.Items))
	}
}

func TestCreate_IdempotentOnAlreadyExists(t *testing.T) {
	resetExpectations(t)
	// Two reconciles back-to-back without the cache observing the first
	// batch — the second call's client.Create returns AlreadyExists,
	// which we treat as a no-op.
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)

	// First call creates the pod.
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc)); err != nil {
		t.Fatalf("first Create: %v", err)
	}
	// Reset expectations so the second call attempts to re-create.
	workload.DefaultExpectations.Forget("prod", "llama-70b", workload.ComponentEngine, 0)
	// Second call should not error even though the pod already exists.
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc)); err != nil {
		t.Fatalf("second Create: %v", err)
	}
}

// Promote to Ready must record RunningRevision so detectUpdateTrigger's
// fast path short-circuits on the next reconcile. Without it, every
// fresh Instance triggers a spurious recreate on its second pass (the
// per-pod diff false-positives against post-Render mutations).
//
// Guard: Create's promote only stamps RunningRevision=target.Name
// when the existing pods actually carry target's revision hash — see
// existingPodsMatchTargetRevision. The test pod is given a rev-hash
// label matching the target so the normal-flow promote fires.
func TestCreate_PromoteRecordsRunningRevision(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-deadbeef", Namespace: "prod"},
	}
	// Pre-seed a pod past the promote bar so reconcileInstance jumps
	// straight to the promote step. The pod's rev-hash matches target's
	// suffix — the production-normal case (createMissingPods stamps the
	// label from revisionHashFromTarget(target)).
	pod := promotablePodForInstance(isvc, 0)
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(target.Name)
	c := newFakeClient(t, isvc, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil {
		t.Fatal("InstanceStatus[0] must exist after promote")
	}
	if s.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("Phase: got %q want Ready", s.Phase)
	}
	if s.RunningRevision != target.Name {
		t.Errorf("RunningRevision: got %q want %q (Create promote must record target hash)",
			s.RunningRevision, target.Name)
	}
}

// TestCreate_PromoteSkipsRunningRevisionForOffTargetPods pins the
// bump-during-bump rule in Create.reconcileInstance:
// when existing pods are runtime-ready but carry a different revision
// hash from target (e.g., they were created by an earlier surge cycle
// built for a target since replaced), the promote MUST NOT write
// RunningRevision=target.Name — that would falsely advertise the pods
// as on target. The promote records the one revision every active pod
// carries (podSetRevision), here the prior revision, so the next
// reconcile's detectUpdateTrigger fires a fresh surge cycle to roll
// the pods to target.
func TestCreate_PromoteSkipsRunningRevisionForOffTargetPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	// Seed status: Instance is in a transient Phase (e.g., Creating
	// after an earlier surge promote) with the prior revision recorded
	// as RunningRevision. The Create promote should NOT clobber this.
	priorRev := "llama-70b-engine-priorrev"
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     1,
		Phase:           v1beta1.OMENativeInstanceCreating,
		RunningRevision: priorRev,
	})
	// Pre-seed a pod past the promote bar, labeled with the PRIOR
	// revision's hash (not target's), so reconcileInstance finds it and
	// reaches the promote step.
	pod := promotablePodForInstance(isvc, 0)
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRev)
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil {
		t.Fatal("InstanceStatus[0] must exist after promote")
	}
	if s.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("Phase: got %q want Ready", s.Phase)
	}
	// The load-bearing assertion: RunningRevision must NOT have been
	// updated to target.Name — the pod is genuinely on priorRev.
	if s.RunningRevision != priorRev {
		t.Errorf("RunningRevision: got %q want %q (Create promote must NOT clobber RunningRevision when pods are off-target)",
			s.RunningRevision, priorRev)
	}
}

// A missing rollout target permits promotion at a known running version,
// but pod health alone cannot establish a version the row does not name.
func TestCreate_PromoteWithNilTargetRequiresAKnownRevision(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("known=%t", known), func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("example-model", "namespace-a", 1)
			row := v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
				Operation: &v1beta1.InstanceOperation{ID: "create-0", Type: v1beta1.InstanceOperationCreate}}
			if known {
				row.RunningRevision = fixtureRevision(t, isvc).Name
			}
			pod := promotablePodForInstance(isvc, 0)
			c := newFakeClient(t, isvc, instanceIR(isvc, workload.ComponentEngine, row), pod)
			input := buildTestInput(isvc, c, workload.ComponentEngine)
			_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(1), nil)
			if errors.Is(err, query.ErrRevisionUnknown) != !known || (known && err != nil) {
				t.Fatalf("Create error = %v, want unknown revision=%t", err, !known)
			}
			s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if s == nil || s.RunningRevision != row.RunningRevision {
				t.Fatalf("running revision changed: %+v", s)
			}
			if known {
				if s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
					t.Fatalf("known revision did not finish its attempt: %+v", s)
				}
			} else if !reflect.DeepEqual(*s, row) {
				t.Fatalf("unverified promotion changed its attempt: %+v", s)
			}
		})
	}
}

// Gang RecreateInstance race.
//
// A pod loss in an already-Ready Instance can be recovered two ways: the
// Restart pass (whole-Instance drain+recreate — the RecreateInstance
// contract) and the Create pass (backfill the missing pod by name). These
// race. Were Create to win it would stamp Phase=Creating, which latches
// the outcome by making DetectRestartTrigger skip on every later pass — so
// RecreateInstance would silently degrade to "recreate just the dead pod"
// (the leader and surviving workers keep their incarnation).
//
// Create therefore defers partial-Instance recovery to Restart under
// RecreateInstance, so Restart deterministically owns whole-gang recreate.

// gangPod fabricates a leader/worker gang pod (podForInstance only emits
// the single-pod "default" runner).
func gangPod(isvc *v1beta1.InferenceService, idx int32, runner string, ordinal int32, incarnation int64, ready, serving bool) *corev1.Pod {
	labels := testPodLabels(isvc.Name, workload.ComponentEngine, idx, runner, incarnation, ordinal)
	labels[query.LabelRevisionHash] = testRevisionHash
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, runner, ordinal),
			Namespace: isvc.Namespace,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
	}
	now := metav1.NewTime(time.Now())
	if ready {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now,
		})
	}
	if serving {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: now,
		})
	}
	return pod
}

// buildPlanGangEngine builds a multi-pod (leader+worker) engine plan with
// the given restart policy. Instance 0 sits at incarnation 2 — an
// established Instance that has already been Ready.
func buildPlanGangEngine(restart workload.RestartPolicy) workload.ComponentPlan {
	return workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		Replicas:             1,
		RestartPolicy:        restart,
		InstanceReadyTimeout: 30 * time.Minute,
		Instances: []workload.InstancePlan{{
			Index:       0,
			Incarnation: 2,
			Runners:     []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
		}},
	}
}

// seedReadyInstance stamps the ISVC status with one already-Ready engine
// Instance at the given index/incarnation.
func seedReadyInstance(isvc *v1beta1.InferenceService, idx int32, incarnation int64) *v1beta1.InferenceReplica {
	return instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       idx,
		Incarnation: incarnation,
		Phase:       v1beta1.OMENativeInstanceReady,
	})
}

// An already-Ready gang that loses a pod must NOT be self-healed
// pod-by-pod by Create under RecreateInstance — that races Restart's
// whole-gang recreate and degrades the policy. Create must defer.
func TestCreate_RecreateInstance_DefersPartialGangToRestart(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedReadyInstance(isvc, 0, 2)
	// Established gang lost its worker: leader present, worker gone.
	leader := gangPod(isvc, 0, "leader", 0, 2, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// The missing worker MUST NOT be backfilled — Restart owns whole-gang recreate.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("Create must defer partial-gang recovery to Restart under RecreateInstance: got %d pod(s), want 1 (leader only)", len(pods.Items))
	}
	// Phase MUST stay Ready — stamping Creating here is what latches the race.
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("Phase must remain Ready (Create must not stamp Creating): got %+v", s)
	}
}

// Contrast: under a non-RecreateInstance policy, Create still self-heals a
// missing pod — Restart isn't responsible for recovery there.
func TestCreate_NonRecreatePolicy_SelfHealsMissingPod(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedReadyInstance(isvc, 0, 2)
	leader := gangPod(isvc, 0, "leader", 0, 2, true, true)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("non-RecreateInstance policy must self-heal the missing pod: got %d pod(s), want 2", len(pods.Items))
	}
}

// The guard must not block legitimate fresh creation: an Instance that has
// never been Ready (no status) under RecreateInstance is still
// materialized by Create — otherwise initial bring-up deadlocks (Create
// defers, Restart can't fire on a never-Ready Instance).
func TestCreate_RecreateInstance_StillMaterializesFreshInstance(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	// No instance status seeded → fresh, never Ready.
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("RecreateInstance must still materialize a fresh gang Instance: got %d pod(s), want 2 (leader+worker)", len(pods.Items))
	}
}

// seedMaterializedGang stamps a Create-owned gang Instance that was
// already observed complete (PodCount == 2) at the given phase — the
// reference shape a drained node leaves behind.
func seedMaterializedGang(isvc *v1beta1.InferenceService, phase v1beta1.OMENativeInstancePhase, podCount int32) *v1beta1.InferenceReplica {
	return instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     2,
		Phase:           phase,
		PodCount:        podCount,
		RunningRevision: "llama-70b-engine-" + testRevisionHash,
		TargetRevision:  "llama-70b-engine-" + testRevisionHash,
		Operation: &v1beta1.InstanceOperation{
			ID: "create-0-1", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods",
		},
	})
}

// A gang that lost a member while below Ready must reach Restart, not
// Create's per-pod backfill: backfilling leaves the survivor at the old
// incarnation, holding the domain the replacement needs.
func TestCreate_RecreateInstance_DefersNonReadyPartialGang(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedMaterializedGang(isvc, v1beta1.OMENativeInstanceCreating, 2)
	leader := gangPod(isvc, 0, "leader", 0, 2, false /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("Create must defer a non-Ready partial gang to Restart: got %d pod(s), want 1 (leader only)", len(pods.Items))
	}
}

// Once CreatePods is committed, an interrupted gang is repaired by Restart
// as one unit. Create must not backfill the missing member at the old
// incarnation even when the latest published PodCount reflects only the
// survivor.
func TestCreate_RecreateInstance_DefersInterruptedGangMaterialization(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedMaterializedGang(isvc, v1beta1.OMENativeInstanceCreating, 1)
	leader := gangPod(isvc, 0, "leader", 0, 2, false /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("Create must defer an interrupted gang to Restart: got %d pod(s), want 1", len(pods.Items))
	}
}

// seedInstanceStatuses stamps the ISVC status with the given engine
// InstanceStatuses verbatim — lets a test set per-index Phase to model
// a mid-rollout snapshot.
func seedInstanceStatuses(isvc *v1beta1.InferenceService, statuses ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	return instanceIR(isvc, workload.ComponentEngine, statuses...)
}

// CreateFreshIndices must materialize brand-new (surge-free) indices
// while leaving an index mid-update untouched: with index 0 Updating and
// indices 1,2 absent, it creates pods for 1 and 2 only and never
// duplicates index 0's in-flight pod.
func TestCreateFreshIndices_CreatesAbsentSkipsUpdating(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 3)
	// Index 0 is mid-surge (Phase=Updating); indices 1,2 have no status.
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     1,
		Phase:           v1beta1.OMENativeInstanceUpdating,
		RunningRevision: "llama-70b-engine-priorrev",
	})
	// Index 0's existing in-flight pod — present so we can assert it is
	// neither touched nor duplicated.
	pod0 := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, pod0)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(3)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	// Index 0: exactly the original pod, no duplicate at any ordinal.
	if !got["llama-70b-engine-0-default-0"] {
		t.Errorf("index 0's in-flight pod must remain; got %v", got)
	}
	if got["llama-70b-engine-0-default-1"] {
		t.Errorf("index 0 must NOT be duplicated at ordinal 1; got %v", got)
	}
	// Indices 1,2: fresh pods created.
	if !got["llama-70b-engine-1-default-0"] {
		t.Errorf("fresh index 1 pod must be created; got %v", got)
	}
	if !got["llama-70b-engine-2-default-0"] {
		t.Errorf("fresh index 2 pod must be created; got %v", got)
	}
	if len(pods.Items) != 3 {
		t.Fatalf("expected 3 pods (index 0 in-flight + fresh 1,2), got %d: %v", len(pods.Items), got)
	}

	// Index 0's status MUST be left untouched at Phase=Updating —
	// CreateFreshIndices never reconciles it.
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("index 0 Phase must stay Updating (not reconciled by fresh pass); got %+v", s)
	}
	for _, idx := range []int32{1, 2} {
		s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, idx)
		if s == nil || s.Operation == nil {
			t.Errorf("fresh index %d must have a Create operation; got %+v", idx, s)
			continue
		}
		if s.Operation.TargetRevision != target.Name {
			t.Errorf("fresh index %d Create TargetRevision: got %q want %q",
				idx, s.Operation.TargetRevision, target.Name)
		}
	}
}

// A scale-up never disturbs a Ready Instance: the added replicas are
// brand-new indices created alongside it, and the Ready row keeps its
// phase, its incarnation and its pod.
//
// Cells: instance/Ready/spec.replicasUp/before
func TestCreateFreshIndices_ReadyIndexUntouchedByScaleUp(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     3,
		Phase:           v1beta1.OMENativeInstanceReady,
		RunningRevision: "llama-70b-engine-currentrev",
	})
	pod0 := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, pod0)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(2)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-currentrev", Namespace: "prod"},
	}

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	before := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if before == nil || before.Phase != v1beta1.OMENativeInstanceReady ||
		before.Incarnation != 3 || before.Operation != nil {
		t.Fatalf("the Ready index must be left exactly as it was, got %+v", before)
	}
	fresh := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if fresh == nil || fresh.Operation == nil || fresh.Operation.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("the added index must open its own Create, got %+v", fresh)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	if len(pods.Items) != 2 || !got[pod0.Name] || !got["llama-70b-engine-1-default-0"] {
		t.Fatalf("expected the Ready pod plus one fresh pod, got %v", got)
	}
}

// CreateFreshIndices must be a no-op when the only Instance is mid-update
// — pure rollouts must not trigger any create work.
func TestCreateFreshIndices_NoOpWhenOnlyIndexUpdating(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     1,
		Phase:           v1beta1.OMENativeInstanceUpdating,
		RunningRevision: "llama-70b-engine-priorrev",
	})
	pod0 := podForInstance(isvc, 0, true, true)
	c := newFakeClient(t, isvc, ir, pod0)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(1)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	res, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target)
	if err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}
	// No qualifying index → quick no-op result (no requeue scheduled).
	if res.Requeue || res.RequeueAfter != 0 {
		t.Errorf("expected no-op result for pure rollout, got %+v", res)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("CreateFreshIndices must not create/duplicate anything for a pure rollout; got %d pods", len(pods.Items))
	}
}

// CreateFreshIndices must not treat a surge TARGET marker as a
// surge-free index: the replacement-gang slot is Phase=Creating but
// carries the owning op (Update for a gang surge, Migrate for a
// migration surge). Overwriting the marker with a Create stamp unpins
// the index from the plan and scale-down churn-deletes the in-flight
// replacement. With index 1 absent (genuine scale-up) and index 2 a
// marker, only index 1 may be reconciled.
func TestCreateFreshIndices_PreservesSurgeTargetMarker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opType workload.InstanceOperationType
		step   string
	}{
		{name: "gang surge target", opType: workload.InstanceOperationUpdate, step: workload.UpdateStepGangSurgeTarget},
		{name: "migration surge target", opType: workload.InstanceOperationMigrate, step: "CreateSurge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("llama-70b", "prod", 3)
			markerOp := &v1beta1.InstanceOperation{
				ID:   "op-marker",
				Type: v1beta1.InstanceOperationType(tc.opType),
				Step: tc.step,
			}
			ir := seedInstanceStatuses(isvc,
				v1beta1.OMENativeInstanceStatus{
					Index: 0, Incarnation: 1,
					Phase:           v1beta1.OMENativeInstanceUpdating,
					RunningRevision: "llama-70b-engine-priorrev",
				},
				v1beta1.OMENativeInstanceStatus{
					Index: 2, Incarnation: 1,
					Phase:     v1beta1.OMENativeInstanceCreating,
					Operation: markerOp,
				},
			)
			pod0 := podForInstance(isvc, 0, true, true)
			c := newFakeClient(t, isvc, ir, pod0)
			input := buildTestInput(isvc, c, workload.ComponentEngine)
			// buildTestInput doesn't project Operation; the predicate under
			// test reads it from ObservedState, so mirror the marker there.
			for i := range input.ObservedState.InstanceStatuses {
				if input.ObservedState.InstanceStatuses[i].Index == 2 {
					input.ObservedState.InstanceStatuses[i].Operation = &workload.InstanceOperation{
						ID: "op-marker", Type: tc.opType, Step: tc.step,
					}
				}
			}
			plan := buildPlanSinglePodEngine(3)
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
				t.Fatalf("CreateFreshIndices: %v", err)
			}

			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			got := map[string]bool{}
			for _, p := range pods.Items {
				got[p.Name] = true
			}
			if !got["llama-70b-engine-1-default-0"] {
				t.Errorf("fresh index 1 pod must be created; got %v", got)
			}
			if got["llama-70b-engine-2-default-0"] {
				t.Errorf("marker index 2 must not be materialized by the fresh pass; got %v", got)
			}
			s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 2)
			if s == nil || s.Operation == nil ||
				s.Operation.Type != v1beta1.InstanceOperationType(tc.opType) ||
				s.Operation.Step != tc.step {
				t.Errorf("surge target marker must be preserved; got %+v", s)
			}
		})
	}
}

// TestCreate_PromotionWaitsOutTheWindowAndRequeuesAtItsRemainder: a set that
// is PodReady but still inside the Component's minReadySeconds window is not
// promoted, and the pass requeues at what is left of the window — computed
// from the Ready transition, not from the create poll interval. Once the
// window elapses the promote still comes from the pass that re-checks the
// whole bar, not from the timer.
//
// Cells: instance/Create/CreatePods/pod.ready[source]/before, instance/Create/CreatePods/pod.containersReady[source]/before, instance/Create/CreatePods/timer.minReady/before
func TestCreate_PromotionWaitsOutTheWindowAndRequeuesAtItsRemainder(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	pod := promotablePodForInstance(isvc, 0)
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(start.Add(-5 * time.Second))
		}
	}
	c := newFakeClient(t, isvc, pod)
	clk := clocktesting.NewFakeClock(start)
	plan := buildPlanSinglePodEngine(1)
	plan.MinReadySeconds = 20

	create := func() ctrl.Result {
		t.Helper()
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.Clock = clk
		// The dispatcher owns one sink per pass; wire one so the remainder
		// this pass deposits reaches its own requeue.
		input.PromoteWindow = &workload.PromoteWindow{}
		result, err := ops.Create(context.Background(), workload.Deps{Client: c, Clock: clk}, input, plan, fixtureRevision(t, isvc))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		return result
	}

	result := create()
	if got, want := result.RequeueAfter, 15*time.Second; got != want {
		t.Fatalf("requeue inside the window: got %s, want the window remainder %s", got, want)
	}
	if insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine); len(insts) != 0 {
		t.Fatalf("promoted inside the window: %+v", insts)
	}

	clk.SetTime(start.Add(15 * time.Second))
	result = create()
	if result.RequeueAfter != 0 {
		t.Fatalf("requeue after the window elapsed: got %s, want none", result.RequeueAfter)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("promote after the window: got %+v, want Phase=Ready", s)
	}
}

type batchMutationRecorder struct {
	statuses map[int32]workload.InstanceStatus
	batches  [][]int32
	events   []string
	fail     error
}

func newBatchMutationRecorder(observed []workload.InstanceStatus) *batchMutationRecorder {
	r := &batchMutationRecorder{statuses: make(map[int32]workload.InstanceStatus, len(observed))}
	for _, status := range observed {
		r.statuses[status.Index] = status
	}
	return r
}

func (r *batchMutationRecorder) apply(_ context.Context, mutations []workload.InstanceMutation) error {
	if len(mutations) == 0 {
		return nil
	}
	indices := make([]int32, 0, len(mutations))
	for _, mutation := range mutations {
		indices = append(indices, mutation.Index)
	}
	r.batches = append(r.batches, indices)
	r.events = append(r.events, fmt.Sprintf("status:%v", indices))
	if r.fail != nil {
		return r.fail
	}
	type committedMutation struct {
		onCommit func(previous, current *workload.InstanceStatus)
		previous *workload.InstanceStatus
		current  *workload.InstanceStatus
	}
	committed := make([]committedMutation, 0, len(mutations))
	for _, mutation := range mutations {
		if mutation.Remove {
			status, found := r.statuses[mutation.Index]
			if !found || (mutation.Precondition != nil && !mutation.Precondition(&status)) {
				continue
			}
			delete(r.statuses, mutation.Index)
			if mutation.OnCommit != nil {
				previous := status
				committed = append(committed, committedMutation{onCommit: mutation.OnCommit, previous: &previous})
			}
			continue
		}
		status, ok := r.statuses[mutation.Index]
		var previous *workload.InstanceStatus
		if !ok {
			status = workload.InstanceStatus{Index: mutation.Index}
		} else {
			copy := status
			previous = &copy
		}
		if mutation.Precondition != nil && !mutation.Precondition(&status) {
			continue
		}
		if mutation.Mutate(&status) {
			r.statuses[mutation.Index] = status
			if mutation.OnCommit != nil {
				current := status
				committed = append(committed, committedMutation{onCommit: mutation.OnCommit, previous: previous, current: &current})
			}
		}
	}
	for _, mutation := range committed {
		mutation.onCommit(mutation.previous, mutation.current)
	}
	return nil
}

// These fixtures have no retry blocks. Check the empty block after the
// instance updates supply their versions and start times.
func enableVersionedBatchWrites(input *workload.ReconcileInput) {
	input.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workload.InstanceMutation, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		if err := input.ApplyInstanceMutations(ctx, mutations); err != nil {
			return err
		}
		block := workload.RetryBlock{TargetRevision: rev}
		if mutate != nil && mutate(&block) != workload.RetryBlockUnchanged {
			return fmt.Errorf("batch fixture cannot persist a retry block for %s", rev)
		}
		return nil
	}
}

type podCreateObserver struct {
	client.Client
	beforeCreate func(*corev1.Pod) error
}

func (c *podCreateObserver) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pod, ok := obj.(*corev1.Pod); ok && c.beforeCreate != nil {
		if err := c.beforeCreate(pod); err != nil {
			return err
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

type failingPodStatusClient struct {
	client.Client
	podName string
	err     error
}

func (c *failingPodStatusClient) Status() client.SubResourceWriter {
	return &failingPodStatusWriter{
		SubResourceWriter: c.Client.Status(),
		podName:           c.podName,
		err:               c.err,
	}
}

type failingPodStatusWriter struct {
	client.SubResourceWriter
	podName string
	err     error
}

func (w *failingPodStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if pod, ok := obj.(*corev1.Pod); ok && pod.Name == w.podName {
		return w.err
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// newReadyBatchFixture seeds `replicas` mid-Create Instances whose pods all
// clear the shared promote bar, so one pass promotes the whole batch.
func newReadyBatchFixture(t *testing.T, name string, replicas int32) (*v1beta1.InferenceService, client.Client, workload.ReconcileInput) {
	t.Helper()
	return newBatchFixture(t, name, replicas, replicas)
}

// newBatchFixture is newReadyBatchFixture with the first `promotable`
// Instances past the promote bar and the rest only ContainersReady — the
// state a pass finds when it still owes those Instances their serving-gate
// write, which is the write the promote bar waits on.
func newBatchFixture(t *testing.T, name string, replicas, promotable int32) (*v1beta1.InferenceService, client.Client, workload.ReconcileInput) {
	t.Helper()
	isvc := minimalISVC(name, "prod", int(replicas))
	statuses := make([]v1beta1.OMENativeInstanceStatus, 0, replicas)
	objects := []client.Object{isvc}
	for idx := int32(0); idx < replicas; idx++ {
		statuses = append(statuses, v1beta1.OMENativeInstanceStatus{
			Index:       idx,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				Type:      v1beta1.InstanceOperationCreate,
				StartedAt: metav1.Now(),
			},
		})
		if idx < promotable {
			objects = append(objects, promotablePodForInstance(isvc, idx))
			continue
		}
		objects = append(objects, podForInstance(isvc, idx, true /* ready */, false /* serving */))
	}
	objects = append(objects, instanceIR(isvc, workload.ComponentEngine, statuses...))
	c := newFakeClient(t, objects...)
	return isvc, c, buildTestInput(isvc, c, workload.ComponentEngine)
}

func requireMutationPodsServing(ctx context.Context, c client.Client, isvc *v1beta1.InferenceService, mutations []workload.InstanceMutation) error {
	for _, mutation := range mutations {
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, mutation.Index, "default", 0),
		}
		if err := c.Get(ctx, key, pod); err != nil {
			return fmt.Errorf("get ready pod for instance %d: %w", mutation.Index, err)
		}
		if !podreadiness.IsServing(pod) {
			return fmt.Errorf("Ready status for instance %d was committed before its Pod became serving", mutation.Index)
		}
	}
	return nil
}

func TestCreate_BatchedFreshStartsHonorConfiguredCapAndCommitBeforePods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batched", "prod", 5)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	observedCreates := make([]int32, 0, podBatchSize)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return fmt.Errorf("parse instance index on pod %s: %w", pod.Name, err)
		}
		idx := int32(idx64)
		status, ok := recorder.statuses[idx]
		if !ok || status.Phase != workload.InstancePhaseCreating || status.Operation == nil ||
			status.Operation.Type != workload.InstanceOperationCreate || status.Operation.Step != "CreatePods" {
			return fmt.Errorf("pod %s created before its Creating intent was committed: %+v", pod.Name, status)
		}
		recorder.events = append(recorder.events, fmt.Sprintf("pod:%d", idx))
		observedCreates = append(observedCreates, idx)
		return nil
	}}

	enableVersionedBatchWrites(&input)
	result, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(5), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("a capped pass with deferred fresh Instances must requeue")
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1}) {
		t.Fatalf("Creating batches: got %v, want one batch [0 1]", recorder.batches)
	}
	if !reflect.DeepEqual(observedCreates, []int32{0, 1}) {
		t.Fatalf("created Instance indices: got %v, want [0 1]", observedCreates)
	}
	wantEvents := []string{"status:[0 1]", "pod:0", "pod:1"}
	if !reflect.DeepEqual(recorder.events, wantEvents) {
		t.Fatalf("write-ahead order: got %v, want %v", recorder.events, wantEvents)
	}

	pods := &corev1.PodList{}
	if err := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != int(podBatchSize) {
		t.Fatalf("pods created in capped pass: got %d, want %d", len(pods.Items), podBatchSize)
	}
}

func TestCreate_BatchedTwoThousandReplicaScaleUpSelectsOneConfiguredWave(t *testing.T) {
	resetExpectations(t)
	const replicas int32 = 2001
	const waveSize int32 = 100
	isvc := minimalISVC("batch-large-scale", "prod", int(replicas))
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	configuredWaveSize := waveSize
	input.ScaleUpPodBatchSize = &configuredWaveSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	enableVersionedBatchWrites(&input)
	result, err := ops.Create(context.Background(), workload.Deps{Client: base}, input, buildPlanSinglePodEngine(replicas), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("a large capped scale-up must requeue the deferred replicas")
	}
	if len(recorder.batches) != 1 || len(recorder.batches[0]) != int(waveSize) {
		t.Fatalf("Creating batches: got lengths %v, want one batch of %d", recorder.batches, waveSize)
	}
	for idx, got := range recorder.batches[0] {
		if got != int32(idx) {
			t.Fatalf("Creating batch index %d: got %d, want stable prefix index %d", idx, got, idx)
		}
	}
	pods := &corev1.PodList{}
	if err := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list Pods: %v", err)
	}
	if len(pods.Items) != int(waveSize) {
		t.Fatalf("Pods created in first 2,001-replica wave: got %d, want %d", len(pods.Items), waveSize)
	}
	if len(recorder.statuses) != int(waveSize) {
		t.Fatalf("Creating statuses in first wave: got %d, want %d", len(recorder.statuses), waveSize)
	}
}

func TestCreate_BatchedNilPodBudgetIsUnbounded(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-unbounded", "prod", 5)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.ScaleUpPodBatchSize = nil
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(5), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	wantBatch := []int32{0, 1, 2, 3, 4}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], wantBatch) {
		t.Fatalf("Creating batches with nil budget: got %v, want %v", recorder.batches, wantBatch)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 5 {
		t.Fatalf("pods created with nil budget: got %d, want 5", len(pods.Items))
	}
}

func TestCreate_BatchedPodBudgetExactFit(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-exact-fit", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(10)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	plan := buildPlanSinglePodEngine(3)
	plan.Instances[1].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}
	createdByInstance := map[int32]int{}
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		createdByInstance[int32(idx64)]++
		return nil
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1, 2}) {
		t.Fatalf("exact-fit Creating batch: got %v, want [[0 1 2]]", recorder.batches)
	}
	wantCreates := map[int32]int{0: 1, 1: 8, 2: 1}
	if !reflect.DeepEqual(createdByInstance, wantCreates) {
		t.Fatalf("exact-fit pod creates: got %v, want %v", createdByInstance, wantCreates)
	}
}

func TestCreate_BatchedZeroPodBudgetBlocksOversizedGang(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-zero", "prod", 1)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(0)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	plan := buildPlanSinglePodEngine(1)
	plan.Instances[0].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}
	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("zero Pod budget must requeue deferred work")
	}
	if len(recorder.batches) != 0 {
		t.Fatalf("Creating batches with zero budget: got %v, want none", recorder.batches)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("pods created with zero budget: got %d, want 0", len(pods.Items))
	}
}

func TestCreate_BatchedCreatingPersistenceFailureCreatesNoPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-failure", "prod", 3)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	recorder.fail = errors.New("status unavailable")
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), nil)
	if err == nil {
		t.Fatal("Create succeeded despite a failed Creating status batch")
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1}) {
		t.Fatalf("attempted Creating batches: got %v, want [[0 1]]", recorder.batches)
	}

	pods := &corev1.PodList{}
	if listErr := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list pods: %v", listErr)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("Pods created after failed write-ahead status: got %d, want 0", len(pods.Items))
	}
}

func TestCreate_BatchedMissingStatusOwnerCreatesNoPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-owner-gone", "prod", 3)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = func(context.Context, []workload.InstanceMutation) error {
		t.Fatal("owner-aware atomic status capability was bypassed")
		return nil
	}
	atomicCalls := 0
	input.ApplyInstanceMutationsWithRetryBlock = func(_ context.Context, mutations []workload.InstanceMutation, revision string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		atomicCalls++
		if len(mutations) != 2 {
			t.Fatalf("atomic batch length: got %d, want 2", len(mutations))
		}
		if !reflect.DeepEqual([]int32{mutations[0].Index, mutations[1].Index}, []int32{0, 1}) {
			t.Fatalf("atomic batch indices: got [%d %d], want [0 1]", mutations[0].Index, mutations[1].Index)
		}
		if revision != "" || mutate != nil {
			t.Fatalf("nil-target atomic write: revision=%q mutate=%v, want empty and nil", revision, mutate != nil)
		}
		return workload.ErrStatusOwnerGone
	}

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), nil)
	if err != nil {
		t.Fatalf("Create after owner deletion: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("Create result after owner deletion: got %+v, want zero", result)
	}
	if atomicCalls != 1 {
		t.Fatalf("atomic status calls: got %d, want 1", atomicCalls)
	}
	pods := &corev1.PodList{}
	if listErr := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list pods: %v", listErr)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("Pods created after the status owner disappeared: got %d, want 0", len(pods.Items))
	}
}

func TestCreate_BatchedAtomicRetryBlockFailureCreatesNoStatusOrPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-retry-failure", "prod", 2)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-retry-failure-engine-deadbeef", Namespace: isvc.Namespace},
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name,
		State:          workload.RetryBlockBackoff,
	}}
	retryErr := errors.New("retry block unavailable")
	retryCalls := 0
	var retryDisposition workload.RetryBlockDisposition
	var attemptedBatch []int32
	input.ApplyInstanceMutationsWithRetryBlock = func(_ context.Context, mutations []workload.InstanceMutation, revision string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		retryCalls++
		// The writer evaluates both changes before the combined write fails.
		for _, mutation := range mutations {
			attemptedBatch = append(attemptedBatch, mutation.Index)
			mutation.Mutate(&workload.InstanceStatus{Index: mutation.Index})
		}
		block := workload.FindRetryBlock(input.ObservedState.RetryBlocks, revision)
		if block == nil {
			return fmt.Errorf("missing RetryBlock for %s", revision)
		}
		copy := *block
		retryDisposition = mutate(&copy)
		return retryErr
	}

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(2), target)
	if !errors.Is(err, retryErr) {
		t.Fatalf("Create error: got %v, want retry persistence failure", err)
	}
	if !reflect.DeepEqual(attemptedBatch, []int32{0, 1}) {
		t.Fatalf("attempted atomic batch: got %v, want [0 1]", attemptedBatch)
	}
	if len(recorder.batches) != 0 {
		t.Fatalf("separate InstanceStatus batches after atomic failure: got %v, want none", recorder.batches)
	}
	if retryCalls != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d, want 1", retryCalls)
	}
	if retryDisposition != workload.RetryBlockPersist {
		t.Fatalf("RetryBlock disposition: got %v, want Persist", retryDisposition)
	}
	for _, idx := range []int32{0, 1} {
		if _, ok := recorder.statuses[idx]; ok {
			t.Errorf("instance %d status committed despite atomic RetryBlock failure", idx)
		}
	}
	pods := &corev1.PodList{}
	if listErr := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list pods: %v", listErr)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("Pods created after failed RetryBlock write: got %d, want 0", len(pods.Items))
	}
}

func TestCreate_InstanceOnlyFallbackRetryBlockFailureStopsAfterFirstStatus(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-retry-fallback", "prod", 2)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-retry-fallback-engine-deadbeef", Namespace: isvc.Namespace},
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name,
		State:          workload.RetryBlockBackoff,
	}}
	retryErr := errors.New("retry block unavailable")
	retryCalls := 0
	input.MutateRetryBlock = func(_ context.Context, revision string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		retryCalls++
		if revision != target.Name {
			return fmt.Errorf("retry revision: got %q, want %q", revision, target.Name)
		}
		block := input.ObservedState.RetryBlocks[0]
		if got := mutate(&block); got != workload.RetryBlockPersist {
			return fmt.Errorf("RetryBlock disposition: got %v, want Persist", got)
		}
		return retryErr
	}

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(2), target)
	if !errors.Is(err, retryErr) {
		t.Fatalf("Create error: got %v, want retry persistence failure", err)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0}}) {
		t.Fatalf("fallback Creating batches: got %v, want [[0]]", recorder.batches)
	}
	if retryCalls != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d, want 1", retryCalls)
	}
	if status := recorder.statuses[0]; status.Phase != workload.InstancePhaseCreating || status.Operation == nil {
		t.Fatalf("first fallback status: got %+v, want durable Creating intent", status)
	}
	if _, found := recorder.statuses[1]; found {
		t.Fatal("fallback path committed a later Creating status after RetryBlock failure")
	}
	pods := &corev1.PodList{}
	if listErr := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list Pods: %v", listErr)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("Pods created after failed RetryBlock write: got %d, want 0", len(pods.Items))
	}
}

func TestCreate_BatchedAtomicCreatingFailureDoesNotBlockReadyInstances(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-atomic-isolation", "prod", 2)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-atomic-isolation-engine-" + testRevisionHash, Namespace: isvc.Namespace},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation:   &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate},
	})
	pod := promotablePodForInstance(isvc, 0)
	base := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockBackoff}}
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	atomicErr := errors.New("atomic Creating status unavailable")
	input.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workload.InstanceMutation, _ string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		if mutate == nil {
			return recorder.apply(ctx, mutations)
		}
		for _, mutation := range mutations {
			row := recorder.statuses[mutation.Index]
			row.Index = mutation.Index
			mutation.Mutate(&row)
		}
		block := workload.RetryBlock{TargetRevision: target.Name, State: workload.RetryBlockBackoff}
		if got := mutate(&block); got != workload.RetryBlockPersist {
			return fmt.Errorf("RetryBlock disposition: got %v, want Persist", got)
		}
		return atomicErr
	}

	_, err := ops.Create(context.Background(), workload.Deps{Client: base}, input, buildPlanSinglePodEngine(2), target)
	if !errors.Is(err, atomicErr) {
		t.Fatalf("Create error: got %v, want atomic failure", err)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0}) {
		t.Fatalf("unrelated Ready batch: got %v, want [[0]]", recorder.batches)
	}
	if status := recorder.statuses[0]; status.Phase != workload.InstancePhaseReady {
		t.Fatalf("ready instance was blocked by Creating failure: got %+v", status)
	}
	if _, ok := recorder.statuses[1]; ok {
		t.Fatal("missing instance status committed despite atomic Creating failure")
	}
	freshPod := &corev1.Pod{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(pod), freshPod); err != nil {
		t.Fatalf("get ready Pod: %v", err)
	}
	if !podreadiness.IsServing(freshPod) {
		t.Fatal("ready instance Pod did not become serving")
	}
}

func TestCreate_BatchedActionsPreservePlanOrder(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-plan-order", "prod", 3)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       1,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation:   &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate},
	})
	readyPod := promotablePodForInstance(isvc, 1)
	base := newFakeClient(t, isvc, ir, readyPod)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		recorder.events = append(recorder.events, fmt.Sprintf("pod:%d", idx))
		return nil
	}}

	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	wantEvents := []string{"status:[0]", "pod:0", "status:[1]", "status:[2]", "pod:2"}
	if !reflect.DeepEqual(recorder.events, wantEvents) {
		t.Fatalf("action order: got %v, want %v", recorder.events, wantEvents)
	}
	freshReadyPod := &corev1.Pod{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(readyPod), freshReadyPod); err != nil {
		t.Fatalf("get ready Pod: %v", err)
	}
	if !podreadiness.IsServing(freshReadyPod) {
		t.Fatal("ready instance Pod did not become serving")
	}
}

func TestCreate_BatchedCreatingFailurePreservesNoOpPrefix(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-creating-noop-prefix", "prod", 2)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation:   &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, TargetRevision: fixtureRevision(t, isvc).Name},
	})
	base := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	statusErr := errors.New("Creating status unavailable")
	statusCalls := 0
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		statusCalls++
		if statusCalls == 2 {
			return statusErr
		}
		return recorder.apply(ctx, mutations)
	}
	input.MutateInstance = unexpectedPerInstanceMutation
	attempted := make([]int32, 0, 1)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		attempted = append(attempted, int32(idx))
		return nil
	}}

	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(2), fixtureRevision(t, isvc))
	if !errors.Is(err, statusErr) {
		t.Fatalf("Create error: got %v, want Creating status failure", err)
	}
	if !reflect.DeepEqual(attempted, []int32{0}) {
		t.Fatalf("Pod-create attempts before status failure: got %v, want [0]", attempted)
	}
	if _, exists := recorder.statuses[1]; exists {
		t.Fatal("failing changed-status action committed unexpectedly")
	}
}

func TestCreate_BatchedReadyFailurePreservesNoOpPrefix(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-ready-noop-prefix", "prod", 2)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: fixtureRevision(t, isvc).Name},
		v1beta1.OMENativeInstanceStatus{
			Index:       1,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation:   &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate},
		},
	)
	pod0 := promotablePodForInstance(isvc, 0)
	pod1 := promotablePodForInstance(isvc, 1)
	base := newFakeClient(t, isvc, ir, pod0, pod1)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	statusErr := errors.New("Ready status unavailable")
	statusCalls := 0
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		statusCalls++
		if statusCalls == 2 {
			return statusErr
		}
		return recorder.apply(ctx, mutations)
	}
	input.MutateInstance = unexpectedPerInstanceMutation

	_, err := ops.Create(context.Background(), workload.Deps{Client: base}, input, buildPlanSinglePodEngine(2), fixtureRevision(t, isvc))
	if !errors.Is(err, statusErr) {
		t.Fatalf("Create error: got %v, want Ready status failure", err)
	}
	for idx := int32(0); idx < 2; idx++ {
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, "default", 0),
		}
		if getErr := base.Get(context.Background(), key, pod); getErr != nil {
			t.Fatalf("get pod %d: %v", idx, getErr)
		}
		if !podreadiness.IsServing(pod) {
			t.Errorf("pod %d must retain the serving transition reached before its status result", idx)
		}
	}
	if status := recorder.statuses[0]; status.Phase != workload.InstancePhaseReady {
		t.Fatalf("no-op prefix status: got %+v, want Ready", status)
	}
	if status := recorder.statuses[1]; status.Phase != workload.InstancePhaseCreating {
		t.Fatalf("failed status action: got %+v, want Creating", status)
	}
}

func TestCreate_BatchedPodCreateFailureStopsAndRollsBackUnattemptedInstances(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-create-failure", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(3)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	createErr := errors.New("pod create unavailable")
	attempted := make([]int32, 0, 3)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		idx := int32(idx64)
		attempted = append(attempted, idx)
		if idx == 1 {
			return createErr
		}
		return nil
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, createErr) {
		t.Fatalf("Create error: got %v, want Pod-create failure", err)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}, {2}}) {
		t.Fatalf("Creating and rollback batches: got %v, want [[0 1 2] [2]]", recorder.batches)
	}
	if !reflect.DeepEqual(attempted, []int32{0, 1}) {
		t.Fatalf("Pod-create attempts: got %v, want [0 1]", attempted)
	}
	for idx := int32(0); idx < 2; idx++ {
		status := recorder.statuses[idx]
		if status.Phase != workload.InstancePhaseCreating || status.Operation == nil {
			t.Errorf("instance %d after create attempts: got %+v, want durable Creating intent", idx, status)
		}
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, "default", 0),
		}
		getErr := base.Get(context.Background(), key, pod)
		if idx == 1 {
			if getErr == nil {
				t.Errorf("failed instance %d unexpectedly has a Pod", idx)
			}
			continue
		}
		if getErr != nil {
			t.Errorf("healthy instance %d Pod was not created: %v", idx, getErr)
		}
	}
	if _, ok := recorder.statuses[2]; ok {
		t.Fatal("unattempted instance 2 retained a speculative Creating status")
	}
	unattemptedPod := &corev1.Pod{}
	unattemptedKey := client.ObjectKey{
		Namespace: isvc.Namespace,
		Name:      query.PodName(isvc.Name, workload.ComponentEngine, 2, "default", 0),
	}
	if getErr := base.Get(context.Background(), unattemptedKey, unattemptedPod); getErr == nil {
		t.Fatal("unattempted instance 2 unexpectedly has a Pod")
	}
}

func TestCreate_BatchedPodCreateFailureRestoresPriorUnattemptedStatus(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-restore-status", "prod", 2)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{
			Index:           0,
			Incarnation:     3,
			Phase:           v1beta1.OMENativeInstanceFailed,
			RunningRevision: "revision-a",
			ActiveOrdinal:   1,
		},
		v1beta1.OMENativeInstanceStatus{
			Index:           1,
			Incarnation:     7,
			Phase:           v1beta1.OMENativeInstanceFailed,
			RunningRevision: "revision-b",
			ActiveOrdinal:   1,
			PodCount:        4,
			ReadyPodCount:   2,
			NodesOccupied:   []string{"worker-a", "worker-b"},
		},
	)
	base := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	prior := recorder.statuses[1]
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	createErr := errors.New("pod create unavailable")
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(*corev1.Pod) error {
		return createErr
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(2), fixtureRevision(t, isvc))
	if !errors.Is(err, createErr) {
		t.Fatalf("Create error: got %v, want Pod-create failure", err)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1}, {1}}) {
		t.Fatalf("Creating and restore batches: got %v, want [[0 1] [1]]", recorder.batches)
	}
	if got := recorder.statuses[1]; !reflect.DeepEqual(got, prior) {
		t.Fatalf("unattempted instance status was not restored:\n got: %+v\nwant: %+v", got, prior)
	}
	if got := recorder.statuses[0]; got.Phase != workload.InstancePhaseCreating || got.Operation == nil {
		t.Fatalf("attempted instance status: got %+v, want Creating intent", got)
	}
}

func TestCreate_BatchedRollbackPreservesConcurrentStatusChange(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-concurrent-status", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	createErr := errors.New("pod create unavailable")
	concurrent := workload.InstanceStatus{
		Index:           2,
		Incarnation:     9,
		Phase:           workload.InstancePhaseUpdating,
		RunningRevision: "revision-concurrent",
	}
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		if idx == 1 {
			recorder.statuses[2] = concurrent
			return createErr
		}
		return nil
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, createErr) {
		t.Fatalf("Create error: got %v, want Pod-create failure", err)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}, {2}}) {
		t.Fatalf("Creating and conditional rollback batches: got %v, want [[0 1 2] [2]]", recorder.batches)
	}
	if got := recorder.statuses[2]; !reflect.DeepEqual(got, concurrent) {
		t.Fatalf("conditional rollback clobbered concurrent status:\n got: %+v\nwant: %+v", got, concurrent)
	}
}

func TestCreate_BatchedCancellationStopsFurtherPodCreates(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-cancel", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(3)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return recorder.apply(ctx, mutations)
	}
	input.MutateInstance = unexpectedPerInstanceMutation

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempted := make([]int32, 0, 2)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		idx := int32(idx64)
		attempted = append(attempted, idx)
		if idx == 1 {
			cancel()
			return context.Canceled
		}
		return nil
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(ctx, workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Create error: got %v, want context cancellation", err)
	}
	if !reflect.DeepEqual(attempted, []int32{0, 1}) {
		t.Fatalf("Pod-create attempts after cancellation: got %v, want [0 1]", attempted)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}}) {
		t.Fatalf("durable Creating batches after cancellation: got %v, want [[0 1 2]]", recorder.batches)
	}
	if status := recorder.statuses[2]; status.Phase != workload.InstancePhaseCreating || status.Operation == nil {
		t.Fatalf("unattempted status after canceled recovery write: got %+v, want resumable Creating intent", status)
	}
	pods := &corev1.PodList{}
	if listErr := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list Pods: %v", listErr)
	}
	wantPodName := query.PodName(isvc.Name, workload.ComponentEngine, 0, "default", 0)
	if len(pods.Items) != 1 || pods.Items[0].Name != wantPodName {
		t.Fatalf("Pods after cancellation: got %+v, want only %s", pods.Items, wantPodName)
	}
}

func TestCreate_BatchedGlobalAPIFailureStopsFurtherPodCreates(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-api-overload", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(3)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	overloadErr := apierrors.NewTooManyRequests("apiserver overloaded", 1)
	attempted := make([]int32, 0, 2)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		idx := int32(idx64)
		attempted = append(attempted, idx)
		if idx == 1 {
			return overloadErr
		}
		return nil
	}}

	enableVersionedBatchWrites(&input)
	result, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create error: got %v, want nil — a throttled apiserver is paced, not failed", err)
	}
	// The server's suggested delay is a floor. A 1s suggestion is already
	// satisfied by the ordinary create interval, so the pass keeps it.
	if result.RequeueAfter != testRequeueIntervals.Operation || result.RequeueAfter < time.Second {
		t.Fatalf("RequeueAfter: got %v, want %v (>= the server's suggested 1s)", result.RequeueAfter, testRequeueIntervals.Operation)
	}
	if !reflect.DeepEqual(attempted, []int32{0, 1}) {
		t.Fatalf("Pod-create attempts after API overload: got %v, want [0 1]", attempted)
	}
	pods := &corev1.PodList{}
	if listErr := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list Pods: %v", listErr)
	}
	if len(pods.Items) != 1 || pods.Items[0].Labels[query.LabelInstanceIdx] != "0" {
		t.Fatalf("Pods after API overload: got %+v, want only instance 0", pods.Items)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}, {2}}) {
		t.Fatalf("Creating and API-failure rollback batches: got %v, want [[0 1 2] [2]]", recorder.batches)
	}
}

func TestCreate_BatchedTransportFailureStopsFurtherPodCreates(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-transport-failure", "prod", 3)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(3)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	transportErr := &net.DNSError{Err: "connection reset", Name: "kube-apiserver", IsTemporary: true}
	attempted := make([]int32, 0, 2)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		idx := int32(idx64)
		attempted = append(attempted, idx)
		if idx == 1 {
			return transportErr
		}
		return nil
	}}

	enableVersionedBatchWrites(&input)
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, transportErr) {
		t.Fatalf("Create error: got %v, want transport failure", err)
	}
	if !reflect.DeepEqual(attempted, []int32{0, 1}) {
		t.Fatalf("Pod-create attempts after transport failure: got %v, want [0 1]", attempted)
	}
	pods := &corev1.PodList{}
	if listErr := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); listErr != nil {
		t.Fatalf("list Pods: %v", listErr)
	}
	if len(pods.Items) != 1 || pods.Items[0].Labels[query.LabelInstanceIdx] != "0" {
		t.Fatalf("Pods after transport failure: got %+v, want only instance 0", pods.Items)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}, {2}}) {
		t.Fatalf("Creating and transport-failure rollback batches: got %v, want [[0 1 2] [2]]", recorder.batches)
	}
}

func TestCreate_BatchedResumedCreatingConsumesMissingPodBudget(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-resume", "prod", 3)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationCreate,
		},
	})
	base := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(1)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	created := make([]int32, 0, 2)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		created = append(created, int32(idx64))
		return nil
	}}
	result, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("a pass with deferred missing Instances must requeue")
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0}) {
		t.Fatalf("resumed Creating revalidation batch: got %v, want [[0]]", recorder.batches)
	}
	if !reflect.DeepEqual(created, []int32{0}) {
		t.Fatalf("created Instance indices: got %v, want only resumed index 0", created)
	}
}

func TestCreate_BatchedPartiallyMaterializedGangChargesOnlyMissingPods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-partial-gang", "prod", 2)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationCreate,
		},
	})
	base := newFakeClient(t,
		isvc,
		ir,
		gangPod(isvc, 0, "leader", 0, 1, false, false),
		gangPod(isvc, 0, "worker", 0, 1, false, false),
		gangPod(isvc, 0, "worker", 1, 1, false, false),
	)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(6)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	plan := buildPlanSinglePodEngine(2)
	plan.Instances[0].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}

	createdByInstance := map[int32]int{}
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		createdByInstance[int32(idx64)]++
		return nil
	}}
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0}, {1}}) {
		t.Fatalf("Creating batches: got %v, want resumed no-op gang [0] then fresh singleton [1]", recorder.batches)
	}
	wantCreates := map[int32]int{0: 5, 1: 1}
	if !reflect.DeepEqual(createdByInstance, wantCreates) {
		t.Fatalf("created missing pods: got %v, want %v", createdByInstance, wantCreates)
	}

	pods := &corev1.PodList{}
	if err := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	finalByInstance := map[string]int{}
	for i := range pods.Items {
		finalByInstance[pods.Items[i].Labels[query.LabelInstanceIdx]]++
	}
	wantFinal := map[string]int{"0": 8, "1": 1}
	if !reflect.DeepEqual(finalByInstance, wantFinal) {
		t.Fatalf("final pod topology: got %v, want %v", finalByInstance, wantFinal)
	}
}

func TestCreate_BatchedPodBudgetKeepsGangAtomicAndClosesStablePrefix(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-gang", "prod", 4)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(10)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	plan := buildPlanSinglePodEngine(4)
	plan.Instances[1].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}
	plan.Instances[2].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}

	createdByInstance := map[int32]int{}
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return fmt.Errorf("parse instance index on pod %s: %w", pod.Name, err)
		}
		idx := int32(idx64)
		status, ok := recorder.statuses[idx]
		if !ok || status.Phase != workload.InstancePhaseCreating {
			return fmt.Errorf("pod %s created before gang intent was committed", pod.Name)
		}
		createdByInstance[idx]++
		return nil
	}}

	enableVersionedBatchWrites(&input)
	result, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("the deferred second gang must cause a requeue")
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1}) {
		t.Fatalf("Creating batch: got %v, want singleton 0 plus gang 1", recorder.batches)
	}
	if createdByInstance[0] != 1 || createdByInstance[1] != 8 {
		t.Fatalf("created pod weights: got %v, want instance 0=1 and instance 1=8", createdByInstance)
	}
	if createdByInstance[2] != 0 {
		t.Fatalf("second gang was split or admitted past the pod budget: got %d pod(s)", createdByInstance[2])
	}
	if createdByInstance[3] != 0 {
		t.Fatalf("later singleton bypassed the deferred gang: got %d pod(s)", createdByInstance[3])
	}
}

func TestCreate_BatchedPodBudgetAllowsOneOversizedGang(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-oversized-gang", "prod", 2)
	base := newFakeClient(t, isvc)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(5)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	plan := buildPlanSinglePodEngine(2)
	plan.Instances[0].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 7},
	}

	createdByInstance := map[int32]int{}
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		createdByInstance[int32(idx64)]++
		return nil
	}}

	result, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("the deferred singleton must cause a requeue")
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0}) {
		t.Fatalf("Creating batch: got %v, want only oversized gang 0", recorder.batches)
	}
	if createdByInstance[0] != 8 || createdByInstance[1] != 0 {
		t.Fatalf("oversized gang admission: got %v, want instance 0=8 and instance 1=0", createdByInstance)
	}
}

func TestCreate_BatchedWavesAdvancePastOversizedGangAndConverge(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-converge", "prod", 3)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(2)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	plan := buildPlanSinglePodEngine(3)
	plan.Instances[1].Runners = []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 2},
	}
	syncObserved := func() {
		input.ObservedState.InstanceStatuses = input.ObservedState.InstanceStatuses[:0]
		for _, instance := range plan.Instances {
			if status, ok := recorder.statuses[instance.Index]; ok {
				input.ObservedState.InstanceStatuses = append(input.ObservedState.InstanceStatuses, status)
			}
		}
	}
	observedPods := map[string]struct{}{}
	for pass, wantPods := range []int{1, 4, 5} {
		syncObserved()
		result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
		if err != nil {
			t.Fatalf("Create pass %d: %v", pass+1, err)
		}
		if result.RequeueAfter == 0 {
			t.Fatalf("Create pass %d did not requeue while Pods were becoming ready", pass+1)
		}

		pods := &corev1.PodList{}
		if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
			t.Fatalf("list Pods after pass %d: %v", pass+1, err)
		}
		if len(pods.Items) != wantPods {
			t.Fatalf("Pods after pass %d: got %d, want %d", pass+1, len(pods.Items), wantPods)
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if _, seen := observedPods[pod.Name]; seen {
				continue
			}
			idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
			if err != nil {
				t.Fatalf("parse Instance index on %s: %v", pod.Name, err)
			}
			workload.DefaultExpectations.ObservedCreate(isvc.Namespace, isvc.Name, workload.ComponentEngine, int32(idx64))
			observedPods[pod.Name] = struct{}{}
		}
	}

	wantCreatingBatches := [][]int32{{0}, {1}, {2}}
	if !reflect.DeepEqual(recorder.batches, wantCreatingBatches) {
		t.Fatalf("Creating waves: got %v, want %v", recorder.batches, wantCreatingBatches)
	}
	// Two more passes to promote: the first writes the serving gate on every
	// pod, the second observes kubelet folding it into PodReady.
	var result ctrl.Result
	for pass := 0; pass < 2; pass++ {
		pods := &corev1.PodList{}
		if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
			t.Fatalf("list Pods before Ready pass %d: %v", pass+1, err)
		}
		for i := range pods.Items {
			makeNewPodReady(t, c, isvc.Namespace, pods.Items[i].Name, 1)
		}
		syncObserved()
		var err error
		result, err = ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
		if err != nil {
			t.Fatalf("Ready pass %d: %v", pass+1, err)
		}
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("converged Ready pass requeued: %+v", result)
	}
	wantAllBatches := [][]int32{{0}, {1}, {2}, {0, 1, 2}}
	if !reflect.DeepEqual(recorder.batches, wantAllBatches) {
		t.Fatalf("all mutation batches: got %v, want %v", recorder.batches, wantAllBatches)
	}
	for idx := int32(0); idx < 3; idx++ {
		status := recorder.statuses[idx]
		if status.Phase != workload.InstancePhaseReady || status.Operation != nil {
			t.Errorf("instance %d after convergence: got %+v", idx, status)
		}
	}
}

// TestCreate_BatchedGateDeniedInstanceConsumesNoBudget: the pod budget is
// spent by the Instances the pass actually selects, so a gate-denied one
// leaves the whole budget to its neighbour. The block is a not-yet-due
// Backoff because that state gates a fresh start only: index 0 is denied and
// index 1, already materializing, keeps its authorization.
func TestCreate_BatchedGateDeniedInstanceConsumesNoBudget(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-gate", "prod", 2)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{
			Index:       0,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceFailed,
		},
		v1beta1.OMENativeInstanceStatus{
			Index:       1,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationCreate,
			},
		},
	)
	base := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-gate-engine-deadbeef", Namespace: isvc.Namespace},
	}
	notDue := metav1.NewTime(time.Now().Add(time.Hour))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name,
		State:          workload.RetryBlockBackoff,
		NextRetryAt:    &notDue,
	}}
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	podBatchSize := int32(1)
	input.ScaleUpPodBatchSize = &podBatchSize
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation

	created := make([]int32, 0, 1)
	observedClient := &podCreateObserver{Client: base, beforeCreate: func(pod *corev1.Pod) error {
		idx64, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		created = append(created, int32(idx64))
		return nil
	}}
	_, err := ops.Create(context.Background(), workload.Deps{Client: observedClient}, input, buildPlanSinglePodEngine(2), target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{1}) {
		t.Fatalf("Creating batch after gate denial: got %v, want [[1]]", recorder.batches)
	}
	if !reflect.DeepEqual(created, []int32{1}) {
		t.Fatalf("created Instance indices: got %v, want eligible index 1", created)
	}
}

func TestCreate_BatchesSupersededAttemptRetirement(t *testing.T) {
	resetExpectations(t)
	const replicas = int32(3)
	isvc := minimalISVC("batch-retire", "prod", int(replicas))
	statuses := make([]v1beta1.OMENativeInstanceStatus, 0, replicas)
	objects := []client.Object{isvc}
	const priorRevision = "batch-retire-engine-bad0bad0"
	for idx := int32(0); idx < replicas; idx++ {
		statuses = append(statuses, v1beta1.OMENativeInstanceStatus{
			Index:       idx,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				ID:             fmt.Sprintf("create-%d", idx),
				Type:           v1beta1.InstanceOperationCreate,
				TargetRevision: priorRevision,
			},
		})
		leader := gangPod(isvc, idx, "leader", 0, 1, false, false)
		leader.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(priorRevision)
		objects = append(objects, leader)
	}
	objects = append(objects, instanceIR(isvc, workload.ComponentEngine, statuses...))
	base := newFakeClient(t, objects...)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-retire-engine-good0bad", Namespace: isvc.Namespace},
	}
	plan := workload.ComponentPlan{
		Component: workload.ComponentEngine,
		Replicas:  replicas,
	}
	for idx := int32(0); idx < replicas; idx++ {
		plan.Instances = append(plan.Instances, workload.InstancePlan{
			Index:       idx,
			Incarnation: 1,
			Runners:     []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
		})
	}

	result, err := ops.Create(context.Background(), workload.Deps{Client: base}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("retirement batch must requeue immediately: %+v", result)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1, 2}) {
		t.Fatalf("retirement batches: got %v, want one batch [0 1 2]", recorder.batches)
	}
	for idx := int32(0); idx < replicas; idx++ {
		status := recorder.statuses[idx]
		op := status.Operation
		if status.Phase != workload.InstancePhaseCreating || op == nil {
			t.Errorf("instance %d after retirement: got %+v, want Creating under a fresh attempt", idx, status)
			continue
		}
		if op.ID == fmt.Sprintf("create-%d", idx) || op.TargetRevision != target.Name {
			t.Errorf("instance %d replacement attempt: got {id:%s target:%s}, want a new id pinned to %s",
				idx, op.ID, op.TargetRevision, target.Name)
		}
	}
	pods := &corev1.PodList{}
	if err := base.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != int(replicas) {
		t.Fatalf("retirement must not create missing workers: got %d pods want %d leaders", len(pods.Items), replicas)
	}
}

func TestCreate_BatchedReadyPromotionsUseOneMutationBatch(t *testing.T) {
	resetExpectations(t)
	isvc, c, input := newReadyBatchFixture(t, "batch-ready", 3)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		if err := requireMutationPodsServing(ctx, c, isvc, mutations); err != nil {
			return err
		}
		return recorder.apply(ctx, mutations)
	}

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("fully ready batch requeued: %+v", result)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1, 2}) {
		t.Fatalf("Ready batches: got %v, want one batch [0 1 2]", recorder.batches)
	}
	for idx := int32(0); idx < 3; idx++ {
		status := recorder.statuses[idx]
		if status.Phase != workload.InstancePhaseReady || status.Operation != nil {
			t.Errorf("instance %d after Ready batch: got %+v", idx, status)
		}
	}
}

func TestCreate_BatchedReadyOnRevisionPromotesAndPrunesOnce(t *testing.T) {
	resetExpectations(t)
	isvc, c, input := newReadyBatchFixture(t, "batch-ready-revision", 3)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "batch-ready-revision-engine-" + testRevisionHash,
			Namespace: isvc.Namespace,
		},
	}
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	for idx := int32(0); idx < 3; idx++ {
		status := recorder.statuses[idx]
		status.TargetRevision = target.Name
		recorder.statuses[idx] = status
	}
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		if err := requireMutationPodsServing(ctx, c, isvc, mutations); err != nil {
			return err
		}
		return recorder.apply(ctx, mutations)
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name,
		State:          workload.RetryBlockRetryInProgress,
	}}
	pruneCalls := 0
	var pruneDisposition workload.RetryBlockDisposition
	input.MutateRetryBlock = func(_ context.Context, revision string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		if revision != target.Name {
			return fmt.Errorf("prune revision: got %q, want %q", revision, target.Name)
		}
		pruneCalls++
		block := workload.RetryBlock{TargetRevision: revision, State: workload.RetryBlockRetryInProgress}
		pruneDisposition = mutate(&block)
		return nil
	}

	result, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), target)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("fully ready revision batch requeued: %+v", result)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1, 2}) {
		t.Fatalf("Ready-on-revision batches: got %v, want [[0 1 2]]", recorder.batches)
	}
	if pruneCalls != 1 || pruneDisposition != workload.RetryBlockRemove {
		t.Fatalf("RetryBlock prune: calls=%d disposition=%v, want one Remove", pruneCalls, pruneDisposition)
	}
	for idx := int32(0); idx < 3; idx++ {
		status := recorder.statuses[idx]
		if status.Phase != workload.InstancePhaseReady || status.Operation != nil || status.RunningRevision != target.Name || status.TargetRevision != "" {
			t.Errorf("instance %d after revision promotion: got %+v", idx, status)
		}
	}
}

func TestCreate_BatchedServingMarkFailureStopsAtFailedInstance(t *testing.T) {
	resetExpectations(t)
	// Only instance 0 is past the promote bar; instances 1 and 2 still owe
	// their serving-gate write, and instance 1's is the one that fails.
	isvc, base, input := newBatchFixture(t, "batch-serving-failure", 3, 1)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = recorder.apply
	markErr := errors.New("serving status unavailable")
	failedPodName := query.PodName(isvc.Name, workload.ComponentEngine, 1, "default", 0)
	c := &failingPodStatusClient{Client: base, podName: failedPodName, err: markErr}

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, markErr) {
		t.Fatalf("Create error: got %v, want serving-mark failure", err)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0}) {
		t.Fatalf("Ready prefix after serving-mark failure: got %v, want [[0]]", recorder.batches)
	}
	for idx, wantServing := range map[int32]bool{0: true, 1: false, 2: false} {
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, "default", 0),
		}
		if getErr := base.Get(context.Background(), key, pod); getErr != nil {
			t.Fatalf("get pod %d: %v", idx, getErr)
		}
		if got := podreadiness.IsServing(pod); got != wantServing {
			t.Errorf("pod %d serving after failed mark: got %t, want %t", idx, got, wantServing)
		}
		status := recorder.statuses[idx]
		wantPhase := workload.InstancePhaseReady
		if idx >= 1 {
			wantPhase = workload.InstancePhaseCreating
		}
		if status.Phase != wantPhase {
			t.Errorf("instance %d phase after failed mark: got %s, want %s", idx, status.Phase, wantPhase)
		}
	}
}

// TestCreate_BatchedReadyPersistenceFailureRestoresFailFastServingPrefix: a
// failed Ready batch leaves every Instance where it was. Each of these pods
// was already in rotation before the pass — the promote bar requires the
// serving gate to be satisfied already — so the restored prefix is the empty
// one: the batch has no gate write of its own to take back.
func TestCreate_BatchedReadyPersistenceFailureRestoresFailFastServingPrefix(t *testing.T) {
	resetExpectations(t)
	isvc, c, input := newReadyBatchFixture(t, "batch-ready-failure", 3)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	readyErr := errors.New("Ready status unavailable")
	recorder.fail = readyErr
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		if err := requireMutationPodsServing(ctx, c, isvc, mutations); err != nil {
			return err
		}
		return recorder.apply(ctx, mutations)
	}

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), fixtureRevision(t, isvc))
	if !errors.Is(err, readyErr) {
		t.Fatalf("Create error: got %v, want Ready persistence failure", err)
	}
	if len(recorder.batches) != 1 || !reflect.DeepEqual(recorder.batches[0], []int32{0, 1, 2}) {
		t.Fatalf("attempted Ready batch: got %v, want [[0 1 2]]", recorder.batches)
	}
	for idx := int32(0); idx < 3; idx++ {
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, "default", 0),
		}
		if getErr := c.Get(context.Background(), key, pod); getErr != nil {
			t.Fatalf("get pod %d: %v", idx, getErr)
		}
		if !podreadiness.IsServing(pod) {
			t.Errorf("pod %d left rotation after the Ready batch failed", idx)
		}
		if status := recorder.statuses[idx]; status.Phase != workload.InstancePhaseCreating {
			t.Errorf("instance %d after failed Ready batch: got %+v, want Creating", idx, status)
		}
	}
}

func TestCreate_BatchedRetryBlockPruneFailureRestoresFailFastPrefix(t *testing.T) {
	resetExpectations(t)
	isvc, c, input := newReadyBatchFixture(t, "batch-prune-failure", 3)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-prune-failure-engine-" + testRevisionHash, Namespace: isvc.Namespace},
	}
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = recorder.apply
	pruneErr := errors.New("RetryBlock prune unavailable")
	pruneCalls := 0
	input.MutateRetryBlock = func(_ context.Context, _ string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		pruneCalls++
		block := workload.RetryBlock{TargetRevision: target.Name, State: workload.RetryBlockRetryInProgress}
		if got := mutate(&block); got != workload.RetryBlockRemove {
			return fmt.Errorf("prune disposition: got %v, want Remove", got)
		}
		return pruneErr
	}
	events := record.NewFakeRecorder(10)

	_, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: events}, input, buildPlanSinglePodEngine(3), target)
	if !errors.Is(err, pruneErr) {
		t.Fatalf("Create error: got %v, want prune failure", err)
	}
	if pruneCalls != 1 {
		t.Fatalf("RetryBlock prune calls: got %d, want 1", pruneCalls)
	}
	if !reflect.DeepEqual(recorder.batches, [][]int32{{0, 1, 2}, {1, 2}}) {
		t.Fatalf("Ready and rollback batches: got %v, want [[0 1 2] [1 2]]", recorder.batches)
	}
	for idx := int32(0); idx < 3; idx++ {
		wantPhase := workload.InstancePhaseCreating
		if idx == 0 {
			wantPhase = workload.InstancePhaseReady
		}
		if status := recorder.statuses[idx]; status.Phase != wantPhase {
			t.Errorf("instance %d after prune failure: got %+v, want phase %s", idx, status, wantPhase)
		}
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, "default", 0),
		}
		if getErr := c.Get(context.Background(), key, pod); getErr != nil {
			t.Fatalf("get pod %d: %v", idx, getErr)
		}
		// Every pod was already in rotation before the pass: the promote bar
		// reads PodReady, which the serving gate is a precondition of.
		if !podreadiness.IsServing(pod) {
			t.Errorf("pod %d left rotation after the prune failed", idx)
		}
	}
	select {
	case event := <-events.Events:
		t.Fatalf("unexpected Ready event after failed first prune: %q", event)
	default:
	}
}

func unexpectedPerInstanceMutation(_ context.Context, idx int32, _ func(*workload.InstanceStatus) bool) error {
	return fmt.Errorf("unexpected per-Instance status mutation for index %d", idx)
}

// gatePodAtOrdinal builds one pod of a multi-pod Instance that is
// ContainersReady but still held out of rotation — the state whose only
// remaining pass action is the serving-gate write.
func gatePodAtOrdinal(isvc *v1beta1.InferenceService, instanceIdx, ordinal int32) *corev1.Pod {
	pod := podForInstance(isvc, instanceIdx, true /* ready */, false /* serving */)
	pod.Name = query.PodName(isvc.Name, workload.ComponentEngine, instanceIdx, "default", ordinal)
	pod.Labels = testPodLabels(isvc.Name, workload.ComponentEngine, instanceIdx, "default", 1, ordinal)
	pod.Labels[query.LabelRevisionHash] = testRevisionHash
	return pod
}

// TestCreate_BatchedServingRollbackUndoesGateWritesWhenReadyBatchFails: an
// Instance below the promote bar contributes a serving-gate write and no
// status mutation. When a later pod of that Instance cannot be written and
// the Ready batch for the promoted Instance also fails, the gate writes the
// pass already made are taken back, so no pod is left in rotation for an
// Instance the pass could not record.
//
// Cells: instance/Create/CreatePods/api.conflict/before, instance/Create/CreatePods/pod.containersReady[source]/before
func TestCreate_BatchedServingRollbackUndoesGateWritesWhenReadyBatchFails(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("batch-serving-rollback", "prod", 2)
	// Instance 0 is already Ready and past the bar, so its promote is a
	// no-change mutation that batches with instance 1's gate-only action.
	ready := promotablePodForInstance(isvc, 0)
	gateFirst := gatePodAtOrdinal(isvc, 1, 0)
	gateSecond := gatePodAtOrdinal(isvc, 1, 1)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
		v1beta1.OMENativeInstanceStatus{
			Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, StartedAt: metav1.Now()},
		},
	)
	base := newFakeClient(t, isvc, ir, ready, gateFirst, gateSecond)
	input := buildTestInput(isvc, base, workload.ComponentEngine)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	readyErr := errors.New("Ready status unavailable")
	recorder.fail = readyErr
	input.ApplyInstanceMutations = recorder.apply
	input.MutateInstance = unexpectedPerInstanceMutation
	markErr := errors.New("serving status unavailable")
	c := &failingPodStatusClient{Client: base, podName: gateSecond.Name, err: markErr}

	plan := buildPlanSinglePodEngine(2)
	plan.Instances[1].Runners = []workload.RunnerPlan{{Name: "default", Size: 2}}

	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, fixtureRevision(t, isvc))
	if !errors.Is(err, readyErr) {
		t.Fatalf("Create error: got %v, want the Ready batch failure", err)
	}
	live := &corev1.Pod{}
	if getErr := base.Get(context.Background(), client.ObjectKeyFromObject(gateFirst), live); getErr != nil {
		t.Fatalf("get gate-written pod: %v", getErr)
	}
	if podreadiness.IsServing(live) {
		t.Error("pod left in rotation for an Instance the pass could not record")
	}
	if getErr := base.Get(context.Background(), client.ObjectKeyFromObject(ready), live); getErr != nil {
		t.Fatalf("get promoted-Instance pod: %v", getErr)
	}
	if !podreadiness.IsServing(live) {
		t.Error("a pod that was already in rotation before the pass must stay in it")
	}
}

// Create-path apiserver-rejection tests. An apiserver answer is evidence:
// a 422 names a broken pod template, a namespace-terminating refusal names
// a dead environment, a quota refusal names missing capacity, a 429 names
// an overloaded server. Each one gets its own outcome instead of an opaque
// error retried on blind backoff until the operation deadline lies about
// what happened.

// rejectionTargetCR is the revision the fixture's creates converge toward.
// Its name follows the "<owner>-<component>-<hash>" shape the revision
// helpers parse.
func rejectionTargetCR() *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-testrev1", Namespace: "prod"},
	}
}

// rejectionFixture builds a Create pass over `replicas` single-pod
// Instances whose Pod creates are answered by rejectPod: a nil return
// lets the create through, a non-nil return is the apiserver's rejection
// of that pod name.
func rejectionFixture(t *testing.T, replicas int32, rejectPod func(podName string) error) (
	client.Client,
	*v1beta1.InferenceService,
	workload.ReconcileInput,
	workload.ComponentPlan,
	*appsv1.ControllerRevision,
	*record.FakeRecorder,
	*[]retryBlockWrite,
) {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", int(replicas))
	target := rejectionTargetCR()

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, target).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pod, ok := obj.(*corev1.Pod); ok && rejectPod != nil {
					if err := rejectPod(pod.Name); err != nil {
						return err
					}
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).
		Build()

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = target.Name
	// The dispatcher allocates one pacing sink per pass; these tests call
	// the op directly, so they supply it themselves.
	input.Pacing = &workload.APIPacing{}
	writes := &[]retryBlockWrite{}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		d := mutate(&b)
		if d != workload.RetryBlockUnchanged {
			*writes = append(*writes, retryBlockWrite{rev: rev, block: b})
		}
		return nil
	}
	return c, isvc, input, buildPlanSinglePodEngine(replicas), target, record.NewFakeRecorder(16), writes
}

// retryBlockWrite is one committed RetryBlock mutation.
type retryBlockWrite struct {
	rev   string
	block workload.RetryBlock
}

// rejectionEvents drains the recorder.
func rejectionEvents(recorder *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-recorder.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func countRejectionEvents(events []string, reason workload.EventReason) int {
	n := 0
	for _, ev := range events {
		if strings.Contains(ev, string(reason)) {
			n++
		}
	}
	return n
}

func rejectionPodNames(t *testing.T, c client.Client) []string {
	t.Helper()
	list := &corev1.PodList{}
	if err := c.List(context.Background(), list, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	names := make([]string, 0, len(list.Items))
	for _, p := range list.Items {
		names = append(names, p.Name)
	}
	return names
}

func invalidPodError(name string) error {
	return apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, name, field.ErrorList{
		field.Invalid(field.NewPath("spec", "containers").Index(0).Child("resources", "limits"), "-1", "must be greater than or equal to 0"),
	})
}

func namespaceTerminatingPodError(name string) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    403,
		Reason:  metav1.StatusReasonForbidden,
		Message: `pods "` + name + `" is forbidden: unable to create new content in namespace prod because it is being terminated`,
		Details: &metav1.StatusDetails{
			Kind: "pods", Name: name,
			Causes: []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause, Message: "namespace prod is being terminated"}},
		},
	}}
}

func quotaPodError(name string) error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, name, errors.New(
		"exceeded quota: team-quota, requested: requests.nvidia.com/gpu=8, used: requests.nvidia.com/gpu=56, limited: requests.nvidia.com/gpu=64"))
}

// TestCreate_InvalidPodSpec_FailsOnlyTheRejectedInstance: a 422 is the
// apiserver saying the pod template is unacceptable. Retrying the same
// revision reproduces it, so the rejected Instance is failed with a
// RetryBlock against its target revision — while every other Instance in
// the same batch is created as usual.
//
// Cells: instance/Create/CreatePods/api.invalid/before
func TestCreate_InvalidPodSpec_FailsOnlyTheRejectedInstance(t *testing.T) {
	c, isvc, input, plan, target, recorder, writes := rejectionFixture(t, 2, func(podName string) error {
		if podName == "llama-70b-engine-0-default-0" {
			return invalidPodError(podName)
		}
		return nil
	})

	result, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v (a permanent rejection is disposed, not returned)", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Errorf("RequeueAfter: got %v want %v", result.RequeueAfter, testRequeueIntervals.Operation)
	}

	rejected := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if rejected == nil {
		t.Fatalf("instance 0 status: missing")
	}
	if rejected.Phase != v1beta1.OMENativeInstanceFailed || rejected.Operation != nil {
		t.Errorf("instance 0: got phase=%q op=%+v want Failed with the operation cleared", rejected.Phase, rejected.Operation)
	}
	if rejected.LastFailure == nil || rejected.LastFailure.Reason != workload.RejectionReasonInvalidPodSpec {
		t.Fatalf("instance 0 LastFailure: got %+v want reason=%s", rejected.LastFailure, workload.RejectionReasonInvalidPodSpec)
	}
	if !strings.Contains(rejected.LastFailure.Message, "resources.limits") {
		t.Errorf("instance 0 LastFailure.Message: got %q want the apiserver's own detail", rejected.LastFailure.Message)
	}

	if len(*writes) != 1 || (*writes)[0].rev != target.Name {
		t.Fatalf("RetryBlock writes: got %+v want one for %s", *writes, target.Name)
	}

	// The sibling Instance is untouched by its neighbour's bad luck.
	sibling := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if sibling == nil || sibling.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("instance 1: got %+v want Creating", sibling)
	}
	names := rejectionPodNames(t, c)
	if len(names) != 1 || names[0] != "llama-70b-engine-1-default-0" {
		t.Errorf("pods: got %v want only llama-70b-engine-1-default-0", names)
	}

	events := rejectionEvents(recorder)
	if got := countRejectionEvents(events, workload.EventReasonInstanceRejected); got != 1 {
		t.Errorf("rejection events: got %d want 1 (%v)", got, events)
	}
}

// TestCreate_NamespaceTerminating_FailsWithoutBlamingTheRevision: the
// namespace is going away, which no revision can fix. The Instance is
// failed so the operator sees why, but the revision keeps a clean retry
// ladder.
//
// Cells: instance/Create/CreatePods/api.namespaceTerminating/before
func TestCreate_NamespaceTerminating_FailsWithoutBlamingTheRevision(t *testing.T) {
	c, isvc, input, plan, target, recorder, writes := rejectionFixture(t, 1, namespaceTerminatingPodError)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err != nil {
		t.Fatalf("Create: %v (an environment rejection is disposed, not returned)", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Fatalf("instance 0: got %+v want Failed with the operation cleared", s)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != workload.RejectionReasonNamespaceTerminating {
		t.Errorf("LastFailure: got %+v want reason=%s", s.LastFailure, workload.RejectionReasonNamespaceTerminating)
	}
	if len(*writes) != 0 {
		t.Errorf("RetryBlock writes: got %+v want none (the revision is blameless)", *writes)
	}
	if got := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceRejected); got != 1 {
		t.Errorf("rejection events: got %d want 1", got)
	}
	if names := rejectionPodNames(t, c); len(names) != 0 {
		t.Errorf("pods: got %v want none", names)
	}
}

// TestCreate_QuotaExceeded_WaitsWithoutFailing: out of quota is a
// capacity wait, not a failure. The Instance keeps its operation, records
// the quota as its waiting token (which parks the InstanceReadyTimeout
// clock — see ReconcileGatedDeadlines), and the pass retries on the
// ordinary create interval.
//
// The apiserver's quota message is DIFFERENT on every pass — it names
// current usage and the pod that lost the race — so the test varies it
// across passes to pin that neither status nor the event follows it: one
// status write and one event for the whole episode, however long the
// namespace stays full.
func TestCreate_QuotaExceeded_WaitsWithoutFailing(t *testing.T) {
	pass := 0
	c, isvc, input, plan, target, recorder, writes := rejectionFixture(t, 1, func(podName string) error {
		pass++
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, podName, fmt.Errorf(
			"exceeded quota: team-quota, requested: requests.nvidia.com/gpu=8, used: requests.nvidia.com/gpu=%d, limited: requests.nvidia.com/gpu=64", 48+pass))
	})

	result, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v (a quota refusal is a wait, not an error)", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Errorf("RequeueAfter: got %v want %v", result.RequeueAfter, testRequeueIntervals.Operation)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceCreating || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want Creating with its operation intact", s)
	}
	if !workload.OperationCapacityRefused(fromV1beta1Op(s.Operation)) {
		t.Errorf("Operation: got %+v want the quota refusal recorded", s.Operation)
	}
	if s.Operation.Reason != "" {
		t.Errorf("Operation.Reason: got %q want untouched — Reason names why the operation exists", s.Operation.Reason)
	}
	if s.Operation.Waiting != "" {
		t.Errorf("Operation.Waiting: got %q want none — the hold pass is what reports the wait", s.Operation.Waiting)
	}
	if s.LastFailure != nil {
		t.Errorf("LastFailure: got %+v want none (a wait is not a failure)", s.LastFailure)
	}
	if len(*writes) != 0 {
		t.Errorf("RetryBlock writes: got %+v want none", *writes)
	}
	events := rejectionEvents(recorder)
	if got := countRejectionEvents(events, workload.EventReasonInstanceQuotaBlocked); got != 1 {
		t.Fatalf("quota events after the first pass: got %d want 1", got)
	}
	if !anyEventContains(events, "used: requests.nvidia.com/gpu=49") {
		t.Errorf("quota event must carry the apiserver's message; got %v", events)
	}
	rvAfterBlock := irResourceVersion(t, c, isvc)

	// Two more still-blocked passes, each answered with a DIFFERENT quota
	// message: no second event and no further status write.
	for i := 0; i < 2; i++ {
		next := buildTestInput(isvc, c, workload.ComponentEngine)
		next.ObservedState.UpdateRevision = target.Name
		next.Pacing = &workload.APIPacing{}
		next.MutateRetryBlock = input.MutateRetryBlock
		if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, next, plan, target); err != nil {
			t.Fatalf("Create (blocked pass %d): %v", i+2, err)
		}
	}
	if got := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceQuotaBlocked); got != 0 {
		t.Errorf("quota events on repeat blocked passes: got %d want 0 (one per episode)", got)
	}
	if rv := irResourceVersion(t, c, isvc); rv != rvAfterBlock {
		t.Errorf("status resourceVersion moved on repeat blocked passes: %s -> %s (the episode must write once)", rvAfterBlock, rv)
	}
}

// TestCreate_QuotaCleared_OnAlreadyExistingPods: a blocked Instance whose
// targets all come back AlreadyExists creates nothing, yet it is plainly
// no longer blocked — the pods are there. Releasing the token on pass
// COMPLETION rather than on a create count is what stops such an Instance
// keeping a stale block and a parked deadline forever.
func TestCreate_QuotaCleared_OnAlreadyExistingPods(t *testing.T) {
	blocked := true
	c, isvc, input, plan, target, recorder, _ := rejectionFixture(t, 1, func(podName string) error {
		if blocked {
			return quotaPodError(podName)
		}
		return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, podName)
	})

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err != nil {
		t.Fatalf("Create (blocked): %v", err)
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil ||
		!workload.OperationCapacityRefused(fromV1beta1Op(s.Operation)) {
		t.Fatalf("instance 0 after the blocked pass: got %+v want the quota refusal recorded", s)
	}

	blocked = false
	resetExpectations(t)
	next := buildTestInput(isvc, c, workload.ComponentEngine)
	next.ObservedState.UpdateRevision = target.Name
	next.Pacing = &workload.APIPacing{}
	next.MutateRetryBlock = input.MutateRetryBlock
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, next, plan, target); err != nil {
		t.Fatalf("Create (all targets AlreadyExists): %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want a live operation", s)
	}
	if s.Operation.Waiting != "" {
		t.Fatalf("Operation.Waiting: got %q want cleared — no create landed, but nothing is blocking either", s.Operation.Waiting)
	}
	// The cleared token is what lets the parking step re-arm the deadline.
	insts := v1beta1convert.InstanceStatusSliceToWorkload(
		[]v1beta1.OMENativeInstanceStatus{*s})
	if workload.OperationCapacityRefused(insts[0].Operation) {
		t.Errorf("instance 0 still reads as capacity-blocked: %+v", insts[0].Operation)
	}
}

// TestCreate_QuotaCleared_ReleasesTheWaitingToken: once quota frees up
// and the create lands, the waiting token is removed — which is what
// re-arms the parked deadline from that moment.
func TestCreate_QuotaCleared_ReleasesTheWaitingToken(t *testing.T) {
	blocked := true
	c, isvc, input, plan, target, recorder, _ := rejectionFixture(t, 1, func(podName string) error {
		if blocked {
			return quotaPodError(podName)
		}
		return nil
	})

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err != nil {
		t.Fatalf("Create (blocked): %v", err)
	}
	blocked = false
	resetExpectations(t)
	input2 := buildTestInput(isvc, c, workload.ComponentEngine)
	input2.ObservedState.UpdateRevision = target.Name
	input2.Pacing = &workload.APIPacing{}
	input2.MutateRetryBlock = input.MutateRetryBlock
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input2, plan, target); err != nil {
		t.Fatalf("Create (unblocked): %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want a live operation", s)
	}
	if s.Operation.Waiting != "" {
		t.Errorf("Operation.Waiting: got %q want cleared once the create landed", s.Operation.Waiting)
	}
	if names := rejectionPodNames(t, c); len(names) != 1 {
		t.Errorf("pods: got %v want the create to have landed", names)
	}
}

// TestCreate_QuotaExceeded_AnnouncedOnlyWhenItBecomesTheReport: a row
// already reporting another authority's fact keeps that report when a
// quota refusal lands on it. The refusal is recorded — the deadline parks
// on it and the hold pass reads it — but no InstanceQuotaBlocked event
// is announced, because the wait an operator sees on the row has not
// changed.
//
// Cells: instance/Create/CreatePods/api.quotaDenied/before
func TestCreate_QuotaExceeded_AnnouncedOnlyWhenItBecomesTheReport(t *testing.T) {
	c, isvc, input, plan, target, recorder, _ := rejectionFixture(t, 1, quotaPodError)
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err != nil {
		t.Fatalf("Create (first refusal): %v", err)
	}
	if got := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceQuotaBlocked); got != 1 {
		t.Fatalf("quota events on an unheld row: got %d want 1", got)
	}

	// The scheduler takes the row between passes, and the record is
	// retired by a create that landed; the next refusal re-records it.
	ir := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: isvc.Namespace, Name: irName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("read IR: %v", err)
	}
	ir.Status.InstanceStatuses[0].Operation.Waiting = workload.WaitingReasonUnschedulable
	ir.Status.InstanceStatuses[0].Operation.CapacityRefusedAt = nil
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed the scheduler's token: %v", err)
	}
	resetExpectations(t)
	next := buildTestInput(isvc, c, workload.ComponentEngine)
	next.ObservedState.UpdateRevision = target.Name
	next.Pacing = &workload.APIPacing{}
	next.MutateRetryBlock = input.MutateRetryBlock
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, next, plan, target); err != nil {
		t.Fatalf("Create (refused behind the scheduler): %v", err)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || !workload.OperationCapacityRefused(fromV1beta1Op(s.Operation)) {
		t.Fatalf("instance 0: got %+v want the refusal recorded behind the scheduler's token", s)
	}
	if s.Operation.Waiting != workload.WaitingReasonUnschedulable {
		t.Errorf("Operation.Waiting: got %q want the scheduler's token kept", s.Operation.Waiting)
	}
	if got := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceQuotaBlocked); got != 0 {
		t.Errorf("quota events on a row the scheduler reports: got %d want 0", got)
	}
}

// TestCreate_Throttled_HonorsServerDelay: a 429 carrying Retry-After is
// the apiserver pacing us. The pass waits exactly that long and touches
// no status — the attempt is intact.
//
// Cells: instance/Create/CreatePods/api.throttled[TooManyRequests]/before
func TestCreate_Throttled_HonorsServerDelay(t *testing.T) {
	c, isvc, input, plan, target, recorder, writes := rejectionFixture(t, 1, func(podName string) error {
		return apierrors.NewTooManyRequests("apiserver is shedding load", 7)
	})

	result, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v (throttling is paced, not failed)", err)
	}
	if result.RequeueAfter != 7*time.Second {
		t.Errorf("RequeueAfter: got %v want the server's suggested 7s", result.RequeueAfter)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceCreating || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want Creating with its operation intact", s)
	}
	if s.Operation.Reason != "" || s.LastFailure != nil {
		t.Errorf("instance 0: got reason=%q lastFailure=%+v want both unset (throttling writes no status)", s.Operation.Reason, s.LastFailure)
	}
	if len(*writes) != 0 {
		t.Errorf("RetryBlock writes: got %+v want none", *writes)
	}
	if events := rejectionEvents(recorder); countRejectionEvents(events, workload.EventReasonInstanceRejected) != 0 {
		t.Errorf("rejection events: got %v want none", events)
	}
}

// TestCreate_Conflict_StaysAnOpaqueError: an unclassified rejection is not
// interpreted — the error surfaces and controller-runtime's own backoff
// owns the retry.
func TestCreate_Conflict_StaysAnOpaqueError(t *testing.T) {
	c, isvc, input, plan, target, recorder, _ := rejectionFixture(t, 1, func(podName string) error {
		return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, podName, errors.New("object was modified"))
	})

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err == nil {
		t.Fatal("Create: got nil want the conflict surfaced as an error")
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s != nil && s.Phase == v1beta1.OMENativeInstanceFailed {
		t.Errorf("instance 0: got Failed want the attempt left alone for the caller's backoff")
	}
}

// irResourceVersion reads the persisted InferenceReplica's
// resourceVersion — the object every instance-status write lands on, so
// an unchanged value proves a pass wrote no status.
func irResourceVersion(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) string {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: isvc.Namespace, Name: irName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("read IR: %v", err)
	}
	return ir.ResourceVersion
}

func anyEventContains(events []string, want string) bool {
	for _, ev := range events {
		if strings.Contains(ev, want) {
			return true
		}
	}
	return false
}

// supersededFixture is one Instance whose Create attempt is pinned to a
// revision the target has since moved off, with the attempt half built:
// some of its pods exist, carrying the pinned revision's hash.
type supersededFixture struct {
	isvc     *v1beta1.InferenceService
	client   client.Client
	target   *appsv1.ControllerRevision
	plan     workload.ComponentPlan
	recorder *record.FakeRecorder
	priorOp  v1beta1.InstanceOperation
	// blocks seeds ObservedState.RetryBlocks for the pass.
	blocks []workload.RetryBlock
	// pacing seeds DesiredSpec.Pacing for the pass: a partition the roll
	// holds on its revision, as a canary step holds its stable side.
	pacing *workload.WorkloadPacing
	// planGate, when set, is the plan gate the pass asks; a held gate
	// admits no start on the target.
	planGate func() (bool, workload.RolloutHoldGate, string)
}

const supersededPriorRevision = "llama-70b-engine-bad0bad0"

// newSupersededFixture builds the half-built attempt. gang selects a
// two-Runner Instance whose worker is still missing; otherwise the Instance
// is single-pod with its one pod already created and not yet Ready.
func newSupersededFixture(t *testing.T, gang bool) *supersededFixture {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	priorOp := v1beta1.InstanceOperation{
		ID:             "create-0-1",
		Type:           v1beta1.InstanceOperationCreate,
		Step:           "CreatePods",
		TargetRevision: supersededPriorRevision,
		StartedAt:      metav1.NewTime(time.Now().Add(-time.Hour)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-time.Hour)),
		Deadline:       metav1.NewTime(time.Now().Add(-30 * time.Minute)),
	}
	op := priorOp
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		PodCount:    1,
		Operation:   &op,
	})
	var pod *corev1.Pod
	plan := buildPlanSinglePodEngine(1)
	if gang {
		pod = gangPod(isvc, 0, "leader", 0, 1, false, false)
		plan = buildPlanGangEngine(workload.RestartPolicyNone)
		plan.Instances[0].Incarnation = 1
	} else {
		pod = podForInstance(isvc, 0, false, false)
	}
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(supersededPriorRevision)
	c := newFakeClient(t, isvc, ir, pod)
	return &supersededFixture{
		isvc:     isvc,
		client:   c,
		target:   &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-good0bad", Namespace: "prod"}},
		plan:     plan,
		recorder: record.NewFakeRecorder(8),
		priorOp:  priorOp,
	}
}

// run drives one Create pass against freshly observed status, the way the
// dispatcher does.
func (f *supersededFixture) run(t *testing.T) (writes int) {
	t.Helper()
	input := buildTestInput(f.isvc, f.client, workload.ComponentEngine)
	input.ObservedState.RetryBlocks = f.blocks
	input.DesiredSpec.Pacing = f.pacing
	input.PlanGate = f.planGate
	inner := input.MutateInstance
	input.MutateInstance = func(ctx context.Context, idx int32, mutate func(*workload.InstanceStatus) bool) error {
		writes++
		return inner(ctx, idx, mutate)
	}
	if _, err := ops.Create(context.Background(), workload.Deps{Client: f.client, Recorder: f.recorder},
		input, f.plan, f.target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	return writes
}

// requireRetiredIntoFreshAttempt asserts the shape a superseded Create
// attempt is left in: still Creating under a new Create operation pinned to
// the current target, with nothing recorded against the revision it was
// building. retiredID is the identity of the attempt that was replaced.
func requireRetiredIntoFreshAttempt(t *testing.T, s *v1beta1.OMENativeInstanceStatus, retiredID, targetName string) {
	t.Helper()
	if s == nil {
		t.Fatalf("InstanceStatus missing")
	}
	if s.Phase != v1beta1.OMENativeInstanceCreating || s.LastFailure != nil {
		t.Fatalf("retired attempt: got {phase:%s lastFailure:%+v}, want Creating with no failure",
			s.Phase, s.LastFailure)
	}
	op := s.Operation
	if op == nil || op.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("retired attempt must be replaced by a fresh Create operation; got %+v", op)
	}
	if op.ID == retiredID {
		t.Errorf("Operation.ID = %q, want a new attempt identity", op.ID)
	}
	if op.TargetRevision != targetName {
		t.Errorf("Operation.TargetRevision = %q, want %q", op.TargetRevision, targetName)
	}
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_SupersededAttempt_ReplacedByFreshAttempt(t *testing.T) {
	for _, gang := range []bool{false, true} {
		name := "single pod"
		if gang {
			name = "gang"
		}
		t.Run(name, func(t *testing.T) {
			f := newSupersededFixture(t, gang)

			if writes := f.run(t); writes != 1 {
				t.Fatalf("status writes in the retiring pass: got %d, want exactly 1", writes)
			}

			s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
			if s == nil {
				t.Fatalf("InstanceStatus disappeared")
			}
			if s.Phase != v1beta1.OMENativeInstanceCreating {
				t.Errorf("Phase = %q, want Creating: a superseded spec is not a failure of the retired revision", s.Phase)
			}
			if s.LastFailure != nil {
				t.Errorf("LastFailure = %+v, want nil", s.LastFailure)
			}
			op := s.Operation
			if op == nil {
				t.Fatalf("Operation cleared; the attempt must be replaced by a fresh one")
			}
			if op.Type != v1beta1.InstanceOperationCreate || op.Step != "CreatePods" {
				t.Errorf("Operation = {type:%s step:%s}, want {Create CreatePods}", op.Type, op.Step)
			}
			if op.ID == f.priorOp.ID {
				t.Errorf("Operation.ID = %q: the replacement must be a new attempt, not the retired one", op.ID)
			}
			if op.TargetRevision != f.target.Name {
				t.Errorf("Operation.TargetRevision = %q, want %q", op.TargetRevision, f.target.Name)
			}
			if !op.Deadline.After(f.priorOp.Deadline.Time) {
				t.Errorf("Operation.Deadline = %s, want re-armed past the retired attempt's %s",
					op.Deadline, f.priorOp.Deadline)
			}

			events := drainEvents(f.recorder)
			if len(events) != 1 {
				t.Fatalf("events: got %v, want exactly one", events)
			}
			if !strings.HasPrefix(events[0], "Normal ") {
				t.Errorf("event type: got %q, want Normal — a retired revision did not fail", events[0])
			}
			if !strings.Contains(events[0], supersededPriorRevision) || !strings.Contains(events[0], f.target.Name) {
				t.Errorf("event %q must name both the superseded and the new revision", events[0])
			}

			// A second pass observes the replacement it already wrote, so
			// the retirement neither re-fires nor re-announces itself.
			before := *op
			if writes := f.run(t); writes != 0 {
				t.Errorf("status writes in the second pass: got %d, want 0", writes)
			}
			for _, e := range drainEvents(f.recorder) {
				if strings.Contains(e, string(workload.EventReasonCreateAttemptSuperseded)) {
					t.Errorf("second pass re-announced the retirement: %q", e)
				}
			}
			after := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0).Operation
			if after == nil || after.ID != before.ID || after.TargetRevision != before.TargetRevision {
				t.Errorf("second pass replaced the attempt again: %+v", after)
			}
		})
	}
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_FreshAttemptRecreatesRetiredPodsAtItsRevision(t *testing.T) {
	f := newSupersededFixture(t, true /* gang */)
	f.run(t)

	// The pass after the retirement owns the retired attempt's pods: they
	// carry a revision the pinned attempt is not converging to.
	f.run(t)
	pods := &corev1.PodList{}
	if err := f.client.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	targetHash := query.RevisionHashFromControllerRevisionName(f.target.Name)
	for i := range pods.Items {
		if got := pods.Items[i].Labels[query.LabelRevisionHash]; got == targetHash {
			continue
		}
		if pods.Items[i].DeletionTimestamp != nil {
			continue
		}
		t.Errorf("pod %s survived on revision hash %q; the fresh attempt must recreate it at %q",
			pods.Items[i].Name, pods.Items[i].Labels[query.LabelRevisionHash], targetHash)
	}
}

// onlyPod re-reads the fixture's single pod from the fake client.
func (f *supersededFixture) onlyPod(t *testing.T) *corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := f.client.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("fixture pods: got %d, want 1", len(pods.Items))
	}
	return &pods.Items[0]
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_RuntimeReadyAttemptPromotesRatherThanRetiring(t *testing.T) {
	// A fully materialized, runtime-ready attempt is one promote away from
	// serving. Retiring it drops pods that are already routed and throws away
	// a warmed accelerator; the update machinery rolls the Instance to the new
	// target afterwards, with a surge and without a traffic gap.
	for _, tc := range []struct {
		name           string
		minReadyWindow int32
		wantPhase      v1beta1.OMENativeInstancePhase
	}{
		{"inside the availability window", 3600, v1beta1.OMENativeInstanceCreating},
		{"window elapsed", 0, v1beta1.OMENativeInstanceReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSupersededFixture(t, false /* gang */)
			f.plan.MinReadySeconds = tc.minReadyWindow
			pod := f.onlyPod(t)
			pod.Status = promotablePodForInstance(f.isvc, 0).Status
			if err := f.client.Status().Update(context.Background(), pod); err != nil {
				t.Fatalf("make the attempt's pod runtime-ready: %v", err)
			}

			f.run(t)

			s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
			if s.Phase != tc.wantPhase {
				t.Errorf("Phase = %q, want %q", s.Phase, tc.wantPhase)
			}
			if s.Operation != nil && s.Operation.TargetRevision == f.target.Name {
				t.Errorf("the attempt was retired one promote short of serving: %+v", s.Operation)
			}
			for _, e := range drainEvents(f.recorder) {
				if strings.Contains(e, string(workload.EventReasonCreateAttemptSuperseded)) {
					t.Errorf("retirement announced for a runtime-ready attempt: %q", e)
				}
			}
			if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
				t.Errorf("the runtime-ready pod was deleted (%v)", err)
			}
		})
	}
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_RetargetOntoBlockedRevisionDefersRetirement(t *testing.T) {
	// Replacing an attempt starts a fresh one, so the new target's RetryBlock
	// gates it exactly as it gates a first attempt. Retiring first and
	// discovering the block afterwards would tear down the old attempt and
	// then refuse to build anything.
	for _, tc := range []struct {
		name  string
		block workload.RetryBlock
	}{
		{"held", workload.RetryBlock{State: workload.RetryBlockHeld}},
		{"backing off", workload.RetryBlock{State: workload.RetryBlockBackoff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSupersededFixture(t, false /* gang */)
			block := tc.block
			block.TargetRevision = f.target.Name
			if block.State == workload.RetryBlockBackoff {
				next := metav1.NewTime(time.Now().Add(time.Hour))
				block.NextRetryAt = &next
			}
			f.blocks = []workload.RetryBlock{block}

			if writes := f.run(t); writes != 0 {
				t.Errorf("status writes: got %d, want 0 while the new target is denied", writes)
			}
			s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
			if s.Operation == nil || s.Operation.TargetRevision != supersededPriorRevision {
				t.Errorf("the old attempt was retired onto a denied target: %+v", s.Operation)
			}
			if events := drainEvents(f.recorder); len(events) != 0 {
				t.Errorf("events: got %v, want none — nothing happened", events)
			}
			pods := &corev1.PodList{}
			if err := f.client.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			targetHash := query.RevisionHashFromControllerRevisionName(f.target.Name)
			for i := range pods.Items {
				if pods.Items[i].Labels[query.LabelRevisionHash] == targetHash {
					t.Errorf("pod %s was built at the denied revision", pods.Items[i].Name)
				}
			}
		})
	}
}

// backoffBlock is a Backoff retry record whose next try is due in from now.
func backoffBlock(in time.Duration) *workload.RetryBlock {
	next := metav1.NewTime(time.Now().Add(in))
	return &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: &next}
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_PromotedInstanceAttemptUnderAMovedTarget(t *testing.T) {
	// A promoted Instance rebuilding what it lost runs a Create attempt that
	// names the revision it served while the target has moved. With no pod
	// of the Instance up, the attempt is retired onto the pushed revision
	// like a first materialization: nothing of the old revision serves, so
	// building it first would only make the roll wait on a pod it would
	// replace as soon as it served. The pass after deletes the retired
	// attempt's pods and the one after builds the set at the target under
	// the same operation. The attempt is kept as it is beside a member that
	// is up (its revision is the set's), under a pause (which withholds a
	// new operation), on the roll's held side (whose refill joins the
	// revision the hold keeps), and whenever the target carries a retry
	// record (a backoff not yet due, a backoff that is due, or the record
	// Held): a revision whose last attempt failed is not one to move a
	// refill onto, so the refill finishes on the revision it ran and the
	// roll takes the Instance once its schedule admits a start. It is kept
	// as well while the plan gate admits no start on the target (no run
	// records the plan, or the plan does not resolve): a refill moved there
	// would build a pod on a revision the roll may not start, so it finishes
	// on the revision it ran and the roll takes the Instance once a start is
	// admitted.
	for _, tc := range []movedTargetCase{
		{name: "single pod, nothing up", retired: true},
		{name: "gang, nothing up", gang: true, retired: true},
		{name: "gang, the leader is up", gang: true, memberUp: true},
		{name: "single pod, paused", paused: true},
		{name: "single pod, held by the roll", held: true},
		{name: "gang, the target's backoff is not yet due", gang: true, block: backoffBlock(time.Hour)},
		{name: "single pod, the target's backoff is due", block: backoffBlock(-time.Minute)},
		{name: "single pod, the target Held", block: &workload.RetryBlock{State: workload.RetryBlockHeld}},
		{name: "single pod, the plan gate holds", planHeld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, pod := seedAttemptUnderAMovedTarget(t, tc)
			writes := f.run(t)
			if !tc.retired {
				requireAttemptKeptOnItsRevision(t, f, pod)
				return
			}
			requireRetiringPass(t, f, writes)
			requireRetiredPodsRemoved(t, f)
			requireSetBuiltAtTarget(t, f)
		})
	}
}

// movedTargetCase is one picture of a promoted Instance's Create attempt at
// the revision it served while the roll target has moved: the Instance's
// shape, what is up, and what holds the roll. retired says whether the pass
// moves the attempt onto the target.
type movedTargetCase struct {
	name     string
	gang     bool
	memberUp bool
	paused   bool
	held     bool
	// block seeds the target's retry record when set.
	block *workload.RetryBlock
	// planHeld makes the plan gate admit no start on the target.
	planHeld bool
	retired  bool
}

// seedAttemptUnderAMovedTarget builds the case's picture: the fixture's
// half-built attempt on a row that served the attempt's revision, a member
// brought up when the case says so, and the pause, the partition, the
// target's retry record or the plan gate that holds the roll. It returns
// the fixture and the attempt's one existing pod.
func seedAttemptUnderAMovedTarget(t *testing.T, tc movedTargetCase) (*supersededFixture, *corev1.Pod) {
	t.Helper()
	f := newSupersededFixture(t, tc.gang)
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: "prod", Name: irName(f.isvc, workload.ComponentEngine)}
	if err := f.client.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	ir.Status.InstanceStatuses[0].RunningRevision = f.priorOp.TargetRevision
	if err := f.client.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed the running revision: %v", err)
	}
	pod := f.onlyPod(t)
	if tc.memberUp {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now()),
		})
		if err := f.client.Status().Update(context.Background(), pod); err != nil {
			t.Fatalf("bring the member up: %v", err)
		}
	}
	f.plan.Paused = tc.paused
	if tc.held {
		held := int32(1)
		f.pacing = &workload.WorkloadPacing{Partition: &held}
	}
	if tc.block != nil {
		block := *tc.block
		block.TargetRevision = f.target.Name
		f.blocks = []workload.RetryBlock{block}
	}
	if tc.planHeld {
		f.planGate = planGateHolding
	}
	return f, pod
}

// requireAttemptKeptOnItsRevision asserts the pass left the attempt as it
// was: the same operation at the revision the Instance served, no
// retirement event, the existing pod kept, and every pod the pass built on
// the set's revision.
func requireAttemptKeptOnItsRevision(t *testing.T, f *supersededFixture, pod *corev1.Pod) {
	t.Helper()
	s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
	if s.Operation == nil || s.Operation.ID != f.priorOp.ID || s.Operation.TargetRevision != f.priorOp.TargetRevision {
		t.Errorf("the attempt was retired: %+v", s.Operation)
	}
	for _, e := range drainEvents(f.recorder) {
		if strings.Contains(e, string(workload.EventReasonCreateAttemptSuperseded)) {
			t.Errorf("a retirement event was recorded: %q", e)
		}
	}
	priorHash := query.RevisionHashFromControllerRevisionName(f.priorOp.TargetRevision)
	pods := listPods(t, f.client, "prod")
	survived := false
	for i := range pods {
		survived = survived || pods[i].Name == pod.Name
		if got := pods[i].Labels[query.LabelRevisionHash]; got != priorHash {
			t.Errorf("pod %s carries revision hash %q, want the set's %q", pods[i].Name, got, priorHash)
		}
	}
	if !survived {
		t.Errorf("the prior revision's pod %s was deleted", pod.Name)
	}
}

// requireRetiringPass asserts the pass that found the moved target wrote the
// row once, replaced the attempt with a fresh one at the target with the
// served revision still recorded, and raised the one retirement event.
func requireRetiringPass(t *testing.T, f *supersededFixture, writes int) {
	t.Helper()
	if writes != 1 {
		t.Fatalf("status writes in the retiring pass: got %d, want exactly 1", writes)
	}
	s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
	requireRetiredIntoFreshAttempt(t, s, f.priorOp.ID, f.target.Name)
	if s.RunningRevision != f.priorOp.TargetRevision {
		t.Errorf("RunningRevision = %q, want the served revision kept until the set is promoted", s.RunningRevision)
	}
	events := drainEvents(f.recorder)
	if len(events) != 1 || !strings.Contains(events[0], string(workload.EventReasonCreateAttemptSuperseded)) {
		t.Fatalf("events after the retiring pass: got %v, want the one retirement event", events)
	}
}

// requireRetiredPodsRemoved runs the pass after the retirement and asserts
// the fresh attempt removes the pods the retired one built, which carry the
// prior revision.
func requireRetiredPodsRemoved(t *testing.T, f *supersededFixture) {
	t.Helper()
	f.run(t)
	targetHash := query.RevisionHashFromControllerRevisionName(f.target.Name)
	pods := listPods(t, f.client, "prod")
	for i := range pods {
		if pods[i].Labels[query.LabelRevisionHash] != targetHash && pods[i].DeletionTimestamp == nil {
			t.Errorf("pod %s survived on the prior revision; the retargeted attempt must remove it", pods[i].Name)
		}
	}
	drainEvents(f.recorder)
}

// requireSetBuiltAtTarget runs the pass after the removal and asserts the
// whole set is built at the target under the retargeted attempt. The fake
// client has no informer to observe the deletes, so the expectations they
// recorded are cleared by hand first.
func requireSetBuiltAtTarget(t *testing.T, f *supersededFixture) {
	t.Helper()
	resetExpectations(t)
	f.run(t)
	targetHash := query.RevisionHashFromControllerRevisionName(f.target.Name)
	pods := listPods(t, f.client, "prod")
	want := len(f.plan.Instances[0].Runners)
	if got := len(pods); got != want {
		t.Fatalf("pods after the rebuild pass: got %d, want %d at the target", got, want)
	}
	for i := range pods {
		if got := pods[i].Labels[query.LabelRevisionHash]; got != targetHash {
			t.Errorf("pod %s built at revision hash %q, want the target's %q", pods[i].Name, got, targetHash)
		}
	}
	s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
	if s.Operation == nil || s.Operation.TargetRevision != f.target.Name || s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("the rebuild must run under the retargeted attempt, got %+v", s)
	}
}

// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_RetargetDefersWhileAnotherAttemptRetries(t *testing.T) {
	// A RetryInProgress block admits one attempt at a time. An in-flight
	// Create is allowed to carry no TargetRevision at all, so a
	// revision-scoped reading of "is anyone attempting this" answers no and
	// lets a second attempt start beside the first.
	f := newSupersededFixture(t, false /* gang */)
	f.plan.Replicas = 2
	f.plan.Instances = append(f.plan.Instances, workload.InstancePlan{
		Index:       1,
		Incarnation: 1,
		Runners:     []workload.RunnerPlan{{Name: "default", Size: 1}},
	})
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: "prod", Name: irName(f.isvc, workload.ComponentEngine)}
	if err := f.client.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index:       1,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			ID:   "create-1-1",
			Type: v1beta1.InstanceOperationCreate,
			Step: "CreatePods",
		},
	})
	if err := f.client.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed the sibling attempt: %v", err)
	}
	f.blocks = []workload.RetryBlock{{
		TargetRevision: f.target.Name,
		State:          workload.RetryBlockRetryInProgress,
	}}

	f.run(t)

	s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
	if s.Operation == nil || s.Operation.TargetRevision != supersededPriorRevision {
		t.Errorf("retired onto a revision another attempt already holds: %+v", s.Operation)
	}
	for _, e := range drainEvents(f.recorder) {
		if strings.Contains(e, string(workload.EventReasonCreateAttemptSuperseded)) {
			t.Errorf("retirement announced while the revision is one-at-a-time: %q", e)
		}
	}
}

// unknownPhasePod is a pod whose kubelet has stopped reporting: phase
// Unknown, bound to node, neither terminal nor ready.
func unknownPhasePod(pod *corev1.Pod, node string) *corev1.Pod {
	pod.Spec.NodeName = node
	pod.Status.Phase = corev1.PodUnknown
	pod.Status.Conditions = nil
	return pod
}

func unknownNodeUnreachable(name string, since time.Duration) *corev1.Node {
	added := metav1.NewTime(time.Now().Add(-since))
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionUnknown,
			LastTransitionTime: added,
		}}},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key:       corev1.TaintNodeUnreachable,
			Effect:    corev1.TaintEffectNoExecute,
			TimeAdded: &added,
		}}},
	}
}

func unknownNodeReady(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour)),
		}}},
	}
}

// restartingAtIncarnation seeds an Instance mid-restart at incarnation 2
// with a live attempt deadline, the shape Phase B of a restart runs in.
func restartingAtIncarnation(ir *v1beta1.InferenceReplica) {
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			ID: "restart-0-1", Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod lost",
			StartedAt:      metav1.Now(),
			LastProgressAt: metav1.Now(),
			Deadline:       metav1.NewTime(time.Now().Add(time.Hour)),
		},
	}
}

// TestRestart_UnknownPhasePodHoldsWithoutForceDeletePolicy: a pod at the
// bumped incarnation whose phase went Unknown keeps its stable name — a
// returning kubelet may still be running it, so recycling the name could
// double-run the container. With no force-delete policy configured
// nothing can prove the node dead, so the repair reports the wait
// instead of spending its deadline in silence: the Restart operation
// carries the NodeUnknown token, LastFailure names the pod and its node,
// and the pod is left alone.
//
// Cells: instance/Restart/Drain/pod.phaseTerminal[Unknown]/before
func TestRestart_UnknownPhasePodHoldsWithoutForceDeletePolicy(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	restartingAtIncarnation(ir)
	quiet := unknownPhasePod(podAtIncarnation(isvc, 0, 2, false, false), "node-a")
	c := newFakeClient(t, isvc, ir, quiet, unknownNodeUnreachable("node-a", time.Hour))
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	done, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], nil, "pod lost")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("Restart must not complete while a pod of the rebuild is in phase Unknown")
	}
	if !podExists(c, quiet) {
		t.Fatalf("pod %s must not be deleted without a force-delete policy", quiet.Name)
	}
	if n := countRejectionEvents(drainEvents(rec), workload.EventReasonPodForceDeleted); n != 0 {
		t.Fatalf("PodForceDeleted events: got %d want 0 (no policy configured)", n)
	}
}

// TestRestart_UnknownPhasePodForceDeletedOnProvenNodeDeath: with a
// force-delete policy configured and the node unreachable past the
// configured threshold, the same sweep that clears stuck-Terminating
// pods frees the name — grace zero, UID-preconditioned — and the restart
// rebuilds it on a later pass.
//
// Cells: instance/Restart/Drain/pod.phaseTerminal[Unknown]/before
func TestRestart_UnknownPhasePodForceDeletedOnProvenNodeDeath(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	restartingAtIncarnation(ir)
	quiet := unknownPhasePod(podAtIncarnation(isvc, 0, 2, false, false), "node-a")
	c := newFakeClient(t, isvc, ir, quiet, unknownNodeUnreachable("node-a", time.Hour))
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ForceDelete = &workload.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	if _, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "pod lost"); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if podExists(c, quiet) {
		t.Fatalf("pod %s must be force-deleted once its node is provably gone", quiet.Name)
	}
	if n := countRejectionEvents(drainEvents(rec), workload.EventReasonPodForceDeleted); n != 1 {
		t.Fatalf("PodForceDeleted events: got %d want 1", n)
	}

	workload.DefaultExpectations.Forget("prod", "llama-70b", workload.ComponentEngine, 0)
	input = buildTestInput(isvc, c, workload.ComponentEngine)
	plan = buildPlanSinglePodEngineForRestart(c, isvc)
	if _, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "pod lost"); err != nil {
		t.Fatalf("Restart pass 2: %v", err)
	}
	got := listPods(t, c, "prod")
	if len(got) != 1 || got[0].Status.Phase == corev1.PodUnknown {
		t.Fatalf("expected one freshly recreated pod, got %+v", got)
	}
}

// TestRestart_UnknownPhasePodOnLiveNodeIsNeverDeleted: node-death
// evidence, not the pod's phase, authorizes the delete. A node still
// posting Ready=True means the kubelet is merely slow, so the name is
// left occupied and the wait stays visible.
//
// Cells: instance/Restart/Drain/pod.phaseTerminal[Unknown]/before
func TestRestart_UnknownPhasePodOnLiveNodeIsNeverDeleted(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	restartingAtIncarnation(ir)
	quiet := unknownPhasePod(podAtIncarnation(isvc, 0, 2, false, false), "node-a")
	c := newFakeClient(t, isvc, ir, quiet, unknownNodeReady("node-a"))
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ForceDelete = &workload.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	if _, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], nil, "pod lost"); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if !podExists(c, quiet) {
		t.Fatalf("pod %s must survive: a Ready node vetoes every node-death branch", quiet.Name)
	}
}

// TestRestart_SilentOldPodIsFreedBySweepNotDrained: an old pod of the set
// Phase A drains whose kubelet has stopped reporting it is never deleted
// gracefully, since no kubelet is there to honor a grace and the name
// would stay held for the pod's whole grace. With a force-delete policy
// configured and its node unreachable past the threshold, the sweep frees
// the name with grace zero and the rebuild lands on a later pass; on a
// node still posting Ready the pod is left where it is and the drain
// waits for the kubelet.
//
// Cells: instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestRestart_SilentOldPodIsFreedBySweepNotDrained(t *testing.T) {
	for _, tc := range []struct {
		name  string
		node  *corev1.Node
		freed bool
	}{
		{name: "node unreachable past the threshold", node: unknownNodeUnreachable("node-a", time.Hour), freed: true},
		{name: "node posting Ready", node: unknownNodeReady("node-a")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			restartingAtIncarnation(ir)
			old := unknownPhasePod(podAtIncarnation(isvc, 0, 1, false, false), "node-a")
			c := newFakeClient(t, isvc, ir, old, tc.node)
			rec := record.NewFakeRecorder(16)
			deps := workload.Deps{Client: c, Recorder: rec}

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.ForceDelete = &workload.ForceDeletePolicy{
				OverdueSlack:             2 * time.Minute,
				NodeUnreachableThreshold: 5 * time.Minute,
			}
			plan := buildPlanSinglePodEngineForRestart(c, isvc)
			done, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "pod lost")
			if err != nil {
				t.Fatalf("Restart: %v", err)
			}
			if done {
				t.Fatalf("Restart must not complete while the old pod's name is held or being freed")
			}
			forceDeleted := countRejectionEvents(drainEvents(rec), workload.EventReasonPodForceDeleted)
			if tc.freed {
				if podExists(c, old) {
					t.Fatalf("old pod %s must be force-deleted once its node is provably gone", old.Name)
				}
				if forceDeleted != 1 {
					t.Fatalf("PodForceDeleted events: got %d want 1", forceDeleted)
				}
				return
			}
			if !podExists(c, old) {
				t.Fatalf("old pod %s must not be deleted while its node posts Ready", old.Name)
			}
			if forceDeleted != 0 {
				t.Fatalf("PodForceDeleted events: got %d want 0", forceDeleted)
			}
		})
	}
}

// TestCreate_UnknownPhasePodRoutesToTheForceDeleteSweep: the create's
// missing-pod diff reads an Unknown pod as present, so without this the
// attempt polls a name no kubelet is reporting on until its deadline.
// The same node-death evidence frees it.
//
// Cells: instance/Create/CreatePods/pod.phaseTerminal[Unknown]/before
func TestCreate_UnknownPhasePodRoutesToTheForceDeleteSweep(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	quiet := unknownPhasePod(podForInstance(isvc, 0, false, false), "node-a")
	c := newFakeClient(t, isvc, quiet, unknownNodeUnreachable("node-a", time.Hour))
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}
	plan := buildPlanSinglePodEngine(1)

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ForceDelete = &workload.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
	if _, err := ops.Create(context.Background(), deps, input, plan, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if podExists(c, quiet) {
		t.Fatalf("pod %s must be force-deleted once its node is provably gone", quiet.Name)
	}
}

// TestCreate_UnknownPhasePodKeepsThePassRequeuing: a held Instance is
// dropped from the pass's selection, which on its own would leave the
// pass looking converged and asking for no requeue at all. The wait ends
// on a clock over a node that emits no events, so the pass has to keep
// waking itself or the sweep fires only when something unrelated pokes
// the owner.
//
// Cells: instance/Create/CreatePods/pod.phaseTerminal[Unknown]/before
func TestCreate_UnknownPhasePodKeepsThePassRequeuing(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	quiet := unknownPhasePod(podForInstance(isvc, 0, false, false), "node-a")
	policy := &workload.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
	// Unreachable for less than the threshold: the name stays held and
	// the evidence turns actionable only once the remainder elapses.
	young := time.Minute
	c := newFakeClient(t, isvc, quiet, unknownNodeUnreachable("node-a", young))
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}
	plan := buildPlanSinglePodEngine(1)

	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ForceDelete = policy
	res, err := ops.Create(context.Background(), deps, input, plan, nil)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !podExists(c, quiet) {
		t.Fatalf("pod %s must survive: its node has not been unreachable long enough", quiet.Name)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("RequeueAfter: got %v want a positive delay; nothing else wakes this pass", res.RequeueAfter)
	}
	if remaining := policy.NodeUnreachableThreshold - young; res.RequeueAfter > remaining {
		t.Errorf("RequeueAfter: got %v want at most the threshold remainder %v", res.RequeueAfter, remaining)
	}
}

// A gang demoted for losing its pods, and still recording the revision it
// ran, is the restart pass's under RecreateInstance exactly as a Ready
// gang is: Create must neither fill its members one by one nor stamp
// Creating over it, or the whole-gang rebuild at the running revision is
// lost to a pod-by-pod fill at the target.
//
// Cells: instance/Pending/spec.unpause/boundary@T-pending-restart
func TestCreate_RecreateInstance_DefersDemotedGangToRestart(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := seedReadyInstance(isvc, 0, 2)
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstancePending
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-" + testRevisionHash
	leader := gangPod(isvc, 0, "leader", 0, 2, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, leader)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("Create must defer a demoted gang to Restart under RecreateInstance: got %d pod(s), want 1 (leader only)", len(pods.Items))
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstancePending || s.Operation != nil {
		t.Fatalf("the demoted row must stay Pending with no operation (Create must not stamp Creating): got %+v", s)
	}
}

// webhookUnreachablePodError is the apiserver failing closed on an
// admission webhook it could not call: an InternalError whose message is
// the dispatcher's phrase, the webhook's name and the transport error.
// The pod name is not part of the apiserver's wording; detail lets a
// test vary the transport error between passes.
func webhookUnreachablePodError(detail string) error {
	return apierrors.NewInternalError(fmt.Errorf(
		`failed calling webhook "pod-mutator.example.com": failed to call webhook: Post "https://ome-webhook.example.svc:443/mutate-pods?timeout=10s": %s`, detail))
}

// TestCreate_AdmissionUnavailable_SaysWhyTheRollWaits: a pod create the
// apiserver refuses because it cannot reach an admission webhook is a
// wait, not a failure, and the wait is not silent. The attempt keeps its
// operation, the row carries the wait token with the apiserver's own
// words on LastFailure, one event names the webhook, and the pass retries
// on the ordinary create interval. The outage says something different
// on every pass — connection refused, then a deadline — yet the episode
// writes status once and announces once; when the webhook is back the
// create lands and the token is released.
func TestCreate_AdmissionUnavailable_SaysWhyTheRollWaits(t *testing.T) {
	detail := "dial tcp 10.0.0.1:443: connect: connection refused"
	blocked := true
	c, isvc, input, plan, target, recorder, writes := rejectionFixture(t, 1, func(podName string) error {
		if blocked {
			return webhookUnreachablePodError(detail)
		}
		return nil
	})

	result, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target)
	if err != nil {
		t.Fatalf("Create: %v (an admission outage is a wait, not an error)", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Errorf("RequeueAfter: got %v want %v", result.RequeueAfter, testRequeueIntervals.Operation)
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceCreating || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want Creating with its operation intact", s)
	}
	if s.Operation.Waiting != workload.RejectionReasonAdmissionUnavailable {
		t.Errorf("Operation.Waiting: got %q want %q", s.Operation.Waiting, workload.RejectionReasonAdmissionUnavailable)
	}
	if s.Operation.Reason != "" {
		t.Errorf("Operation.Reason: got %q want untouched — Reason names why the operation exists", s.Operation.Reason)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != workload.RejectionReasonAdmissionUnavailable {
		t.Fatalf("LastFailure: got %+v want the wait recorded under %s", s.LastFailure, workload.RejectionReasonAdmissionUnavailable)
	}
	if !strings.Contains(s.LastFailure.Message, "failed calling webhook") || !strings.Contains(s.LastFailure.Message, "pod-mutator.example.com") {
		t.Errorf("LastFailure.Message: got %q want the apiserver's own words naming the webhook", s.LastFailure.Message)
	}
	if s.LastFailure.PodName != "llama-70b-engine-0-default-0" {
		t.Errorf("LastFailure.PodName: got %q want the refused pod", s.LastFailure.PodName)
	}
	if len(*writes) != 0 {
		t.Errorf("RetryBlock writes: got %+v want none (no revision is blamed)", *writes)
	}
	if names := rejectionPodNames(t, c); len(names) != 0 {
		t.Errorf("pods: got %v want none while admission is unreachable", names)
	}
	events := rejectionEvents(recorder)
	if got := countRejectionEvents(events, workload.EventReasonInstanceAdmissionUnavailable); got != 1 {
		t.Fatalf("admission events after the first pass: got %d want 1 (%v)", got, events)
	}
	if !anyEventContains(events, "failed calling webhook") || !anyEventContains(events, "pod-mutator.example.com") {
		t.Errorf("the event must carry the apiserver's words naming the webhook; got %v", events)
	}
	if countRejectionEvents(events, workload.EventReasonInstanceRejected) != 0 || countRejectionEvents(events, workload.EventReasonInstanceQuotaBlocked) != 0 {
		t.Errorf("an admission outage is neither a rejection nor a quota wait; got %v", events)
	}
	rvAfterRefusal := irResourceVersion(t, c, isvc)

	// Two more passes under the outage, each refused with a different
	// transport error: no second event and no further status write.
	detail = "context deadline exceeded"
	for i := 0; i < 2; i++ {
		resetExpectations(t)
		next := buildTestInput(isvc, c, workload.ComponentEngine)
		next.ObservedState.UpdateRevision = target.Name
		next.Pacing = &workload.APIPacing{}
		next.MutateRetryBlock = input.MutateRetryBlock
		if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, next, plan, target); err != nil {
			t.Fatalf("Create (refused pass %d): %v", i+2, err)
		}
	}
	if got := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceAdmissionUnavailable); got != 0 {
		t.Errorf("admission events on repeat refused passes: got %d want 0 (one per episode)", got)
	}
	if rv := irResourceVersion(t, c, isvc); rv != rvAfterRefusal {
		t.Errorf("status resourceVersion moved on repeat refused passes: %s -> %s (the episode must write once)", rvAfterRefusal, rv)
	}

	// The webhook is back: the create lands and the wait is released.
	blocked = false
	resetExpectations(t)
	next := buildTestInput(isvc, c, workload.ComponentEngine)
	next.ObservedState.UpdateRevision = target.Name
	next.Pacing = &workload.APIPacing{}
	next.MutateRetryBlock = input.MutateRetryBlock
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, next, plan, target); err != nil {
		t.Fatalf("Create (admission back): %v", err)
	}
	s = findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Operation == nil {
		t.Fatalf("instance 0: got %+v want a live operation", s)
	}
	if s.Operation.Waiting != "" {
		t.Errorf("Operation.Waiting: got %q want released once the create went through admission", s.Operation.Waiting)
	}
	if names := rejectionPodNames(t, c); len(names) != 1 {
		t.Errorf("pods: got %v want the create to have landed", names)
	}
}

// TestCreateFreshIndices_AdmissionUnavailable_OnScaleUpSaysWhy: the same
// outage met by a scale-up. The added index opens its Create, its pod
// create is refused, and the new row — not the serving one — carries the
// wait with the apiserver's words while one event names the webhook. The
// Ready index is left exactly as it was.
func TestCreateFreshIndices_AdmissionUnavailable_OnScaleUpSaysWhy(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     3,
		Phase:           v1beta1.OMENativeInstanceReady,
		RunningRevision: "llama-70b-engine-currentrev",
	})
	pod0 := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-currentrev", Namespace: "prod"},
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod0, target).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					return webhookUnreachablePodError("dial tcp 10.0.0.1:443: connect: connection refused")
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).
		Build()
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = target.Name
	input.Pacing = &workload.APIPacing{}
	recorder := record.NewFakeRecorder(16)

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, buildPlanSinglePodEngine(2), target); err != nil {
		t.Fatalf("CreateFreshIndices: %v (an admission outage is a wait, not an error)", err)
	}

	before := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if before == nil || before.Phase != v1beta1.OMENativeInstanceReady || before.Incarnation != 3 || before.Operation != nil {
		t.Fatalf("the Ready index must be left exactly as it was, got %+v", before)
	}
	added := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if added == nil || added.Operation == nil || added.Operation.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("the added index must keep its Create open, got %+v", added)
	}
	if added.Phase == v1beta1.OMENativeInstanceFailed {
		t.Errorf("the added index: got Failed want the attempt kept while admission is unreachable")
	}
	if added.Operation.Waiting != workload.RejectionReasonAdmissionUnavailable {
		t.Errorf("added index Operation.Waiting: got %q want %q", added.Operation.Waiting, workload.RejectionReasonAdmissionUnavailable)
	}
	if added.LastFailure == nil || !strings.Contains(added.LastFailure.Message, "failed calling webhook") {
		t.Errorf("added index LastFailure: got %+v want the apiserver's own words", added.LastFailure)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 || pods.Items[0].Name != pod0.Name {
		t.Errorf("pods: got %d want only the serving pod while admission is unreachable", len(pods.Items))
	}
	events := rejectionEvents(recorder)
	if got := countRejectionEvents(events, workload.EventReasonInstanceAdmissionUnavailable); got != 1 {
		t.Fatalf("admission events: got %d want 1 (%v)", got, events)
	}
	if !anyEventContains(events, "failed calling webhook") {
		t.Errorf("the event must carry the apiserver's words; got %v", events)
	}
}

// TestCreate_InvalidPodSpec_IsNotAnAdmissionOutage: a 422 is admission
// answering, not admission missing. The rejected Instance is disposed
// Failed under its own reason, no wait token is recorded and no event
// claims the webhook was unreachable.
func TestCreate_InvalidPodSpec_IsNotAnAdmissionOutage(t *testing.T) {
	c, isvc, input, plan, target, recorder, _ := rejectionFixture(t, 1, invalidPodError)

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target); err != nil {
		t.Fatalf("Create: %v (a permanent rejection is disposed, not returned)", err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Fatalf("instance 0: got %+v want Failed with the operation cleared", s)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != workload.RejectionReasonInvalidPodSpec {
		t.Errorf("LastFailure: got %+v want reason=%s", s.LastFailure, workload.RejectionReasonInvalidPodSpec)
	}
	events := rejectionEvents(recorder)
	if got := countRejectionEvents(events, workload.EventReasonInstanceAdmissionUnavailable); got != 0 {
		t.Errorf("admission events on an Invalid rejection: got %d want 0 (%v)", got, events)
	}
	if got := countRejectionEvents(events, workload.EventReasonInstanceRejected); got != 1 {
		t.Errorf("rejection events: got %d want 1 (%v)", got, events)
	}
}

// A Ready row demoted to Pending for losing every pod — no operation, the
// revision it ran still recorded — is the Create pass's to rebuild, and
// the fresh scope rebuilds it as the full pass would: no in-flight
// operation owns the row, so neither hazard the scope exists to avoid —
// an ordinal an Update just flipped, a running revision a promote would
// mis-stamp — can arise on it. The row opens a Create at its own
// incarnation, keeps the revision it records, and its missing pod is
// created; the Ready peer beside it is left exactly as it was.
//
// Cells: instance/Pending/spec.unpause/boundary@T-pending-create
func TestCreateFreshIndices_RebuildsADemotedPodlessRow(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	ir := seedInstanceStatuses(isvc,
		v1beta1.OMENativeInstanceStatus{
			Index: 0, Incarnation: 3,
			Phase:           v1beta1.OMENativeInstanceReady,
			RunningRevision: "llama-70b-engine-priorrev",
		},
		v1beta1.OMENativeInstanceStatus{
			Index: 1, Incarnation: 2,
			Phase:           v1beta1.OMENativeInstancePending,
			RunningRevision: "llama-70b-engine-" + testRevisionHash,
		},
	)
	pod0 := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, pod0)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(2)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-" + testRevisionHash, Namespace: "prod"},
	}

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	rebuilt := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if rebuilt == nil || rebuilt.Phase != v1beta1.OMENativeInstanceCreating || rebuilt.Operation == nil ||
		rebuilt.Operation.Type != v1beta1.InstanceOperationCreate || rebuilt.Incarnation != 2 ||
		rebuilt.RunningRevision != "llama-70b-engine-"+testRevisionHash {
		t.Fatalf("the demoted row must open a Create at its own incarnation and keep the revision it records, got %+v", rebuilt)
	}
	peer := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if peer == nil || peer.Phase != v1beta1.OMENativeInstanceReady || peer.Operation != nil || peer.Incarnation != 3 {
		t.Fatalf("the Ready peer must be left exactly as it was, got %+v", peer)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	if len(pods.Items) != 2 || !got[pod0.Name] || !got["llama-70b-engine-1-default-0"] {
		t.Fatalf("expected the peer's pod plus the rebuilt pod, got %v", got)
	}
}

// TestCreate_TerminatingReadyPodIsNotPromoted: a pod being deleted is gone
// for the promote whatever its readiness says. The kubelet keeps a
// terminating container answering its probe through the grace period while
// the pod is already out of its Service, so stamping Ready on it would
// publish an Instance with no capacity. The set is short, the attempt
// waits, and once the object is gone the same attempt re-creates the name.
//
// Cells: instance/Create/CreatePods/pod.terminating[source]/before
func TestCreate_TerminatingReadyPodIsNotPromoted(t *testing.T) {
	resetExpectations(t)
	ctx := context.Background()
	isvc := minimalISVC("llama-70b", "prod", 1)
	pod := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, pod)
	makeNewPodReady(t, c, isvc.Namespace, pod.Name, 1)
	// Delete through a finalizer so the object stays Terminating, which is
	// how the live list hands it to the pass before the kubelet lets go.
	live := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), live); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if !podreadiness.IsPodReady(live) {
		t.Fatalf("fixture: pod is not PodReady: %+v", live.Status.Conditions)
	}
	live.Finalizers = append(live.Finalizers, "ome.io/test-hold")
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("pin pod: %v", err)
	}
	if err := c.Delete(ctx, live); err != nil {
		t.Fatalf("delete pod: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), live); err != nil || live.DeletionTimestamp == nil {
		t.Fatalf("fixture: pod is not Terminating (err=%v)", err)
	}
	plan := buildPlanSinglePodEngine(1)

	result, err := ops.Create(ctx, workload.Deps{Client: c}, buildTestInput(isvc, c, workload.ComponentEngine), plan, fixtureRevision(t, isvc))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Errorf("expected a requeue while the attempt waits on a short set, got %+v", result)
	}
	for _, is := range instanceStatusesOnIR(c, isvc, workload.ComponentEngine) {
		if is.Phase == v1beta1.OMENativeInstanceReady {
			t.Errorf("Ready stamped on a pod that is being deleted: %+v", is)
		}
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 || pods.Items[0].DeletionTimestamp == nil {
		t.Fatalf("the Terminating pod holds its name until it is gone; got %d pod(s)", len(pods.Items))
	}

	// The object goes, and the same attempt re-creates the name.
	live.Finalizers = nil
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("release pod: %v", err)
	}
	if _, err := ops.Create(ctx, workload.Deps{Client: c}, buildTestInput(isvc, c, workload.ComponentEngine), plan, fixtureRevision(t, isvc)); err != nil {
		t.Fatalf("Create after the pod is gone: %v", err)
	}
	if err := c.List(ctx, pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 || pods.Items[0].DeletionTimestamp != nil {
		t.Fatalf("the name was not re-created once the pod was gone: got %d pod(s)", len(pods.Items))
	}
}

// rejectPodStatusPatches wraps c so every pod status patch is refused with
// err, counting the attempts. The serving gate is the one status write the
// engine issues against a pod.
func rejectPodStatusPatches(t *testing.T, c client.Client, err error, attempts *int) client.Client {
	t.Helper()
	base, ok := c.(client.WithWatch)
	if !ok {
		t.Fatalf("fixture client %T does not implement client.WithWatch", c)
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod && subResource == "status" {
				*attempts++
				return err
			}
			return cl.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
}

// TestCreate_GatePatchRejected_DisposesRowOnce: a Pending Instance whose
// pod is ContainersReady owes one write, the serving-gate patch that
// promotes it, and a Ready Instance whose pod lost the gate owes the same
// patch. When the apiserver rejects it as invalid the row ends as a
// rejected create does: Failed with the rejection on LastFailure, the
// revision in force held, one Warning. The next pass issues nothing while
// the ladder denies the revision.
//
// Cells: instance/Pending/api.invalid/before, instance/Ready/api.invalid/before
func TestCreate_GatePatchRejected_DisposesRowOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase v1beta1.OMENativeInstancePhase
	}{
		{name: "Pending row promoting", phase: v1beta1.OMENativeInstancePending},
		{name: "Ready row re-gating its pod", phase: v1beta1.OMENativeInstanceReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("llama-70b", "prod", 1)
			target := rejectionTargetCR()
			ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
				Index: 0, Incarnation: 1, Phase: tc.phase, RunningRevision: target.Name,
			})
			pod := podForInstance(isvc, 0, true /* ContainersReady */, false /* serving */)
			attempts := 0
			c := rejectPodStatusPatches(t, newFakeClient(t, isvc, ir, pod, target), invalidPodError(pod.Name), &attempts)
			recorder := record.NewFakeRecorder(16)
			plan := buildPlanSinglePodEngine(1)
			blocks := map[string]workload.RetryBlock{}
			pass := func() error {
				input := buildTestInput(isvc, c, workload.ComponentEngine)
				input.ObservedState.UpdateRevision = target.Name
				input.Pacing = &workload.APIPacing{}
				for _, b := range blocks {
					input.ObservedState.RetryBlocks = append(input.ObservedState.RetryBlocks, b)
				}
				input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
					b, found := blocks[rev]
					if !found {
						b = workload.RetryBlock{TargetRevision: rev}
					}
					switch mutate(&b) {
					case workload.RetryBlockPersist:
						blocks[rev] = b
					case workload.RetryBlockRemove:
						delete(blocks, rev)
					}
					return nil
				}
				_, err := ops.Create(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, target)
				return err
			}

			if err := pass(); err != nil {
				t.Fatalf("Create: %v (a permanent rejection is disposed, not returned)", err)
			}
			if attempts != 1 {
				t.Fatalf("gate patches: got %d want 1", attempts)
			}
			rows := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)
			if len(rows) != 1 || rows[0].Phase != v1beta1.OMENativeInstanceFailed || rows[0].Operation != nil {
				t.Fatalf("row after the rejection: got %+v want Failed with no operation", rows)
			}
			if rows[0].LastFailure == nil || rows[0].LastFailure.Reason != workload.RejectionReasonInvalidPodSpec {
				t.Fatalf("LastFailure: got %+v want reason %s", rows[0].LastFailure, workload.RejectionReasonInvalidPodSpec)
			}
			if b, held := blocks[target.Name]; !held || b.State != workload.RetryBlockHeld {
				t.Fatalf("RetryBlock for %s: got %+v want Held (the revision in force is blamed)", target.Name, blocks)
			}
			if n := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceRejected); n != 1 {
				t.Fatalf("InstanceRejected events after the rejection: got %d want 1", n)
			}

			if err := pass(); err != nil {
				t.Fatalf("Create on the disposed row: %v", err)
			}
			if attempts != 1 {
				t.Fatalf("the rejected gate patch was issued again: %d attempts", attempts)
			}
			if n := countRejectionEvents(rejectionEvents(recorder), workload.EventReasonInstanceRejected); n != 0 {
				t.Fatalf("InstanceRejected events on the pass after: got %d want 0", n)
			}
			rows = instanceStatusesOnIR(c, isvc, workload.ComponentEngine)
			if len(rows) != 1 || rows[0].Phase != v1beta1.OMENativeInstanceFailed {
				t.Fatalf("row on the pass after: got %+v want still Failed", rows)
			}
		})
	}
}

func TestCreate_UnknownRevisionDoesNotMaterializePods(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("example-model", "namespace-a", 1)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(1), nil)
	if err == nil {
		t.Fatal("pod creation without a named revision must fail")
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("unknown revision created %d pods", len(pods.Items))
	}
}

func TestCreate_UnlabeledPodsPreserveTheAttempt(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("example-model", "namespace-a", 1)
	target := fixtureRevision(t, isvc)
	before := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{ID: "create-0", Type: v1beta1.InstanceOperationCreate, TargetRevision: target.Name},
	}
	pod := promotablePodForInstance(isvc, 0)
	delete(pod.Labels, query.LabelRevisionHash)
	c := newFakeClient(t, isvc, instanceIR(isvc, workload.ComponentEngine, before), pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	_, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(1), target)
	if err == nil {
		t.Fatal("unlabeled pods cannot complete a Create operation")
	}
	row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if row == nil || !reflect.DeepEqual(*row, before) {
		t.Fatalf("unverified promotion changed its attempt: %+v", row)
	}
	if !podExists(c, pod) {
		t.Fatal("an identity check must not remove the serving pod")
	}
}

func TestCreate_EmptyPlanNeedsNoRevision(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("example-model", "namespace-a", 0)
	c := newFakeClient(t, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.DesiredSpec.Replicas = 0
	input.DesiredSpec.PodSpec = nil
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, workload.ComponentPlan{Component: workload.ComponentEngine}, nil); err != nil {
		t.Fatalf("a pass with no pods to create needs no revision: %v", err)
	}
}

// A Create attempt on a promoted Instance that renders a revision other
// than the one the Instance served is the attempt's own rebuild onto a
// roll target: the Instance lost its only pod and the pass built it on
// the target of that moment. When the target moves on before the set
// serves, the attempt is retired into a fresh one at the new target, as a
// first attempt is, and the pass after deletes the pod the retired
// attempt built. A refill beside live pods at the revision the Instance
// serves is not this shape and is left to the roll
// (TestCreate_PromotedInstanceAttemptUnderAMovedTarget).
//
// Cells: instance/Create/CreatePods/spec.revision/before
func TestCreate_RebuildOffTheServedRevisionIsRetiredWithTheTarget(t *testing.T) {
	const servedRevision = "llama-70b-engine-5e12ed00"
	for _, gang := range []bool{false, true} {
		name := "single pod"
		if gang {
			name = "gang"
		}
		t.Run(name, func(t *testing.T) {
			f := newSupersededFixture(t, gang)
			ir := &v1beta1.InferenceReplica{}
			key := client.ObjectKey{Namespace: "prod", Name: irName(f.isvc, workload.ComponentEngine)}
			if err := f.client.Get(context.Background(), key, ir); err != nil {
				t.Fatalf("re-read IR: %v", err)
			}
			ir.Status.InstanceStatuses[0].RunningRevision = servedRevision
			if err := f.client.Status().Update(context.Background(), ir); err != nil {
				t.Fatalf("seed the served revision: %v", err)
			}

			if writes := f.run(t); writes != 1 {
				t.Fatalf("status writes in the retiring pass: got %d, want exactly 1", writes)
			}
			s := findInstanceStatusOnIR(f.client, f.isvc, workload.ComponentEngine, 0)
			requireRetiredIntoFreshAttempt(t, s, f.priorOp.ID, f.target.Name)
			if s.RunningRevision != servedRevision {
				t.Errorf("RunningRevision = %q, want %q kept: the retirement replaces the attempt, not the Instance's history", s.RunningRevision, servedRevision)
			}
			if events := drainEvents(f.recorder); !anyEventContains(events, string(workload.EventReasonCreateAttemptSuperseded)) {
				t.Errorf("events = %v, want the retirement named", events)
			}

			// The pass after owns the pod the retired attempt built: it
			// carries a revision the fresh attempt is not converging to.
			f.run(t)
			pods := &corev1.PodList{}
			if err := f.client.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			priorHash := query.RevisionHashFromControllerRevisionName(supersededPriorRevision)
			for i := range pods.Items {
				if pods.Items[i].Labels[query.LabelRevisionHash] == priorHash && pods.Items[i].DeletionTimestamp == nil {
					t.Errorf("pod %s on the retired revision still stands; the fresh attempt must replace it", pods.Items[i].Name)
				}
			}
		})
	}
}

// TestCreate_FinishesFoundUnchangedOnTheCopyAreMarked: a finish that
// promotes an Instance is handed to the writer as a change. On the next pass
// every row is Ready on the revision its pod runs, and the same finishes are
// handed over marked unchanged on the pass's copy, so the writer can answer
// them without a live read.
func TestCreate_FinishesFoundUnchangedOnTheCopyAreMarked(t *testing.T) {
	resetExpectations(t)
	isvc, c, input := newReadyBatchFixture(t, "batch-ready-unchanged", 3)
	recorder := newBatchMutationRecorder(input.ObservedState.InstanceStatuses)
	var marked [][]bool
	input.MutateInstance = unexpectedPerInstanceMutation
	input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
		flags := make([]bool, len(mutations))
		for i := range mutations {
			flags[i] = mutations[i].UnchangedOnCopy
		}
		marked = append(marked, flags)
		return recorder.apply(ctx, mutations)
	}
	plan, target := buildPlanSinglePodEngine(3), fixtureRevision(t, isvc)
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if want := [][]bool{{false, false, false}}; !reflect.DeepEqual(marked, want) {
		t.Fatalf("the promotions: got %v, want one batch of three changes %v", marked, want)
	}

	rows := make([]workload.InstanceStatus, 0, 3)
	for idx := int32(0); idx < 3; idx++ {
		rows = append(rows, recorder.statuses[idx])
	}
	input.ObservedState.InstanceStatuses = rows
	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create at rest: %v", err)
	}
	if want := [][]bool{{false, false, false}, {true, true, true}}; !reflect.DeepEqual(marked, want) {
		t.Fatalf("the finishes at rest: got %v, want the second batch found unchanged %v", marked, want)
	}
}

// TestCreate_TakesThePassPodListUntilAPodIsWritten: the create pass reads
// the Component's pods from the pass's cached list, the one the plan's
// observation took, and lists nothing itself while the pass has written no
// pod; after a pod write through the pass's client it lists again, once,
// and promotes the same Instance either way.
func TestCreate_TakesThePassPodListUntilAPodIsWritten(t *testing.T) {
	resetExpectations(t)
	ctx := context.Background()
	isvc := minimalISVC("pass-list", "prod", 1)
	pod := promotablePodForInstance(isvc, 0)
	podLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	c := fakeclient.New(t, fakeclient.WithObjects(isvc, pod),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		podLists)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan, target := buildPlanSinglePodEngine(1), fixtureRevision(t, isvc)
	cachedPods := workload.NewCachedPodList(c)
	input.CachedPods = cachedPods
	deps := workload.Deps{Client: cachedPods.Client()}
	if _, err := cachedPods.Pods(ctx, func(ctx context.Context) ([]*corev1.Pod, error) {
		return query.ListOMENativePodsByName(ctx, c, isvc.Namespace, isvc.Name, workload.ComponentEngine, true)
	}); err != nil {
		t.Fatalf("the plan's list: %v", err)
	}
	listsBefore := podLists.Count()
	if _, err := ops.Create(ctx, deps, input, plan, target); err != nil {
		t.Fatalf("Create from the pass's list: %v", err)
	}
	if lists := podLists.Count() - listsBefore; lists != 0 {
		t.Fatalf("the create pass listed the pods %d times with the pass's list standing; want 0", lists)
	}
	if insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine); len(insts) != 1 || insts[0].Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("the pass over the list did not promote the Instance: %+v", insts)
	}

	if err := deps.Client.Patch(ctx, pod.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"written":"yes"}}}`))); err != nil {
		t.Fatalf("write the pod: %v", err)
	}
	input.ObservedState.InstanceStatuses = []workload.InstanceStatus{v1beta1convert.InstanceStatusToWorkload(instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0])}
	listsBefore = podLists.Count()
	if _, err := ops.Create(ctx, deps, input, plan, target); err != nil {
		t.Fatalf("Create after the pod write: %v", err)
	}
	if lists := podLists.Count() - listsBefore; lists != 1 {
		t.Fatalf("the create pass listed the pods %d times after a pod write; want 1", lists)
	}
	if insts := instanceStatusesOnIR(c, isvc, workload.ComponentEngine); len(insts) != 1 || insts[0].Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("the pass after the write did not keep the Instance Ready: %+v", insts)
	}
}

// gangPlanOfTwo is a plan of two leader-and-worker gangs under the given
// restart policy: Instance 0 has been rebuilt once already and Instance 1
// has not.
func gangPlanOfTwo(restart workload.RestartPolicy) workload.ComponentPlan {
	runners := func() []workload.RunnerPlan {
		return []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	}
	return workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		Replicas:             2,
		RestartPolicy:        restart,
		InstanceReadyTimeout: 30 * time.Minute,
		Instances: []workload.InstancePlan{
			{Index: 0, Incarnation: 2, Runners: runners()},
			{Index: 1, Incarnation: 1, Runners: runners()},
		},
	}
}

// promotedGangShortBesideAnOpenSurge seeds the fresh scope's picture: gang
// 0 is Ready on the roll target with its worker gone, and gang 1 is
// mid-surge with both of its pods standing.
func promotedGangShortBesideAnOpenSurge(t *testing.T, isvc *v1beta1.InferenceService, runningRevision string) (client.Client, *corev1.Pod) {
	t.Helper()
	ir := seedInstanceStatuses(isvc,
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: runningRevision},
		v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: "llama-70b-engine-priorrev"},
	)
	leader := gangPod(isvc, 0, "leader", 0, 2, true /* ready */, true /* serving */)
	return newFakeClient(t, isvc, ir, leader,
		gangPod(isvc, 1, "leader", 0, 1, true, true),
		gangPod(isvc, 1, "worker", 0, 1, true, true)), leader
}

// podNamesIn lists the names of every pod in the namespace.
func podNamesIn(t *testing.T, c client.Client, ns string) map[string]bool {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(ns)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	return got
}

// A promoted gang that lost a member while the roll is open is refilled at
// the fresh scope: the gang holds a slot of the roll's budget as an
// Instance on the target that does not serve it, and the start that slot
// denies must not stand between the gang and its refill. Under restart
// policy None nothing else rebuilds the member. The gang mid-surge beside
// it is left to its attempt.
//
// Cells: instance/Ready/pod.deleted[source]/before
func TestCreateFreshIndices_RefillsAPromotedGangShortOfAMember(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	target := fixtureRevision(t, isvc)
	c, leader := promotedGangShortBesideAnOpenSurge(t, isvc, target.Name)
	input := buildTestInput(isvc, c, workload.ComponentEngine)

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, gangPlanOfTwo(workload.RestartPolicyNone), target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	got := podNamesIn(t, c, "prod")
	worker := query.PodName(isvc.Name, workload.ComponentEngine, 0, "worker", 0)
	if !got[worker] || !got[leader.Name] || len(got) != 4 {
		t.Fatalf("the promoted gang's lost worker must be re-created beside its leader while the roll is open; got %v", got)
	}
	refilled := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if refilled == nil || refilled.Phase != v1beta1.OMENativeInstanceCreating || refilled.Operation == nil ||
		refilled.Operation.Type != v1beta1.InstanceOperationCreate || refilled.Operation.TargetRevision != target.Name ||
		refilled.Incarnation != 2 || refilled.RunningRevision != target.Name {
		t.Fatalf("the refill must open a Create on the gang as it stands, on the revision it runs, got %+v", refilled)
	}
	surging := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if surging == nil || surging.Phase != v1beta1.OMENativeInstanceUpdating || surging.Operation != nil {
		t.Fatalf("the gang mid-surge must be left to its attempt, got %+v", surging)
	}
}

// A short gang still on an older revision is the roll's to replace whole
// at its surge index, so the fresh scope leaves it alone.
//
// Cells: instance/Ready/pod.deleted[source]/before
func TestCreateFreshIndices_LeavesAShortGangOffTheTargetToTheRoll(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	target := fixtureRevision(t, isvc)
	c, _ := promotedGangShortBesideAnOpenSurge(t, isvc, "llama-70b-engine-priorrev")
	input := buildTestInput(isvc, c, workload.ComponentEngine)

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, gangPlanOfTwo(workload.RestartPolicyNone), target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	if got := podNamesIn(t, c, "prod"); len(got) != 3 {
		t.Fatalf("a short gang off the target is the roll's; the fresh scope must create nothing for it, got %v", got)
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("the short gang off the target must stay Ready with no operation, got %+v", s)
	}
}

// A gang on the target whose every member stands is outside the fresh
// scope whatever its pods report: a member that lost its serving gate is
// put back into service by the full pass once the roll lets it run, and
// the fresh scope writes nothing for it.
//
// Cells: instance/Ready/pod.servingOff[source]/before
func TestCreateFreshIndices_LeavesAWholeReadyGangAlone(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	target := fixtureRevision(t, isvc)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target.Name})
	worker := gangPod(isvc, 0, "worker", 0, 2, true /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, ir, gangPod(isvc, 0, "leader", 0, 2, true, true), worker)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)
	serving := func() bool {
		live := &corev1.Pod{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(worker), live); err != nil {
			t.Fatalf("get worker: %v", err)
		}
		return podreadiness.IsServing(live)
	}

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}
	if serving() {
		t.Fatalf("the fresh scope must not touch a whole gang; the worker's serving gate was written")
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("a whole gang must stay Ready with no operation at the fresh scope, got %+v", s)
	}

	if _, err := ops.Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !serving() {
		t.Fatalf("the full pass must put the worker back into service")
	}
}

// Under RecreateInstanceOnPodRestart a gang short of a member is the
// restart pass's, which rebuilds it whole: the fresh scope reaches the
// gang and the refill is refused there, so no member is created pod by
// pod and the row keeps its phase.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-restart
func TestCreateFreshIndices_LeavesAShortGangToTheRepairUnderRecreateInstance(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	target := fixtureRevision(t, isvc)
	c, _ := promotedGangShortBesideAnOpenSurge(t, isvc, target.Name)
	input := buildTestInput(isvc, c, workload.ComponentEngine)

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, gangPlanOfTwo(workload.RestartPolicyRecreateInstance), target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	if got := podNamesIn(t, c, "prod"); len(got) != 3 {
		t.Fatalf("under RecreateInstanceOnPodRestart the member must not be refilled pod by pod, got %v", got)
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("the short gang must stay Ready for the restart pass, got %+v", s)
	}
}

// A gang whose repair is in flight is its repair's whatever its pods
// report: the fresh scope opens no Create over a Restarting row on the
// target, short of a member or not.
//
// Cells: instance/Restart/Drain/pod.deleted[source]/before
func TestCreateFreshIndices_LeavesARestartingGangToItsRepair(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	target := fixtureRevision(t, isvc)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: target.Name,
		Operation: &v1beta1.InstanceOperation{ID: "restart-0", Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod lost"},
	})
	c := newFakeClient(t, isvc, ir, gangPod(isvc, 0, "leader", 0, 2, true, true))
	input := buildTestInput(isvc, c, workload.ComponentEngine)

	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: c}, input, buildPlanGangEngine(workload.RestartPolicyNone), target); err != nil {
		t.Fatalf("CreateFreshIndices: %v", err)
	}

	if got := podNamesIn(t, c, "prod"); len(got) != 1 {
		t.Fatalf("the repair owns the gang's pod set; the fresh scope must create nothing, got %v", got)
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("the Restarting row must be left to its repair, got %+v", s)
	}
}

// A pause withholds every new operation, a member refill among them: the
// paused scope finishes the creates already committed and leaves a short
// gang on the target as it is until the operator resumes.
//
// Cells: instance/Ready/pod.deleted[source]/before
func TestCreateCommittedIndices_LeavesAShortGangUnderThePause(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	target := fixtureRevision(t, isvc)
	ir := seedInstanceStatuses(isvc, v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target.Name})
	c := newFakeClient(t, isvc, ir, gangPod(isvc, 0, "leader", 0, 2, true, true))
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyNone)
	plan.Paused = true

	if _, err := ops.CreateCommittedIndices(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("CreateCommittedIndices: %v", err)
	}

	if got := podNamesIn(t, c, "prod"); len(got) != 1 {
		t.Fatalf("a pause withholds the refill; the paused scope must create nothing, got %v", got)
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("the short gang must stay Ready under the pause, got %+v", s)
	}
}

// The first instance still serves the previous version while the second waits for its first successful start.
func createAfterFirstAttemptLost(t *testing.T, stopped, held bool) (*v1beta1.OMENativeInstanceStatus, *appsv1.ControllerRevision, []corev1.Pod) {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("example-model", "namespace-a", 2)
	target := fixtureRevision(t, isvc)
	peer := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 3, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: isvc.Name + "-engine-prior",
	}
	failed := v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 2, Phase: v1beta1.OMENativeInstanceFailed}
	if stopped {
		failed.Operation = &v1beta1.InstanceOperation{
			ID: "update-1", Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: target.Name,
		}
	}
	peerPod := promotablePodForInstance(isvc, 0)
	peerPod.Labels[query.LabelRevisionHash] = "prior"
	peerPod.Labels[query.LabelInstanceIncarnation] = "3"
	peerPod.Status.Phase = corev1.PodRunning
	peerPod.Spec.Containers[0].Image = "registry.example.com/runtime:prior"
	c := newFakeClient(t, isvc, seedInstanceStatuses(isvc, peer, failed), peerPod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	if held {
		input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}
	}
	plan := buildPlanSinglePodEngine(2)
	plan.Instances[0].Incarnation = peer.Incarnation
	plan.Instances[1].Incarnation = failed.Incarnation
	if _, err := ops.CreateFreshIndices(t.Context(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatal(err)
	}
	if got := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); !reflect.DeepEqual(got, &peer) {
		t.Fatalf("serving peer changed: got %+v, want %+v", got, peer)
	}
	pods := &corev1.PodList{}
	if err := c.List(t.Context(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatal(err)
	}
	foundPeer := false
	for _, pod := range pods.Items {
		if pod.UID == peerPod.UID && pod.Name == peerPod.Name && pod.Labels[query.LabelRevisionHash] == "prior" &&
			query.PodSetReadyAndServing([]*corev1.Pod{&pod}, 1) {
			foundPeer = true
		}
	}
	if !foundPeer {
		t.Fatal("the original serving pod of instance 0 is missing")
	}
	row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 1)
	if row == nil || row.Incarnation != failed.Incarnation || row.RunningRevision != "" {
		t.Fatalf("expected instance 1 to keep its attempt number and have no running revision, got %+v", row)
	}
	return row, target, pods.Items
}

func TestCreateFreshIndices_RebuildsAFailedRowThatRecordsNoRunningRevision(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stopped bool
	}{{"first attempt", false}, {"stopped update", true}} {
		t.Run(tc.name, func(t *testing.T) {
			row, target, pods := createAfterFirstAttemptLost(t, tc.stopped, false)
			if row.Phase != v1beta1.OMENativeInstanceCreating || row.Operation == nil ||
				row.Operation.Type != v1beta1.InstanceOperationCreate || row.Operation.TargetRevision != target.Name {
				t.Fatalf("expected a create on %s, got %+v", target.Name, row)
			}
			if len(pods) != 2 {
				t.Fatalf("expected the serving pod and one replacement, got %d pods", len(pods))
			}
			for _, pod := range pods {
				if pod.Name != "example-model-engine-1-default-0" {
					continue
				}
				if pod.Labels[query.LabelRevisionHash] != testRevisionHash || pod.Labels[query.LabelInstanceIncarnation] != "2" {
					t.Fatalf("replacement has the wrong revision or attempt number in its labels: %v", pod.Labels)
				}
				if want := fixtureTemplate().Containers[0].Image; len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != want {
					t.Fatalf("replacement must run %s, got containers %v", want, pod.Spec.Containers)
				}
				return
			}
			t.Fatal("instance 1 has no replacement pod")
		})
	}
}

func TestCreateFreshIndices_FailedRowWithNoRunningRevisionWaitsOnAHeldRecord(t *testing.T) {
	row, _, pods := createAfterFirstAttemptLost(t, false, true)
	if row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Fatalf("the retry is held, expected instance 1 to stay Failed, got %+v", row)
	}
	if len(pods) != 1 || pods[0].Name != "example-model-engine-0-default-0" {
		t.Fatalf("the serving peer should have the only pod, got %v", pods)
	}
}

func TestCreateFreshIndices_OneStartPerRevisionRetry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       workload.RetryBlockState
		want        int
		servedIndex int32
	}{
		{name: "no retry record", want: 2},
		{name: "the retry is due", state: workload.RetryBlockBackoff, want: 1},
		{name: "the authorized attempt is gone", state: workload.RetryBlockRetryInProgress, want: 1},
		{name: "due retry after instance 1 served", state: workload.RetryBlockBackoff, want: 1, servedIndex: 1},
		{name: "due retry after instance 2 served", state: workload.RetryBlockBackoff, want: 1, servedIndex: 2},
		{name: "lost retry after instance 1 served", state: workload.RetryBlockRetryInProgress, want: 1, servedIndex: 1},
		{name: "lost retry after instance 2 served", state: workload.RetryBlockRetryInProgress, want: 1, servedIndex: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("example-model", "namespace-a", 3)
			revision := fixtureRevision(t, isvc)
			peer := v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: isvc.Name + "-engine-prior"}
			first := v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed}
			second := first
			second.Index = 2
			switch tc.servedIndex {
			case first.Index:
				first.RunningRevision = revision.Name
			case second.Index:
				second.RunningRevision = revision.Name
			}
			peerPod := promotablePodForInstance(isvc, 0)
			peerPod.Labels[query.LabelRevisionHash] = "prior"
			c := newFakeClient(t, isvc, seedInstanceStatuses(isvc, peer, first, second), peerPod)
			input := buildTestInput(isvc, c, workload.ComponentEngine)
			if tc.state != "" {
				due := metav1.NewTime(input.Now())
				input.ObservedState.RetryBlocks = []workload.RetryBlock{{
					TargetRevision: revision.Name, State: tc.state, NextRetryAt: &due, AttemptsStarted: 1,
				}}
			}
			if _, err := ops.CreateFreshIndices(t.Context(), workload.Deps{Client: c}, input, buildPlanSinglePodEngine(3), revision); err != nil {
				t.Fatal(err)
			}
			pods := &corev1.PodList{}
			if err := c.List(t.Context(), pods, client.InNamespace(isvc.Namespace)); err != nil {
				t.Fatal(err)
			}
			opened := 0
			for _, idx := range []int32{1, 2} {
				row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, idx)
				if row != nil && row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationCreate && row.Operation.TargetRevision == revision.Name {
					opened++
				}
			}
			if opened != tc.want || len(pods.Items) != 1+tc.want {
				t.Errorf("two failed instances requested a start: opened %d creates, found %d pods including the peer, want %d creates and %d pods", opened, len(pods.Items), tc.want, 1+tc.want)
			}
		})
	}
}

// A failed instance kept on its revision can become ready again when its pods recover.

// heldRowPriorRevision is the revision the held Instance of these pictures
// ran before the push, the one its row still records.
const heldRowPriorRevision = "llama-70b-engine-priorrev"

// heldRowWorld is the picture every test of this file starts from: a roll
// to a new revision with Instance 1 Ready on it, and Instance 0 Failed with
// no operation on the revision it ran before, a rebuild of it having run
// past its deadline, with its pod running, its containers ready and no
// serving gate. With held set, the roll's partition holds Instance 0 on
// that revision; without it the roll may take the Instance.
type heldRowWorld struct {
	t      *testing.T
	isvc   *v1beta1.InferenceService
	c      client.Client
	target *appsv1.ControllerRevision
	plan   workload.ComponentPlan
	held   bool
	blocks []workload.RetryBlock
	// keptTarget, when set, is the target the held row still records: the
	// shape of a surge source whose attempt toward the roll failed.
	keptTarget string
}

func newHeldRowWorld(t *testing.T, held bool, pods ...*corev1.Pod) *heldRowWorld {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-" + testRevisionHash, Namespace: "prod"},
	}
	ir := seedInstanceStatuses(isvc,
		v1beta1.OMENativeInstanceStatus{
			Index: 0, Incarnation: 1,
			Phase:           v1beta1.OMENativeInstanceFailed,
			RunningRevision: heldRowPriorRevision,
			LastFailure:     &v1beta1.InstanceTermination{PodName: "llama-70b-engine-0-default-0", Reason: "DeadlineExceeded", Time: metav1.Now()},
		},
		v1beta1.OMENativeInstanceStatus{
			Index: 1, Incarnation: 1,
			Phase:           v1beta1.OMENativeInstanceReady,
			RunningRevision: target.Name,
		},
	)
	objs := []client.Object{isvc, ir, promotablePodForInstance(isvc, 1)}
	for _, pod := range pods {
		objs = append(objs, pod)
	}
	return &heldRowWorld{t: t, isvc: isvc, c: newFakeClient(t, objs...), target: target, plan: buildPlanSinglePodEngine(2), held: held}
}

// heldRowPod is Instance 0's pod on the revision the row records, running
// with its containers ready and no serving gate.
func heldRowPod(isvc *v1beta1.InferenceService, revision string) *corev1.Pod {
	pod := podForInstance(isvc, 0, true /* containers ready */, false /* serving */)
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(revision)
	return pod
}

func (w *heldRowWorld) input() workload.ReconcileInput {
	input := buildTestInput(w.isvc, w.c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = w.target.Name
	input.ObservedState.RetryBlocks = w.blocks
	if w.keptTarget != "" {
		input.ObservedState.Instance(0).TargetRevision = w.keptTarget
	}
	if w.held {
		input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](1)}
	}
	return input
}

// pass runs the Create pass at the fresh scope, or the full one.
func (w *heldRowWorld) pass(fresh bool) {
	w.t.Helper()
	var err error
	if fresh {
		_, err = ops.CreateFreshIndices(context.Background(), workload.Deps{Client: w.c}, w.input(), w.plan, w.target)
	} else {
		_, err = ops.Create(context.Background(), workload.Deps{Client: w.c}, w.input(), w.plan, w.target)
	}
	if err != nil {
		w.t.Fatalf("Create pass: %v", err)
	}
}

func (w *heldRowWorld) podServing(name string) bool {
	w.t.Helper()
	got := &corev1.Pod{}
	if err := w.c.Get(context.Background(), client.ObjectKey{Namespace: w.isvc.Namespace, Name: name}, got); err != nil {
		w.t.Fatalf("get pod %s: %v", name, err)
	}
	return podreadiness.IsServing(got)
}

func (w *heldRowWorld) row(idx int32) *v1beta1.OMENativeInstanceStatus {
	return findInstanceStatusOnIR(w.c, w.isvc, workload.ComponentEngine, idx)
}

// requireReproved walks the held re-prove through two passes at the given
// scope: the first writes the serving gate on the running pod and leaves
// the row Failed for the kubelet to fold the gate into PodReady; the
// second, once it has, returns the row to Ready on the revision it
// records, and leaves the Ready peer on the target as it was.
func (w *heldRowWorld) requireReproved(fresh bool) {
	w.t.Helper()
	pod := heldRowPod(w.isvc, heldRowPriorRevision)
	w.pass(fresh)
	if !w.podServing(pod.Name) {
		w.t.Fatalf("the held row's running pod must get the serving gate")
	}
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		w.t.Fatalf("the row waits Failed for the kubelet to fold the gate into PodReady, got %+v", s)
	}
	makeNewPodReady(w.t, w.c, w.isvc.Namespace, pod.Name, 1)
	w.pass(fresh)
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil || s.RunningRevision != heldRowPriorRevision {
		w.t.Fatalf("the held row must return to Ready on the revision it runs, got %+v", s)
	}
	if peer := w.row(1); peer == nil || peer.Phase != v1beta1.OMENativeInstanceReady || peer.Operation != nil || peer.RunningRevision != w.target.Name {
		w.t.Fatalf("the Ready peer on the target must be left as it was, got %+v", peer)
	}
}

// A Failed row the roll's partition holds, off the target and with no
// operation, is the fresh scope's as a held podless row is: the roll never
// takes a held Instance, so nothing else returns it to service. Once every
// pod of its set runs at the revision it records, the pass writes the
// serving gate, and promotes the row Ready on that revision when the
// kubelet folds the gate into PodReady; the Ready peer on the target is
// left as it was.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.ready[source]/before, instance/Failed/spec.partition/before
func TestCreateFreshIndices_ReprovesAFailedRowTheRollHoldsOnceItsSetRuns(t *testing.T) {
	w := newHeldRowWorld(t, true)
	w.c.Create(context.Background(), heldRowPod(w.isvc, heldRowPriorRevision)) //nolint:errcheck // the fake client refuses nothing here
	w.requireReproved(true)
}

// The full Create pass, the scope a pass with no update under way runs,
// proves the same held row on the revision it records.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.ready[source]/before
func TestCreate_ReprovesAFailedRowTheRollHoldsOnceItsSetRuns(t *testing.T) {
	w := newHeldRowWorld(t, true)
	w.c.Create(context.Background(), heldRowPod(w.isvc, heldRowPriorRevision)) //nolint:errcheck // the fake client refuses nothing here
	w.requireReproved(false)
}

// The same Failed row with no partition holding it stays the roll's: the
// roll may take it this pass, and a second owner would race the Update it
// writes. The fresh scope leaves the row and its pod untouched, pass after
// pass.
func TestCreateFreshIndices_LeavesAFailedRowTheRollMayTakeToTheRoll(t *testing.T) {
	w := newHeldRowWorld(t, false)
	pod := heldRowPod(w.isvc, heldRowPriorRevision)
	w.c.Create(context.Background(), pod) //nolint:errcheck // the fake client refuses nothing here
	for pass := 0; pass < 2; pass++ {
		w.pass(true)
		if w.podServing(pod.Name) {
			t.Fatalf("pass %d: a Failed row the roll may take is the roll's; the Create pass must not gate its pod", pass)
		}
		if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil || s.RunningRevision != heldRowPriorRevision {
			t.Fatalf("pass %d: the row must stay Failed with no operation for the roll, got %+v", pass, s)
		}
	}
}

// A held row is proved on the revision it records only when that
// revision's retry record admits a start: a backoff still running or a Held
// record holds the gate write back, and a backoff that is due admits it.
func TestCreateFreshIndices_HeldReproveWaitsForTheRecordOfItsRevision(t *testing.T) {
	cases := []struct {
		name  string
		block workload.RetryBlock
		gated bool
	}{
		{"a backoff still running holds the gate back", workload.RetryBlock{TargetRevision: heldRowPriorRevision, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: ptr.To(metav1.NewTime(time.Now().Add(time.Hour)))}, false},
		{"a Held record holds the gate back", workload.RetryBlock{TargetRevision: heldRowPriorRevision, State: workload.RetryBlockHeld, AttemptsStarted: 3}, false},
		{"a backoff that is due admits the gate", workload.RetryBlock{TargetRevision: heldRowPriorRevision, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: ptr.To(metav1.NewTime(time.Now().Add(-time.Minute)))}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newHeldRowWorld(t, true)
			w.blocks = []workload.RetryBlock{tc.block}
			pod := heldRowPod(w.isvc, heldRowPriorRevision)
			w.c.Create(context.Background(), pod) //nolint:errcheck // the fake client refuses nothing here
			w.pass(true)
			if got := w.podServing(pod.Name); got != tc.gated {
				t.Fatalf("serving gate written: got %v want %v", got, tc.gated)
			}
			if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
				t.Fatalf("the row stays Failed until the kubelet folds the gate into PodReady, got %+v", s)
			}
		})
	}
}

// A held row whose pod at its active ordinal carries another revision than
// the one the row records is not proved: such a pod is the replacement of
// an attempt the roll made toward its target, which the partition keeps
// from starting again, and the row keeps the failure that names it.
// TestCreateFreshIndices_HeldRowKeepingATargetTowardTheRollIsTheRolls: a
// held Failed row that still records a target toward the roll is a surge
// source whose attempt failed with its replacement standing. The roll
// holds on it under the RetryBlock gate and names the exits, so neither
// scope of the Create pass gates its serving source or moves the row.
//
// Cells: instance/Failed/spec.partition/before, instance/Failed/pod.containersReady[source]/before
func TestCreateFreshIndices_HeldRowKeepingATargetTowardTheRollIsTheRolls(t *testing.T) {
	w := newHeldRowWorld(t, true)
	w.keptTarget = w.target.Name
	pod := heldRowPod(w.isvc, heldRowPriorRevision)
	w.c.Create(context.Background(), pod) //nolint:errcheck // the fake client refuses nothing here
	w.pass(true)
	w.pass(false)
	if w.podServing(pod.Name) {
		t.Fatalf("a held row keeping a target toward the roll is the roll's; its pod must not be gated")
	}
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil || s.RunningRevision != heldRowPriorRevision {
		t.Fatalf("the row must stay Failed with no operation, got %+v", s)
	}
}

func TestCreateFreshIndices_HeldRowWithAPodOfAnotherRevisionIsNotProved(t *testing.T) {
	w := newHeldRowWorld(t, true)
	pod := heldRowPod(w.isvc, w.target.Name)
	w.c.Create(context.Background(), pod) //nolint:errcheck // the fake client refuses nothing here
	w.pass(true)
	if w.podServing(pod.Name) {
		t.Fatalf("a pod of another revision than the row records must not be gated")
	}
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil || s.RunningRevision != heldRowPriorRevision {
		t.Fatalf("the row must stay Failed with no operation, got %+v", s)
	}
}

// heldGangWorld is the gang picture: two gangs of a leader and a worker,
// gang 1 Ready on the roll target and gang 0 Failed with no operation on the
// revision it ran before, held there by the roll's partition. The pods the
// test seeds for gang 0 carry that revision.
type heldGangWorld struct {
	t      *testing.T
	isvc   *v1beta1.InferenceService
	c      client.Client
	target *appsv1.ControllerRevision
	plan   workload.ComponentPlan
}

func newHeldGangWorld(t *testing.T, restart workload.RestartPolicy, gangZero func(*v1beta1.InferenceService) []*corev1.Pod) *heldGangWorld {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-" + testRevisionHash, Namespace: "prod"},
	}
	ir := seedInstanceStatuses(isvc,
		v1beta1.OMENativeInstanceStatus{
			Index: 0, Incarnation: 1,
			Phase:           v1beta1.OMENativeInstanceFailed,
			RunningRevision: heldRowPriorRevision,
			LastFailure:     &v1beta1.InstanceTermination{PodName: "llama-70b-engine-0-leader-0", Reason: "DeadlineExceeded", Time: metav1.Now()},
		},
		v1beta1.OMENativeInstanceStatus{
			Index: 1, Incarnation: 1,
			Phase:           v1beta1.OMENativeInstanceReady,
			RunningRevision: target.Name,
		},
	)
	// A refill renders the template of the revision the gang records, so
	// the stored revision is seeded for the pass to read.
	prior := storedRevision(t, isvc, heldRowPriorRevision, fixtureTemplate(), fixtureTemplate())
	objs := []client.Object{isvc, ir, prior,
		gangPod(isvc, 1, "leader", 0, 1, true, true), gangPod(isvc, 1, "worker", 0, 1, true, true)}
	for _, pod := range gangZero(isvc) {
		pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(heldRowPriorRevision)
		objs = append(objs, pod)
	}
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		Replicas:             2,
		RestartPolicy:        restart,
		InstanceReadyTimeout: 30 * time.Minute,
		Instances: []workload.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}},
		},
	}
	return &heldGangWorld{t: t, isvc: isvc, c: newFakeClient(t, objs...), target: target, plan: plan}
}

func (w *heldGangWorld) pass() {
	w.t.Helper()
	input := buildTestInput(w.isvc, w.c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = w.target.Name
	input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](1)}
	if _, err := ops.CreateFreshIndices(context.Background(), workload.Deps{Client: w.c}, input, w.plan, w.target); err != nil {
		w.t.Fatalf("CreateFreshIndices: %v", err)
	}
}

func (w *heldGangWorld) pods(idx int32) []corev1.Pod {
	w.t.Helper()
	list := &corev1.PodList{}
	if err := w.c.List(context.Background(), list, client.InNamespace(w.isvc.Namespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	out := make([]corev1.Pod, 0, 2)
	for _, pod := range list.Items {
		if pod.Labels[query.LabelInstanceIdx] == strconv.Itoa(int(idx)) {
			out = append(out, pod)
		}
	}
	return out
}

func (w *heldGangWorld) row(idx int32) *v1beta1.OMENativeInstanceStatus {
	return findInstanceStatusOnIR(w.c, w.isvc, workload.ComponentEngine, idx)
}

// A held gang whose every member runs again at the revision it records is
// proved the way a single pod is: the gate on both pods first, then Ready
// on that revision once the kubelet folds the gate into PodReady.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.ready[source]/before
func TestCreateFreshIndices_ReprovesAHeldGangOnceEveryMemberRuns(t *testing.T) {
	w := newHeldGangWorld(t, workload.RestartPolicyNone, func(isvc *v1beta1.InferenceService) []*corev1.Pod {
		return []*corev1.Pod{gangPod(isvc, 0, "leader", 0, 1, true, false), gangPod(isvc, 0, "worker", 0, 1, true, false)}
	})
	w.pass()
	for _, pod := range w.pods(0) {
		if !podreadiness.IsServing(&pod) {
			t.Fatalf("every member of the held gang must get the serving gate; %s has none", pod.Name)
		}
		makeNewPodReady(t, w.c, w.isvc.Namespace, pod.Name, 1)
	}
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Fatalf("the row waits Failed for the kubelet to fold the gate into PodReady, got %+v", s)
	}
	w.pass()
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil || s.RunningRevision != heldRowPriorRevision {
		t.Fatalf("the held gang must return to Ready on the revision it runs, got %+v", s)
	}
}

// A held gang short of a member under restart policy None is refilled by
// the fresh scope at the revision it records: the pass opens a Create for
// the gap and the new member carries that revision, not the roll target.
//
// Cells: instance/Failed/spec.partition/before
func TestCreateFreshIndices_RefillsAHeldGangShortOfAMemberOnItsRevision(t *testing.T) {
	w := newHeldGangWorld(t, workload.RestartPolicyNone, func(isvc *v1beta1.InferenceService) []*corev1.Pod {
		return []*corev1.Pod{gangPod(isvc, 0, "leader", 0, 1, true, true)}
	})
	w.pass()
	s := w.row(0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceCreating || s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationCreate || s.Operation.TargetRevision != heldRowPriorRevision {
		t.Fatalf("the fresh scope must open a Create for the gap at the revision the held gang records, got %+v", s)
	}
	// The attempt is recorded ahead of its first create; the pass that
	// reads the record back creates the member.
	w.pass()
	pods := w.pods(0)
	if len(pods) != 2 {
		t.Fatalf("the missing member must be created; got %d pod(s) of gang 0; row %+v", len(pods), w.row(0))
	}
	for _, pod := range pods {
		if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionHashFromControllerRevisionName(heldRowPriorRevision) {
			t.Fatalf("%s must carry the revision the held gang records, got hash %q", pod.Name, got)
		}
	}
}

// Under RecreateInstanceOnPodRestart a gang short of a member is the restart
// pass's, which rebuilds it whole; the Create pass defers to it and writes
// nothing for the held gang.
func TestCreateFreshIndices_LeavesAHeldGangShortOfAMemberToTheRestartPassUnderRecreateOnRestart(t *testing.T) {
	w := newHeldGangWorld(t, workload.RestartPolicyRecreateInstance, func(isvc *v1beta1.InferenceService) []*corev1.Pod {
		return []*corev1.Pod{gangPod(isvc, 0, "leader", 0, 1, true, true)}
	})
	w.pass()
	if s := w.row(0); s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Fatalf("the Create pass must leave the short gang to the restart pass, got %+v", s)
	}
	if pods := w.pods(0); len(pods) != 1 {
		t.Fatalf("the Create pass must create no member of a gang the restart pass rebuilds; got %d pod(s)", len(pods))
	}
}

package workload_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TestReconcile_UpdateGateNil_AllowsAll asserts the dispatcher treats
// a nil UpdateGate as always-allowed — workload-side unit tests and
// the IR adapter (which doesn't wire coordination gates) rely on this.
// One Instance serves an earlier revision and the plan rolls it to the
// target, so the start is the gate's to allow: the pass records the
// Instance's update and ends without error.
func TestReconcile_UpdateGateNil_AllowsAll(t *testing.T) {
	in := minimalInput(t)
	in.UpdateGate = nil
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev"},
	}
	rolled := false
	in.MutateInstance = func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
		s := in.ObservedState.InstanceStatuses[0]
		if mutate(&s) && s.Operation != nil && s.Operation.Type == types.InstanceOperationUpdate {
			rolled = true
		}
		return nil
	}
	pod := testfixture.PodForInstance(in.OwnerObject.(*v1beta1.InferenceService), 0, true, true)
	pod.Labels[query.LabelRevisionHash] = "priorrev"
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pod).Build()
	deps := types.Deps{Client: c, Expectations: types.NewExpectations()}
	target := desiredRevisionForTest(t, c, in)
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod}

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !rolled {
		t.Fatal("a nil gate must let the roll start; no update was recorded on the Instance")
	}
}

// TestReconcile_UpdateRan_RequeuesAndSkipsCreate pins the
// bump-during-bump dispatch rule: when ANY Update.call fires in the per-
// Instance loop (even one returning done=true), the dispatcher MUST
// return Requeue WITHOUT running the Create pass. The Create pass
// reads ObservedState (a snapshot) which is stale wrt the mutations
// the Update calls just committed; running Create on stale state
// corrupts RunningRevision (Create promotes pods to target.Name even
// when the pods are on a different revision) and creates duplicate
// pods (Create's scale-up reads the pre-promote ActiveOrdinal and
// thinks the canonical slot is missing).
//
// We exercise the path by seeding an Instance with Phase=Updating —
// DetectUpdateTrigger returns true on this phase, so Update fires —
// and asserting the dispatcher returns Requeue. The minimal stub
// MutateInstance keeps the test focused on the dispatcher contract
// (not on per-op behavior); the surge/recreate state machines have
// their own per-op tests.
func TestReconcile_UpdateRan_RequeuesAndSkipsCreate(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// Phase=Updating triggers DetectUpdateTrigger → true regardless
		// of RunningRevision; the dispatcher MUST call Update.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev"},
	}
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain}
	// Provide a non-nil target so the Update loop is even considered.
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		// Update can error if its per-op machine refuses (e.g., InPlaceOnly
		// + ineligible diff). For this dispatch-shape test we only care
		// about the Requeue contract; ignore op-level errors and only
		// assert when the dispatcher returns nil-error.
		t.Logf("Reconcile op error (expected for dispatch-shape test): %v", err)
	}
	// The load-bearing assertion: dispatcher returned Requeue=true (or
	// RequeueAfter > 0) — Create did NOT run. A dispatcher that fell
	// through to Create would return Create's result (possibly
	// Requeue=false).
	if !result.Requeue && result.RequeueAfter == 0 {
		t.Errorf("dispatcher must Requeue when any Update fired; got %+v", result)
	}
}

// TestReconcile_ScaleUpDuringUpdate_CreatesFreshIndices pins scale-out
// during a rollout: with instance-0 mid-update (Phase=
// Updating) and the plan asking for indices [0,1,2], the dispatcher must
// materialize the brand-new (surge-free) indices 1 and 2 THIS reconcile
// — not starve them behind the in-flight rollout on index 0 — then
// requeue. Index 0's status must remain Updating: the full Create-pass
// promote does not run on it (CreateFreshIndices skips non-surge-free
// indices, and the gated full Create pass at the bottom is bypassed).
func TestReconcile_ScaleUpDuringUpdate_CreatesFreshIndices(t *testing.T) {
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	// Index 0's InstanceStatus on IR.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "llama-70b-engine"},
		Status: v1beta1.InferenceReplicaStatus{
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{
				Index:           0,
				Incarnation:     1,
				Phase:           v1beta1.OMENativeInstanceUpdating,
				RunningRevision: "llama-70b-engine-priorrev",
			}},
		},
	}
	// Index 0's existing in-flight pod, so the Update pass operates on a
	// real pod and the fresh-pass create can't accidentally collide.
	pod0 := enginePod(isvc.Name, isvc.Namespace, 0)
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod0).Build()
	// The test owns its expectations store: the process-wide default is
	// shared with every other test in the package, and a create another
	// test expected for the same owner would hold this one's fresh
	// indices back.
	deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev"},
	}
	in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
	// Plan asks for 3 single-pod instances. Index 0 is mid-update; 1,2 brand-new.
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  3,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain},
	}
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Dispatcher must requeue (index 0 still updating) — it must NOT
	// return Create's steady-state zero result.
	if !result.Requeue && result.RequeueAfter == 0 {
		t.Errorf("dispatcher must requeue while index 0 updates; got %+v", result)
	}

	// Load-bearing: the brand-new indices were materialized THIS reconcile.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	if !got["llama-70b-engine-1-default-0"] {
		t.Errorf("fresh index 1 must be created during the in-flight rollout; got %v", got)
	}
	if !got["llama-70b-engine-2-default-0"] {
		t.Errorf("fresh index 2 must be created during the in-flight rollout; got %v", got)
	}

	// Index 0's status must still be Updating — the full Create promote
	// did not run on it.
	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
		t.Fatalf("get isvc: %v", err)
	}
	s0 := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, 0)
	if s0 == nil || s0.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("index 0 must remain Phase=Updating (Create promote must not run on it); got %+v", s0)
	}
}

// TestHeldByPartition pins the partition count predicate: a hold
// candidate is held iff its rank in the candidate order is below a
// positive partition (PartitionHeldIndices owns candidate membership).
// A nil partition or partition<=0 holds nothing.
func TestHeldByPartition(t *testing.T) {
	part := func(n int32) *int32 { return &n }
	cases := []struct {
		name      string
		partition *int32
		rank      int32
		held      bool
	}{
		{"nil Partition", nil, 0, false},
		{"Partition=0 holds nothing", part(0), 0, false},
		{"Partition=2 holds rank 0", part(2), 0, true},
		{"Partition=2 holds rank 1", part(2), 1, true},
		{"Partition=2 rolls rank 2", part(2), 2, false},
		{"Partition=2 rolls rank 3", part(2), 3, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := query.HeldByPartition(tc.partition, tc.rank); got != tc.held {
				t.Errorf("HeldByPartition(rank=%d) = %v, want %v", tc.rank, got, tc.held)
			}
		})
	}
}

// TestEffectivePartition pins the source precedence of the partition
// hold: the projected pacing partition wins whenever it is set — an
// explicit 0 releases every Instance even over a user partition — and
// only a nil pacing partition defers to the user's RollingUpdate.
func TestEffectivePartition(t *testing.T) {
	part := func(n int32) *int32 { return &n }
	cases := []struct {
		name   string
		pacing *types.WorkloadPacing
		ru     *types.RollingUpdate
		want   *int32
	}{
		{"neither set", nil, nil, nil},
		{"user partition only", nil, &types.RollingUpdate{Partition: part(2)}, part(2)},
		{"pacing partition only", &types.WorkloadPacing{Partition: part(3)}, nil, part(3)},
		{"pacing wins over user", &types.WorkloadPacing{Partition: part(3)}, &types.RollingUpdate{Partition: part(2)}, part(3)},
		{"pacing 0 releases over user", &types.WorkloadPacing{Partition: part(0)}, &types.RollingUpdate{Partition: part(2)}, part(0)},
		{"pacing block without partition defers", &types.WorkloadPacing{}, &types.RollingUpdate{Partition: part(2)}, part(2)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := workloadops.EffectivePartition(tc.pacing, tc.ru)
			switch {
			case got == nil && tc.want == nil:
			case got == nil || tc.want == nil || *got != *tc.want:
				t.Errorf("EffectivePartition = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestReconcile_NoBudget_NoGate pins the raw uncapped dispatcher
// contract: with UpdateGate nil and a nil per-Component RollingUpdate
// (both PerComponentMax{Surge,Unavailable}Budget resolve to
// BudgetNoLimit), NOTHING throttles how many Instances start a fresh
// update in ONE pass. Seed 8 Ready Instances all on a prior revision and
// the dispatcher starts a fresh surge on ALL 8 in a single reconcile.
//
// This is the raw dispatch shape. In a cluster the per-Component
// RollingUpdate is inherited from the ServingRuntime or the configured
// cluster default, so PerComponentMax*Budget != -1 and the loop's
// projected-vs-budget check caps fresh starts per pass. With neither
// (nil RollingUpdate here) the dispatcher is uncapped by design — the
// group-level UpdateGate is the only other layer, and it is nil too. The
// test asserts that uncapped contract so a change that silently re-caps
// (or fails to dispatch) the raw path is caught.
func TestReconcile_NoBudget_NoGate(t *testing.T) {
	const replicas = int32(8)

	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	// No UpdateGate: the cross-Component coordination layer is out of the
	// loop, matching the IR adapter and webhook-bypassed shape.
	in.UpdateGate = nil
	in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)

	// 8 Ready Instances, all on a prior revision → DetectUpdateTrigger's
	// cheap RunningRevision != target.Name fast-path fires for every one,
	// and startingFresh is true (Phase != Updating).
	observed := make([]types.InstanceStatus, 0, replicas)
	instances := make([]types.InstancePlan, 0, replicas)
	for i := int32(0); i < replicas; i++ {
		observed = append(observed, types.InstanceStatus{
			Index: i, Incarnation: 1, Phase: types.InstancePhaseReady,
			RunningRevision: "llama-70b-engine-priorrev",
		})
		instances = append(instances, types.InstancePlan{
			Index: i, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}},
		})
	}
	in.ObservedState.InstanceStatuses = observed

	// SurgeThenDrain + nil RollingUpdate → BudgetNoLimit on both layers.
	plan := types.ComponentPlan{
		Component:      types.ComponentEngine,
		Replicas:       replicas,
		Instances:      instances,
		UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain},
	}
	// Sanity-check the premise: both per-Component budgets are uncapped.
	if got := escalation.PerComponentMaxSurgeBudget(plan.UpdateStrategy.RollingUpdate, replicas); got != escalation.BudgetNoLimit {
		t.Fatalf("premise: MaxSurge budget must be BudgetNoLimit for nil RollingUpdate, got %d", got)
	}
	if got := escalation.PerComponentMaxUnavailableBudget(plan.UpdateStrategy.RollingUpdate, replicas); got != escalation.BudgetNoLimit {
		t.Fatalf("premise: MaxUnavailable budget must be BudgetNoLimit for nil RollingUpdate, got %d", got)
	}

	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Every Instance surged this pass → all done=false → requeue.
	if result.RequeueAfter == 0 {
		t.Errorf("uncapped fleet dispatch leaves all instances updating; expected requeue, got %+v", result)
	}

	// Load-bearing: count Instances that started a fresh op in ONE pass.
	// Each fresh surge stamps Phase=Updating + Operation.Step=Surge. With
	// no budget and no gate, all 8 start in this single pass.
	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
		t.Fatalf("get isvc: %v", err)
	}
	started := int32(0)
	for i := int32(0); i < replicas; i++ {
		s := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, i)
		if s != nil && s.Phase == v1beta1.OMENativeInstanceUpdating {
			started++
		}
	}
	if started != replicas {
		t.Errorf("uncapped dispatcher must start a fresh update on all %d instances in ONE pass; got %d", replicas, started)
	}
}

// TestReconcile_InPlaceMetadataUpdateProgressesWithinMaxUnavailable verifies
// that a metadata-only rollout holds its MaxUnavailable slot until a fresh
// observation promotes the current Instance, then advances to the next index.
// The runtime may report a different repository alias for the unchanged image.
func TestReconcile_InPlaceMetadataUpdateProgressesWithinMaxUnavailable(t *testing.T) {
	scheme := makeScheme(t)
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
	runningName := "llama-70b-engine-oldhash"
	targetName := "llama-70b-engine-newhash"
	runningRaw, err := json.Marshal(revision.DataPayload{
		PodSpec: spec,
		PodMeta: &metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}},
	})
	if err != nil {
		t.Fatalf("marshal running revision: %v", err)
	}
	targetRaw, err := json.Marshal(revision.DataPayload{
		PodSpec: spec,
		PodMeta: &metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}},
	})
	if err != nil {
		t.Fatalf("marshal target revision: %v", err)
	}
	running := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: runningName, Namespace: "prod"}}
	running.Data.Raw = runningRaw
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: "prod"}}
	target.Data.Raw = targetRaw

	labelsFor := func(index string) map[string]string {
		return map[string]string{
			constants.InferenceServicePodLabelKey: "llama-70b",
			constants.OMEComponentLabel:           string(types.ComponentEngine),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelInstanceIdx:                index,
			query.LabelInstanceIncarnation:        "1",
			query.LabelRunner:                     "default",
			query.LabelPodOrdinal:                 "0",
			query.LabelRevisionHash:               "oldhash",
		}
	}
	// A steady-state serving pod: kubelet has folded the satisfied serving
	// gate into PodReady, which is what the shared promote bar reads.
	readyConditions := []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
	podFor := func(index string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "llama-70b-engine-" + index + "-default-0",
				Namespace:   "prod",
				Labels:      labelsFor(index),
				Annotations: map[string]string{"release": "one"},
			},
			Spec: *spec.DeepCopy(),
			Status: corev1.PodStatus{
				Conditions:        append([]corev1.PodCondition(nil), readyConditions...),
				ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Image: "mirror.example.com/test:v1"}},
			},
		}
	}
	pod0 := podFor("0")
	pod1 := podFor("1")
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine", Namespace: "prod"},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: runningName},
			{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: runningName},
		}},
	}
	live := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithObjects(running, target, ir, pod0, pod1).
		Build()
	cached := &staleInPlacePodClient{
		Client: live,
		stale:  true,
		pods:   []*corev1.Pod{pod0.DeepCopy(), pod1.DeepCopy()},
	}
	deps := types.Deps{Client: cached, APIReader: live}
	markNotReady := false
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		InstanceReadyTimeout: 30 * time.Minute,
		UpdateStrategy: types.UpdateStrategy{
			Type: types.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &types.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: &markNotReady,
			},
			RollingUpdate: &types.RollingUpdate{MaxUnavailable: intOrStringInt(1)},
		},
	}

	inputWithStatuses := func(statuses []types.InstanceStatus) types.ReconcileInput {
		input := minimalInput(t)
		input.DesiredSpec.Replicas = 2
		input.DesiredSpec.PodSpec = spec
		input.ObservedState.InstanceStatuses = append([]types.InstanceStatus(nil), statuses...)
		isvc := input.OwnerObject.(*v1beta1.InferenceService)
		input.MutateInstance = roundTripMutateInstance(live, isvc, types.ComponentEngine)
		return input
	}
	staleStatuses := make([]types.InstanceStatus, 0, len(ir.Status.InstanceStatuses))
	for _, status := range ir.Status.InstanceStatuses {
		staleStatuses = append(staleStatuses, v1beta1convert.InstanceStatusToWorkload(status))
	}
	staleInput := func() types.ReconcileInput {
		return inputWithStatuses(staleStatuses)
	}
	inputFromAPI := func() types.ReconcileInput {
		current := &v1beta1.InferenceReplica{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(ir), current); err != nil {
			t.Fatalf("get InferenceReplica: %v", err)
		}
		statuses := make([]types.InstanceStatus, 0, len(current.Status.InstanceStatuses))
		for _, status := range current.Status.InstanceStatuses {
			statuses = append(statuses, v1beta1convert.InstanceStatusToWorkload(status))
		}
		return inputWithStatuses(statuses)
	}
	assertStatus := func(index int32, phase v1beta1.OMENativeInstancePhase, runningRevision string) {
		t.Helper()
		status := instanceStatusByIndex(live, inputFromAPI().OwnerObject.(*v1beta1.InferenceService), v1beta1.EngineComponent, index)
		if status == nil {
			t.Fatalf("instance %d status not found", index)
		}
		if status.Phase != phase || status.RunningRevision != runningRevision {
			t.Errorf("instance %d: phase=%q runningRevision=%q, want phase=%q runningRevision=%q",
				index, status.Phase, status.RunningRevision, phase, runningRevision)
		}
	}
	assertPodRevision := func(pod *corev1.Pod, annotation, hash string) {
		t.Helper()
		got := &corev1.Pod{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod %s: %v", pod.Name, err)
		}
		if got.Annotations["release"] != annotation || got.Labels[query.LabelRevisionHash] != hash {
			t.Errorf("pod %s: release=%q hash=%q, want release=%q hash=%q",
				pod.Name, got.Annotations["release"], got.Labels[query.LabelRevisionHash], annotation, hash)
		}
	}

	result, err := workload.Reconcile(context.Background(), deps, staleInput(), plan, target)
	if err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Errorf("first Reconcile requeue: got %v want %v", result.RequeueAfter, testRequeueIntervals.Operation)
	}
	assertStatus(0, v1beta1.OMENativeInstanceUpdating, runningName)
	assertStatus(1, v1beta1.OMENativeInstanceReady, runningName)
	assertPodRevision(pod0, "two", "newhash")
	assertPodRevision(pod1, "one", "oldhash")

	result, err = workload.Reconcile(context.Background(), deps, staleInput(), plan, target)
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("second Reconcile must retain a follow-up requeue, got %v", result.RequeueAfter)
	}
	assertStatus(0, v1beta1.OMENativeInstanceReady, targetName)
	assertStatus(1, v1beta1.OMENativeInstanceReady, runningName)
	assertPodRevision(pod1, "one", "oldhash")

	cached.stale = false
	if _, err := workload.Reconcile(context.Background(), deps, inputFromAPI(), plan, target); err != nil {
		t.Fatalf("third Reconcile: %v", err)
	}
	assertStatus(1, v1beta1.OMENativeInstanceUpdating, runningName)
	assertPodRevision(pod1, "two", "newhash")

	if _, err := workload.Reconcile(context.Background(), deps, inputFromAPI(), plan, target); err != nil {
		t.Fatalf("fourth Reconcile: %v", err)
	}
	assertStatus(1, v1beta1.OMENativeInstanceReady, targetName)
}

// TestReconcile_StrategyFlipMidSurge_RespectsUnavailabilityBudget pins the
// budget contract across a mid-rollout strategy change.
//
// The two per-Component budgets are accounted from InstanceOperation.Step,
// but the dispatcher chooses WHICH budget a fresh start is charged to from
// the live strategy. An Instance admitted under maxSurge and still carrying
// a surge step therefore contributes nothing to the unavailability count —
// even on the pass where the flipped strategy is about to drive it as an
// unavailable update. The dispatcher reads that as unused headroom and
// admits a fresh start on top.
//
// The invariant asserted here is mode-agnostic and holds under any fix: at
// the end of one pass, no more Instances may be driven as unavailable-mode
// updates than maxUnavailable allows, and no more as surge-mode updates
// than maxSurge allows. It does not presume whether the in-flight Instance
// keeps surging or is handed to the new mode — only that whichever happens,
// it is counted.
//
// The Instances here carry no recorded running-revision baseline, so
// InPlaceIfPossible resolves to recreate exactly as it does in production
// against an unrecorded baseline. Both flipped arms therefore drive the
// recreate drain; both are unavailable modes, which is the property the
// budget is denominated in. The genuine image-patch path is covered by the
// per-Instance tests in workload/ops.
func TestReconcile_StrategyFlipMidSurge_RespectsUnavailabilityBudget(t *testing.T) {
	const (
		maxSurge       = 1
		maxUnavailable = 1
	)
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
	}{
		{"SurgeThenDrain retained", types.UpdateStrategySurgeThenDrain},
		{"flipped to InPlaceIfPossible", types.UpdateStrategyInPlaceIfPossible},
		{"flipped to RecreatePod", types.UpdateStrategyRecreatePod},
		// InPlaceOnly is deliberately absent. These Instances carry no recorded
		// running-revision baseline, so InPlaceOnly cannot prove the diff is
		// image-only and the mode chooser errors out before the pass reaches any
		// budget decision — the row would assert nothing. Its dispatch is covered
		// by the per-Instance tests in workload/ops, which do seed a baseline.
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			deps := types.Deps{Client: c}

			in := minimalInput(t)
			in.DesiredSpec.Replicas = 4
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				// Index 0 was admitted under maxSurge on a prior wake-up and
				// still carries its surge step.
				{
					Index: 0, Incarnation: 1,
					Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev",
					Operation: &types.InstanceOperation{
						Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget",
					},
				},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			}
			// Record the mode each Instance was actually driven as, at the
			// moment its Update operation is stamped. Reading Operation after
			// the pass would miss it: with no pods in the fake client the ops
			// escalate and clear the operation before the pass returns.
			drivenAs := map[int32]string{}
			in.MutateInstance = func(_ context.Context, idx int32, fn func(*types.InstanceStatus) bool) error {
				for i := range in.ObservedState.InstanceStatuses {
					if in.ObservedState.InstanceStatuses[i].Index != idx {
						continue
					}
					s := &in.ObservedState.InstanceStatuses[i]
					_ = fn(s)
					if _, seen := drivenAs[idx]; !seen &&
						s.Operation != nil && s.Operation.Type == types.InstanceOperationUpdate {
						drivenAs[idx] = s.Operation.Step
					}
					break
				}
				return nil
			}

			instances := make([]types.InstancePlan, 4)
			for i := range instances {
				instances[i] = types.InstancePlan{
					Index: int32(i), Incarnation: 1,
					Runners: []types.RunnerPlan{{Name: "default", Size: 1}},
				}
			}
			plan := types.ComponentPlan{
				Component: types.ComponentEngine,
				Replicas:  4,
				Instances: instances,
				UpdateStrategy: types.UpdateStrategy{
					Type: tc.strategy,
					RollingUpdate: &types.RollingUpdate{
						MaxSurge:       intOrStringInt(maxSurge),
						MaxUnavailable: intOrStringInt(maxUnavailable),
					},
				},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
				// Per-op state machines can error against an empty fake client
				// (no live pods to drain). The contract under test is the
				// budget accounting, not the per-op outcome.
				t.Logf("Reconcile op error (expected against empty fake client): %v", err)
			}

			var unavailable, surging []int32
			for idx, step := range drivenAs {
				if unavailableModeStep(step) {
					unavailable = append(unavailable, idx)
					continue
				}
				surging = append(surging, idx)
			}
			slices.Sort(unavailable)
			slices.Sort(surging)

			if len(unavailable) > maxUnavailable {
				t.Errorf("%d Instances driven as unavailable-mode updates (indices %v, steps %v) against maxUnavailable=%d",
					len(unavailable), unavailable, drivenAs, maxUnavailable)
			}
			if len(surging) > maxSurge {
				t.Errorf("%d Instances driven as surge-mode updates (indices %v, steps %v) against maxSurge=%d",
					len(surging), surging, drivenAs, maxSurge)
			}
		})
	}
}

// runnerPod is enginePod for one Runner of instance idx, so a gang
// (leader + worker) can be seeded pod by pod.
func runnerPod(isvc, ns string, idx int32, runner string) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, runner, 0)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.Labels[query.LabelRunner] = runner
	return pod
}

// TestReconcile_GangInPlaceFallbackIsGatedAsRecreate pins the mechanism
// the update pass reports to the coordination gate. The gate waives its
// capacity checks for an in-place start because the patch returns the
// same pod; a gang under an in-place strategy never patches, it
// recreates, so its start must reach the gate as RecreatePod and be
// held whenever the gate would hold a recreate. A single-pod in-place
// start keeps its declared strategy. The gate here models the waiver:
// it admits an in-place mechanism and holds every other one on Ratio.
func TestReconcile_GangInPlaceFallbackIsGatedAsRecreate(t *testing.T) {
	gang := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	single := []types.RunnerPlan{{Name: "default", Size: 1}}
	cases := []struct {
		name        string
		strategy    types.UpdateStrategyType
		runners     []types.RunnerPlan
		wantConsult types.UpdateStrategyType
		wantHeld    bool
	}{
		{"gang InPlaceIfPossible is consulted as a recreate and held", types.UpdateStrategyInPlaceIfPossible, gang, types.UpdateStrategyRecreatePod, true},
		{"gang InPlaceOnly is consulted as a recreate and held", types.UpdateStrategyInPlaceOnly, gang, types.UpdateStrategyRecreatePod, true},
		{"gang RecreatePod is held", types.UpdateStrategyRecreatePod, gang, types.UpdateStrategyRecreatePod, true},
		{"single-pod InPlaceIfPossible keeps the waiver", types.UpdateStrategyInPlaceIfPossible, single, types.UpdateStrategyInPlaceIfPossible, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
			}
			in := minimalInput(t)
			// The running revision differs from the target by an image only,
			// so a single-pod start is genuinely an in-place patch.
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			objs := []client.Object{isvc, revisionWithPodSpec(t, "llama-70b-engine-priorrev", isvc.Namespace, running)}
			for _, r := range tc.runners {
				objs = append(objs, runnerPod(isvc.Name, isvc.Namespace, 0, r.Name))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
				WithObjects(objs...).Build()
			deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

			in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
			podCount := int32(len(tc.runners))
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: "llama-70b-engine-priorrev", PodCount: podCount, ServingPodCount: podCount,
			}}
			var consulted []types.UpdateStrategyType
			in.UpdateGate = func(_ int32, _ string, strategy types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				consulted = append(consulted, strategy)
				if strategy == types.UpdateStrategyInPlaceIfPossible || strategy == types.UpdateStrategyInPlaceOnly {
					return true, "", ""
				}
				return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
			}
			var hold *types.RolloutHold
			in.RecordRolloutHold = func(h *types.RolloutHold) { hold = h }

			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: tc.runners}},
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			_, err := workload.Reconcile(context.Background(), deps, in, plan, target)
			if want := []types.UpdateStrategyType{tc.wantConsult}; !slices.Equal(consulted, want) {
				t.Errorf("gate consulted with %v, want %v", consulted, want)
			}
			if !tc.wantHeld {
				// The admitted start runs its op against the fake client; the
				// op's outcome belongs to the op's own tests.
				if err != nil {
					t.Logf("op error after an admitted start: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if hold == nil || hold.Gate != types.RolloutHoldGateRatio {
				t.Errorf("RolloutHold = %+v, want the gate's Ratio hold", hold)
			}
			// A held start touches nothing: every pod of the Instance is still
			// there and none is terminating.
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != len(tc.runners) {
				t.Errorf("held start left %d pods, want %d", len(pods.Items), len(tc.runners))
			}
			for i := range pods.Items {
				if pods.Items[i].DeletionTimestamp != nil {
					t.Errorf("held start is draining %s", pods.Items[i].Name)
				}
			}
			if s := instanceStatusByIndex(c, isvc, v1beta1.EngineComponent, 0); s != nil && s.Phase != v1beta1.OMENativeInstanceReady {
				t.Errorf("held start moved the row to %s, want Ready", s.Phase)
			}
		})
	}
}

// TestReconcile_SinglePodInPlaceDiffIsGatedAsRecreate pins the mechanism a
// single-pod InPlaceIfPossible start reports to the coordination gate. The
// gate waives its capacity checks for an in-place start because the patch
// returns the same pod; a diff beyond regular-container images, or a
// running revision that is gone, resolves the start to a recreate, which
// drains the pod before anything returns, so it must reach the gate as
// RecreatePod and be held whenever the gate would hold a recreate. An
// image-only diff keeps the waiver. The gate here models the waiver: it
// admits an in-place mechanism and holds every other one on Ratio.
func TestReconcile_SinglePodInPlaceDiffIsGatedAsRecreate(t *testing.T) {
	const runningName = "llama-70b-engine-priorrev"
	cases := []struct {
		name        string
		running     func(target *corev1.PodSpec) *corev1.PodSpec // nil: the revision is gone
		wantConsult types.UpdateStrategyType
		wantHeld    bool
	}{
		{"image-only diff keeps the waiver", func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Image = "test:v0"
			return running
		}, types.UpdateStrategyInPlaceIfPossible, false},
		{"diff beyond images is consulted as a recreate and held", func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Env = []corev1.EnvVar{{Name: "MODE", Value: "batch"}}
			return running
		}, types.UpdateStrategyRecreatePod, true},
		{"gone running revision is consulted as a recreate and held", nil, types.UpdateStrategyRecreatePod, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
			}
			in := minimalInput(t)
			objs := []client.Object{isvc, enginePod(isvc.Name, isvc.Namespace, 0)}
			if tc.running != nil {
				objs = append(objs, revisionWithPodSpec(t, runningName, isvc.Namespace, tc.running(in.DesiredSpec.PodSpec)))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
				WithObjects(objs...).Build()
			deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

			in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: runningName, PodCount: 1, ServingPodCount: 1,
			}}
			var consulted []types.UpdateStrategyType
			in.UpdateGate = func(_ int32, _ string, strategy types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				consulted = append(consulted, strategy)
				if strategy == types.UpdateStrategyInPlaceIfPossible || strategy == types.UpdateStrategyInPlaceOnly {
					return true, "", ""
				}
				return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
			}
			var hold *types.RolloutHold
			in.RecordRolloutHold = func(h *types.RolloutHold) { hold = h }

			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}}},
				UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategyInPlaceIfPossible},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			_, err := workload.Reconcile(context.Background(), deps, in, plan, target)
			if want := []types.UpdateStrategyType{tc.wantConsult}; !slices.Equal(consulted, want) {
				t.Errorf("gate consulted with %v, want %v", consulted, want)
			}
			if !tc.wantHeld {
				// The admitted start runs its op against the fake client; the
				// op's outcome belongs to the op's own tests.
				if err != nil {
					t.Logf("op error after an admitted start: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if hold == nil || hold.Gate != types.RolloutHoldGateRatio {
				t.Errorf("RolloutHold = %+v, want the gate's Ratio hold", hold)
			}
			// A held start touches nothing: the pod is still there, not
			// terminating, and the row is still Ready.
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != 1 {
				t.Errorf("held start left %d pods, want 1", len(pods.Items))
			}
			for i := range pods.Items {
				if pods.Items[i].DeletionTimestamp != nil {
					t.Errorf("held start is draining %s", pods.Items[i].Name)
				}
			}
			if s := instanceStatusByIndex(c, isvc, v1beta1.EngineComponent, 0); s != nil && s.Phase != v1beta1.OMENativeInstanceReady {
				t.Errorf("held start moved the row to %s, want Ready", s.Phase)
			}
		})
	}
}

// inPlaceOnlyHarness converges replicas single-pod Instances on v1 under
// InPlaceOnly with the given unavailability budget and restart policy,
// with the runner container named as the renderer names it so container
// restart evidence is read.
func inPlaceOnlyHarness(t *testing.T, replicas int32, maxUnavailable intstr.IntOrString, policy types.RestartPolicy) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(64)
	h.replicas = replicas
	maxSurge := intstr.FromInt32(0)
	h.lifecycle = types.Lifecycle{
		RestartPolicy: &policy,
		UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceOnly,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	return h
}

// podUIDByInstance maps every planned Instance to the UID of its one pod.
func (h *recoveryHarness) podUIDByInstance(replicas int32) map[int32]ktypes.UID {
	h.t.Helper()
	uids := make(map[int32]ktypes.UID, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		pods := h.podsOf(idx)
		if len(pods) != 1 {
			h.t.Fatalf("instance %d has %d live pods, want 1", idx, len(pods))
		}
		uids[idx] = pods[0].UID
	}
	return uids
}

// TestReconcile_InPlaceOnly_ImagePushRollsEveryInstance: four single-pod
// Instances serve v1 under InPlaceOnly when an image push lands. Each pod
// is patched where it runs: the kubelet kills the old container, the new
// image comes up under the same pod UID, and the Instance is promoted on
// the new revision once it is Ready again. The budget admits the next
// Instance as soon as the promoted one is back in rotation, so the roll
// walks every Instance one at a time, never surges, never recreates a pod
// and never opens a repair; it ends with every Instance Ready on the new
// revision. Under maxUnavailable 1 and 25 percent, both restart policies,
// and whether the node reports the new image under its own name or under
// the old one, as a node that holds one image under two tags does.
func TestReconcile_InPlaceOnly_ImagePushRollsEveryInstance(t *testing.T) {
	const replicas = 4
	budgets := []struct {
		name           string
		maxUnavailable intstr.IntOrString
	}{
		{"maxUnavailable-1", intstr.FromInt32(1)},
		{"maxUnavailable-25pct", intstr.FromString("25%")},
	}
	nodes := []struct {
		name            string
		imageNameOnNode map[string]string
	}{
		{"distinct-images", nil},
		{"second-tag-of-one-image", map[string]string{fixedImage: goodImage}},
	}
	for _, budget := range budgets {
		for _, policy := range []types.RestartPolicy{types.RestartPolicyNone, types.RestartPolicyRecreateInstance} {
			for _, node := range nodes {
				t.Run(fmt.Sprintf("%s/%s/%s", budget.name, policy, node.name), func(t *testing.T) {
					h := inPlaceOnlyHarness(t, replicas, budget.maxUnavailable, policy)
					h.imageNameOnNode = node.imageNameOnNode
					uids := h.podUIDByInstance(replicas)
					allowed := escalation.PerComponentMaxUnavailableBudget(h.lifecycle.UpdateStrategy.RollingUpdate, replicas)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)

					oneAtATimeInPlace := func() {
						if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > allowed {
							h.dumpState("budget")
							t.Fatalf("%d Instances offline for the roll, budget %d", n, allowed)
						}
						offline := int32(0)
						for idx := int32(0); idx < replicas; idx++ {
							if !h.instanceServes(idx) {
								offline++
							}
							pods := h.podsOf(idx)
							if len(pods) != 1 || pods[0].UID != uids[idx] {
								h.dumpState("pod identity")
								t.Fatalf("instance %d no longer runs the pod it had before the push: an in-place roll patches, it does not recreate", idx)
							}
						}
						if offline > allowed {
							h.dumpState("floor")
							t.Fatalf("%d Instances out of rotation, want at most %d", offline, allowed)
						}
						if h.repairInFlight() {
							h.dumpState("repair")
							t.Fatalf("a repair opened on an Instance the roll was patching")
						}
					}
					if !h.runWithInvariant(160, func() bool { return h.settledOn(h.revFixed, replicas) }, oneAtATimeInPlace) {
						h.dumpState("after the push")
						t.Fatalf("the roll stopped: %d of %d Instances Ready on the new revision", len(h.landedOn(h.revFixed)), replicas)
					}
					for idx := int32(0); idx < replicas; idx++ {
						h.requirePodsRender(idx, h.revFixed, fixedImage)
					}
					if h.sawEvent(types.EventReasonRestartTriggered) {
						t.Fatalf("a restart was recorded during an in-place roll: %v", h.events)
					}
				})
			}
		}
	}
}

// livePodProbesNeverReady reports whether any live pod still carries the
// never-ready probe.
func (h *recoveryHarness) livePodProbesNeverReady() bool {
	for _, pod := range h.livePods() {
		if probesNeverReadyPath(pod) {
			return true
		}
	}
	return false
}

// inPlaceIfPossibleHarness is replicas single-pod Instances settled on v1
// under InPlaceIfPossible with maxSurge 0 and the given maxUnavailable.
// gated lists the Component in a rollout group with a run open.
func inPlaceIfPossibleHarness(t *testing.T, replicas, maxUnavailable int32, gated bool) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = replicas
	maxSurge := intstr.FromInt32(0)
	unavail := intstr.FromInt32(maxUnavailable)
	h.lifecycle = types.Lifecycle{
		UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceIfPossible,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &unavail},
		},
	}
	if gated {
		consults := 0
		h.gate = rollingGroupGate(h, replicas, 0, maxUnavailable, &consults)
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	return h
}

// requireRollWithinUnavailableBudget fails the test when more than budget
// Instances are offline for the roll, fewer than replicas-budget serve, or
// a repair has opened on an Instance the roll owns.
func requireRollWithinUnavailableBudget(t *testing.T, h *recoveryHarness, replicas, budget int32) {
	t.Helper()
	if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > budget {
		h.dumpState("budget")
		t.Fatalf("%d Instances offline for the roll, budget %d", n, budget)
	}
	if n := h.servingInstances(); n < replicas-budget {
		h.dumpState("floor")
		t.Fatalf("%d Instances in rotation, floor %d", n, replicas-budget)
	}
	if h.repairInFlight() {
		h.dumpState("repair")
		t.Fatalf("a repair opened on an Instance the roll owns")
	}
}

// TestRollback_HeldInPlacePushOnNeverReadyRevisionLandsTheStartingRevision:
// four single-pod Instances serve v1 under InPlaceIfPossible with
// maxUnavailable 1. A push whose diff reaches past the container images
// (a readiness probe) rolls as a recreate, and the pod it rebuilds runs
// without ever turning Ready, so the roll parks at its budget: one
// Instance dark on the new revision, three serving v1. Re-applying v1
// then lands v1 on every Instance within that budget. The parked
// Instance's pod was rendered from the new revision, so no in-place patch
// brings it back: its attempt is rebuilt at v1, no pod of the new
// revision is left, the three serving Instances keep their pods and stay
// in rotation, and no repair opens. Standalone and listed in a rollout
// group with a run open.
func TestRollback_HeldInPlacePushOnNeverReadyRevisionLandsTheStartingRevision(t *testing.T) {
	const replicas = 4
	for _, shape := range rollShapes {
		t.Run(shape.name, func(t *testing.T) {
			h := inPlaceIfPossibleHarness(t, replicas, 1, shape.gated)
			uids := h.podUIDByInstance(replicas)

			// The new revision: v1's image behind a readiness probe its pod
			// never passes, a diff no image patch can apply or undo.
			stuckSpec := h.podSpec(goodImage)
			stuckSpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
			}}
			revStuck := h.ensureRevision(stuckSpec)
			stuckHash := query.RevisionOf(revStuck).Hash()
			h.setTarget(revStuck, goodImage)
			h.desired.PodSpec = stuckSpec

			withinBudget := func() { requireRollWithinUnavailableBudget(t, h, replicas, 1) }
			// Parked: the rebuilt Instance runs the new revision's pod with
			// no readiness, the other three are untouched on v1.
			parked := func() bool {
				s := h.instance(0)
				if s == nil || s.Phase != types.InstancePhaseUpdating || s.Operation == nil || s.Operation.TargetRevision != revStuck.Name {
					return false
				}
				pods := h.podsOf(0)
				if len(pods) != 1 || pods[0].Labels[query.LabelRevisionHash] != stuckHash || !probesNeverReadyPath(pods[0]) || podreadiness.IsContainersReady(pods[0]) {
					return false
				}
				for idx := int32(1); idx < replicas; idx++ {
					if !h.untouchedOn(idx, h.revV1) || !h.instanceServes(idx) {
						return false
					}
				}
				return true
			}
			if !h.runWithInvariant(20, parked, withinBudget) {
				h.dumpState("push")
				t.Fatalf("the push never parked at its budget with one Instance dark on %s", revStuck.Name)
			}
			for i := 0; i < 3; i++ {
				h.step()
				withinBudget()
			}
			if !parked() {
				h.dumpState("held")
				t.Fatalf("the parked roll moved while its only rebuilt pod never turned Ready")
			}

			// The rollback: v1 re-applied over the parked roll.
			h.setTarget(h.revV1, goodImage)
			floorHeld := func() {
				withinBudget()
				for idx := int32(1); idx < replicas; idx++ {
					if !h.untouchedOn(idx, h.revV1) {
						h.dumpState("rollback")
						t.Fatalf("instance %d left v1 during a rollback onto v1", idx)
					}
					if pods := h.podsOf(idx); len(pods) != 1 || pods[0].UID != uids[idx] {
						h.dumpState("rollback")
						t.Fatalf("instance %d no longer runs the pod it served v1 with: the rollback rebuilt an Instance that never left v1", idx)
					}
				}
			}
			if !h.runWithInvariant(40, func() bool { return h.settledOn(h.revV1, replicas) }, floorHeld) {
				h.dumpState("after the rollback")
				t.Fatalf("the rollback did not settle on %s: %d of %d Instances Ready on it, a pod of the rolled-back revision alive: %v",
					h.revV1.Name, len(h.landedOn(h.revV1)), replicas, h.livePodProbesNeverReady())
			}
			if h.livePodProbesNeverReady() {
				h.dumpState("leftover")
				t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
			}
			h.requirePodsRender(0, h.revV1, goodImage)
		})
	}
}

// TestRollback_AtTheLastInstanceOfAnInPlaceRollComesBackInPlace: four
// single-pod Instances listed in a rollout group roll an image push in
// place under InPlaceIfPossible with maxUnavailable 1. With three
// Instances Ready on the new revision and the last at most mid-patch, v1
// is re-applied. Every Instance comes back to v1 in place: the same pod
// UIDs throughout, at most one Instance out of rotation at a time, no
// repair, and no pod of the new revision left.
func TestRollback_AtTheLastInstanceOfAnInPlaceRollComesBackInPlace(t *testing.T) {
	const replicas = 4
	h := inPlaceIfPossibleHarness(t, replicas, 1, true)
	uids := h.podUIDByInstance(replicas)
	inPlaceWithinBudget := func() {
		requireRollWithinUnavailableBudget(t, h, replicas, 1)
		for idx := int32(0); idx < replicas; idx++ {
			if pods := h.podsOf(idx); len(pods) != 1 || pods[0].UID != uids[idx] {
				h.dumpState("pod identity")
				t.Fatalf("instance %d no longer runs the pod it had before the push: an in-place roll patches, it does not recreate", idx)
			}
		}
	}

	h.setTarget(h.revFixed, fixedImage)
	atTheLast := func() bool { return len(h.landedOn(h.revFixed)) == replicas-1 }
	if !h.runWithInvariant(80, atTheLast, inPlaceWithinBudget) {
		h.dumpState("push")
		t.Fatalf("the roll never reached its last Instance: %d of %d Ready on %s", len(h.landedOn(h.revFixed)), replicas, h.revFixed.Name)
	}

	h.setTarget(h.revV1, goodImage)
	if !h.runWithInvariant(80, func() bool { return h.settledOn(h.revV1, replicas) }, inPlaceWithinBudget) {
		h.dumpState("after the rollback")
		t.Fatalf("the rollback did not settle on %s: %d of %d Instances Ready on it", h.revV1.Name, len(h.landedOn(h.revV1)), replicas)
	}
	if h.livePodOnImage(fixedImage) {
		t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
	}
	for idx := int32(0); idx < replicas; idx++ {
		h.requirePodsRender(idx, h.revV1, goodImage)
	}
}

// TestReconcile_AdmissionOutageOnASurgeHoldsAtTheCadence: a surge roll on
// Instances that keep serving while the apiserver cannot take their
// replacement creates to admission. The source pod stays in rotation for
// the whole outage, so the row is serving and waiting at once. The wait
// is announced once, the row is written once, and every refused pass asks
// for the configured operation cadence. A status write is a watch event
// that wakes the controller at once, so a pass that rewrote the row would
// run the controller, and its events, at apiserver speed for as long as
// the outage lasted. When admission answers again the create lands, the
// token goes, and the roll completes.
func TestReconcile_AdmissionOutageOnASurgeHoldsAtTheCadence(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = replicas
	h.useRollingBudget(types.UpdateStrategySurgeThenDrain)
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	h.events = nil

	h.admissionDown = true
	h.setTarget(h.revFixed, fixedImage)
	const refusedPasses = 6
	for i := 1; i <= refusedPasses; i++ {
		if i == 2 {
			// The first refused pass records the wait; from here on the
			// row's report is settled and nothing may rewrite it.
			h.statusWrites = 0
		}
		res, err := h.stepResult()
		if err != nil {
			t.Fatalf("refused pass %d: %v (an admission outage is a wait, not an error)", i, err)
		}
		if res.Requeue || res.RequeueAfter != testRequeueIntervals.Operation {
			t.Fatalf("refused pass %d: got %+v want RequeueAfter=%v, the configured operation cadence", i, res, testRequeueIntervals.Operation)
		}
	}
	if got := h.eventCount(types.EventReasonInstanceAdmissionUnavailable); got != 1 {
		t.Errorf("%s events over %d refused passes: got %d want 1, once per hold (%v)",
			types.EventReasonInstanceAdmissionUnavailable, refusedPasses, got, h.events)
	}
	if h.statusWrites != 0 {
		t.Errorf("status writes after the wait was recorded: got %d want 0; each is a watch event that wakes the controller at once", h.statusWrites)
	}
	held := 0
	for _, s := range h.irStatuses() {
		if s.Operation == nil || s.Operation.Waiting != types.RejectionReasonAdmissionUnavailable {
			continue
		}
		held++
		if s.LastFailure == nil || !strings.Contains(s.LastFailure.Message, "failed calling webhook") {
			t.Errorf("instance %d: LastFailure %+v, want the apiserver's words naming the webhook", s.Index, s.LastFailure)
		}
	}
	if held != 1 {
		t.Errorf("rows holding the admission wait: got %d want 1, the one surge maxSurge=1 admits", held)
	}
	if got := h.instancesServingOn(goodImage); got != replicas {
		t.Errorf("instances serving on the source image under the outage: got %d want %d", got, replicas)
	}

	h.admissionDown = false
	if !h.run(60, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		h.dumpState("after admission returned")
		t.Fatalf("the roll never completed once admission answered again")
	}
	for _, s := range h.irStatuses() {
		if s.Operation != nil {
			t.Errorf("instance %d: operation %+v left open after the roll", s.Index, s.Operation)
		}
	}
}

// terminatingSurgeFixture is a Component a corrected push lands on while a
// pod of a superseded attempt is still Terminating: two single-pod engine
// Instances on the prior revision under SurgeThenDrain maxSurge 1. Every
// pass runs on the fixture's fake clock and records the hold the update
// pass reported, nil included.
type terminatingSurgeFixture struct {
	t      *testing.T
	c      client.Client
	clk    *clocktesting.FakeClock
	in     types.ReconcileInput
	deps   types.Deps
	plan   types.ComponentPlan
	target *appsv1.ControllerRevision
	holds  []*types.RolloutHold
}

const terminatingSurgeGrace = 30 * time.Second

// newTerminatingSurgeFixture seeds the Component with the rows given, a
// serving pod on the prior revision for each index in serving, and the
// extra pods; planned are the plan's Instances, two of them replicas.
func newTerminatingSurgeFixture(t *testing.T, rows []types.InstanceStatus, planned, serving []int32, extra ...*corev1.Pod) *terminatingSurgeFixture {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := &terminatingSurgeFixture{t: t, clk: clocktesting.NewFakeClock(now)}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"}}
	objs := []client.Object{isvc}
	for _, idx := range serving {
		objs = append(objs, servingEnginePod(idx))
	}
	for _, pod := range extra {
		objs = append(objs, pod)
	}
	f.c = fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objs...).Build()
	f.deps = types.Deps{Client: f.c, Expectations: types.NewExpectations(), Clock: f.clk}
	f.in = minimalInput(t)
	f.in.Clock = f.clk
	// An unconfigured gate cadence, so the result carries only the wait
	// the pass itself owes.
	f.in.Requeue = types.RequeueIntervals{}
	f.in.DesiredSpec.Replicas = 2
	f.in.ObservedState.InstanceStatuses = rows
	f.in.MutateInstance = func(_ context.Context, idx int32, fn func(*types.InstanceStatus) bool) error {
		for i := range f.in.ObservedState.InstanceStatuses {
			if f.in.ObservedState.InstanceStatuses[i].Index == idx {
				_ = fn(&f.in.ObservedState.InstanceStatuses[i])
				return nil
			}
		}
		return nil
	}
	f.in.RecordRolloutHold = func(h *types.RolloutHold) { f.holds = append(f.holds, h) }
	f.plan = types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(1), MaxUnavailable: intOrStringInt(0)},
		},
	}
	for _, idx := range planned {
		f.plan.Instances = append(f.plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"}}
	return f
}

// pass runs one reconcile and returns its result.
func (f *terminatingSurgeFixture) pass() ctrl.Result {
	f.t.Helper()
	res, err := workload.Reconcile(context.Background(), f.deps, f.in, f.plan, f.target)
	if err != nil {
		f.t.Fatalf("Reconcile: %v", err)
	}
	return res
}

// lastHold is the verdict the latest update pass reported; the test fails
// when no pass reported one.
func (f *terminatingSurgeFixture) lastHold() *types.RolloutHold {
	f.t.Helper()
	if len(f.holds) == 0 {
		f.t.Fatalf("the update pass reported no verdict")
	}
	return f.holds[len(f.holds)-1]
}

// surgePods lists the pods at the surge ordinal of any Instance on the
// target revision: the replacements the pass has opened.
func (f *terminatingSurgeFixture) surgePods() []string {
	f.t.Helper()
	list := &corev1.PodList{}
	if err := f.c.List(context.Background(), list, client.InNamespace("prod")); err != nil {
		f.t.Fatalf("list pods: %v", err)
	}
	var names []string
	for i := range list.Items {
		if list.Items[i].Labels[query.LabelRevisionHash] == "newtarget" {
			names = append(names, list.Items[i].Name)
		}
	}
	slices.Sort(names)
	return names
}

// listedPods is every pod the API lists for the Component, in name order.
func (f *terminatingSurgeFixture) listedPods() []string {
	f.t.Helper()
	list := &corev1.PodList{}
	if err := f.c.List(context.Background(), list, client.InNamespace("prod")); err != nil {
		f.t.Fatalf("list pods: %v", err)
	}
	var names []string
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}
	slices.Sort(names)
	return names
}

// removePod lets the pod's kubelet finish: the object leaves the API.
func (f *terminatingSurgeFixture) removePod(pod *corev1.Pod) {
	f.t.Helper()
	stored := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
		f.t.Fatalf("get %s: %v", pod.Name, err)
	}
	stored.Finalizers = nil
	if err := f.c.Update(context.Background(), stored); err != nil {
		f.t.Fatalf("finish termination of %s: %v", pod.Name, err)
	}
}

// terminatingEnginePod is a pod of Instance idx at ordinal, on revision
// rev, Terminating until deadline: the API has stamped its deletion at
// the request time plus its grace, and a finalizer stands in for the
// kubelet that has not reaped it yet.
func terminatingEnginePod(isvc, ns string, idx, ordinal int32, rev string, deadline time.Time, grace time.Duration) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, "default", ordinal)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.Labels[query.LabelPodOrdinal] = fmt.Sprintf("%d", ordinal)
	pod.Labels[query.LabelRevisionHash] = rev
	stamp := metav1.NewTime(deadline)
	seconds := int64(grace.Seconds())
	pod.DeletionTimestamp = &stamp
	pod.DeletionGracePeriodSeconds = &seconds
	pod.Finalizers = []string{"test.example.com/kubelet"}
	return pod
}

// liveEnginePod is a pod of Instance idx at ordinal on revision rev,
// alive and serving nothing: the shape a replacement a disposed attempt
// left behind has, and the shape a rebuilt pod has while it waits on an
// image.
func liveEnginePod(isvc, ns string, idx, ordinal int32, rev string, created time.Time) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, "default", ordinal)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.CreationTimestamp = metav1.NewTime(created)
	pod.Labels[query.LabelPodOrdinal] = fmt.Sprintf("%d", ordinal)
	pod.Labels[query.LabelRevisionHash] = rev
	pod.Status.Phase = corev1.PodPending
	return pod
}

// wreckedPushRows are the rows a corrected push finds after a strategy
// edit from RecreatePod to SurgeThenDrain landed while Instance 0 was
// rebuilding at a crashing revision: Instance 0 Failed with its rebuilt
// pod alive and serving nothing, and Instance 1 Failed with its source
// still serving beside the replacement the surge admitted after the edit
// left behind. Both attempts were disposed, so neither row carries an
// operation and nothing is Terminating.
func wreckedPushRows(now time.Time) []types.InstanceStatus {
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	return []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 1, ServingPodCount: 0, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
	}
}

// TestReconcile_CorrectedPushKeepsTheCeilingOverALiveExtraPod pins the
// surge ceiling over a replacement left alive: the Component already
// carries replicas plus maxSurge pods, so the dark Instance's start,
// first in line because it restores capacity, is denied while the extra
// pod holds the slot, and the Instance holding it starts instead by
// evicting it. The first pass creates nothing; the pass after the
// eviction opens exactly that Instance's surge, and the dark Instance
// still waits.
func TestReconcile_CorrectedPushKeepsTheCeilingOverALiveExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rebuilt := liveEnginePod("llama-70b", "prod", 0, 0, "crashrev", now)
	wreckage := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	f := newTerminatingSurgeFixture(t, wreckedPushRows(now), []int32{0, 1}, []int32{1}, rebuilt, wreckage)

	f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the extra pod: %v", got)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(wreckage), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the extra pod must be evicted by a start on its own Instance, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("the Instance holding the extra pod must start the surge that replaces it, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("the dark Instance's start must wait for the slot, got %+v", row)
	}

	// The informer observes the eviction, so the surge may create into
	// the freed name.
	f.deps.ExpectationsCache().ObservedDelete("prod", "llama-70b", types.ComponentEngine, 1)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); !slices.Equal(got, []string{"llama-70b-engine-1-default-1"}) {
		t.Fatalf("the pass after the eviction must open exactly the holding Instance's surge, got %v", got)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("the dark Instance's start must wait while the surge it was denied for is in flight, got %+v", row)
	}
}

// TestReconcile_CorrectedPushUnderABudgetBelowTheKeptReplacements_StartsOneHolder
// locks the arithmetic behind a lowered budget: both Instances keep a
// replacement a failed attempt left standing, so two extra pods stand under a
// maxSurge of 1. A start on either Instance evicts its own extra pod first
// and adds no pod, so the other Instance's extra pod is no charge against
// it: the first pass starts Instance 0 by evicting its pod, and Instance 1
// waits behind that start, not behind a slot no start could free. The pass
// after the eviction opens Instance 0's surge alone, and the Component
// never lists more pods than stood when the push arrived.
func TestReconcile_CorrectedPushUnderABudgetBelowTheKeptReplacements_StartsOneHolder(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "DeadlineExceeded", Message: "Update/Surge exceeded InstanceReadyTimeout", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
	}
	kept0 := liveEnginePod("llama-70b", "prod", 0, 1, "crashrev", now)
	kept1 := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, kept0, kept1)

	f.pass()

	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("Instance 0 must start by evicting the replacement it keeps, got %+v; hold %+v", row, f.holds)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(kept0), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the start on Instance 0 must evict its own kept replacement, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("Instance 1 must wait behind the one start the budget admits, got %+v", row)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(kept1), &corev1.Pod{}); err != nil {
		t.Fatalf("Instance 1's kept replacement must stand until its own start replaces it, got %v", err)
	}
	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("no surge pod may be created before the eviction is observed, got %v", got)
	}

	f.deps.ExpectationsCache().ObservedDelete("prod", "llama-70b", types.ComponentEngine, 0)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); !slices.Equal(got, []string{"llama-70b-engine-0-default-1"}) {
		t.Fatalf("the pass after the eviction must open Instance 0's surge alone, got %v", got)
	}
	if listed := f.listedPods(); len(listed) > 4 {
		t.Fatalf("the Component must never list more pods than stood when the push arrived (4), lists %v", listed)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("Instance 1 must wait while Instance 0's surge is in flight, got %+v", row)
	}
}

// TestReconcile_SurgeHoldNamesTheLiveExtraPod pins the hold over a live
// extra pod: when no start is admitted, the Component reports the Budget
// hold naming the Terminating pod it waits on and the extra pod a start
// on its Instance will replace, and the pass asks to come back when the
// Terminating pod's grace elapses. Once it has, the Instance holding the
// extra pod starts, taking over the slot its own pod held.
func TestReconcile_SurgeHoldNamesTheLiveExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 2, ServingPodCount: 1},
	}
	wreckage := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	retired := terminatingEnginePod("llama-70b", "prod", 5, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, wreckage, retired)

	res := f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened over the held slots: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name {
		t.Fatalf("the Component must report a Budget hold on %s, got %+v", f.target.Name, hold)
	}
	for _, want := range []string{retired.Name, wreckage.Name, "extra pod"} {
		if !strings.Contains(hold.Reason, want) {
			t.Fatalf("the hold must name %q, got %q", want, hold.Reason)
		}
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the Terminating pod's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}

	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("the start on the holding Instance evicts its extra pod before it creates anything, got %v", got)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(wreckage), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the extra pod must be evicted by a start on its own Instance, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating {
		t.Fatalf("the Instance holding the extra pod must be the one that starts, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseReady {
		t.Fatalf("the other Instance must wait for the slot, got %+v", row)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a start is admitted, still %+v", hold)
	}
}

// TestReconcile_RebuildOfANeverPromotedInstanceIsNotHeldByAnotherInstancesExtraPod
// shows the budget's reading of a start that adds no pod. Instance 0's
// failed replacement stands beside its serving source and holds the one
// surge slot. Instance 1 never ran a revision: its only pod waits on the
// same image and serves nothing, so its start rebuilds that pod in place
// and takes no slot. The pass opens the rebuild instead of holding it on
// the slot the other Instance's pod holds, and Instance 0's own retry
// opens beside it.
func TestReconcile_RebuildOfANeverPromotedInstanceIsNotHeldByAnotherInstancesExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 1, ServingPodCount: 0, LastFailure: failure},
	}
	extra := liveEnginePod("llama-70b", "prod", 0, 1, "newtarget", now.Add(-2*time.Minute))
	own := liveEnginePod("llama-70b", "prod", 1, 0, "newtarget", now.Add(-2*time.Minute))
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0}, extra, own)

	f.pass()

	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain {
		t.Fatalf("the never-promoted Instance's rebuild must open: it adds no pod and takes nothing further offline, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("the Instance holding the extra pod must still open its own retry over it, got %+v", row)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold stands while both starts open, got %+v", hold)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
}

// TestReconcile_TheHeldAnswerIsTheHoldBesideABudgetDenial is a prefill
// side whose roll the coordination gate holds under the Held gate (the
// decoder named to move first is Held) while an earlier start of the
// same pass is denied by the surge budget: Instance 1's pod left rotation
// a moment ago, so its start is listed first, and Instance 0's live
// failed replacement holds the one surge slot against it. The slot frees
// only through a start on Instance 0, which the gate holds, so the
// Component reports the Held answer: it is what every start of this side
// waits on until the operator acts, and the Budget wait has no way out of
// its own.
func TestReconcile_TheHeldAnswerIsTheHoldBesideABudgetDenial(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 0},
	}
	extra := liveEnginePod("llama-70b", "prod", 0, 1, "newtarget", now.Add(-2*time.Minute))
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0}, extra, unreadyEnginePod(1, 10*time.Second))
	const heldReason = "engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed), and the decoder is held: " +
		"update to svc-decoder-target held after 3 failed attempt(s): the image cannot be pulled; " +
		"a corrected revision, or a release of the held revision on the decoder, resumes both sides"
	var consults int
	f.in.UpdateGate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults++
		return false, types.RolloutHoldGateHeld, heldReason
	}

	f.pass()

	if consults == 0 {
		t.Fatalf("no start of the pass reached the coordination gate")
	}
	if got := f.surgePods(); len(got) != 1 || got[0] != extra.Name {
		t.Fatalf("no start may open while the roll is held, pods on the target: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateHeld || hold.Reason != heldReason || hold.Target != f.target.Name {
		t.Fatalf("the Component must report the gate's Held answer on %s, got %+v", f.target.Name, hold)
	}
}

// correctedPushRows are the rows a corrected push finds after an attempt
// at a crashing revision was disposed on Instance 1: both Instances on
// the prior revision, Instance 1 Failed with no operation and its source
// still serving beside the replacement the attempt left behind.
func correctedPushRows(now time.Time) []types.InstanceStatus {
	return []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", PodCount: 2, ServingPodCount: 1,
			LastFailure: &types.InstanceTermination{Reason: "CrashLoopBackOff", Message: "replacement crashed after it served", Time: metav1.NewTime(now.Add(-time.Minute))}},
	}
}

// TestReconcile_CorrectedPushWaitsForATerminatingReplacement pins the
// surge ceiling over a draining pod: a replacement an attempt abandoned
// holds its surge slot while the API still lists it inside its deletion
// grace, so a corrected push opens no surge beside it. The Component
// reports the Budget hold naming that pod, and the pass asks to come
// back when the pod's grace elapses, since nothing in the cluster
// announces that instant.
func TestReconcile_CorrectedPushWaitsForATerminatingReplacement(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	res := f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the Terminating replacement: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name {
		t.Fatalf("the Component must report a Budget hold on %s, got %+v", f.target.Name, hold)
	}
	if !strings.Contains(hold.Reason, abandoned.Name) || !strings.Contains(hold.Reason, "Terminating pod") {
		t.Fatalf("the hold must name the Terminating replacement, got %q", hold.Reason)
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the replacement's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}
}

// TestReconcile_CorrectedPushOpensOnceTheReplacementIsGone pins the
// release: the first pass after the Terminating replacement leaves the
// API admits the surge the hold withheld, and the hold clears with it.
func TestReconcile_CorrectedPushOpensOnceTheReplacementIsGone(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	f.pass()
	if hold := f.lastHold(); hold == nil {
		t.Fatalf("the first pass must hold while the replacement drains")
	}
	f.removePod(abandoned)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the replacement is gone, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_CorrectedPushOpensOnceTheGraceElapsedThoughThePodIsListed
// pins the bound on the wait: a replacement past its own deletion
// deadline, which the API stamped at the request time plus the pod's
// grace, stops counting even though its kubelet has not reaped it, so
// the surge opens and the hold clears without anything being
// force-deleted.
func TestReconcile_CorrectedPushOpensOnceTheGraceElapsedThoughThePodIsListed(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	f.pass()
	if hold := f.lastHold(); hold == nil {
		t.Fatalf("the first pass must hold while the replacement drains")
	}
	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()

	stored := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(abandoned), stored); err != nil {
		t.Fatalf("the replacement must still be listed past its grace: %v", err)
	}
	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the grace elapsed, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_TerminatingPodOfAnUnownedIndexHoldsTheRollOnlyWithinItsGrace
// pins the bound for a pod the plan does not own, the shape a
// scale-down leaves while its last pod drains: it holds a surge slot
// while inside its grace and releases it when the grace elapses, whether
// or not the object is gone.
func TestReconcile_TerminatingPodOfAnUnownedIndexHoldsTheRollOnlyWithinItsGrace(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
	}
	retired := terminatingEnginePod("llama-70b", "prod", 5, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, retired)

	res := f.pass()
	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the draining pod: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || !strings.Contains(hold.Reason, retired.Name) {
		t.Fatalf("the hold must name the draining pod, got %+v", hold)
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the pod's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}

	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()
	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the grace elapsed, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_TerminatingMigrationSourceDoesNotHoldTheRoll pins that a
// migration pair's pods are the pair's own: both of its indices are the
// plan's, so the source draining beside its promoted replacement is not
// an extra pod and an unrelated roll opens at once.
func TestReconcile_TerminatingMigrationSourceDoesNotHoldTheRoll(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	surgeIndex := int32(2)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "move-1", SurgeIndex: &surgeIndex}},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "move-1"}},
	}
	source := terminatingEnginePod("llama-70b", "prod", 1, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	destination := servingEnginePod(2)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1, 2}, []int32{0}, source, destination)

	f.pass()

	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("the roll must open its surge beside a migration's draining source, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold may stand on a migration source's own pod, got %+v", hold)
	}
}

// servingSince marks pod Running, ContainersReady and PodReady since at,
// with the serving gate on: in rotation, as the kubelet reports it.
func servingSince(pod *corev1.Pod, at time.Time) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
	}
}

// healedEnginePod is the pod of Instance idx on revision rev whose runner
// restarted twice after readySince and has been Ready again, and serving,
// since readyAgain: the kubelet's record carries the last termination, of
// a run that itself began after the row entered Ready.
func healedEnginePod(idx int32, rev string, readySince, readyAgain time.Time) *corev1.Pod {
	pod := liveEnginePod("llama-70b", "prod", idx, 0, rev, readySince.Add(-time.Minute))
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: true, RestartCount: 2,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "Error",
			StartedAt:  metav1.NewTime(readySince.Add(time.Minute)),
			FinishedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second)),
		}},
	}}
	servingSince(pod, readyAgain)
	return pod
}

// TestReconcile_HealedRunnerStopsHoldingTheFloor pins the floor's release
// under SurgeThenDrain maxUnavailable 0: Instance 0 is on the target with a
// pod whose runner restarted twice after the row entered Ready and serves
// again on the same row, so its anchor never moves; Instance 1 is at
// Step=Surge with its replacement past the promote bar. While the pod has
// been Ready again for less than the window the Instance holds its slot,
// the Component is below its floor, the drain gate is not asked, the
// source keeps serving and the Budget hold names the Instance. Once the
// pod has held Ready for the window it serves: the gate is consulted with
// the source, the source leaves rotation and no hold stands.
func TestReconcile_HealedRunnerStopsHoldingTheFloor(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const window = time.Minute
	cases := []struct {
		name       string
		readyAgain time.Time
		held       bool
	}{
		{name: "Ready again for less than the window, the floor holds", readyAgain: now.Add(-window / 2), held: true},
		{name: "Ready again for the window, the source leaves rotation", readyAgain: now.Add(-window)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-10 * time.Minute)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 1},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev",
					TargetRevision: "llama-70b-engine-newtarget", PodCount: 2, ServingPodCount: 1,
					Operation: &types.InstanceOperation{
						ID: "update-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget", Strategy: types.UpdateStrategySurgeThenDrain,
						StartedAt: metav1.NewTime(now.Add(-5 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-5 * time.Minute)),
						Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
					}},
			}
			healed := healedEnginePod(0, "newtarget", readySince, tc.readyAgain)
			replacement := liveEnginePod("llama-70b", "prod", 1, 1, "newtarget", now.Add(-5*time.Minute))
			replacement.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: constants.MainContainerName, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-5 * time.Minute))}},
			}}
			servingSince(replacement, now.Add(-4*time.Minute))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, healed, replacement)
			f.in.StuckPodGrace = window
			f.in.DrainHolds = &types.DrainHolds{}
			f.plan.RestartPolicy = types.RestartPolicyNone
			var asked [][]string
			f.in.DrainGate = func(sourcePods []string) (bool, types.RolloutHoldGate, string) {
				asked = append(asked, sourcePods)
				return true, "", ""
			}
			source := servingEnginePod(1)
			sourceServing := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return podreadiness.IsServing(fresh)
			}

			f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				if len(asked) != 0 {
					t.Fatalf("the drain gate was consulted while the Component was below its floor: %v", asked)
				}
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "no source leaves rotation") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the Component must report the floor's Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
					t.Fatalf("a withheld drain must keep Instance 1 at Step=Surge, got %+v", row)
				}
				if !sourceServing() {
					t.Fatalf("a withheld drain must leave the source in rotation")
				}
				return
			}
			if len(asked) != 1 || len(asked[0]) != 1 || asked[0][0] != source.Name {
				t.Fatalf("the drain gate must be consulted once with the source pod, got %v", asked)
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("an Instance that serves again holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurgeDrain {
				t.Fatalf("an admitted drain must move Instance 1 to Step=SurgeDrain, got %+v", row)
			}
			if sourceServing() {
				t.Fatalf("an admitted drain must take the source out of rotation")
			}
		})
	}
}

// darkSince marks pod Running with its runner up but failing readiness
// since at: ContainersReady and PodReady False from then, the serving
// gate written at promotion still True, no restart on its record.
func darkSince(pod *corev1.Pod, at time.Time) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at.Add(-time.Hour))}},
	}}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at.Add(-time.Hour))},
	}
}

// crashLoopingSince marks pod Running with its runner parked in
// CrashLoopBackOff: one restart on its record, the last run exited non-zero
// at lastCrash, ContainersReady and PodReady False from then, the serving
// gate written at promotion still True.
func crashLoopingSince(pod *corev1.Pod, lastCrash time.Time) {
	darkSince(pod, lastCrash)
	pod.Status.ContainerStatuses[0].RestartCount = 1
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: evidence.ReasonCrashLoop}}
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		StartedAt:  metav1.NewTime(lastCrash.Add(-10 * time.Second)),
		FinishedAt: metav1.NewTime(lastCrash),
	}}
}

// TestReconcile_CrashLoopingRolledInstanceHoldsItsSlot pins the budget's
// reading of an Instance the roll moved onto the target whose promoted pod
// is parked in CrashLoopBackOff with its last crash dated before the row's
// Ready anchor, under RecreatePod maxUnavailable 1: Instance 0 is Ready on
// the target with that pod, Instance 1 Ready and serving on the prior
// revision. The pod has been unready for the stuck-pod grace, but a
// container the kubelet parked is never dark: Instance 0 keeps its slot,
// the fresh start on Instance 1 is denied by a Budget hold naming
// Instance 0, and Instance 1's pod stays in rotation. The same pod with
// its runner running and failing readiness is dark, and the start on
// Instance 1 is admitted past it.
func TestReconcile_CrashLoopingRolledInstanceHoldsItsSlot(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const grace = time.Minute
	cases := []struct {
		name  string
		shape func(pod *corev1.Pod, since time.Time)
		held  bool
	}{
		{name: "parked in CrashLoopBackOff, the slot holds", shape: crashLoopingSince, held: true},
		{name: "running and failing readiness, the Instance is dark", shape: darkSince},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-2 * grace)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 0},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev",
					PodCount: 1, ServingPodCount: 1},
			}
			promoted := liveEnginePod("llama-70b", "prod", 0, 0, "newtarget", readySince.Add(-time.Minute))
			tc.shape(promoted, readySince.Add(-time.Second))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, promoted)
			f.plan.UpdateStrategy = types.UpdateStrategy{
				Type:          types.UpdateStrategyRecreatePod,
				RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
			}
			f.plan.RestartPolicy = types.RestartPolicyNone
			f.in.StuckPodGrace = grace
			// The roll is mid-way: the Component's current revision is still
			// the prior one, so a pod parked on the target is not a wedge the
			// restart pass repairs on the current revision.
			f.in.ObservedState.CurrentRevision = "llama-70b-engine-priorrev"
			source := servingEnginePod(1)
			sourceLive := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return fresh.DeletionTimestamp == nil
			}

			f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "unavailability budget 1 exhausted") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the start on Instance 1 must be denied by the Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation != nil {
					t.Fatalf("Instance 1 must not start while Instance 0 holds the slot, got %+v", row)
				}
				if !sourceLive() {
					t.Fatal("Instance 1's pod must stay while Instance 0 holds the slot")
				}
				return
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("a dark Instance on the target holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
				t.Fatalf("the start on Instance 1 must be admitted past a dark Instance, got %+v", row)
			}
		})
	}
}

// TestReconcile_DarkRolledInstanceHoldsNoFloor pins the floor's reading of
// an Instance the roll moved onto the target whose promoted pod served
// and then failed readiness, under SurgeThenDrain maxUnavailable 0:
// Instance 0 is Ready on the target with that pod, Instance 1 at
// Step=Surge with its replacement past the promote bar. While the pod has
// been unready for less than the stuck-pod grace the Instance holds its
// slot: the Component is below its floor, the drain gate is not asked,
// the source keeps serving, the Budget hold names the Instance and the
// pass wakes for the grace left. Once the pod has been unready for the
// grace it is dark, and nothing it does lifts the shortfall: the gate is
// consulted with the source, the source leaves rotation and no hold
// stands.
func TestReconcile_DarkRolledInstanceHoldsNoFloor(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const grace = time.Minute
	cases := []struct {
		name       string
		unreadyFor time.Duration
		held       bool
	}{
		{name: "unready inside the grace, the floor holds", unreadyFor: grace / 2, held: true},
		{name: "unready for the grace, the source leaves rotation", unreadyFor: grace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-10 * time.Minute)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 0},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev",
					TargetRevision: "llama-70b-engine-newtarget", PodCount: 2, ServingPodCount: 1,
					Operation: &types.InstanceOperation{
						ID: "update-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget", Strategy: types.UpdateStrategySurgeThenDrain,
						StartedAt: metav1.NewTime(now.Add(-5 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-5 * time.Minute)),
						Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
					}},
			}
			dark := liveEnginePod("llama-70b", "prod", 0, 0, "newtarget", readySince.Add(-time.Minute))
			darkSince(dark, now.Add(-tc.unreadyFor))
			replacement := liveEnginePod("llama-70b", "prod", 1, 1, "newtarget", now.Add(-5*time.Minute))
			replacement.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: constants.MainContainerName, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-5 * time.Minute))}},
			}}
			servingSince(replacement, now.Add(-4*time.Minute))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, dark, replacement)
			f.in.StuckPodGrace = grace
			f.in.DrainHolds = &types.DrainHolds{}
			f.plan.RestartPolicy = types.RestartPolicyNone
			var asked [][]string
			f.in.DrainGate = func(sourcePods []string) (bool, types.RolloutHoldGate, string) {
				asked = append(asked, sourcePods)
				return true, "", ""
			}
			source := servingEnginePod(1)
			sourceServing := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return podreadiness.IsServing(fresh)
			}

			res := f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				if len(asked) != 0 {
					t.Fatalf("the drain gate was consulted while the Component was below its floor: %v", asked)
				}
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "no source leaves rotation") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the Component must report the floor's Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
					t.Fatalf("a withheld drain must keep Instance 1 at Step=Surge, got %+v", row)
				}
				if !sourceServing() {
					t.Fatalf("a withheld drain must leave the source in rotation")
				}
				if left := grace - tc.unreadyFor; res.RequeueAfter <= 0 || res.RequeueAfter > left {
					t.Fatalf("the pass must wake for the grace left (%s), got %+v", left, res)
				}
				return
			}
			if len(asked) != 1 || len(asked[0]) != 1 || asked[0][0] != source.Name {
				t.Fatalf("the drain gate must be consulted once with the source pod, got %v", asked)
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("a dark Instance on the target holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurgeDrain {
				t.Fatalf("an admitted drain must move Instance 1 to Step=SurgeDrain, got %+v", row)
			}
			if sourceServing() {
				t.Fatalf("an admitted drain must take the source out of rotation")
			}
		})
	}
}

// TestReconcile_UpdateAdmissionConsultsTheGateWithTheRowRevision pins what
// the admission tells the coordination gate about a fresh start: the
// revision the Instance's row runs now. Two Instances on different
// revisions each reach the gate under their own.
func TestReconcile_UpdateAdmissionConsultsTheGateWithTheRowRevision(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.DesiredSpec.Replicas = 2
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-reva", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-revb", PodCount: 1, ServingPodCount: 1},
	}
	consulted := map[int32][]string{}
	in.UpdateGate = func(index int32, fromRevision string, _ types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consulted[index] = append(consulted[index], fromRevision)
		return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(2), MaxUnavailable: intOrStringInt(0)},
		},
	}
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}
	if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	for _, row := range in.ObservedState.InstanceStatuses {
		if got := consulted[row.Index]; !slices.Equal(got, []string{row.RunningRevision}) {
			t.Errorf("gate asked about instance %d with revisions %v, want [%s]", row.Index, got, row.RunningRevision)
		}
	}
	if len(consulted) != len(in.ObservedState.InstanceStatuses) {
		t.Errorf("gate asked about %d distinct instances, want %d", len(consulted), len(in.ObservedState.InstanceStatuses))
	}
}

// TestReconcile_GangWithLostWorker_RollReplacesItUnderTheGroupBudget:
// two leader+worker gangs roll by recreate under an unavailability budget
// of one, with a rolling group's gate in front of the Component, and the
// worker of the gang the roll has not reached is taken away by its node.
// The gang serves nothing as a whole, so the group's serving count already
// carries it as the one Instance unavailable; its repair is left to the
// roll, because the gang is off the roll target. The roll's own recreate
// of that gang takes nothing further out of serving, so it must open
// without paying the budget a second time: the gang is replaced onto the
// new revision and the roll finishes, whether the worker is lost before
// the push or once the healthy gang has already landed. No repair is
// recorded for the gang, the roll stays inside its budget, every pod
// created after the loss runs the new revision, and no serving gang is
// taken down while the broken one is out of the count.
func TestReconcile_GangWithLostWorker_RollReplacesItUnderTheGroupBudget(t *testing.T) {
	const replicas = 2
	const healthy, broken = int32(0), int32(replicas - 1)
	for _, tc := range []struct {
		name          string
		lostAfterLand bool
	}{
		{name: "worker lost before the push"},
		{name: "worker lost once the healthy gang landed", lostAfterLand: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := types.RestartPolicyRecreateInstance
			h := offTargetCrashHarness(t, true, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			consults, denials := 0, 0
			groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
			h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				allowed, gate, reason := groupGate(index, from, strategy, inFlight)
				if !allowed {
					denials++
				}
				return allowed, gate, reason
			}
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			if !tc.lostAfterLand {
				breakInstance(t, h, broken, true, gangMemberLost)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				requireDarkInstanceRollsFirst(t, h, broken, []int32{healthy}, nil, types.UpdateStrategyRecreatePod, 0, 1, done)
				if consults == 0 || denials == 0 {
					t.Fatalf("gate consults = %d, denials = %d: the healthy gang's start is still put to the gate, and held while the broken gang is out of the serving count", consults, denials)
				}
				return
			}
			h.setTarget(h.revFixed, fixedImage)
			landedFirst := func() bool {
				return h.untouchedOn(healthy, h.revFixed) && h.instanceServes(healthy) && h.untouchedOn(broken, h.revV1)
			}
			if !h.run(60, landedFirst) {
				h.dumpState("first gang")
				t.Fatalf("the healthy gang never landed on the fixed revision with the other gang still untouched")
			}
			breakInstance(t, h, broken, true, gangMemberLost)
			h.events = nil
			lostAt := h.clk.Now()
			consults, denials = 0, 0
			fixedHash := query.RevisionOf(h.revFixed).Hash()
			invariant := func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				for _, pod := range h.livePods() {
					if pod.CreationTimestamp.Time.After(lostAt) && (pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage) {
						h.dumpState("pod created off the fix")
						t.Fatalf("pod %s was created on %s after the loss; the roll owns the rebuild", pod.Name, pod.Spec.Containers[0].Image)
					}
				}
			}
			if !h.runWithInvariant(100, done, invariant) {
				h.dumpState("after the loss")
				t.Fatalf("the gang short of its worker was never replaced: the roll holds on %+v", h.lastHold())
			}
			if h.sawEvent(types.EventReasonRestartTriggered) {
				t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0: the broken gang is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
			}
		})
	}
}

// TestReconcile_InstanceWithNoPodLeft_RollReplacesItUnderTheGroupBudget:
// three single-pod Instances roll by recreate under an unavailability
// budget of one, with a rolling group's gate in front of the Component,
// and the only pod of an Instance the roll has not reached is deleted.
// The Instance serves nothing, so the group's serving count already
// carries it as the one Instance unavailable; its repair is left to the
// roll, because the Instance is off the roll target. The roll's own
// recreate of that Instance takes nothing further out of serving, so it
// must open without paying the budget a second time: the Instance is
// rebuilt onto the new revision and the roll finishes, whether the pod
// is lost as the push lands or once the first Instance has already
// landed. No repair is recorded, the roll stays inside its budget, every
// pod created after the loss runs the new revision, and no serving
// Instance is taken down while the lost one is out of the count.
func TestReconcile_InstanceWithNoPodLeft_RollReplacesItUnderTheGroupBudget(t *testing.T) {
	const replicas = 3
	const broken = int32(replicas - 1)
	serving := []int32{0, 1}
	for _, policy := range []types.RestartPolicy{types.RestartPolicyRecreateInstance, types.RestartPolicyNone} {
		for _, tc := range []struct {
			name          string
			lostAfterLand bool
		}{
			{name: "the only pod lost as the push lands"},
			{name: "the only pod lost once the first Instance landed", lostAfterLand: true},
		} {
			t.Run(string(policy)+"/"+tc.name, func(t *testing.T) {
				h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
				consults, denials := 0, 0
				groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
				h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
					allowed, gate, reason := groupGate(index, from, strategy, inFlight)
					if !allowed {
						denials++
					}
					return allowed, gate, reason
				}
				done := func() bool { return h.settledOn(h.revFixed, replicas) }
				if !tc.lostAfterLand {
					breakInstance(t, h, broken, false, podSetLost)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)
					requireDarkInstanceRollsFirst(t, h, broken, serving, nil, types.UpdateStrategyRecreatePod, 0, 1, done)
					if consults == 0 {
						t.Fatalf("gate consults = 0: a serving Instance's start is still put to the gate")
					}
					if denials != 0 {
						t.Fatalf("gate denials = %d, want 0: the lost Instance rolls first and pays no unavailability, and a serving Instance's start reaches the gate only once the budget has room; last hold %+v", denials, h.lastHold())
					}
					return
				}
				h.setTarget(h.revFixed, fixedImage)
				landedFirst := func() bool {
					return h.untouchedOn(0, h.revFixed) && h.instanceServes(0) && h.untouchedOn(1, h.revV1) && h.untouchedOn(broken, h.revV1)
				}
				if !h.run(60, landedFirst) {
					h.dumpState("first Instance")
					t.Fatalf("the first Instance never landed on the fixed revision with the other two still untouched")
				}
				breakInstance(t, h, broken, false, podSetLost)
				h.events = nil
				lostAt := h.clk.Now()
				consults, denials = 0, 0
				fixedHash := query.RevisionOf(h.revFixed).Hash()
				invariant := func() {
					if h.repairInFlight() {
						h.dumpState("repair opened")
						t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
					}
					rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
					for _, pod := range h.livePods() {
						if pod.CreationTimestamp.Time.After(lostAt) && (pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage) {
							h.dumpState("pod created off the fix")
							t.Fatalf("pod %s was created on %s after the loss; the roll owns the rebuild", pod.Name, pod.Spec.Containers[0].Image)
						}
					}
				}
				if !h.runWithInvariant(100, done, invariant) {
					h.dumpState("after the loss")
					t.Fatalf("the Instance with no pod left was never replaced: the roll holds on %+v", h.lastHold())
				}
				if h.sawEvent(types.EventReasonRestartTriggered) {
					t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
				}
				if denials != 0 {
					t.Fatalf("gate denials = %d, want 0: the lost Instance is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
				}
			})
		}
	}
}

// TestReconcile_InstanceWhosePodStaysTerminating_RollOpensItsRecreateUnderTheGroupBudget:
// three single-pod Instances roll by recreate under an unavailability
// budget of one, with a rolling group's gate in front of the Component.
// Once the first Instance has landed, the only pod of the last Instance
// is deleted while the kubelet under it is gone, so the pod stays
// Terminating and the Instance serves nothing for as long as that
// lasts. The group's serving count already carries the Instance as the
// one unavailable, and nothing rebuilds it while its pod name is held,
// so the roll's recreate of it must open without asking the gate: the
// row carries the recreate, which waits for the pod to go, and no serving
// Instance is taken down meanwhile. Once the kubelet returns and the pod
// goes, the Instance is rebuilt on the new revision and the roll
// finishes, no repair recorded and no start charged twice.
func TestReconcile_InstanceWhosePodStaysTerminating_RollOpensItsRecreateUnderTheGroupBudget(t *testing.T) {
	const replicas = 3
	const broken = int32(replicas - 1)
	for _, policy := range []types.RestartPolicy{types.RestartPolicyRecreateInstance, types.RestartPolicyNone} {
		t.Run(string(policy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			consults, denials := 0, 0
			groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
			h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				allowed, gate, reason := groupGate(index, from, strategy, inFlight)
				if !allowed {
					denials++
				}
				return allowed, gate, reason
			}
			h.setTarget(h.revFixed, fixedImage)
			landedFirst := func() bool {
				return h.untouchedOn(0, h.revFixed) && h.instanceServes(0) && h.untouchedOn(1, h.revV1) && h.untouchedOn(broken, h.revV1)
			}
			if !h.run(60, landedFirst) {
				h.dumpState("first Instance")
				t.Fatalf("the first Instance never landed on the fixed revision with the other two still untouched")
			}
			lost := h.podsOf(broken)
			if len(lost) != 1 {
				t.Fatalf("instance %d must hold one pod, got %d", broken, len(lost))
			}
			h.loseNodeUnder(broken, "")
			breakInstance(t, h, broken, false, podSetLost)
			h.events = nil
			consults, denials = 0, 0
			recreateOpen := func() bool {
				for _, row := range h.irStatuses() {
					if row.Index == broken {
						return row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate && row.Operation.TargetRevision == h.revFixed.Name
					}
				}
				return false
			}
			stillHeld := func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				if !h.untouchedOn(1, h.revV1) || !h.instanceServes(1) {
					h.dumpState("serving peer taken")
					t.Fatalf("the serving Instance 1 was taken by the roll while the lost Instance %d is out of the count", broken)
				}
			}
			if !h.runWithInvariant(8, recreateOpen, stillHeld) {
				h.dumpState("pod still terminating")
				t.Fatalf("the roll never opened the recreate of Instance %d while its pod stays Terminating: last hold %+v, gate denials %d", broken, h.lastHold(), denials)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0: the lost Instance is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
			}
			delete(h.kubeletGone, lost[0].Name)
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			if !h.runWithInvariant(100, done, func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
			}) {
				h.dumpState("after the kubelet returned")
				t.Fatalf("the roll never finished once the Terminating pod went: last hold %+v", h.lastHold())
			}
			if h.sawEvent(types.EventReasonRestartTriggered) {
				t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0 once the lost Instance is rebuilt and the gate reads it serving; last hold %+v", denials, h.lastHold())
			}
		})
	}
}

// TestReconcile_RolledInstanceWhosePodTheKubeletRefused_RollRebuildsItUnderItsOwnBudgetSlot:
// four single-pod Instances roll by recreate under an unavailability
// budget of one. Once the third Instance has landed on version 2 and
// serves, its node refuses the pod: the kubelet reports it Failed with
// OutOfcpu and the object stays in the API, holding the Instance's pod
// name. The Instance is down, so the roll must not take the fourth
// Instance down beside it, and the budget hold must say so; but the
// Instance must not hold the roll for good either. Under restart policy
// None the restart pass rebuilds nothing, so the refused pod has to be
// read as no pod at all: the status publication writes the row Pending,
// the Create pass deletes the refused pod with an event naming it and
// its reason and rebuilds the Instance on version 2 under the budget
// slot its own outage already holds, and the roll finishes with four of
// four on version 2. Under RecreateInstanceOnPodRestart the restart pass
// rebuilds the Instance at once, as it does for any Failed pod of a
// Ready row, and the roll finishes the same way.
func TestReconcile_RolledInstanceWhosePodTheKubeletRefused_RollRebuildsItUnderItsOwnBudgetSlot(t *testing.T) {
	const replicas = 4
	const refused = int32(2)
	const last = int32(3)
	for _, policy := range []types.RestartPolicy{types.RestartPolicyNone, types.RestartPolicyRecreateInstance} {
		t.Run(string(policy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			h.setTarget(h.revFixed, fixedImage)
			threeLanded := func() bool {
				for idx := int32(0); idx <= refused; idx++ {
					if !h.untouchedOn(idx, h.revFixed) || !h.instanceServes(idx) {
						return false
					}
				}
				return h.untouchedOn(last, h.revV1) && h.instanceServes(last)
			}
			if !h.run(80, threeLanded) {
				h.dumpState("three landed")
				t.Fatalf("the first three Instances never landed on the fixed revision with the last one still untouched on v1")
			}
			pod := h.rejectPod(refused, "OutOfcpu")
			h.events = nil
			h.holds = nil
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			budgetHoldNamedIt := false
			invariant := func() {
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				if hold := h.lastHold(); hold != nil && hold.Gate == types.RolloutHoldGateBudget &&
					strings.Contains(hold.Reason, fmt.Sprintf("Instance %d on revision %s not serving", refused, h.revFixed.Name)) {
					budgetHoldNamedIt = true
				}
				if !h.instanceServes(refused) && (!h.untouchedOn(last, h.revV1) || !h.instanceServes(last)) {
					h.dumpState("last Instance taken")
					t.Fatalf("the roll took Instance %d while Instance %d serves nothing: the refused Instance is the one the budget allows down", last, refused)
				}
			}
			if !h.runWithInvariant(60, done, invariant) {
				h.dumpState("after the refusal")
				t.Fatalf("the roll never finished after the kubelet refused Instance %d's pod: last hold %+v", refused, h.lastHold())
			}
			for _, live := range h.livePods() {
				if live.UID == pod.UID {
					t.Fatalf("the refused pod %s is still in the API; nothing deleted it", pod.Name)
				}
			}
			restarted := h.sawEvent(types.EventReasonRestartTriggered)
			switch policy {
			case types.RestartPolicyNone:
				if restarted {
					t.Fatalf("restart policy None rebuilds nothing on its own, yet a restart was recorded: %v", h.events)
				}
				if !budgetHoldNamedIt {
					t.Fatalf("no Budget hold named Instance %d as the one not serving while the roll waited; holds: %+v", refused, h.holds)
				}
				if !h.sawEventWith(types.EventReasonTerminalPodRecycled, pod.Name) || !h.sawEventWith(types.EventReasonTerminalPodRecycled, "OutOfcpu") {
					t.Fatalf("no event named the refused pod %s and its reason OutOfcpu: %v", pod.Name, h.events)
				}
			case types.RestartPolicyRecreateInstance:
				if !restarted {
					t.Fatalf("restart policy RecreateInstanceOnPodRestart rebuilds a Ready Instance whose pod is Failed, yet no restart was recorded: %v", h.events)
				}
			}
		})
	}
}

// TestReconcile_InstanceStillOnTheOldRevisionWhosePodTheKubeletRefused_RollRebuildsIt:
// four single-pod Instances roll in place under an unavailability budget
// of one and restart policy RecreateInstanceOnPodRestart. While Instance
// 0's in-place step is open, the node of Instance 3, which the roll has
// not reached, refuses its pod: the kubelet reports it Failed with
// OutOfcpu and the object stays in the API under the Instance's pod
// name. The budget holds a start on Instance 3 while Instance 0 is in
// flight, and with no pod left that could serve, the status publication
// writes the row Pending. The row is off the roll target, so the restart
// pass leaves it to the roll, and the roll's rebuild of a row with no
// live pod is the Create pass's under every restart policy: it deletes
// the refused pod with an event naming it and its reason and rebuilds
// the Instance on version 2 under the slot its own outage already holds.
// The roll finishes with four of four on version 2, the refused pod is
// gone, and no repair was recorded.
func TestReconcile_InstanceStillOnTheOldRevisionWhosePodTheKubeletRefused_RollRebuildsIt(t *testing.T) {
	const replicas = 4
	const refused = int32(3)
	h := offTargetCrashHarness(t, false, types.UpdateStrategyInPlaceIfPossible, 0, 1, types.RestartPolicyRecreateInstance, replicas)
	h.setTarget(h.revFixed, fixedImage)
	firstStepOpen := func() bool {
		row := h.instance(0)
		return row != nil && row.Phase == types.InstancePhaseUpdating &&
			h.untouchedOn(refused, h.revV1) && h.instanceServes(refused)
	}
	if !h.run(10, firstStepOpen) {
		h.dumpState("first step")
		t.Fatalf("Instance 0's in-place step never opened with Instance %d still serving v1", refused)
	}
	pod := h.rejectPod(refused, "OutOfcpu")
	h.events = nil
	h.holds = nil
	done := func() bool { return h.settledOn(h.revFixed, replicas) }
	invariant := func() { rollStaysWithinBudget(t, h, types.UpdateStrategyInPlaceIfPossible, 0, 1) }
	if !h.runWithInvariant(60, done, invariant) {
		h.dumpState("after the refusal")
		t.Fatalf("the roll never finished after the kubelet refused Instance %d's pod: last hold %+v", refused, h.lastHold())
	}
	for _, live := range h.livePods() {
		if live.UID == pod.UID {
			t.Fatalf("the refused pod %s is still in the API; nothing deleted it", pod.Name)
		}
	}
	if !h.sawEventWith(types.EventReasonTerminalPodRecycled, pod.Name) || !h.sawEventWith(types.EventReasonTerminalPodRecycled, "OutOfcpu") {
		t.Fatalf("no event named the refused pod %s and its reason OutOfcpu: %v", pod.Name, h.events)
	}
	if h.sawEvent(types.EventReasonRestartTriggered) {
		t.Fatalf("a row off the roll target is the roll's to rebuild, yet a repair was recorded: %v", h.events)
	}
}

// budgetFixture is a Component of replicas single-pod engine Instances on
// the prior revision under RecreatePod maxUnavailable 1 and restart policy
// None, with a serving pod for each index in serving and the extra pods
// given; every Instance is planned.
func budgetFixture(t *testing.T, rows []types.InstanceStatus, replicas int32, serving []int32, extra ...*corev1.Pod) *terminatingSurgeFixture {
	t.Helper()
	planned := make([]int32, 0, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		planned = append(planned, idx)
	}
	f := newTerminatingSurgeFixture(t, rows, planned, serving, extra...)
	f.in.DesiredSpec.Replicas = replicas
	f.plan.Replicas = replicas
	f.plan.UpdateStrategy = types.UpdateStrategy{
		Type:          types.UpdateStrategyRecreatePod,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
	}
	f.plan.RestartPolicy = types.RestartPolicyNone
	f.in.ObservedState.CurrentRevision = "llama-70b-engine-priorrev"
	return f
}

// servingRow is a Ready Instance on the prior revision with its one pod
// serving.
func servingRow(idx int32) types.InstanceStatus {
	return types.InstanceStatus{Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady,
		RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1}
}

// requireBudgetHoldOnServingInstance asserts that the fresh start on idx
// was denied by the per-Component unavailability budget of 1 and that the
// Instance keeps serving: no operation on its row, its pod still live.
func requireBudgetHoldOnServingInstance(t *testing.T, f *terminatingSurgeFixture, idx int32) {
	t.Helper()
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
		!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 2)") {
		t.Fatalf("the start on Instance %d must be denied by the unavailability budget, got %+v", idx, hold)
	}
	if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation != nil {
		t.Fatalf("Instance %d must not start while another Instance is down, got %+v", idx, row)
	}
	fresh := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(servingEnginePod(idx)), fresh); err != nil || fresh.DeletionTimestamp != nil {
		t.Fatalf("Instance %d's pod must stay in rotation, err=%v deleting=%v", idx, err, fresh != nil && fresh.DeletionTimestamp != nil)
	}
}

func TestReconcile_AHeldReplacementAndAMissingPodReportTheBudget(t *testing.T) {
	target := "llama-70b-engine-newtarget"
	held := servingRow(0)
	held.Phase = types.InstancePhaseFailed
	held.ServingPodCount = 0
	held.TargetRevision = target
	missing := held
	missing.Index = 1
	missing.PodCount = 0
	pod := enginePod("llama-70b", "prod", 0)
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
	pod.Status.Phase = corev1.PodRunning
	f := budgetFixture(t, []types.InstanceStatus{held, missing, servingRow(2)}, 3, []int32{2}, pod)
	partition := int32(2)
	f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
	f.pass()
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != target ||
		!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 3)") ||
		!strings.Contains(hold.Reason, "Instance 0 not serving") || !strings.Contains(hold.Reason, "Instance 1 not serving") {
		t.Fatalf("the failed replacement and the missing pod must both appear in the budget hold, got %+v", hold)
	}
	if row := f.in.ObservedState.Instance(2); row == nil || row.Operation != nil {
		t.Fatalf("instance 2 must keep serving while its peers are down, got %+v", row)
	}
}

func TestReconcile_AHeldFailureWithAServingSourceLeavesRoomForAPeer(t *testing.T) {
	held := servingRow(0)
	held.Phase = types.InstancePhaseFailed
	held.TargetRevision = updateTarget().Name
	held.ServingPodCount = 0
	f := budgetFixture(t, []types.InstanceStatus{held, servingRow(1)}, 2, []int32{0, 1})
	partition := int32(1)
	f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
	store := installTestAtomicMutationStore(&f.in)

	f.pass()

	if row := store.statuses[1]; row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the source pod still serves, so instance 1 can update at a limit of one: %+v", row)
	}
}

func TestReconcile_AHeldFailureCountsWhenTheNextPodRecovers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recovered bool
	}{
		{name: "the next pod serves again", recovered: true},
		{name: "the next pod still needs an update to recover"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := servingRow(0)
			held.Phase = types.InstancePhaseFailed
			held.TargetRevision = updateTarget().Name
			held.ServingPodCount = 0
			missing := servingRow(1)
			missing.PodCount, missing.ServingPodCount = 0, 0
			peer := servingRow(2)
			peer.ServingPodCount = 0
			earlier := servingEnginePod(2)
			setPodCondition(earlier, corev1.PodReady, corev1.ConditionFalse, time.Time{})
			current := earlier.DeepCopy()
			if tc.recovered {
				current = servingEnginePod(2)
			}
			f := budgetFixture(t, []types.InstanceStatus{held, missing, peer}, 3, nil, current)
			partition := int32(2)
			f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
			f.plan.UpdateStrategy.RollingUpdate.MaxUnavailable = intOrStringInt(2)
			f.deps.APIReader = f.c
			f.deps.Client = &agedPodCache{Client: f.c, pods: []corev1.Pod{*servingEnginePod(0), *earlier}}
			store := installTestAtomicMutationStore(&f.in)

			f.pass()

			op := store.statuses[2].Operation
			if !tc.recovered {
				if op == nil || op.Type != types.InstanceOperationUpdate {
					t.Fatalf("instance 2 cannot serve and needs its update, got %+v", op)
				}
				return
			}
			pod := &corev1.Pod{}
			err := f.c.Get(t.Context(), client.ObjectKeyFromObject(current), pod)
			if op != nil || err != nil || pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) {
				t.Fatalf("instances 0 and 1 are out, so instance 2 must keep serving: operation %+v, pod read %v, conditions %+v", op, err, pod.Status.Conditions)
			}
		})
	}
}

// requireStartAdmitted asserts that the fresh start on idx was admitted: an
// Update operation on its row and no hold reported.
func requireStartAdmitted(t *testing.T, f *terminatingSurgeFixture, idx int32) {
	t.Helper()
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold stands when every other Instance serves, got %+v", hold)
	}
	if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the start on Instance %d must be admitted, got %+v", idx, row)
	}
}

// A failed replacement can keep a peer from updating. The hold names the
// partition when lowering it would allow a retry, and the budget when it would still deny a start.
func TestReconcile_HeldAttemptsBudgetDenialReportsThePartitionHold(t *testing.T) {
	target := "llama-70b-engine-newtarget"
	heldRow := func(pods int32) types.InstanceStatus {
		return types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, PodCount: pods,
			RunningRevision: "llama-70b-engine-priorrev", TargetRevision: target,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: target}}
	}
	standingPod := func() *corev1.Pod {
		pod := enginePod("llama-70b", "prod", 0)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		return pod
	}
	partitioned := func(f *terminatingSurgeFixture) {
		one := int32(1)
		f.plan.UpdateStrategy.RollingUpdate.Partition = &one
	}

	t.Run("the failed replacement stands", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1)}, 2, []int32{1}, standingPod())
		partitioned(f)

		f.pass()

		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateRetryBlock || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "Instance 0") || !strings.Contains(hold.Reason, "partition of 1") ||
			!strings.Contains(hold.Reason, "lower the partition") ||
			!strings.Contains(hold.Reason, "push another revision to remove the failed pod") {
			t.Fatalf("the hold must name instance 0, the partition and both recovery actions, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("Instance 1 must not start while Instance 0 is down, got %+v", row)
		}
	})

	t.Run("the failed pod is gone", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(0), servingRow(1)}, 2, []int32{1})
		partitioned(f)

		f.pass()

		requireBudgetHoldOnServingInstance(t, f, 1)
		if hold := f.lastHold(); !strings.Contains(hold.Reason, "Instance 0") {
			t.Fatalf("the budget count must name the held Instance 0, got %+v", hold)
		}
	})

	t.Run("a rolled outage joins the count", func(t *testing.T) {
		rolled := types.InstanceStatus{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: target}
		rolledPod := enginePod("llama-70b", "prod", 2)
		rolledPod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
		rolledPod.Status.Phase = corev1.PodRunning
		rolledPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1), rolled}, 3, []int32{1}, standingPod(), rolledPod)
		partitioned(f)

		f.pass()

		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 3)") {
			t.Fatalf("a denial with mixed causes must stay the budget count, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("Instance 1 must not start while two Instances are down, got %+v", row)
		}
	})

	t.Run("zero unavailable blocks a start after release", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1)}, 2, []int32{1}, standingPod())
		partitioned(f)
		checkZeroUnavailableHold(t, f)
	})
}

func checkZeroUnavailableHold(t *testing.T, f *terminatingSurgeFixture) {
	t.Helper()
	rolling := f.plan.UpdateStrategy.RollingUpdate
	rolling.MaxSurge = intOrStringInt(1)
	rolling.MaxUnavailable = intOrStringInt(0)
	for _, partition := range []*int32{rolling.Partition, nil} {
		rolling.Partition = partition
		f.pass()
		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "unavailability budget 0 exhausted") {
			t.Errorf("a zero budget prevents a start with or without the partition, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("instance 1 must keep serving at a limit of zero, got %+v", row)
		}
	}
}

// A stopped rebuild of an engine that served keeps its outage slot: the
// roll holds a peer start at the budget until the rebuild serves again.
func TestReconcile_StoppedRebuildOfAnEngineThatServedKeepsItsOutageSlot(t *testing.T) {
	lastReady := metav1.NewTime(time.Unix(1, 0))
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	rows[3].ReadySince = &lastReady
	rows[3].RunningRevision = "engine-new-set"
	rows[3].PodCount, rows[3].ServingPodCount = 0, 0
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2})
	_, err := workloadstatus.StampRecreating(t.Context(), f.in, 3, f.target.Name, "replace the failed set", types.UpdateStrategyRecreatePod, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	row := f.in.ObservedState.Instance(3)
	if row.Operation == nil || row.RunningRevision != "" || row.ReadySince.IsZero() {
		t.Fatalf("the failed set should retain the earlier time it served, got %+v", row)
	}
	if stopped, err := workloadstatus.StampFailedParkingAttempt(t.Context(), f.in, 3, *row.Operation, nil, ""); err != nil || !stopped {
		t.Fatalf("stopping the replacement returned %t, %v", stopped, err)
	}
	f.pass()
	if peer := f.in.ObservedState.Instance(0); peer.Operation != nil {
		t.Fatalf("engine 0 started %s while only three of four engines served", peer.Operation.Step)
	}
	requireBudgetHoldOnServingInstance(t, f, 0)
	requireHoldNames(t, f.lastHold(), "Instance 3")
	if rebuilt := f.in.ObservedState.Instance(3); rebuilt == nil || rebuilt.Phase != types.InstancePhaseCreating {
		t.Fatalf("engine 3 should rebuild while the other three serve, got %+v", rebuilt)
	}
}

// With four engines serving and one allowed down, the first update can start while the fifth engine boots.
func TestReconcile_ScaleUpInstanceStillStartingSpendsNoBudget(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		fifth func() (*types.InstanceStatus, *corev1.Pod)
	}{
		{name: "the fifth pod is still starting", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			row := types.InstanceStatus{Index: 4, Incarnation: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods", TargetRevision: "llama-70b-engine-newtarget"}}
			return &row, liveEnginePod("llama-70b", "prod", 4, 0, "newtarget", now.Add(-10*time.Second))
		}},
		{name: "the fifth row is not published yet", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			return nil, nil
		}},
		{name: "the fifth Instance serves", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			row := servingRow(4)
			return &row, servingEnginePod(4)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fifthRow, fifthPod := tc.fifth()
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			var extra []*corev1.Pod
			if fifthRow != nil {
				rows = append(rows, *fifthRow)
			}
			if fifthPod != nil {
				extra = append(extra, fifthPod)
			}
			f := budgetFixture(t, rows, 5, []int32{0, 1, 2, 3}, extra...)

			f.pass()

			requireStartAdmitted(t, f, 0)
		})
	}
}

// A partition keeps one engine on version 1. Its outage delays the other engines only if it served.
func TestReconcile_HeldInstanceDown_SpendsTheBudgetOnlyIfItServed(t *testing.T) {
	brokenAt := metav1.NewTime(time.Date(2025, 12, 31, 23, 59, 0, 0, time.UTC))
	createdAt := time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC)
	waiting := func(pod *corev1.Pod, reason string) *corev1.Pod {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
		}}
		return pod
	}
	served := func() (types.InstanceStatus, *corev1.Pod) {
		row := servingRow(0)
		row.Phase = types.InstancePhaseFailed
		row.ServingPodCount = 0
		row.LastFailure = &types.InstanceTermination{Reason: "CrashLoopBackOff", Message: "back-off restarting failed container", Time: brokenAt}
		pod := enginePod("llama-70b", "prod", 0)
		pod.CreationTimestamp = metav1.NewTime(createdAt)
		pod.Status.Phase = corev1.PodRunning
		return row, waiting(pod, "CrashLoopBackOff")
	}
	neverServed := func() (types.InstanceStatus, *corev1.Pod) {
		row := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, PodCount: 1,
			LastFailure: &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: brokenAt}}
		return row, waiting(liveEnginePod("llama-70b", "prod", 0, 0, "priorrev", createdAt), "ImagePullBackOff")
	}
	cases := []struct {
		name   string
		engine func() (types.InstanceStatus, *corev1.Pod)
		held   bool
	}{
		{name: "engine 0 served, then its runner crashed", engine: served, held: true},
		{name: "engine 0 never served: its first create failed", engine: neverServed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row, pod := tc.engine()
			rows := []types.InstanceStatus{row, servingRow(1), servingRow(2), servingRow(3), servingRow(4)}
			f := budgetFixture(t, rows, 5, []int32{1, 2, 3, 4}, pod)
			partition := int32(1)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 1)
				return
			}
			requireStartAdmitted(t, f, 1)
		})
	}
}

// Each of four fresh starts needs the pause gate's approval before it can spend budget.
func TestReconcile_PausedRollOpensOnlyTheStartsThatFinishTheOpenBatch(t *testing.T) {
	cases := []struct {
		name  string
		gate  *bool
		check func(t *testing.T, f *terminatingSurgeFixture, started, asked int)
	}{
		{name: "no pause gate wired: nothing starts", check: assertPausedRollWithoutAGateStartsNothing},
		{name: "the next start would open a new batch: nothing starts", gate: ptr.To(false), check: assertPausedRollAskedForEveryStartAndOpenedNone},
		{name: "the start finishes the open batch: the first Instance starts", gate: ptr.To(true), check: assertPausedRollOpensTheFirstInstance},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			f := budgetFixture(t, rows, 4, []int32{0, 1, 2, 3})
			f.plan.Paused = true
			asked := 0
			if tc.gate != nil {
				answer := *tc.gate
				f.in.PauseGate = func() bool {
					asked++
					return answer
				}
			}

			f.pass()

			tc.check(t, f, updateStartsBelow(f, 4), asked)
		})
	}
}

// updateStartsBelow counts the Instances below n whose row holds an Update
// operation: the starts the pass opened.
func updateStartsBelow(f *terminatingSurgeFixture, n int32) int {
	started := 0
	for idx := int32(0); idx < n; idx++ {
		if row := f.in.ObservedState.Instance(idx); row != nil && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
			started++
		}
	}
	return started
}

func assertPausedRollWithoutAGateStartsNothing(t *testing.T, f *terminatingSurgeFixture, started, _ int) {
	t.Helper()
	if started != 0 || len(f.holds) != 0 {
		t.Fatalf("with no pause gate a paused Component starts nothing and runs no update pass, got %d started, holds %v", started, f.holds)
	}
}

func assertPausedRollAskedForEveryStartAndOpenedNone(t *testing.T, f *terminatingSurgeFixture, started, asked int) {
	t.Helper()
	if started != 0 || asked != 4 || len(f.holds) != 1 || f.holds[0] != nil {
		t.Fatalf("every start must be asked of the pause gate and none opened, with no hold reported: started %d, asked %d, holds %v", started, asked, f.holds)
	}
}

func assertPausedRollOpensTheFirstInstance(t *testing.T, f *terminatingSurgeFixture, started, _ int) {
	t.Helper()
	if started != 1 {
		t.Fatalf("the first Instance starts under the pause and the budget holds the rest, got %d started", started)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the start on Instance 0 must be admitted under the pause, got %+v", row)
	}
	// A start opened this pass, so the budget denial of the next Instance
	// is not reported, as it is not unpaused.
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("progress clears the budget denial of the Instances after the start, got %+v", hold)
	}
}

// TestReconcile_BrokenStableInstanceHoldsTheCanarySplit: 8 engines under
// RecreatePod with 1 Instance allowed down; engine 0's runner crashes at
// every start, or its image cannot be pulled, and under restart policy None
// with no grace configured no repair opens, so the Instance stays down. A
// canary step then holds 7 Instances and releases engine 7. Engine 0 is
// one Instance down already, so the split's rebuild of engine 7 waits on
// the unavailability budget; with engine 0 serving, the split starts.
func TestReconcile_BrokenStableInstanceHoldsTheCanarySplit(t *testing.T) {
	waitingPod := func(reason string) func(idx int32) *corev1.Pod {
		return func(idx int32) *corev1.Pod {
			pod := enginePod("llama-70b", "prod", idx)
			pod.CreationTimestamp = metav1.NewTime(time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC))
			pod.Status.Phase = corev1.PodPending
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  constants.MainContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
			}}
			return pod
		}
	}
	cases := []struct {
		name   string
		engine func(idx int32) *corev1.Pod
		held   bool
	}{
		{name: "engine 0 crashes at every start", engine: waitingPod("CrashLoopBackOff"), held: true},
		{name: "engine 0's image cannot be pulled", engine: waitingPod("ImagePullBackOff"), held: true},
		{name: "engine 0 serves", engine: servingEnginePod},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]types.InstanceStatus, 0, 8)
			for idx := int32(0); idx < 8; idx++ {
				rows = append(rows, servingRow(idx))
			}
			if tc.held {
				rows[0].ServingPodCount = 0
			}
			f := budgetFixture(t, rows, 8, []int32{1, 2, 3, 4, 5, 6, 7}, tc.engine(0))
			partition := int32(7)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 7)
				return
			}
			requireStartAdmitted(t, f, 7)
		})
	}
}

// TestReconcile_CrashLoopingStableInstanceHoldsTheRollBetweenItsCrashes: 4
// engines under RecreatePod with 1 Instance allowed down and a 30 s
// minReadySeconds window; engine 0's runner restarted after the Instance
// entered Ready and is Ready again, a crash loop read between two of its
// crashes. A canary step holds 3 Instances and releases engine 3. Engine 0
// has not held Ready for the window, so it counts as down and the start
// on engine 3 waits; once engine 0 has held Ready for the window the start
// is admitted.
func TestReconcile_CrashLoopingStableInstanceHoldsTheRollBetweenItsCrashes(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readySince := now.Add(-10 * time.Minute)
	restartedPod := func(readyAgainFor time.Duration) *corev1.Pod {
		pod := servingEnginePod(0)
		pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
		readyAgain := now.Add(-readyAgainFor)
		pod.Status.ContainerStatuses[0].RestartCount = 1
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second))}}
		pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(now.Add(-time.Hour)),
			FinishedAt: metav1.NewTime(readyAgain.Add(-3 * time.Second)),
		}}
		for i := range pod.Status.Conditions {
			switch pod.Status.Conditions[i].Type {
			case corev1.ContainersReady, corev1.PodReady:
				pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(readyAgain)
			}
		}
		return pod
	}
	cases := []struct {
		name          string
		readyAgainFor time.Duration
		held          bool
	}{
		{name: "Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, held: true},
		{name: "Ready again for the whole window", readyAgainFor: 40 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			rows[0].ReadySince = &metav1.Time{Time: readySince}
			f := budgetFixture(t, rows, 4, []int32{1, 2, 3}, restartedPod(tc.readyAgainFor))
			f.plan.MinReadySeconds = 30
			partition := int32(3)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 3)
				requireHoldNames(t, f.lastHold(), "Instance 0 not serving (pod ", "restarted since Ready, Ready again for less than the 30s window")
				return
			}
			requireStartAdmitted(t, f, 3)
		})
	}
}

// restartedEnginePod is the pod of a single-pod engine Instance whose
// runner the kubelet restarted three times, the last run Ready again for
// readyAgainFor; rev relabels it onto another revision when not empty.
func restartedEnginePod(idx int32, now time.Time, readyAgainFor time.Duration, rev string) *corev1.Pod {
	pod := servingEnginePod(idx)
	if rev != "" {
		pod.Labels[query.LabelRevisionHash] = rev
	}
	pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	readyAgain := now.Add(-readyAgainFor)
	pod.Status.ContainerStatuses[0].RestartCount = 3
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second))}}
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 137, Reason: "Error",
		StartedAt:  metav1.NewTime(readyAgain.Add(-20 * time.Second)),
		FinishedAt: metav1.NewTime(readyAgain.Add(-3 * time.Second)),
	}}
	for i := range pod.Status.Conditions {
		switch pod.Status.Conditions[i].Type {
		case corev1.ContainersReady, corev1.PodReady:
			pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(readyAgain)
		}
	}
	return pod
}

// TestReconcile_CrashLoopingInstanceWithNoReadyAnchorHoldsTheRoll: 4
// engines under RecreatePod with 1 Instance allowed down and restart
// policy None; one Instance's runner dies every few seconds and the
// kubelet restarts it, and its row records no time of entry into Ready (a
// row written before the engine kept one). The pod's own record shows the
// restarts, so the Instance counts as down until it has held Ready for the
// window: a canary step's start on a serving Instance is denied while the
// held Instance is Ready again for 5 s of a 30 s window, and so is the
// drain-first start of a revert while that Instance sits on the revision
// the revert returns to. Once the pod has held Ready for the window the
// start is admitted.
func TestReconcile_CrashLoopingInstanceWithNoReadyAnchorHoldsTheRoll(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name          string
		onTarget      bool
		readyAgainFor time.Duration
		held          bool
		// named is what the hold says about the crash-looping Instance.
		named []string
	}{
		{name: "held by a canary step, Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, held: true,
			named: []string{"Instance 0 not serving (pod ", "restarted, with no record of when the Instance entered Ready, Ready again for less than the 30s window"}},
		{name: "held by a canary step, Ready again for the whole window", readyAgainFor: 40 * time.Second},
		{name: "on the revision a revert returns to, Ready again for 5 s of a 30 s window", onTarget: true, readyAgainFor: 5 * time.Second, held: true,
			named: []string{"Instance 3 on revision ", "serving, not yet proven (pod ", "restarted, with no record of when the Instance entered Ready"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			var f *terminatingSurgeFixture
			start := int32(3)
			if tc.onTarget {
				rows[3].RunningRevision = "llama-70b-engine-newtarget"
				f = budgetFixture(t, rows, 4, []int32{0, 1, 2}, restartedEnginePod(3, now, tc.readyAgainFor, "newtarget"))
				start = 0
			} else {
				f = budgetFixture(t, rows, 4, []int32{1, 2, 3}, restartedEnginePod(0, now, tc.readyAgainFor, ""))
				partition := int32(3)
				f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}
			}
			f.plan.MinReadySeconds = 30

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, start)
				requireHoldNames(t, f.lastHold(), tc.named...)
				return
			}
			requireStartAdmitted(t, f, start)
		})
	}
}

// requireHoldNames requires the hold's reason to carry every text given,
// so the Instance a budget counts is named for the operator.
func requireHoldNames(t *testing.T, hold *types.RolloutHold, texts ...string) {
	t.Helper()
	for _, text := range texts {
		if hold == nil || !strings.Contains(hold.Reason, text) {
			t.Fatalf("the hold must name %q, got %+v", text, hold)
		}
	}
}

// Instance 3 has served for 5 of the required 30 seconds. With only one
// Instance allowed down, Instance 0 must wait and its hold must explain why.
func TestReconcile_RolledComebackHoldSaysProvingNotDown(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	rows[3].RunningRevision = "llama-70b-engine-newtarget"
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, restartedEnginePod(3, now, 5*time.Second, "newtarget"))
	f.plan.MinReadySeconds = 30

	f.pass()

	requireBudgetHoldOnServingInstance(t, f, 0)
	hold := f.lastHold()
	requireHoldNames(t, hold, "Instance 3 on revision llama-70b-engine-newtarget serving, not yet proven (pod ")
	if strings.Contains(hold.Reason, "not serving") {
		t.Fatalf("the hold must not call a serving Instance not serving, got %q", hold.Reason)
	}
}

func TestReconcile_RolledHoldWaitsForPodReady(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pod := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, pod)
	rows[3].RunningRevision = f.target.Name
	f.plan.MinReadySeconds = 30

	f.pass()

	requireBudgetHoldOnServingInstance(t, f, 0)
	requireHoldNames(t, f.lastHold(), "Instance 3 on revision "+f.target.Name+" not serving")
}

// Six failed replacements occupy surge slots. A new instance still starting leaves one drain available.
func TestReconcile_KeptFailedReplacementsBesideAStartingScaleUp(t *testing.T) {
	const replicas = 25
	const kept = 6
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "DeadlineExceeded", Message: "Update/Surge exceeded InstanceReadyTimeout", Time: metav1.NewTime(now.Add(-time.Minute))}
	build := func(t *testing.T, strategy types.UpdateStrategy, scaleUpServes bool) *terminatingSurgeFixture {
		t.Helper()
		var rows []types.InstanceStatus
		var serving []int32
		var extra []*corev1.Pod
		for idx := int32(0); idx < replicas-1; idx++ {
			row := servingRow(idx)
			if idx < kept {
				row.Phase = types.InstancePhaseFailed
				row.TargetRevision = "llama-70b-engine-crashrev"
				row.PodCount = 2
				row.LastFailure = failure
				extra = append(extra, liveEnginePod("llama-70b", "prod", idx, 1, "crashrev", now))
			}
			rows = append(rows, row)
			serving = append(serving, idx)
		}
		if scaleUpServes {
			rows = append(rows, servingRow(replicas-1))
			serving = append(serving, replicas-1)
		} else {
			rows = append(rows, types.InstanceStatus{Index: replicas - 1, Incarnation: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods", TargetRevision: "llama-70b-engine-crashrev"}})
			extra = append(extra, liveEnginePod("llama-70b", "prod", replicas-1, 0, "crashrev", now.Add(-10*time.Second)))
		}
		f := budgetFixture(t, rows, replicas, serving, extra...)
		f.plan.UpdateStrategy = strategy
		return f
	}
	surge := types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(1), MaxUnavailable: intOrStringInt(0)}}
	recreate := types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)}}

	t.Run("the selection reads both terms", func(t *testing.T) {
		f := build(t, surge, false)
		snapshot := workload.NewObservedSnapshot(f.deps, f.in, types.ComponentEngine, f.in.ObservedState.InstanceStatuses)
		d, err := workload.Plan(context.Background(), f.in, f.plan, f.target, snapshot)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil {
			t.Fatalf("want an update action; actions = %v", actionKinds(d))
		}
		if got := ua.Update.NotServingOutsideRoll; len(got) != 0 {
			t.Fatalf("NotServingOutsideRoll = %v, want none: Instance %d never served and holds no slot", got, replicas-1)
		}
		if got := len(ua.Update.ExtraPodSurge.LiveSlotsByInstance); got != kept {
			t.Fatalf("%d Instances hold a kept replacement as a surge slot, want %d", got, kept)
		}
	})

	t.Run("SurgeThenDrain maxSurge 1 starts one holder of a kept pod", func(t *testing.T) {
		f := build(t, surge, false)

		f.pass()

		var started []int32
		for idx := int32(0); idx < replicas; idx++ {
			row := f.in.ObservedState.Instance(idx)
			if row != nil && row.Phase == types.InstancePhaseUpdating && row.Operation != nil && row.Operation.Step == types.UpdateStepSurge {
				started = append(started, idx)
			}
		}
		if len(started) != 1 || started[0] >= kept {
			t.Fatalf("the fix must start exactly one Instance that keeps a failed replacement, started %v; hold %+v", started, f.holds)
		}
		if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(liveEnginePod("llama-70b", "prod", started[0], 1, "crashrev", now)), &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the start must evict its own kept replacement, got %v", err)
		}
		for idx := int32(kept); idx < replicas-1; idx++ {
			if row := f.in.ObservedState.Instance(idx); row == nil || row.Phase != types.InstancePhaseReady || row.Operation != nil {
				t.Fatalf("Instance %d keeps no failed replacement and must wait, got %+v", idx, row)
			}
		}
		if row := f.in.ObservedState.Instance(replicas - 1); row == nil || row.Phase != types.InstancePhaseCreating {
			t.Fatalf("the starting Instance keeps starting, got %+v", row)
		}
		if got := f.surgePods(); len(got) != 0 {
			t.Fatalf("no surge pod may be created before the eviction is observed, got %v", got)
		}
	})

	t.Run("RecreatePod maxUnavailable 1 starts beside the starting Instance", func(t *testing.T) {
		f := build(t, recreate, false)

		f.pass()

		requireStartAdmitted(t, f, 0)
		for idx := int32(1); idx < replicas-1; idx++ {
			if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation != nil {
				t.Fatalf("one Instance allowed down: Instance %d must wait behind Instance 0, got %+v", idx, row)
			}
		}
	})

	t.Run("RecreatePod maxUnavailable 1 starts once the scale-up serves", func(t *testing.T) {
		f := build(t, recreate, true)

		f.pass()

		requireStartAdmitted(t, f, 0)
	})
}

// TestReconcile_FailedGangSurge_StrategyEditRecreateAnswersToTheBudget:
// two leader+worker gangs serve v1 under SurgeThenDrain with maxSurge 1
// and maxUnavailable 1, and the operator pushes a revision whose pods
// never pass readiness. Gang 0 surges a replacement; gang 1 waits on the
// surge budget. The operator then edits the strategy to RecreatePod: gang
// 1 is the one Instance the unavailability budget lets down, so it is
// drained and rebuilt at once, and its rebuilt set never comes up. The
// ready timeout ends gang 0's surge: the row reads Failed at its Surge
// step with the claim kept and its own members still serving. The pass
// that reads the edit over that row opens a recreate, which drains a
// source that still serves, so it answers to the unavailability budget
// like any drain-first start: while gang 1 is down, gang 0 keeps serving
// and stays Failed on its claim. A corrective push then brings gang 1 up
// on the fix, and only then is gang 0 recreated; at no pass are both gangs
// out of serving.
func TestReconcile_FailedGangSurge_StrategyEditRecreateAnswersToTheBudget(t *testing.T) {
	const replicas = 2
	none := types.RestartPolicyNone
	h := offTargetCrashHarness(t, true, types.UpdateStrategySurgeThenDrain, 1, 1, none, replicas)
	// The ready timeout is what ends a surge whose replacement never turns
	// Ready.
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	// Version 2: version 1's image behind a readiness check its leader
	// never passes.
	neverReadySpec := h.podSpec(goodImage)
	neverReadySpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
	}}
	revNeverReady := h.ensureRevision(neverReadySpec)
	pushNeverReady := func() {
		h.setTarget(revNeverReady, goodImage)
		h.desired.PodSpec = neverReadySpec
	}
	pushNeverReady()
	if !h.run(10, func() bool { return h.surgeOpen(0) && len(h.podsOf(2)) == 2 }) {
		h.dumpState("surge toward the never-Ready revision")
		t.Fatalf("gang 0 never opened its surge with a replacement at index 2")
	}
	// The edit lands while the surge is in flight. The recreate it opens on
	// gang 1 runs under a longer deadline, so only the surge's ready timeout
	// elapses in the window the test reads.
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	pushNeverReady()
	recreating := func(idx int32) bool {
		s := h.instance(idx)
		return s != nil && s.Phase == types.InstancePhaseUpdating && s.Operation != nil &&
			s.Operation.Type == types.InstanceOperationUpdate && s.Operation.Step == types.UpdateStepDrain
	}
	if !h.run(10, func() bool { return recreating(1) && !h.instanceServes(1) }) {
		h.dumpState("edit to recreate")
		t.Fatalf("gang 1 was not drained by the recreate the edited strategy opens")
	}
	failedOnItsClaim := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == types.InstancePhaseFailed && s.Operation != nil &&
			s.Operation.Step == types.UpdateStepSurge && s.Operation.SurgeIndex != nil
	}
	oneGangServes := func() {
		if !h.instanceServes(0) && !h.instanceServes(1) {
			h.dumpState("both gangs down")
			t.Fatalf("both gangs are out of serving under an unavailability budget of 1; last hold %+v", h.lastHold())
		}
	}
	if !h.runWithInvariant(20, failedOnItsClaim, oneGangServes) {
		h.dumpState("ready timeout")
		t.Fatalf("the ready timeout never left gang 0 Failed at its Surge step with its claim kept")
	}
	// The passes that read the edit over the Failed source: with gang 1
	// down the recreate waits and gang 0 keeps serving on its claim.
	h.runWithInvariant(4, func() bool { return false }, func() {
		oneGangServes()
		if !failedOnItsClaim() || !h.instanceServes(0) {
			h.dumpState("edit read over the Failed source")
			t.Fatalf("gang 0 left its Failed surge claim while gang 1 was down: %+v", h.instance(0))
		}
	})
	if !recreating(1) {
		t.Fatalf("gang 1's recreate must still be in flight for the reading above to hold, got %+v", h.instance(1))
	}
	// The fix is pushed: gang 1 comes up on it first, and only once it
	// serves does the recreate of gang 0 open, with one gang serving at
	// every pass. The run stops at that start: the wave that then reaps the
	// released replacement index needs the adapter this harness does not
	// wire.
	h.setTarget(h.revFixed, fixedImage)
	gang1ServesTheFix := false
	if !h.runWithInvariant(60, func() bool { return recreating(0) }, func() {
		oneGangServes()
		if s := h.instance(1); s != nil && s.RunningRevision == h.revFixed.Name && h.instanceServes(1) {
			gang1ServesTheFix = true
		}
		if recreating(0) && !gang1ServesTheFix {
			h.dumpState("corrective push")
			t.Fatalf("the recreate of gang 0 opened before gang 1 served the fix")
		}
	}) {
		h.dumpState("corrective push")
		t.Fatalf("the recreate of gang 0 never opened once gang 1 served the fix; last hold %+v", h.lastHold())
	}
}

// TestReconcile_InPlaceRetargetAcrossPairingProtocolsGoesThroughTheGate: a
// prefill patched in place changes its pairing protocol twice, one pass
// apart. The coordination gate admits the first patch (a decoder serves
// the new protocol) and the pod is relabelled onto it; the spec then names
// a third protocol before the promote. The attempt finishes on the
// revision the gate admitted, with the pod still on that protocol, and the
// third protocol is a fresh start the gate is asked about with the
// admitted revision as the one the pod runs; a denial leaves the pod on the
// admitted protocol, an admission moves it on. The gate is never bypassed
// by the retarget: a pod moved straight to the third protocol would serve
// beside no decoder of it.
func TestReconcile_InPlaceRetargetAcrossPairingProtocolsGoesThroughTheGate(t *testing.T) {
	scheme := makeScheme(t)
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
	revisionOn := func(hash, protocol string) *appsv1.ControllerRevision {
		raw, err := json.Marshal(revision.DataPayload{PodSpec: spec, PairingProtocol: &protocol})
		if err != nil {
			t.Fatalf("marshal revision %s: %v", hash, err)
		}
		cr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-" + hash, Namespace: "prod"}}
		cr.Data.Raw = raw
		return cr
	}
	first, second, third := revisionOn("firsthash", "pair-v1"), revisionOn("secondhash", "pair-v2"), revisionOn("thirdhash", "pair-v3")
	labels := testfixture.PodLabels("llama-70b", types.ComponentEngine, 0, "default", 1, 0)
	labels[query.LabelRevisionHash] = "firsthash"
	labels[query.LabelPairingProtocol] = "pair-v1"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-70b-engine-0-default-0",
			Namespace: "prod",
			Labels:    labels,
		},
		Spec: *spec.DeepCopy(),
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Image: "test:v1", Ready: true}},
		},
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine", Namespace: "prod"},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: first.Name, PodCount: 1, ServingPodCount: 1},
		}},
	}
	live := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithObjects(first, second, third, ir, pod).
		Build()
	deps := types.Deps{Client: live, APIReader: live}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  1,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		InstanceReadyTimeout: 30 * time.Minute,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceIfPossible,
			RollingUpdate: &types.RollingUpdate{MaxUnavailable: intOrStringInt(1)},
		},
	}

	// The gate records the revision each fresh start is consulted with and
	// answers as the decoder side allows: a partner serves the admitted
	// protocol, and none serves the third one until the test says so.
	var consulted []string
	var lastHold *types.RolloutHold
	thirdServedByADecoder := false
	pass := func(target *appsv1.ControllerRevision) {
		t.Helper()
		in := minimalInput(t)
		in.DesiredSpec.PodSpec = spec
		isvc := in.OwnerObject.(*v1beta1.InferenceService)
		current := &v1beta1.InferenceReplica{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(ir), current); err != nil {
			t.Fatalf("get InferenceReplica: %v", err)
		}
		for _, status := range current.Status.InstanceStatuses {
			in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, v1beta1convert.InstanceStatusToWorkload(status))
		}
		in.MutateInstance = roundTripMutateInstance(live, isvc, types.ComponentEngine)
		in.UpdateGate = func(_ int32, fromRevision string, _ types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
			consulted = append(consulted, fromRevision)
			if target == third && !thirdServedByADecoder {
				return false, types.RolloutHoldGatePairing, "no serving decoder runs cohort pair-v3 yet"
			}
			return true, "", ""
		}
		in.RecordRolloutHold = func(hold *types.RolloutHold) { lastHold = hold }
		if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
			t.Fatalf("Reconcile toward %s: %v", target.Name, err)
		}
	}
	podReads := func() (protocol, hash string) {
		t.Helper()
		got := &corev1.Pod{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod: %v", err)
		}
		return got.Labels[query.LabelPairingProtocol], got.Labels[query.LabelRevisionHash]
	}
	row := func() *v1beta1.OMENativeInstanceStatus {
		t.Helper()
		status := instanceStatusByIndex(live, &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod"}}, v1beta1.EngineComponent, 0)
		if status == nil {
			t.Fatalf("instance 0 status not found")
		}
		return status
	}

	// The first change: the gate admits the patch toward pair-v2 and the pod
	// is relabelled onto it.
	pass(second)
	if !slices.Equal(consulted, []string{first.Name}) {
		t.Fatalf("the first patch is consulted with the revision the pod runs: %v", consulted)
	}
	if protocol, hash := podReads(); protocol != "pair-v2" || hash != "secondhash" {
		t.Fatalf("the admitted patch relabels the pod onto pair-v2: protocol=%q hash=%q", protocol, hash)
	}
	if s := row(); s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.TargetRevision != second.Name {
		t.Fatalf("the attempt is open toward the admitted revision: %+v", s)
	}

	// The second change lands before the promote: the attempt finishes on
	// the admitted revision and the pod keeps pair-v2.
	pass(third)
	if protocol, hash := podReads(); protocol != "pair-v2" || hash != "secondhash" {
		t.Fatalf("the pod must keep the protocol the gate admitted it onto until the gate admits the next one: protocol=%q hash=%q", protocol, hash)
	}
	if s := row(); s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != second.Name {
		t.Fatalf("the attempt must promote onto the admitted revision: phase=%s running=%s operation=%+v", s.Phase, s.RunningRevision, s.Operation)
	}
	if len(consulted) != 1 {
		t.Fatalf("finishing the admitted attempt is not a start: consulted %v", consulted)
	}

	// The third protocol is a fresh start: consulted with the admitted
	// revision as the one the pod runs, held while no decoder serves it.
	pass(third)
	if !slices.Equal(consulted, []string{first.Name, second.Name}) {
		t.Fatalf("the start toward pair-v3 is consulted with the admitted revision: %v", consulted)
	}
	if lastHold == nil || lastHold.Gate != types.RolloutHoldGatePairing {
		t.Fatalf("the start toward pair-v3 is held under the Pairing gate: %+v", lastHold)
	}
	if protocol, _ := podReads(); protocol != "pair-v2" {
		t.Fatalf("a held start moves nothing: protocol=%q", protocol)
	}

	// A decoder serves pair-v3: the start is admitted and the pod moves on.
	thirdServedByADecoder = true
	pass(third)
	if protocol, hash := podReads(); protocol != "pair-v3" || hash != "thirdhash" {
		t.Fatalf("the admitted start relabels the pod onto pair-v3: protocol=%q hash=%q", protocol, hash)
	}
	pass(third)
	if s := row(); s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != third.Name {
		t.Fatalf("the Instance promotes onto pair-v3: phase=%s running=%s", s.Phase, s.RunningRevision)
	}
}

// TestReconcile_BudgetTwo_ServingUnprovenStartIsCountedOnce: 4 engines
// serve version 1 under RecreatePod in one rollingUpdate group that allows
// 2 Instances down, the Component's own maxUnavailable 2 as well, restart
// policy None and a 60 s window. The kubelet restarted Instance 0's runner
// and it is Ready again for 5 s, so the group's gate counts Instance 0 as
// down on its own. Version 2 is pushed. The start on Instance 0 opens with
// no consult and charges the gate nothing; the one consult of the pass,
// for Instance 1, carries no start in flight and is admitted beside
// Instance 0, so 2 Instances roll under a budget of 2. Instances 2 and 3
// wait on the Component's budget.
func TestReconcile_BudgetTwo_ServingUnprovenStartIsCountedOnce(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	two := intstr.FromInt32(2)
	in, plan, _ := crashLoopRepairFixture(t, 4, &two)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{restartedEnginePod(0, now, 5*time.Second, ""), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(two)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).Build()
	target := updateTarget()
	var consults []int32
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		// The adapter hands the gate one pod list for the whole pass.
		allowed, held, reason := coordination.EvaluateInstanceUpdateGate(ctx, c, isvc, v1beta1.EngineComponent, &index, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight.Surge, inFlight.Unavailable, func() ([]*corev1.Pod, error) { return pods, nil })
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1}) {
		t.Fatalf("starts opened on Instances %v, want [0 1]: the start on Instance 0 must not spend the group budget twice", started)
	}
	if !slices.Equal(consults, []int32{0}) {
		t.Fatalf("gate consults carried in-flight %v, want one consult carrying 0: the start on Instance 0 is not put to the gate and charges it nothing", consults)
	}
}

// With room for two rebuilds, the third request must wait even when the
// group sees the rows written by the first two requests.
func TestReconcile_GroupBudget_ThePassOpensItsWholeBudgetOnLiveRows(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	two := intstr.FromInt32(2)
	four := intstr.FromInt32(4)
	in, plan, _ := crashLoopRepairFixture(t, 4, &four)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{servingEnginePod(0), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(two)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).WithStatusSubresource(isvc, replica).Build()
	target := updateTarget()
	var consults []int32
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		// The adapter hands the gate one pod list for the whole pass.
		allowed, held, reason := coordination.EvaluateUpdateGateForPass(ctx, c, isvc, v1beta1.EngineComponent, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight, func() ([]*corev1.Pod, error) { return pods, nil })
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	mirrorPassWritesToReplica(c, &in, store, replica)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1}) {
		t.Fatalf("starts opened on Instances %v, want [0 1]: the pass's own starts must be counted once", started)
	}
	if !slices.Equal(consults, []int32{0, 1, 2, 2}) {
		t.Fatalf("gate consults carried in-flight %v, want [0 1 2 2]: the third consult is the first the budget refuses", consults)
	}
}

// mirrorPassWritesToReplica routes the pass's row writes onto the fake
// replica's rows as well, as the adapter writes them: the group's gate reads
// the replica live, so it sees the rows the pass itself opened.
func mirrorPassWritesToReplica(c client.Client, in *types.ReconcileInput, store *testAtomicMutationStore, replica *v1beta1.InferenceReplica) {
	mirror := func(ctx context.Context, idx int32) error {
		s := store.status(idx)
		if s == nil {
			return nil
		}
		fresh := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(replica), fresh); err != nil {
			return err
		}
		next := v1beta1convert.InstanceStatusFromWorkload(*s)
		for i := range fresh.Status.InstanceStatuses {
			if fresh.Status.InstanceStatuses[i].Index == idx {
				fresh.Status.InstanceStatuses[i] = next
				break
			}
		}
		return c.Status().Update(ctx, fresh)
	}
	mutate := in.MutateInstance
	in.MutateInstance = func(ctx context.Context, idx int32, mutateRow func(*types.InstanceStatus) bool) error {
		if err := mutate(ctx, idx, mutateRow); err != nil {
			return err
		}
		return mirror(ctx, idx)
	}
	apply := in.ApplyInstanceMutations
	in.ApplyInstanceMutations = func(ctx context.Context, muts []types.InstanceMutation) error {
		if err := apply(ctx, muts); err != nil {
			return err
		}
		for _, m := range muts {
			if m.Remove {
				continue
			}
			if err := mirror(ctx, m.Index); err != nil {
				return err
			}
		}
		return nil
	}
}

// One engine is already down. Its rebuild needs no extra slot. With room
// for three outages, two healthy engines can update and the last must wait.
func TestReconcile_GroupBudget_ACrashLoopingInstanceBesideThePassesStartsSpendsOneSlot(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	three := intstr.FromInt32(3)
	four := intstr.FromInt32(4)
	in, plan, _ := crashLoopRepairFixture(t, 4, &four)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{restartedEnginePod(0, now, 5*time.Second, ""), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(three)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).WithStatusSubresource(isvc, replica).Build()
	target := updateTarget()
	var consults []int32
	var lastReason string
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		allowed, held, reason := coordination.EvaluateUpdateGateForPass(ctx, c, isvc, v1beta1.EngineComponent, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight, func() ([]*corev1.Pod, error) { return pods, nil })
		if !allowed {
			lastReason = reason
		}
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	mirrorPassWritesToReplica(c, &in, store, replica)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1, 2}) {
		t.Fatalf("starts opened on Instances %v, want [0 1 2]: Instance 0's start is charged to nothing and the pass opens its budget beside it", started)
	}
	if !slices.Equal(consults, []int32{0, 1, 2}) {
		t.Fatalf("gate consults carried in-flight %v, want [0 1 2]: the start on Instance 0 is not put to the gate", consults)
	}
	const wantHold = "unavailable budget 3 exhausted (current 1, in-flight 2, would become 4)"
	if !strings.Contains(lastReason, wantHold) {
		t.Fatalf("the last engine's start was refused with %q, want it to count Instance 0's own outage once: %q", lastReason, wantHold)
	}
}

// rollingGroupISVC is a service whose one rollingUpdate group holds the
// engine alone, allows no surge and maxUnavailable Instances down, with a
// run open on that plan.
func rollingGroupISVC(maxUnavailable intstr.IntOrString) *v1beta1.InferenceService {
	zero := intstr.FromInt32(0)
	group := v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{MaxSurge: &zero, MaxUnavailable: &maxUnavailable},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
		Spec:       v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "run-1",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: group}}},
	}}
	return isvc
}

// firstBatchDown rolls h to the fixed revision behind a gate that admits
// batch Instances at a time, until the first batch is out of rotation. It
// returns the Instances of that batch.
func firstBatchDown(t *testing.T, h *recoveryHarness, batch int32) []int32 {
	t.Helper()
	h.gate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		if escalation.CurrentUnavailableInFlight(h.irStatuses()) >= batch {
			return false, types.RolloutHoldGateBudget, "the batch is full"
		}
		return true, "", ""
	}
	h.setTarget(h.revFixed, fixedImage)
	if !h.run(20, func() bool { return escalation.CurrentUnavailableInFlight(h.irStatuses()) == batch }) {
		h.dumpState("first batch")
		t.Fatalf("the first batch of %d Instances never went down", batch)
	}
	var down []int32
	for _, row := range h.irStatuses() {
		if row.Phase == types.InstancePhaseUpdating {
			down = append(down, row.Index)
		}
	}
	return down
}

// gateThatAdmitsEveryStart puts a gate in front of h that says yes to every
// start. asks counts the times it is asked, and behind the times it is
// asked while the row of an Instance in down does not name target yet.
func gateThatAdmitsEveryStart(h *recoveryHarness, down []int32, target string) (asks, behind *int) {
	asks, behind = new(int), new(int)
	h.gate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		*asks++
		for _, idx := range down {
			if row := h.instance(idx); row == nil || row.TargetRevision != target {
				*behind++
			}
		}
		return true, "", ""
	}
	return asks, behind
}

// rollStaysOnTheNewTarget fails the test when more Instances are out of
// rotation than the budget allows. It also fails when a pod created since
// movedAt runs another image than the new target's.
func rollStaysOnTheNewTarget(t *testing.T, h *recoveryHarness, replicas, budget int32, movedAt time.Time, image string) {
	t.Helper()
	if out := replicas - h.servingInstances(); out > budget {
		h.dumpState("over the budget")
		t.Fatalf("%d Instances are out of rotation, and the budget is %d", out, budget)
	}
	for _, pod := range h.livePods() {
		if !pod.CreationTimestamp.Time.Before(movedAt) && pod.Spec.Containers[0].Image != image {
			h.dumpState("pod created off the new target")
			t.Fatalf("pod %s was created on %s after the target moved to %s", pod.Name, pod.Spec.Containers[0].Image, image)
		}
	}
}

// TestReconcile_TargetMovesWithABatchDown_NoStartBeyondTheBudget: six
// single-pod Instances roll by recreate, two at a time behind a rollout
// group's gate. Both Instances of the first batch are down when the target
// moves: on to a third revision, or back to the revision the fleet started
// on. The pass that first sees the new target points both Instances at it
// before it asks about any other start. From then on the gate says yes to
// every start, and still no third Instance goes down: the Component's own
// budget counts both as down, whichever revision their rows name. With one
// slot left in that budget a second push asks the gate once, and both rows
// name the new target when it is asked. Every pod created after the move
// runs the new target, and the roll ends on it.
func TestReconcile_TargetMovesWithABatchDown_NoStartBeyondTheBudget(t *testing.T) {
	const replicas, batch = 6, 2
	for _, tc := range []struct {
		name   string
		budget int32
		back   bool
		asks   int
	}{
		{name: "a second push with the budget full", budget: batch},
		{name: "a second push with one slot left", budget: batch + 1, asks: 1},
		{name: "a rollback with the budget full", budget: batch, back: true},
		{name: "a rollback with one slot left", budget: batch + 1, back: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, tc.budget, types.RestartPolicyRecreateInstance, replicas)
			down := firstBatchDown(t, h, batch)
			target, image := h.revV1, goodImage
			if tc.back {
				h.setTarget(target, image)
			} else {
				image = correctedImage
				target = h.pushRevision(image)
			}
			movedAt := h.clk.Now()
			asks, behind := gateThatAdmitsEveryStart(h, down, target.Name)
			h.step()
			if *asks != tc.asks || *behind != 0 {
				h.dumpState("the pass that first saw the new target")
				t.Fatalf("the pass that first saw the new target asked the gate %d time(s), want %d, and %d time(s) with the row of a down Instance still on the previous target", *asks, tc.asks, *behind)
			}
			done := func() bool { return h.settledOn(target, replicas) }
			if !h.runWithInvariant(120, done, func() { rollStaysOnTheNewTarget(t, h, replicas, tc.budget, movedAt, image) }) {
				h.dumpState("after the move")
				t.Fatalf("the roll never ended on the new target: it holds on %+v", h.lastHold())
			}
		})
	}
}

func TestReconcile_RestartOfAnEarlierSetKeepsTheServingVersionInTraffic(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	current := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	current.Labels[query.LabelInstanceIncarnation] = "2"
	old := servingEnginePod(3)
	old.Name = query.PodName(old.Labels[constants.InferenceServicePodLabelKey], types.ComponentEngine, 3, "worker", 0)
	old.UID = "old-worker"
	old.Labels[query.LabelRevisionHash] = "priorrev"
	old.Labels[query.LabelInstanceIncarnation] = "1"
	old.Labels[query.LabelRunner] = "worker"
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, old, current)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	f.plan.MinReadySeconds = 30
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	f.in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: f.target.Name, State: types.RetryBlockRetryInProgress, AttemptsStarted: 1}}
	rows[3].Incarnation = 2
	rows[3].RunningRevision = f.target.Name
	rows[3].Phase = types.InstancePhaseRestarting
	rows[3].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	f.plan.Instances[3].Incarnation = 2
	f.pass()
	remaining := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(current), remaining); err != nil || !podreadiness.ReadyAndServing(remaining) {
		t.Fatalf("could not stage a serving target pod after the restart: pod=%s, err=%v", current.Name, err)
	}
	stored := &corev1.Pod{}
	err := f.c.Get(context.Background(), client.ObjectKeyFromObject(old), stored)
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if err == nil && podreadiness.IsServing(stored) {
		t.Fatalf("the old worker did not drain: row=%+v", rows[3])
	}
	hold := f.lastHold()
	requireHoldNames(t, hold, "Instance 3 on revision "+f.target.Name+" serving, not yet proven")
	if strings.Contains(hold.Reason, "took Instance 3 out of traffic") {
		t.Fatalf("the restart removed the old worker, but %s on the target still serves: %s", current.Name, hold.Reason)
	}
}

func TestRestartReportsOnlyItsOwnTrafficChange(t *testing.T) {
	t.Run("restart waits for the Service", func(t *testing.T) { checkRestartAfterUpdateDrain(t, true) })
	t.Run("restart deletes the pod", func(t *testing.T) { checkRestartAfterUpdateDrain(t, false) })
}

func checkRestartAfterUpdateDrain(t *testing.T, keep bool) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pod := restartedEnginePod(0, now, 5*time.Second, "newtarget")
	rows := []types.InstanceStatus{servingRow(0)}
	f := budgetFixture(t, rows, 1, nil, pod)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	rows[0].RunningRevision = f.target.Name
	rows[0].Incarnation = 2
	rows[0].Phase = types.InstancePhaseRestarting
	rows[0].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	f.plan.Instances[0].Incarnation = 2
	if keep {
		name := query.PerRevisionServiceName(f.in.Key.OwnerName, f.plan.Component, pod.Labels[query.LabelRevisionHash])
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: name}}
		if err := f.c.Create(ctx, svc); err != nil {
			t.Fatal(err)
		}
	}
	if err := podreadiness.MarkPodNotServing(ctx, f.c, f.c, pod, podreadiness.WriterUpdateInPlace, "update"); err != nil {
		t.Fatal(err)
	}
	if !podreadiness.ReadyAndServing(pod) {
		t.Fatal("planner did not read a serving pod")
	}
	batch := workloadops.NewRestartBatch(f.deps, f.in)
	_, err := batch.Advance(ctx, f.deps, f.in, f.plan, f.plan.Instances[0], f.target, "", []*corev1.Pod{pod})
	if err != nil {
		t.Fatal(err)
	}
	current := &corev1.Pod{}
	err = f.c.Get(ctx, client.ObjectKeyFromObject(pod), current)
	if keep {
		if err != nil {
			t.Fatal(err)
		}
		key := podreadiness.Message{UserAgent: podreadiness.WriterRestartDrain, Key: "0-2"}
		if !podreadiness.ContainsNotReadyKey(current, key) {
			t.Fatal("restart did not add its own key")
		}
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("wanted the restart to delete the pod, got %v", err)
	}
	if ids := batch.OutOfTraffic(); len(ids) != 0 {
		t.Fatalf("the update had closed the only serving gate before restart wrote its key, but restart reports draining %v", ids)
	}
}

func TestReconcile_RestartReportsHowManyGangPodsItDrained(t *testing.T) {
	for _, tc := range []struct {
		name        string
		updateFirst bool
		note        string
	}{
		{"restart closes both gates", false, "restart took Instance 3 out of traffic"},
		{"update closes the leader's gate first", true, "restart drained 1 of the 2 target pods the roll observed for Instance 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, leader := newGangRestartFixture(t)
			if tc.updateFirst {
				closeLeaderBeforeRestart(f, leader)
			}
			f.pass()
			hold := f.lastHold()
			requireHoldNames(t, hold, "Instance 3 on revision "+f.target.Name+" serving, not yet proven", "25s left", tc.note)
			if tc.updateFirst && strings.Contains(hold.Reason, "restart took Instance 3 out of traffic") {
				t.Fatalf("the leader had already left traffic when the restart drained the worker: %s", hold.Reason)
			}
		})
	}
}

func newGangRestartFixture(t *testing.T) (*terminatingSurgeFixture, *corev1.Pod) {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	leader := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	worker := leader.DeepCopy()
	owner := leader.Labels[constants.InferenceServicePodLabelKey]
	leader.Name = query.PodName(owner, types.ComponentEngine, 3, types.RunnerLeader, 0)
	leader.Labels[query.LabelRunner] = types.RunnerLeader
	worker.Name = query.PodName(owner, types.ComponentEngine, 3, types.RunnerWorker, 0)
	worker.Labels[query.LabelRunner] = types.RunnerWorker
	worker.UID = ktypes.UID(worker.Name)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, leader, worker)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	f.plan.MinReadySeconds = 30
	f.plan.Instances[3].Runners = []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: 1}}
	f.plan.Instances[3].Incarnation = 2
	f.in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: f.target.Name, State: types.RetryBlockRetryInProgress, AttemptsStarted: 1}}
	rows[3].PodCount, rows[3].ServingPodCount = 2, 2
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	rows[3].Incarnation = 2
	rows[3].RunningRevision = f.target.Name
	rows[3].Phase = types.InstancePhaseRestarting
	rows[3].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	return f, leader
}

func closeLeaderBeforeRestart(f *terminatingSurgeFixture, leader *corev1.Pod) {
	closed := false
	f.deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok && !closed {
				closed = true
				if err := podreadiness.MarkPodNotServing(ctx, c, c, leader, podreadiness.WriterUpdateRecreateDrain, "update"); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

package workload_test

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Running a workload through a reconcile pass.

// Reconcile is a thin dispatch layer over the workload/ops state
// machines. The tests below assert the orchestration shape — nil-deps
// guards, scale-down-then-create ordering, and the early-return
// requeue on partial scale-down — by driving Reconcile against a real
// fake client and the real workload/ops bodies.
//
// Per-op coverage (Update gate ordering, Restart trigger detection,
// Migrate surge lifecycle) lives in workload/ops/*_test.go; those tests
// drive the per-op functions directly and need no Reconcile wrapper.

// TestReconcile_NilClient_Errors asserts the nil-deps.Client guard
// fires up front. The dispatcher MUST refuse to run without a client
// so the per-op state machines never NPE on a missing reader.
func TestReconcile_NilClient_Errors(t *testing.T) {
	in := minimalInput(t)
	_, err := workload.Reconcile(context.Background(), workloadtypes.Deps{}, in, minimalPlan(), nil)
	if err == nil {
		t.Fatalf("expected nil-Client to error, got nil")
	}
}

// TestReconcile_NilTarget_DrivesCreate covers the shape the renderer
// hands over at MinReplicas=0: no observed Instance, no pod spec, no
// target ControllerRevision, a plan with no Instance. Reconcile falls
// through to the Create pass without scale-down, restart or migration
// work; the pass has nothing to build and ends without error.
func TestReconcile_NilTarget_DrivesCreate(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in := minimalInput(t)
	in.DesiredSpec.Replicas = 0
	in.DesiredSpec.PodSpec = nil
	plan := workloadtypes.ComponentPlan{Component: workloadtypes.ComponentEngine}

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, nil); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil || len(pods.Items) != 0 {
		t.Fatalf("a nil target builds nothing; got %d pods (list: %v)", len(pods.Items), err)
	}
}

// TestReconcile_UnconfiguredCadenceUsesBackoff pins the unset path at
// the dispatcher: a pass that still has Instances coming up and no
// operator cadence asks for the controller's rate-limited backoff
// rather than an interval the binary invented, while the configured
// cadence produces an explicit wake-up.
func TestReconcile_UnconfiguredCadenceUsesBackoff(t *testing.T) {
	scheme := makeScheme(t)
	plan := minimalPlan()
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-v1", Namespace: "prod"},
	}

	configured := fake.NewClientBuilder().WithScheme(scheme).Build()
	res, err := workload.Reconcile(context.Background(), workloadtypes.Deps{Client: configured, Expectations: workloadtypes.NewExpectations()}, minimalInput(t), plan, target)
	if err != nil {
		t.Fatalf("Reconcile with a configured cadence: %v", err)
	}
	if res.RequeueAfter != testRequeueIntervals.Operation {
		t.Fatalf("configured cadence: got RequeueAfter %v want %v", res.RequeueAfter, testRequeueIntervals.Operation)
	}

	unconfigured := fake.NewClientBuilder().WithScheme(scheme).Build()
	in := minimalInput(t)
	in.Requeue = workloadtypes.RequeueIntervals{}
	res, err = workload.Reconcile(context.Background(), workloadtypes.Deps{Client: unconfigured, Expectations: workloadtypes.NewExpectations()}, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile with no configured cadence: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("unconfigured cadence: got RequeueAfter %v want 0", res.RequeueAfter)
	}
	if !res.Requeue { //nolint:staticcheck // the bare backoff is what this asserts
		t.Fatalf("a converging pass with no cadence must ride the rate-limited backoff; got %+v", res)
	}
}

// TestReconcile_HeldWorkWakesThePass pins the held-work sink at the
// dispatcher: work an op pass held on operator configuration — which no
// watch event announces — leaves a wake-up on the pass result even when
// every other pass is steady and asks for none.
func TestReconcile_HeldWorkWakesThePass(t *testing.T) {
	scheme := makeScheme(t)
	// Nothing for the passes to do: the plan has no Instance, so the held
	// work is the only reason to come back.
	plan := workloadtypes.ComponentPlan{Component: workloadtypes.ComponentEngine}

	for _, tc := range []struct {
		name      string
		cadence   time.Duration
		wantAfter time.Duration
	}{
		{name: "configured cadence", cadence: 5 * time.Second, wantAfter: 5 * time.Second},
		{name: "unconfigured cadence rides the backoff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			in := minimalInput(t)
			in.Requeue = workloadtypes.RequeueIntervals{}
			in.DesiredSpec.Replicas = 0
			wake := &workloadtypes.PassWake{}
			wake.Observe(tc.cadence)
			in.PassWake = wake

			deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}
			res, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if res.RequeueAfter != tc.wantAfter {
				t.Fatalf("RequeueAfter: got %v want %v", res.RequeueAfter, tc.wantAfter)
			}
			if tc.wantAfter == 0 && !res.Requeue { //nolint:staticcheck // the bare backoff is what this asserts
				t.Fatalf("held work with no cadence must ride the rate-limited backoff; got %+v", res)
			}
		})
	}
}

// TestReconcile_PausedSkipsCreate proves InferenceReplica.spec.paused is a
// real circuit breaker: a missing Instance must not be allocated while the
// plan is paused.
func TestReconcile_PausedSkipsCreate(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c}

	in := minimalInput(t)
	allocateCalls := 0
	in.MutateInstance = func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
		allocateCalls++
		return nil
	}
	plan := minimalPlan()
	plan.Paused = true

	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("paused reconcile must stay quiescent, got %+v", result)
	}
	if allocateCalls != 0 {
		t.Fatalf("paused reconcile allocated %d Instances, want 0", allocateCalls)
	}
}

// TestReconcile_PausedStillScalesDown keeps the safety boundary explicit:
// pausing lifecycle churn must not prevent a deliberate replica reduction
// from deleting an extra Instance.
func TestReconcile_PausedStillScalesDown(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	store := installTestAtomicMutationStore(&in)
	plan := minimalPlan()
	plan.Paused = true

	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("paused scale-down admission must requeue immediately, got %+v", result)
	}
	status := store.status(1)
	if status == nil || status.Phase != workloadtypes.InstancePhaseDeleting || status.Operation == nil || status.Operation.Type != workloadtypes.InstanceOperationDelete {
		t.Fatalf("paused scale-down did not durably admit index 1: %+v", status)
	}
	if retained := store.status(0); retained == nil || retained.Phase != workloadtypes.InstancePhaseReady {
		t.Fatalf("paused scale-down changed retained index 0: %+v", retained)
	}
}

// TestReconcile_ScaleDownExtra_DrivesDelete covers an InstanceStatus whose
// index is outside the plan. Fresh Delete admission is committed before any
// Pod effect and immediately requeues for a new observation.
func TestReconcile_ScaleDownExtra_DrivesDelete(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Phase: workloadtypes.InstancePhaseReady}, // extra
	}
	plan := minimalPlan() // covers only index 0
	store := installTestAtomicMutationStore(&in)

	if extras := workload.ScaleDownExtras(in.ObservedState.InstanceStatuses, plan); len(extras) != 1 || extras[0] != 1 {
		t.Fatalf("ScaleDownExtras: got %v, want [1]", extras)
	}
	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || store.writes != 1 {
		t.Fatalf("scale-down admission result/writes = %+v/%d, want immediate requeue/1", result, store.writes)
	}
}

// A pod that changes on every drain attempt stays in rotation until a later pass can close its gate.
func TestReconcileRetriesTheDrainOfAChangingPod(t *testing.T) {
	for _, reader := range []string{"lagging", "live"} {
		for _, teardown := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/teardown=%t", reader, teardown), func(t *testing.T) {
				checkDrainOfChangingPod(t, reader, teardown)
			})
		}
	}
}

func checkDrainOfChangingPod(t *testing.T, reader string, teardown bool) {
	ctx := t.Context()
	input := minimalInput(t)
	input.Teardown = teardown
	input.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{{
		Index: 2, Incarnation: 1, Phase: workloadtypes.InstancePhaseDeleting,
		Operation: &workloadtypes.InstanceOperation{ID: "scale-down", Type: workloadtypes.InstanceOperationDelete},
	}}
	store := installTestAtomicMutationStore(&input)
	pod := servingEnginePod(2)
	pod.Finalizers = []string{"example.com/retain"}
	live := fakeclient.New(t, fakeclient.WithObjects(pod),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor))
	key := client.ObjectKeyFromObject(pod)
	require.NoError(t, live.Get(ctx, key, pod))
	var versions []string
	writer := interceptor.NewClient(live, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			versions = append(versions, obj.GetResourceVersion())
			current := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, key, current))
			current.Status.Message = current.ResourceVersion
			require.NoError(t, c.Status().Update(ctx, current))
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	cache := fakeclient.Wrap(t, writer, fakeclient.StaleRead(pod))
	deps := workloadtypes.Deps{Client: cache, Expectations: workloadtypes.NewExpectations()}
	if reader == "live" {
		deps.APIReader = live
	}

	result, err := workload.Reconcile(ctx, deps, input, minimalPlan(), nil)
	t.Logf("pod versions used for the gate write: %v", versions)
	require.Greater(t, len(versions), 1)
	require.Len(t, versions, retry.DefaultRetry.Steps)
	wantVersions := len(versions)
	if reader == "lagging" {
		wantVersions = 1
	}
	require.Len(t, sets.New(versions...), wantVersions)
	require.NoError(t, err)
	require.Equal(t, workloadtypes.RequeueNow(), result)
	require.NoError(t, live.Get(ctx, key, pod))
	require.True(t, podreadiness.IsServing(pod))
	require.Nil(t, pod.DeletionTimestamp)
	require.Zero(t, store.writes)

	deps.Client, deps.APIReader = live, live
	_, err = workload.Reconcile(ctx, deps, input, minimalPlan(), nil)
	require.NoError(t, err)
	require.NoError(t, live.Get(ctx, key, pod))
	require.True(t, podreadiness.HeldNotServingBy(pod, podreadiness.WriterDeleteDrain))
	require.NotNil(t, pod.DeletionTimestamp)
}

// TestReconcile_ScaleDownRetiresTheReadyRowOnAHeldRevisionFirst pins the
// victim of a scale-down under a held push: with one Instance Ready on
// the pushed revision, whose ladder holds, and the other Ready on the
// running revision, the plan keeps the running revision's row and the
// scale-down admits the pushed one, whatever its index. Keeping the
// pushed row would retire the only sound Instance and land the push by
// attrition.
//
// Cells: instance/Ready/spec.replicasDown/before
func TestReconcile_ScaleDownRetiresTheReadyRowOnAHeldRevisionFirst(t *testing.T) {
	const running, pushed = "llama-70b-engine-aaaaaaaa", "llama-70b-engine-bbbbbbbb"
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c}

	in := minimalInput(t)
	in.DesiredSpec.Replicas = 1
	in.ObservedState.CurrentRevision = running
	in.ObservedState.UpdateRevision = pushed
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{{TargetRevision: pushed, State: workloadtypes.RetryBlockHeld, AttemptsStarted: 3}}
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: pushed, PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1},
	}
	store := installTestAtomicMutationStore(&in)
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, in.DesiredSpec, in.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if extras := workload.ScaleDownExtras(in.ObservedState.InstanceStatuses, plan); len(extras) != 1 || extras[0] != 0 {
		t.Fatalf("the scale-down must retire the Ready row on the held revision, selected %v", extras)
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("scale-down admission must requeue, got %+v", result)
	}
	if status := store.status(0); status == nil || status.Phase != workloadtypes.InstancePhaseDeleting {
		t.Fatalf("the Instance on the held revision must be the one admitted to delete, got %+v", status)
	}
	if status := store.status(1); status == nil || status.Phase != workloadtypes.InstancePhaseReady || status.RunningRevision != running {
		t.Fatalf("the Instance on the running revision must be kept, got %+v", status)
	}
}

// TestReconcile_ScaleDownKeepsAServingInstanceUntilTheRebuiltOneServes
// covers the scale-down that lands mid-roll: with Instance 0 being rebuilt
// toward the pushed revision and Instance 1 serving the running one, a
// count of one keeps Instance 0 and retires Instance 1, but the wave
// leaves Instance 1 in rotation, says so once, and admits it on the pass
// after Instance 0 serves. The Component never serves less through the
// scale than the roll alone would leave it.
//
// Cells: instance/Ready/spec.replicasDown/before, instance/Update/Drain/spec.replicasDown/before
func TestReconcile_ScaleDownKeepsAServingInstanceUntilTheRebuiltOneServes(t *testing.T) {
	const running, pushed = "llama-70b-engine-aaaaaaaa", "llama-70b-engine-bbbbbbbb"
	scheme := makeScheme(t)
	// Instance 0's replacement pod is up but not serving yet; Instance 1's pod serves.
	rebuilt := enginePod("llama-70b", "prod", 0)
	rebuilt.Labels[query.LabelRevisionHash] = pushed
	pod := enginePod("llama-70b", "prod", 1)
	pod.Status.Conditions = []corev1.PodCondition{{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(rebuilt, pod).Build()
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, Recorder: rec}

	in := minimalInput(t)
	in.DesiredSpec.Replicas = 1
	in.ObservedState.CurrentRevision = running
	in.ObservedState.UpdateRevision = pushed
	now := metav1.NewTime(in.Now())
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseUpdating, RunningRevision: running, TargetRevision: pushed, PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{ID: "update-0", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: pushed,
				Strategy: workloadtypes.UpdateStrategyRecreatePod, StartedAt: now, LastProgressAt: now, Deadline: metav1.NewTime(now.Add(time.Hour))}},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1},
	}
	store := installTestAtomicMutationStore(&in)
	in.MutateInstance = func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		for i := range store.statuses {
			if store.statuses[i].Index == idx && mutate(&store.statuses[i]) {
				store.writes++
			}
		}
		return nil
	}
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, in.DesiredSpec, in.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if extras := workload.ScaleDownExtras(in.ObservedState.InstanceStatuses, plan); len(extras) != 1 || extras[0] != 1 {
		t.Fatalf("the plan must keep the Instance being rebuilt and retire the serving one, selected %v", extras)
	}

	for pass := 0; pass < 2; pass++ {
		in.ObservedState.InstanceStatuses = cloneTestInstanceStatuses(store.statuses)
		if _, err := workload.Reconcile(context.Background(), deps, in, plan, nil); err != nil {
			t.Fatalf("pass %d: Reconcile: %v", pass, err)
		}
		if status := store.status(1); status == nil || status.Phase != workloadtypes.InstancePhaseReady {
			t.Fatalf("pass %d: the serving Instance must stay in rotation while Instance 0 is rebuilt, got %+v", pass, status)
		}
	}
	if n := h2EventCount(rec, workloadtypes.EventReasonScaleDownWaitsForRebuild); n != 1 {
		t.Fatalf("ScaleDownWaitsForRebuild events = %d, want 1", n)
	}

	store.statuses[0] = workloadtypes.InstanceStatus{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: pushed, PodCount: 1, ServingPodCount: 1}
	rebuilt.Status.Conditions = []corev1.PodCondition{{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), rebuilt); err != nil {
		t.Fatalf("mark the rebuilt pod serving: %v", err)
	}
	in.ObservedState.InstanceStatuses = cloneTestInstanceStatuses(store.statuses)
	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile after the rebuild: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("scale-down admission must requeue, got %+v", result)
	}
	if status := store.status(1); status == nil || status.Phase != workloadtypes.InstancePhaseDeleting {
		t.Fatalf("once the rebuilt Instance serves the retired one must be admitted to delete, got %+v", status)
	}
	if status := store.status(0); status == nil || status.Phase != workloadtypes.InstancePhaseReady || status.RunningRevision != pushed {
		t.Fatalf("the rebuilt Instance must be kept, got %+v", status)
	}
}

// h2EventCount drains the recorder and counts the events carrying reason.
func h2EventCount(rec *record.FakeRecorder, reason workloadtypes.EventReason) int {
	count := 0
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, string(reason)) {
				count++
			}
		default:
			return count
		}
	}
}

// TestReconcile_MigrationInFlight_NotScaleDown asserts that an
// Instance with Phase=Migrating is NOT scale-down-deleted, even when
// the plan doesn't cover its index — otherwise Migrate's surge
// would be ripped out by the dispatcher's first pass.
func TestReconcile_MigrationInFlight_NotScaleDown(t *testing.T) {
	observed := []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady},
		{Index: 7, Phase: workloadtypes.InstancePhaseMigrating},
	}
	plan := minimalPlan() // covers only index 0

	extras := workload.ScaleDownExtras(observed, plan)
	for _, idx := range extras {
		if idx == 7 {
			t.Errorf("index 7 (Phase=Migrating) must not be in scale-down extras, got %v", extras)
		}
	}
}

// TestReconcile_MigrationOperationOwned_NotScaleDown is the dual to
// the above: an Instance whose Operation.Type=Migrate (the surge side)
// MUST be excluded even when Phase=Creating (surge mid-spin-up).
func TestReconcile_MigrationOperationOwned_NotScaleDown(t *testing.T) {
	observed := []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady},
		{
			Index: 3,
			Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				Type: workloadtypes.InstanceOperationMigrate,
			},
		},
	}
	plan := minimalPlan() // covers only index 0

	extras := workload.ScaleDownExtras(observed, plan)
	for _, idx := range extras {
		if idx == 3 {
			t.Errorf("index 3 (Operation.Migrate) must not be in scale-down extras, got %v", extras)
		}
	}
}

func (r *listCountingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := r.Reader.List(ctx, list, opts...)
	if pods, ok := list.(*corev1.PodList); ok {
		r.podListCalls++
		r.podListItems += len(pods.Items)
	}
	return err
}

// Cells: instance/Update/Drain/spec.pauseTrue/before
func TestReconcile_PausedCompletesTheOpenRecreate(t *testing.T) {
	name := "paused-recreate"
	targetName := name + "-engine-target"
	f := newRestartScaleTestFixture(t, name, 1, true, workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseUpdating,
		RunningRevision: targetName,
		Operation: &workloadtypes.InstanceOperation{
			ID: "update-0", Type: workloadtypes.InstanceOperationUpdate, Step: "Drain",
			TargetRevision: targetName,
		},
	}, []workloadtypes.RunnerPlan{{Name: "default", Size: 1}})
	f.plan.RestartPolicy = ""
	f.plan.UpdateStrategy = workloadtypes.UpdateStrategy{Type: workloadtypes.UpdateStrategyRecreatePod}

	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	names := podNameSet(t, f.client, f.isvc.Namespace)
	want := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 0, "default", 0)
	if !names[want] {
		t.Errorf("paused reconcile left the recreate half-done; pods = %v", names)
	}
}

// TestReconcile_PausedCompletesTheCommittedCreate: a create that already
// committed finishes the set it started materializing, while an index
// that never opened one stays empty until the pause is cleared. Holding
// a half-built set would leave the Instance with nothing serving.
//
// Cells: instance/Create/CreatePods/spec.pauseTrue/before, instance/Empty/spec.pauseTrue/before
func TestReconcile_PausedCompletesTheCommittedCreate(t *testing.T) {
	name := "paused-create"
	targetName := name + "-engine-target"
	member := enginePod(name, "prod", 0)
	f := newRestartScaleTestFixture(t, name, 2, true, workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseCreating, PodCount: 1,
		RunningRevision: targetName,
		Operation: &workloadtypes.InstanceOperation{
			ID: "create-0", Type: workloadtypes.InstanceOperationCreate, Step: "CreatePods",
			TargetRevision: targetName,
		},
	}, []workloadtypes.RunnerPlan{{Name: "default", Size: 2}}, member)
	// The gang-member-loss repair owns a partial set under the recreate
	// policy; this test is about the Create pass finishing its own.
	f.plan.RestartPolicy = ""

	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	names := podNameSet(t, f.client, f.isvc.Namespace)
	missing := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 0, "default", 1)
	if !names[missing] {
		t.Errorf("paused reconcile left the committed gang half-built; pods = %v", names)
	}
	absent := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 1, "default", 0)
	if names[absent] {
		t.Errorf("paused reconcile materialized an index that never committed a create; pods = %v", names)
	}
	if s := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 1); s != nil {
		t.Errorf("paused reconcile allocated status for an uncommitted index: %+v", s)
	}
}

// TestReconcile_PausedLeavesASupersededCreateAlone: a revision edit
// arriving mid-pause does not reach a half-built set. Finishing it is
// not what the Create pass would do — it retires the attempt and opens a
// fresh one at the new revision, with a new identity, a new deadline and
// re-rendered pods — and that is the new operation a pause withholds.
// The retirement runs on the unpause.
//
// Cells: instance/Create/CreatePods/spec.pauseTrue/before, instance/Create/CreatePods/spec.unpause/before
func TestReconcile_PausedLeavesASupersededCreateAlone(t *testing.T) {
	name := "paused-superseded-create"
	pinned := name + "-engine-pinned"
	member := enginePod(name, "prod", 0)
	build := func(t *testing.T, paused bool) *restartScaleTestFixture {
		// RunningRevision empty: a first materialization, which is the
		// shape whose pods the attempt owns and can hand to a successor.
		f := newRestartScaleTestFixture(t, name, 1, paused, workloadtypes.InstanceStatus{
			Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseCreating, PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				ID: "create-0", Type: workloadtypes.InstanceOperationCreate, Step: "CreatePods",
				TargetRevision: pinned,
			},
		}, []workloadtypes.RunnerPlan{{Name: "default", Size: 2}}, member)
		f.plan.RestartPolicy = ""
		// The edit: the pass now converges to a revision the in-flight
		// attempt was not opened for.
		f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
			Name: name + "-engine-edited", Namespace: f.isvc.Namespace,
		}}
		return f
	}

	f := build(t, true)
	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target); err != nil {
		t.Fatalf("Reconcile paused: %v", err)
	}
	got := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 0)
	if got == nil || got.Operation == nil || got.Operation.ID != "create-0" ||
		got.Operation.TargetRevision != pinned {
		t.Errorf("paused reconcile replaced the in-flight attempt: %+v", got.Operation)
	}
	if names := podNameSet(t, f.client, f.isvc.Namespace); len(names) != 1 {
		t.Errorf("paused reconcile built pods for the edited revision; pods = %v", names)
	}

	f = build(t, false)
	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target); err != nil {
		t.Fatalf("Reconcile unpaused: %v", err)
	}
	got = instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 0)
	if got == nil || got.Operation == nil || got.Operation.ID == "create-0" {
		t.Errorf("unpaused reconcile did not retire the superseded attempt: %+v", got.Operation)
	}
}

// TestExecute_PausedRecordsAndReleasesTheHold: a paused pass reports the
// hold on the attempts the pause is actually holding, so the wait is
// visible on the operation and the deadline-parking step can stop its
// clock. The attempts a pause does not hold report nothing: scale-down
// runs while paused, a committed create finishes the set it started, and
// repair keeps running unless the pause is frozen. A row with no attempt
// has nothing to report. Clearing the pause releases the token.
//
// Cells: instance/Create/CreatePods/spec.pauseTrue/before
func TestReconcile_PausedFinishesACreateItWouldNotRetire(t *testing.T) {
	name := "paused-lost-member"
	pinned := name + "-engine-pinned"
	missing := query.PodName(name, workloadtypes.ComponentEngine, 0, "default", 1)

	build := func(t *testing.T, runningRevision string) *restartScaleTestFixture {
		f := newRestartScaleTestFixture(t, name, 1, true, workloadtypes.InstanceStatus{
			Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseCreating, PodCount: 1,
			RunningRevision: runningRevision,
			Operation: &workloadtypes.InstanceOperation{
				ID: "create-0", Type: workloadtypes.InstanceOperationCreate, Step: "CreatePods",
				TargetRevision: pinned,
			},
		}, []workloadtypes.RunnerPlan{{Name: "default", Size: 2}}, enginePod(name, "prod", 0))
		// The gang-member-loss repair owns a partial set under the
		// recreate policy; this is about the Create pass finishing its own.
		f.plan.RestartPolicy = ""
		if runningRevision == "" {
			// The attempt renders the revision it pins, so that revision's
			// stored template is what the set is finished from.
			stored := revisionWithPodSpec(t, pinned, f.isvc.Namespace, f.input.DesiredSpec.PodSpec)
			if err := f.client.Create(context.Background(), stored); err != nil {
				t.Fatalf("seed the pinned revision: %v", err)
			}
		}
		return f
	}

	t.Run("a serving Instance rebuilding a lost member", func(t *testing.T) {
		// RunningRevision set: the Instance was promoted once, so the
		// retirement rule leaves its attempt in place whatever the target
		// says.
		f := build(t, pinned)
		f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
			Name: name + "-engine-edited", Namespace: f.isvc.Namespace,
		}}
		recorder := record.NewFakeRecorder(8)

		if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
			Client: f.client, APIReader: f.client, Recorder: recorder,
			Expectations: workloadtypes.NewExpectations(),
		}, f.input, f.plan, f.target); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		if names := podNameSet(t, f.client, f.isvc.Namespace); !names[missing] {
			t.Errorf("paused reconcile left the Instance short of its set; pods = %v", names)
		}
		got := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 0)
		if got == nil || got.Operation == nil || got.Operation.ID != "create-0" ||
			got.Operation.TargetRevision != pinned {
			t.Errorf("paused reconcile replaced the attempt: %+v", got.Operation)
		}
		select {
		case ev := <-recorder.Events:
			t.Errorf("paused reconcile announced %q; finishing a set is not an event", ev)
		default:
		}
	})

	t.Run("no target to retarget to", func(t *testing.T) {
		// With no target the attempt cannot be retired, so the set is
		// finished at the revision the attempt pins.
		f := build(t, "")
		if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
			Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
		}, f.input, f.plan, nil); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if names := podNameSet(t, f.client, f.isvc.Namespace); !names[missing] {
			t.Errorf("paused reconcile with no target left the set half-built; pods = %v", names)
		}
		pod := &corev1.Pod{}
		if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: f.isvc.Namespace, Name: missing}, pod); err != nil {
			t.Fatalf("get the finished member: %v", err)
		}
		if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionHashFromControllerRevisionName(pinned) {
			t.Errorf("the finished member carries revision %q, want the attempt's pin %s", got, pinned)
		}
	})
}

// TestPause_UnbackedReadyInstanceDemotesToPending: the pod of a converged
// Instance is deleted while the Component is paused. No pass may recreate it,
// and the row must fall back to Pending rather than keep claiming Ready.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Pending/spec.pauseTrue/before, instance/Pending/spec.unpause/before
func TestPause_UnbackedReadyInstanceDemotesToPending(t *testing.T) {
	h := newRecoveryHarness(t, false)
	if !h.run(30, func() bool { return h.allReady(1) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged")
	}

	h.desired.Paused = true
	h.losePods(0)
	h.step()

	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhasePending || s.Operation != nil {
		h.dumpState("paused with no pods")
		t.Fatalf("demotion: got %+v, want Phase=Pending with no operation", s)
	}
	h.step()
	if pods := h.podsOf(0); len(pods) != 0 {
		t.Fatalf("paused pass recreated %d pod(s)", len(pods))
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhasePending {
		t.Fatalf("demotion did not hold across passes: %+v", s)
	}

	h.desired.Paused = false
	if !h.run(30, func() bool { return h.allReady(1) }) {
		h.dumpState("after unpause")
		t.Fatalf("Instance never recovered after unpause")
	}
}

// pausedUpdate is a single-pod Update attempt already carrying the
// operator's pause token — an attempt held at a step boundary, with its
// deadline parked by the adapter.
func pausedUpdate(waiting string) []workloadtypes.InstanceStatus {
	return []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:    workloadtypes.InstanceOperationUpdate,
			Step:    workloadtypes.UpdateStepSurge,
			Waiting: waiting,
		},
	}}
}

// pausedRecreate is the recreate roll's Phase B row under the same
// pause — the shape the gang arm judges, since a surge SOURCE is never
// read against its own group.
func pausedRecreate(waiting string) []workloadtypes.InstanceStatus {
	rows := pausedUpdate(waiting)
	rows[0].Operation.Step = "Drain"
	return rows
}

// runHoldEvidence drives the hold pass on its own, the way Execute runs
// it for a paused Component: the authorities report, and no repair
// follows.
func runHoldEvidence(t *testing.T, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, byIdx map[int32][]*corev1.Pod) error {
	t.Helper()
	return workload.HoldPassForTest(context.Background(), workloadtypes.Deps{}, input, plan,
		workload.SnapshotWithPodsForTest(input, byIdx))
}

// TestHoldEvidence_PausedRowRecordsTheSchedulerHold: a pod the scheduler
// cannot place while the Component is paused still gets its hold
// recorded. The scheduler reports a FACT about the Instance and the
// pause reports a decision, so the fact takes the row; the operator sees
// which constraint has no placement instead of a pause token that hides
// it.
//
// Cells: instance/Update/Surge/pod.unschedulable[target]/before, instance/Update/Surge/spec.pauseTrue/before
func TestHoldEvidence_PausedRowRecordsTheSchedulerHold(t *testing.T) {
	now := time.Now()
	input, rec := escalationFixture(pausedUpdate(workloadtypes.WaitingReasonPaused))

	if err := runHoldEvidence(t, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {unschedulablePod("engine-0-default-0", now.Add(-5*time.Minute))}}); err != nil {
		t.Fatalf("hold evidence pass: %v", err)
	}

	got := rec.store[0]
	if got.Operation == nil || got.Operation.Waiting != workloadtypes.WaitingReasonUnschedulable {
		t.Errorf("Operation.Waiting: got %+v want %q (the fact takes the paused row)", got.Operation, workloadtypes.WaitingReasonUnschedulable)
	}
	if got.LastFailure == nil || got.LastFailure.Message != schedulerMessage {
		t.Errorf("LastFailure: got %+v want the scheduler message %q", got.LastFailure, schedulerMessage)
	}
	if got.Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (the row is queued, not failed)", got.Phase)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
}

// TestHoldEvidence_PausedRowTakesNoRepairAction: the same row with the
// operator's placement grace long elapsed. Unpaused that is a terminal,
// environment-caused failure; paused it is only a hold, because the half
// that decides repair does not run.
//
// Cells: instance/Update/Surge/pod.unschedulable[target]/before, instance/Update/Surge/spec.pauseTrue/before
func TestHoldEvidence_PausedRowTakesNoRepairAction(t *testing.T) {
	now := time.Now()
	input, rec := escalationFixture(pausedUpdate(workloadtypes.WaitingReasonPaused))
	input.UnschedulableGrace = time.Minute

	if err := runHoldEvidence(t, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {unschedulablePod("engine-0-default-0", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("hold evidence pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase == workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got Failed want Updating (a pause withholds the escalation)")
	}
	if got.Operation == nil || got.Operation.Waiting != workloadtypes.WaitingReasonUnschedulable {
		t.Errorf("Operation.Waiting: got %+v want %q", got.Operation, workloadtypes.WaitingReasonUnschedulable)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock writes: got %v want none", rec.blocks)
	}
}

// TestHoldEvidence_PausedRowReleasesTheSchedulerHold: the release runs
// under a pause too. A hold that outlives the placement that ended it
// would keep naming a wait that is over, and the row would report it
// until the operator unpaused.
//
// Cells: instance/Update/Surge/pod.scheduled[target]/before, instance/Update/Surge/spec.pauseTrue/before
func TestHoldEvidence_PausedRowReleasesTheSchedulerHold(t *testing.T) {
	input, rec := escalationFixture(pausedUpdate(workloadtypes.WaitingReasonUnschedulable))

	placed := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0-default-0"},
		Status: corev1.PodStatus{
			Phase:      corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}},
		},
	}
	if err := runHoldEvidence(t, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {placed}}); err != nil {
		t.Fatalf("hold evidence pass: %v", err)
	}

	got := rec.store[0]
	if got.Operation == nil || got.Operation.Waiting != "" {
		t.Errorf("Operation.Waiting: got %+v want the scheduler token cleared", got.Operation)
	}
	if got.Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating", got.Phase)
	}
}

// TestHoldEvidence_PausedRowRecordsTheGangHold: the gang arm runs under
// a pause on the same terms. A deterministic name still being collected
// is a fact about the Instance, so it takes the paused row and parks the
// clock on the wait that is real.
//
// Cells: instance/Update/Drain/gang.podGroup[Terminating]/before, instance/Update/Drain/spec.pauseTrue/before
func TestHoldEvidence_PausedRowRecordsTheGangHold(t *testing.T) {
	input, rec := escalationFixture(pausedRecreate(workloadtypes.WaitingReasonPaused))
	input.Gangs = gangObservations(0, workloadtypes.GangStateTerminating, gangTerminatingMessage)

	if err := runHoldEvidence(t, input, singleInstancePlan(0, 1), nil); err != nil {
		t.Fatalf("hold evidence pass: %v", err)
	}

	got := rec.store[0]
	if got.Operation == nil || got.Operation.Waiting != workloadtypes.WaitingReasonPodGroupTerminating {
		t.Errorf("Operation.Waiting: got %+v want %q", got.Operation, workloadtypes.WaitingReasonPodGroupTerminating)
	}
	if got.Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating", got.Phase)
	}
}

// TestHoldEvidence_PausedRowKeepsTheIncumbentFact: precedence between
// two facts is unchanged by the pause. A row already reporting that its
// source is out of rotation keeps that token — first writer wins between
// authorities that both state something about the Instance, and only the
// pause is ordered below them.
//
// Cells: instance/Update/Surge/pod.unschedulable[target]/before, instance/Update/Surge/spec.pauseTrue/before
func TestHoldEvidence_PausedRowKeepsTheIncumbentFact(t *testing.T) {
	now := time.Now()
	rows := pausedUpdate(workloadtypes.WaitingReasonSourceUnrouted)
	rows[0].Operation.TargetRevision = "own-engine-targethash"
	input, rec := escalationFixture(rows)

	// The source is out of rotation and the replacement has no
	// placement: two facts, and the one that got there first keeps the
	// row.
	source := servingPod("engine-0-default-0")
	source.Status.Conditions[1].Status = corev1.ConditionFalse
	if err := runHoldEvidence(t, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {source, unschedulablePod("engine-0-default-1", now.Add(-5*time.Minute))}}); err != nil {
		t.Fatalf("hold evidence pass: %v", err)
	}

	got := rec.store[0]
	if got.Operation == nil || got.Operation.Waiting != workloadtypes.WaitingReasonSourceUnrouted {
		t.Errorf("Operation.Waiting: got %+v want %q kept", got.Operation, workloadtypes.WaitingReasonSourceUnrouted)
	}
}

// Corrective-edit recovery: after a rollout toward a broken revision
// exhausts its retries (Held), a corrective spec edit — roll-forward or
// roll-back — must reconcile to convergence without operator action.
//
// These tests drive the REAL exhaustion flow — bad target revision →
// stuck pods → escalation → disposition/abandon → Backoff → retry →
// Held — through workload.Reconcile against a fake client with a
// simulated kubelet and a fake clock, then apply a corrective edit and
// assert the loop converges with zero manual intervention. The acceptance
// matrix covers:
//
//   - direction: roll-forward (corrective NEW revision) and roll-back
//     (target returns to the source's exact RunningRevision — zero
//     revision distance, so the update trigger correctly never fires
//     and recovery must arrive via Plan's wreckage scan);
//   - topology: single-pod (surge-ordinal wreckage) and gang
//     (GangSurgeTarget marker + replacement-gang wreckage);
//   - timing: the settled at-Held state and the dirty mid-wreckage
//     state (corrective edit lands while the source is
//     Failed-with-Operation and the crashed attempt's pods are live).
//
// A partial initial Create retarget exercises the same recovery loop before
// any serving source exists.
//
// The serving source must stay in rotation throughout every recovery:
// cleanup only removes superseded-revision debris, never the healthy
// pod (asserted per step via runWithInvariant).

func recoveryPodSpec(image string) *corev1.PodSpec {
	return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
}

// makeRoom empties a full buffer into the harness's events.
func (r *drainingRecorder) makeRoom() {
	if len(r.h.recorder.Events) == cap(r.h.recorder.Events) {
		r.h.drainEvents()
	}
}

func (r *drainingRecorder) Event(object runtime.Object, eventtype, reason, message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.makeRoom()
	r.h.recorder.Event(object, eventtype, reason, message)
}

func (r *drainingRecorder) Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.makeRoom()
	r.h.recorder.Eventf(object, eventtype, reason, messageFmt, args...)
}

func (r *drainingRecorder) AnnotatedEventf(object runtime.Object, annotations map[string]string, eventtype, reason, messageFmt string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.makeRoom()
	r.h.recorder.AnnotatedEventf(object, annotations, eventtype, reason, messageFmt, args...)
}

// TestRecoveryHarness_APassRecordsMoreEventsThanTheBufferHolds records five
// events through the sink of a harness whose recorder buffers two. Every
// event reaches the harness's list, in order, and the recording never
// blocks.
func TestRecoveryHarness_APassRecordsMoreEventsThanTheBufferHolds(t *testing.T) {
	h := &recoveryHarness{recorder: record.NewFakeRecorder(2)}
	sink := h.eventSink()
	recorded := make(chan struct{})
	go func() {
		defer close(recorded)
		for i := 0; i < 5; i++ {
			sink.Eventf(nil, corev1.EventTypeNormal, "Recorded", "event %d", i)
		}
	}()
	select {
	case <-recorded:
	case <-time.After(30 * time.Second):
		t.Fatalf("recording five events into a buffer of two blocked")
	}
	h.drainEvents()
	want := []string{"Normal Recorded event 0", "Normal Recorded event 1", "Normal Recorded event 2", "Normal Recorded event 3", "Normal Recorded event 4"}
	if !slices.Equal(h.events, want) {
		t.Fatalf("the harness holds %q, want %q", h.events, want)
	}
}

// keepRunnerDown has the kubelet model report pod's flapping runner
// crashed on every later pass instead of bringing it back: a runner that
// dies and stays down.
func (h *recoveryHarness) keepRunnerDown(pod *corev1.Pod) {
	if h.staysDown == nil {
		h.staysDown = map[string]bool{}
	}
	h.staysDown[pod.Name] = true
}

// A matching version lets deletion start. A stale request leaves the pod live with its grace period untouched.
func TestInterceptDelete_VersionPreconditionSurvivesTheHarnessFinalizerWrite(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.podGrace = 30 * time.Second
	mkpod := func(name string) *corev1.Pod {
		t.Helper()
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: recoveryNS},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: goodImage}}}}
		if err := h.c.Create(h.ctx, pod); err != nil {
			t.Fatalf("create pod %s: %v", name, err)
		}
		got := &corev1.Pod{}
		if err := h.c.Get(h.ctx, client.ObjectKey{Namespace: recoveryNS, Name: name}, got); err != nil {
			t.Fatalf("get pod %s: %v", name, err)
		}
		return got
	}
	current := func(name string) *corev1.Pod {
		t.Helper()
		got := &corev1.Pod{}
		if err := h.c.Get(h.ctx, client.ObjectKey{Namespace: recoveryNS, Name: name}, got); err != nil {
			t.Fatalf("get pod %s: %v", name, err)
		}
		return got
	}

	fresh := mkpod("precondition-fresh")
	if err := h.c.Delete(h.ctx, fresh, client.Preconditions{UID: &fresh.UID, ResourceVersion: &fresh.ResourceVersion}); err != nil {
		t.Fatalf("delete with the version as read: %v", err)
	}
	if got := current(fresh.Name); got.DeletionTimestamp == nil {
		t.Fatalf("pod %s is not Terminating after its versioned delete", fresh.Name)
	}
	if _, ok := h.terminatingUntil[fresh.Name]; !ok {
		t.Fatalf("pod %s has no recorded deletion deadline after its versioned delete", fresh.Name)
	}

	stale := mkpod("precondition-stale")
	read := current(stale.Name)
	read.Annotations = map[string]string{"model.example.com/touch": "1"}
	if err := h.c.Update(h.ctx, read); err != nil {
		t.Fatalf("move the record past the read version: %v", err)
	}
	if err := h.c.Delete(h.ctx, stale, client.Preconditions{UID: &stale.UID, ResourceVersion: &stale.ResourceVersion}); !apierrors.IsConflict(err) {
		t.Fatalf("delete with a stale version = %v, want a conflict", err)
	}
	if got := current(stale.Name); got.DeletionTimestamp != nil {
		t.Fatalf("pod %s went Terminating on a refused delete", stale.Name)
	}
	if _, ok := h.terminatingUntil[stale.Name]; ok {
		t.Fatalf("pod %s recorded a deletion deadline on a refused delete", stale.Name)
	}
	live := current(stale.Name)
	if err := h.c.Delete(h.ctx, live, client.Preconditions{UID: &live.UID, ResourceVersion: &live.ResourceVersion}); err != nil {
		t.Fatalf("delete with the version re-read: %v", err)
	}
	if got := current(stale.Name); got.DeletionTimestamp == nil {
		t.Fatalf("pod %s is not Terminating after its re-read delete", stale.Name)
	}

	instant := mkpod("precondition-instant")
	zero := int64(0)
	if err := h.c.Delete(h.ctx, instant, client.GracePeriodSeconds(zero), client.Preconditions{UID: &instant.UID, ResourceVersion: &instant.ResourceVersion}); err != nil {
		t.Fatalf("grace-0 delete with the version as read: %v", err)
	}
	if err := h.c.Get(h.ctx, client.ObjectKey{Namespace: recoveryNS, Name: instant.Name}, &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("get after grace-0 versioned delete = %v, want NotFound", err)
	}
}

func TestInterceptDeleteKeepsAPodEditedAfterTheFinalizerWrite(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.podGrace = time.Minute
	base := fake.NewClientBuilder().WithScheme(h.c.Scheme()).Build()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "runner", Namespace: recoveryNS, UID: "first"}}
	if err := base.Create(h.ctx, pod); err != nil {
		t.Fatal(err)
	}
	writer := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := next.Update(ctx, obj, opts...); err != nil {
				return err
			}
			if !slices.Contains(obj.GetFinalizers(), terminationFinalizer) {
				return nil
			}
			changed := obj.(*corev1.Pod).DeepCopy()
			changed.Labels = map[string]string{"version": "two"}
			return next.Update(ctx, changed)
		},
	})
	err := h.interceptDelete(h.ctx, writer, pod, client.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion})
	if !apierrors.IsConflict(err) {
		t.Errorf("delete after a second writer changed the pod = %v, want a conflict", err)
	}
	got := &corev1.Pod{}
	if err := base.Get(h.ctx, client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatal(err)
	}
	if got.Labels["version"] != "two" || got.DeletionTimestamp != nil || len(got.Finalizers) != 0 {
		t.Errorf("pod version %s has labels %v, deletion time %v and finalizers %v",
			got.ResourceVersion, got.Labels, got.DeletionTimestamp, got.Finalizers)
	}
	if _, ok := h.terminatingUntil[pod.Name]; ok {
		t.Error("the refused delete recorded a deadline")
	}
}

func TestInterceptDeleteKeepsTheNextPodWithTheSameName(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.podGrace = time.Minute
	base := fake.NewClientBuilder().WithScheme(h.c.Scheme()).Build()
	first := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "runner", Namespace: recoveryNS, UID: "first", Finalizers: []string{terminationFinalizer},
	}}
	if err := base.Create(h.ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := base.Delete(h.ctx, first); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(first)
	if err := base.Get(h.ctx, key, first); err != nil {
		t.Fatal(err)
	}
	second := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "second"}}
	writer := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := next.Update(ctx, obj, opts...); err != nil {
				return err
			}
			return next.Create(ctx, second)
		},
	})
	pre := client.Preconditions{UID: &first.UID, ResourceVersion: &first.ResourceVersion}
	if err := h.interceptDelete(h.ctx, writer, first, client.GracePeriodSeconds(0), pre); err != nil {
		t.Fatalf("finish deleting the first pod: %v", err)
	}
	got := &corev1.Pod{}
	if err := base.Get(h.ctx, key, got); err != nil {
		t.Fatalf("read the second pod after deleting the first: %v", err)
	}
	if got.UID != second.UID || got.DeletionTimestamp != nil {
		t.Fatalf("got pod %q with deletion time %v, want the live second pod", got.UID, got.DeletionTimestamp)
	}
}

func TestInterceptDeleteChecksThePodUIDBeforeChangingIt(t *testing.T) {
	for _, grace := range []client.GracePeriodSeconds{0, 30} {
		t.Run(fmt.Sprintf("%d seconds", grace), func(t *testing.T) {
			h := newRecoveryHarness(t, false)
			h.podGrace = time.Minute
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "runner", Namespace: recoveryNS}}
			if err := h.c.Create(h.ctx, pod); err != nil {
				t.Fatal(err)
			}
			other := types.UID("another-pod")
			pre := client.Preconditions{UID: &other, ResourceVersion: &pod.ResourceVersion}
			if err := h.c.Delete(h.ctx, pod, grace, pre); !apierrors.IsConflict(err) {
				t.Errorf("delete with a different pod UID = %v, want a conflict", err)
			}
			got := &corev1.Pod{}
			if err := h.c.Get(h.ctx, client.ObjectKeyFromObject(pod), got); err != nil {
				t.Fatal(err)
			}
			if got.UID != pod.UID || got.ResourceVersion != pod.ResourceVersion || got.DeletionTimestamp != nil {
				t.Errorf("refused delete changed pod %q at version %q to %q at %q, deletion time %v",
					pod.UID, pod.ResourceVersion, got.UID, got.ResourceVersion, got.DeletionTimestamp)
			}
			if _, ok := h.terminatingUntil[pod.Name]; ok {
				t.Error("the refused delete recorded a deadline")
			}
		})
	}
}

// preempt is the scheduler taking the pod of runner at idx for a pod of
// higher priority: the DisruptionTarget condition lands, then a graceful
// delete under the pod's own grace. The process exits clean on SIGTERM,
// so with podGrace set the kubelet model reports the pod Succeeded on its
// next pass and removes it on the one after; with none the object is
// gone at once.
func (h *recoveryHarness) preempt(idx int32, runner string) {
	h.t.Helper()
	pod := h.podOf(idx, runner)
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:               corev1.DisruptionTarget,
		Status:             corev1.ConditionTrue,
		Reason:             corev1.PodReasonPreemptionByScheduler,
		Message:            "preempted by a pod of higher priority",
		LastTransitionTime: metav1.NewTime(h.clk.Now()),
	})
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("stamp DisruptionTarget on %s: %v", pod.Name, err)
	}
	if h.exitsCleanOnStop == nil {
		h.exitsCleanOnStop = map[string]bool{}
	}
	h.exitsCleanOnStop[pod.Name] = true
	if h.stopLag > 0 {
		if h.stillStopping == nil {
			h.stillStopping = map[string]int{}
		}
		h.stillStopping[pod.Name] = h.stopLag
	}
	if err := h.c.Delete(h.ctx, pod); err != nil {
		h.t.Fatalf("preempt %s: %v", pod.Name, err)
	}
}

// deleteNode removes the Node object under name with its pods still
// bound to it, the way a cloud provider removes a machine that is gone:
// the kubelet is stopped first, so the node model stops reporting every
// pod on it, and nothing in the control plane touches those pods afterwards.
func (h *recoveryHarness) deleteNode(name string) {
	h.t.Helper()
	h.deadNodes[name] = true
	if err := h.c.Delete(h.ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		h.t.Fatalf("delete node %s: %v", name, err)
	}
}

func (c *laggingPodListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	pods, ok := list.(*corev1.PodList)
	if !ok || c.served {
		return c.Client.List(ctx, list, opts...)
	}
	c.served = true
	pods.Items = make([]corev1.Pod, 0, len(c.stale))
	for i := range c.stale {
		pods.Items = append(pods.Items, *c.stale[i].DeepCopy())
	}
	return nil
}

func TestCorrectiveRecovery_Gang_InitialCreateRetarget(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.setTarget(h.revBad, badImage)
	h.step()

	initial := h.livePods()
	if len(initial) != 2 {
		t.Fatalf("initial Create: got %d pods want leader and worker", len(initial))
	}
	removedWorker := false
	for _, pod := range initial {
		if pod.Labels[query.LabelRunner] != "worker" {
			continue
		}
		if err := h.c.Delete(h.ctx, pod); err != nil {
			t.Fatalf("delete worker %s: %v", pod.Name, err)
		}
		removedWorker = true
		break
	}
	if !removedWorker {
		t.Fatal("initial Create did not produce a worker pod")
	}

	h.setTarget(h.revFixed, fixedImage)
	converged := h.runWithInvariant(80,
		func() bool { return h.converged(h.revFixed.Name) },
		func() {
			revisionsByInstance := map[string]map[string]struct{}{}
			for _, pod := range h.livePods() {
				index := pod.Labels[query.LabelInstanceIdx]
				if revisionsByInstance[index] == nil {
					revisionsByInstance[index] = map[string]struct{}{}
				}
				if hash := pod.Labels[query.LabelRevisionHash]; hash != "" {
					revisionsByInstance[index][hash] = struct{}{}
				}
			}
			for index, revisions := range revisionsByInstance {
				if len(revisions) > 1 {
					t.Fatalf("instance %s contains pods from multiple revisions: %v; statuses=%+v", index, revisions, h.irStatuses())
				}
			}
		})
	if !converged {
		h.dumpState("initial Create retarget wedged")
		t.Fatalf("gang initial Create did not converge after a corrective edit")
	}
}

// ---------------------------------------------------------------------------
// Roll-forward: corrective NEW revision.
// ---------------------------------------------------------------------------

// TestCorrectiveRecovery_SinglePod_RollForward covers the corrective
// release of a single-pod instance: Held + Phase=Failed + the
// bad-revision pod still occupying the surge ordinal, then a corrective
// NEW revision. The rollout must converge on the corrective revision
// with zero manual intervention: reclassifyByRevisionHash
// (ops/update_surge.go) routes the dead pod — labeled a third revision,
// neither RunningRevision nor the pinned target — into the drain set,
// the stale-slot eviction clears the surge ordinal, and the fresh surge
// drives to the fixed revision. The serving source must
// stay in rotation throughout: the recovery is SurgeThenDrain, so
// capacity never drops to zero while the wreckage is cleaned.
func TestCorrectiveRecovery_SinglePod_RollForward(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(5)
	h.dumpState("at Held (single-pod)")

	h.setTarget(h.revFixed, fixedImage)
	converged := h.runWithInvariant(80,
		func() bool { return h.converged(h.revFixed.Name) },
		func() {
			if len(h.servingPods()) == 0 {
				t.Fatalf("no pod serving mid-recovery: the cleanup pulled the healthy source out of rotation before the corrective surge was ready")
			}
		})
	if !converged {
		h.dumpState("roll-forward wedged (single-pod)")
		t.Fatalf("single-pod roll-forward after Held did not converge")
	}
}

// TestCorrectiveRecovery_SinglePod_StuckSurgeAbandonedOnBoundedGrace covers
// the corrective edit behind a stuck surge. The replacement of an in-flight
// surge runs but never becomes ContainersReady: nothing escalates it before
// the operation deadline, and it holds the Instance's surge slot. A
// corrective revision abandons it, and the replacement it never marked
// serving must go on the configured abandoned-replacement grace rather than
// on the pod's own termination grace, which here is far longer than the
// run: the kubelet model keeps a deleted pod Terminating for the grace its
// delete names. The corrective replacement lands within that bound, the
// source serves throughout, and the Instance converges on the corrective
// revision.
//
// Cells: instance/Update/Surge/spec.revision/before
func TestCorrectiveRecovery_SinglePod_StuckSurgeAbandonedOnBoundedGrace(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.podGrace = 10 * time.Minute
	h.retiredReplacementGrace = 10 * time.Second
	h.driveToReadyOnV1()

	revStuck := h.ensureRevision(recoveryPodSpec(stuckImage))
	h.setTarget(revStuck, stuckImage)
	if !h.run(10, func() bool { return h.surgeOpen(0) && h.livePodOnImage(stuckImage) }) {
		h.dumpState("surge toward the never-Ready revision")
		t.Fatalf("the surge toward the never-Ready revision never opened")
	}
	h.settle(3)
	if !h.surgeOpen(0) || h.instance(0).Phase == workloadtypes.InstancePhaseFailed {
		h.dumpState("stuck surge")
		t.Fatalf("a Running, never-Ready replacement must hold the surge open, not escalate")
	}

	// Every pass advances the clock by at least the dispatcher cadence, so
	// this bound is a few cadences past the abandoned-replacement grace and
	// far short of the pod's own grace.
	h.setTarget(h.revFixed, fixedImage)
	landed := h.runWithInvariant(8,
		func() bool { return h.livePodOnImage(fixedImage) },
		func() {
			if len(h.servingPods()) == 0 {
				t.Fatalf("no pod serving while the stuck surge is abandoned: the source left rotation before the corrective replacement was ready")
			}
		})
	if !landed {
		h.dumpState("corrective edit behind the stuck surge")
		t.Fatalf("the corrective replacement did not land within the abandoned-replacement grace: the abandoned never-Ready replacement held the surge slot for its own termination grace")
	}
	if h.livePodOnImage(stuckImage) {
		t.Fatalf("the abandoned never-Ready replacement is still live beside the corrective one")
	}
	if !h.run(80, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("corrective convergence")
		t.Fatalf("the corrective revision did not converge after the stuck surge was abandoned")
	}
}

// TestReconcile_SurgeBudgetLoweredUnderKeptFailedReplacements_CorrectedPushLands:
// 24 single-pod Instances serve v1 under SurgeThenDrain with maxSurge 25
// percent, six Instances, and maxUnavailable 0. The operator pushes a
// version whose readiness check never passes: OME builds six replacements
// beside the 24, none turns Ready, the ready timeout records the six
// attempts Failed, and the six pods stay beside their serving sources.
// The operator lowers maxSurge to 1 to cap the extra capacity while the
// push is broken, then pushes the fix. A start on an Instance that keeps a
// failed replacement removes that replacement before it creates anything,
// so it adds no pod, and the lowered budget admits it whatever the other
// Instances keep: the first pass of the fix starts exactly one such
// Instance while the Instances without a failed replacement wait, at most
// one start is open at a time from then on, the pod count never rises
// above the 30 that stood when the budget was lowered, and the fix lands
// on every Instance.
//
// Cells: instance/Failed/spec.revision/before, instance/Failed/gate.deny[Budget]/before
func TestReconcile_SurgeBudgetLoweredUnderKeptFailedReplacements_CorrectedPushLands(t *testing.T) {
	const replicas = 24
	const surgeBefore = 6
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = replicas
	none := workloadtypes.RestartPolicyNone
	maxSurge := intstr.FromString("25%")
	maxUnavailable := intstr.FromInt32(0)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy: &none,
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategySurgeThenDrain,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
		// The ready timeout is what records a replacement that never turns
		// Ready as a failed attempt.
		InstanceReadyTimeout: &metav1.Duration{Duration: 4 * time.Minute},
	}
	// The broken push's retries come due long after the fix is pushed, so
	// the fix is the only start the budget is asked for.
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 10 * time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	// Version 2: v1's image behind a readiness check its pod never passes.
	brokenSpec := h.podSpec(goodImage)
	brokenSpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
	}}
	revBroken := h.ensureRevision(brokenSpec)
	brokenHash := query.RevisionOf(revBroken).Hash()
	h.setTarget(revBroken, goodImage)
	h.desired.PodSpec = brokenSpec

	// keepingFailedReplacement lists the Instances recorded Failed with no
	// operation whose replacement on the broken version still stands.
	keepingFailedReplacement := func() []int32 {
		var out []int32
		for _, s := range h.irStatuses() {
			if s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil {
				continue
			}
			for _, pod := range h.podsOf(s.Index) {
				if pod.Labels[query.LabelRevisionHash] == brokenHash {
					out = append(out, s.Index)
					break
				}
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	withinBudget := func(budget int32) func() {
		return func() {
			if n := escalation.CurrentSurgeInFlight(h.irStatuses()); n > budget {
				h.dumpState("budget")
				t.Fatalf("%d surge starts open under a surge budget of %d", n, budget)
			}
		}
	}
	if !h.runWithInvariant(40, func() bool { return len(keepingFailedReplacement()) == surgeBefore }, withinBudget(surgeBefore)) {
		h.dumpState("broken push")
		t.Fatalf("the broken push's %d attempts were never recorded Failed with their replacements standing, got %v", surgeBefore, keepingFailedReplacement())
	}
	if got := len(h.livePods()); got != replicas+surgeBefore {
		t.Fatalf("%d live pods after the broken push, want the %d sources and %d replacements", got, replicas, surgeBefore)
	}

	// The operator lowers maxSurge to 1 while the push is broken, and
	// pushes the fix a pass later.
	one := intstr.FromInt32(1)
	h.lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = &one
	h.setTarget(revBroken, goodImage)
	h.desired.PodSpec = brokenSpec
	h.step()
	keeping := keepingFailedReplacement()
	if len(keeping) != surgeBefore {
		t.Fatalf("the lowered budget must leave the %d failed replacements standing, got %v", surgeBefore, keeping)
	}
	h.setTarget(h.revFixed, fixedImage)
	h.step()

	// The first pass of the fix starts exactly one Instance that keeps a
	// failed replacement; every Instance without one waits.
	var started []int32
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseUpdating && s.Operation != nil && s.Operation.TargetRevision == h.revFixed.Name {
			started = append(started, s.Index)
		}
	}
	if len(started) != 1 || !slices.Contains(keeping, started[0]) {
		h.dumpState("first pass of the fix")
		t.Fatalf("the fix must start one Instance that keeps a failed replacement (one of %v), started %v; hold: %+v", keeping, started, h.lastHold())
	}
	for idx := int32(0); idx < replicas; idx++ {
		if !slices.Contains(keeping, idx) && !h.untouchedOn(idx, h.revV1) {
			h.dumpState("first pass of the fix")
			t.Fatalf("instance %d keeps no failed replacement and must wait for the Instances that do, got %+v", idx, h.instance(idx))
		}
	}

	// The whole roll: one start at a time, never more pods than stood when
	// the budget was lowered, and every Instance on the fix at the end.
	landed := h.runWithInvariant(600, func() bool { return h.settledOn(h.revFixed, replicas) }, func() {
		withinBudget(1)()
		if n := len(h.livePods()); n > replicas+surgeBefore {
			h.dumpState("pod count")
			t.Fatalf("%d live pods, more than the %d that stood when the budget was lowered", n, replicas+surgeBefore)
		}
	})
	if !landed {
		h.dumpState("corrected push")
		t.Fatalf("the fix never landed on every Instance; still keeping a failed replacement: %v; last hold: %+v", keepingFailedReplacement(), h.lastHold())
	}
}

// TestCorrectiveRecovery_Gang_RollForward pins gang recovery from the
// settled at-Held state (which the abandon path leaves CLEAN: source
// Ready on v1, marker removed, surge pods deleted).
func TestCorrectiveRecovery_Gang_RollForward(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(5)
	h.dumpState("at Held (gang)")

	h.setTarget(h.revFixed, fixedImage)
	if !h.run(80, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("roll-forward wedged")
		t.Fatalf("gang roll-forward after Held did not converge")
	}
}

// TestCorrectiveRecovery_Gang_RollForward_MidWreckage pins the dirty
// timing: the corrective revision lands while the source is
// Failed-with-Operation toward the bad revision, the GangSurgeTarget
// marker still exists, and the crashed surge gang's pods are still
// live. The Failed continuation must dispatch, abandon the stale surge,
// and re-surge toward the corrective revision.
func TestCorrectiveRecovery_Gang_RollForward_MidWreckage(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.driveToReadyOnV1()

	h.setTarget(h.revBad, badImage)
	if !h.run(60, func() bool { return h.gangMidWreckage() }) {
		h.dumpState("exhaustion")
		t.Fatalf("never reached the mid-wreckage state (source Failed-with-op + marker + live bad pods)")
	}
	h.dumpState("mid-wreckage (gang)")

	h.setTarget(h.revFixed, fixedImage)
	if !h.run(80, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("roll-forward wedged")
		t.Fatalf("gang mid-wreckage roll-forward did not converge")
	}
}

// gangMidWreckage reports the dirty gang state: source instance
// Phase=Failed with a preserved gang-surge Update Operation, the surge
// marker present, and the bad gang's pods live.
func (h *recoveryHarness) gangMidWreckage() bool {
	var source, marker *workloadtypes.InstanceStatus
	sts := h.irStatuses()
	for i := range sts {
		s := &sts[i]
		if s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate && s.Operation.SurgeIndex != nil {
			source = s
		}
		if s.Operation != nil && s.Operation.Step == workloadtypes.UpdateStepGangSurgeTarget {
			marker = s
		}
	}
	return source != nil && source.Phase == workloadtypes.InstancePhaseFailed &&
		marker != nil && len(h.badPods()) > 0
}

// ---------------------------------------------------------------------------
// Roll-back: corrective target == the exact prior revision — zero
// revision distance, so the update trigger never fires and recovery is
// owned by the wreckage-cleanup path.
// ---------------------------------------------------------------------------

// TestCorrectiveRecovery_SinglePod_RollBack reproduces the undo path
// from the settled at-Held state: the operator reverts the spec so the
// target revision equals the instance's RunningRevision. Stock
// Deployments recover here for free; OMENative must too.
// The update trigger stays revision-diff-keyed and correctly declines
// (pinned below) — recovery arrives via Plan's wreckage scan
// (UpdateItem.CleanupOnly -> ops.CleanupWreckage), which deletes the
// dead surge pod without ever touching the serving source: the
// original v1 pod stays in rotation through the whole undo.
func TestCorrectiveRecovery_SinglePod_RollBack(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(5)
	h.dumpState("at Held (single-pod)")

	// The healthy v1 pod that must keep serving through the undo.
	serving := h.servingPods()
	if len(serving) != 1 || serving[0].Spec.Containers[0].Image != goodImage {
		t.Fatalf("precondition: exactly the good v1 pod serving at Held, got %d serving", len(serving))
	}
	originalPod := serving[0].Name

	// Pin the trigger contract: the pure evaluation declines
	// (RunningRevision == target fast-path) — cleanup is Plan's wreckage
	// scan, not a widened trigger.
	h.setTarget(h.revV1, goodImage)
	in := h.buildInput()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, h.desired, in.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	dec := workloadops.EvaluateUpdateTrigger(in, plan.Instances[0], h.target, nil)
	if dec.Trigger || dec.AdoptRevision || dec.RetryAfter != 0 {
		t.Fatalf("expected the update trigger to keep declining (RunningRevision==target fast-path), got %+v", dec)
	}

	converged := h.runWithInvariant(60,
		func() bool { return h.converged(h.revV1.Name) },
		func() {
			for _, p := range h.servingPods() {
				if p.Name != originalPod {
					t.Fatalf("pod %s entered rotation during the undo; only the original %s may serve", p.Name, originalPod)
				}
			}
			if len(h.servingPods()) == 0 {
				t.Fatalf("the original pod left rotation during the undo (capacity outage)")
			}
		})
	if !converged {
		h.dumpState("roll-back wedged (single-pod)")
		t.Fatalf("single-pod roll-back after Held did not converge")
	}
	if got := h.servingPods(); len(got) != 1 || got[0].Name != originalPod {
		t.Fatalf("the original pod must still be the serving pod after the undo, got %v", got)
	}
}

// TestCorrectiveRecovery_Gang_RollBack_MidWreckage is the gang variant
// of the undo path at the dirty timing: the roll-back lands while the
// source is Failed-with-Operation toward the bad revision, the
// GangSurgeTarget marker is present, and the crashed replacement gang's
// pods are live. Convergence must be automatic: either the
// Failed continuation's abandon tears the wreckage down, or — once the
// source is re-adopted Ready and its operation cleared — the orphaned
// marker falls out of the plan's pinned set (marker-liveness invariant,
// plan.go updateSurgeInFlightIndices) and the scale-down pass reaps the
// dead gang.
func TestCorrectiveRecovery_Gang_RollBack_MidWreckage(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.driveToReadyOnV1()

	h.setTarget(h.revBad, badImage)
	if !h.run(60, func() bool { return h.gangMidWreckage() }) {
		h.dumpState("exhaustion")
		t.Fatalf("never reached the mid-wreckage state")
	}
	h.dumpState("mid-wreckage (gang)")

	h.setTarget(h.revV1, goodImage)
	if !h.run(80, func() bool { return h.converged(h.revV1.Name) }) {
		h.dumpState("roll-back wedged (gang)")
		t.Fatalf("gang mid-wreckage roll-back did not converge")
	}
}

// TestCorrectiveRecovery_Gang_RollBack_PostHeld: the gang roll-back from
// the SETTLED at-Held state needs no work: the final abandon left the
// source Ready on v1 with no wreckage, so a target equal to v1 is already
// met. The dirty timing is covered by
// TestCorrectiveRecovery_Gang_RollBack_MidWreckage.
//
// Cells: instance/Failed/gate.deny[Held]/before
func TestCorrectiveRecovery_Gang_RollBack_PostHeld(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(5)
	h.dumpState("at Held (gang)")

	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.converged(h.revV1.Name) }) {
		h.dumpState("post-Held roll-back")
		t.Fatalf("gang roll-back from the clean at-Held state must converge trivially")
	}
}

// A row parked at Failed holds no attempt, so most of what an operator
// can change mid-flight has no reader on it. These tests pin that: the
// row, its RetryBlock and the cluster come out of the pass exactly as
// they went in, whichever knob moved.

// failedRowTarget is the revision the parked row is held on.
const failedRowTarget = "llama-70b-engine-target01"

// failedRowFixture is a disposed fresh start: one Instance stamped
// Failed with no operation, held on its target revision by a Held
// RetryBlock, and no pods. Without the block the Create pass would
// re-materialize it, so the block is what keeps the row parked for the
// length of a pass.
func failedRowFixture(t *testing.T) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan, *appsv1.ControllerRevision, *testAtomicMutationStore, *[]string) {
	t.Helper()
	in := minimalInput(t)
	in.ObservedState.UpdateRevision = failedRowTarget
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseFailed, PodCount: 1},
	}
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{
		{TargetRevision: failedRowTarget, State: workloadtypes.RetryBlockHeld},
	}
	removed := recordRetryBlockRemovals(&in)
	store := installTestAtomicMutationStore(&in)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: failedRowTarget}}
	return in, minimalPlan(), target, store, removed
}

// runFailedRowPass reconciles the fixture once and asserts the row came
// out untouched: no status write, still Failed with no operation, no
// pod materialized, and its block intact.
func runFailedRowPass(t *testing.T, in workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, target *appsv1.ControllerRevision, store *testAtomicMutationStore, removed *[]string) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{Client: c}, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if store.writes != 0 {
		t.Errorf("status writes: got %d want 0", store.writes)
	}
	got := store.status(0)
	if got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Operation != nil {
		t.Errorf("row: got %+v want Failed with no operation", got)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(in.Key.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("pods: got %d want none; the Held block denies the fresh start", len(pods.Items))
	}
	if len(*removed) != 0 {
		t.Errorf("RetryBlock removals: got %v want none; the row's block is for a live revision", *removed)
	}
}

// TestFailedRow_OperatorConfigChangesLeaveItParked: the requeue cadence,
// the gang schedule clamp and the migration audit caps are all consulted
// by work in flight — a wake-up to schedule, a PodGroup to build, a
// migration to admit. A Failed row has none of those, so changing any of
// them reaches it with no reader.
//
// Cells: instance/Failed/config.changed[requeue]/before, instance/Failed/config.changed[gangScheduleTimeout]/before, instance/Failed/config.changed[audit]/before
func TestFailedRow_OperatorConfigChangesLeaveItParked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*workloadtypes.ReconcileInput, *workloadtypes.ComponentPlan)
	}{
		{
			name: "requeue cadence",
			change: func(in *workloadtypes.ReconcileInput, _ *workloadtypes.ComponentPlan) {
				in.Requeue = workloadtypes.RequeueIntervals{Operation: 90 * time.Second, Gate: 45 * time.Second}
			},
		},
		{
			name: "gang schedule clamp",
			change: func(_ *workloadtypes.ReconcileInput, plan *workloadtypes.ComponentPlan) {
				plan.GangScheduleTimeout = &workloadtypes.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
			},
		},
		{
			name: "migration audit caps",
			change: func(in *workloadtypes.ReconcileInput, _ *workloadtypes.ComponentPlan) {
				in.MigrationAudit = &workloadtypes.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 2, Window: time.Hour}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, plan, target, store, removed := failedRowFixture(t)
			tc.change(&in, &plan)
			runFailedRowPass(t, in, plan, target, store, removed)
		})
	}
}

// TestFailedRow_ExcludedAnnotationEditDoesNotRedriveIt: an edit to an
// annotation the revision payload filters out leaves the hash where it
// was, so the row's target does not move and the pass has nothing new to
// act on. The hash check is half the claim — without it, a pass that
// wrote nothing would only mean the edit never reached the renderer.
//
// Cells: instance/Failed/spec.annotationOnly/before
func TestFailedRow_ExcludedAnnotationEditDoesNotRedriveIt(t *testing.T) {
	in, plan, target, store, removed := failedRowFixture(t)
	before := &metav1.ObjectMeta{Annotations: map[string]string{"ome.io/base-model-name": "llama-7b"}}
	after := &metav1.ObjectMeta{Annotations: map[string]string{
		"ome.io/base-model-name":                   "llama-7b",
		constants.ReleaseHeldRevisionAnnotationKey: failedRowTarget,
	}}
	hBefore, _, err := revision.Hash(in.DesiredSpec.PodSpec, before, nil, "")
	if err != nil {
		t.Fatalf("hash before the edit: %v", err)
	}
	hAfter, _, err := revision.Hash(in.DesiredSpec.PodSpec, after, nil, "")
	if err != nil {
		t.Fatalf("hash after the edit: %v", err)
	}
	if hBefore != hAfter {
		t.Fatalf("an excluded annotation moved the hash: before=%s after=%s", hBefore, hAfter)
	}

	in.DesiredSpec.PodTemplateObjectMeta = after
	runFailedRowPass(t, in, plan, target, store, removed)
}

// TestFailedRow_SupersedePruneKeepsTheBlockItWaitsOn: the end-of-pass
// prune is what bounds persisted RetryBlock history, and it is scoped to
// revisions nothing targets anymore. However much history it drops, the
// block holding this row — which is for a live revision — is never a
// candidate, and the row itself is not written either way.
//
// Cells: instance/Failed/config.changed[retryBlockHistoryLimit]/before
func TestFailedRow_SupersedePruneKeepsTheBlockItWaitsOn(t *testing.T) {
	in, plan, target, store, removed := failedRowFixture(t)
	in.ObservedState.RetryBlocks = append(in.ObservedState.RetryBlocks,
		workloadtypes.RetryBlock{TargetRevision: "llama-70b-engine-stale001", State: workloadtypes.RetryBlockHeld},
		workloadtypes.RetryBlock{TargetRevision: "llama-70b-engine-stale002", State: workloadtypes.RetryBlockBackoff},
	)

	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{Client: c}, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	want := []string{"llama-70b-engine-stale001", "llama-70b-engine-stale002"}
	if len(*removed) != len(want) {
		t.Fatalf("pruned: got %v want %v", *removed, want)
	}
	for i, rev := range want {
		if (*removed)[i] != rev {
			t.Fatalf("pruned: got %v want %v", *removed, want)
		}
	}
	if store.writes != 0 {
		t.Errorf("status writes: got %d want 0", store.writes)
	}
	if got := store.status(0); got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Operation != nil {
		t.Errorf("row: got %+v want Failed with no operation", got)
	}
}

func (c *staleInPlacePodClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if !c.stale {
		return c.Client.List(ctx, list, opts...)
	}
	pods, ok := list.(*corev1.PodList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	pods.Items = make([]corev1.Pod, 0, len(c.pods))
	for _, pod := range c.pods {
		pods.Items = append(pods.Items, *pod.DeepCopy())
	}
	return nil
}

// Teardown-mode dispatcher contract (owner deletion): the planned index
// set is treated as empty so EVERY observed Instance runs the ordinary
// Delete pipeline, and nothing else runs — no Paused gate, no
// Restart / Migrate / Update / Create. The caller owns completion
// detection and finalizer decisions, so the dispatcher only reports
// "deletes still in flight" (the configured poll interval) or "all observed
// Instances resolved" (zero result).

// TestReconcile_Teardown_DeletesEveryObservedInstance drives teardown
// against three observed Instances (with live pods) while the plan
// covers only index 0. All three indices — INCLUDING the planned one —
// must be Delete-dispatched, no pod may be created, and neither the
// migration detector nor the update pass may run.
func TestReconcile_Teardown_DeletesEveryObservedInstance(t *testing.T) {
	scheme := makeScheme(t)
	in := minimalInput(t)
	objs := []client.Object{
		enginePod("llama-70b", "prod", 0),
		enginePod("llama-70b", "prod", 1),
		enginePod("llama-70b", "prod", 2),
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in.Teardown = true
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 2, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	store := installTestAtomicMutationStore(&in)
	// A non-terminal Manual record that would be dispatched on a normal
	// reconcile; teardown must never reach the migration pass.
	in.ObservedState.Migrations = []workloadtypes.MigrationRecord{{
		RequestUUID: "teardown-mig", Trigger: workloadtypes.MigrationTriggerManual,
		Phase: workloadtypes.MigrationPhaseAccepted, SourceInstance: 0,
	}}
	migrationMutated := false
	in.MutateMigration = func(_ context.Context, _ string, _ func(*workloadtypes.MigrationRecord) bool) error {
		migrationMutated = true
		return nil
	}

	plan := minimalPlan() // covers only index 0
	plan.MigrationMode = workloadtypes.MigrationModeAuto
	// A non-nil target would arm the Update pass on a normal reconcile;
	// teardown must never reach it.
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("teardown admission must requeue immediately, got %+v", result)
	}
	for _, idx := range []int32{0, 1, 2} {
		status := store.status(idx)
		if status == nil || status.Phase != workloadtypes.InstancePhaseDeleting || status.Operation == nil || status.Operation.Type != workloadtypes.InstanceOperationDelete {
			t.Errorf("instance %d was not durably admitted for teardown: %+v", idx, status)
		}
	}
	if migrationMutated {
		t.Errorf("teardown must not run the migration pass")
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 3 {
		t.Fatalf("admission pass must have zero Pod effects; got %d Pods", len(pods.Items))
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("effect pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("teardown effect pass must use delete cadence, got %+v", result)
	}
	pods = &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods after effect pass: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("teardown must delete every Pod and create none; %d remain", len(pods.Items))
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !result.Requeue || len(store.statuses) != 0 {
		t.Fatalf("teardown completion result/statuses = %+v/%+v", result, store.statuses)
	}
}

// TestReconcile_Teardown_DeletesMigratingPair pins the mid-migration
// teardown contract: a Phase=Migrating source AND its
// Operation.Type=Migrate surge — both excluded from the NORMAL
// scale-down pass so Migrate isn't ripped apart — must each get a
// Delete dispatch under Teardown. Excluding them would leave their
// pods with no Delete op, no drain, no force-delete escalation: the
// teardown wedges forever (strict hold) or falls to un-drained GC at
// the deadline.
func TestReconcile_Teardown_DeletesMigratingPair(t *testing.T) {
	scheme := makeScheme(t)
	objs := []client.Object{
		enginePod("llama-70b", "prod", 0), // migration source
		enginePod("llama-70b", "prod", 7), // surge
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in := minimalInput(t)
	in.Teardown = true
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseMigrating},
		{Index: 7, Incarnation: 1, Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationMigrate}},
	}
	store := installTestAtomicMutationStore(&in)

	plan := minimalPlan() // covers only index 0
	plan.MigrationMode = workloadtypes.MigrationModeAuto

	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("mid-migration teardown admission must requeue immediately, got %+v", result)
	}
	for _, idx := range []int32{0, 7} {
		status := store.status(idx)
		if status == nil || status.Phase != workloadtypes.InstancePhaseDeleting || status.Operation == nil || status.Operation.Type != workloadtypes.InstanceOperationDelete {
			t.Errorf("mid-migration instance %d was not durably admitted: %+v", idx, status)
		}
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("admission pass must leave the migration pair untouched; %d Pods remain", len(pods.Items))
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("effect pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("mid-migration teardown effect result = %+v", result)
	}
	pods = &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods after effect pass: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("teardown must delete the source and surge Pods; %d remain", len(pods.Items))
	}
}

// TestReconcile_Teardown_NoInstancesNoPods_CleanReturn pins the empty
// case: nothing observed, nothing live → immediate zero result, no
// callback fires. The caller's completion check owns the rest.
func TestReconcile_Teardown_NoInstancesNoPods_CleanReturn(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in := minimalInput(t)
	in.Teardown = true
	mutations, removals := 0, 0
	in.MutateInstance = func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
		mutations++
		return nil
	}
	in.RemoveInstance = func(_ context.Context, _ int32) (bool, error) {
		removals++
		return false, nil
	}

	result, err := workload.Reconcile(context.Background(), deps, in, minimalPlan(), nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Errorf("empty teardown must return a zero result, got %+v", result)
	}
	if mutations != 0 || removals != 0 {
		t.Errorf("empty teardown must fire no status callbacks; mutations=%d removals=%d", mutations, removals)
	}
}

// TestReconcile_Teardown_PodlessInstances_RemovedAndDone pins the
// converged shape: observed Instances whose Pods are already gone still use a
// durable admission pass, a batched removal pass, and a final verification.
func TestReconcile_Teardown_PodlessInstances_RemovedAndDone(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in := minimalInput(t)
	in.Teardown = true
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseDeleting},
	}
	store := installTestAtomicMutationStore(&in)

	result, err := workload.Reconcile(context.Background(), deps, in, minimalPlan(), nil)
	if err != nil {
		t.Fatalf("admission pass: %v", err)
	}
	if !result.Requeue || len(store.statuses) != 2 {
		t.Fatalf("podless admission result/statuses = %+v/%+v", result, store.statuses)
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, minimalPlan(), nil)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !result.Requeue || len(store.statuses) != 0 {
		t.Fatalf("podless completion result/statuses = %+v/%+v", result, store.statuses)
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, minimalPlan(), nil)
	if err != nil {
		t.Fatalf("verification pass: %v", err)
	}
	if !result.IsZero() {
		t.Errorf("fully resolved teardown must return zero, got %+v", result)
	}
}

// TestReconcile_Teardown_IgnoresPaused pins that teardown short-circuits
// ahead of the Paused gate: an operator pause must not hold a deletion's
// Delete dispatch (deletion is the stronger intent).
func TestReconcile_Teardown_IgnoresPaused(t *testing.T) {
	scheme := makeScheme(t)
	pod := enginePod("llama-70b", "prod", 0)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}

	in := minimalInput(t)
	in.Teardown = true
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	store := installTestAtomicMutationStore(&in)
	plan := minimalPlan()
	plan.Paused = true

	result, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("admission pass: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("paused teardown admission must requeue immediately, got %+v", result)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("admission pass must leave the Pod untouched; %d remain", len(pods.Items))
	}

	store.sync(&in)
	result, err = workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("effect pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("paused teardown effect pass must use delete cadence, got %+v", result)
	}
	pods = &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods after effect pass: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("paused teardown must still delete the Pod; %d remain", len(pods.Items))
	}
}

// Terminal-pod recovery: a pod the kubelet rejects at admission (phase
// Failed, no container ever started) still occupies its stable name. The
// owning operation must delete it and recreate the target within the same
// attempt, paced by the update retry ladder and bounded by the attempt's
// deadline; a gang recycles as a whole.
//
// The harness is the closed-loop recoveryHarness with a kubelet that
// rejects admissions on demand: fake client + fake clock + IR-backed
// InstanceStatus round-trip + in-memory RetryBlocks.

const (
	admissionRejectReason = "UnexpectedAdmissionError"
	// admissionStep is the loop's clock advance per pass — the op requeue
	// interval, so pacing can be observed at that resolution.
	admissionStep = 5 * time.Second
)

// admission records one pod object the kubelet saw for the first time.
type admission struct {
	name        string
	incarnation string
	at          time.Time
	rejected    bool
	// op is the Instance's operation that issued the pod (nil when none).
	op *workloadtypes.InstanceOperation
}

type admissionHarness struct {
	t    *testing.T
	ctx  context.Context
	c    client.Client
	isvc *v1beta1.InferenceService
	clk  *clocktesting.FakeClock

	desired workloadtypes.WorkloadDesiredSpec
	target  *appsv1.ControllerRevision
	policy  *workloadtypes.RetryPolicy

	// reject decides whether the kubelet rejects the n-th pod object
	// (1-based) it sees under a name.
	reject func(name string, n int) bool
	seen   map[string]int

	admissions      []admission
	currentRevision string
	blocks          []workloadtypes.RetryBlock
	phases          map[workloadtypes.InstancePhase]int
	opTypes         map[workloadtypes.InstanceOperationType]int
}

func newAdmissionHarness(t *testing.T, multiPod bool, reject func(name string, n int) bool) *admissionHarness {
	t.Helper()
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: recoveryOwner, Namespace: recoveryNS, UID: "uid-1",
	}}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc).Build()
	h := &admissionHarness{
		t:    t,
		ctx:  context.Background(),
		c:    c,
		isvc: isvc,
		// Status timestamps round-trip at second precision.
		clk:     clocktesting.NewFakeClock(time.Now().Truncate(time.Second)),
		policy:  &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2},
		reject:  reject,
		seen:    map[string]int{},
		phases:  map[workloadtypes.InstancePhase]int{},
		opTypes: map[workloadtypes.InstanceOperationType]int{},
	}
	spec := recoveryPodSpec(goodImage)
	var workerSpec *corev1.PodSpec
	if multiPod {
		workerSpec = spec.DeepCopy()
	}
	cr, _, err := revision.EnsureControllerRevisionWithWorker(
		h.ctx, h.c, h.c, h.isvc,
		v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		revision.Key{Namespace: recoveryNS, Name: recoveryOwner + "-" + string(workloadtypes.ComponentEngine)},
		spec, workerSpec, nil, nil, h.isvc.UID,
	)
	if err != nil {
		t.Fatalf("EnsureControllerRevision: %v", err)
	}
	h.target = cr
	// BuildPlan carries only the per-resource readiness window — the operator
	// ConfigMap fallback is the adapter's job — so the harness sets one.
	h.desired = workloadtypes.WorkloadDesiredSpec{
		Replicas: 1,
		PodSpec:  spec,
		Lifecycle: workloadtypes.Lifecycle{
			InstanceReadyTimeout: &metav1.Duration{Duration: 30 * time.Minute},
		},
	}
	if multiPod {
		h.desired.MultiPod = true
		h.desired.WorkerPodSpec = workerSpec
		h.desired.Runners = []workloadtypes.Runner{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	} else {
		h.desired.Runners = []workloadtypes.Runner{{Name: "default", Size: 1}}
	}
	return h
}

func (h *admissionHarness) irKey() types.NamespacedName {
	return types.NamespacedName{Namespace: recoveryNS, Name: recoveryOwner + "-" + string(workloadtypes.ComponentEngine)}
}

func (h *admissionHarness) irStatuses() []workloadtypes.InstanceStatus {
	h.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := h.c.Get(h.ctx, h.irKey(), ir); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		h.t.Fatalf("get IR: %v", err)
	}
	out := make([]workloadtypes.InstanceStatus, 0, len(ir.Status.InstanceStatuses))
	for _, s := range ir.Status.InstanceStatuses {
		out = append(out, v1beta1convert.InstanceStatusToWorkload(s))
	}
	return out
}

// status returns the single Instance's status, or nil before it exists.
func (h *admissionHarness) status() *workloadtypes.InstanceStatus {
	for _, s := range h.irStatuses() {
		if s.Index == 0 {
			return &s
		}
	}
	return nil
}

func (h *admissionHarness) removeInstance() func(ctx context.Context, idx int32) (bool, error) {
	return func(ctx context.Context, idx int32) (bool, error) {
		ir := &v1beta1.InferenceReplica{}
		if err := h.c.Get(ctx, h.irKey(), ir); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		for i, s := range ir.Status.InstanceStatuses {
			if s.Index != idx {
				continue
			}
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses[:i], ir.Status.InstanceStatuses[i+1:]...)
			return true, h.c.Status().Update(ctx, ir)
		}
		return false, nil
	}
}

func (h *admissionHarness) buildInput() workloadtypes.ReconcileInput {
	in := workloadtypes.ReconcileInput{
		OwnerObject: h.isvc,
		OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget: h.isvc,
		Key: workloadtypes.Key{
			Namespace: recoveryNS,
			Component: workloadtypes.ComponentEngine,
			OwnerName: recoveryOwner,
		},
		DesiredSpec: h.desired,
		ObservedState: workloadtypes.WorkloadObservedState{
			InstanceStatuses: h.irStatuses(),
			RetryBlocks:      append([]workloadtypes.RetryBlock(nil), h.blocks...),
			CurrentRevision:  h.currentRevision,
			UpdateRevision:   h.target.Name,
		},
		MutateInstance:    roundTripMutateInstance(h.c, h.isvc, workloadtypes.ComponentEngine),
		RemoveInstance:    h.removeInstance(),
		UpdateRetryPolicy: h.policy,
		StuckPodGrace:     30 * time.Second,
		Clock:             h.clk,
		MutateRetryBlock: func(_ context.Context, rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
			pos := -1
			b := workloadtypes.RetryBlock{TargetRevision: rev}
			for i := range h.blocks {
				if h.blocks[i].TargetRevision == rev {
					pos, b = i, h.blocks[i]
					break
				}
			}
			switch mutate(&b) {
			case workloadtypes.RetryBlockPersist:
				if pos == -1 {
					h.blocks = append(h.blocks, b)
				} else {
					h.blocks[pos] = b
				}
			case workloadtypes.RetryBlockRemove:
				if pos != -1 {
					h.blocks = append(h.blocks[:pos], h.blocks[pos+1:]...)
				}
			}
			return nil
		},
	}
	stubInputCallbacks(&in)
	return in
}

// kubelet decides admission for every pod object it sees for the first
// time: a rejected pod parks in phase Failed with no container started; an
// admitted pod runs, becomes ContainersReady, and PodReady once the
// controller's serving gate is True. Terminal pods are never touched again.
func (h *admissionHarness) kubelet() {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("kubelet list: %v", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			continue
		}
		if pod.Status.Phase == "" {
			if pod.UID == "" {
				pod.UID = uuid.NewUUID()
			}
			pod.CreationTimestamp = metav1.NewTime(h.clk.Now())
			if err := h.c.Update(h.ctx, pod); err != nil {
				h.t.Fatalf("kubelet stamp creation %s: %v", pod.Name, err)
			}
			h.seen[pod.Name]++
			rejected := h.reject != nil && h.reject(pod.Name, h.seen[pod.Name])
			var op *workloadtypes.InstanceOperation
			if s := h.status(); s != nil {
				op = s.Operation
			}
			h.admissions = append(h.admissions, admission{
				name:        pod.Name,
				incarnation: pod.Labels[query.LabelInstanceIncarnation],
				at:          h.clk.Now(),
				rejected:    rejected,
				op:          op,
			})
			if rejected {
				pod.Status.Phase = corev1.PodFailed
				pod.Status.Reason = admissionRejectReason
				pod.Status.Message = "Pod was rejected: node resources unavailable"
				pod.Status.ContainerStatuses = nil
				setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
				setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
				if err := h.c.Status().Update(h.ctx, pod); err != nil {
					h.t.Fatalf("kubelet reject %s: %v", pod.Name, err)
				}
				continue
			}
		}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  pod.Spec.Containers[0].Name,
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, h.clk.Now())
		ready := corev1.ConditionFalse
		for _, cond := range pod.Status.Conditions {
			if cond.Type == query.ServingConditionType && cond.Status == corev1.ConditionTrue {
				ready = corev1.ConditionTrue
			}
		}
		setPodCondition(pod, corev1.PodReady, ready, h.clk.Now())
		if err := h.c.Status().Update(h.ctx, pod); err != nil {
			h.t.Fatalf("kubelet update %s: %v", pod.Name, err)
		}
	}
}

func (h *admissionHarness) pods() []corev1.Pod {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// step runs one pass: kubelet, fresh expectations (watch caught up),
// Reconcile, bookkeeping, then the clock advances by the pass's requeue
// (at least admissionStep).
func (h *admissionHarness) step() {
	h.t.Helper()
	h.kubelet()
	deps := workloadtypes.Deps{Client: h.c, APIReader: h.c, Expectations: workloadtypes.NewExpectations(), Clock: h.clk}
	in := h.buildInput()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, h.desired, in.ObservedState)
	if err != nil {
		h.t.Fatalf("BuildPlan: %v", err)
	}
	res, err := workload.Reconcile(h.ctx, deps, in, plan, h.target)
	if err != nil {
		h.t.Fatalf("Reconcile: %v", err)
	}
	if status.RolloutComplete(h.irStatuses(), h.target.Name) {
		h.currentRevision = h.target.Name
	}
	h.observe()
	advance := admissionStep
	if res.RequeueAfter > advance {
		advance = res.RequeueAfter
	}
	h.clk.Step(advance)
}

// observe records the phases and operations seen after a pass and checks
// the per-pass invariants: a pod created this pass was issued by an
// attempt that has not passed its deadline, and a recycling operation
// (Create or Restart) never creates a replacement while a terminal pod of
// the same Instance is still standing. A SurgeThenDrain Update is exempt
// from the second check: its replacement legitimately runs at the other
// ordinal next to the pod it replaces.
func (h *admissionHarness) observe() {
	h.t.Helper()
	s := h.status()
	if s != nil {
		h.phases[s.Phase]++
		if s.Operation != nil {
			h.opTypes[s.Operation.Type]++
		}
	}
	fresh, terminal := 0, 0
	pods := h.pods()
	for i := range pods {
		switch {
		case query.IsTerminalPod(&pods[i]):
			terminal++
		case pods[i].Status.Phase == "":
			fresh++
		}
	}
	if fresh > 0 {
		if s == nil || s.Operation == nil {
			h.t.Fatalf("a pod was created with no operation owning the Instance: %+v", s)
		}
		if h.clk.Now().After(s.Operation.Deadline.Time) {
			h.t.Fatalf("a pod was created at %v, after the attempt's deadline %v", h.clk.Now(), s.Operation.Deadline.Time)
		}
	}
	recycling := s != nil && s.Operation != nil &&
		(s.Operation.Type == workloadtypes.InstanceOperationCreate || s.Operation.Type == workloadtypes.InstanceOperationRestart)
	if recycling && fresh > 0 && terminal > 0 {
		h.dump("mixed fresh and terminal pods")
		h.t.Fatalf("%s created a replacement next to %d terminal pod(s) of the same Instance", s.Operation.Type, terminal)
	}
}

func (h *admissionHarness) run(max int, pred func() bool) bool {
	h.t.Helper()
	for i := 0; i < max; i++ {
		if pred() {
			return true
		}
		h.step()
	}
	return pred()
}

// converged reports Phase=Ready on the target with no operation and every
// pod live and ContainersReady.
func (h *admissionHarness) converged() bool {
	s := h.status()
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.RunningRevision != h.target.Name || s.Operation != nil {
		return false
	}
	pods := h.pods()
	if len(pods) == 0 {
		return false
	}
	for i := range pods {
		if query.IsTerminalPod(&pods[i]) || status.CountReadyPods([]*corev1.Pod{&pods[i]}) == 0 {
			return false
		}
	}
	return true
}

func (h *admissionHarness) dump(label string) {
	h.t.Logf("--- %s at %v ---", label, h.clk.Now())
	if s := h.status(); s != nil {
		op := "nil"
		if s.Operation != nil {
			op = fmt.Sprintf("{type=%s step=%s retries=%d deadline=%v}", s.Operation.Type, s.Operation.Step, s.Operation.RetryCount, s.Operation.Deadline.Time)
		}
		h.t.Logf("  instance %d: phase=%s incarnation=%d op=%s", s.Index, s.Phase, s.Incarnation, op)
	}
	for _, p := range h.pods() {
		h.t.Logf("  pod %s phase=%s incarnation=%s", p.Name, p.Status.Phase, p.Labels[query.LabelInstanceIncarnation])
	}
	for _, a := range h.admissions {
		id := "-"
		if a.op != nil {
			id = fmt.Sprintf("%s#%d", a.op.ID, a.op.RetryCount)
		}
		h.t.Logf("  admission %s at %v rejected=%v op=%s", a.name, a.at, a.rejected, id)
	}
}

// (a) A single-pod Instance whose pod dies at admission is repaired within
// the same Create attempt: the dead pod is deleted, the target recreated,
// and the Instance reaches Ready when the replacement does.
func TestTerminalPodRecovery_SinglePod_RecycledWithinAttempt(t *testing.T) {
	h := newAdmissionHarness(t, false, func(_ string, n int) bool { return n == 1 })
	if !h.run(40, h.converged) {
		h.dump("single-pod recycle wedged")
		t.Fatalf("Instance never reached Ready after its pod died at admission")
	}
	if len(h.admissions) != 2 || !h.admissions[0].rejected || h.admissions[1].rejected || h.admissions[0].name != h.admissions[1].name {
		h.dump("admissions")
		t.Fatalf("expected one rejected admission followed by one admitted replacement of the same name, got %d admissions", len(h.admissions))
	}
	first, second := h.admissions[0].op, h.admissions[1].op
	if first == nil || second == nil || first.ID != second.ID || first.Type != workloadtypes.InstanceOperationCreate {
		h.dump("attempts")
		t.Fatalf("the replacement must be issued by the original Create attempt, got %+v then %+v", first, second)
	}
	if second.RetryCount != 1 {
		t.Fatalf("the replacement must follow one recorded recycle, got RetryCount=%d", second.RetryCount)
	}
	if h.phases[workloadtypes.InstancePhaseFailed] > 0 {
		t.Fatalf("the attempt must not escalate to Failed while it is repairing itself")
	}
	if s := h.status(); s.LastFailure == nil || s.LastFailure.Reason != admissionRejectReason {
		t.Fatalf("LastFailure must preserve the admission failure, got %+v", s.LastFailure)
	}
}

// (b) A gang whose every member dies at admission is deleted and recreated
// together, by Create at the same incarnation, and reaches Ready.
func TestTerminalPodRecovery_Gang_AllMembersRecycledTogether(t *testing.T) {
	h := newAdmissionHarness(t, true, func(_ string, n int) bool { return n == 1 })
	if !h.run(40, h.converged) {
		h.dump("gang recycle wedged")
		t.Fatalf("gang never reached Ready after both members died at admission")
	}
	if len(h.admissions) != 4 {
		h.dump("admissions")
		t.Fatalf("expected two rejected admissions and two admitted replacements, got %d", len(h.admissions))
	}
	if !h.admissions[2].at.Equal(h.admissions[3].at) {
		t.Fatalf("replacements must be created together, got %v and %v", h.admissions[2].at, h.admissions[3].at)
	}
	if h.opTypes[workloadtypes.InstanceOperationRestart] > 0 {
		t.Fatalf("total loss is Create's to rebuild; no Restart may run")
	}
	if s := h.status(); s.Incarnation != 1 {
		t.Fatalf("a whole-gang recycle by Create keeps the incarnation, got %d", s.Incarnation)
	}
	for _, p := range h.pods() {
		if p.Labels[query.LabelInstanceIncarnation] != "1" {
			t.Fatalf("pod %s carries incarnation %q, want 1", p.Name, p.Labels[query.LabelInstanceIncarnation])
		}
	}
}

// (d) Repeated rejections space recreates by the retry ladder within one
// attempt, and no recreate outlives the attempt's deadline; the expired
// attempt is escalated and disposed, and only a different operation may
// touch the Instance afterwards.
func TestTerminalPodRecovery_RecreatesFollowLadderWithinDeadline(t *testing.T) {
	h := newAdmissionHarness(t, false, func(string, int) bool { return true })
	h.desired.Lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	for i := 0; i < 60; i++ {
		h.step()
	}

	// Group admissions by attempt, in order of first appearance.
	var attempts [][]admission
	byID := map[string]int{}
	for _, a := range h.admissions {
		if a.op == nil {
			h.dump("admission without an attempt")
			t.Fatalf("admission of %s at %v was not issued by an attempt", a.name, a.at)
		}
		pos, ok := byID[a.op.ID]
		if !ok {
			pos = len(attempts)
			byID[a.op.ID] = pos
			attempts = append(attempts, nil)
		}
		attempts[pos] = append(attempts[pos], a)
	}
	if len(attempts) < 2 {
		h.dump("attempts")
		t.Fatalf("expected the expired attempt to be disposed and a fresh one started, got %d attempt(s)", len(attempts))
	}
	first := attempts[0]
	if len(first) < 4 {
		h.dump("first attempt")
		t.Fatalf("expected several paced recreates within the first attempt, got %d admission(s)", len(first))
	}
	for i := range first {
		if a := first[i]; a.at.After(a.op.Deadline.Time) {
			t.Fatalf("recreate %d at %v outlived the attempt's deadline %v", i, a.at, a.op.Deadline.Time)
		}
		if first[i].op.RetryCount != int32(i) {
			t.Fatalf("recreate %d must follow %d recorded recycle(s), got RetryCount=%d", i, i, first[i].op.RetryCount)
		}
	}
	// The first recycle is immediate; each later one waits the ladder delay
	// measured from the previous recycle.
	if gap := first[1].at.Sub(first[0].at); gap > 2*admissionStep {
		t.Fatalf("first recycle must be immediate, got %v", gap)
	}
	for i := 1; i+1 < len(first); i++ {
		want := h.policy.NextRetryDelay(int32(i))
		gap := first[i+1].at.Sub(first[i].at)
		if gap < want || gap > want+admissionStep {
			h.dump("ladder")
			t.Fatalf("recreate %d -> %d spaced %v, want the ladder delay %v", i, i+1, gap, want)
		}
	}
	if h.phases[workloadtypes.InstancePhaseFailed] == 0 {
		t.Fatalf("the expired attempt must escalate to Failed at its deadline")
	}
	if second := attempts[1]; !second[0].at.After(first[0].op.Deadline.Time) {
		t.Fatalf("the fresh attempt's first recreate at %v must follow the expired attempt's deadline %v", second[0].at, first[0].op.Deadline.Time)
	}
}

// admissionsByIncarnation counts admitted-or-rejected pod objects per
// incarnation label.
func (h *admissionHarness) admissionsByIncarnation() map[string]int {
	out := map[string]int{}
	for _, a := range h.admissions {
		out[a.incarnation]++
	}
	return out
}

// requireNoGapFill fails when a pod was created at an incarnation older
// than one already seen: a gang gap filled next to survivors instead of a
// whole-gang rebuild at a bumped incarnation.
func (h *admissionHarness) requireNoGapFill() {
	h.t.Helper()
	newest := int64(0)
	for _, a := range h.admissions {
		inc, err := strconv.ParseInt(a.incarnation, 10, 64)
		if err != nil {
			h.t.Fatalf("pod %s carries an unreadable incarnation label %q: %v", a.name, a.incarnation, err)
		}
		if inc < newest {
			h.dump("gap fill")
			h.t.Fatalf("pod %s was created at incarnation %d after incarnation %d existed: a gap fill next to survivors", a.name, inc, newest)
		}
		newest = inc
	}
}

// (c) A gang with one dead member and one live member is rebuilt as a
// whole by Restart: incarnation bump, the survivor drained and deleted,
// both members recreated together — never a single-member gap fill next
// to the survivor.
func TestTerminalPodRecovery_Gang_SurvivorRebuiltAsWhole(t *testing.T) {
	leader := query.PodName(recoveryOwner, workloadtypes.ComponentEngine, 0, "leader", 0)
	worker := query.PodName(recoveryOwner, workloadtypes.ComponentEngine, 0, "worker", 0)
	h := newAdmissionHarness(t, true, func(name string, n int) bool { return name == leader && n == 1 })
	if !h.run(40, h.converged) {
		h.dump("gang with survivor wedged")
		t.Fatalf("gang never reached Ready after one member died at admission")
	}
	if h.opTypes[workloadtypes.InstanceOperationRestart] == 0 {
		t.Fatalf("a gang with a survivor must be rebuilt by Restart, not gap-filled by Create")
	}
	if s := h.status(); s.Incarnation != 2 {
		t.Fatalf("the rebuild must bump the incarnation, got %d", s.Incarnation)
	}
	h.requireNoGapFill()
	if byInc := h.admissionsByIncarnation(); byInc["1"] != 2 || byInc["2"] != 2 || len(h.admissions) != 4 {
		h.dump("admissions")
		t.Fatalf("expected the initial pair at incarnation 1 and one whole-gang recreate at incarnation 2, got %v", byInc)
	}
	seenWorker := 0
	for _, a := range h.admissions {
		if a.name == worker {
			seenWorker++
		}
	}
	if seenWorker != 2 {
		t.Fatalf("the surviving worker must be drained and recreated with the gang, got %d worker admissions", seenWorker)
	}
	for _, p := range h.pods() {
		if p.Labels[query.LabelInstanceIncarnation] != "2" {
			t.Fatalf("pod %s still runs at incarnation %q after the rebuild", p.Name, p.Labels[query.LabelInstanceIncarnation])
		}
	}
}

// (c, spent attempt) When the dead member keeps dying, the Restart attempt
// expires to Failed with its operation preserved; that spent attempt must
// re-arm into a new whole-gang Restart (another incarnation bump, survivor
// drained again) instead of wedging or letting Create gap-fill.
func TestTerminalPodRecovery_Gang_SpentRestartReArms(t *testing.T) {
	leader := query.PodName(recoveryOwner, workloadtypes.ComponentEngine, 0, "leader", 0)
	worker := query.PodName(recoveryOwner, workloadtypes.ComponentEngine, 0, "worker", 0)
	h := newAdmissionHarness(t, true, func(name string, n int) bool { return name == leader && n <= 5 })
	h.desired.Lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 2 * time.Minute}
	if !h.run(80, h.converged) {
		h.dump("spent restart wedged")
		t.Fatalf("gang never reached Ready after its Restart attempt expired")
	}
	if h.phases[workloadtypes.InstancePhaseFailed] == 0 {
		t.Fatalf("the first Restart attempt must expire to Failed before re-arming")
	}
	s := h.status()
	if s.Incarnation < 3 {
		t.Fatalf("the re-armed Restart must bump the incarnation again, got %d", s.Incarnation)
	}
	h.requireNoGapFill()
	seenWorker := 0
	for _, a := range h.admissions {
		if a.name == worker {
			seenWorker++
		}
	}
	if seenWorker != int(s.Incarnation) {
		h.dump("worker admissions")
		t.Fatalf("every rebuild must drain and recreate the survivor: %d worker admissions across %d incarnations", seenWorker, s.Incarnation)
	}
}

// Dispatcher-level contracts for the migration expiry pass: it runs
// BEFORE the drive pass (an expired record is consumed, never driven),
// it runs regardless of MigrationMode (a mode flip to Never cannot
// strand a non-terminal record), and the post-expiry unpinned surge is
// an ordinary scale-down extra. The full expiry transition (pair
// unpinning, source restore from observation, surge teardown, retry
// acceptance) is covered by the workload/ops expiry tests.

// expiryDispatchFixture wires a Reconcile input holding one Manual
// record and observation stubs that record what the dispatcher did. The
// one Instance serves from a pod in the store, so no pass has anything to
// build and the record alone decides what the pass does.
func expiryDispatchFixture(t *testing.T, rec workloadtypes.MigrationRecord) (workloadtypes.ReconcileInput, workloadtypes.Deps, *[]workloadtypes.MigrationRecord, *bool) {
	t.Helper()
	in := minimalInput(t)
	isvc := in.OwnerObject.(*v1beta1.InferenceService)
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithObjects(testfixture.PodForInstance(isvc, 0, true, true)).Build()
	clk := clocktesting.NewFakeClock(time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC))

	records := []workloadtypes.MigrationRecord{rec}
	migrateStamped := false

	in.Clock = clk
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady, RunningRevision: "rev-1"},
	}
	in.ObservedState.Migrations = append([]workloadtypes.MigrationRecord(nil), records...)
	in.MutateMigration = func(_ context.Context, uuid string, mutate func(*workloadtypes.MigrationRecord) bool) error {
		for i := range records {
			if records[i].RequestUUID == uuid {
				r := records[i]
				if mutate(&r) {
					records[i] = r
				}
				return nil
			}
		}
		return nil
	}
	in.MutateInstance = func(_ context.Context, _ int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		s := workloadtypes.InstanceStatus{Index: 0, Phase: workloadtypes.InstancePhaseReady}
		if mutate(&s) && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationMigrate {
			migrateStamped = true
		}
		return nil
	}
	// The fixture owns its expectations cache, so a create another test
	// recorded in the process-wide cache cannot hide a rebuild here.
	deps := workloadtypes.Deps{Client: c, Clock: clk, Expectations: workloadtypes.NewExpectations()}
	return in, deps, &records, &migrateStamped
}

// pastDeadlineRecord builds a non-terminal Manual record whose Deadline
// already elapsed relative to the fixture clock.
func pastDeadlineRecord(uuid string) workloadtypes.MigrationRecord {
	base := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	return workloadtypes.MigrationRecord{
		RequestUUID:    uuid,
		Trigger:        workloadtypes.MigrationTriggerManual,
		Phase:          workloadtypes.MigrationPhaseAccepted,
		SourceInstance: 0,
		FromNode:       "node-a",
		StartedAt:      metav1.NewTime(base.Add(-time.Hour)),
		Deadline:       metav1.NewTime(base.Add(-30 * time.Minute)),
	}
}

// TestReconcile_ExpiryBeforeDrive pins the precedence rule: a record
// past its Deadline is consumed by the expiry pass BEFORE the drive
// pass can pick it — the record closes Failed, no Migrate op is ever
// stamped, and the dispatcher requeues immediately so the next pass
// rebuilds plan + ObservedState from the post-expiry status.
func TestReconcile_ExpiryBeforeDrive(t *testing.T) {
	in, deps, records, migrateStamped := expiryDispatchFixture(t, pastDeadlineRecord("u-expired"))
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{{TargetRevision: "superseded"}}
	prunes := 0
	in.MutateRetryBlock = func(context.Context, string, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		prunes++
		return nil
	}
	plan := minimalPlan()
	plan.MigrationMode = workloadtypes.MigrationModeAuto

	res, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.Requeue {
		t.Errorf("dispatcher must requeue immediately after an expiry; got %+v", res)
	}
	got := (*records)[0]
	if got.Phase != workloadtypes.MigrationPhaseFailed || got.CompletedAt == nil {
		t.Fatalf("expired record must close Failed; got %+v", got)
	}
	if *migrateStamped {
		t.Errorf("the drive pass must never stamp a Migrate op for an expired record")
	}
	if prunes != 1 {
		t.Errorf("non-scale-down immediate requeue pruned %d RetryBlocks, want 1", prunes)
	}
}

// TestReconcile_ExpiryRunsUnderModeNever pins that the expiry pass is
// NOT gated on MigrationMode: a mode flip to Never after a record was
// accepted must not strand the non-terminal record forever.
func TestReconcile_ExpiryRunsUnderModeNever(t *testing.T) {
	in, deps, records, migrateStamped := expiryDispatchFixture(t, pastDeadlineRecord("u-never-mode"))
	plan := minimalPlan()
	plan.MigrationMode = workloadtypes.MigrationModeNever

	res, err := workload.Reconcile(context.Background(), deps, in, plan, nil)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.Requeue {
		t.Errorf("dispatcher must requeue after the expiry; got %+v", res)
	}
	if got := (*records)[0]; got.Phase != workloadtypes.MigrationPhaseFailed {
		t.Fatalf("record must expire under MigrationMode=Never too; got %+v", got)
	}
	if *migrateStamped {
		t.Errorf("no Migrate op may be stamped under MigrationMode=Never")
	}
}

// TestReconcile_NotYetExpiredRecordNotConsumed is the negative
// dispatcher control: a non-terminal record whose Deadline is still in
// the future is left alone by the expiry pass. MigrationMode=Never
// isolates the expiry pass: the drive pass, which owns a live record,
// is skipped, so the record is read by the expiry pass alone.
func TestReconcile_NotYetExpiredRecordNotConsumed(t *testing.T) {
	rec := pastDeadlineRecord("u-live")
	rec.Deadline = metav1.NewTime(time.Date(2026, 7, 24, 13, 0, 0, 0, time.UTC)) // 1h ahead of the fixture clock
	in, deps, records, _ := expiryDispatchFixture(t, rec)
	plan := minimalPlan()
	plan.MigrationMode = workloadtypes.MigrationModeNever

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, nil); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := (*records)[0]; got.Phase.Terminal() {
		t.Fatalf("record before its Deadline must not be expired; got %+v", got)
	}
}

// TestScaleDownExtras_UnpinnedSurgeIsExtra pins the teardown
// hand-off: once expiry clears the surge's Migrate op, the surviving
// Creating-phase status is an ordinary scale-down extra (contrast
// TestReconcile_MigrationOperationOwned_NotScaleDown, where the pinned
// op excludes it) — the standard Delete pipeline owns the teardown. The
// restored source stays covered by the plan and can never become an
// extra.
func TestScaleDownExtras_UnpinnedSurgeIsExtra(t *testing.T) {
	observed := []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady},    // restored source, in plan
		{Index: 1, Phase: workloadtypes.InstancePhaseCreating}, // unpinned surge, op cleared
	}
	plan := minimalPlan() // covers only index 0

	extras := workload.ScaleDownExtras(observed, plan)
	if len(extras) != 1 || extras[0] != 1 {
		t.Fatalf("unpinned surge must be the sole scale-down extra; got %v", extras)
	}
}

// The end-of-pass block (escalation, then the RetryBlock supersede-prune)
// is per-Instance and re-derives its own evidence, so it must survive an
// op pass that errored for one Instance. These tests drive
// workload.Execute with an op pass that fails and assert what the pass
// still does — and, just as importantly, what it must leave alone.

// rejectedStatusWrite is the 422 an apiserver returns for a status write
// it will never accept, whatever the pass retries.
func rejectedStatusWrite() error {
	return apierrors.NewInvalid(
		schema.GroupKind{Group: "ome.io", Kind: "InferenceReplica"},
		"llama-70b-engine",
		field.ErrorList{field.Invalid(field.NewPath("status", "instances"), "", "rejected")},
	)
}

// restartOnlyDecision selects exactly one Instance for the restart pass
// and leaves the end-of-pass block enabled.
func restartOnlyDecision(inst workloadtypes.InstancePlan) workload.Decision {
	return workload.Decision{
		Actions: []workload.PlannedAction{{
			Kind:     workload.ActionRestart,
			Restarts: []workload.RestartSelection{{Instance: inst, Reason: "pod count 0 below desired 1"}},
		}},
		Escalate: true,
	}
}

// threeInstancePlan covers indices 0..2 with one pod each.
func threeInstancePlan() workloadtypes.ComponentPlan {
	plan := workloadtypes.ComponentPlan{Component: workloadtypes.ComponentEngine, Replicas: 3}
	for idx := int32(0); idx < 3; idx++ {
		plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
			Index: idx, Incarnation: 1,
			Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		})
	}
	return plan
}

// TestExecuteErroredOpPassStillEscalatesExpiredDeadline: the restart pass
// fails on instance 1 (its status write is rejected 422 and the
// classifier has no attempt to dispose, so the error propagates), and the
// pass still escalates instance 0's elapsed operation deadline and prunes
// the superseded RetryBlock. Instance 2 is parked on a quota wait: the
// pass must leave its Waiting token and its zeroed deadline exactly as
// they were, because escalation only reads holds and re-derives them from
// live evidence.
//
// Cells: instance/Ready/api.invalid/before, instance/Update/Surge/timer.operationDeadline/before
func TestExecuteErroredOpPassStillEscalatesExpiredDeadline(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	surgeIdx := int32(10)
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{
			Index: 0, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseUpdating,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "update-0",
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurge,
				SurgeIndex:     &surgeIdx,
				StartedAt:      metav1.NewTime(now.Add(-2 * time.Minute)),
				LastProgressAt: metav1.NewTime(now.Add(-2 * time.Minute)),
				Deadline:       metav1.NewTime(now.Add(-time.Minute)),
			},
		},
		{Index: 1, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseReady},
		{
			Index: 2, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				ID:                "create-2",
				Type:              workloadtypes.InstanceOperationCreate,
				Step:              "CreatePods",
				StartedAt:         metav1.NewTime(now.Add(-2 * time.Minute)),
				LastProgressAt:    metav1.NewTime(now.Add(-2 * time.Minute)),
				Waiting:           workloadtypes.RejectionReasonQuotaExceeded,
				CapacityRefusedAt: ptrTime(now.Add(-2 * time.Minute)),
			},
		},
	}
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{{TargetRevision: "superseded"}}
	store := installTestAtomicMutationStore(&in)
	in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, mutations, "", nil)
	}
	rejected := rejectedStatusWrite()
	in.MutateInstance = func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		if idx == 1 {
			return rejected
		}
		return store.apply(ctx, []workloadtypes.InstanceMutation{{Index: idx, Mutate: mutate}}, "", nil)
	}
	warnings := 0
	in.WarnInstanceFailed = func(int32, string, string) { warnings++ }
	prunes := 0
	in.MutateRetryBlock = func(context.Context, string, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		prunes++
		return nil
	}
	plan := threeInstancePlan()
	plan.RestartPolicy = workloadtypes.RestartPolicyRecreateInstance
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}
	snapshot := workload.SnapshotWithPodsForTest(in, nil)

	result, err := workload.Execute(ctx, deps, in, plan, nil, snapshot, restartOnlyDecision(plan.Instances[1]))

	if err == nil {
		t.Fatal("the pass must still report the restart failure")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("returned error must carry the apiserver rejection; got %v", err)
	}
	if !strings.Contains(err.Error(), "restart instance 1") {
		t.Fatalf("returned error must name the failed Instance; got %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("result = %+v, want the errored pass's empty result", result)
	}
	if got := store.status(0); got == nil || got.Phase != workloadtypes.InstancePhaseFailed ||
		got.LastFailure == nil || got.LastFailure.Reason != escalation.DeadlineExceededReason || got.Operation == nil {
		t.Fatalf("expired Instance was not escalated: %+v", got)
	}
	if got := store.status(1); got == nil || got.Phase != workloadtypes.InstancePhaseReady || got.Operation != nil {
		t.Fatalf("instance 1 must be untouched while its writes are rejected: %+v", got)
	}
	held := store.status(2)
	if held == nil || held.Phase != workloadtypes.InstancePhaseCreating || held.Operation == nil {
		t.Fatalf("held Instance changed phase: %+v", held)
	}
	if held.Operation.Waiting != workloadtypes.RejectionReasonQuotaExceeded {
		t.Fatalf("held Instance lost its Waiting token: %q", held.Operation.Waiting)
	}
	if !held.Operation.Deadline.IsZero() {
		t.Fatalf("held Instance's parked deadline was re-armed: %v", held.Operation.Deadline)
	}
	if warnings != 1 || prunes != 1 {
		t.Fatalf("end-of-pass effects: warnings=%d prunes=%d, want 1/1", warnings, prunes)
	}
}

// TestExecuteErroredPodReadDoesNotFabricateStuckEvidence: a preplanned
// restart consumes its decision snapshot without another Pod List. The
// end-of-pass hold and escalation reads still fail before deriving any
// evidence, so a read failure never invents a stuck pod or stamps Failed.
//
// Cells: instance/Ready/api.throttled[ServiceUnavailable]/before, instance/Update/Surge/timer.operationDeadline/before
func TestExecuteErroredPodReadDoesNotFabricateStuckEvidence(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	surgeIdx := int32(10)
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.StuckPodGrace = time.Minute
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{
			Index: 0, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseUpdating,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "update-0",
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurge,
				SurgeIndex:     &surgeIdx,
				StartedAt:      metav1.NewTime(now.Add(-2 * time.Minute)),
				LastProgressAt: metav1.NewTime(now.Add(-2 * time.Minute)),
				Deadline:       metav1.NewTime(now.Add(-time.Minute)),
			},
		},
		{Index: 1, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	store := installTestAtomicMutationStore(&in)
	in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, mutations, "", nil)
	}
	in.MutateInstance = func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		return store.apply(ctx, []workloadtypes.InstanceMutation{{Index: idx, Mutate: mutate}}, "", nil)
	}
	warnings := 0
	in.WarnInstanceFailed = func(int32, string, string) { warnings++ }

	shed := apierrors.NewServiceUnavailable("the apiserver shed the list")
	base := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	target := desiredRevisionForTest(t, base, in)
	c := interceptor.NewClient(base, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return shed
		},
	})
	deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}
	snapshot := workload.NewObservedSnapshot(deps, in, workloadtypes.ComponentEngine, in.ObservedState.InstanceStatuses)

	plan := minimalPlan()
	plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
		Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
	})
	_, err := workload.Execute(ctx, deps, in, plan, target, snapshot, restartOnlyDecision(plan.Instances[1]))

	if err == nil {
		t.Fatal("the pass must report the hold and escalation read failures")
	}
	if strings.Contains(err.Error(), "restart instance 1") {
		t.Fatalf("execution must not issue another restart Pod read; got %v", err)
	}
	for _, want := range []string{"read NodeUnknown hold", "list pods for escalation pass"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("joined error must contain %q; got %v", want, err)
		}
	}
	if got := store.status(0); got != nil && got.Phase == workloadtypes.InstancePhaseFailed {
		t.Fatalf("a failed pod read must not stamp Failed: %+v", got)
	}
	if warnings != 0 {
		t.Fatalf("WarnInstanceFailed fired %d times on a failed read", warnings)
	}
}

// TestExecuteErroredSiblingKeepsRelocationFirstTry: which
// DecideExpiredAttempt branch runs is decided by the blamed pod set, not
// by whether a sibling's operation errored this pass. A single-pod Create
// parked Running-but-unready on one node, under Auto migration policy
// with budget, still takes the relocation branch on its first expiry
// while the restart pass fails for another Instance — a terminal
// AutoRecover directive naming the suspect node, no RetryBlock, and the
// born-terminal status mirror.
//
// Cells: instance/Ready/api.invalid/before, instance/Create/CreatePods/timer.operationDeadline/before
func TestExecuteErroredSiblingKeepsRelocationFirstTry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	const suspectNode = "node-a"
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.UpdateRevision = "llama-70b-engine-abcde"
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{
			Index: 0, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "create-0",
				Type:           workloadtypes.InstanceOperationCreate,
				Step:           "CreatePods",
				TargetRevision: "llama-70b-engine-abcde",
				StartedAt:      metav1.NewTime(now.Add(-2 * time.Minute)),
				LastProgressAt: metav1.NewTime(now.Add(-2 * time.Minute)),
				Deadline:       metav1.NewTime(now.Add(-time.Minute)),
			},
		},
		{Index: 1, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: "llama-70b-engine-abcde"},
	}
	in.Disposition = workloadtypes.DispositionDeps{AutoMigrateMaxAttempts: 3}
	store := installTestAtomicMutationStore(&in)
	in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, mutations, "", nil)
	}
	rejected := rejectedStatusWrite()
	in.MutateInstance = func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		if idx == 1 {
			return rejected
		}
		return store.apply(ctx, []workloadtypes.InstanceMutation{{Index: idx, Mutate: mutate}}, "", nil)
	}
	blocks := 0
	in.MutateRetryBlock = func(context.Context, string, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		blocks++
		return nil
	}
	var mirrored []workloadtypes.MigrationRecord
	in.AppendMigration = func(_ context.Context, rec workloadtypes.MigrationRecord) error {
		mirrored = append(mirrored, rec)
		return nil
	}
	plan := minimalPlan()
	plan.MigrationMode = workloadtypes.MigrationModeAuto
	plan.RestartPolicy = workloadtypes.RestartPolicyRecreateInstance
	plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
		Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
	})
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}
	limbo := nodeScopedLimboPod("llama-70b-engine-0-default-0", in.Key.Namespace, suspectNode, "abcde", now.Add(-2*time.Minute))
	snapshot := workload.SnapshotWithPodsForTest(in, map[int32][]*corev1.Pod{0: {limbo}})

	_, err := workload.Execute(ctx, deps, in, plan, nil, snapshot, restartOnlyDecision(plan.Instances[1]))
	if err == nil || !strings.Contains(err.Error(), "restart instance 1") {
		t.Fatalf("the sibling restart must still fail the pass; got %v", err)
	}

	ledger, lerr := audit.LoadLedgerForOwner(ctx, c, in.OwnerObject)
	if lerr != nil {
		t.Fatalf("load ledger: %v", lerr)
	}
	if len(ledger.Entries) != 1 {
		t.Fatalf("ledger entries: got %d want the first relocation directive", len(ledger.Entries))
	}
	e := ledger.Entries[0]
	if e.Phase != audit.PhaseCompleted || e.Reason != audit.ReasonAutoRecover || e.Outcome != audit.OutcomeRelocateRecreate {
		t.Errorf("entry: got phase=%q reason=%q outcome=%q want a terminal AutoRecover relocate-recreate directive",
			e.Phase, e.Reason, e.Outcome)
	}
	if e.FromNode != suspectNode || e.SourceInstance != 0 || e.SurgeInstance != 0 {
		t.Errorf("entry identity: got fromNode=%q source=%d surge=%d want %s/0/0 (a directive allocates no surge)",
			e.FromNode, e.SourceInstance, e.SurgeInstance, suspectNode)
	}
	if len(mirrored) != 1 || mirrored[0].Trigger != workloadtypes.MigrationTriggerAuto ||
		mirrored[0].Phase != workloadtypes.MigrationPhaseRelocated || mirrored[0].Attempt != 1 {
		t.Errorf("status mirror: got %+v want one born-terminal Auto record on attempt 1", mirrored)
	}
	if blocks != 0 {
		t.Errorf("MutateRetryBlock calls: got %d want none (relocation never holds a revision)", blocks)
	}
	if got := store.status(0); got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Operation != nil {
		t.Fatalf("relocated Instance: got %+v want Failed with the operation cleared", got)
	}
}

// nodeScopedLimboPod is the readiness-limbo shape pinned to one node and
// one revision — the node-scoped fault the relocation branch is for.
func nodeScopedLimboPod(name, namespace, node, revisionHash string, since time.Time) *corev1.Pod {
	pod := runningNotReadyPod(name, since)
	pod.Namespace = namespace
	pod.Spec.NodeName = node
	pod.Labels = map[string]string{query.LabelRevisionHash: revisionHash}
	return pod
}

// ptrTime is the recorded-refusal stamp a quota-held fixture carries.
func ptrTime(t time.Time) *metav1.Time {
	at := metav1.NewTime(t)
	return &at
}
func TestReconcileDeleteOwnedReboundFinishesBeforeRecreate(t *testing.T) {
	ctx := context.Background()
	scheme := makeScheme(t)
	in := minimalInput(t)
	plan := minimalPlan()
	plan.InstanceReadyTimeout = time.Minute
	started := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	in.Clock = clocktesting.NewFakeClock(started.Add(2 * time.Minute))
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{{
		Index:       0,
		Incarnation: 1,
		Phase:       workloadtypes.InstancePhaseDeleting,
		Operation: &workloadtypes.InstanceOperation{
			ID:             "delete-0-rebound",
			Type:           workloadtypes.InstanceOperationDelete,
			Step:           "Drain",
			StartedAt:      started,
			LastProgressAt: started,
			Deadline:       metav1.NewTime(started.Add(time.Minute)),
		},
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: in.Key.Namespace,
		Name:      query.PodName(in.Key.OwnerName, workloadtypes.ComponentEngine, 0, "default", 0),
		UID:       "rebound-pod-uid",
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: in.Key.OwnerName,
			constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelInstanceIdx:                "0",
		},
	}}
	base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	target := desiredRevisionForTest(t, base, in)
	expectations := workloadtypes.NewExpectations()
	deps := workloadtypes.Deps{Client: base, APIReader: base, Expectations: expectations}
	store := installTestAtomicMutationStore(&in)
	warnings := 0
	in.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workloadtypes.InstanceMutation, rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		block := workloadtypes.RetryBlock{TargetRevision: rev}
		if mutate != nil && mutate(&block) != workloadtypes.RetryBlockUnchanged {
			return fmt.Errorf("delete fixture cannot persist a RetryBlock")
		}
		return store.apply(ctx, mutations, rev, nil)
	}
	in.WarnInstanceFailed = func(int32, string, string) { warnings++ }
	finalized := 0
	in.FinalizeInstanceResources = func(context.Context, int32) (bool, error) {
		finalized++
		return true, nil
	}
	in.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{
		Pods:       []*corev1.Pod{pod},
		ByInstance: map[int32][]*corev1.Pod{0: {pod}},
	}

	result, err := workload.Reconcile(ctx, deps, in, plan, target)
	if err != nil {
		t.Fatalf("delete pass: %v", err)
	}
	if result.Requeue || result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("delete pass result = %+v", result)
	}
	status := store.status(0)
	if status == nil || status.Phase != workloadtypes.InstancePhaseDeleting ||
		status.Operation == nil || status.Operation.Type != workloadtypes.InstanceOperationDelete {
		t.Fatalf("delete pass altered durable status: writes=%d status=%+v", store.writes, store.status(0))
	}
	// The row's drain is past its deadline, which is announced on the
	// record and nowhere else: no failure, no phase move, no attempt
	// spent. Everything the rest of this test drives still runs.
	if status.LastFailure == nil || status.LastFailure.Reason != workloadtypes.DrainOverdueReason {
		t.Fatalf("overdue drain not announced on the record: %+v", status.LastFailure)
	}
	if warnings != 0 {
		t.Fatalf("delete pass emitted %d generic failure warnings", warnings)
	}
	if err := base.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("delete pass did not remove old Pod: %v", err)
	}
	if finalized != 0 {
		t.Fatalf("resources finalized before Pods disappeared: %d", finalized)
	}

	// One write per overdue episode. Writes are counted cumulatively,
	// so the later passes assert their own against this baseline.
	drained := store.writes
	if drained != 1 {
		t.Fatalf("delete pass writes = %d, want exactly 1 (the announcement)", drained)
	}
	expectations.ObservedDelete(in.Key.Namespace, in.Key.OwnerName, in.Key.Component, 0)
	store.sync(&in)
	in.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{ByInstance: map[int32][]*corev1.Pod{}}
	result, err = workload.Reconcile(ctx, deps, in, plan, target)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("completion pass must force a fresh plan, got %+v", result)
	}
	if finalized != 1 || store.writes != drained+1 || store.status(0) != nil {
		t.Fatalf("completion state = finalized:%d writes:%d status:%+v", finalized, store.writes, store.status(0))
	}
	pods := &corev1.PodList{}
	if err := base.List(ctx, pods, client.InNamespace(in.Key.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("completion pass recreated %d Pods from its stale plan", len(pods.Items))
	}

	store.sync(&in)
	result, err = workload.Reconcile(ctx, deps, in, plan, target)
	if err != nil {
		t.Fatalf("recreate pass: %v", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Fatalf("recreate pass result = %+v", result)
	}
	status = store.status(0)
	if status == nil || status.Phase != workloadtypes.InstancePhaseCreating || store.writes != drained+2 {
		t.Fatalf("recreated status/writes = %+v/%d", status, store.writes)
	}
	pods = &corev1.PodList{}
	if err := base.List(ctx, pods, client.InNamespace(in.Key.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("recreate pass Pods = %d, want 1", len(pods.Items))
	}
}

func TestReconcileFreshScaleDownAdmissionEndsThePass(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	expired := metav1.NewTime(now.Add(-time.Minute))
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{
			Index:       1,
			Incarnation: 1,
			PodCount:    1,
			Phase:       workloadtypes.InstancePhaseRestarting,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "restart-1",
				Type:           workloadtypes.InstanceOperationRestart,
				Step:           "WaitReady",
				StartedAt:      metav1.NewTime(now.Add(-2 * time.Minute)),
				LastProgressAt: metav1.NewTime(now.Add(-2 * time.Minute)),
				Deadline:       expired,
			},
		},
	}
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{{TargetRevision: "superseded"}}
	in.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{ByInstance: map[int32][]*corev1.Pod{}}
	store := installTestAtomicMutationStore(&in)
	in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, mutations, "", nil)
	}
	warnings := 0
	in.WarnInstanceFailed = func(int32, string, string) { warnings++ }
	prunes := 0
	in.MutateRetryBlock = func(context.Context, string, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		prunes++
		return nil
	}
	plan := minimalPlan()
	plan.InstanceReadyTimeout = time.Minute
	client := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()

	result, err := workload.Reconcile(ctx, workloadtypes.Deps{Client: client, APIReader: client}, in, plan, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("result = %+v, want immediate requeue", result)
	}
	status := store.status(1)
	if status == nil || status.Phase != workloadtypes.InstancePhaseDeleting || status.Operation == nil ||
		status.Operation.Type != workloadtypes.InstanceOperationDelete || status.LastFailure != nil {
		t.Fatalf("admitted status = %+v, want durable Delete ownership", status)
	}
	if store.writes != 1 {
		t.Fatalf("status writes = %d, want only the Delete admission", store.writes)
	}
	if warnings != 0 || prunes != 0 {
		t.Fatalf("post-boundary effects: warnings=%d RetryBlock prunes=%d, want 0/0", warnings, prunes)
	}
}

func TestExecuteActiveScaleDownExcludesDeferredExtrasFromEscalation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	expiredOperation := func(id string) *workloadtypes.InstanceOperation {
		return &workloadtypes.InstanceOperation{
			ID:             id,
			Type:           workloadtypes.InstanceOperationRestart,
			Step:           "WaitReady",
			StartedAt:      metav1.NewTime(now.Add(-2 * time.Minute)),
			LastProgressAt: metav1.NewTime(now.Add(-2 * time.Minute)),
			Deadline:       metav1.NewTime(now.Add(-time.Minute)),
		}
	}
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseRestarting, Operation: expiredOperation("retained")},
		{Index: 1, Incarnation: 1, PodCount: 1, Phase: workloadtypes.InstancePhaseRestarting, Operation: expiredOperation("deferred-extra")},
		{
			Index:       2,
			Incarnation: 1,
			PodCount:    1,
			Phase:       workloadtypes.InstancePhaseDeleting,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "active-delete",
				Type:           workloadtypes.InstanceOperationDelete,
				Step:           "Drain",
				StartedAt:      metav1.NewTime(now.Add(-time.Minute)),
				LastProgressAt: metav1.NewTime(now.Add(-time.Minute)),
			},
		},
	}
	in.ObservedState.RetryBlocks = []workloadtypes.RetryBlock{{TargetRevision: "superseded"}}
	store := installTestAtomicMutationStore(&in)
	in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, mutations, "", nil)
	}
	warnings := 0
	in.WarnInstanceFailed = func(int32, string, string) { warnings++ }
	prunes := 0
	in.MutateRetryBlock = func(context.Context, string, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		prunes++
		return nil
	}
	// The retained repair keeps a live pod: an elapsed deadline parks a set,
	// and a repair with none behind it waits instead.
	retained := enginePod(in.Key.OwnerName, in.Key.Namespace, 0)
	pod := enginePod(in.Key.OwnerName, in.Key.Namespace, 2)
	client := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(retained, pod).Build()
	deps := workloadtypes.Deps{Client: client, APIReader: client, Expectations: workloadtypes.NewExpectations()}
	snapshot := workload.SnapshotWithPodsForTest(in, map[int32][]*corev1.Pod{0: {retained}, 2: {pod}})
	decision := workload.Decision{
		Actions:  []workload.PlannedAction{{Kind: workload.ActionScaleDown, Extras: []int32{1, 2}}},
		Escalate: true,
	}

	result, err := workload.Execute(ctx, deps, in, minimalPlan(), nil, snapshot, decision)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if result.Requeue || result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("result = %+v, want configured scale-down poll", result)
	}
	if got := store.status(0); got == nil || got.Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("retained expired Instance was not escalated: %+v", got)
	}
	if got := store.status(1); got == nil || got.Phase != workloadtypes.InstancePhaseRestarting || got.LastFailure != nil {
		t.Fatalf("deferred scale-down extra was mutated: %+v", got)
	}
	if got := store.status(2); got == nil || got.Phase != workloadtypes.InstancePhaseDeleting {
		t.Fatalf("active Delete ownership changed: %+v", got)
	}
	if store.writes != 1 || warnings != 1 || prunes != 1 {
		t.Fatalf("end-of-pass effects: writes=%d warnings=%d prunes=%d, want 1/1/1", store.writes, warnings, prunes)
	}
}

func TestReconcileActiveScaleDownWithoutPollSchedulesForceDeleteBoundary(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	in := minimalInput(t)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ScaleDownRequeueInterval = 0
	in.ForceDelete = &workloadtypes.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{
			Index:       1,
			Incarnation: 1,
			Phase:       workloadtypes.InstancePhaseDeleting,
			Operation: &workloadtypes.InstanceOperation{
				ID:        "active-delete",
				Type:      workloadtypes.InstanceOperationDelete,
				Step:      "Drain",
				StartedAt: metav1.NewTime(now.Add(-time.Minute)),
			},
		},
	}
	deletionTimestamp := metav1.NewTime(now.Add(-time.Minute))
	pod := enginePod(in.Key.OwnerName, in.Key.Namespace, 1)
	pod.DeletionTimestamp = &deletionTimestamp
	in.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{
		Pods:       []*corev1.Pod{pod},
		ByInstance: map[int32][]*corev1.Pod{1: {pod}},
	}
	store := installTestAtomicMutationStore(&in)
	client := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()

	result, err := workload.Reconcile(ctx, workloadtypes.Deps{
		Client: client, APIReader: client, Expectations: workloadtypes.NewExpectations(),
	}, in, minimalPlan(), nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != time.Minute+time.Nanosecond {
		t.Fatalf("result = %+v, want force-delete boundary in 1m+1ns", result)
	}
	if got := store.status(1); got == nil || got.Phase != workloadtypes.InstancePhaseDeleting {
		t.Fatalf("active Delete status changed: %+v", got)
	}
}

// The restart pass gives every selected Instance its turn each pass. These
// tests drive two single-pod Instances under RecreateInstance through the
// closed-loop recoveryHarness: both lose their pod so both are selected for
// restart in the same pass, and one Instance's status writes are rejected
// on every pass.

// Op-less rows: an index with no status row (Empty), a paused row that
// lost its pods (Pending) and a converged row (Ready) all carry no
// attempt. Most of what reaches them — a pod condition flipping, a
// PodGroup verdict, an operator edit the revision payload filters out —
// therefore has no reader, and the pass must come out of it having
// written nothing. These tests are the proof of that inertness, one
// event shape at a time.

// opLessRowFixture is a paused Component holding the given rows, so the
// lifecycle passes are parked and whatever the pass does write is the
// event's own doing.
func opLessRowFixture(t *testing.T, rows []workloadtypes.InstanceStatus) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan, *appsv1.ControllerRevision, *testAtomicMutationStore) {
	t.Helper()
	in := minimalInput(t)
	in.DesiredSpec.Paused = true
	in.ObservedState.UpdateRevision = opLessRowRevision
	in.ObservedState.CurrentRevision = opLessRowRevision
	in.ObservedState.InstanceStatuses = rows
	store := installTestAtomicMutationStore(&in)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: opLessRowRevision}}
	plan := minimalPlan()
	plan.Paused = true
	return in, plan, target, store
}

// opLessRowRevision is the revision every op-less fixture row is both
// running and targeting, so nothing about the revision is in question.
const opLessRowRevision = "llama-70b-engine-noop0001"

// TestPendingRow_PodObservationsAreInert: a Pending row is a
// status-only demotion — it holds no operation and claims no pods, and
// it exists only under pause, which is the reconcile shape the truth
// pass that writes it runs on. A pod of that index turning ready,
// entering or leaving the serving rotation, or disappearing altogether
// therefore reaches nothing: the promote is the Create pass re-deriving
// the whole set once the pause clears, not any one of these
// observations.
//
// Cells: instance/Pending/pod.ready[source]/before, instance/Pending/pod.servingOn[source]/before, instance/Pending/pod.servingOff[source]/before, instance/Pending/pod.deleted[source]/before
func TestPendingRow_PodObservationsAreInert(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange puts the index's pod into the observed shape.
		arrange func(*testing.T, *recoveryHarness)
		want    int
	}{
		{name: "pod ready", arrange: func(*testing.T, *recoveryHarness) {}, want: 1},
		{name: "pod serving on", arrange: func(t *testing.T, h *recoveryHarness) {
			h.flipServing(t, 0, corev1.ConditionTrue)
		}, want: 1},
		{name: "pod serving off", arrange: func(t *testing.T, h *recoveryHarness) {
			h.flipServing(t, 0, corev1.ConditionFalse)
		}, want: 1},
		{name: "pod deleted", arrange: func(_ *testing.T, h *recoveryHarness) { h.losePods(0) }, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarness(t, false)
			if !h.run(30, func() bool { return h.allReady(1) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never converged")
			}
			h.desired.Paused = true
			h.forcePhase(t, 0, workloadtypes.InstancePhasePending)
			tc.arrange(t, h)

			h.step()

			got := h.instance(0)
			if got == nil || got.Phase != workloadtypes.InstancePhasePending || got.Operation != nil {
				t.Fatalf("row: got %+v want Pending with no operation", got)
			}
			if n := len(h.podsOf(0)); n != tc.want {
				t.Errorf("pods: got %d want %d (the observation creates and deletes nothing)", n, tc.want)
			}
		})
	}
}

// forcePhase stamps a phase onto an existing row through the harness's
// own status round-trip, standing in for the truth pass that writes it.
func (h *recoveryHarness) forcePhase(t *testing.T, idx int32, phase workloadtypes.InstancePhase) {
	t.Helper()
	if err := h.mutateInstance()(h.ctx, idx, func(s *workloadtypes.InstanceStatus) bool {
		s.Phase = phase
		return true
	}); err != nil {
		t.Fatalf("force phase %q on instance %d: %v", phase, idx, err)
	}
}

// flipServing sets the controller-owned serving gate on the index's
// single pod, the condition the load-balancer rotation is keyed on.
func (h *recoveryHarness) flipServing(t *testing.T, idx int32, status corev1.ConditionStatus) {
	t.Helper()
	pods := h.podsOf(idx)
	if len(pods) != 1 {
		t.Fatalf("pods of instance %d: got %d want 1", idx, len(pods))
	}
	setPodCondition(pods[0], query.ServingConditionType, status, h.clk.Now())
	if err := h.c.Status().Update(h.ctx, pods[0]); err != nil {
		t.Fatalf("flip the serving gate: %v", err)
	}
}

// TestOpLessRows_ExcludedAnnotationEditStartsNoWork: an edit to an
// annotation the revision payload filters out leaves the hash where it
// was, so the target does not move and no pass has anything new to act
// on. The hash check is half the claim — without it a pass that wrote
// nothing would only mean the edit never reached the renderer; the
// paused fixture is the other half, isolating the edit from the
// lifecycle work an unpaused index would do anyway.
//
// Cells: instance/Empty/spec.annotationOnly/before, instance/Pending/spec.annotationOnly/before, instance/Ready/spec.annotationOnly/before
func TestOpLessRows_ExcludedAnnotationEditStartsNoWork(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []workloadtypes.InstanceStatus
		want workloadtypes.InstancePhase
	}{
		{"empty index", nil, ""},
		{"pending row", []workloadtypes.InstanceStatus{{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhasePending}}, workloadtypes.InstancePhasePending},
		{"ready row", []workloadtypes.InstanceStatus{{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, PodCount: 1, RunningRevision: opLessRowRevision}}, workloadtypes.InstancePhaseReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, plan, target, store := opLessRowFixture(t, tc.rows)

			before := &metav1.ObjectMeta{Annotations: map[string]string{"ome.io/base-model-name": "llama-7b"}}
			after := &metav1.ObjectMeta{Annotations: map[string]string{
				"ome.io/base-model-name":                   "llama-7b",
				constants.ReleaseHeldRevisionAnnotationKey: "llama-70b-engine-old00001",
			}}
			hBefore, _, err := revision.Hash(in.DesiredSpec.PodSpec, before, nil, "")
			if err != nil {
				t.Fatalf("hash before the edit: %v", err)
			}
			hAfter, _, err := revision.Hash(in.DesiredSpec.PodSpec, after, nil, "")
			if err != nil {
				t.Fatalf("hash after the edit: %v", err)
			}
			if hBefore != hAfter {
				t.Fatalf("an excluded annotation moved the hash: before=%s after=%s", hBefore, hAfter)
			}
			in.DesiredSpec.PodTemplateObjectMeta = after

			c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
			if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{Client: c, APIReader: c}, in, plan, target); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			if store.writes != 0 {
				t.Errorf("status writes: got %d want 0", store.writes)
			}
			got := store.status(0)
			if tc.want == "" {
				if got != nil {
					t.Errorf("row: got %+v want none (the edit plans nothing for an empty index)", got)
				}
			} else if got == nil || got.Phase != tc.want || got.Operation != nil {
				t.Errorf("row: got %+v want %q with no operation", got, tc.want)
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace(in.Key.Namespace)); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != 0 {
				t.Errorf("pods: got %d want none", len(pods.Items))
			}
		})
	}
}

// TestUnpause_EmptyIndexIsMaterializedLikeAPendingRow: clearing the
// pause lets the Create pass materialize a planned index whose pods are
// missing. An index with no status row at all takes the same path a
// demoted Pending row takes — nothing about the unpause is special to
// having a row.
//
// Cells: instance/Empty/spec.unpause/before
func TestUnpause_EmptyIndexIsMaterializedLikeAPendingRow(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.desired.Paused = true

	h.step()
	if s := h.instance(0); s != nil {
		t.Fatalf("paused pass materialized the index: %+v", s)
	}
	if pods := h.livePods(); len(pods) != 0 {
		t.Fatalf("paused pass created %d pod(s)", len(pods))
	}

	h.desired.Paused = false
	if !h.run(30, func() bool { return h.allReady(1) }) {
		h.dumpState("after unpause")
		t.Fatalf("the index was never materialized after the unpause")
	}
}

// TestReadyRow_ServingGateFlipsStampNoTransition: the serving gate is
// the load-balancer rotation, not the Instance lifecycle. A pod entering
// it is what the Create promote already wrote, and a pod leaving it
// drops the serving count the coordination gate reads — but neither is
// a per-Instance transition, so the converged row keeps its phase and
// stays operation-free through both.
//
// Cells: instance/Ready/pod.servingOn[source]/before, instance/Ready/pod.servingOff[source]/before
func TestReadyRow_ServingGateFlipsStampNoTransition(t *testing.T) {
	for _, serving := range []bool{true, false} {
		name := "serving off"
		if serving {
			name = "serving on"
		}
		t.Run(name, func(t *testing.T) {
			h := newRecoveryHarness(t, false)
			if !h.run(30, func() bool { return h.allReady(1) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never converged")
			}
			before := h.instance(0)

			status := corev1.ConditionFalse
			if serving {
				status = corev1.ConditionTrue
			}
			h.flipServing(t, 0, status)

			h.step()

			got := h.instance(0)
			if got == nil || got.Phase != workloadtypes.InstancePhaseReady || got.Operation != nil {
				t.Fatalf("row: got %+v want Ready with no operation", got)
			}
			if got.Incarnation != before.Incarnation {
				t.Errorf("Incarnation: got %d want %d (no repair is armed)", got.Incarnation, before.Incarnation)
			}
			if got.RunningRevision != before.RunningRevision {
				t.Errorf("RunningRevision: got %q want %q", got.RunningRevision, before.RunningRevision)
			}
		})
	}
}

// TestPauseFreeze_RecreatePolicyTotalLossDemotesThenRepairs: the only pod
// of a converged Instance under RecreateInstanceOnPodRestart is deleted
// while the Component is frozen. Freeze suspends the repair, never the
// truth: the row is demoted to Pending with its running revision kept, and
// stays so with nothing recreated for the length of the freeze. Once the
// pause is downgraded to a plain one the restart pass repairs the row at
// the revision it ran, with the incarnation bump, although the Component's
// target moved on under the freeze.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-demote, instance/Ready/spec.pauseFreeze/before, instance/Pending/spec.pauseFreeze/before, instance/Pending/spec.pauseTrue/before
func TestPauseFreeze_RecreatePolicyTotalLossDemotesThenRepairs(t *testing.T) {
	h := newRecoveryHarness(t, false)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.allReady(1) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged")
	}
	ready := h.instance(0)
	readyIncarnation, running := ready.Incarnation, ready.RunningRevision
	if running != h.revV1.Name {
		t.Fatalf("converged row records %q, want %s", running, h.revV1.Name)
	}

	h.setTarget(h.revFixed, fixedImage)
	h.desired.Paused = true
	h.desired.PauseFreeze = true
	h.losePods(0)
	h.step()

	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhasePending || s.Operation != nil ||
		s.RunningRevision != running || s.Incarnation != readyIncarnation {
		h.dumpState("frozen with no pods")
		t.Fatalf("demotion: got %+v, want Phase=Pending with no operation, the running revision and the incarnation kept", s)
	}
	for i := 0; i < 2; i++ {
		h.step()
	}
	if pods := h.podsOf(0); len(pods) != 0 {
		t.Fatalf("frozen passes recreated %d pod(s)", len(pods))
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhasePending || s.Incarnation != readyIncarnation {
		t.Fatalf("demotion did not hold across frozen passes: %+v", s)
	}

	h.desired.PauseFreeze = false
	repaired := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.Incarnation > readyIncarnation
	}
	if !h.run(30, repaired) {
		h.dumpState("after the downgrade to a plain pause")
		t.Fatalf("the plain pause never repaired the demoted Instance")
	}
	s := h.instance(0)
	if s.RunningRevision != running {
		t.Fatalf("repaired row records %q, want the running revision %s: repair never advances a rollout", s.RunningRevision, running)
	}
	pods := h.podsOf(0)
	if len(pods) != 1 {
		t.Fatalf("repaired Instance has %d live pod(s), want 1", len(pods))
	}
	if got, want := pods[0].Labels[query.LabelRevisionHash], query.RevisionFromName(running).Hash(); got != want {
		t.Fatalf("rebuilt pod revision label = %q, want %q (the running revision, not the target minted under the freeze)", got, want)
	}
	if got := pods[0].Spec.Containers[0].Image; got != goodImage {
		t.Fatalf("rebuilt pod image = %q, want %q: the rebuild renders the running revision's template, not the one minted under the freeze", got, goodImage)
	}
	if got := pods[0].Labels[query.LabelInstanceIncarnation]; got != strconv.FormatInt(s.Incarnation, 10) {
		t.Fatalf("rebuilt pod incarnation label = %q, want %d", got, s.Incarnation)
	}
}

// publishedRow is the published row of Instance idx.
func (h *recoveryHarness) publishedRow(rows []workloadtypes.InstanceStatus, idx int32) workloadtypes.InstanceStatus {
	h.t.Helper()
	for _, row := range rows {
		if row.Index == idx {
			return row
		}
	}
	h.t.Fatalf("no published row for instance %d", idx)
	return workloadtypes.InstanceStatus{}
}

// podSetSignature identifies the live pod set by name and creation
// instant, so a rebuild under a reused name is as visible as a delete.
func (h *recoveryHarness) podSetSignature() string {
	h.t.Helper()
	var keys []string
	for _, pod := range h.livePods() {
		keys = append(keys, wedgeKey(pod))
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

// TestRepair_RebuildsTheRevisionItStamps_UnderPause: a repair rebuilds
// exactly the revision it stamps. A plain pause withholds the roll and
// keeps repairing, so an Instance that loses a pod while the Component's
// template has moved on is rebuilt at its own revision; the rebuilt pods
// must be rendered from that revision's stored template, not from the
// current one, so the revision label, the per-revision Service selecting
// on it and the image the pod runs agree. Single pod and gang, under the
// pod-loss trigger of RecreateInstanceOnPodRestart and the crash-loop
// repair that belongs to every policy. Once the pause clears the roll
// replaces the repaired Instance at the new revision as usual.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-restart, instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/spec.pauseTrue/before, instance/Restart/Drain/spec.revision/before
func TestRepair_RebuildsTheRevisionItStamps_UnderPause(t *testing.T) {
	recreate := workloadtypes.RestartPolicyRecreateInstance
	none := workloadtypes.RestartPolicyNone
	cases := []struct {
		name     string
		multiPod bool
		policy   workloadtypes.RestartPolicy
		induce   func(h *recoveryHarness)
	}{
		{"single pod lost under RecreateInstanceOnPodRestart", false, recreate, func(h *recoveryHarness) { h.losePods(0) }},
		{"single pod crash-looping under None", false, none, func(h *recoveryHarness) { h.crashPod(0, "", crashStartImage) }},
		{"gang worker lost under RecreateInstanceOnPodRestart", true, recreate, func(h *recoveryHarness) { h.loseRunner(0, "worker") }},
		{"gang worker crash-looping under None", true, none, func(h *recoveryHarness) { h.crashPod(0, "worker", crashStartImage) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarness(t, tc.multiPod)
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			h.driveToReadyOnV1()
			before := h.instance(0).Incarnation

			h.setTarget(h.revFixed, fixedImage)
			h.desired.Paused = true
			tc.induce(h)
			if !h.run(40, func() bool { return h.repairedAbove(0, before) }) {
				h.dumpState("repair under pause")
				t.Fatalf("the paused Component never repaired the Instance")
			}
			if s := h.instance(0); s.RunningRevision != h.revV1.Name {
				t.Fatalf("repaired row records %q, want %s: a repair never advances the roll", s.RunningRevision, h.revV1.Name)
			}
			h.requirePodsRender(0, h.revV1, goodImage)

			h.desired.Paused = false
			if !h.run(80, func() bool { return h.settledOn(h.revFixed, 1) }) {
				h.dumpState("roll after the pause")
				t.Fatalf("the roll did not replace the repaired Instance at the new revision once the pause cleared")
			}
		})
	}
}

// TestRepair_RebuildsTheRevisionItStamps_HeldTarget: the roll target is
// Held, so a healthy Instance still on the stable revision that loses its
// pod is repaired at its own revision. The rebuild must render the stable
// revision's template: rendering the current template would run the held
// image under the stable revision's label, inside the stable revision's
// Service. The partition keeps one Instance on the stable revision while
// the other exhausts the held target's attempts.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-restart
func TestRepair_RebuildsTheRevisionItStamps_HeldTarget(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.replicas = 2
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	partition := int32(1)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{Partition: &partition},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on two Instances")
	}
	h.driveToHeld()
	h.settle(5)
	stable := h.instance(0)
	if stable == nil || stable.Phase != workloadtypes.InstancePhaseReady || stable.Operation != nil || stable.RunningRevision != h.revV1.Name {
		h.dumpState("at Held")
		t.Fatalf("the partitioned Instance must still be Ready on the stable revision at Held, got %+v", stable)
	}
	before := stable.Incarnation

	h.losePods(0)
	// Stop at the first rebuilt pod as well as at the finished repair, so
	// a rebuild rendered from the wrong template is reported as such
	// rather than as a repair that never finished.
	rebuilt := func() bool { return len(h.podsOf(0)) > 0 }
	if !h.run(40, func() bool { return h.repairedAbove(0, before) || rebuilt() }) {
		h.dumpState("repair under a Held target")
		t.Fatalf("the stable Instance was never repaired while the target is Held")
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	if !h.run(40, func() bool { return h.repairedAbove(0, before) }) {
		h.dumpState("repair under a Held target")
		t.Fatalf("the stable Instance was never repaired while the target is Held")
	}
	if s := h.instance(0); s.RunningRevision != h.revV1.Name {
		t.Fatalf("repaired row records %q, want %s", s.RunningRevision, h.revV1.Name)
	}
	h.requirePodsRender(0, h.revV1, goodImage)
}

// TestRepair_HoldsWhenTheStampedRevisionIsGone: a repair whose stamped
// revision has no ControllerRevision left cannot render the revision it
// stamps, and must not render the current template under that revision's
// label instead. It creates nothing, says so once, and the attempt runs to
// its deadline; from Failed the ordinary roll replaces the Instance at the
// current revision once the pause clears.
//
// Cells: instance/Restart/Drain/api.notFound/before
func TestRepair_HoldsWhenTheStampedRevisionIsGone(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(64)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 5 * time.Minute}
	h.driveToReadyOnV1()
	if err := h.c.Delete(h.ctx, h.revV1); err != nil {
		t.Fatalf("delete the running revision: %v", err)
	}

	h.setTarget(h.revFixed, fixedImage)
	h.desired.Paused = true
	h.losePods(0)
	h.settle(3)
	if pods := h.livePods(); len(pods) != 0 {
		t.Fatalf("the repair rendered %s under revision label %q with the revision's template gone", pods[0].Spec.Containers[0].Image, pods[0].Labels[query.LabelRevisionHash])
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting {
		t.Fatalf("row = %+v, want the repair held open", s)
	}
	if !h.sawEvent(workloadtypes.EventReasonRepairRevisionGone) {
		t.Fatalf("no %s event: the held repair must say why it creates nothing; events = %v", workloadtypes.EventReasonRepairRevisionGone, h.events)
	}
	announced := 0
	for _, e := range h.events {
		if strings.Contains(e, string(workloadtypes.EventReasonRepairRevisionGone)) {
			announced++
		}
	}
	if announced != 1 {
		t.Fatalf("%s announced %d times, want once per attempt", workloadtypes.EventReasonRepairRevisionGone, announced)
	}

	h.desired.Paused = false
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, 1) }) {
		h.dumpState("after the deadline")
		t.Fatalf("the Instance never reached the current revision after the held repair's deadline")
	}
}

// ---------------------------------------------------------------------------
// A new revision that crashes: the attempts at it are bounded.
// ---------------------------------------------------------------------------

// trackPodsOnImage returns a per-step hook that records every live pod UID
// on image into seen, so a run can count how many attempts materialized.
func (h *recoveryHarness) trackPodsOnImage(image string, seen map[types.UID]struct{}) func() {
	return func() {
		for _, pod := range h.livePods() {
			if pod.Spec.Containers[0].Image == image {
				seen[pod.UID] = struct{}{}
			}
		}
	}
}

type startCrash struct {
	pod, container string
	finishedAt     time.Time
}

// The replacement can be gone by the time OME reports its failure.
func (h *recoveryHarness) trackStartCrashes(seen map[types.UID]struct{}, messages map[startCrash]string) {
	for _, pod := range h.livePods() {
		if pod.Spec.Containers[0].Image != crashStartImage {
			continue
		}
		seen[pod.UID] = struct{}{}
		for _, cs := range pod.Status.ContainerStatuses {
			exit := cs.LastTerminationState.Terminated
			if exit != nil && exit.Reason == "Error" && exit.ExitCode == 1 {
				messages[startCrash{pod.Name, cs.Name, exit.FinishedAt.UTC()}] = exit.Message
			}
		}
	}
}

func (h *recoveryHarness) checkHeldStartCrash(revision, reason string, messages map[startCrash]string) {
	h.t.Helper()
	attempts := h.retryPolicy.MaxAttempts
	b := h.findBlock(revision)
	if b.AttemptsStarted != attempts || b.Reason != reason {
		h.t.Fatalf("held revision %s after %d attempts with reason %q, want %d and %q", revision, b.AttemptsStarted, b.Reason, attempts, reason)
	}
	wantWarning := fmt.Sprintf("%s attempts=%d %s", revision, attempts, reason)
	if len(h.heldWarnings) != 1 || h.heldWarnings[0] != wantWarning {
		h.t.Fatalf("retry warnings = %q, want one warning %q", h.heldWarnings, wantWarning)
	}
	row := h.instance(0)
	if row == nil || row.LastFailure == nil {
		h.t.Fatal("instance 0 has no saved crash")
	}
	f := row.LastFailure
	if f.Reason != "Error" || f.ExitCode == nil || *f.ExitCode != 1 {
		h.t.Fatalf("instance 0 saved %+v, want Error with exit code 1", f)
	}
	message, ok := messages[startCrash{f.PodName, f.ContainerName, f.Time.UTC()}]
	if !ok || f.Message != message {
		h.t.Fatalf("instance 0 saved %+v, want a container exit reported by a replacement pod: %v", f, messages)
	}
}

// attemptOpen reports whether the row carries an attempt in flight: an
// operation that is not a spent one parked after its disposition.
func attemptOpen(s *workloadtypes.InstanceStatus) bool {
	return s != nil && s.Operation != nil && !workloadtypes.OperationParked(s.Operation)
}

// useStrategy sets the Component's update strategy for the next setTarget.
func (h *recoveryHarness) useStrategy(strategy workloadtypes.UpdateStrategyType) {
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{Type: strategy}
	h.setTarget(h.target, h.desired.PodSpec.Containers[0].Image)
}

// crashBoundCase is one (shape, strategy) path of a new revision that
// crashes at start under the retry ladder.
type crashBoundCase struct {
	name         string
	multiPod     bool
	strategy     workloadtypes.UpdateStrategyType
	noticeReason string
	// keepsServing is true where the strategy leaves the source serving
	// while the replacement is retried (surge shapes).
	keepsServing bool
}

var crashBoundCases = []crashBoundCase{
	{name: "single-pod SurgeThenDrain", strategy: workloadtypes.UpdateStrategySurgeThenDrain, keepsServing: true, noticeReason: "CrashLoopBackOff"},
	{name: "single-pod RecreatePod", strategy: workloadtypes.UpdateStrategyRecreatePod, noticeReason: "CrashLoopBackOff"},
	{name: "single-pod InPlaceIfPossible", strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, noticeReason: "CrashLoopBackOff"},
	{name: "single-pod InPlaceOnly", strategy: workloadtypes.UpdateStrategyInPlaceOnly, noticeReason: "CrashLoopBackOff"},
	{name: "gang SurgeThenDrain", multiPod: true, strategy: workloadtypes.UpdateStrategySurgeThenDrain, keepsServing: true, noticeReason: "Error"},
	{name: "gang RecreatePod", multiPod: true, strategy: workloadtypes.UpdateStrategyRecreatePod, noticeReason: "CrashLoopBackOff"},
	{name: "gang InPlaceIfPossible", multiPod: true, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, noticeReason: "CrashLoopBackOff"},
}

// OME stops retrying a crashing revision at the attempt limit until a corrected revision arrives.
// The retry notice gives the short reason and the instance keeps the container's exit details.
//
// Cells: instance/Update/Surge/pod.waiting[CrashLoopBackOff]/before, instance/Update/InPlace/pod.waiting[CrashLoopBackOff]/before, instance/Update/Drain/pod.waiting[CrashLoopBackOff]/before
func TestCrashLoopBound_NewRevisionCrashesAtStart(t *testing.T) {
	for _, tc := range crashBoundCases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarness(t, tc.multiPod)
			h.useStrategy(tc.strategy)
			h.driveToReadyOnV1()

			seen := map[types.UID]struct{}{}
			messages := map[startCrash]string{}
			revCrash := h.crashRevision(crashStartImage)
			sawBackoff := false
			held := h.runWithInvariant(120, func() bool { return h.heldOn(revCrash.Name) }, func() {
				h.trackStartCrashes(seen, messages)
				if b := h.findBlock(revCrash.Name); b != nil && b.State == workloadtypes.RetryBlockBackoff {
					sawBackoff = true
					if b.Reason != tc.noticeReason {
						t.Fatalf("retry reason = %q, want %q", b.Reason, tc.noticeReason)
					}
				}
				if tc.keepsServing && len(h.servingPods()) == 0 {
					t.Fatalf("the source left rotation while the crashing replacement was retried")
				}
			})
			if !held {
				h.dumpState("crash loop never held")
				t.Fatalf("the crashing revision was never Held: attempts at it are unbounded")
			}
			if !sawBackoff {
				t.Fatal("the revision never reported the wait before its next attempt")
			}
			h.checkHeldStartCrash(revCrash.Name, tc.noticeReason, messages)
			attemptsAtHeld := len(seen)
			h.settle(2)
			h.runWithInvariant(8, func() bool { return false }, func() {
				h.trackPodsOnImage(crashStartImage, seen)()
				if s := h.instance(0); s == nil || attemptOpen(s) || s.Phase == workloadtypes.InstancePhaseUpdating {
					h.dumpState("attempt after Held")
					t.Fatalf("an attempt at the held revision was reopened: %+v", s)
				}
			})
			if len(seen) != attemptsAtHeld {
				h.dumpState("attempt after Held")
				t.Fatalf("a new replacement materialized after Held: %d pods seen before, %d after", attemptsAtHeld, len(seen))
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(80, func() bool { return h.converged(h.revFixed.Name) }) {
				h.dumpState("release by corrected revision")
				t.Fatalf("the corrected revision did not converge after the crash loop was Held")
			}
		})
	}
}

// TestCrashLoopBound_NewRevisionCrashesAfterReady pins the same rule for a
// replacement that reports ContainersReady and then dies before it ever
// serves: the surge never hands off, the attempt is disposed on the crash
// loop and counted, and the revision is Held at the bound.
//
// Cells: instance/Update/Surge/pod.waiting[CrashLoopBackOff]/before
func TestCrashLoopBound_NewRevisionCrashesAfterReady(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()

	revCrash := h.crashRevision(crashAfterReadyImage)
	held := h.runWithInvariant(120, func() bool { return h.heldOn(revCrash.Name) }, func() {
		if len(h.servingPods()) == 0 {
			t.Fatalf("the source left rotation while the replacement crashed after readiness")
		}
	})
	if !held {
		h.dumpState("crash after ready never held")
		t.Fatalf("a replacement that crashes after reporting ready was never Held")
	}
	b := h.findBlock(revCrash.Name)
	if b.AttemptsStarted != h.retryPolicy.MaxAttempts || b.Reason != "CrashLoopBackOff" {
		t.Fatalf("held block: got (attempts=%d, reason=%q) want (%d, CrashLoopBackOff)", b.AttemptsStarted, b.Reason, h.retryPolicy.MaxAttempts)
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.RunningRevision != h.revV1.Name {
		h.dumpState("held row")
		t.Fatalf("the row must be Failed on its running v1 revision, got %+v", s)
	}
}

// TestCrashLoopBound_CrashAfterPromotionIsNotThisBound pins the edge of
// the rule: a replacement that serves long enough to be promoted makes
// its revision the running one, so a later crash is a running-revision
// failure for the repair path, not an attempt at a target revision. No
// RetryBlock for the promoted revision reaches Held.
func TestCrashLoopBound_CrashAfterPromotionIsNotThisBound(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()

	revCrash := h.crashRevision(crashAfterServingImage)
	promoted := h.run(40, func() bool {
		s := h.instance(0)
		return s != nil && s.RunningRevision == revCrash.Name
	})
	if !promoted {
		h.dumpState("promotion")
		t.Fatalf("a replacement that served was never promoted")
	}
	h.settle(20)
	if h.heldOn(revCrash.Name) {
		h.dumpState("held after promotion")
		t.Fatalf("the promoted revision was Held for a crash that happened after it became the running revision")
	}
}

// TestCrashLoopBound_NoRetryPolicyKeepsRetrying pins the arm with no
// updateRetry configured: the crashing revision carries no RetryBlock,
// is never Held, and attempts keep materializing. The source keeps
// serving throughout.
func TestCrashLoopBound_NoRetryPolicyKeepsRetrying(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.retryPolicy = nil
	h.driveToReadyOnV1()

	revCrash := h.crashRevision(crashStartImage)
	reopened := 0
	h.runWithInvariant(40, func() bool { return false }, func() {
		if len(h.servingPods()) == 0 {
			t.Fatalf("the source left rotation while the crashing replacement was retried")
		}
		// A disposed attempt that is opened again is one more retry.
		if s := h.instance(0); s != nil && s.Phase == workloadtypes.InstancePhaseFailed {
			reopened++
		}
	})
	if h.findBlock(revCrash.Name) != nil {
		t.Fatalf("with no updateRetry configured the crashing revision must carry no RetryBlock, got %+v", *h.findBlock(revCrash.Name))
	}
	if reopened < 3 {
		h.dumpState("unbounded retries")
		t.Fatalf("with no updateRetry configured the revision must keep being retried; only %d attempts were disposed and reopened", reopened)
	}
}

// TestCrashLoopBound_ReleasingTheHeldBlockReopensTheRevision pins the
// operator release: removing the Held block (what the release annotation
// does) admits a fresh attempt at the same revision, which is counted
// from zero again.
func TestCrashLoopBound_ReleasingTheHeldBlockReopensTheRevision(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()

	revCrash := h.crashRevision(crashStartImage)
	if !h.run(120, func() bool { return h.heldOn(revCrash.Name) }) {
		h.dumpState("crash loop never held")
		t.Fatalf("the crashing revision was never Held")
	}
	h.settle(4)

	h.blocks = nil
	attemptReopened := false
	counted := h.runWithInvariant(20, func() bool {
		b := h.findBlock(revCrash.Name)
		return attemptReopened && b != nil && b.AttemptsStarted == 1
	}, func() {
		if s := h.instance(0); s != nil && s.Operation != nil && s.Operation.TargetRevision == revCrash.Name {
			attemptReopened = true
		}
	})
	if !counted {
		h.dumpState("release")
		t.Fatalf("removing the Held block did not admit a fresh attempt counted from zero: reopened=%v block=%+v", attemptReopened, h.findBlock(revCrash.Name))
	}
}

// TestCrashLoopBound_PeersKeepServingWhileTheTargetIsRetried pins the
// peer story inside one Component: two Instances roll toward a crashing
// revision under maxSurge=1; while the attempts are retried both sources
// keep serving and at most one replacement is alive, and once the
// revision is Held both Instances are Ready on their running revision
// with no operation. A corrected revision then converges both.
func TestCrashLoopBound_PeersKeepServingWhileTheTargetIsRetried(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.replicas = 2
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.allReady(2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1 for two instances")
	}

	revCrash := h.crashRevision(crashStartImage)
	held := h.runWithInvariant(160, func() bool { return h.heldOn(revCrash.Name) }, func() {
		if got := len(h.servingPods()); got != 2 {
			h.dumpState("serving dropped")
			t.Fatalf("both sources must keep serving while the crashing replacement is retried, got %d serving", got)
		}
		alive := 0
		for _, pod := range h.livePods() {
			if pod.Spec.Containers[0].Image == crashStartImage {
				alive++
			}
		}
		if alive > 1 {
			t.Fatalf("more replacements alive than maxSurge admits: %d", alive)
		}
	})
	if !held {
		h.dumpState("crash loop never held")
		t.Fatalf("the crashing revision was never Held")
	}
	h.settle(4)
	for _, s := range h.irStatuses() {
		if s.Operation != nil || s.RunningRevision != h.revV1.Name || s.Phase == workloadtypes.InstancePhaseUpdating {
			h.dumpState("peers at Held")
			t.Fatalf("instance %d is not parked on v1 with no operation: %+v", s.Index, s)
		}
	}

	h.setTarget(h.revFixed, fixedImage)
	if !h.run(120, func() bool {
		if !h.allReady(2) {
			return false
		}
		for _, s := range h.irStatuses() {
			if s.RunningRevision != h.revFixed.Name {
				return false
			}
		}
		return true
	}) {
		h.dumpState("corrected revision")
		t.Fatalf("both instances did not converge on the corrected revision")
	}
}

// A push whose pods pass readiness, are promoted, and then crash. The
// roll has already moved such an Instance onto the target revision, so
// there is no attempt left to retry: the Instance is the roll's open
// work, and the per-Component budget holds the rest of the roll on the
// running revision until it serves again or an operator moves the target.

// rollBudgetCase is one shape of that push: the strategy with a budget of
// one on the arm it spends, the Component's size, and how many Instances
// the roll may legitimately have off the running revision at once.
type rollBudgetCase struct {
	name     string
	multiPod bool
	replicas int32
	strategy workloadtypes.UpdateStrategyType
	// image is the crashing revision's image: one that stays down after
	// its first crash, or one that comes back Ready between crashes.
	image string
	// offAllowed bounds the Instances off the running revision at any
	// pass: the budget itself under SurgeThenDrain, where the promoted
	// Instance holds the surge slot and no further source leaves
	// rotation; one more under RecreatePod, for the start the roll admits
	// while the promoted Instance still serves, before its crash can be
	// seen.
	offAllowed int
	// minReadySeconds and stuckGrace set the window a promoted pod that
	// restarted must hold Ready again, minReadySeconds floored by the
	// grace: a pod that comes back between crashes holds the slot while
	// it is up because it never holds Ready for the window. A zero grace
	// leaves the harness default in place.
	minReadySeconds int32
	stuckGrace      time.Duration
}

func rollBudgetCases() []rollBudgetCase {
	return []rollBudgetCase{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1", replicas: 4, strategy: workloadtypes.UpdateStrategySurgeThenDrain, image: crashAfterServingImage, offAllowed: 1},
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, the pod comes back between crashes but never holds Ready for the window", replicas: 4, strategy: workloadtypes.UpdateStrategySurgeThenDrain, image: flapAfterServingImage, offAllowed: 1, minReadySeconds: 60},
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, no minReadySeconds, the pod comes back between crashes but never holds Ready for the stuck-pod grace", replicas: 4, strategy: workloadtypes.UpdateStrategySurgeThenDrain, image: flapAfterServingImage, offAllowed: 1, stuckGrace: 90 * time.Second},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1", replicas: 4, strategy: workloadtypes.UpdateStrategyRecreatePod, image: crashAfterServingImage, offAllowed: 2},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, no minReadySeconds, the pod comes back between crashes but never holds Ready for the stuck-pod grace", replicas: 4, strategy: workloadtypes.UpdateStrategyRecreatePod, image: flapAfterServingImage, offAllowed: 2, stuckGrace: 90 * time.Second},
		{name: "two gangs under SurgeThenDrain maxSurge 1", multiPod: true, replicas: 2, strategy: workloadtypes.UpdateStrategySurgeThenDrain, image: crashAfterServingImage, offAllowed: 1},
		{name: "three gangs under RecreatePod maxUnavailable 1", multiPod: true, replicas: 3, strategy: workloadtypes.UpdateStrategyRecreatePod, image: crashAfterServingImage, offAllowed: 2},
	}
}

// promotedPodCrashed reports whether a pod of an Instance promoted onto
// rev has crashed.
func (h *recoveryHarness) promotedPodCrashed(rev *appsv1.ControllerRevision) bool {
	for _, s := range h.irStatuses() {
		if s.RunningRevision != rev.Name {
			continue
		}
		for _, pod := range h.podsOf(s.Index) {
			if h.crashes[wedgeKey(pod)] > 0 {
				return true
			}
		}
	}
	return false
}

// TestCrashAfterPromotion_RollHoldsAtTheBudget pins the operator's end
// state for a push whose revision crashes after it has been promoted: an
// Instance the roll moved onto the target that does not serve it holds
// its slot in the roll's budget. Under SurgeThenDrain no further surge is
// admitted and no further source leaves rotation, so at most the budget
// is off the running revision, which keeps serving at N minus the
// budget; under RecreatePod the one start admitted while the promoted
// Instance still served finishes and nothing further starts. The
// Component's status names the hold with the Instances behind it and the
// revision: the Budget hold, or the ladder's once the revision's retry
// ladder denies the starts before the budget is asked. Once the hold is
// reported, pods of that revision are created only on the revision's
// retry ladder: each further attempt it admits rebuilds one crashed
// Instance's set, a rebuilt set that comes back serving may admit one
// more start, and nothing is created once the ladder holds. A corrected
// revision then lands on every Instance.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before, instance/Update/Surge/gate.deny[Budget]/before
func TestCrashAfterPromotion_RollHoldsAtTheBudget(t *testing.T) {
	for _, tc := range rollBudgetCases() {
		t.Run(tc.name, func(t *testing.T) {
			// The runner is rendered under its production name: a restart
			// after Ready is read off that container alone.
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.replicas = tc.replicas
			// No repair: under RecreateInstanceOnPodRestart the crashed
			// Instance would be rebuilt and the story could not tell the
			// roll's hold from the repair's.
			noRepair := workloadtypes.RestartPolicyNone
			h.lifecycle.RestartPolicy = &noRepair
			// The promoted pod serves long enough for the roll to reach the
			// next Instance before it dies, so the hold has to act on a
			// start already in flight as well as on the next one.
			h.crashAfterServed = 4
			h.minReadySeconds = tc.minReadySeconds
			if tc.stuckGrace > 0 {
				h.stuckGrace = tc.stuckGrace
			}
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, tc.replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", tc.replicas)
			}

			revCrash := h.crashRevision(tc.image)
			seen := map[types.UID]struct{}{}
			crashed, offAtCrash := false, 0
			holdsSeen, podsAtHold, podsAtHeld := 0, -1, -1
			h.runWithInvariant(40, func() bool { return false }, func() {
				h.trackPodsOnImage(tc.image, seen)()
				if podsAtHeld < 0 && h.heldOn(revCrash.Name) {
					podsAtHeld = len(seen)
				}
				off := int(tc.replicas) - h.instancesServingOn(goodImage)
				if off > tc.offAllowed {
					h.dumpState("roll past the budget")
					t.Fatalf("%d Instances are off the running revision, budget %d: the roll kept replacing Instances with a revision that crashes", off, tc.offAllowed)
				}
				if crashed && off > offAtCrash {
					h.dumpState("roll continued after the crash")
					t.Fatalf("a further Instance left the running revision after a promoted Instance crashed: %d off now, %d at the crash", off, offAtCrash)
				}
				if !crashed && h.promotedPodCrashed(revCrash) {
					crashed, offAtCrash = true, off
				}
				if len(h.holds) > holdsSeen {
					holdsSeen = len(h.holds)
					if crashed && podsAtHold < 0 {
						podsAtHold = len(seen)
					}
				}
			})
			if !crashed {
				h.dumpState("no crash")
				t.Fatalf("the promoted revision never crashed; the story did not run")
			}
			// The ladder's hold is the RetryBlock gate while it paces the
			// crashed set's rebuilds and the Held gate once it has given the
			// revision up; either names the Instances behind it.
			hold := h.lastHold()
			if hold == nil || (hold.Gate != workloadtypes.RolloutHoldGateBudget && hold.Gate != workloadtypes.RolloutHoldGateRetryBlock && hold.Gate != workloadtypes.RolloutHoldGateHeld) || hold.Target != revCrash.Name {
				h.dumpState("hold")
				t.Fatalf("the Component must report a Budget, RetryBlock or Held hold on %s, got %+v", revCrash.Name, hold)
			}
			if !strings.Contains(hold.Reason, "not serving") || !strings.Contains(hold.Reason, revCrash.Name) {
				t.Fatalf("the hold must name the Instances on the crashing revision that are not serving, got %q", hold.Reason)
			}
			if podsAtHold < 0 {
				h.dumpState("no hold")
				t.Fatalf("no hold was reported after the promoted revision crashed")
			}
			// After the hold only the ladder creates pods of the revision: one
			// set per further attempt it admits, and one more start per rebuilt
			// set that comes back serving; nothing once it holds.
			if rebuilt, admits := len(seen)-podsAtHold, 2*int(h.retryPolicy.MaxAttempts-1)*len(h.desired.Runners); rebuilt > admits {
				h.dumpState("attempt after the hold")
				t.Fatalf("pods of the crashing revision were created after the hold beyond the ladder's attempts: %d at the hold, %d after, at most %d admitted", podsAtHold, len(seen), admits)
			}
			if podsAtHeld >= 0 && len(seen) != podsAtHeld {
				h.dumpState("attempt after the ladder held")
				t.Fatalf("pods of the crashing revision were created after its ladder held: %d when it held, %d after", podsAtHeld, len(seen))
			}
			if floor := int(tc.replicas) - tc.offAllowed; h.instancesServingOn(goodImage) < floor {
				h.dumpState("floor")
				t.Fatalf("the running revision serves on %d Instances, floor %d", h.instancesServingOn(goodImage), floor)
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(120, func() bool { return h.settledOn(h.revFixed, tc.replicas) }) {
				h.dumpState("corrected revision")
				t.Fatalf("the corrected revision did not land on every Instance")
			}
		})
	}
}

// notServingHolds counts the rollout holds the update pass has reported
// that name an Instance on the target revision as not serving.
func (h *recoveryHarness) notServingHolds() int {
	n := 0
	for _, hold := range h.holds {
		if strings.Contains(hold.Reason, "not serving") {
			n++
		}
	}
	return n
}

// podReadyTransition is when the pod's Ready condition last changed, as
// the kubelet stamped it; zero when the pod carries no Ready condition.
func podReadyTransition(pod *corev1.Pod) time.Time {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// TestCrashOnceAfterPromotion_RollResumesWhenTheInstanceServesAgain pins
// the rule for a push whose promoted pod dies once and comes back: the
// Instance holds its slot in the roll's budget until it has proven
// itself again. The window it must serve is the Component's
// minReadySeconds floored by the stuck-pod grace, measured from the
// pod's newest Ready transition the way a Deployment measures
// availability. A pass that reads the pod Ready again for less than
// that window still holds the slot, names the Instance in a Budget hold
// and opens no start; the first pass that reads it Ready for the whole
// window releases the slot and the roll goes on without operator
// action. With neither a minReadySeconds nor a grace configured, Ready
// is Available and the comeback itself releases the slot. Either way
// the revision lands on every Instance with one pod per Instance, the
// pod that was restarted keeps its identity with the one restart on its
// record, no row reads Failed, and restart policy None opens no repair
// for a container the kubelet restarted.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before
func TestCrashOnceAfterPromotion_RollResumesWhenTheInstanceServesAgain(t *testing.T) {
	cases := []struct {
		name            string
		strategy        workloadtypes.UpdateStrategyType
		minReadySeconds int32
		stuckGrace      time.Duration
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, no minReadySeconds, the comeback must hold Ready for the stuck-pod grace", strategy: workloadtypes.UpdateStrategySurgeThenDrain, stuckGrace: 90 * time.Second},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, no minReadySeconds, the comeback must hold Ready for the stuck-pod grace", strategy: workloadtypes.UpdateStrategyRecreatePod, stuckGrace: 90 * time.Second},
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, minReadySeconds above the grace, the comeback must hold Ready for minReadySeconds", strategy: workloadtypes.UpdateStrategySurgeThenDrain, minReadySeconds: 90, stuckGrace: 30 * time.Second},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, minReadySeconds above the grace, the comeback must hold Ready for minReadySeconds", strategy: workloadtypes.UpdateStrategyRecreatePod, minReadySeconds: 90, stuckGrace: 30 * time.Second},
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, no minReadySeconds and no grace, the comeback itself releases the slot", strategy: workloadtypes.UpdateStrategySurgeThenDrain},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, no minReadySeconds and no grace, the comeback itself releases the slot", strategy: workloadtypes.UpdateStrategyRecreatePod},
	}
	const replicas = int32(4)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The runner is rendered under its production name: a restart
			// after Ready is read off that container alone.
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.replicas = replicas
			noRepair := workloadtypes.RestartPolicyNone
			h.lifecycle.RestartPolicy = &noRepair
			// The promoted pod serves long enough for the roll to reach the
			// next Instance before it dies.
			h.crashAfterServed = 4
			h.minReadySeconds = tc.minReadySeconds
			h.stuckGrace = tc.stuckGrace
			h.useRollingBudget(tc.strategy)
			if !h.run(80, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revOnce := h.crashRevision(crashOnceAfterServingImage)
			// The window the comeback must serve: minReadySeconds floored by
			// the stuck-pod grace.
			window := max(time.Duration(tc.minReadySeconds)*time.Second, tc.stuckGrace)
			seen := map[types.UID]struct{}{}
			var restartedUID types.UID
			var restartedIndex int32
			// passStart is the clock the pass under inspection ran at: the
			// invariant runs after the step moved the clock on.
			passStart := h.clk.Now()
			holds, pods, cameBack := h.notServingHolds(), 0, false
			h.runWithInvariant(100, func() bool { return h.settledOn(revOnce, replicas) }, func() {
				h.trackPodsOnImage(crashOnceAfterServingImage, seen)()
				if h.repairInFlight() {
					h.dumpState("repair")
					t.Fatalf("restart policy None must open no repair for a container the kubelet restarted")
				}
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState("failed row")
						t.Fatalf("Instance %d reads Failed for a container the kubelet restarted", s.Index)
					}
				}
				var restarted *corev1.Pod
				for _, pod := range h.livePods() {
					if h.crashes[wedgeKey(pod)] > 0 {
						restarted = pod
					}
				}
				if restarted != nil && restartedUID == "" {
					restartedUID = restarted.UID
					restartedIndex, _ = query.InstanceIdxFromLabels(restarted)
				}
				if restarted != nil && podConditionTrue(restarted, corev1.PodReady) {
					cameBack = true
					// The slot is held exactly while the pass reads the pod
					// Ready again for less than the window.
					availableAt := podReadyTransition(restarted).Add(window)
					if held := h.notServingHolds() > holds; held && !passStart.Before(availableAt) {
						h.dumpState("held while serving")
						t.Fatalf("the roll was held on Instance %d, Ready again since %s, at %s: a pod Ready for the window serves and releases its slot: %q",
							restartedIndex, podReadyTransition(restarted).Format(time.RFC3339), passStart.Format(time.RFC3339), h.lastHold().Reason)
					} else if held {
						if hold := h.lastHold(); hold.Gate != workloadtypes.RolloutHoldGateBudget || hold.Target != revOnce.Name || !strings.Contains(hold.Reason, strconv.Itoa(int(restartedIndex))) {
							t.Fatalf("a pass inside the window must report a Budget hold on %s naming Instance %d, got %+v", revOnce.Name, restartedIndex, hold)
						}
						if len(seen) > pods {
							h.dumpState("start inside the window")
							t.Fatalf("a start opened while Instance %d was held inside its window", restartedIndex)
						}
					} else if passStart.Before(availableAt) && window > 0 && len(seen) > pods {
						h.dumpState("start inside the window")
						t.Fatalf("a start opened at %s while Instance %d had been Ready again only since %s, window %s",
							passStart.Format(time.RFC3339), restartedIndex, podReadyTransition(restarted).Format(time.RFC3339), window)
					}
				}
				holds, pods = h.notServingHolds(), len(seen)
				passStart = h.clk.Now()
			})
			if !cameBack {
				h.dumpState("no comeback")
				t.Fatalf("the promoted pod never crashed and came back; the story did not run")
			}
			if !h.settledOn(revOnce, replicas) {
				h.dumpState("roll stalled")
				t.Fatalf("the roll did not land %s on every Instance after Instance %d came back; last hold %+v", revOnce.Name, restartedIndex, h.lastHold())
			}
			if len(seen) != int(replicas) {
				t.Fatalf("the roll created %d pods of %s for %d Instances; one per Instance is the whole roll", len(seen), revOnce.Name, replicas)
			}
			var restarted *corev1.Pod
			for _, pod := range h.livePods() {
				if pod.UID == restartedUID {
					restarted = pod
				}
			}
			if restarted == nil {
				t.Fatalf("the pod the kubelet restarted once must keep its identity; %s is gone", restartedUID)
			}
			if status := priorContainerStatus(restarted); status == nil || status.RestartCount != 1 {
				t.Fatalf("the pod the kubelet restarted once must carry that one restart, got %+v", status)
			}
		})
	}
}

func TestHoldNamesInstanceReadsBothPartsOfAMixedHold(t *testing.T) {
	indices := []int32{1, 10}
	for _, serving := range indices {
		reason := workloadtypes.InstancesNotServingClause(indices, "revision-b", map[int32]string{serving: "waiting for the pod to stay Ready"})
		hold := &workloadtypes.RolloutHold{Reason: "budget exhausted" + reason}
		for _, index := range indices {
			if !holdNamesInstance(hold, index) {
				t.Errorf("Instance %d is missing from the reader's result for %q", index, hold.Reason)
			}
		}
		if holdNamesInstance(hold, 0) {
			t.Errorf("the reader included Instance 0 for %q", hold.Reason)
		}
	}
}

// rebuiltAfterFailure returns, by Instance index, the live pods of the
// Instances promoted onto rev that answer the row's recorded failure: a
// pod created no earlier than the failure.
func (h *recoveryHarness) rebuiltAfterFailure(rev *appsv1.ControllerRevision) map[int32]*corev1.Pod {
	out := map[int32]*corev1.Pod{}
	for _, s := range h.irStatuses() {
		if s.RunningRevision != rev.Name || s.LastFailure == nil || s.LastFailure.Time.IsZero() {
			continue
		}
		for _, pod := range h.podsOf(s.Index) {
			if !pod.CreationTimestamp.Time.Before(s.LastFailure.Time.Time) {
				out[s.Index] = pod
			}
		}
	}
	return out
}

// everyPromotedCrashed reports whether every Instance promoted onto rev
// has died on it: a failure recorded on the row, or a live pod of the
// Instance that has crashed.
func (h *recoveryHarness) everyPromotedCrashed(rev *appsv1.ControllerRevision) bool {
	promoted := false
	for _, s := range h.irStatuses() {
		if s.RunningRevision != rev.Name {
			continue
		}
		promoted = true
		crashed := s.LastFailure != nil
		for _, pod := range h.podsOf(s.Index) {
			crashed = crashed || h.crashes[wedgeKey(pod)] > 0
		}
		if !crashed {
			return false
		}
	}
	return promoted
}

// firstFailureAt is the earliest failure recorded on an Instance promoted
// onto rev, zero when none recorded one.
func (h *recoveryHarness) firstFailureAt(rev *appsv1.ControllerRevision) time.Time {
	var first time.Time
	for _, s := range h.irStatuses() {
		if s.RunningRevision != rev.Name || s.LastFailure == nil || s.LastFailure.Time.IsZero() {
			continue
		}
		if at := s.LastFailure.Time.Time; first.IsZero() || at.Before(first) {
			first = at
		}
	}
	return first
}

// rollStartsOn records into started the Instances the roll has started
// toward rev: those with a live pod on image while their row still runs
// another revision. A rebuild of an Instance already on rev is a repair,
// not a start, and is never recorded.
func (h *recoveryHarness) rollStartsOn(image string, rev *appsv1.ControllerRevision, started map[int32]struct{}) {
	for _, pod := range h.livePods() {
		if pod.Spec.Containers[0].Image != image {
			continue
		}
		idx := instanceIndexOf(pod)
		if s := h.instance(idx); s != nil && s.RunningRevision != rev.Name {
			started[idx] = struct{}{}
		}
	}
}

// TestCrashOnceAfterPromotion_RebuiltInstanceServesTheWindowBeforeTheRollResumes
// pins the rule under RecreateInstanceOnPodRestart, where the promoted
// pod's one death rebuilds its Instance instead of leaving the kubelet's
// restart in place: the rebuilt pod is created inside the window after
// the failure the row recorded, so it is the set's comeback and holds the
// slot until it has held Ready for the window since its readiness moved.
// A pass inside that window names the Instance in a Budget hold, opens no
// start and drains no source; the first pass past it releases the slot,
// and the roll lands the revision on every Instance.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before
func TestCrashOnceAfterPromotion_RebuiltInstanceServesTheWindowBeforeTheRollResumes(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod},
	}
	const replicas = int32(4)
	// No minReadySeconds: the stuck-pod grace alone is the window.
	const window = 90 * time.Second
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.replicas = replicas
			rebuild := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &rebuild
			// The promoted pod serves long enough for the roll to reach the
			// next Instance before it dies.
			h.crashAfterServed = 4
			h.stuckGrace = window
			h.useRollingBudget(tc.strategy)
			if !h.run(80, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revOnce := h.crashRevision(crashOnceAfterServingImage)
			started := map[int32]struct{}{}
			// passStart is the clock the pass under inspection ran at: the
			// invariant runs after the step moved the clock on.
			passStart := h.clk.Now()
			holds, starts, off := h.notServingHolds(), 0, int(replicas)-h.instancesServingOn(goodImage)
			rebuilt := false
			h.runWithInvariant(200, func() bool { return h.settledOn(revOnce, replicas) }, func() {
				h.rollStartsOn(crashOnceAfterServingImage, revOnce, started)
				offNow := int(replicas) - h.instancesServingOn(goodImage)
				for idx, pod := range h.rebuiltAfterFailure(revOnce) {
					if !podConditionTrue(pod, corev1.PodReady) {
						continue
					}
					rebuilt = true
					availableAt := podReadyTransition(pod).Add(window)
					moved := len(started) > starts || offNow > off
					// The pass's hold speaks for this Instance only when it
					// names it: another Instance's rebuild may be inside its
					// own window while this one has served its.
					var hold *workloadtypes.RolloutHold
					if h.notServingHolds() > holds {
						hold = h.lastHold()
					}
					switch held := holdNamesInstance(hold, idx); {
					case held && !passStart.Before(availableAt):
						h.dumpState("held while serving")
						t.Fatalf("the roll was held on Instance %d, rebuilt and Ready since %s, at %s: a rebuild that has held Ready for the window serves and releases its slot: %q",
							idx, podReadyTransition(pod).Format(time.RFC3339), passStart.Format(time.RFC3339), hold.Reason)
					case held:
						if hold.Gate != workloadtypes.RolloutHoldGateBudget || hold.Target != revOnce.Name {
							t.Fatalf("a pass inside the window must report a Budget hold on %s naming Instance %d, got %+v", revOnce.Name, idx, hold)
						}
						if moved {
							h.dumpState("start inside the window")
							t.Fatalf("a start opened or a source left rotation while the rebuild of Instance %d was held inside its window", idx)
						}
					case passStart.Before(availableAt) && moved:
						h.dumpState("start inside the window")
						t.Fatalf("a start opened at %s while the rebuild of Instance %d had been Ready only since %s, window %s",
							passStart.Format(time.RFC3339), idx, podReadyTransition(pod).Format(time.RFC3339), window)
					}
				}
				holds, starts, off = h.notServingHolds(), len(started), offNow
				passStart = h.clk.Now()
			})
			if !rebuilt {
				h.dumpState("no rebuild")
				t.Fatalf("no Instance was rebuilt after its promoted pod died; the story did not run")
			}
			if !h.settledOn(revOnce, replicas) {
				h.dumpState("roll stalled")
				t.Fatalf("the roll did not land %s on every Instance after the rebuild served the window; last hold %+v", revOnce.Name, h.lastHold())
			}
		})
	}
}

// TestCrashAfterPromotion_RebuiltInstanceDiesAgainInsideTheWindow_NothingStarts
// pins the push whose rebuilt Instances keep dying under
// RecreateInstanceOnPodRestart: every rebuild is created inside the
// window after the failure the row recorded, so each is the set's
// comeback and none serves the roll before it dies again. Through the
// window after that failure no further Instance leaves the running
// revision: at most the budget, plus the one start admitted while the
// promoted pod still looked healthy, is off it, the running revision
// keeps serving on the rest, and a corrected revision lands everywhere.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before
func TestCrashAfterPromotion_RebuiltInstanceDiesAgainInsideTheWindow_NothingStarts(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		// offAllowed bounds the Instances off the running revision at any
		// pass: the budget under SurgeThenDrain, where no source leaves
		// rotation beside the promoted crash; one more under RecreatePod,
		// for the start admitted while the promoted pod still served.
		offAllowed int
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain, offAllowed: 1},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod, offAllowed: 2},
	}
	const replicas = int32(4)
	// No minReadySeconds: the stuck-pod grace alone is the window, long
	// enough that a rebuild serves its passes and dies inside it.
	const window = 300 * time.Second
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.replicas = replicas
			rebuild := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &rebuild
			h.crashAfterServed = 4
			h.stuckGrace = window
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revCrash := h.crashRevision(crashAfterServingImage)
			started := map[int32]struct{}{}
			var failedAt time.Time
			offAtCrash, startsAtCrash, rebuilt := 0, 0, false
			windowPassed := func() bool { return !failedAt.IsZero() && !h.clk.Now().Before(failedAt.Add(window)) }
			h.runWithInvariant(60, windowPassed, func() {
				h.rollStartsOn(crashAfterServingImage, revCrash, started)
				off := int(replicas) - h.instancesServingOn(goodImage)
				if off > tc.offAllowed {
					h.dumpState("roll past the allowance")
					t.Fatalf("%d Instances are off the running revision, allowance %d: the roll kept replacing Instances with a revision that keeps crashing", off, tc.offAllowed)
				}
				if len(h.rebuiltAfterFailure(revCrash)) > 0 {
					rebuilt = true
				}
				if failedAt.IsZero() {
					if at := h.firstFailureAt(revCrash); !at.IsZero() {
						failedAt, offAtCrash, startsAtCrash = at, off, len(started)
					}
					return
				}
				if windowPassed() {
					return
				}
				if off > offAtCrash {
					h.dumpState("roll continued inside the window")
					t.Fatalf("a further Instance left the running revision inside the window after a promoted Instance failed: %d off now, %d at the failure", off, offAtCrash)
				}
				if len(started) > startsAtCrash {
					h.dumpState("start inside the window")
					t.Fatalf("a start opened inside the window after a promoted Instance failed: %d Instances started, %d at the failure", len(started), startsAtCrash)
				}
			})
			if failedAt.IsZero() || !rebuilt {
				h.dumpState("no rebuild")
				t.Fatalf("no promoted Instance failed and was rebuilt; the story did not run")
			}
			if floor := int(replicas) - tc.offAllowed; h.instancesServingOn(goodImage) < floor {
				h.dumpState("floor")
				t.Fatalf("the running revision serves on %d Instances, floor %d", h.instancesServingOn(goodImage), floor)
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(150, func() bool { return h.settledOn(h.revFixed, replicas) }) {
				h.dumpState("corrected revision")
				t.Fatalf("the corrected revision did not land on every Instance")
			}
		})
	}
}

// TestCorrectedPushAfterAHeldCrash_Converges pins the push that corrects
// a revision the roll is holding on: the hold applies only to promoted
// sets of the revision being rolled, measured since their newest restart
// or rebuild, so a failure of a set on the superseded revision, whether
// the crash the policy rebuilt it for or the crash loop the escalation
// failed it for, never holds the new roll. An Instance promoted onto the
// corrected revision whose pods carry no restart is serving the moment
// it is Ready: under every strategy and restart policy, and whether the
// crashing pod stayed down or came back between its crashes, no pass
// reports a hold naming such an Instance, and the corrected revision
// lands on every Instance.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before
func TestCorrectedPushAfterAHeldCrash_Converges(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		policy   workloadtypes.RestartPolicy
		image    string
	}{
		{name: "SurgeThenDrain maxSurge 1, restart policy None, the pod stays down", strategy: workloadtypes.UpdateStrategySurgeThenDrain, policy: workloadtypes.RestartPolicyNone, image: crashAfterServingImage},
		{name: "SurgeThenDrain maxSurge 1, restart policy None, the pod comes back between crashes", strategy: workloadtypes.UpdateStrategySurgeThenDrain, policy: workloadtypes.RestartPolicyNone, image: flapAfterServingImage},
		{name: "RecreatePod maxUnavailable 1, restart policy None, the pod stays down", strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyNone, image: crashAfterServingImage},
		{name: "RecreatePod maxUnavailable 1, restart policy None, the pod comes back between crashes", strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyNone, image: flapAfterServingImage},
		{name: "SurgeThenDrain maxSurge 1, RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategySurgeThenDrain, policy: workloadtypes.RestartPolicyRecreateInstance, image: crashAfterServingImage},
		{name: "RecreatePod maxUnavailable 1, RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyRecreateInstance, image: crashAfterServingImage},
	}
	const replicas = int32(4)
	// No minReadySeconds: the stuck-pod grace alone is the window, long
	// enough that a hold misread onto the corrected revision would stall
	// its roll for the whole run, and that the crashing pod is escalated
	// while it is held.
	const window = 300 * time.Second
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.replicas = replicas
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			h.crashAfterServed = 4
			h.stuckGrace = window
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revCrash := h.pushRevision(tc.image)
			// The roll is holding once a promoted pod has crashed and either a
			// pass reported the hold or the policy has rebuilt the Instance;
			// the correction follows the crash loop, as an operator's does,
			// so every Instance the roll had promoted onto the crashing
			// revision has died on it before the corrected revision exists.
			held := func() bool {
				return (len(h.rebuiltAfterFailure(revCrash)) > 0 || (h.promotedPodCrashed(revCrash) && h.notServingHolds() > 0)) &&
					h.everyPromotedCrashed(revCrash)
			}
			if !h.run(60, held) {
				h.dumpState("no hold")
				t.Fatalf("the roll never held on the crashing revision; the story did not run")
			}
			if tc.policy == workloadtypes.RestartPolicyNone {
				// Under restart policy None the escalation is what records the
				// superseded set's failure, so the window passes before the
				// correction is pushed; the policy's rebuild recorded it at the
				// first crash, and the correction follows inside the window.
				h.run(12, func() bool { return false })
			}

			revCorrected := h.pushRevision(correctedImage)
			// A hold speaks for the state the pass read: only a hold reported
			// this pass that names an Instance already promoted onto the
			// corrected revision before the pass, with its pod Ready and no
			// restart on it, holds a fresh set; a set still coming up holds
			// as any start does. The failure record carries no revision, so
			// the roll places a failure by when it was recorded: one older
			// than the corrected revision is a superseded set's and never
			// holds; one recorded after the corrected revision existed is
			// read as the set's own, and holds for one window at most.
			holds := len(h.holds)
			promoted := map[int32]bool{}
			h.runWithInvariant(80, func() bool { return h.settledOn(revCorrected, replicas) }, func() {
				reported := len(h.holds) > holds
				holds = len(h.holds)
				hold := h.lastHold()
				if reported && hold.Target == revCorrected.Name {
					for _, s := range h.irStatuses() {
						if !promoted[s.Index] || !holdNamesInstance(hold, s.Index) {
							continue
						}
						if s.LastFailure != nil && s.LastFailure.Time.After(revCorrected.CreationTimestamp.Time) {
							continue
						}
						for _, pod := range h.podsOf(s.Index) {
							if _, restarted := workloadops.RunnerRestartedSinceReady(pod, s.ReadySince); restarted {
								continue
							}
							h.dumpState("corrected set held")
							t.Fatalf("Instance %d, promoted onto the corrected revision with no restart on its pod, is held by the roll: %q", s.Index, hold.Reason)
						}
					}
				}
				for _, s := range h.irStatuses() {
					ready := s.RunningRevision == revCorrected.Name && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil
					for _, pod := range h.podsOf(s.Index) {
						ready = ready && podConditionTrue(pod, corev1.PodReady)
					}
					promoted[s.Index] = ready && len(h.podsOf(s.Index)) > 0
				}
			})
			if !h.settledOn(revCorrected, replicas) {
				h.dumpState("corrected revision")
				t.Fatalf("the corrected revision did not land on every Instance; last hold %+v", h.lastHold())
			}
		})
	}
}

// TestCrashAfterPromotion_TheHoldIsReportedOnEveryPassWhileTheRollWaits
// pins that every wait says why: while the roll is held on account of a
// promoted set that is unproven or being rebuilt, every pass that
// reports an update verdict and admits no start reports the hold naming
// that set. Under RecreateInstanceOnPodRestart the policy's rebuild keeps
// an attempt open beside the held roll, and an attempt that merely polls
// is not forward progress: the hold stays reported through it. Under
// SurgeThenDrain the withheld drain is the reported hold.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before
func TestCrashAfterPromotion_TheHoldIsReportedOnEveryPassWhileTheRollWaits(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod},
	}
	const replicas = int32(4)
	// No minReadySeconds: the stuck-pod grace alone is the window, long
	// enough that the rebuilds cycle several times inside it.
	const window = 300 * time.Second
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.replicas = replicas
			rebuild := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &rebuild
			h.crashAfterServed = 4
			h.stuckGrace = window
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revCrash := h.crashRevision(crashAfterServingImage)
			started := map[int32]struct{}{}
			var failedAt time.Time
			verdicts, holds, starts, silent, named := h.holdVerdicts, len(h.holds), 0, 0, false
			windowPassed := func() bool { return !failedAt.IsZero() && !h.clk.Now().Before(failedAt.Add(window)) }
			h.runWithInvariant(60, windowPassed, func() {
				h.rollStartsOn(crashAfterServingImage, revCrash, started)
				reported, admitted := h.holdVerdicts > verdicts, len(started) > starts
				if len(h.holds) > holds {
					for _, s := range h.irStatuses() {
						if s.RunningRevision == revCrash.Name && holdNamesInstance(h.lastHold(), s.Index) {
							named = true
						}
					}
				}
				if !failedAt.IsZero() && !windowPassed() && reported && !admitted && len(h.holds) == holds {
					silent++
					h.dumpState("silent wait")
				}
				verdicts, holds, starts = h.holdVerdicts, len(h.holds), len(started)
				if failedAt.IsZero() {
					failedAt = h.firstFailureAt(revCrash)
				}
			})
			if failedAt.IsZero() {
				h.dumpState("no failure")
				t.Fatalf("no promoted Instance failed; the story did not run")
			}
			if !named {
				h.dumpState("hold")
				t.Fatalf("no pass reported a hold naming an Instance promoted onto %s", revCrash.Name)
			}
			if silent > 0 {
				t.Fatalf("%d pass(es) reported an update verdict with no hold while the roll was held and admitted no start; every wait says why", silent)
			}
		})
	}
}

// Node loss under a serving Instance. The kubelet under one of the
// Component's nodes stops: the node model freezes the pods on it, the
// node's Ready condition goes Unknown with a transition time, and the
// control plane withdraws PodReady from those pods while their own last
// report still says Ready. With the force-delete policy configured, the
// Instance must be rebuilt on other nodes once the node has been
// unreachable for the threshold and serve on its running revision, with
// no graceful delete ever issued on the dead node (no kubelet is there to
// honor one), and the pods the node held must be gone when its kubelet
// returns. The peer Instance on a live node stays in rotation throughout.
// Without the policy nothing is rebuilt: the Instance waits for its node.

func nodeLossStories() []nodeLossStory {
	return []nodeLossStory{
		{"single pod under None", false, workloadtypes.RestartPolicyNone},
		{"single pod under RecreateInstanceOnPodRestart", false, workloadtypes.RestartPolicyRecreateInstance},
		{"gang under RecreateInstanceOnPodRestart", true, workloadtypes.RestartPolicyRecreateInstance},
		{"gang under None", true, workloadtypes.RestartPolicyNone},
	}
}

// requirePeerInRotation is the per-step invariant of every node-loss
// story: Instance 1 keeps the very pods it had, each live, serving and
// PodReady, and its row is untouched.
func (h *recoveryHarness) requirePeerInRotation(peer map[string]bool, incarnation int64) {
	h.t.Helper()
	pods := h.podsOf(1)
	if len(pods) != len(peer) {
		h.dumpState("peer")
		h.t.Fatalf("peer Instance 1 has %d live pod(s), want its original %d", len(pods), len(peer))
	}
	for _, pod := range pods {
		if !peer[wedgeKey(pod)] {
			h.t.Fatalf("peer pod %s was replaced; the untouched Instance must keep its pods", pod.Name)
		}
		if !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
			h.t.Fatalf("peer pod %s left the rotation", pod.Name)
		}
	}
	if s := h.instance(1); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.Incarnation != incarnation {
		h.t.Fatalf("peer Instance 1 changed: %+v", s)
	}
}

// requireRebuiltSetNotReadAsRestarted fails when a pod of Instance idx
// reads as restarted against the row's ReadySince: the row keeps the
// ReadySince of the set it lost until the rebuilt set is promoted, and a
// pod created after that time is a new pod whose first start is no restart.
// Read this way, the rebuilt set would be drained and rebuilt once more.
func (h *recoveryHarness) requireRebuiltSetNotReadAsRestarted(idx int32) {
	h.t.Helper()
	s := h.instance(idx)
	if s == nil {
		return
	}
	for _, pod := range h.podsOf(idx) {
		if reason, restarted := workloadops.RunnerRestartedSinceReady(pod, s.ReadySince); restarted {
			h.dumpState("rebuilt set read as restarted")
			h.t.Fatalf("a pod of the rebuilt Instance %d reads as restarted against the ReadySince of the set it replaced: %s", idx, reason)
		}
	}
}

// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before
func TestNodeLoss_ServingInstanceIsRebuiltElsewhereUnderTheForceDeletePolicy(t *testing.T) {
	for _, story := range nodeLossStories() {
		t.Run(story.name, func(t *testing.T) {
			h := newNodeLossHarness(t, story, &workloadtypes.ForceDeletePolicy{
				NodeUnreachableThreshold: nodeLossThreshold,
				OverdueSlack:             nodeLossSlack,
			})
			peer := podIdentities(h.podsOf(1))
			peerIncarnation := h.instance(1).Incarnation
			before := h.instance(0).Incarnation
			invariant := func() {
				h.requirePeerInRotation(peer, peerIncarnation)
				h.requireNoGracefulDeleteOn(nodeLossLostNode)
				h.requireRebuiltSetNotReadAsRestarted(0)
			}

			h.failNode(nodeLossLostNode)
			failedAt := h.clk.Now()

			// The names are freed at the threshold: the pass that observes
			// the withdrawn Ready requeues no later than the evidence
			// boundary, and the pass at the boundary force-deletes.
			freed := func() bool { return h.sawEvent(workloadtypes.EventReasonPodForceDeleted) }
			if !h.runWithInvariant(10, freed, invariant) {
				h.dumpState("node down past the threshold")
				t.Fatalf("the pods on %s were never force-deleted after the node went silent under a configured policy", nodeLossLostNode)
			}
			if elapsed := h.clk.Now().Sub(failedAt); elapsed > nodeLossThreshold+recoveryStepFloor {
				t.Fatalf("stale pods freed %v after the node went silent, want within the %v threshold plus one pass", elapsed, nodeLossThreshold)
			}
			if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
				t.Fatalf("%d pod object(s) still bound to %s after the force delete", len(on), nodeLossLostNode)
			}

			if !h.runWithInvariant(40, func() bool { return h.servingElsewhere(nodeLossLostNode) }, invariant) {
				h.dumpState("rebuild off the dead node")
				t.Fatalf("Instance 0 never came back Ready and serving on another node while the kubelet of %s was down", nodeLossLostNode)
			}
			h.requirePodsRender(0, h.revV1, goodImage)
			if s := h.instance(0); story.policy == workloadtypes.RestartPolicyRecreateInstance && s.Incarnation <= before {
				t.Fatalf("RecreateInstanceOnPodRestart rebuilds the whole Instance under a bumped incarnation, got %d (was %d)", s.Incarnation, before)
			} else if story.policy == workloadtypes.RestartPolicyNone && s.Incarnation != before {
				t.Fatalf("policy None re-materializes the missing pod in place, got incarnation %d (was %d)", s.Incarnation, before)
			}

			// The kubelet returns: it finds nothing of this Component to run,
			// and the rebuilt Instance stays where it is.
			rebuilt := podIdentities(h.podsOf(0))
			h.recoverNode(nodeLossLostNode)
			for i := 0; i < 3; i++ {
				h.step()
				invariant()
			}
			if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
				t.Fatalf("%d stale pod object(s) on %s after its kubelet returned", len(on), nodeLossLostNode)
			}
			if !h.settledOn(h.revV1, 2) {
				h.dumpState("after the node returned")
				t.Fatalf("the Component did not stay settled on v1 after the node returned")
			}
			for _, pod := range h.podsOf(0) {
				if !rebuilt[wedgeKey(pod)] {
					t.Fatalf("pod %s of the rebuilt Instance was replaced again after the node returned", pod.Name)
				}
			}
		})
	}
}

// A serving pod whose Node object is deleted runs nowhere, and nothing in
// the control plane changes the pod to say so. The pass reads it as gone
// at once, with no force-delete policy: the published serving count drops
// on the pass that observes the deletion, the pod object is removed with
// grace zero, and the Instance is rebuilt on a live node by the path that
// answers a missing pod under its restart policy. The peer on a live node
// is untouched throughout.
//
// Cells: instance/Ready/pod.nodeLost[NodeGone]/before
func TestNodeLoss_PodsOnADeletedNodeAreFreedAtOnceWithoutAPolicy(t *testing.T) {
	for _, story := range nodeLossStories() {
		t.Run(story.name, func(t *testing.T) {
			h := newNodeLossHarness(t, story, nil)
			peer := podIdentities(h.podsOf(1))
			peerGeneration := h.instance(1).Incarnation
			before := h.instance(0).Incarnation
			invariant := func() {
				h.requirePeerInRotation(peer, peerGeneration)
				h.requireNoGracefulDeleteOn(nodeLossLostNode)
				h.requireRebuiltSetNotReadAsRestarted(0)
			}

			h.deleteNode(nodeLossLostNode)
			h.step()
			invariant()
			if !h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
				h.dumpState("first pass after the node was deleted")
				t.Fatalf("the pass that observes the deleted node must remove the pods bound to it")
			}
			if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
				t.Fatalf("%d pod object(s) still bound to %s after the pass", len(on), nodeLossLostNode)
			}
			if s := h.instance(0); s.ServingPodCount != 0 {
				t.Fatalf("Instance 0 still publishes %d serving pod(s) after its node was deleted; the loss is counted at once", s.ServingPodCount)
			}

			if !h.runWithInvariant(40, func() bool { return h.servingElsewhere(nodeLossLostNode) }, invariant) {
				h.dumpState("rebuild off the deleted node")
				t.Fatalf("Instance 0 never came back Ready and serving on another node after its node was deleted")
			}
			h.requirePodsRender(0, h.revV1, goodImage)
			if s := h.instance(0); story.policy == workloadtypes.RestartPolicyRecreateInstance && s.Incarnation <= before {
				t.Fatalf("RecreateInstanceOnPodRestart rebuilds the whole Instance under a new generation, got %d (was %d)", s.Incarnation, before)
			} else if story.policy == workloadtypes.RestartPolicyNone && s.Incarnation != before {
				t.Fatalf("policy None re-materializes the missing pod in place at the same generation, got %d (was %d)", s.Incarnation, before)
			}
			if !h.settledOn(h.revV1, 2) {
				h.dumpState("after the rebuild")
				t.Fatalf("the Component did not settle on v1 after the rebuild")
			}
		})
	}
}

// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before
func TestNodeLoss_WithoutTheForceDeletePolicyTheInstanceWaitsForItsNode(t *testing.T) {
	for _, story := range nodeLossStories() {
		t.Run(story.name, func(t *testing.T) {
			h := newNodeLossHarness(t, story, nil)
			peer := podIdentities(h.podsOf(1))
			peerIncarnation := h.instance(1).Incarnation
			stale := podIdentities(h.podsOf(0))
			before := h.instance(0).Incarnation

			h.failNode(nodeLossLostNode)
			failedAt := h.clk.Now()
			// Long past any threshold a policy would carry.
			for h.clk.Now().Sub(failedAt) < 10*nodeLossThreshold {
				h.step()
				h.requirePeerInRotation(peer, peerIncarnation)
				h.requireNoGracefulDeleteOn(nodeLossLostNode)
			}
			if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
				t.Fatalf("without a force-delete policy nothing may free or rebuild the Instance; events: %v", h.events)
			}
			if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.Incarnation != before {
				t.Fatalf("Instance 0 changed while parked on its dead node: %+v", s)
			}
			pods := h.podsOf(0)
			if len(pods) != len(stale) {
				t.Fatalf("Instance 0 has %d pod(s), want its original %d parked on the dead node", len(pods), len(stale))
			}
			for _, pod := range pods {
				if !stale[wedgeKey(pod)] {
					t.Fatalf("pod %s of the parked Instance was replaced", pod.Name)
				}
			}

			// The kubelet returns and reports the parked pods again: the
			// Instance is whole on the very pods it had.
			h.recoverNode(nodeLossLostNode)
			if !h.run(5, func() bool { return h.settledOn(h.revV1, 2) && h.servingPodsOf(0) == len(h.desired.Runners) }) {
				h.dumpState("after the node returned")
				t.Fatalf("the parked Instance did not resume serving once its kubelet returned")
			}
			for _, pod := range h.podsOf(0) {
				if !stale[wedgeKey(pod)] {
					t.Fatalf("pod %s was replaced after the node returned; the parked Instance keeps its pods", pod.Name)
				}
			}
			h.requirePeerInRotation(peer, peerIncarnation)
		})
	}
}

// servingPodsOf counts the live pods of Instance idx that are serving and
// PodReady.
func (h *recoveryHarness) servingPodsOf(idx int32) int {
	n := 0
	for _, pod := range h.podsOf(idx) {
		if podreadiness.IsServing(pod) && podConditionTrue(pod, corev1.PodReady) {
			n++
		}
	}
	return n
}

// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before
// TestNodeLoss_ForceDeleteRunsWhileAnotherRepairWaitsOnAdmission: four
// single-pod Instances on two nodes, the force-delete policy on. The
// apiserver cannot reach its pod admission webhook. Instance 0's runner
// exits, the policy rebuilds the set, the rebuilt pod's create is refused,
// and the repair waits on the webhook, owning every pass while it does.
// The node under Instances 1 and 3 then stops reporting. Their pods must
// be force-deleted at the node threshold whether or not Instance 0's
// repair waits, and once the webhook returns every Instance must serve
// off the lost node.
func TestNodeLoss_ForceDeleteRunsWhileAnotherRepairWaitsOnAdmission(t *testing.T) {
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = 4
	restart := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &restart
	h.podGrace = 30 * time.Second
	h.forceDelete = &workloadtypes.ForceDeletePolicy{
		NodeUnreachableThreshold: nodeLossThreshold,
		OverdueSlack:             nodeLossSlack,
	}
	h.recorder = record.NewFakeRecorder(256)
	// The node model places the pods in index order on the least-loaded
	// node, the earlier declared one on a tie: Instances 0 and 2 land on
	// the live node, Instances 1 and 3 on the one that will be lost.
	h.useNodes("node-live", nodeLossLostNode)
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 4) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1")
	}
	onLostNode := map[string]bool{}
	for _, pod := range h.podsOnNode(nodeLossLostNode) {
		onLostNode[pod.Name] = true
	}
	if len(onLostNode) != 2 || !onLostNode[h.podsOf(1)[0].Name] || !onLostNode[h.podsOf(3)[0].Name] {
		h.dumpState("placement")
		t.Fatalf("node model placed %v on %s, want the pods of Instances 1 and 3", onLostNode, nodeLossLostNode)
	}

	// The webhook goes away and Instance 0's runner exits: the policy
	// rebuilds the set, the rebuilt pod's create is refused, and the
	// repair waits on the webhook.
	h.admissionDown = true
	h.killRunnerOnce(h.podsOf(0)[0])
	waitingOnAdmission := func() bool {
		s := h.instance(0)
		return s != nil && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationRestart &&
			s.Operation.Waiting == workloadtypes.RejectionReasonAdmissionUnavailable
	}
	if !h.run(10, waitingOnAdmission) {
		h.dumpState("repair of Instance 0")
		t.Fatalf("Instance 0's repair never reached the admission wait")
	}

	// The node under Instances 1 and 3 stops reporting. The names are
	// freed at the threshold whatever Instance 0's repair is doing.
	h.failNode(nodeLossLostNode)
	failedAt := h.clk.Now()
	freed := func() bool { return len(h.podsOnNode(nodeLossLostNode)) == 0 }
	if !h.run(10, freed) {
		h.dumpState("node down past the threshold")
		t.Fatalf("the pods of Instances 1 and 3 on %s were never force-deleted while Instance 0's repair waited on the admission webhook", nodeLossLostNode)
	}
	if elapsed := h.clk.Now().Sub(failedAt); elapsed > nodeLossThreshold+recoveryStepFloor {
		t.Fatalf("stale pods freed %v after the node stopped reporting, want within the %v threshold plus one pass", elapsed, nodeLossThreshold)
	}
	if n := h.eventCount(workloadtypes.EventReasonPodForceDeleted); n != 2 {
		t.Fatalf("%d PodForceDeleted event(s), want one per pod on %s; events: %v", n, nodeLossLostNode, h.events)
	}
	if !waitingOnAdmission() {
		h.dumpState("after the force delete")
		t.Fatalf("Instance 0's repair should still wait on the admission webhook; the force delete of the other Instances' pods does not depend on it")
	}

	// The webhook returns: every Instance serves again, none on the lost
	// node.
	h.admissionDown = false
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 4) && h.servingPodsOf(1) == 1 && h.servingPodsOf(3) == 1 }) {
		h.dumpState("after the webhook returned")
		t.Fatalf("the Component did not settle on v1 with every Instance serving once the webhook returned")
	}
	if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
		t.Fatalf("%d pod(s) still bound to %s after the rebuild", len(on), nodeLossLostNode)
	}
}

// newWholeGangNodeLossHarness is the harness with two gang Instances
// converged on v1, the leader and the worker of Instance 0 both on
// node-a: the node model places Instance 0 while node-a is the only node,
// and Instance 1 on the nodes added after it, which the failure never
// touches.
func newWholeGangNodeLossHarness(t *testing.T, policy *workloadtypes.ForceDeletePolicy) *recoveryHarness {
	t.Helper()
	// The pods render the runner container, so the rebuilt gang is read
	// for restart evidence the way the restart pass and the roll read it.
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	restart := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &restart
	h.podGrace = 30 * time.Second
	h.forceDelete = policy
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes(nodeLossLostNode)
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1")
	}
	h.addNodes("node-b", "node-c")
	h.replicas = 2
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("scale to two")
		t.Fatalf("the second Instance never converged on v1")
	}
	on := h.podsOnNode(nodeLossLostNode)
	if len(on) != len(h.desired.Runners) {
		h.dumpState("placement")
		t.Fatalf("node model placed %d pod(s) on %s, want the whole gang of Instance 0", len(on), nodeLossLostNode)
	}
	for _, pod := range on {
		if !strings.Contains(pod.Name, "-engine-0-") {
			h.dumpState("placement")
			t.Fatalf("pod %s sits on %s, want only Instance 0 there", pod.Name, nodeLossLostNode)
		}
	}
	return h
}

// runAllowingPassErrors is runWithInvariant for a story in which a pass
// may fail: each pass error is collected for the caller instead of ending
// the test, as the controller's backoff would only run the pass again.
func (h *recoveryHarness) runAllowingPassErrors(max int, pred func() bool, inv func()) (bool, []error) {
	h.t.Helper()
	var errs []error
	for i := 0; i < max; i++ {
		inv()
		if pred() {
			return true, errs
		}
		if _, err := h.stepResult(); err != nil {
			errs = append(errs, err)
		}
	}
	inv()
	return pred(), errs
}

// The whole gang on the node that stops. The sweep reads the gang as one
// set: every member is freed on the pass that frees the first, whatever
// the audit ledger answers for one of them, so no repair ever opens on a
// half-swept gang and no graceful delete is issued on the dead node. The
// ledger is one object per owner: a write that loses the race to another
// Component's pass is retried, and one refused past the retries fails the
// pass only after the whole set is freed.
//
// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before, instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestNodeLoss_WholeGangOnTheDeadNodeIsRebuiltElsewhere(t *testing.T) {
	policy := &workloadtypes.ForceDeletePolicy{
		NodeUnreachableThreshold: nodeLossThreshold,
		OverdueSlack:             nodeLossSlack,
	}
	for _, tc := range []struct {
		name          string
		auditRefusals int
		failedPasses  int
	}{
		{name: "both members freed in one pass"},
		{name: "one refused audit write is retried", auditRefusals: 1},
		{name: "an audit write refused past the retries fails the pass after the whole set is freed", auditRefusals: 6, failedPasses: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newWholeGangNodeLossHarness(t, policy)
			peer := podIdentities(h.podsOf(1))
			peerIncarnation := h.instance(1).Incarnation
			before := h.instance(0).Incarnation
			invariant := func() {
				h.requirePeerInRotation(peer, peerIncarnation)
				h.requireNoGracefulDeleteOn(nodeLossLostNode)
				h.requireRebuiltSetNotReadAsRestarted(0)
				if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
					if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
						t.Fatalf("the sweep freed part of the gang and left %d pod(s) on %s", len(on), nodeLossLostNode)
					}
				}
			}

			h.failNode(nodeLossLostNode)
			failedAt := h.clk.Now()
			h.auditWriteRefusals = tc.auditRefusals

			freed := func() bool { return len(h.podsOnNode(nodeLossLostNode)) == 0 }
			ok, errs := h.runAllowingPassErrors(10, freed, invariant)
			if !ok {
				h.dumpState("node down past the threshold")
				t.Fatalf("the gang on %s was never force-deleted after the node went silent under a configured policy", nodeLossLostNode)
			}
			if len(errs) != tc.failedPasses {
				t.Fatalf("%d pass(es) failed, want %d: %v", len(errs), tc.failedPasses, errs)
			}
			if elapsed := h.clk.Now().Sub(failedAt); elapsed > nodeLossThreshold+recoveryStepFloor {
				t.Fatalf("stale pods freed %v after the node went silent, want within the %v threshold plus one pass", elapsed, nodeLossThreshold)
			}

			if !h.runWithInvariant(40, func() bool { return h.servingElsewhere(nodeLossLostNode) }, invariant) {
				h.dumpState("rebuild off the dead node")
				t.Fatalf("Instance 0 never came back Ready and serving on other nodes while the kubelet of %s was down", nodeLossLostNode)
			}
			h.requirePodsRender(0, h.revV1, goodImage)
			if s := h.instance(0); s.Incarnation <= before {
				t.Fatalf("RecreateInstanceOnPodRestart rebuilds the whole gang under a bumped incarnation, got %d (was %d)", s.Incarnation, before)
			}

			rebuilt := podIdentities(h.podsOf(0))
			h.recoverNode(nodeLossLostNode)
			for i := 0; i < 3; i++ {
				h.step()
				invariant()
			}
			if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
				t.Fatalf("%d stale pod object(s) on %s after its kubelet returned", len(on), nodeLossLostNode)
			}
			if !h.settledOn(h.revV1, 2) {
				h.dumpState("after the node returned")
				t.Fatalf("the Component did not stay settled on v1 after the node returned")
			}
			for _, pod := range h.podsOf(0) {
				if !rebuilt[wedgeKey(pod)] {
					t.Fatalf("pod %s of the rebuilt Instance was replaced again after the node returned", pod.Name)
				}
			}
		})
	}
}

// TestScaleDown_RemovesTheInstanceThatServesNothingFirst: four Instances
// at rest, and a pod of Instance 0 leaves rotation while its row stays
// Ready — its readiness probe fails, or it crash-loops under restart policy
// None with a stuck-pod grace no pass reaches. A scale-down by one removes
// Instance 0, not the healthy Instance 3; a scale-down by two removes
// Instance 0 and then Instance 3. The survivors keep the pods they had,
// nothing is rebuilt, and the rows settle at the new count. Single pod,
// and gang where the leader is the pod that leaves rotation.
//
// Cells: instance/Ready/spec.replicasDown/before
func TestScaleDown_RemovesTheInstanceThatServesNothingFirst(t *testing.T) {
	shapes := []struct {
		name     string
		multiPod bool
		runner   string
	}{
		{"single pod", false, ""},
		{"gang leader", true, "leader"},
	}
	faults := []struct {
		name  string
		apply func(h *recoveryHarness, runner string)
	}{
		{"readiness probe fails", func(h *recoveryHarness, runner string) { h.failReadiness(0, runner) }},
		{"crash-loops under policy None", func(h *recoveryHarness, runner string) { h.crashPod(0, runner, crashStartImage) }},
	}
	reductions := []struct {
		name    string
		down    int32
		removed []int32
		kept    []int32
	}{
		{"down by one", 1, []int32{0}, []int32{1, 2, 3}},
		{"down by two", 2, []int32{0, 3}, []int32{1, 2}},
	}
	for _, shape := range shapes {
		for _, fault := range faults {
			for _, reduction := range reductions {
				t.Run(shape.name+"/"+fault.name+"/"+reduction.name, func(t *testing.T) {
					h := newRecoveryHarness(t, shape.multiPod)
					h.atomicStatus = true
					h.replicas = 4
					none := workloadtypes.RestartPolicyNone
					h.lifecycle.RestartPolicy = &none
					// The stuck-pod grace outlasts the story: the controller is woken
					// by the kubelet's back-off ticks, not by the grace end, so a
					// crash-looping pod opens no repair.
					h.stuckGrace = 24 * time.Hour
					h.setTarget(h.revV1, goodImage)
					if !h.run(40, func() bool { return h.settledOn(h.revV1, 4) }) {
						h.dumpState("initial create")
						t.Fatalf("four instances never settled on v1")
					}
					before := map[int32]string{}
					for _, idx := range reduction.kept {
						before[idx] = h.instanceIdentity(idx)
					}

					fault.apply(h, shape.runner)
					res, err := h.pass()
					if err != nil {
						t.Fatalf("Reconcile: %v", err)
					}
					h.clk.Step(h.sleepAfter(res, kubeletBackOff))
					row := h.instance(0)
					if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil ||
						row.PodCount == 0 || row.ServingPodCount >= row.PodCount {
						h.dumpState("after the fault")
						t.Fatalf("instance 0 after the fault = %+v, want a Ready row with a pod out of rotation", row)
					}
					if n := len(h.irStatuses()); n != 4 {
						t.Fatalf("rows after the fault = %d, want 4", n)
					}

					h.replicas = 4 - reduction.down
					h.setTarget(h.revV1, goodImage)
					atRest := func() bool {
						rows := h.irStatuses()
						if int32(len(rows)) != h.replicas {
							return false
						}
						for _, row := range rows {
							if row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
								return false
							}
						}
						return len(h.livePods()) == int(h.replicas)*len(h.desired.Runners)
					}
					if !h.runOnWakeUps(40, kubeletBackOff, atRest) {
						h.dumpState("scale-down")
						t.Fatalf("the component never came to rest at %d instances", h.replicas)
					}
					requireRemovedAndKept := func() {
						t.Helper()
						for _, idx := range reduction.removed {
							if h.instance(idx) != nil || len(h.podsOf(idx)) != 0 {
								h.dumpState("scale-down")
								t.Fatalf("instance %d serves nothing, or is the highest healthy index, and should have left; row=%+v pods=%d",
									idx, h.instance(idx), len(h.podsOf(idx)))
							}
						}
						for _, idx := range reduction.kept {
							if got := h.instanceIdentity(idx); got != before[idx] {
								h.dumpState("scale-down")
								t.Fatalf("instance %d should have kept its pods:\n got %q\nwant %q", idx, got, before[idx])
							}
						}
						if !h.settledOn(h.revV1, h.replicas) {
							h.dumpState("scale-down")
							t.Fatalf("the component is not settled on v1 at %d instances", h.replicas)
						}
					}
					requireRemovedAndKept()
					for i := 0; i < 4; i++ {
						h.step()
						requireRemovedAndKept()
					}
				})
			}
		}
	}
}

// TestScaleDown_RemovesTheInstanceOnACordonedNodeFirst: four healthy
// Instances, every pod on a node of its own, and the node under one pod
// of Instance 1 is cordoned. A scale-down by one removes Instance 1, not
// the highest index; a scale-down by two removes Instance 1 and then the
// highest index. The survivors keep the pods they had, nothing lands on
// the cordoned node, and the rows settle at the new count. Single pod,
// and gang where only the worker sits on the cordoned node.
//
// Cells: instance/Ready/spec.replicasDown/before
func TestScaleDown_RemovesTheInstanceOnACordonedNodeFirst(t *testing.T) {
	shapes := []struct {
		name     string
		multiPod bool
		runner   string
	}{
		{"single pod", false, "default"},
		{"gang worker", true, "worker"},
	}
	reductions := []struct {
		name    string
		down    int32
		removed []int32
		kept    []int32
	}{
		{"down by one", 1, []int32{1}, []int32{0, 2, 3}},
		{"down by two", 2, []int32{1, 3}, []int32{0, 2}},
	}
	for _, shape := range shapes {
		for _, reduction := range reductions {
			t.Run(shape.name+"/"+reduction.name, func(t *testing.T) {
				h := newRecoveryHarness(t, shape.multiPod)
				h.atomicStatus = true
				h.replicas = 4
				h.useNodes("node-a", "node-b", "node-c", "node-d", "node-e", "node-f", "node-g", "node-h")
				h.setTarget(h.revV1, goodImage)
				if !h.run(40, func() bool { return h.settledOn(h.revV1, 4) }) {
					h.dumpState("initial create")
					t.Fatalf("four instances never settled on v1")
				}
				cordoned := ""
				for _, pod := range h.podsOf(1) {
					if pod.Labels[query.LabelRunner] == shape.runner {
						cordoned = pod.Spec.NodeName
					}
				}
				if cordoned == "" || len(h.podsOnNode(cordoned)) != 1 {
					h.dumpState("placement")
					t.Fatalf("story shape: the %s pod of Instance 1 needs a node of its own, got %q", shape.runner, cordoned)
				}
				before := map[int32]string{}
				for _, idx := range reduction.kept {
					before[idx] = h.instanceIdentity(idx)
				}

				h.cordonNode(cordoned)
				h.replicas = 4 - reduction.down
				h.setTarget(h.revV1, goodImage)
				atRest := func() bool {
					rows := h.irStatuses()
					if int32(len(rows)) != h.replicas {
						return false
					}
					for _, row := range rows {
						if row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
							return false
						}
					}
					return len(h.livePods()) == int(h.replicas)*len(h.desired.Runners)
				}
				if !h.run(40, atRest) {
					h.dumpState("scale-down")
					t.Fatalf("the component never came to rest at %d instances", h.replicas)
				}
				for _, idx := range reduction.removed {
					if h.instance(idx) != nil || len(h.podsOf(idx)) != 0 {
						h.dumpState("scale-down")
						t.Fatalf("instance %d should have left; row=%+v pods=%d", idx, h.instance(idx), len(h.podsOf(idx)))
					}
				}
				for _, idx := range reduction.kept {
					if got := h.instanceIdentity(idx); got != before[idx] {
						h.dumpState("scale-down")
						t.Fatalf("instance %d should have kept its pods:\n got %q\nwant %q", idx, got, before[idx])
					}
				}
				if on := h.podsOnNode(cordoned); len(on) != 0 {
					h.dumpState("scale-down")
					t.Fatalf("%d pod(s) still on the cordoned node %s", len(on), cordoned)
				}
				if !h.settledOn(h.revV1, h.replicas) {
					h.dumpState("scale-down")
					t.Fatalf("the component is not settled on v1 at %d instances", h.replicas)
				}
			})
		}
	}
}

// TestNodeLoss_ServingFollowsThePodReadyCondition: the kubelet under a
// serving Instance stops. The node lifecycle controller sets the pod's
// Ready condition False, while the container statuses and the serving
// gate, last written by that kubelet and by this controller, keep their
// values. On the next pass the Instance stops counting as serving: its
// serving count drops, the Component's serving replicas drop, its peers
// are untouched, and nothing is rebuilt, because no restart policy frees
// the names a dead node holds without a force-delete policy. Single pod
// and gang, under both restart policies. A gang whose worker is on the
// dead node still counts the members that serve; a gang whose leader is
// on it serves nothing, whatever its workers read, and publishes no
// serving pod at all.
//
// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before
func TestNodeLoss_ServingFollowsThePodReadyCondition(t *testing.T) {
	recreate := workloadtypes.RestartPolicyRecreateInstance
	none := workloadtypes.RestartPolicyNone
	cases := []struct {
		name     string
		multiPod bool
		runner   string
		policy   workloadtypes.RestartPolicy
		// servesNothing: the lost pod is the Instance's routable one, so the
		// Instance publishes no serving pod however many members still serve.
		servesNothing bool
	}{
		{"single pod under policy None", false, "", none, true},
		{"single pod under RecreateInstanceOnPodRestart", false, "", recreate, true},
		{"gang worker under policy None", true, "worker", none, false},
		{"gang leader under RecreateInstanceOnPodRestart", true, "leader", recreate, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarness(t, tc.multiPod)
			h.replicas = 2
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			h.setTarget(h.revV1, goodImage)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
				h.dumpState("initial create")
				t.Fatalf("two instances never settled on v1")
			}
			perInstance := int32(len(h.desired.Runners))
			rows, counters := h.publication()
			for _, row := range rows {
				if row.ServingPodCount != perInstance {
					t.Fatalf("instance %d serves %d of %d pods before the fault", row.Index, row.ServingPodCount, perInstance)
				}
			}
			if counters.ServingReplicas != 2 {
				t.Fatalf("serving replicas before the fault = %d, want 2", counters.ServingReplicas)
			}
			pods := h.podSetSignature()
			incarnation := h.instance(0).Incarnation

			h.loseNodeUnder(0, tc.runner)
			h.step()

			wantServing := perInstance - 1
			if tc.servesNothing {
				wantServing = 0
			}
			requireServingDropped := func() {
				t.Helper()
				rows, counters := h.publication()
				if got := h.publishedRow(rows, 0).ServingPodCount; got != wantServing {
					t.Fatalf("instance 0 serving pods = %d, want %d: the pod the control plane marked not Ready still counts as serving", got, wantServing)
				}
				if got := h.publishedRow(rows, 1).ServingPodCount; got != perInstance {
					t.Fatalf("instance 1 serving pods = %d, want %d: the peer is untouched by the lost node", got, perInstance)
				}
				if counters.ServingReplicas != 1 {
					t.Fatalf("serving replicas = %d, want 1", counters.ServingReplicas)
				}
			}
			requireNothingRebuilt := func() {
				t.Helper()
				for _, s := range h.irStatuses() {
					if s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
						h.dumpState("after the node loss")
						t.Fatalf("instance %d: phase=%s op=%+v, want Ready with no operation", s.Index, s.Phase, s.Operation)
					}
				}
				if got := h.instance(0).Incarnation; got != incarnation {
					t.Fatalf("instance 0 incarnation = %d, want %d: nothing frees a dead node's pods without a force-delete policy", got, incarnation)
				}
				if got := h.podSetSignature(); got != pods {
					t.Fatalf("pod set changed:\n got %s\nwant %s", got, pods)
				}
			}
			for _, pod := range h.podsOf(0) {
				if !h.kubeletGone[pod.Name] {
					continue
				}
				if !podConditionTrue(pod, corev1.ContainersReady) || !podreadiness.IsServing(pod) || podConditionTrue(pod, corev1.PodReady) {
					t.Fatalf("pod %s: ContainersReady=%v serving=%v Ready=%v, want the kubelet's and the controller's last writes under a revoked Ready",
						pod.Name, podConditionTrue(pod, corev1.ContainersReady), podreadiness.IsServing(pod), podConditionTrue(pod, corev1.PodReady))
				}
			}
			requireServingDropped()
			requireNothingRebuilt()
			for i := 0; i < 6; i++ {
				h.step()
				requireServingDropped()
				requireNothingRebuilt()
			}
		})
	}
}

// restartEvents counts the RestartTriggered events the harness has
// recorded so far.
func (h *recoveryHarness) restartEvents() int {
	n := 0
	for _, e := range h.events {
		if strings.Contains(e, string(workloadtypes.EventReasonRestartTriggered)) {
			n++
		}
	}
	return n
}

// A freeze that lands before a crash loop opens no repair, and lifting
// the freeze is what opens it: the pass after the lift reads the same
// crash evidence the frozen passes declined, records the repair's event
// and rebuilds the Instance at its running revision. The pod's own
// kubelet evidence dates the wedge, so no fresh pod change is needed for
// the repair to open once the freeze is gone. Single pod under
// RestartPolicy None, the policy whose only repair is the crash-loop one.
//
// Cells: instance/Ready/spec.pauseFreeze/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/spec.unpause/boundary@T-ready-crashloop-restart
func TestPauseFreeze_LiftedOverACrashLoop_OpensTheRepairAtOnce(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(64)
	h.driveToReadyOnV1()
	beforeIncarnation := h.instance(0).Incarnation
	crashed := h.podsOf(0)[0].UID

	h.desired.Paused, h.desired.PauseFreeze = true, true
	h.crashPod(0, "", crashStartImage)
	// The frozen passes outlive the stuck-pod grace, so the wedge is one
	// the restart pass would act on and the freeze is all that withholds it.
	for i := 0; i < 4; i++ {
		h.step()
	}
	if h.restartEvents() != 0 {
		t.Fatalf("a frozen pass opened a repair: events = %v", h.events)
	}
	if pods := h.podsOf(0); len(pods) != 1 || pods[0].UID != crashed {
		t.Fatalf("the frozen passes touched the crash-looping pod: %d live pod(s)", len(pods))
	}
	if s := h.instance(0); s == nil || s.Operation != nil || s.Incarnation != beforeIncarnation {
		t.Fatalf("the frozen passes changed the row: %+v", s)
	}

	h.desired.Paused, h.desired.PauseFreeze = false, false
	h.step()
	if h.restartEvents() != 1 {
		t.Fatalf("the first pass after the lift recorded %d RestartTriggered event(s), want 1; events = %v", h.restartEvents(), h.events)
	}
	if !h.run(20, func() bool { return h.repairedAbove(0, beforeIncarnation) }) {
		h.dumpState("after the lift")
		t.Fatalf("the repair the lift opened never rebuilt the Instance to Ready")
	}
	if s := h.instance(0); s.RunningRevision != h.revV1.Name {
		t.Fatalf("repaired row records %q, want the running revision %s", s.RunningRevision, h.revV1.Name)
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	if h.restartEvents() != 1 {
		t.Fatalf("the Instance was repaired %d times, want once; events = %v", h.restartEvents(), h.events)
	}
}

// A freeze that lands on a gang whose Restart is already open does not
// strand the gang: the open repair runs on under the freeze until the
// gang is rebuilt, Ready and serving at its running revision, and lifting
// the freeze afterwards changes nothing — no second repair, the same
// incarnation.
//
// Cells: instance/Restart/Drain/spec.pauseFreeze/before, instance/Restart/Drain/spec.unpause/before
func TestPauseFreeze_LandsOnAnOpenGangRestart_TheRepairFinishesUnderIt(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.recorder = record.NewFakeRecorder(64)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	h.driveToReadyOnV1()
	beforeIncarnation := h.instance(0).Incarnation

	h.loseRunner(0, "worker")
	if !h.run(5, h.repairInFlight) {
		h.dumpState("after the loss")
		t.Fatalf("the lost member opened no repair")
	}
	h.desired.Paused, h.desired.PauseFreeze = true, true
	if !h.run(20, func() bool { return h.repairedAbove(0, beforeIncarnation) }) {
		h.dumpState("frozen with the repair open")
		t.Fatalf("the repair that was open when the freeze landed never finished under it")
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	repairedIncarnation := h.instance(0).Incarnation
	if h.restartEvents() != 1 {
		t.Fatalf("%d RestartTriggered event(s) under the freeze, want the one that was open; events = %v", h.restartEvents(), h.events)
	}

	h.desired.Paused, h.desired.PauseFreeze = false, false
	h.settle(4)
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.Incarnation != repairedIncarnation {
		t.Fatalf("the lift moved the repaired gang: %+v", s)
	}
	if !h.settledOn(h.revV1, 1) {
		h.dumpState("after the lift")
		t.Fatalf("the gang did not stay settled on its running revision after the lift")
	}
	if h.restartEvents() != 1 {
		t.Fatalf("the lift opened another repair; events = %v", h.events)
	}
}

// A pause that lands on a gang whose Restart is open, with a fix pushed
// during the hold: the repair finishes under the pause at the revision
// the gang was running, the pushed revision reaches no pod until the
// unpause, and the unpause rolls the repaired gang to the fix with no
// second repair of the revision it was running.
//
// Cells: instance/Restart/Drain/spec.pauseTrue/before, instance/Restart/Drain/spec.revision/before, instance/Ready/spec.unpause/boundary@T-ready-surge
func TestPause_LandsOnAnOpenGangRestart_APushDuringTheHoldRollsItAfterTheUnpause(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.recorder = record.NewFakeRecorder(64)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	one := intstr.FromInt32(1)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &one, MaxUnavailable: &one},
	}
	h.driveToReadyOnV1()
	beforeIncarnation := h.instance(0).Incarnation

	h.loseRunner(0, "worker")
	if !h.run(5, h.repairInFlight) {
		h.dumpState("after the loss")
		t.Fatalf("the lost member opened no repair")
	}
	h.desired.Paused = true
	h.setTarget(h.revFixed, fixedImage)
	h.desired.Paused = true
	if !h.run(20, func() bool { return h.repairedAbove(0, beforeIncarnation) }) {
		h.dumpState("paused with the repair open and the fix pushed")
		t.Fatalf("the repair that was open when the pause landed never finished under it")
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	h.settle(3)
	if h.livePodOnImage(fixedImage) {
		t.Fatalf("the fix pushed under the pause reached a pod before the unpause")
	}
	if h.restartEvents() != 1 {
		t.Fatalf("%d RestartTriggered event(s) under the pause, want the one that was open; events = %v", h.restartEvents(), h.events)
	}

	h.desired.Paused = false
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, 1) }) {
		h.dumpState("after the unpause")
		t.Fatalf("the unpause did not roll the repaired gang to the pushed revision")
	}
	if h.restartEvents() != 1 {
		t.Fatalf("the roll after the unpause repaired the gang again; events = %v", h.events)
	}
}

// A pod the scheduler preempts on a settled Component comes back, and the
// row says why for as long as the pod cannot be placed. The row leaves
// Ready in the pass that observes the loss; the replacement is created as
// soon as the name is free, under restart policy None as under
// RecreateInstanceOnPodRestart; while the cluster has no room the row
// carries the Unschedulable wait, keeps the preempted runner's exit record
// when the kubelet reported it, and reads Failed at no point inside the
// configured grace; the Instance the
// scheduler did not take keeps serving on the pod it had; once the room
// is back the pod that waited is placed and the row returns Ready with no
// operation open. Every Component runs the same loop, so the story runs
// for the engine, the decoder and the router, with the kubelet publishing
// the stopped pod as Succeeded first and with the pod gone at once.
//
// Cells: instance/Ready/pod.phaseTerminal[Succeeded]/before, instance/Ready/pod.deleted[source]/before, instance/Create/CreatePods/pod.unschedulable[source]/before, instance/Restart/Drain/pod.unschedulable[source]/before
func TestPreemptedPod_ReturnsAndSaysWhyUntilPlaced(t *testing.T) {
	const noRoom = "0/3 nodes are available: 1 node(s) had untolerated taint(s), 2 Insufficient cpu."
	components := []workloadtypes.ComponentType{workloadtypes.ComponentEngine, workloadtypes.ComponentDecoder, workloadtypes.ComponentRouter}
	stories := []struct {
		name         string
		policy       workloadtypes.RestartPolicy
		stoppedFirst bool
	}{
		{"policy None, the kubelet reports the stopped pod first", workloadtypes.RestartPolicyNone, true},
		{"policy None, the pod is gone at once", workloadtypes.RestartPolicyNone, false},
		{"RecreateInstanceOnPodRestart, the kubelet reports the stopped pod first", workloadtypes.RestartPolicyRecreateInstance, true},
		{"RecreateInstanceOnPodRestart, the pod is gone at once", workloadtypes.RestartPolicyRecreateInstance, false},
	}
	for _, component := range components {
		for _, story := range stories {
			t.Run(string(component)+"/"+story.name, func(t *testing.T) {
				h := newComponentRecoveryHarness(t, false, "main", component)
				h.recorder = record.NewFakeRecorder(64)
				h.replicas = 2
				policy := story.policy
				h.lifecycle.RestartPolicy = &policy
				h.unschedulableGrace = 15 * time.Minute
				if story.stoppedFirst {
					h.podGrace = 30 * time.Second
				}
				h.setTarget(h.revV1, goodImage)
				if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
					h.dumpState("initial create")
					t.Fatalf("the Component never settled on v1")
				}
				victim, sibling := h.podOf(0, ""), h.podOf(1, "")
				untouched := func() {
					if s := h.instance(0); s != nil && s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState("failed inside the grace")
						t.Fatalf("the Instance read Failed while the scheduler's wait was inside the grace: %+v", s.LastFailure)
					}
					if s := h.instance(1); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
						t.Fatalf("the Instance the scheduler did not take left Ready: %+v", s)
					}
					if pods := h.podsOf(1); len(pods) != 1 || pods[0].UID != sibling.UID {
						t.Fatalf("the pod of the Instance the scheduler did not take was replaced")
					}
				}

				h.holdPlacement(noRoom)
				h.preempt(0, "")
				h.step()
				// The loss is owned by the Create pass under None and by the restart
				// pass under RecreateInstanceOnPodRestart, and the row says so in
				// the pass that observed it.
				wantPhase := workloadtypes.InstancePhaseCreating
				if story.policy == workloadtypes.RestartPolicyRecreateInstance {
					wantPhase = workloadtypes.InstancePhaseRestarting
				}
				if s := h.instance(0); s == nil || s.Phase != wantPhase {
					h.dumpState("after the loss")
					t.Fatalf("the row reads %+v after the pass that observed its pod taken, want phase %s", s, wantPhase)
				}
				replaced := func() bool {
					pods := h.podsOf(0)
					return len(pods) == 1 && pods[0].UID != victim.UID
				}
				if !h.runWithInvariant(3, replaced, untouched) {
					h.dumpState("waiting for the replacement")
					t.Fatalf("no replacement pod was created within three passes of the loss")
				}
				replacement := h.podOf(0, "")
				if replacement.Name != victim.Name {
					t.Fatalf("the replacement is %s, want the stable name %s", replacement.Name, victim.Name)
				}

				h.step()
				s := h.instance(0)
				if s == nil || s.Operation == nil || s.Operation.Waiting != workloadtypes.WaitingReasonUnschedulable {
					h.dumpState("after the scheduler's verdict")
					t.Fatalf("the row does not report the Unschedulable wait after the pass that read the scheduler's verdict: %+v", s)
				}
				// The record names the held pod. A row that remembered the
				// preempted runner's exit keeps that record through the wait,
				// because the retry schedule reads it to count the rebuilt
				// set's death; a row with no such record takes the scheduler's
				// reading.
				if s.LastFailure == nil || s.LastFailure.PodName != replacement.Name {
					t.Fatalf("the row's record does not name the held pod: %+v", s.LastFailure)
				}
				if story.stoppedFirst && s.LastFailure.ContainerName == "" {
					t.Fatalf("the preempted runner's exit record left the row behind the scheduler's wait: %+v", s.LastFailure)
				}
				if s.LastFailure.ContainerName == "" && (s.LastFailure.Reason != workloadtypes.WaitingReasonUnschedulable || s.LastFailure.Message != noRoom) {
					t.Fatalf("a row with no exit record does not carry the scheduler's message: %+v", s.LastFailure)
				}
				h.runWithInvariant(6, func() bool { return false }, func() {
					untouched()
					if s := h.instance(0); s == nil || s.Operation == nil || s.Operation.Waiting != workloadtypes.WaitingReasonUnschedulable {
						t.Fatalf("the wait left the row while the cluster still had no room: %+v", s)
					}
				})

				h.releasePlacement()
				if !h.runWithInvariant(10, func() bool { return h.settledOn(h.revV1, 2) }, untouched) {
					h.dumpState("after the room came back")
					t.Fatalf("the Instance did not return Ready once its pod could be placed")
				}
				if pods := h.podsOf(0); len(pods) != 1 || pods[0].UID != replacement.UID {
					t.Fatalf("the pod that was placed is not the one that waited")
				}
				wantRepairs := 0
				if story.policy == workloadtypes.RestartPolicyRecreateInstance {
					wantRepairs = 1
				}
				if h.restartEvents() != wantRepairs {
					t.Fatalf("%d repair(s) opened, want %d; events = %v", h.restartEvents(), wantRepairs, h.events)
				}
				// Under None the story must have driven the reading it names: the
				// Create pass recycles a stopped pod still occupying its name and
				// rebuilds a name with no pod behind it without one. A repair
				// drains the pod set itself and announces no recycle.
				if story.policy == workloadtypes.RestartPolicyNone &&
					h.sawEvent(workloadtypes.EventReasonTerminalPodRecycled) != story.stoppedFirst {
					t.Fatalf("terminal-pod recycle seen = %v, want %v; events = %v",
						!story.stoppedFirst, story.stoppedFirst, h.events)
				}
			})
		}
	}
}

// A steady prefill-decode service loses one pod to the scheduler, as a
// cluster delivers the loss: the DisruptionTarget condition lands, the
// pod is deleted under its grace and is still shutting down when the
// controller first looks, the kubelet then reports it Succeeded, then
// the object is gone. No rollout is in flight. Within a few passes the
// Instance that lost its pod has a replacement under the stable name;
// the scheduler refuses it and the row carries the Unschedulable wait
// beside the record of the preempted runner's exit, reading Failed at no
// point inside the grace; every other Instance keeps serving on the pod
// it had. Once
// the room is back the Instance returns Ready on the pod that waited. A
// second preemption that takes another Instance as soon as the first is
// back runs the same loop and finds the first still serving throughout.
// The engine and the decoder run four Instances under both restart
// policies, the router two under the default, all under the service's
// own SurgeThenDrain budget of one surge and no unavailability.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Ready/pod.phaseTerminal[Succeeded]/before, instance/Create/CreatePods/pod.unschedulable[source]/before, instance/Restart/Drain/pod.unschedulable[source]/before
func TestPreemptedPod_SteadyPDService_RebuildsAndSaysWhy(t *testing.T) {
	const noRoom = "0/3 nodes are available: 3 node(s) had untolerated taint(s). no new claims to deallocate"
	none, recreate := workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance
	cases := []struct {
		name      string
		component workloadtypes.ComponentType
		replicas  int32
		policy    *workloadtypes.RestartPolicy
		// cacheLag makes the pass after each loss open on the informer's
		// stale list, which still shows the taken pod.
		cacheLag bool
	}{
		{"engine x4 policy None", workloadtypes.ComponentEngine, 4, &none, false},
		{"engine x4 RecreateInstanceOnPodRestart", workloadtypes.ComponentEngine, 4, &recreate, false},
		{"decoder x4 policy None", workloadtypes.ComponentDecoder, 4, &none, false},
		{"decoder x4 RecreateInstanceOnPodRestart", workloadtypes.ComponentDecoder, 4, &recreate, false},
		{"router x2 default policy", workloadtypes.ComponentRouter, 2, nil, false},
		{"engine x4 policy None, informer lags the loss", workloadtypes.ComponentEngine, 4, &none, true},
		{"decoder x4 RecreateInstanceOnPodRestart, informer lags the loss", workloadtypes.ComponentDecoder, 4, &recreate, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newComponentRecoveryHarness(t, false, "main", tc.component)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = tc.replicas
			h.lifecycle.RestartPolicy = tc.policy
			maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
			h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
				Type:          workloadtypes.UpdateStrategySurgeThenDrain,
				RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			}
			h.unschedulableGrace = 15 * time.Minute
			h.podGrace = 30 * time.Second
			h.stopLag = 1
			h.setTarget(h.revV1, goodImage)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, tc.replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("the Component never settled on v1")
			}
			repairs := 0
			for i, victimIdx := range []int32{0, tc.replicas - 1} {
				rep := i + 1
				victim := h.podOf(victimIdx, "")
				others := map[int32]types.UID{}
				for idx := int32(0); idx < tc.replicas; idx++ {
					if idx != victimIdx {
						others[idx] = h.podOf(idx, "").UID
					}
				}
				untouched := func() {
					if s := h.instance(victimIdx); s != nil && s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState(fmt.Sprintf("repetition %d: failed inside the grace", rep))
						t.Fatalf("repetition %d: the Instance read Failed while the scheduler's wait was inside the grace: %+v", rep, s.LastFailure)
					}
					for idx, uid := range others {
						if s := h.instance(idx); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
							t.Fatalf("repetition %d: Instance %d, which the scheduler did not take, left Ready: %+v", rep, idx, s)
						}
						pods := h.podsOf(idx)
						if len(pods) != 1 || pods[0].UID != uid || !podreadiness.IsServing(pods[0]) {
							t.Fatalf("repetition %d: the pod of Instance %d, which the scheduler did not take, was replaced or taken out of rotation", rep, idx)
						}
					}
				}
				h.holdPlacement(noRoom)
				h.preempt(victimIdx, "")
				h.cacheLagOnce = tc.cacheLag
				taken := h.clk.Now()
				passes := 0
				replaced := func() bool {
					pods := h.podsOf(victimIdx)
					return len(pods) == 1 && pods[0].UID != victim.UID
				}
				if !h.runWithInvariant(4, replaced, func() { untouched(); passes++ }) {
					h.dumpState(fmt.Sprintf("repetition %d: waiting for the replacement", rep))
					t.Fatalf("repetition %d: no replacement pod for Instance %d within four passes of the loss", rep, victimIdx)
				}
				t.Logf("repetition %d: Instance %d rebuilt its pod on pass %d, %s after the loss", rep, victimIdx, passes-1, h.clk.Since(taken))
				replacement := h.podOf(victimIdx, "")
				if replacement.Name != victim.Name {
					t.Fatalf("repetition %d: the replacement is %s, want the stable name %s", rep, replacement.Name, victim.Name)
				}
				saysWhy := func() bool {
					s := h.instance(victimIdx)
					return s != nil && s.Operation != nil && s.Operation.Waiting == workloadtypes.WaitingReasonUnschedulable
				}
				if !h.runWithInvariant(2, saysWhy, untouched) {
					h.dumpState(fmt.Sprintf("repetition %d: waiting for the reason", rep))
					t.Fatalf("repetition %d: the row of Instance %d does not report the Unschedulable wait within two passes of the scheduler's verdict: %+v", rep, victimIdx, h.instance(victimIdx))
				}
				t.Logf("repetition %d: Instance %d reports the Unschedulable wait %s after the loss", rep, victimIdx, h.clk.Since(taken))
				// The kubelet reported the preempted runner's exit before the
				// pod left, so the row keeps that record through the wait for
				// the retry schedule; the token names the wait.
				if s := h.instance(victimIdx); s.LastFailure == nil || s.LastFailure.PodName != replacement.Name || s.LastFailure.ContainerName == "" {
					t.Fatalf("repetition %d: the row's record does not keep the preempted runner's exit under the held pod's name: %+v", rep, s.LastFailure)
				}
				h.runWithInvariant(4, func() bool { return false }, func() {
					untouched()
					if !saysWhy() {
						t.Fatalf("repetition %d: the wait left the row while the cluster still had no room: %+v", rep, h.instance(victimIdx))
					}
				})
				h.releasePlacement()
				if !h.runWithInvariant(10, func() bool { return h.settledOn(h.revV1, tc.replicas) }, untouched) {
					h.dumpState(fmt.Sprintf("repetition %d: after the room came back", rep))
					t.Fatalf("repetition %d: the Instance did not return Ready once its pod could be placed", rep)
				}
				if pods := h.podsOf(victimIdx); len(pods) != 1 || pods[0].UID != replacement.UID {
					t.Fatalf("repetition %d: the pod that was placed is not the one that waited", rep)
				}
				if tc.policy != nil && *tc.policy == workloadtypes.RestartPolicyRecreateInstance {
					repairs++
				}
				if h.restartEvents() != repairs {
					t.Fatalf("repetition %d: %d repair(s) opened, want %d; events = %v", rep, h.restartEvents(), repairs, h.events)
				}
			}
			if len(h.failedWarnings) != 0 {
				t.Fatalf("InstanceFailed warnings raised across two preemptions inside the grace: %v", h.failedWarnings)
			}
		})
	}
}

// A pod of a settled Instance is pointed at an image that dies at every
// start, the break a running service takes with nothing pushed. The
// Instance serves nothing from that moment and the restart pass owns it
// under either policy: the pod outlived its stuck-pod grace long ago, so
// the pass that first reads the crash records one RestartTriggered event
// naming the Instance, before the rebuild has landed, and the Instance
// then comes back with a new pod, Ready and serving on the revision it was
// running. The repair opens under an unavailability budget of zero
// because the broken set serves nothing, the three peers keep the very
// pods they served through, no pod beyond the replica count ever exists,
// and nothing is held, escalated or counted on a ladder.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/pod.containerRestart/before
func TestIdleBreak_RepairIsRecordedBeforeTheInstanceReturns(t *testing.T) {
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyRecreateInstance, workloadtypes.RestartPolicyNone} {
		t.Run(string(policy), func(t *testing.T) {
			const replicas, victim = int32(4), int32(3)
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			policy := policy
			h.lifecycle.RestartPolicy = &policy
			h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("the Component never settled on v1 with %d Instances", replicas)
			}
			h.settle(3)
			peers := map[int32]types.UID{}
			for idx := int32(0); idx < victim; idx++ {
				peers[idx] = h.podOf(idx, "").UID
			}
			broken := h.podOf(victim, "").UID
			before := h.instance(victim).Incarnation
			h.events = nil
			h.crashPod(victim, "", crashStartImage)

			untouched := func() {
				t.Helper()
				if n := len(h.livePods()); n > int(replicas) {
					h.dumpState("surge")
					t.Fatalf("%d live pods, want at most %d: a repair rebuilds in place and never surges", n, replicas)
				}
				for idx, uid := range peers {
					if pods := h.podsOf(idx); len(pods) != 1 || pods[0].UID != uid || !h.instanceInRotation(idx) {
						h.dumpState("peer touched")
						t.Fatalf("Instance %d, which the break did not hit, lost the pod it served through or left rotation", idx)
					}
				}
				if h.sawEvent(workloadtypes.EventReasonRepairHeld) || len(h.failedWarnings) != 0 || len(h.blocks) != 0 {
					t.Fatalf("a steady-state break was held, escalated or counted: events=%v failed=%v blocks=%+v", h.events, h.failedWarnings, h.blocks)
				}
			}
			passes := 0
			recorded := func() bool { return h.restartEvents() > 0 }
			if !h.runWithInvariant(6, recorded, func() { untouched(); passes++ }) {
				h.dumpState("no record")
				t.Fatalf("no RestartTriggered event within six passes of the break; events = %v", h.events)
			}
			// The pod parked long after its grace, so the first pass that
			// reads the crash is the one that records the repair, and the
			// record comes before any rebuild.
			if passes != 2 {
				t.Fatalf("the repair was recorded on pass %d after the break, want the first", passes-1)
			}
			if h.repairedAbove(victim, before) {
				t.Fatalf("the Instance was rebuilt before its repair was recorded")
			}
			key := workloadtypes.InstanceKey(workloadtypes.ComponentEngine, victim)
			for _, e := range h.events {
				if strings.Contains(e, string(workloadtypes.EventReasonRestartTriggered)) && !strings.Contains(e, key) {
					t.Fatalf("the repair's record names another Instance: %q", e)
				}
			}

			returned := func() bool { return h.repairedAbove(victim, before) && h.settledOn(h.revV1, replicas) }
			if !h.runWithInvariant(20, returned, untouched) {
				h.dumpState("never returned")
				t.Fatalf("the broken Instance never came back Ready and serving on its running revision: %+v", h.instance(victim))
			}
			if pod := h.podOf(victim, ""); pod.UID == broken || !h.instanceInRotation(victim) {
				t.Fatalf("the Instance returned through the pod the break hit, or out of rotation")
			}
			h.requirePodsRender(victim, h.revV1, goodImage)
			if h.restartEvents() != 1 || !h.sawEvent(workloadtypes.EventReasonRestartCompleted) {
				t.Fatalf("want one RestartTriggered and a RestartCompleted for the one repair; events = %v", h.events)
			}
		})
	}
}

// The only Instance of a Component rolls in place while a break lands on
// its pod: the running image is swapped for one that dies at every start,
// in the same moment the fix is pushed or right after the roll's own
// patch. The roll owns the Instance either way. No repair is recorded,
// the roll lands the fixed image on the same pod, re-issuing its patch
// over a swap that came second, one pod is alive throughout, and the
// Instance ends Ready and serving on the fixed revision with nothing
// escalated or counted on a ladder.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/pod.containerRestart/boundary@T-ready-inplace, instance/Update/InPlace/pod.waiting[CrashLoopBackOff]/before, instance/Update/InPlace/pod.containerRestart/before
func TestSingleInstanceInPlaceRoll_BrokenAtTheBump_EndsServingWithNoRepair(t *testing.T) {
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
		for _, afterPatch := range []bool{false, true} {
			name := string(policy) + "/break with the push"
			if afterPatch {
				name = string(policy) + "/break after the roll's patch"
			}
			t.Run(name, func(t *testing.T) {
				h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1, policy, 1)
				h.settle(3)
				pod := h.podOf(0, "")
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				if afterPatch {
					patched := func() bool {
						p := h.podOf(0, "")
						return p.Spec.Containers[0].Image == fixedImage && h.instance(0).Operation != nil
					}
					if !h.run(4, patched) {
						h.dumpState("no patch")
						t.Fatalf("the roll never patched the pod's image in place: %+v", h.instance(0))
					}
				}
				h.crashPod(0, "", crashStartImage)

				onePodNoRepair := func() {
					t.Helper()
					if n := len(h.livePods()); n != 1 {
						h.dumpState("pod count")
						t.Fatalf("%d live pods, want the one the roll patches in place", n)
					}
					if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
						t.Fatalf("a repair was recorded for an Instance the roll owns: %v", h.events)
					}
					if len(h.failedWarnings) != 0 || len(h.blocks) != 0 {
						t.Fatalf("the roll escalated or counted the break: failed=%v blocks=%+v", h.failedWarnings, h.blocks)
					}
				}
				served := func() bool { return h.settledOn(h.revFixed, 1) && h.instanceInRotation(0) }
				if !h.runWithInvariant(20, served, onePodNoRepair) {
					h.dumpState("never served")
					t.Fatalf("the only Instance never ended Ready and serving on the fixed revision: %+v", h.instance(0))
				}
				if got := h.podOf(0, ""); got.UID != pod.UID {
					t.Fatalf("the roll replaced the pod instead of patching it in place")
				}
				h.requirePodsRender(0, h.revFixed, fixedImage)
			})
		}
	}
}

// An operator scales a Component whose push has failed: the pushed
// revision cannot be pulled, so its first attempt ended with an Instance
// row at Failed while the retry ladder is still running. The scale lands
// on that fleet. A scale-down removes the stuck Instance first and leaves
// the serving Instances' pods alone; a scale-up adds exactly one Instance
// and never has more pods alive than the replica count plus the surge
// budget. In both the healthy Instances keep serving and the status keeps
// reporting the push that has not landed.

// pushRetryLadder is the retry ladder the deployed chart configures: three
// attempts, a minute apart at first.
var pushRetryLadder = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}

// newFailedPushHarness is three single-pod Instances serving v1 under
// SurgeThenDrain with maxSurge=1 and maxUnavailable=0, pushed onto the
// bad revision until Instance 0 reads Failed: its surge replacement sat in
// ImagePullBackOff past the stuck-pod grace and the attempt was disposed,
// while its v1 pod kept serving beside its peers.
func newFailedPushHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.podGrace = recoveryStepFloor
	h.replicas = 3
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.retryPolicy = pushRetryLadder
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("three instances never settled on v1")
	}
	h.setTarget(h.revBad, badImage)
	failed := func() bool {
		row := h.instance(0)
		return row != nil && row.Phase == workloadtypes.InstancePhaseFailed
	}
	if !h.run(40, failed) {
		h.dumpState("push")
		t.Fatalf("the push onto the unpullable revision never failed its first attempt")
	}
	if got := len(h.servingPods()); got != 3 {
		h.dumpState("push")
		t.Fatalf("serving pods after the failed attempt = %d, want the three v1 pods", got)
	}
	return h
}

// servingPodOnV1 is the v1 pod of Instance idx that is in rotation, or
// nil when the Instance serves nothing on v1.
func (h *recoveryHarness) servingPodOnV1(idx int32) *corev1.Pod {
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image == goodImage && podreadiness.IsServing(pod) {
			return pod
		}
	}
	return nil
}

// requireServingOnV1 asserts that Instance idx still serves through the
// very pod it served through before the operation.
func (h *recoveryHarness) requireServingOnV1(idx int32, before types.UID) {
	h.t.Helper()
	pod := h.servingPodOnV1(idx)
	if pod == nil {
		h.dumpState("serving lost")
		h.t.Fatalf("instance %d no longer serves on v1", idx)
	}
	if pod.UID != before {
		h.dumpState("pod replaced")
		h.t.Fatalf("instance %d serves through a different pod than before the operation", idx)
	}
}

// TestScaleWhilePushFailed_ScaleDownRemovesTheStuckInstanceFirst: a scale
// from three to two while Instance 0 is Failed removes Instance 0, the
// stuck one, and nothing else. Instances 1 and 2 keep the v1 pods they
// serve through, the serving count never drops below two, and the retry
// block for the pushed revision stays on the status.
//
// Cells: instance/Failed/spec.replicasDown/before
func TestScaleWhilePushFailed_ScaleDownRemovesTheStuckInstanceFirst(t *testing.T) {
	h := newFailedPushHarness(t)
	before := map[int32]types.UID{}
	for _, idx := range []int32{1, 2} {
		pod := h.servingPodOnV1(idx)
		if pod == nil {
			t.Fatalf("instance %d does not serve on v1 before the scale", idx)
		}
		before[idx] = pod.UID
	}

	h.replicas = 2
	h.setTarget(h.revBad, badImage)
	atRest := func() bool {
		rows := h.irStatuses()
		if len(rows) != 2 || h.instance(0) != nil || len(h.podsOf(0)) != 0 {
			return false
		}
		for _, row := range rows {
			if row.Phase == workloadtypes.InstancePhaseDeleting {
				return false
			}
		}
		return true
	}
	keepServing := func() {
		t.Helper()
		if got := len(h.servingPods()); got < 2 {
			h.dumpState("scale-down")
			t.Fatalf("serving pods dropped to %d during the scale-down; the two healthy Instances must keep serving", got)
		}
		for idx, uid := range before {
			h.requireServingOnV1(idx, uid)
		}
	}
	if !h.runWithInvariant(40, atRest, keepServing) {
		h.dumpState("scale-down")
		t.Fatalf("the component never came to rest at two instances with the stuck one gone")
	}
	for i := 0; i < 4; i++ {
		h.step()
		keepServing()
		if !atRest() {
			h.dumpState("after the scale-down")
			t.Fatalf("the component left its two-instance shape after the scale-down")
		}
	}
	if h.findBlock(h.revBad.Name) == nil {
		t.Fatalf("the status stopped reporting the push that has not landed: no retry block for %s", h.revBad.Name)
	}
}

// TestScaleWhilePushFailed_ScaleUpStaysUnderTheCeiling: a scale from three
// to four while Instance 0 is Failed adds exactly one Instance, index 3,
// rendered from the pushed revision, and at no point are more pods alive
// than the four replicas plus the surge budget of one. The three v1 pods
// keep serving until the ladder is spent and the revision is Held.
//
// Cells: instance/Failed/spec.replicasUp/before
func TestScaleWhilePushFailed_ScaleUpStaysUnderTheCeiling(t *testing.T) {
	h := newFailedPushHarness(t)
	before := map[int32]types.UID{}
	for _, idx := range []int32{0, 1, 2} {
		pod := h.servingPodOnV1(idx)
		if pod == nil {
			t.Fatalf("instance %d does not serve on v1 before the scale", idx)
		}
		before[idx] = pod.UID
	}

	h.replicas = 4
	h.setTarget(h.revBad, badImage)
	const ceiling = 4 + 1
	underTheCeiling := func() {
		t.Helper()
		if alive := len(h.livePods()); alive > ceiling {
			h.dumpState("over the ceiling")
			t.Fatalf("%d pods alive, more than the %d the replica count plus the surge budget allow", alive, ceiling)
		}
		for idx, uid := range before {
			h.requireServingOnV1(idx, uid)
		}
		for _, row := range h.irStatuses() {
			if row.Index > 3 {
				h.dumpState("extra index")
				t.Fatalf("instance %d exists; a scale from three to four adds index 3 only", row.Index)
			}
		}
		for _, pod := range h.livePods() {
			if pod.Spec.Containers[0].Image == goodImage && pod.Labels["ome.io/instance-index"] == "3" {
				t.Fatalf("the new instance was rendered from the running revision instead of the pushed one")
			}
		}
	}
	held := h.runWithInvariant(80, func() bool { return h.heldOn(h.revBad.Name) }, underTheCeiling)
	if !held {
		h.dumpState("ladder")
		t.Fatalf("the pushed revision was never Held after the scale-up")
	}
	h.settle(4)
	underTheCeiling()
	if h.instance(3) == nil {
		h.dumpState("after Held")
		t.Fatalf("the scale-up never added instance 3")
	}
	for _, row := range h.irStatuses() {
		if row.Phase == workloadtypes.InstancePhaseFailed && row.Index != 0 && row.Index != 3 {
			h.dumpState("after Held")
			t.Fatalf("instance %d reads Failed; only the stuck instance and the new one may", row.Index)
		}
	}
}

// Three prefill Instances keep serving while the decoder holds the group.
// A fourth waits for release without spending a prefill retry.
//
// Cells: instance/Empty/spec.replicasUp/before, instance/Empty/gate.deny[Held]/before, instance/Empty/gate.allow/boundary@T-empty-create
func TestScaleUpWhileTheRollIsHeld_TheNewInstanceWaitsAsAnEmptySlot(t *testing.T) {
	h := newFailedPushHarness(t)
	const decoderHeld = "The decoder stopped after 3 failed image pulls."
	rollHeld := true
	h.gate = func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		if rollHeld {
			return false, workloadtypes.RolloutHoldGateHeld, decoderHeld
		}
		return true, "", ""
	}
	block := h.findBlock(h.revBad.Name)
	if block == nil {
		t.Fatal("the failed prefill attempt has no retry record")
	}
	attemptsBefore := block.AttemptsStarted
	h.replicas = 4
	h.setTarget(h.revBad, badImage)
	emptySlot := func() {
		t.Helper()
		if pods := h.podsOf(3); len(pods) > 0 {
			h.dumpState("new instance started under the hold")
			t.Fatalf("Instance 3 has %d pods while the roll is held", len(pods))
		}
		if h.instance(3) != nil {
			t.Fatal("Instance 3 has a status row while the roll is held")
		}
		if got := h.instancesServingOn(goodImage); got != 3 {
			h.dumpState("serving lost")
			t.Fatalf("serving pods = %d, want the three v1 pods throughout the hold", got)
		}
	}
	h.runWithInvariant(20, func() bool { return false }, emptySlot)
	hold := h.hold
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateHeld || hold.Target != h.revBad.Name {
		t.Fatalf("hold = %+v, want the Held hold of the roll", hold)
	}
	const slotClause = " Instance 3 waits as an empty slot until the roll resumes."
	if hold.Reason != decoderHeld+slotClause {
		t.Fatalf("hold reason = %q, want the roll's hold naming the waiting scale-up:\n%s", hold.Reason, decoderHeld+slotClause)
	}
	if b := h.findBlock(h.revBad.Name); b == nil || b.AttemptsStarted != attemptsBefore {
		t.Fatalf("the prefill retry record is %+v, want %d attempts while Instance 3 waits", b, attemptsBefore)
	}
	rollHeld = false
	if !h.run(20, func() bool { return len(h.podsOf(3)) > 0 }) {
		h.dumpState("after the release")
		t.Fatalf("the scale-up never created instance 3 once the roll's hold was released")
	}
	for _, pod := range h.podsOf(3) {
		if pod.Spec.Containers[0].Image != badImage {
			t.Fatalf("instance 3 was rendered from %s, want the pushed revision", pod.Spec.Containers[0].Image)
		}
	}
}

func TestScaleUpWhileTheRollIsHeld_OneGroupCheckNamesBothWaitingInstances(t *testing.T) {
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = 3
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 3) }) {
		t.Fatal("three Instances never served version 1")
	}

	const reason = "The decoder exhausted its retries."
	checks := 0
	h.gate = func(_ int32, from string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		if from == "" {
			checks++
			if strategy != workloadtypes.UpdateStrategySurgeThenDrain || inFlight.Surge != 0 || inFlight.Unavailable != 0 {
				t.Fatalf("adding two Instances asked for strategy %s, surge %d and unavailable %d", strategy, inFlight.Surge, inFlight.Unavailable)
			}
		}
		return false, workloadtypes.RolloutHoldGateHeld, reason
	}
	h.replicas = 5
	h.setTarget(h.revBad, badImage)
	h.step()
	if checks != 1 {
		t.Fatalf("the two additions asked the group %d times in one pass, want 1", checks)
	}
	if h.hold == nil || h.hold.Target != h.revBad.Name || h.hold.Reason != reason+" Instances 3, 4 wait as empty slots until the roll resumes." {
		t.Fatalf("the hold for the two additions reads %+v", h.hold)
	}
	for _, index := range []int32{3, 4} {
		if h.instance(index) != nil || len(h.podsOf(index)) != 0 {
			t.Fatalf("Instance %d acquired a row or a pod while the decoder held the rollout", index)
		}
	}
}

// A scale-down lands on a gang Component whose SurgeThenDrain push has
// failed: the first gang's replacement parked in ImagePullBackOff, the
// escalation left the gang's row at Failed with its surge operation and
// the replacement's marker still present, while the gang's own v1 pods
// serve beside the other gang's. The scale to one keeps the Ready gang
// the roll never reached and retires the failed pair, source and marker,
// as one scale-down unit; the wave records the attempt on the revision's
// ladder the way the abandon would have, so with a bound of one the
// revision is Held and the survivor is left alone. The healthy gang's
// pods are never touched, the Component never serves below the count it
// was scaled to, no further pod is made on the unpullable revision, and
// the status keeps reporting the push that has not landed.

// newFailedGangSurgeHarness is two leader-plus-worker gangs serving v1
// under SurgeThenDrain with maxSurge=1 and maxUnavailable=0 on a ladder
// of one attempt, pushed onto the bad revision until the first gang's
// attempt has failed: Instance 0 reads Failed with its surge operation,
// the replacement's marker is present and the replacement's pods are
// still parked, and all four v1 pods serve.
func newFailedGangSurgeHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, true)
	h.atomicStatus = true
	h.replicas = 2
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 1, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("two gangs never settled on v1")
	}
	h.setTarget(h.revBad, badImage)
	if !h.run(60, h.gangMidWreckage) {
		h.dumpState("push")
		t.Fatalf("the push onto the unpullable revision never left Instance 0 Failed with its replacement's marker present")
	}
	if got := len(h.servingPods()); got != 4 {
		h.dumpState("push")
		t.Fatalf("serving pods after the failed attempt = %d, want the four v1 pods", got)
	}
	if h.findBlock(h.revBad.Name) != nil {
		t.Fatalf("the failed attempt is not yet on the ladder; the story needs the wave to be its record")
	}
	return h
}

// TestScaleWhileGangSurgeFailed_ScaleDownRetiresTheFailedPairFirst: a
// scale from two to one while Instance 0 is Failed with its replacement's
// marker present retires Instance 0 and the marker together and keeps
// Instance 1, the gang the roll never reached. Instance 1 serves through
// the very pods it served through before the scale, the pair leaves in
// the same wave, the wave's record Holds the revision at its bound of one
// attempt with the pull failure as its reason, no pod is made on the
// pushed revision after the scale, and no attempt reopens on the survivor.
//
// Cells: instance/Failed/spec.replicasDown/before, instance/Update/GangSurgeTarget/spec.replicasDown/before
func TestScaleWhileGangSurgeFailed_ScaleDownRetiresTheFailedPairFirst(t *testing.T) {
	h := newFailedGangSurgeHarness(t)
	source := h.instance(0)
	surgeIdx := *source.Operation.SurgeIndex
	healthy := map[types.UID]struct{}{}
	for _, pod := range h.podsOf(1) {
		if pod.Spec.Containers[0].Image != goodImage || !podreadiness.IsServing(pod) {
			t.Fatalf("instance 1 must serve on v1 before the scale, got pod %s", pod.Name)
		}
		healthy[pod.UID] = struct{}{}
	}
	if len(healthy) != 2 {
		t.Fatalf("instance 1 serves through %d pods before the scale, want the gang's two", len(healthy))
	}
	badSeen := map[types.UID]struct{}{}
	h.trackPodsOnImage(badImage, badSeen)()
	badBefore := len(badSeen)

	h.replicas = 1
	h.setTarget(h.revBad, badImage)
	atRest := func() bool {
		rows := h.irStatuses()
		return len(rows) == 1 && rows[0].Index == 1 && rows[0].Phase == workloadtypes.InstancePhaseReady && rows[0].Operation == nil &&
			len(h.podsOf(0)) == 0 && len(h.podsOf(surgeIdx)) == 0 && len(h.badPods()) == 0
	}
	invariant := func() {
		t.Helper()
		h.trackPodsOnImage(badImage, badSeen)()
		pods := h.podsOf(1)
		if len(pods) != 2 {
			h.dumpState("healthy gang")
			t.Fatalf("instance 1 has %d pods, want the two it serves through", len(pods))
		}
		for _, pod := range pods {
			if _, same := healthy[pod.UID]; !same || !podreadiness.IsServing(pod) || pod.DeletionTimestamp != nil {
				h.dumpState("healthy gang")
				t.Fatalf("instance 1's pod %s is not the serving v1 pod it was before the scale", pod.Name)
			}
		}
		if row := h.instance(1); row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
			h.dumpState("healthy row")
			t.Fatalf("instance 1 must stay Ready with no operation, got %+v", row)
		}
		// The pair leaves as one unit: a wave that holds one of them holds
		// the other, or has already removed it.
		deletingOrGone := func(idx int32) bool {
			row := h.instance(idx)
			return row == nil || row.Phase == workloadtypes.InstancePhaseDeleting
		}
		if deletingOrGone(0) != deletingOrGone(surgeIdx) {
			h.dumpState("pair split")
			t.Fatalf("the failed source and its marker must be retired together: source deleting-or-gone=%t, marker deleting-or-gone=%t",
				deletingOrGone(0), deletingOrGone(surgeIdx))
		}
		if row := h.instance(0); row != nil && row.Phase != workloadtypes.InstancePhaseFailed && row.Phase != workloadtypes.InstancePhaseDeleting {
			h.dumpState("source")
			t.Fatalf("the failed source must go from Failed to Deleting, never be reset by the scale, got %+v", row)
		}
	}
	if !h.runWithInvariant(60, atRest, invariant) {
		h.dumpState("scale-down")
		t.Fatalf("the component never came to rest at the one gang that serves")
	}
	for i := 0; i < 6; i++ {
		h.step()
		invariant()
		if !atRest() {
			h.dumpState("after the scale-down")
			t.Fatalf("the component left its one-instance shape after the scale-down")
		}
	}
	block := h.findBlock(h.revBad.Name)
	if block == nil {
		t.Fatalf("the status stopped reporting the push that has not landed: no retry block for %s", h.revBad.Name)
	}
	if block.State != workloadtypes.RetryBlockHeld || block.AttemptsStarted != 1 || block.Reason != "ImagePullBackOff" {
		t.Fatalf("block after the scale = (state=%s attempts=%d reason=%q), want Held after the one attempt the scale ended, with its pull failure",
			block.State, block.AttemptsStarted, block.Reason)
	}
	if len(h.heldWarnings) != 1 {
		t.Fatalf("held warnings = %v, want the one the attempt's end raised", h.heldWarnings)
	}
	if len(badSeen) != badBefore {
		t.Fatalf("%d pods were made on the unpullable revision after the scale; a retired attempt is not retried on the survivor", len(badSeen)-badBefore)
	}
	if row := h.instance(1); row.RunningRevision != h.revV1.Name {
		t.Fatalf("the survivor must still record the sound revision, got %+v", row)
	}
}

// A two-pod gang (leader plus worker) is pushed onto a revision that
// cannot be pulled under RecreatePod. The first gang is drained and its
// replacement parks in ImagePullBackOff. The attempt must end the way a
// single-pod attempt ends: disposed by the stuck-pod grace or the
// operation deadline, counted on the revision's retry ladder, the row
// left at Failed with the pull failure as its reason, and after the last
// attempt the revision Held so nothing more is tried. The other gang
// keeps serving throughout, and a corrected push lands on both.

// gangPushEnding is how the attempt is ended: by the fast escalator on
// the parked pod, or by the operation deadline with fast escalation off.
type gangPushEnding struct {
	name       string
	stuckGrace time.Duration
	deadline   time.Duration
}

var gangPushEndings = []gangPushEnding{
	{name: "stuck-pod grace", stuckGrace: 30 * time.Second},
	{name: "operation deadline", stuckGrace: 0, deadline: 2 * time.Minute},
}

// newGangPushHarness is two leader-plus-worker gangs serving v1 under
// RecreatePod with maxUnavailable=1.
func newGangPushHarness(t *testing.T, ending gangPushEnding) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, true)
	h.replicas = 2
	h.stuckGrace = ending.stuckGrace
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategyRecreatePod,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	if ending.deadline > 0 {
		h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: ending.deadline}
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("two gangs never settled on v1")
	}
	return h
}

// TestGangPush_UnpullableRevisionIsHeldWithinTheLadder pins the ladder
// for a gang: every attempt at the unpullable revision ends within its
// grace or deadline and is counted, the revision is Held at the bound
// with the pull failure as its reason, the stuck gang's row reads Failed
// with no attempt in flight, the healthy gang never leaves rotation, and
// a corrected push converges both gangs.
//
// Cells: instance/Update/Drain/pod.waiting[ImagePullBackOff]/before
func TestGangPush_UnpullableRevisionIsHeldWithinTheLadder(t *testing.T) {
	for _, ending := range gangPushEndings {
		t.Run(ending.name, func(t *testing.T) {
			h := newGangPushHarness(t, ending)
			h.setTarget(h.revBad, badImage)
			seen := map[types.UID]struct{}{}
			sawFailed := false
			held := h.runWithInvariant(160, func() bool { return h.heldOn(h.revBad.Name) }, func() {
				h.trackPodsOnImage(badImage, seen)()
				if got := len(h.servingPods()); got < 2 {
					h.dumpState("serving lost")
					t.Fatalf("serving pods dropped to %d; the healthy gang must keep serving while the other is retried", got)
				}
				if row := h.instance(0); row != nil && row.Phase == workloadtypes.InstancePhaseFailed {
					sawFailed = true
				}
			})
			if !held {
				h.dumpState("never held")
				t.Fatalf("the unpullable revision was never Held: the gang's attempts are not counted on the ladder")
			}
			if !sawFailed {
				t.Fatalf("no pass ever showed the stuck gang's row at Failed")
			}
			block := h.findBlock(h.revBad.Name)
			if block.AttemptsStarted != h.retryPolicy.MaxAttempts || block.Reason != "ImagePullBackOff" {
				t.Fatalf("held block: got (attempts=%d, reason=%q) want (%d, ImagePullBackOff)", block.AttemptsStarted, block.Reason, h.retryPolicy.MaxAttempts)
			}
			if want := 2 * int(h.retryPolicy.MaxAttempts); len(seen) != want {
				h.dumpState("attempts")
				t.Fatalf("%d pods were made on the unpullable revision, want %d: one gang per attempt of the ladder", len(seen), want)
			}
			h.settle(4)
			row := h.instance(0)
			if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || attemptOpen(row) ||
				row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" {
				h.dumpState("held row")
				t.Fatalf("the stuck gang must park at Failed with no attempt in flight and the pull failure as its reason, got %+v", row)
			}
			if peer := h.instance(1); peer == nil || peer.Phase != workloadtypes.InstancePhaseReady || peer.RunningRevision != h.revV1.Name {
				h.dumpState("peer")
				t.Fatalf("the healthy gang must still be Ready on v1, got %+v", peer)
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(80, func() bool { return h.settledOn(h.revFixed, 2) && len(h.badPods()) == 0 }) {
				h.dumpState("corrected push")
				t.Fatalf("the corrected push did not land on both gangs after the unpullable revision was Held")
			}
			// The failure the held revision left on the stuck gang's row is
			// that revision's: retiring the gang's old set under the
			// corrected roll charges nothing to the corrected revision.
			h.settle(4)
			if block := h.findBlock(h.revFixed.Name); block != nil {
				h.dumpState("corrected revision charged")
				t.Fatalf("the corrected revision carries a RetryBlock the held revision's failure left behind: %+v", *block)
			}
		})
	}
}

// A push onto a revision whose pods cannot start is charged to the
// revision's retry ladder the same way whatever the Instance's shape: a
// single pod, a leader-plus-worker gang on an image neither member can
// pull, or a gang whose leader cannot pull while its worker comes up. The
// first attempt that parks past the stuck-pod grace leaves the row Failed
// with the pull failure as its reason and no attempt in flight, records
// one attempt on the block, and leaves the wedged pod set where it is
// until the ladder's backoff is due; the next attempt opens as the
// ladder's, and once the ladder is spent the push is Held with its reason
// while the Instance the roll never reached keeps serving the running
// revision through the very pods it served through before the push.

// unpullablePushShape is one Instance shape the ladder is pinned on.
type unpullablePushShape struct {
	name     string
	multiPod bool
	// workerGood keeps the worker on the running image, so only the
	// leader of the gang cannot pull while the worker comes up beside it.
	workerGood bool
}

var unpullablePushShapes = []unpullablePushShape{
	{name: "single pod"},
	{name: "gang whose leader and worker cannot pull", multiPod: true},
	{name: "gang whose leader cannot pull beside a worker that comes up", multiPod: true, workerGood: true},
}

// TestUnpullablePush_ChargesTheLadderWhateverTheInstanceShape pins the
// ladder's contract across the shapes under RecreatePod with
// maxUnavailable=1 on two Instances: after the first failed attempt the
// operator reads a Failed row with the pull failure and a block with one
// attempt, the wedged set is not rebuilt before the backoff is due, the
// next attempt opens as the ladder's, the revision is Held at the bound
// with the pull failure as its reason after exactly one pod set per
// attempt, and the Instance the roll never reached serves throughout
// through its original pods.
//
// Cells: instance/Update/Drain/pod.waiting[ImagePullBackOff]/before, instance/Failed/timer.retryAt/before
func TestUnpullablePush_ChargesTheLadderWhateverTheInstanceShape(t *testing.T) {
	for _, shape := range unpullablePushShapes {
		t.Run(shape.name, func(t *testing.T) {
			h := newRecoveryHarness(t, shape.multiPod)
			h.replicas = 2
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 90 * time.Second, MaxDelay: 30 * time.Minute, Multiplier: 2}
			maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
			h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
				Type:          workloadtypes.UpdateStrategyRecreatePod,
				RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			}
			h.setTarget(h.revV1, goodImage)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
				h.dumpState("initial create")
				t.Fatalf("two Instances never settled on v1")
			}
			podsPerInstance := len(h.desired.Runners)
			survivor := map[types.UID]struct{}{}
			for _, pod := range h.podsOf(1) {
				survivor[pod.UID] = struct{}{}
			}
			if len(survivor) != podsPerInstance {
				t.Fatalf("instance 1 serves through %d pods before the push, want %d", len(survivor), podsPerInstance)
			}

			h.setTarget(h.revBad, badImage)
			badPodsPerAttempt := podsPerInstance
			if shape.workerGood {
				h.desired.WorkerPodSpec = h.podSpec(goodImage)
				badPodsPerAttempt = 1
			}
			seen := map[types.UID]struct{}{}
			keepServing := func() {
				t.Helper()
				h.trackPodsOnImage(badImage, seen)()
				if got := len(h.servingPods()); got < podsPerInstance {
					h.dumpState("serving lost")
					t.Fatalf("serving pods dropped to %d; the Instance the roll never reached must keep serving while the other is retried", got)
				}
			}

			// The first attempt: Failed with the pull failure, one attempt on
			// the block, nothing in flight.
			firstAttemptCharged := func() bool {
				row, block := h.instance(0), h.findBlock(h.revBad.Name)
				return row != nil && row.Phase == workloadtypes.InstancePhaseFailed && !attemptOpen(row) &&
					row.LastFailure != nil && row.LastFailure.Reason == "ImagePullBackOff" &&
					block != nil && block.State == workloadtypes.RetryBlockBackoff && block.AttemptsStarted == 1 && block.NextRetryAt != nil
			}
			if !h.runWithInvariant(40, firstAttemptCharged, keepServing) {
				h.dumpState("first attempt")
				t.Fatalf("the first attempt onto the unpullable revision was never charged: no Failed row with the pull failure and one attempt on the block")
			}
			if len(seen) != badPodsPerAttempt {
				h.dumpState("first attempt")
				t.Fatalf("%d pods were made on the unpullable revision during the first attempt, want %d: one pod set per attempt", len(seen), badPodsPerAttempt)
			}

			// The wedged set stays where it is until the backoff is due: the
			// row keeps its Failed reading and no rebuild opens.
			wedged := map[types.UID]struct{}{}
			for _, pod := range h.podsOf(0) {
				wedged[pod.UID] = struct{}{}
			}
			if len(wedged) != podsPerInstance {
				h.dumpState("wedged set")
				t.Fatalf("the failed attempt left %d pods on instance 0, want its %d", len(wedged), podsPerInstance)
			}
			due := h.findBlock(h.revBad.Name).NextRetryAt.Time
			parkedPasses := 0
			for h.clk.Now().Before(due) {
				h.step()
				parkedPasses++
				keepServing()
				if !firstAttemptCharged() {
					h.dumpState("inside the backoff")
					t.Fatalf("the row left its Failed reading before the backoff was due: %+v, block %+v", h.instance(0), h.findBlock(h.revBad.Name))
				}
				for _, pod := range h.podsOf(0) {
					if _, same := wedged[pod.UID]; !same {
						h.dumpState("inside the backoff")
						t.Fatalf("instance 0 was rebuilt before the backoff was due: pod %s is not of the failed attempt", pod.Name)
					}
				}
			}
			if parkedPasses == 0 {
				t.Fatalf("no pass ran inside the backoff; the story did not observe the park")
			}

			// The next attempt opens as the ladder's and replaces the wedged set.
			reopened := func() bool {
				row, block := h.instance(0), h.findBlock(h.revBad.Name)
				return row != nil && row.Phase == workloadtypes.InstancePhaseUpdating &&
					block != nil && block.State == workloadtypes.RetryBlockRetryInProgress && block.AttemptsStarted == 1
			}
			if !h.runWithInvariant(10, reopened, keepServing) {
				h.dumpState("second attempt")
				t.Fatalf("the ladder's next attempt never opened once the backoff was due")
			}

			// The ladder's end: Held at the bound with the pull failure, one
			// pod set per attempt, the stuck row parked with no attempt in
			// flight and the survivor untouched on v1.
			if !h.runWithInvariant(80, func() bool { return h.heldOn(h.revBad.Name) }, keepServing) {
				h.dumpState("never held")
				t.Fatalf("the unpullable revision was never Held: the attempts are not counted on the ladder")
			}
			block := h.findBlock(h.revBad.Name)
			if block.AttemptsStarted != h.retryPolicy.MaxAttempts || block.Reason != "ImagePullBackOff" {
				t.Fatalf("held block: got (attempts=%d, reason=%q) want (%d, ImagePullBackOff)", block.AttemptsStarted, block.Reason, h.retryPolicy.MaxAttempts)
			}
			if len(h.heldWarnings) != 1 {
				t.Fatalf("held warnings = %v, want the one the hold raised", h.heldWarnings)
			}
			h.settle(4)
			keepServing()
			if want := badPodsPerAttempt * int(h.retryPolicy.MaxAttempts); len(seen) != want {
				h.dumpState("attempts")
				t.Fatalf("%d pods were made on the unpullable revision, want %d: one pod set per attempt of the ladder and none after it was Held", len(seen), want)
			}
			row := h.instance(0)
			if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || attemptOpen(row) ||
				row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" {
				h.dumpState("held row")
				t.Fatalf("the stuck Instance must park at Failed with no attempt in flight and the pull failure as its reason, got %+v", row)
			}
			peer := h.instance(1)
			if peer == nil || peer.Phase != workloadtypes.InstancePhaseReady || peer.Operation != nil || peer.RunningRevision != h.revV1.Name {
				h.dumpState("peer")
				t.Fatalf("the Instance the roll never reached must still be Ready on v1, got %+v", peer)
			}
			for _, pod := range h.podsOf(1) {
				if _, same := survivor[pod.UID]; !same || !podreadiness.IsServing(pod) {
					h.dumpState("peer pods")
					t.Fatalf("instance 1 must serve through the pods it served through before the push, got %s", pod.Name)
				}
			}
		})
	}
}

// instancesWithLivePods counts the Instances that have a live pod: the
// Component's footprint, which a surge raises by one.
func (h *recoveryHarness) instancesWithLivePods() int {
	seen := map[int32]struct{}{}
	for _, pod := range h.livePods() {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			seen[idx] = struct{}{}
		}
	}
	return len(seen)
}

// instancesFullyServing counts the Instances whose whole pod set is Ready
// and in the serving gate: the capacity the Component serves with.
func (h *recoveryHarness) instancesFullyServing() int {
	byInstance := map[int32][]*corev1.Pod{}
	for _, pod := range h.livePods() {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			byInstance[idx] = append(byInstance[idx], pod)
		}
	}
	n := 0
	for _, pods := range byInstance {
		if len(pods) < len(h.desired.Runners) {
			continue
		}
		serving := true
		for _, pod := range pods {
			if !podreadiness.ReadyAndServing(pod) {
				serving = false
				break
			}
		}
		if serving {
			n++
		}
	}
	return n
}

// A move requested as a push lands on a gang Component, before any
// Instance moved. When the roll is seen first its SurgeThenDrain rebuilds
// the gang the move names under another index on another node, the move
// follows the Instance there and finds its request already met: the
// record closes Completed with no replacement of its own, once, in the
// status and in the ledger. When the push and the move are seen in one
// pass the move takes the Instance first and builds its own replacement,
// which the roll then rebuilds. Either way every Instance ends on the
// pushed revision, the moved one among them and off the node it left; no
// Instance is left mid-operation; the Component never serves below its
// replica count and never has more than one Instance over it. Three
// orderings of the one story: the push seen a pass before the move, under
// no rollout group and paced by a rolling group's gate, and the push and
// the move seen in the same pass.
//
// Cells: instance/Update/Surge/spec.migrateRequest/before, instance/Ready/spec.migrateRequest/before
func TestMoveRequestedAsAGangPushLands_FollowsTheInstanceAndCompletes(t *testing.T) {
	const move = "move-under-push"
	stories := []struct {
		name          string
		grouped       bool
		pushSeenFirst bool
	}{
		{"the push is seen a pass before the move", false, true},
		{"the push is seen a pass before the move, paced by a rolling group", true, true},
		{"the push and the move are seen in one pass", false, false},
	}
	for _, story := range stories {
		t.Run(story.name, func(t *testing.T) {
			h := newRecoveryHarness(t, true)
			h.recorder = record.NewFakeRecorder(256)
			h.atomicStatus = true
			h.routed = true
			h.replicas = 2
			h.useNodes("node-a", "node-b", "node-c")
			h.migrationAudit = &workloadtypes.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 10, Window: time.Hour}
			h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
			if story.grouped {
				// A rolling group lets one surge of its Components be in
				// flight at a time.
				h.gate = func(_ int32, _ string, _ workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
					if inFlight.Surge > 0 {
						return false, workloadtypes.RolloutHoldGateBudget, "group surge budget 1 exhausted"
					}
					return true, "", ""
				}
			}
			if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
				h.dumpState("initial create")
				t.Fatalf("the Component never settled on v1")
			}

			h.setTarget(h.revFixed, fixedImage)
			if story.pushSeenFirst {
				h.step()
				if s := h.instance(0); s == nil || s.Operation == nil || s.Operation.SurgeIndex == nil {
					h.dumpState("after the push")
					t.Fatalf("the roll did not open a gang surge on Instance 0 in the pass that saw the push: %+v", s)
				}
			}
			requested := h.requestMove(move, 0)

			invariant := func() {
				if n := h.instancesWithLivePods(); n > 3 {
					h.dumpState("over the surge budget")
					t.Fatalf("%d Instances had pods alive, want at most the replica count plus one surge", n)
				}
				if n := h.instancesFullyServing(); n < 2 {
					h.dumpState("below the floor")
					t.Fatalf("%d Instances fully serving, want the replica count throughout", n)
				}
				if rec := h.migration(move); rec != nil && rec.Phase == workloadtypes.MigrationPhaseFailed {
					h.dumpState("the move failed")
					t.Fatalf("the move failed instead of following the Instance the roll rebuilt (replacement named: %v): %s",
						rec.SurgeInstance != nil, rec.Message)
				}
			}
			moveDone := func() bool {
				rec := h.migration(move)
				return rec != nil && rec.Phase.Terminal()
			}
			if !h.runWithInvariant(120, moveDone, invariant) {
				h.dumpState("the move never finished")
				t.Fatalf("the move did not finish; record=%+v", h.migration(move))
			}
			rec := *h.migration(move)
			if rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.CompletedAt == nil {
				t.Fatalf("the record must be Completed; got %+v", rec)
			}
			// The Instance as the move left it: under a roll seen first, the
			// gang the roll rebuilt elsewhere, which the record followed and
			// found already off the requested node, so it built nothing; in
			// one pass, the move's own replacement.
			// Either way the whole gang, Ready on a recorded revision, off
			// the node the Instance left. The roll may rebuild it under yet
			// another index afterwards.
			movedIdx := rec.SourceInstance
			if story.pushSeenFirst {
				if rec.SurgeInstance != nil || !strings.Contains(rec.Message, requested) {
					t.Fatalf("a move the roll already made builds nothing and names the requested node; got %+v", rec)
				}
			} else {
				if rec.SurgeInstance == nil {
					t.Fatalf("the record must name its replacement Instance; got %+v", rec)
				}
				movedIdx = *rec.SurgeInstance
			}
			if moved := h.instance(movedIdx); moved == nil || moved.Phase != workloadtypes.InstancePhaseReady ||
				moved.Operation != nil || moved.RunningRevision == "" {
				h.dumpState("after the move")
				t.Fatalf("the Instance %d must be Ready on a recorded revision with no operation; got %+v", movedIdx, moved)
			}
			replacement := h.podsOf(movedIdx)
			if len(replacement) != len(h.desired.Runners) {
				t.Fatalf("the Instance has %d pods, want the whole gang of %d", len(replacement), len(h.desired.Runners))
			}
			t.Logf("the request named %s; the Instance left %s", requested, rec.FromNode)
			for _, pod := range replacement {
				if pod.Spec.NodeName == "" || pod.Spec.NodeName == requested {
					t.Fatalf("pod %s sits on %q, the node the request asked the Instance to leave", pod.Name, pod.Spec.NodeName)
				}
			}

			if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, 2) }, invariant) {
				h.dumpState("the roll never finished")
				t.Fatalf("the push did not land on every Instance after the move")
			}
			if len(h.migrations) != 1 {
				t.Fatalf("the move is recorded once; status carries %d records", len(h.migrations))
			}
			ledger, err := audit.LoadLedgerForOwner(h.ctx, h.c, h.isvc)
			if err != nil {
				t.Fatalf("load the audit ledger: %v", err)
			}
			rows := 0
			for _, entry := range ledger.Entries {
				if entry.RequestUUID != move {
					continue
				}
				rows++
				wantSurge := int32(-1)
				if rec.SurgeInstance != nil {
					wantSurge = *rec.SurgeInstance
				}
				if entry.Phase != audit.PhaseCompleted || entry.SurgeInstance != wantSurge {
					t.Fatalf("the ledger row must be Completed naming replacement %d (-1 for none); got %+v", wantSurge, entry)
				}
			}
			if rows != 1 {
				t.Fatalf("the ledger carries %d rows for the move, want one", rows)
			}
			if !h.sawEvent(workloadtypes.EventReasonMigrationCompleted) {
				t.Fatalf("no MigrationCompleted event was recorded; events = %v", h.events)
			}
		})
	}
}

// rowSettledOn reports whether Instance idx is Ready with no operation,
// records rev as its running revision and holds exactly one live pod.
func (h *recoveryHarness) rowSettledOn(idx int32, rev *appsv1.ControllerRevision) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
		s.RunningRevision == rev.Name && len(h.podsOf(idx)) == 1
}

// requirePeersOn fails the test unless every Instance other than idx is
// settled Ready on rev with no operation.
func (h *recoveryHarness) requirePeersOn(idx int32, rev *appsv1.ControllerRevision, label string) {
	h.t.Helper()
	for _, s := range h.irStatuses() {
		if s.Index == idx {
			continue
		}
		if s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != rev.Name {
			h.dumpState(label)
			h.t.Fatalf("Instance %d left %s while Instance %d on the target serves nothing: %+v", s.Index, rev.Name, idx, s)
		}
	}
}

// TestPodlessRolledRow_RebuiltUnderTheBudgetItHolds pins the canary
// shape: a two-Instance single-pod Component rolls one Instance onto the
// target under a partition of one, the step is promoted, and the rolled
// Instance's only pod is deleted as the partition drops to zero. The
// podless row counts against the roll's budget as an Instance on the
// target that does not serve it, which denies the other Instance's
// start; the row must still be rebuilt, from the target's template, and
// the roll must then finish. Until the rebuilt pod serves, the other
// Instance stays in rotation on the stable revision: the slot the
// podless row holds keeps the roll from creeping forward, and only the
// row's own rebuild is let through. No repair policy, so the Create pass
// owns the rebuild. SurgeThenDrain with maxSurge one and RecreatePod with
// maxUnavailable one: the two arms the budget is charged on.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Ready/gate.deny[Budget]/before
func TestPodlessRolledRow_RebuiltUnderTheBudgetItHolds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
	}{
		{name: "SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain},
		{name: "RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarness(t, false)
			h.replicas = 2
			noRepair := workloadtypes.RestartPolicyNone
			h.lifecycle.RestartPolicy = &noRepair
			h.useRollingBudget(tc.strategy)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for two Instances")
			}

			// The canary step: Instance 1 moves to the target, Instance 0 is held.
			partition := int32(1)
			h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &partition
			h.setTarget(h.revFixed, fixedImage)
			if !h.run(60, func() bool { return h.rowSettledOn(1, h.revFixed) && h.rowSettledOn(0, h.revV1) }) {
				h.dumpState("canary step")
				t.Fatalf("the canary step never came to rest with Instance 1 on the target and Instance 0 held")
			}

			// The step is promoted and the canary pod is deleted by hand at
			// the same moment.
			partition = 0
			h.setTarget(h.revFixed, fixedImage)
			h.losePods(1)

			heldStays := func() {
				if h.rowSettledOn(1, h.revFixed) {
					return
				}
				h.requirePeersOn(1, h.revV1, "roll crept forward")
			}
			rebuilt := false
			finished := h.runWithInvariant(80, func() bool {
				if !rebuilt && len(h.podsOf(1)) == 1 {
					rebuilt = true
					h.requirePodsRender(1, h.revFixed, fixedImage)
				}
				return h.settledOn(h.revFixed, 2)
			}, heldStays)
			if !finished {
				h.dumpState("after the canary pod was deleted")
				t.Fatalf("the podless Instance was never rebuilt and the roll never finished: rebuilt=%v, budget holds naming it=%d", rebuilt, h.notServingHolds())
			}
			if h.notServingHolds() == 0 {
				t.Fatalf("the budget never held the roll on the podless Instance; the story did not run")
			}
		})
	}
}

// TestPodlessRolledRow_RebuiltAtTheTargetMidRoll: three single-pod
// Instances roll under SurgeThenDrain with maxSurge one, and the first
// Instance the roll moved onto the target loses its pod before the next
// start is admitted. The podless row holds the roll's one surge slot, so
// no further Instance leaves the stable revision, and the row is rebuilt
// from the target's template under the target's revision label: the
// revision the roll put it on, not the one its peers still run. The roll
// then lands on all three.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Ready/gate.deny[Budget]/before
func TestPodlessRolledRow_RebuiltAtTheTargetMidRoll(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.replicas = 3
	noRepair := workloadtypes.RestartPolicyNone
	h.lifecycle.RestartPolicy = &noRepair
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for three Instances")
	}

	h.setTarget(h.revFixed, fixedImage)
	moved := int32(-1)
	if !h.run(60, func() bool {
		for _, s := range h.irStatuses() {
			if h.rowSettledOn(s.Index, h.revFixed) {
				moved = s.Index
				return true
			}
		}
		return false
	}) {
		h.dumpState("first Instance")
		t.Fatalf("no Instance was moved onto the target")
	}
	h.requirePeersOn(moved, h.revV1, "roll moved more than one Instance before the first served")

	h.losePods(moved)

	peersStay := func() {
		if h.rowSettledOn(moved, h.revFixed) {
			return
		}
		h.requirePeersOn(moved, h.revV1, "roll crept forward")
	}
	rebuilt := false
	finished := h.runWithInvariant(100, func() bool {
		if !rebuilt && len(h.podsOf(moved)) == 1 {
			rebuilt = true
			h.requirePodsRender(moved, h.revFixed, fixedImage)
		}
		return h.settledOn(h.revFixed, 3)
	}, peersStay)
	if !finished {
		h.dumpState("after the moved Instance lost its pod")
		t.Fatalf("Instance %d was never rebuilt and the roll never finished: rebuilt=%v, budget holds naming it=%d", moved, rebuilt, h.notServingHolds())
	}
	if h.notServingHolds() == 0 {
		t.Fatalf("the budget never held the roll on the podless Instance; the story did not run")
	}
}

// A scale-down lands while a RecreatePod attempt is in flight on a
// revision that cannot be pulled: Instance 0's v1 pod has been drained and
// its replacement sits in ImagePullBackOff inside the waiting-pod grace, so
// the attempt is open and nothing has ended it yet. The plan keeps
// Instance 0, the one the roll is rebuilding, and retires a serving
// Instance, which the wave keeps in rotation while the attempt is open.
// The grace then ends the attempt: the retry schedule records the pull
// failure the pod showed and the failed Instance leaves in place of the
// serving one, so the survivors' v1 pods are left alone — Held at the
// bound, paced by the backoff below it — and the status keeps reporting
// the push that has not landed.

// newStuckRecreateHarness is three single-pod Instances serving v1 under
// RecreatePod with maxUnavailable=1 and the given ladder, pushed onto the
// bad revision until Instance 0's replacement is parked in
// ImagePullBackOff with the attempt still open. The waiting-pod grace is
// longer than the story, so the scale finds the attempt open; a story that
// wants the attempt ended steps the clock past the grace.
func newStuckRecreateHarness(t *testing.T, ladder *workloadtypes.RetryPolicy) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.replicas = 3
	h.stuckGrace = time.Hour
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategyRecreatePod,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.retryPolicy = ladder
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("three instances never settled on v1")
	}
	h.setTarget(h.revBad, badImage)
	parked := func() bool {
		row := h.instance(0)
		if row == nil || row.Phase != workloadtypes.InstancePhaseUpdating || row.Operation == nil ||
			row.Operation.TargetRevision != h.revBad.Name {
			return false
		}
		pods := h.podsOf(0)
		if len(pods) != 1 || pods[0].Spec.Containers[0].Image != badImage || len(pods[0].Status.ContainerStatuses) != 1 {
			return false
		}
		waiting := pods[0].Status.ContainerStatuses[0].State.Waiting
		return waiting != nil && waiting.Reason == "ImagePullBackOff"
	}
	if !h.run(40, parked) {
		h.dumpState("push")
		t.Fatalf("the recreate onto the unpullable revision never parked Instance 0's replacement in ImagePullBackOff")
	}
	if got := len(h.servingPods()); got != 2 {
		h.dumpState("push")
		t.Fatalf("serving pods with the attempt open = %d, want the two v1 pods the roll has not reached", got)
	}
	if h.findBlock(h.revBad.Name) != nil {
		t.Fatalf("a first attempt opens with no retry block; the story needs the wave to be the ladder's first record")
	}
	return h
}

// scaleStuckRecreateToTwo scales the Component from three to two while
// Instance 0's recreate onto the unpullable revision is open. The plan
// keeps the Instance being rebuilt and retires Instance 2, which the wave
// keeps serving while the rebuild is coming up; the grace for a pod held
// in a waiting state then ends the attempt, the plan lets the failed
// Instance go in its place, and
// the two Instances the roll never reached still serve version 1. The
// untouched callback reports, pass by pass, whether the survivors must
// still be on their v1 pods.
func scaleStuckRecreateToTwo(t *testing.T, h *recoveryHarness, untouched func() bool) {
	t.Helper()
	h.recorder = record.NewFakeRecorder(256)
	before := map[int32]types.UID{}
	for _, idx := range []int32{1, 2} {
		pod := h.servingPodOnV1(idx)
		if pod == nil {
			t.Fatalf("instance %d does not serve on v1 before the scale", idx)
		}
		before[idx] = pod.UID
	}
	h.replicas = 2
	h.setTarget(h.revBad, badImage)
	atRest := func() bool {
		rows := h.irStatuses()
		if len(rows) != 2 || h.instance(0) != nil || len(h.podsOf(0)) != 0 {
			return false
		}
		for _, row := range rows {
			if row.Phase == workloadtypes.InstancePhaseDeleting {
				return false
			}
		}
		return true
	}
	keepServing := func() {
		t.Helper()
		if !untouched() {
			return
		}
		if got := len(h.servingPods()); got < 2 {
			h.dumpState("scale-down")
			t.Fatalf("serving pods dropped to %d during the scale-down; the two Instances the roll never reached must keep serving", got)
		}
		for idx, uid := range before {
			h.requireServingOnV1(idx, uid)
			for _, pod := range h.podsOf(idx) {
				if pod.Spec.Containers[0].Image == badImage {
					h.dumpState("survivor taken")
					t.Fatalf("instance %d was taken onto the pushed revision while the scale waited on the attempt's Instance", idx)
				}
			}
		}
	}
	// The scale lands on nothing while the rebuild is coming up: the plan
	// keeps the attempt's Instance and the retired Instance keeps serving.
	for i := 0; i < 4; i++ {
		h.step()
		keepServing()
		if row := h.instance(0); row == nil || row.Phase != workloadtypes.InstancePhaseUpdating {
			h.dumpState("scale-down")
			t.Fatalf("the scale must keep the Instance being rebuilt while its attempt is open, got %+v", row)
		}
		if row := h.instance(2); row == nil || row.Phase != workloadtypes.InstancePhaseReady {
			h.dumpState("scale-down")
			t.Fatalf("the Instance the scale retires must keep serving while the kept one is rebuilt, got %+v", row)
		}
	}
	if !h.sawEvent(workloadtypes.EventReasonScaleDownWaitsForRebuild) {
		t.Fatalf("the wait must be reported with %s", workloadtypes.EventReasonScaleDownWaitsForRebuild)
	}
	// The grace for a pod held in a waiting state ends the attempt; the
	// failed Instance leaves instead and the retired one stays.
	h.clk.Step(h.stuckGrace)
	if !h.runWithInvariant(40, atRest, keepServing) {
		h.dumpState("scale-down")
		t.Fatalf("the component never came to rest at two instances with the failed one gone")
	}
	for i := 0; i < 4; i++ {
		h.step()
		keepServing()
		if !atRest() {
			h.dumpState("after the scale-down")
			t.Fatalf("the component left its two-instance shape after the scale-down")
		}
	}
}

// TestScaleWhileRecreateAttemptOpen_LastAttemptEndsHeld: with a retry
// schedule of one attempt, the scale keeps the attempt's Instance and the
// grace for its pod held in a waiting state ends the attempt, which leaves the revision Held with
// the pull failure as its reason; the failed Instance then leaves in place
// of the serving one the scale retired, no attempt reopens on a survivor,
// and the status still reports the push that has not landed.
//
// Cells: instance/Update/Drain/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
func TestScaleWhileRecreateAttemptOpen_LastAttemptEndsHeld(t *testing.T) {
	ladder := &workloadtypes.RetryPolicy{MaxAttempts: 1, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
	h := newStuckRecreateHarness(t, ladder)
	scaleStuckRecreateToTwo(t, h, func() bool { return true })

	block := h.findBlock(h.revBad.Name)
	if block == nil {
		t.Fatalf("the status stopped reporting the push that has not landed: no retry block for %s", h.revBad.Name)
	}
	if block.State != workloadtypes.RetryBlockHeld || block.AttemptsStarted != 1 || block.Reason != "ImagePullBackOff" {
		t.Fatalf("block after the scale = (state=%s attempts=%d reason=%q), want Held after the one attempt the scale ended, with its pull failure",
			block.State, block.AttemptsStarted, block.Reason)
	}
	if len(h.heldWarnings) != 1 {
		t.Fatalf("held warnings = %v, want the one the attempt's end raised", h.heldWarnings)
	}
	for _, idx := range []int32{1, 2} {
		row := h.instance(idx)
		if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.RunningRevision != h.revV1.Name {
			h.dumpState("survivor row")
			t.Fatalf("instance %d must stay Ready on v1 with no attempt open while the revision is Held, got %+v", idx, row)
		}
	}
}

// TestScaleWhileRecreateAttemptOpen_BelowTheBoundTheNextAttemptWaits: with
// attempts left on the retry schedule, the attempt the waiting-pod grace
// ended under the scale counts as one and the survivors are left alone
// until the backoff the schedule records for it; the next attempt then
// opens on a survivor, no sooner.
//
// Cells: instance/Update/Drain/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
func TestScaleWhileRecreateAttemptOpen_BelowTheBoundTheNextAttemptWaits(t *testing.T) {
	h := newStuckRecreateHarness(t, pushRetryLadder)
	var due, recordedAt time.Time
	scaleStuckRecreateToTwo(t, h, func() bool {
		if block := h.findBlock(h.revBad.Name); block != nil && due.IsZero() {
			if block.State != workloadtypes.RetryBlockBackoff || block.AttemptsStarted != 1 ||
				block.Reason != "ImagePullBackOff" || block.NextRetryAt == nil {
				t.Fatalf("block as the attempt's end recorded it = %+v, want Backoff after the one attempt, with a retry ahead", block)
			}
			due, recordedAt = block.NextRetryAt.Time, h.clk.Now()
		}
		return due.IsZero() || h.clk.Now().Before(due)
	})
	if due.IsZero() {
		t.Fatalf("the status stopped reporting the push that has not landed: no retry block for %s", h.revBad.Name)
	}
	if !due.After(recordedAt) {
		t.Fatalf("the backoff was recorded due at %s, not ahead of %s", due.Format(time.RFC3339), recordedAt.Format(time.RFC3339))
	}
	reopened := func() bool {
		for _, idx := range []int32{1, 2} {
			if row := h.instance(idx); row != nil && row.Phase == workloadtypes.InstancePhaseUpdating {
				return true
			}
		}
		return false
	}
	if !h.run(20, reopened) {
		h.dumpState("backoff")
		t.Fatalf("the ladder has attempts left; the next must open on a survivor once the backoff is due")
	}
	if h.clk.Now().Before(due) {
		t.Fatalf("the next attempt opened at %s, before the backoff due at %s", h.clk.Now().Format(time.RFC3339), due.Format(time.RFC3339))
	}
	if block := h.findBlock(h.revBad.Name); block == nil || block.State != workloadtypes.RetryBlockRetryInProgress || block.AttemptsStarted != 1 {
		t.Fatalf("block with the next attempt open = %+v, want RetryInProgress after the one attempt", block)
	}
}

// A push whose gang leaders crash after promotion, on a Component small
// enough that the budget lets the roll move every gang: with
// maxUnavailable 1 and minReadySeconds 0 the second gang's start is
// admitted while the first still serves, so both gangs end on the
// crashing revision and the Component's current revision follows them.
// From then on nothing is left for the roll to admit, so no budget hold
// is recorded, and the crashing leaders disagree with no current
// revision. The product must still say why the Component is down: a row
// on the crashing revision reads Failed naming the crash, and an
// InstanceFailed warning names the Instance.

// TestCrashAfterPromotion_WholeGangComponentMovedSaysWhy pins that rule
// on two leader+worker gangs under RecreatePod maxUnavailable 1 whose
// pushed leader comes back Ready between its crashes.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestCrashAfterPromotion_WholeGangComponentMovedSaysWhy(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.replicas = replicas
	noRepair := workloadtypes.RestartPolicyNone
	h.lifecycle.RestartPolicy = &noRepair
	// The leader serves long enough after promotion for the roll to move
	// the second gang before it dies, and only the leader dies; it dies
	// inside the stuck-pod grace, as a crash a few seconds after a
	// promotion reads on a cluster.
	h.crashAfterServed = 10
	h.crashLeaderOnly = true
	h.stuckGrace = 10 * time.Minute
	h.stepCap = recoveryStepFloor
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	moved, crashed := false, false
	saysWhy := func() bool {
		for _, s := range h.irStatuses() {
			if s.Phase == workloadtypes.InstancePhaseFailed && s.RunningRevision == revCrash.Name {
				return true
			}
		}
		return false
	}
	// A repair may delete the crashed leader in the pass that saw it
	// crash, so the crash is read off the kubelet model's ledger, which
	// only a crash image writes to.
	h.runWithInvariant(200, saysWhy, func() {
		moved = moved || h.currentRevision == revCrash.Name
		crashed = crashed || len(h.crashes) > 0
	})
	if !moved {
		h.dumpState("roll")
		t.Fatalf("the roll did not move both gangs onto the crashing revision; the story did not run")
	}
	if !crashed {
		h.dumpState("no crash")
		t.Fatalf("the promoted revision never crashed; the story did not run")
	}
	if !saysWhy() {
		h.dumpState("silent")
		t.Fatalf("no row on the crashing revision %s reads Failed: status never said why the Component is down (holds=%d, failed warnings=%v, held warnings=%v)",
			revCrash.Name, len(h.holds), h.failedWarnings, h.heldWarnings)
	}
	if len(h.failedWarnings) == 0 {
		t.Fatalf("no InstanceFailed warning named the crashed gang; warnings=%v", h.failedWarnings)
	}
}

// A push whose gang leaders crash after promotion, on a Component large
// enough that the budget stops the roll before every gang has moved,
// under RecreateInstanceOnPodRestart: the policy rebuilds a gang whose
// runner restarted after Ready, and the leader dies again a few passes
// after every rebuild, inside the stuck-pod grace, so no pod ever reads
// as wedged and the repair alone would rebuild the gang forever. The
// running revision's retry ladder counts each crash and paces each
// rebuild: the leader's first comeback releases the gang's slot and the
// roll admits one further start, the ladder holds after its attempts
// with a RetryHeld warning, the crashed gang parks Failed naming the
// crash with an InstanceFailed warning, no repair opens on the revision
// from the hold on, and the roll keeps its floor. A corrected revision
// then lands on every gang.

// TestCrashAfterPromotion_GangPushStopsAtItsBudgetAndSaysWhy pins that
// rule on leader+worker gangs under RecreatePod maxUnavailable 1 and
// under SurgeThenDrain maxSurge 1.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before, instance/Ready/gate.deny[Held]/before
func TestCrashAfterPromotion_GangPushStopsAtItsBudgetAndSaysWhy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		replicas   int32
		strategy   workloadtypes.UpdateStrategyType
		offAllowed int
	}{
		// offAllowed leaves one gang on the running revision: the budget's
		// arm, the start admitted while the promoted gang still serves under
		// RecreatePod, and the one start the first comeback admits.
		{name: "four gangs under RecreatePod maxUnavailable 1", replicas: 4, strategy: workloadtypes.UpdateStrategyRecreatePod, offAllowed: 3},
		{name: "three gangs under SurgeThenDrain maxSurge 1", replicas: 3, strategy: workloadtypes.UpdateStrategySurgeThenDrain, offAllowed: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
			h.replicas = tc.replicas
			repair := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &repair
			// The leader serves long enough for the roll to reach the next
			// gang before it dies, only the leader dies, and it dies well
			// inside the stuck-pod grace.
			h.crashAfterServed = 4
			h.crashLeaderOnly = true
			h.stuckGrace = 10 * time.Minute
			// The roll waits out the stuck-pod grace after each promote;
			// the leaders keep serving and dying meanwhile.
			h.stepCap = recoveryStepFloor
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, tc.replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", tc.replicas)
			}

			revCrash := h.crashRevision(flapAfterServingImage)
			crashed, offAtCrash := false, 0
			restartsAtHeld := -1
			saysWhy := func() bool {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed && s.RunningRevision == revCrash.Name {
						return len(h.failedWarnings) > 0
					}
				}
				return false
			}
			h.runWithInvariant(80, func() bool { return restartsAtHeld >= 0 && saysWhy() }, func() {
				off := int(tc.replicas) - h.instancesServingOn(goodImage)
				if off > tc.offAllowed {
					h.dumpState("roll past the budget")
					t.Fatalf("%d Instances are off the running revision, budget %d: the roll kept replacing gangs with a revision that crashes", off, tc.offAllowed)
				}
				if crashed && off > offAtCrash+1 {
					h.dumpState("roll continued after the crash")
					t.Fatalf("more than the one start the comeback admits left the running revision after a promoted gang crashed: %d off now, %d at the crash", off, offAtCrash)
				}
				if !crashed && h.promotedPodCrashed(revCrash) {
					crashed, offAtCrash = true, off
				}
				if restartsAtHeld < 0 && len(h.heldWarnings) > 0 {
					restartsAtHeld = h.restartsRecorded()
				}
			})
			if !crashed {
				h.dumpState("no crash")
				t.Fatalf("the promoted revision never crashed; the story did not run")
			}
			if restartsAtHeld < 0 {
				h.dumpState("ladder never held")
				t.Fatalf("the retry ladder never held the crashing revision %s: no RetryHeld warning (failed warnings=%v, repairs=%d)", revCrash.Name, h.failedWarnings, h.restartsRecorded())
			}
			if !saysWhy() {
				h.dumpState("silent")
				t.Fatalf("no row on the crashing revision %s reads Failed with an InstanceFailed warning (failed warnings=%v, held warnings=%v)", revCrash.Name, h.failedWarnings, h.heldWarnings)
			}
			// A repair in flight owns the passes it runs in; the roll reports
			// its hold once the pass reaches the update pass again: the
			// budget's, or the ladder's when the ladder denies the starts
			// before the budget is asked. A held ladder that leaves the pass
			// nothing to run is itself the status that says why.
			h.run(20, func() bool { return h.lastHold() != nil || h.heldOn(revCrash.Name) })
			if got := h.restartsRecorded(); got != restartsAtHeld {
				h.dumpState("repair after the hold")
				t.Fatalf("repairs opened after the ladder held: %d at the hold, %d after", restartsAtHeld, got)
			}
			hold := h.lastHold()
			if hold != nil && (hold.Target != revCrash.Name || (hold.Gate != workloadtypes.RolloutHoldGateBudget && hold.Gate != workloadtypes.RolloutHoldGateRetryBlock && hold.Gate != workloadtypes.RolloutHoldGateHeld)) {
				h.dumpState("hold")
				t.Fatalf("the Component must report a Budget, RetryBlock or Held hold on %s, got %+v", revCrash.Name, hold)
			}
			if hold == nil && !h.heldOn(revCrash.Name) {
				h.dumpState("hold")
				t.Fatalf("the Component must report a Budget hold on %s or hold its ladder", revCrash.Name)
			}
			if floor := int(tc.replicas) - tc.offAllowed; h.instancesServingOn(goodImage) < floor {
				h.dumpState("floor")
				t.Fatalf("the running revision serves on %d gangs, floor %d", h.instancesServingOn(goodImage), floor)
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(120, func() bool { return h.settledOn(h.revFixed, tc.replicas) }) {
				h.dumpState("corrected revision")
				t.Fatalf("the corrected revision did not land on every gang")
			}
		})
	}
}

// A break of a pod set that held the crash window is a steady-state
// repair, not the revision's failure: the repair opens at once, past the
// stuck-pod grace, and the running revision's retry ladder records
// nothing. Two breaks read so: a pod of a long-serving Instance pointed at
// an image that crashes at start, and a promoted pod set on the
// revision's own image whose runner first dies only after the window.

// TestSteadyStateBreak_IsRepairedAtOnceAndRecordsNothing pins that rule
// under both restart policies, on a single-pod Instance and on a
// leader+worker gang.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/pod.containerRestart/before
func TestSteadyStateBreak_IsRepairedAtOnceAndRecordsNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		multiPod bool
		policy   workloadtypes.RestartPolicy
		// late crashes the revision's own image after the pod set held the
		// window; false points a pod at an image that crashes at start.
		late bool
	}{
		{name: "single-pod Instance, pod pointed at a crashing image, policy None", policy: workloadtypes.RestartPolicyNone},
		{name: "single-pod Instance, pod pointed at a crashing image, policy RecreateInstanceOnPodRestart", policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "gang, leader pointed at a crashing image, policy None", multiPod: true, policy: workloadtypes.RestartPolicyNone},
		{name: "gang, leader pointed at a crashing image, policy RecreateInstanceOnPodRestart", multiPod: true, policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "single-pod Instance, the revision's own image dies after the window, policy None", late: true, policy: workloadtypes.RestartPolicyNone},
		{name: "single-pod Instance, the revision's own image dies after the window, policy RecreateInstanceOnPodRestart", late: true, policy: workloadtypes.RestartPolicyRecreateInstance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const replicas = 2
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(64)
			h.replicas = replicas
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			// The pod set holds the window (the stuck-pod grace, with no
			// minReadySeconds) several times over before it breaks.
			h.crashAfterServed = 6
			h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
			if tc.late {
				h.crashRevision(flapAfterServingImage)
				h.currentRevision = ""
			}
			if !h.run(60, func() bool { return h.settledOn(h.target, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled for %d instances", replicas)
			}
			for i := 0; i < 3; i++ {
				h.step()
			}
			before := map[int32]int64{}
			for _, s := range h.irStatuses() {
				before[s.Index] = s.Incarnation
			}
			h.events = nil
			const broken = int32(0)
			if !tc.late {
				h.crashPod(broken, map[bool]string{true: "leader", false: ""}[tc.multiPod], crashStartImage)
			}

			repairedAt, pass := -1, 0
			h.runWithInvariant(12, func() bool { return false }, func() {
				pass++
				if len(h.blocks) != 0 {
					h.dumpState("ladder")
					t.Fatalf("a steady-state break counted on the retry ladder: blocks=%+v", h.blocks)
				}
				if repairedAt < 0 && h.restartsRecorded() > 0 {
					repairedAt = pass
				}
			})
			if repairedAt < 0 {
				h.dumpState("no repair")
				t.Fatalf("no repair opened on the broken Instance within 12 passes (events=%v)", h.events)
			}
			rebuilt := false
			for _, s := range h.irStatuses() {
				if s.Index == broken && s.Incarnation > before[broken] {
					rebuilt = true
				}
			}
			if !rebuilt {
				h.dumpState("not rebuilt")
				t.Fatalf("the broken Instance was not rebuilt at a new incarnation")
			}
			for _, w := range append(append([]string(nil), h.failedWarnings...), h.heldWarnings...) {
				t.Fatalf("a steady-state break was escalated: %s", w)
			}
		})
	}
}

// One restart of a promoted runner is not a crash of the revision: under
// RecreateInstanceOnPodRestart the policy rebuilds the Instance once, at
// once, and under restart policy None the kubelet's restart is the whole
// repair; the running revision's retry ladder records nothing, no row
// reads Failed, nothing is escalated or held, and the roll lands the
// revision on every Instance. The kubelet dates the restart before the
// pass that reads it, as it does on a cluster, and the runner dies ten
// seconds after its Instance entered Ready, inside the crash window.

// TestCrashOnceAfterPromotion_IsNeverACrashOfTheRevision pins that rule
// under both restart policies, on single-pod Instances and on
// leader+worker gangs, under both rolling budgets.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestCrashOnceAfterPromotion_IsNeverACrashOfTheRevision(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		multiPod bool
		replicas int32
		policy   workloadtypes.RestartPolicy
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, policy RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategySurgeThenDrain, replicas: 4, policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, policy RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategyRecreatePod, replicas: 4, policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "two leader+worker gangs under RecreatePod maxUnavailable 1, policy RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true, replicas: 2, policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "two leader+worker gangs under SurgeThenDrain maxSurge 1, policy RecreateInstanceOnPodRestart", strategy: workloadtypes.UpdateStrategySurgeThenDrain, multiPod: true, replicas: 2, policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, policy None", strategy: workloadtypes.UpdateStrategyRecreatePod, replicas: 4, policy: workloadtypes.RestartPolicyNone},
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, policy None", strategy: workloadtypes.UpdateStrategySurgeThenDrain, replicas: 4, policy: workloadtypes.RestartPolicyNone},
		{name: "two leader+worker gangs under RecreatePod maxUnavailable 1, policy None", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true, replicas: 2, policy: workloadtypes.RestartPolicyNone},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			replicas := tc.replicas
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			h.crashLeaderOnly = tc.multiPod
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			h.stepFloor = 5 * time.Second
			h.kubeletLag = time.Second
			h.crashAfterServed = 2
			h.crashOnceInComponent = true
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
			h.useRollingBudget(tc.strategy)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revOnce := h.crashRevision(crashOnceAfterServingImage)
			var restartedUID types.UID
			restartedIndex := int32(-1)
			rebuilds := 0
			h.runWithInvariant(400, func() bool {
				return restartedIndex >= 0 && h.settledOn(revOnce, replicas) && h.restartsRecorded() == rebuilds && !h.repairInFlight()
			}, func() {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState("failed row")
						t.Fatalf("Instance %d reads Failed for a runner the kubelet restarted once (events=%v)", s.Index, h.events)
					}
				}
				for _, w := range append(append([]string(nil), h.failedWarnings...), h.heldWarnings...) {
					t.Fatalf("one restart of a promoted runner was escalated: %s", w)
				}
				if b := h.findBlock(revOnce.Name); b != nil {
					h.dumpState("counted")
					t.Fatalf("one restart of a promoted runner counted on %s's ladder: %+v", revOnce.Name, *b)
				}
				for idx := range h.crashedInstances {
					if restartedIndex < 0 {
						restartedIndex = idx
					}
				}
				for _, pod := range h.livePods() {
					if h.crashes[wedgeKey(pod)] > 0 && restartedUID == "" {
						restartedUID = pod.UID
					}
				}
				if restartedIndex >= 0 && tc.policy == workloadtypes.RestartPolicyRecreateInstance && rebuilds == 0 {
					rebuilds = h.restartsRecorded()
				}
			})
			if restartedIndex < 0 {
				h.dumpState("no crash")
				t.Fatalf("the promoted pod never crashed; the story did not run")
			}
			if !h.settledOn(revOnce, replicas) {
				h.dumpState("roll stalled")
				t.Fatalf("the roll did not land %s on every Instance; last hold %+v", revOnce.Name, h.lastHold())
			}
			var restarted *corev1.Pod
			for _, pod := range h.livePods() {
				if pod.UID == restartedUID {
					restarted = pod
				}
			}
			switch tc.policy {
			case workloadtypes.RestartPolicyRecreateInstance:
				if got := h.restartsRecorded(); got != 1 {
					h.dumpState("rebuilds")
					t.Fatalf("RecreateInstanceOnPodRestart rebuilt Instance %d %d times for one restart (events=%v)", restartedIndex, got, h.events)
				}
				for _, pod := range h.livePods() {
					if h.crashes[wedgeKey(pod)] > 0 {
						t.Fatalf("the pod the kubelet restarted once was not replaced under RecreateInstanceOnPodRestart: %s", pod.Name)
					}
				}
			default:
				if got := h.restartsRecorded(); got != 0 {
					t.Fatalf("restart policy None opened %d repair(s) for a runner the kubelet restarted (events=%v)", got, h.events)
				}
				if restarted == nil {
					t.Fatalf("the pod the kubelet restarted once must keep its identity under restart policy None; %s is gone", restartedUID)
				}
			}
		})
	}
}

// One kill of a serving runner, seconds after its Instance entered Ready
// and with no roll in flight, is not a crash of the running revision:
// under restart policy None the kubelet's restart is the whole repair and
// under RecreateInstanceOnPodRestart the policy rebuilds the Instance
// once, at once; the running revision's retry ladder records nothing, no
// row reads Failed and nothing is escalated or held.

// TestRunnerKilledOnceAfterReady_IsNeverACrashOfTheRevision pins that
// rule under both restart policies, on a single-pod Instance and on a
// leader+worker gang.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRunnerKilledOnceAfterReady_IsNeverACrashOfTheRevision(t *testing.T) {
	for _, tc := range []struct {
		name     string
		multiPod bool
		policy   workloadtypes.RestartPolicy
	}{
		{name: "single-pod Instance, policy None", policy: workloadtypes.RestartPolicyNone},
		{name: "single-pod Instance, policy RecreateInstanceOnPodRestart", policy: workloadtypes.RestartPolicyRecreateInstance},
		{name: "gang, the leader killed, policy None", multiPod: true, policy: workloadtypes.RestartPolicyNone},
		{name: "gang, the leader killed, policy RecreateInstanceOnPodRestart", multiPod: true, policy: workloadtypes.RestartPolicyRecreateInstance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const replicas = int32(2)
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			policy := tc.policy
			h.lifecycle.RestartPolicy = &policy
			h.stepFloor = 5 * time.Second
			h.kubeletLag = time.Second
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
			h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}
			var victim *corev1.Pod
			for _, pod := range h.livePods() {
				if idx, ok := query.InstanceIdxFromLabels(pod); ok && idx == 0 && (!tc.multiPod || strings.Contains(pod.Name, "leader")) {
					victim = pod
				}
			}
			if victim == nil {
				t.Fatalf("no pod of Instance 0 to kill")
			}
			h.killRunnerOnce(victim)
			h.events = nil
			h.runWithInvariant(60, func() bool {
				return h.crashes[wedgeKey(victim)] > 0 && h.settledOn(h.revV1, replicas) && !h.repairInFlight()
			}, func() {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState("failed row")
						t.Fatalf("Instance %d reads Failed for a runner killed once (events=%v)", s.Index, h.events)
					}
				}
				for _, w := range append(append([]string(nil), h.failedWarnings...), h.heldWarnings...) {
					t.Fatalf("one kill of a serving runner was escalated: %s", w)
				}
				if len(h.blocks) != 0 {
					h.dumpState("counted")
					t.Fatalf("one kill of a serving runner counted on a retry ladder: %+v", h.blocks)
				}
			})
			if h.crashes[wedgeKey(victim)] == 0 {
				t.Fatalf("the kubelet model never killed %s; the story did not run", victim.Name)
			}
			if !h.settledOn(h.revV1, replicas) {
				h.dumpState("not settled")
				t.Fatalf("the Component did not settle after one kill of %s (events=%v)", victim.Name, h.events)
			}
			alive := false
			for _, pod := range h.livePods() {
				if pod.UID == victim.UID {
					alive = true
				}
			}
			switch tc.policy {
			case workloadtypes.RestartPolicyRecreateInstance:
				if got := h.restartsRecorded(); got != 1 {
					t.Fatalf("RecreateInstanceOnPodRestart rebuilt the Instance %d times for one kill (events=%v)", got, h.events)
				}
				if alive {
					t.Fatalf("the killed pod %s was not replaced under RecreateInstanceOnPodRestart", victim.Name)
				}
			default:
				if got := h.restartsRecorded(); got != 0 {
					t.Fatalf("restart policy None opened %d repair(s) for a runner killed once (events=%v)", got, h.events)
				}
				if !alive {
					t.Fatalf("the killed pod %s must keep its identity under restart policy None", victim.Name)
				}
			}
		})
	}
}

// A repair whose rebuilt pod no node has room for stays open for as long
// as the scheduler refuses it, its deadline parked by the scheduler hold.
// The update attempt already in flight on another Instance keeps
// advancing beside it: its replacement gets the serving gate once it is
// ContainersReady, so the attempt never runs out its deadline with a
// healthy replacement held out of rotation and no row reads Failed. Under
// maxUnavailable 1 the attempt completes while the repair waits; under
// maxUnavailable 0 the Instance under repair holds the floor, so the
// replacement serves beside its source. Once the rebuilt pod places, the
// repair completes and the roll lands on every Instance.

// TestRepairWaitingOnPlacement_UpdateInFlightKeepsAdvancing pins that
// rule under both budgets, past the operation deadline.
//
// Cells: instance/Update/Surge/pod.containersReady[target]/before
func TestRepairWaitingOnPlacement_UpdateInFlightKeepsAdvancing(t *testing.T) {
	const replicas = int32(3)
	const deadline = 4 * recoveryStepFloor
	for _, tc := range []struct {
		name           string
		maxUnavailable int
		// completes: the attempt reaches Ready on the target while the
		// repair waits; otherwise its replacement serves beside its source.
		completes bool
	}{
		{name: "maxUnavailable 1, the attempt completes while the repair waits", maxUnavailable: 1, completes: true},
		{name: "maxUnavailable 0, the replacement serves beside its source", maxUnavailable: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			policy := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &policy
			h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: deadline}
			h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
			maxUnavailable := intstr.FromInt(tc.maxUnavailable)
			h.lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &maxUnavailable
			if !h.run(80, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			h.setTarget(h.revFixed, fixedImage)
			hash := query.RevisionOf(h.revFixed).Hash()
			// The repair opens on the pass that first reads a replacement
			// ContainersReady: the runner of an Instance already promoted
			// onto the target dies on the kubelet step that starts the
			// replacement, and no node has room for its rebuilt pod.
			var victim, replacement *corev1.Pod
			h.runWithInvariant(60, func() bool { return victim != nil }, func() {
				if victim != nil {
					return
				}
				var promoted, starting *corev1.Pod
				for _, pod := range h.livePods() {
					if pod.Labels[query.LabelRevisionHash] != hash {
						continue
					}
					switch {
					case h.promotedOn(pod):
						promoted = pod
					case pod.Status.Phase == "":
						starting = pod
					}
				}
				if promoted == nil || starting == nil {
					return
				}
				victim, replacement = promoted, starting
				h.killRunnerOnce(victim)
				h.unplaceable = map[string]bool{victim.Name: true}
			})
			if victim == nil {
				h.dumpState("no trigger")
				t.Fatalf("the roll never started a replacement beside an Instance promoted onto the target")
			}
			repairIdx, surgeIdx := instanceIndexOf(victim), instanceIndexOf(replacement)
			row := func(idx int32) *workloadtypes.InstanceStatus {
				for _, s := range h.irStatuses() {
					if s.Index == idx {
						return &s
					}
				}
				return nil
			}

			until := h.clk.Now().Add(3 * deadline)
			h.runWithInvariant(60, func() bool { return !h.clk.Now().Before(until) }, func() {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed {
						h.dumpState("failed row")
						t.Fatalf("Instance %d reads Failed while the repair of Instance %d waits on placement (warnings=%v)", s.Index, repairIdx, h.failedWarnings)
					}
				}
			})
			if h.clk.Now().Before(until) {
				h.dumpState("deadline not crossed")
				t.Fatalf("the story stopped at %s, before the operation deadline had passed", h.clk.Now())
			}
			if r := row(repairIdx); r == nil || r.Phase != workloadtypes.InstancePhaseRestarting {
				h.dumpState("repair closed")
				t.Fatalf("the repair of Instance %d must stay open while its rebuilt pod has no room; got %+v", repairIdx, r)
			}
			stored := &corev1.Pod{}
			if err := h.c.Get(h.ctx, client.ObjectKeyFromObject(replacement), stored); err != nil || !podreadiness.IsServing(stored) {
				h.dumpState("replacement out of rotation")
				t.Fatalf("the replacement %s must serve while the repair waits (err=%v)", replacement.Name, err)
			}
			r := row(surgeIdx)
			if tc.completes {
				if r == nil || r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil || r.RunningRevision != h.revFixed.Name {
					h.dumpState("attempt not complete")
					t.Fatalf("Instance %d must complete its update while the repair waits; got %+v", surgeIdx, r)
				}
			} else {
				if r == nil || r.Operation == nil || r.Operation.Step != workloadtypes.UpdateStepSurge {
					h.dumpState("attempt moved past the floor")
					t.Fatalf("Instance %d must hold at Step=Surge below the floor; got %+v", surgeIdx, r)
				}
				if h.instancesServingOn(goodImage) < int(replicas)-1 {
					h.dumpState("source out of rotation")
					t.Fatalf("the source of Instance %d must stay in rotation below the floor", surgeIdx)
				}
			}

			delete(h.unplaceable, victim.Name)
			if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) && !h.repairInFlight() }) {
				h.dumpState("after placement")
				t.Fatalf("the repair did not complete and the roll did not land once the rebuilt pod placed")
			}
		})
	}
}

// TestRunnerKilledTwiceAfterPromotion_ServesTheWindowAndTheRollResumes
// pins the floor's release for a promoted runner killed more than once
// under restart policy None: the row never leaves Ready, so its anchor
// stays where promotion set it and the kubelet's record reads the runner
// as restarted again from the second kill on. The Instance holds its slot
// while the pod is down and while it is Ready again for less than the
// window, so no further source leaves rotation; once the pod has held
// Ready for the window it serves, the floor lifts and the roll lands the
// revision on every Instance. The pod keeps its identity throughout.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Update/Surge/gate.deny[Budget]/before
func TestRunnerKilledTwiceAfterPromotion_ServesTheWindowAndTheRollResumes(t *testing.T) {
	const replicas = int32(4)
	// No minReadySeconds: the stuck-pod grace alone is the window.
	const window = 90 * time.Second
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = replicas
	noRepair := workloadtypes.RestartPolicyNone
	h.lifecycle.RestartPolicy = &noRepair
	h.stuckGrace = window
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(80, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	h.setTarget(h.revFixed, fixedImage)
	hash := query.RevisionOf(h.revFixed).Hash()
	var victimUID types.UID
	victimIndex := int32(-1)
	kills, heldInsideWindow := 0, false
	var healedAt time.Time
	// passStart is the clock the pass under inspection ran at: the
	// invariant runs after the step moved the clock on.
	passStart := h.clk.Now()
	holds := h.notServingHolds()
	h.runWithInvariant(200, func() bool { return h.settledOn(h.revFixed, replicas) }, func() {
		defer func() {
			holds = h.notServingHolds()
			passStart = h.clk.Now()
		}()
		var victim *corev1.Pod
		for _, pod := range h.livePods() {
			if victimUID != "" {
				if pod.UID == victimUID {
					victim = pod
				}
				continue
			}
			// The kills land on the first pod promoted onto the pushed
			// revision.
			if idx, ok := query.InstanceIdxFromLabels(pod); ok && pod.Labels[query.LabelRevisionHash] == hash && h.promotedOn(pod) {
				victimUID, victimIndex, victim = pod.UID, idx, pod
			}
		}
		if victimUID == "" {
			return
		}
		if victim == nil {
			h.dumpState("victim gone")
			t.Fatalf("the killed pod %s must keep its identity under restart policy None", victimUID)
		}
		// The first kill lands once another Instance's surge is in flight,
		// so the drain it owes is what the floor withholds; the second once
		// the runner is Ready again after the first.
		surgeInFlight := false
		for _, s := range h.irStatuses() {
			if s.Index != victimIndex && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate && s.Operation.Step == workloadtypes.UpdateStepSurge {
				surgeInFlight = true
			}
		}
		ready := podConditionTrue(victim, corev1.PodReady)
		switch {
		case kills == 0 && ready && surgeInFlight, kills == 1 && h.crashes[wedgeKey(victim)] == 1 && ready:
			h.killRunnerOnce(victim)
			kills++
		case kills == 2 && h.crashes[wedgeKey(victim)] == 2 && ready && healedAt.IsZero():
			healedAt = podReadyTransition(victim)
		}
		if h.notServingHolds() == holds {
			return
		}
		hold := h.lastHold()
		if !holdNamesInstance(hold, victimIndex) {
			return
		}
		if !healedAt.IsZero() && !passStart.Before(healedAt.Add(window)) {
			h.dumpState("held while serving")
			t.Fatalf("the roll was held on Instance %d, Ready again since %s, at %s: a pod Ready for the window serves and releases its slot: %q",
				victimIndex, healedAt.Format(time.RFC3339), passStart.Format(time.RFC3339), hold.Reason)
		}
		if kills > 0 && strings.Contains(hold.Reason, "no source leaves rotation") {
			heldInsideWindow = true
		}
	})
	if kills < 2 || healedAt.IsZero() {
		h.dumpState("no comeback")
		t.Fatalf("the promoted runner was killed %d time(s) and came back at %v; the story did not run", kills, healedAt)
	}
	if !heldInsideWindow {
		h.dumpState("no hold")
		t.Fatalf("no pass withheld the drain on Instance %d while its killed runner was inside the window", victimIndex)
	}
	if !h.settledOn(h.revFixed, replicas) {
		h.dumpState("roll stalled")
		t.Fatalf("the roll did not land %s on every Instance after Instance %d served the window; last hold %+v", h.revFixed.Name, victimIndex, h.lastHold())
	}
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseFailed {
			h.dumpState("failed row")
			t.Fatalf("Instance %d reads Failed for a runner the kubelet restarted", s.Index)
		}
	}
	if got := h.restartsRecorded(); got != 0 {
		t.Fatalf("restart policy None opened %d repair(s) for a runner killed twice (events=%v)", got, h.events)
	}
	alive := false
	for _, pod := range h.livePods() {
		if pod.UID == victimUID {
			alive = true
		}
	}
	if !alive {
		t.Fatalf("the killed pod %s must keep its identity under restart policy None", victimUID)
	}
}

// A pushed revision whose runner dies once on every set after it is
// Ready, under RecreateInstanceOnPodRestart: the policy rebuilds the
// first set at once, and from the rebuilt set's death on the running
// revision's retry ladder counts the crash and paces the rebuild, so the
// status says why before any further crash-revision pod is created, the
// ladder holds after its attempts, and nothing rebuilds the revision past
// the hold: a rebuild the attempt had already opened when the hold landed
// reads the record again before its first create and builds nothing. The
// runner exits cleanly, as a runner that stops itself does.

// TestCrashAfterPromotion_EverySetDiesOnceAfterReady_LadderSaysWhy pins
// that rule on single-pod Instances and on leader+worker gangs, under
// SurgeThenDrain maxSurge 1 and RecreatePod maxUnavailable 1.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Held]/before
func TestCrashAfterPromotion_EverySetDiesOnceAfterReady_LadderSaysWhy(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		multiPod bool
		exitCode int32
		// atomic drives the batched status writer the InferenceReplica
		// adapter wires, the path a gang surge promotes its target through.
		atomic bool
	}{
		{name: "four single-pod Instances under SurgeThenDrain maxSurge 1, clean exit", strategy: workloadtypes.UpdateStrategySurgeThenDrain, exitCode: 0},
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, clean exit", strategy: workloadtypes.UpdateStrategyRecreatePod, exitCode: 0},
		{name: "four leader+worker gangs under SurgeThenDrain maxSurge 1, clean exit", strategy: workloadtypes.UpdateStrategySurgeThenDrain, multiPod: true, exitCode: 0},
		{name: "four leader+worker gangs under SurgeThenDrain maxSurge 1, clean exit, batched status writes", strategy: workloadtypes.UpdateStrategySurgeThenDrain, multiPod: true, exitCode: 0, atomic: true},
		{name: "four leader+worker gangs under RecreatePod maxUnavailable 1, clean exit", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true, exitCode: 0},
		{name: "four leader+worker gangs under RecreatePod maxUnavailable 1, clean exit, batched status writes", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true, exitCode: 0, atomic: true},
		{name: "four leader+worker gangs under RecreatePod maxUnavailable 1, exit 1", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true, exitCode: 1},
	}
	const replicas = int32(4)
	const attempts = int32(3)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(512)
			h.atomicStatus = tc.atomic
			h.replicas = replicas
			h.crashLeaderOnly = tc.multiPod
			rebuild := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &rebuild
			h.stepFloor = 5 * time.Second
			// The roll waits out the proven window after each promote; the
			// runners keep serving and dying on their own clock meanwhile.
			h.stepCap = h.stepFloor
			h.kubeletLag = time.Second
			// Every set dies twenty seconds after its Instance entered Ready,
			// inside the stuck-pod grace that bounds the crash window.
			h.crashAfterServed = 4
			h.crashEverySet = true
			code := tc.exitCode
			h.crashExitCode = &code
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: attempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
			h.useRollingBudget(tc.strategy)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revCrash := h.crashRevision(crashOnceAfterServingImage)
			seen := map[types.UID]struct{}{}
			// setsSeen records, per Instance, every crash-revision pod UID
			// any pass observed; a UID beyond the ones at the loop's first
			// sighting is a further set.
			setsSeen := map[int32]map[types.UID]struct{}{}
			setsAtLoop := map[int32]int{}
			deaths := 0
			saidWhyAt, heldAt := -1, -1
			var uidsAtHeld int
			// setsAtHold is, at the hold, the pods seen per Instance: no
			// crash-revision pod of any Instance is created past it, a
			// rebuild open at the hold included.
			setsAtHold := map[int32]int{}
			pass := 0
			parked := false
			h.runWithInvariant(400, func() bool { return heldAt >= 0 && pass >= heldAt+12 }, func() {
				pass++
				h.trackPodsOnImage(crashOnceAfterServingImage, seen)()
				for _, st := range h.irStatuses() {
					if st.Phase == workloadtypes.InstancePhaseFailed {
						parked = true
					}
				}
				for _, pod := range h.livePods() {
					idx, ok := query.InstanceIdxFromLabels(pod)
					if !ok || pod.Spec.Containers[0].Image != crashOnceAfterServingImage {
						continue
					}
					if setsSeen[idx] == nil {
						setsSeen[idx] = map[types.UID]struct{}{}
					}
					setsSeen[idx][pod.UID] = struct{}{}
				}
				deaths = 0
				for idx, n := range h.crashedInstances {
					if n > deaths {
						deaths = n
					}
					if n >= 2 {
						if _, noted := setsAtLoop[idx]; !noted {
							setsAtLoop[idx] = len(setsSeen[idx])
						}
					}
				}
				b := h.findBlock(revCrash.Name)
				saysWhy := b != nil || len(h.heldWarnings) > 0 || len(h.failedWarnings) > 0
				if saysWhy && saidWhyAt < 0 {
					saidWhyAt = pass
				}
				if len(h.heldWarnings) > 0 && heldAt < 0 {
					heldAt, uidsAtHeld = pass, len(seen)
					for idx, n := range setsSeen {
						setsAtHold[idx] = len(n)
					}
				}
				// Once an Instance's rebuilt set has died too, the revision
				// is looping: the ladder counts it before a third set of that
				// Instance is built.
				for idx, at := range setsAtLoop {
					if len(setsSeen[idx]) > at && saidWhyAt < 0 {
						h.dumpState("third set before any word")
						t.Fatalf("Instance %d got a further crash-revision set (%d pods seen for it, %d at its second death) before the status said why", idx, len(setsSeen[idx]), at)
					}
				}
				if heldAt >= 0 && len(seen) > uidsAtHeld {
					for idx, n := range setsSeen {
						if len(n) > setsAtHold[idx] {
							h.dumpState("rebuilt after the hold")
							t.Fatalf("a crash-revision pod of Instance %d was created after the revision was held (%d pods, %d at the hold); a repair open at the hold reads the record before its first create and builds nothing on a held revision", idx, len(seen), uidsAtHeld)
						}
					}
				}
				if b != nil && b.AttemptsStarted > attempts {
					t.Fatalf("the ladder counted %d attempts, bound %d", b.AttemptsStarted, attempts)
				}
			})
			if deaths < 2 {
				h.dumpState("no loop")
				t.Fatalf("the story did not run: %d crash-revision pod(s) died", deaths)
			}
			if saidWhyAt < 0 {
				h.dumpState("silent")
				t.Fatalf("the status never said why: no RetryBlock for %s, no RetryHeld or InstanceFailed warning (deaths=%d, pods=%d)", revCrash.Name, deaths, len(seen))
			}
			if heldAt < 0 {
				h.dumpState("never held")
				t.Fatalf("the ladder never held %s (deaths=%d, pods=%d, blocks=%+v)", revCrash.Name, deaths, len(seen), h.blocks)
			}
			b := h.findBlock(revCrash.Name)
			if b == nil || b.State != workloadtypes.RetryBlockHeld || b.AttemptsStarted != attempts {
				t.Fatalf("the held ladder must record %d attempts, got %+v", attempts, b)
			}
			// The row the hold parks reads Failed with an InstanceFailed
			// warning naming the crash; a parked row whose pod set comes up
			// again may resume Ready under the hold, which keeps saying why.
			if !parked || len(h.failedWarnings) == 0 {
				h.dumpState("no Failed row")
				t.Fatalf("a row on the held revision must read Failed with an InstanceFailed warning (failed warnings=%v)", h.failedWarnings)
			}
		})
	}
}

// The kubelet can be read between its writes: the runner's new run is on
// the container status and the run that ended is not on it yet. The
// policy's first rebuild of a promoted set read that way must still
// leave the row a failure record naming the runner, or the rebuilt
// set's own death reads as a first death again and the policy rebuilds
// it at once, outside the ladder, with no hold naming the Instance.
// Three single-pod Instances are pushed onto a revision whose runner
// exits twenty seconds after every promotion; the first death of each
// Instance, or every death, is read before the kubelet published the
// termination. Every rebuild the policy opens records the runner on the
// row; once an Instance's rebuilt set has died, every further
// crash-revision pod of it is built only after the revision's retry
// record counted that death and a hold named the Instance while its row
// waited (the ladder's hold as the attempt's rebuild, or the roll's
// budget or floor hold as an Instance not serving); the ladder holds
// after its attempts and nothing is built past the hold, a rebuild the
// attempt had already opened when the hold landed included.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[RetryBlock]/before, instance/Ready/gate.deny[Held]/before
func TestCrashAfterPromotion_RebuildReadBeforeTheExitIsPublished_LadderNamesTheRebuiltSet(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		// lagsFor is how many of an Instance's deaths the kubelet model
		// first reports with the new run's start alone.
		lagsFor int
	}{
		{name: "three single-pod Instances under RecreatePod maxUnavailable 1, the first death of each read early", strategy: workloadtypes.UpdateStrategyRecreatePod, lagsFor: 1},
		{name: "three single-pod Instances under RecreatePod maxUnavailable 1, every death read early", strategy: workloadtypes.UpdateStrategyRecreatePod, lagsFor: math.MaxInt32},
		{name: "three single-pod Instances under SurgeThenDrain maxSurge 1, the first death of each read early", strategy: workloadtypes.UpdateStrategySurgeThenDrain, lagsFor: 1},
	}
	const replicas = int32(3)
	const attempts = int32(3)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(512)
			h.replicas = replicas
			rebuild := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &rebuild
			h.stepFloor = 5 * time.Second
			h.stepCap = h.stepFloor
			h.kubeletLag = time.Second
			// Every set dies twenty seconds after its Instance entered Ready,
			// inside the stuck-pod grace that bounds the crash window.
			h.crashAfterServed = 4
			h.crashEverySet = true
			h.terminationLagsFor = tc.lagsFor
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: attempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
			h.useRollingBudget(tc.strategy)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revCrash := h.crashRevision(crashOnceAfterServingImage)
			seen := map[types.UID]struct{}{}
			// setsSeen records, per Instance, every crash-revision pod UID
			// any pass observed.
			setsSeen := map[int32]map[types.UID]struct{}{}
			// setsAtLoop is, per Instance, how many of its sets had been
			// seen when its rebuilt set died; a further set is the
			// ladder's to admit and name first.
			setsAtLoop := map[int32]int{}
			// named marks the Instances the status named while their row
			// waited after their rebuilt set died, beside the revision's
			// retry record: the ladder's hold as the attempt's rebuild, or
			// the roll's budget or floor hold as an Instance not serving.
			named := map[int32]bool{}
			holds := len(h.holds)
			deaths, heldAt, pass := 0, -1, 0
			var uidsAtHeld int
			setsAtHold := map[int32]int{}
			h.runWithInvariant(400, func() bool { return heldAt >= 0 && pass >= heldAt+12 }, func() {
				pass++
				h.trackPodsOnImage(crashOnceAfterServingImage, seen)()
				rows := map[int32]workloadtypes.InstanceStatus{}
				for _, s := range h.irStatuses() {
					rows[s.Index] = s
					if s.Phase == workloadtypes.InstancePhaseRestarting && s.RunningRevision == revCrash.Name &&
						(s.LastFailure == nil || s.LastFailure.ContainerName != constants.MainContainerName) {
						h.dumpState("rebuild without a record")
						t.Fatalf("Instance %d is being rebuilt on %s with no failure record naming its runner (%+v); the rebuilt set's death could not be read as the set's", s.Index, revCrash.Name, s.LastFailure)
					}
				}
				for _, pod := range h.livePods() {
					idx, ok := query.InstanceIdxFromLabels(pod)
					if !ok || pod.Spec.Containers[0].Image != crashOnceAfterServingImage {
						continue
					}
					if setsSeen[idx] == nil {
						setsSeen[idx] = map[types.UID]struct{}{}
					}
					setsSeen[idx][pod.UID] = struct{}{}
				}
				deaths = 0
				for idx, n := range h.crashedInstances {
					deaths = max(deaths, n)
					if n >= 2 {
						if _, noted := setsAtLoop[idx]; !noted {
							setsAtLoop[idx] = len(setsSeen[idx])
						}
					}
				}
				for ; holds < len(h.holds); holds++ {
					hold := h.holds[holds]
					if h.findBlock(revCrash.Name) == nil {
						continue
					}
					for idx := range setsAtLoop {
						if rows[idx].Phase == workloadtypes.InstancePhaseRestarting {
							continue
						}
						if holdNamesInstance(&hold, idx) || slices.Contains(namedRebuilds(hold.Reason), idx) {
							named[idx] = true
						}
					}
				}
				for idx, at := range setsAtLoop {
					if len(setsSeen[idx]) > at && !named[idx] {
						h.dumpState("rebuilt unannounced")
						t.Fatalf("Instance %d got a further crash-revision pod after its rebuilt set died (%d pods seen, %d at that death) before the status named it beside the revision's retry record; holds=%v", idx, len(setsSeen[idx]), at, h.holds)
					}
				}
				if len(h.heldWarnings) > 0 && heldAt < 0 {
					heldAt, uidsAtHeld = pass, len(seen)
					for idx, n := range setsSeen {
						setsAtHold[idx] = len(n)
					}
				}
				if heldAt >= 0 && len(seen) > uidsAtHeld {
					for idx, n := range setsSeen {
						if len(n) > setsAtHold[idx] {
							h.dumpState("rebuilt after the hold")
							t.Fatalf("a crash-revision pod of Instance %d was created after the revision was held (%d pods, %d at the hold); a repair open at the hold reads the record before its first create and builds nothing on a held revision", idx, len(seen), uidsAtHeld)
						}
					}
				}
				if b := h.findBlock(revCrash.Name); b != nil && b.AttemptsStarted > attempts {
					t.Fatalf("the ladder counted %d attempts, bound %d", b.AttemptsStarted, attempts)
				}
			})
			if deaths < 2 {
				h.dumpState("no loop")
				t.Fatalf("the story did not run: %d crash-revision pod(s) died", deaths)
			}
			if heldAt < 0 {
				h.dumpState("never held")
				t.Fatalf("the ladder never held %s (deaths=%d, pods=%d, blocks=%+v)", revCrash.Name, deaths, len(seen), h.blocks)
			}
			if b := h.findBlock(revCrash.Name); b == nil || b.State != workloadtypes.RetryBlockHeld || b.AttemptsStarted != attempts {
				t.Fatalf("the held ladder must record %d attempts, got %+v", attempts, b)
			}
		})
	}
}

// A canary Instance under RecreateInstanceOnPodRestart whose runner exits
// after it served, with neither minReadySeconds nor the unready-pod grace
// configured. Eight single-pod Instances under RecreatePod at
// maxUnavailable 1; a partition of seven keeps Instances 0 to 6 on the
// stable revision and Instance 7 rolls onto a revision whose runner exits
// after every set has served. The first death after Ready is the policy's
// one free rebuild. With no window configured nothing proves a rebuilt
// set by time, so every further death is the revision's own failure: the
// retry record counts attempts 1, 2 and 3, each rebuild waits for the
// backoff, the record holds with a RetryHeld warning, the row reads
// Failed with an InstanceFailed warning while the set is down, no pod is
// built past the hold, and the seven held Instances never leave the
// stable revision.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/timer.retryAt/before, instance/Ready/gate.deny[Held]/before
func TestCrashAfterPromotion_NoReadinessWindowConfigured_RebuiltSetDeathsCountUntilHeld(t *testing.T) {
	const (
		replicas = int32(8)
		canary   = replicas - 1
		attempts = int32(3)
	)
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(512)
	h.replicas = replicas
	rebuild := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &rebuild
	// Neither readiness knob is configured, so the proven window is zero.
	h.stuckGrace = 0
	h.minReadySeconds = 0
	h.stepCap = 5 * time.Second
	h.kubeletLag = time.Second
	// Every set serves twenty seconds after its Instance entered Ready,
	// then its runner exits.
	h.crashAfterServed = 4
	h.crashEverySet = true
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: attempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(200, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	// The canary step: the partition keeps Instances 0 to 6 on the stable
	// revision and Instance 7 rolls onto the crashing revision.
	partition := canary
	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &partition
	revCrash := h.crashRevision(crashOnceAfterServingImage)

	seen := map[types.UID]struct{}{}
	deaths, heldAt, pass := 0, -1, 0
	readFailed := false
	var uidsAtHeld int
	h.runWithInvariant(400, func() bool { return heldAt >= 0 && pass >= heldAt+12 }, func() {
		pass++
		h.trackPodsOnImage(crashOnceAfterServingImage, seen)()
		deaths = h.crashedInstances[canary]
		for _, s := range h.irStatuses() {
			if s.Index == canary {
				if s.Phase == workloadtypes.InstancePhaseFailed {
					readFailed = true
				}
				continue
			}
			if s.RunningRevision != h.revV1.Name || s.Operation != nil {
				h.dumpState("partition broken")
				t.Fatalf("Instance %d left the stable revision under the partition: %+v", s.Index, s)
			}
		}
		if len(h.heldWarnings) > 0 && heldAt < 0 {
			heldAt, uidsAtHeld = pass, len(seen)
		}
		if heldAt >= 0 && len(seen) > uidsAtHeld {
			h.dumpState("rebuilt after the hold")
			t.Fatalf("a crash-revision pod was created after the record held (%d pods, %d at the hold)", len(seen), uidsAtHeld)
		}
		b := h.findBlock(revCrash.Name)
		if b != nil && b.AttemptsStarted > attempts {
			t.Fatalf("the retry record counted %d attempts, bound %d", b.AttemptsStarted, attempts)
		}
		// The first set, the policy's free rebuild and one rebuild per
		// counted attempt short of the last: a further pod means a death
		// the record did not count.
		if heldAt < 0 && len(seen) > int(attempts)+1 {
			h.dumpState("rebuilt without a count")
			t.Fatalf("Instance %d got pod %d of %s after %d deaths with the retry record reading %+v: a rebuilt set's death is not counted while neither readiness knob is configured", canary, len(seen), revCrash.Name, deaths, b)
		}
	})
	if heldAt < 0 {
		h.dumpState("never held")
		t.Fatalf("the retry record never held %s (deaths=%d, pods=%d, blocks=%+v)", revCrash.Name, deaths, len(seen), h.blocks)
	}
	if b := h.findBlock(revCrash.Name); b == nil || b.State != workloadtypes.RetryBlockHeld || b.AttemptsStarted != attempts {
		t.Fatalf("the held record must count %d attempts, got %+v", attempts, b)
	}
	if !strings.Contains(h.heldWarnings[0], revCrash.Name) {
		t.Fatalf("the RetryHeld warning must name %s, got %q", revCrash.Name, h.heldWarnings[0])
	}
	if deaths != int(attempts)+1 || len(seen) != int(attempts)+1 {
		t.Fatalf("the story is one free rebuild and one rebuild per counted attempt but the last: want %d deaths and %d pods, got %d and %d", attempts+1, attempts+1, deaths, len(seen))
	}
	if !readFailed || len(h.failedWarnings) == 0 {
		h.dumpState("no Failed row")
		t.Fatalf("the held row must read Failed with an InstanceFailed warning while its set is down (failed warnings=%v)", h.failedWarnings)
	}
	if stable := h.instancesServingOn(goodImage); stable != int(canary) {
		h.dumpState("stable side")
		t.Fatalf("%d Instances serve the stable revision, want %d under the partition", stable, canary)
	}
}

// A promoted pod that dies under load and comes back between restarts:
// once the ladder holds, the row reads Failed while the pod is down and
// Ready naming the loop while it serves, and leaves that state on its own.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Held]/before, instance/Failed/pod.containersReady[source]/before
func TestCrashLoopAfterPromotion_HeldRowFollowsItsServingPod(t *testing.T) {
	const (
		replicas = 4
		// offAllowed leaves one Instance on the running revision: the
		// budget's arm, the start admitted while the promoted pod still
		// served, and the one start the first comeback admits.
		offAllowed = 3
		window     = 10 * time.Minute
	)
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = replicas
	repair := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &repair
	h.crashAfterServed = 4
	// The proven window is the stuck-pod grace, which outlives every pod's
	// age for the whole story, so no crash is read as a wedge and the loop
	// is the ladder's story alone; an up-window is one pass, inside it.
	h.stuckGrace = window
	h.stepCap = recoveryStepFloor
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	namesLoop := func(s workloadtypes.InstanceStatus) bool {
		return s.LastFailure != nil && strings.Contains(s.LastFailure.Message, "crash loop")
	}
	// remembersCrash reports whether the row's failure record is of its
	// current set: dated after the row entered Ready. A rebuilt set that
	// has not crashed yet is plain Ready until it does.
	remembersCrash := func(s workloadtypes.InstanceStatus) bool {
		return s.LastFailure != nil && s.ReadySince != nil && s.LastFailure.Time.After(s.ReadySince.Time)
	}
	// crashRows are the settled rows on the crashing revision, each with
	// the one live pod of its set.
	type crashRow struct {
		row workloadtypes.InstanceStatus
		pod *corev1.Pod
	}
	crashRows := func() []crashRow {
		var out []crashRow
		for _, s := range h.irStatuses() {
			if s.RunningRevision != revCrash.Name || s.Operation != nil {
				continue
			}
			if pods := h.podsOf(s.Index); len(pods) == 1 {
				out = append(out, crashRow{row: s, pod: pods[0]})
			}
		}
		return out
	}
	serves := func(pod *corev1.Pod) bool {
		return podreadiness.IsContainersReady(pod) && podreadiness.IsServing(pod)
	}
	proven := func(pod *corev1.Pod) bool {
		available, _ := podreadiness.IsPodAvailable(pod, int32(window/time.Second), h.clk.Now())
		return available
	}
	seen := map[types.UID]struct{}{}
	servingReadyAfterHold, downFailedAfterHold := false, false
	uidsAtHeld := -1
	// observe enforces the rule on every pass: a serving pod's row is never
	// Failed, and under the hold it names the loop until proven and reads
	// Failed while down; the roll's bound and the no-rebuild promise hold.
	observe := func() {
		h.trackPodsOnImage(flapAfterServingImage, seen)()
		held := h.heldOn(revCrash.Name)
		if held && uidsAtHeld < 0 {
			uidsAtHeld = len(seen)
		}
		if uidsAtHeld >= 0 && len(seen) != uidsAtHeld {
			h.dumpState("attempt after the hold")
			t.Fatalf("a crash-revision pod was created after the ladder held: %d at the hold, %d after", uidsAtHeld, len(seen))
		}
		if off := replicas - h.instancesServingOn(goodImage); off > offAllowed {
			h.dumpState("roll past the budget")
			t.Fatalf("%d Instances are off the running revision, allowance %d", off, offAllowed)
		}
		for _, cr := range crashRows() {
			switch {
			case serves(cr.pod):
				if cr.row.Phase == workloadtypes.InstancePhaseFailed {
					h.dumpState("failed while serving")
					t.Fatalf("Instance %d reads Failed while its only pod is Ready and serving (ladder held=%v, record %+v)", cr.row.Index, held, cr.row.LastFailure)
				}
				if held && cr.row.Phase == workloadtypes.InstancePhaseReady && remembersCrash(cr.row) {
					if !proven(cr.pod) && !namesLoop(cr.row) {
						h.dumpState("silent while serving")
						t.Fatalf("Instance %d serves between crashes under the held ladder without naming the crash loop: %+v", cr.row.Index, cr.row.LastFailure)
					}
					servingReadyAfterHold = true
				}
			case held && !podreadiness.IsContainersReady(cr.pod):
				if cr.row.Phase != workloadtypes.InstancePhaseFailed {
					h.dumpState("down but not Failed")
					t.Fatalf("Instance %d reads %s while its pod is down under the held ladder, want Failed", cr.row.Index, cr.row.Phase)
				}
				downFailedAfterHold = true
			}
		}
	}
	h.runWithInvariant(120, func() bool { return servingReadyAfterHold && downFailedAfterHold }, observe)
	if !h.heldOn(revCrash.Name) {
		h.dumpState("ladder never held")
		t.Fatalf("the retry ladder never held %s (held warnings=%v, failed warnings=%v)", revCrash.Name, h.heldWarnings, h.failedWarnings)
	}
	if !servingReadyAfterHold || !downFailedAfterHold {
		h.dumpState("states")
		t.Fatalf("under the held ladder the row must read Ready naming the loop while the pod serves (seen=%v) and Failed while it is down (seen=%v)", servingReadyAfterHold, downFailedAfterHold)
	}
	if len(h.failedWarnings) == 0 {
		t.Fatalf("an InstanceFailed warning must name the parked Instance; got none")
	}
	// The roll holds as it does for any crashing revision: a hold on the
	// revision, and the running revision serving on the floor.
	h.runWithInvariant(20, func() bool { return h.lastHold() != nil }, observe)
	if hold := h.lastHold(); hold == nil || hold.Target != revCrash.Name ||
		(hold.Gate != workloadtypes.RolloutHoldGateBudget && hold.Gate != workloadtypes.RolloutHoldGateRetryBlock && hold.Gate != workloadtypes.RolloutHoldGateHeld) {
		h.dumpState("hold")
		t.Fatalf("the Component must report a Budget, RetryBlock or Held hold on %s, got %+v", revCrash.Name, hold)
	}
	if floor := replicas - offAllowed; h.instancesServingOn(goodImage) < floor {
		h.dumpState("floor")
		t.Fatalf("the running revision serves on %d Instances, floor %d", h.instancesServingOn(goodImage), floor)
	}

	// The loop stops: the pods hold Ready past the proven window and every
	// row returns to plain Ready with the note cleared, and stays there.
	h.crashAfterServed = 1 << 20
	plainReady := func() bool {
		rows := crashRows()
		if len(rows) == 0 {
			return false
		}
		for _, cr := range rows {
			if cr.row.Phase != workloadtypes.InstancePhaseReady || namesLoop(cr.row) || !proven(cr.pod) {
				return false
			}
		}
		return true
	}
	if !h.runWithInvariant(40, plainReady, observe) {
		h.dumpState("loop stopped")
		t.Fatalf("the rows did not return to plain Ready once their pods held Ready for the window: %+v", crashRows())
	}
	h.runWithInvariant(5, func() bool { return false }, func() {
		observe()
		if !plainReady() {
			h.dumpState("plain Ready")
			t.Fatalf("a row left plain Ready while its pod kept serving: %+v", crashRows())
		}
	})

	// The pods die and stay down: every row parks Failed and stays there,
	// and the held ladder rebuilds nothing.
	h.crashAfterServed = 4
	for _, cr := range crashRows() {
		h.keepRunnerDown(cr.pod)
	}
	allFailed := func() bool {
		rows := crashRows()
		if len(rows) == 0 {
			return false
		}
		for _, cr := range rows {
			if cr.row.Phase != workloadtypes.InstancePhaseFailed {
				return false
			}
		}
		return true
	}
	if !h.runWithInvariant(10, allFailed, observe) {
		h.dumpState("stays down")
		t.Fatalf("the rows did not park Failed once their pods died and stayed down: %+v", crashRows())
	}
	h.runWithInvariant(5, func() bool { return false }, func() {
		observe()
		if !allFailed() {
			h.dumpState("stays Failed")
			t.Fatalf("a park whose pod stays down must stay Failed: %+v", crashRows())
		}
	})

	h.setTarget(h.revFixed, fixedImage)
	if !h.run(120, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		h.dumpState("corrected revision")
		t.Fatalf("the corrected revision did not land on every Instance")
	}
}

// componentCounters is the Component publication the adapter writes from
// the rows and the pods as they stand: the counters the status surface
// reports beside the rows.
func (h *recoveryHarness) componentCounters() workload.ComponentCounters {
	h.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := h.c.Get(h.ctx, h.irKey(), ir); err != nil {
		h.t.Fatalf("counters: get IR: %v", err)
	}
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("counters: list pods: %v", err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	observation, err := workload.NewOwnedPublicationObservation(
		v1beta1convert.InstanceStatusSliceToWorkload(ir.Status.InstanceStatuses),
		workload.NewCachedSelectorPodObservation(pods, query.BucketPodsByInstanceIdx(pods)),
		h.availableByPod(),
		status.AvailabilityWindow{MinReadySeconds: h.minReadySeconds, Now: h.clk.Now()},
	)
	if err != nil {
		h.t.Fatalf("counters: build observation: %v", err)
	}
	plan, err := workload.BuildPlan(h.component, h.desired, h.buildInput().ObservedState)
	if err != nil {
		h.t.Fatalf("counters: build plan: %v", err)
	}
	_, counters, err := observation.TakeInlineV1Publication(plan, h.target.Name)
	if err != nil {
		h.t.Fatalf("counters: consume observation: %v", err)
	}
	return counters
}

// terminatingPodsOf is the pods of Instance idx the apiserver still holds
// under a deletion timestamp.
func (h *recoveryHarness) terminatingPodsOf(idx int32) []*corev1.Pod {
	h.t.Helper()
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	var out []*corev1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx && pod.DeletionTimestamp != nil {
			out = append(out, pod)
		}
	}
	return out
}

// TestRollbackOverSurge_ResumedManagerClosesTheAbandonedSurge pins the end
// state of a rollback that lands over a single-pod surge whose replacement
// is not yet runtime-ready while the manager restarts: the manager that
// applied the rollback deleted the replacement and died with that delete
// in flight, and a manager that resumes with nothing in memory reads the
// row from status alone and closes the abandoned surge the moment the
// replacement is gone. Every row ends Ready on the starting revision with
// no operation open, and the Component counts every Instance as updated.
// Every pass here runs with a fresh expectations cache, which is all a
// restarted manager loses between passes.
//
// Cells: instance/Update/Surge/spec.revision/before, instance/Update/Surge/ctrl.crash/boundary@T-surge-abandon-superseded
func TestRollbackOverSurge_ResumedManagerClosesTheAbandonedSurge(t *testing.T) {
	const replicas = int32(2)
	h := newRecoveryHarness(t, false)
	h.replicas = replicas
	// Deletes linger as Terminating until their grace elapses, as on a
	// cluster; the abandoned replacement goes on the bounded grace.
	h.podGrace = 10 * time.Minute
	h.retiredReplacementGrace = 30 * time.Second
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	// A replacement that never passes readiness keeps the surge uncommitted
	// for as long as the story needs.
	revNew := h.ensureRevision(h.podSpec(stuckImage))
	h.setTarget(revNew, stuckImage)
	if !h.run(10, func() bool { return h.surgeOpen(0) && h.livePodOnImage(stuckImage) }) {
		h.dumpState("surge toward the new revision")
		t.Fatalf("the surge toward the new revision never opened")
	}
	if h.surgeOpen(1) {
		t.Fatalf("the second Instance surged beside the first under a surge budget of one")
	}

	// The starting revision is re-applied while the replacement is not yet
	// runtime-ready: the pass abandons the surge and deletes the
	// replacement, and the manager dies with that delete in flight.
	h.setTarget(h.revV1, goodImage)
	h.step()
	if got := h.terminatingPodsOf(0); len(got) != 1 || got[0].Spec.Containers[0].Image != stuckImage {
		h.dumpState("rollback over the surge")
		t.Fatalf("the rollback must leave the abandoned replacement terminating; terminating pods of Instance 0: %d", len(got))
	}
	if row := h.instance(0); row == nil || row.Phase != workloadtypes.InstancePhaseUpdating || row.Operation == nil || row.Operation.TargetRevision != revNew.Name {
		t.Fatalf("the row must still carry the surge pinned to %s while its replacement terminates, got %+v", revNew.Name, row)
	}
	if got := h.componentCounters().UpdatedReplicas; got != replicas-1 {
		t.Fatalf("a row mid-surge toward a superseded revision is not updated: UpdatedReplicas = %d, want %d", got, replicas-1)
	}

	// The resumed manager closes the surge once the replacement is gone and
	// has nothing else to do.
	if !h.run(10, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("resumed manager")
		t.Fatalf("a row was left mid-operation after the rollback: %+v", h.irStatuses())
	}
	for _, row := range h.irStatuses() {
		if row.Operation != nil {
			t.Fatalf("Instance %d keeps an operation open after the rollback settled: %+v", row.Index, row.Operation)
		}
	}
	if got := h.componentCounters().UpdatedReplicas; got != replicas {
		t.Fatalf("UpdatedReplicas = %d after the rollback settled, want %d", got, replicas)
	}
	if h.livePodOnImage(stuckImage) {
		t.Fatalf("a pod of the superseded revision is still live after the rollback settled")
	}
}

// TestRollbackOverGangSurge_ResumedManagerKeepsTheRolloutOpenUntilTheReplacementIsGone
// pins a rollback landing over a gang surge: every row runs the starting
// revision, yet the revision rollup stays withdrawn and the pinned source
// is not counted updated until the replacement gang is gone and the source
// is reset. Each pass starts with a fresh expectations cache, as a
// restarted manager does, and recomputes the rollup from status alone.
//
// Cells: instance/Update/Surge/spec.revision/before, instance/Update/GangSurgeTarget/spec.revision/before, instance/Update/Surge/ctrl.crash/boundary@T-surge-abandon-superseded, instance/Update/GangSurgeTarget/ctrl.crash/before
func TestRollbackOverGangSurge_ResumedManagerKeepsTheRolloutOpenUntilTheReplacementIsGone(t *testing.T) {
	const replicas = int32(2)
	h := newRecoveryHarness(t, true)
	h.replicas = replicas
	// Deletes linger as Terminating until their grace elapses, as on a
	// cluster; the abandoned replacement goes on the bounded grace.
	h.podGrace = 10 * time.Minute
	h.retiredReplacementGrace = 30 * time.Second
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	if h.currentRevision != h.revV1.Name {
		t.Fatalf("the starting revision must be promoted before the push, got %q", h.currentRevision)
	}

	// A replacement gang that never passes readiness keeps the surge
	// uncommitted for as long as the story needs.
	revNew := h.ensureRevision(h.podSpec(stuckImage))
	h.setTarget(revNew, stuckImage)
	if !h.run(20, func() bool { return h.surgeOpen(0) && h.gangSurgeMarker() != nil && h.livePodOnImage(stuckImage) }) {
		h.dumpState("gang surge toward the new revision")
		t.Fatalf("the gang surge toward the new revision never opened")
	}

	// The starting revision is re-applied while the replacement gang
	// stands; rollup is the current revision the adapter would publish,
	// carried from pass to pass as the persisted value is.
	h.setTarget(h.revV1, goodImage)
	rollup, withdrawn := h.currentRevision, ""
	readRollup := func() string {
		next := status.CurrentRevisionFor(h.irStatuses(), rollup, h.target.Name, h.blocks, withdrawn, h.podRevisions())
		withdrawn = status.WithdrawnRevisionAfter(withdrawn, rollup, next, h.target.Name)
		rollup = next
		return rollup
	}
	openWhilePinned := func() {
		t.Helper()
		pinned := false
		for _, row := range h.irStatuses() {
			if op := row.Operation; op != nil && op.Type == workloadtypes.InstanceOperationUpdate && op.TargetRevision == revNew.Name {
				pinned = true
			}
		}
		got := readRollup()
		if pinned && got == h.revV1.Name {
			h.dumpState("rollup landed while pinned")
			t.Fatalf("the revision rollup names the starting revision while a row is still pinned to the withdrawn revision: %+v", h.irStatuses())
		}
		if h.livePodOnImage(stuckImage) && got != "" {
			t.Fatalf("the revision rollup must be withdrawn while a pod of the withdrawn revision is live, got %q", got)
		}
		if pinned && h.componentCounters().UpdatedReplicas >= replicas {
			t.Fatalf("a source pinned to a withdrawn revision counts as updated")
		}
	}
	if !h.runWithInvariant(40, func() bool { return h.settledOn(h.revV1, replicas) }, openWhilePinned) {
		h.dumpState("resumed manager")
		t.Fatalf("the rollback never settled on the starting revision: %+v", h.irStatuses())
	}
	if h.gangSurgeMarker() != nil {
		t.Fatalf("the replacement gang's marker row outlived the abandon: %+v", h.irStatuses())
	}
	if h.livePodOnImage(stuckImage) {
		t.Fatalf("a pod of the withdrawn revision is still live after the rollback settled")
	}
	if got := readRollup(); got != h.revV1.Name {
		t.Fatalf("the revision rollup must land on the starting revision once the rollback settled, got %q", got)
	}
	if got := h.componentCounters().UpdatedReplicas; got != replicas {
		t.Fatalf("UpdatedReplicas = %d after the rollback settled, want %d", got, replicas)
	}
}

// gangSurgeMarker is the row claiming a replacement gang's index, live or
// in cleanup, or nil when no gang surge is in flight.
func (h *recoveryHarness) gangSurgeMarker() *workloadtypes.InstanceStatus {
	sts := h.irStatuses()
	for i := range sts {
		if op := sts[i].Operation; op != nil && op.Type == workloadtypes.InstanceOperationUpdate &&
			(op.Step == workloadtypes.UpdateStepGangSurgeTarget || op.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
			return &sts[i]
		}
	}
	return nil
}

// TestPolicyFlipMidHold_FixLandsWithoutRebuildingTheBrokenRevision pins a
// roll held because the Instance already on the pushed revision crashed
// under load, with the restart policy edited from None to
// RecreateInstanceOnPodRestart while the roll is held: the newly enabled
// policy rebuilds the crashed set on the revision the Component still
// wants, and once the fix is pushed no pod of the broken revision is
// created again and no repair opens on a bumped Instance. A rebuild that
// has created no pod yet renders the fix; a rebuilt set that exists
// finishes on the revision it carries and the roll replaces it at the fix.
//
// Cells: instance/Ready/spec.policyTuning[restartPolicy]/before, instance/Ready/pod.containerRestart/boundary@T-ready-surge, instance/Restart/Drain/spec.revision/before
func TestPolicyFlipMidHold_FixLandsWithoutRebuildingTheBrokenRevision(t *testing.T) {
	cases := []struct {
		name string
		// rebuiltBeforeFix pushes the fix after the repair's rebuilt set
		// exists; otherwise the fix lands while the crashed pod is still
		// terminating and the rebuild has created nothing yet.
		rebuiltBeforeFix bool
	}{
		{name: "the fix is pushed after the rebuilt set exists", rebuiltBeforeFix: true},
		{name: "the fix is pushed while the crashed pod is still terminating"},
	}
	const replicas = int32(2)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			none := workloadtypes.RestartPolicyNone
			h.lifecycle.RestartPolicy = &none
			// Deletes linger as Terminating until their grace elapses; the
			// promoted pod serves long enough for the roll to reach the
			// next Instance before it dies.
			h.podGrace = time.Minute
			h.crashAfterServed = 4
			h.stuckGrace = 90 * time.Second
			h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
			if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}

			revBroken := h.crashRevision(crashOnceAfterServingImage)
			if !h.run(60, func() bool { return h.notServingHolds() > 0 }) {
				h.dumpState("held")
				t.Fatalf("the roll was never held on the crashed Instance")
			}
			if hold := h.lastHold(); hold.Gate != workloadtypes.RolloutHoldGateBudget || !holdNamesInstance(hold, 0) {
				t.Fatalf("the hold must be the budget's and name Instance 0, got %+v", hold)
			}
			if h.repairInFlight() || h.eventCount(workloadtypes.EventReasonRestartTriggered) != 0 {
				t.Fatalf("restart policy None must open no repair for a runner the kubelet restarted")
			}

			// The policy flips while the roll is held: the restarted runner's
			// Instance is rebuilt on the revision the Component still wants.
			recreate := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &recreate
			h.setTarget(h.target, crashOnceAfterServingImage)
			if !h.run(10, func() bool { return h.repairInFlight() }) {
				h.dumpState("policy flip")
				t.Fatalf("the policy flip opened no repair on the crashed Instance")
			}
			if got := h.eventCount(workloadtypes.EventReasonRestartTriggered); got != 1 {
				t.Fatalf("RestartTriggered events after the flip = %d, want 1", got)
			}
			if tc.rebuiltBeforeFix {
				if !h.run(10, func() bool { return h.instance(0).Incarnation == 2 && len(h.podsOf(0)) == 1 }) {
					h.dumpState("rebuild")
					t.Fatalf("the repair never rebuilt the crashed set")
				}
				if pod := h.podsOf(0)[0]; pod.Spec.Containers[0].Image != crashOnceAfterServingImage {
					t.Fatalf("before the fix the rebuild renders the revision the Component wants, got %s", pod.Spec.Containers[0].Image)
				}
			} else if len(h.terminatingPodsOf(0)) != 1 || len(h.podsOf(0)) != 0 {
				h.dumpState("repair drain")
				t.Fatalf("the repair must have the crashed pod terminating and nothing rebuilt yet")
			}

			// The fix is pushed. From here no pod of the broken revision may
			// be created and no repair may open on a bumped Instance.
			before := map[types.UID]struct{}{}
			for _, pod := range h.livePods() {
				if pod.Spec.Containers[0].Image == crashOnceAfterServingImage {
					before[pod.UID] = struct{}{}
				}
			}
			restartsBefore := h.eventCount(workloadtypes.EventReasonRestartTriggered)
			h.setTarget(h.revFixed, fixedImage)
			late := map[types.UID]string{}
			brokenPromotedAfterFix := false
			landed := h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, replicas) }, func() {
				for _, pod := range h.livePods() {
					if _, seen := before[pod.UID]; !seen && pod.Spec.Containers[0].Image == crashOnceAfterServingImage {
						late[pod.UID] = pod.Name
					}
				}
				if row := h.instance(0); !tc.rebuiltBeforeFix && row != nil && row.Phase == workloadtypes.InstancePhaseReady && row.RunningRevision == revBroken.Name {
					brokenPromotedAfterFix = true
				}
			})
			if !landed {
				h.dumpState("fix")
				t.Fatalf("the fix did not land on every Instance; last hold %+v", h.lastHold())
			}
			if len(late) > 0 {
				t.Fatalf("pod(s) of the broken revision created after the fix push: %v", late)
			}
			if got := h.eventCount(workloadtypes.EventReasonRestartTriggered); got != restartsBefore {
				t.Fatalf("a repair opened after the fix push: RestartTriggered events %d, want %d", got, restartsBefore)
			}
			if brokenPromotedAfterFix {
				t.Fatalf("a rebuild that had created no pod when the fix landed must come back on the fix, not on the broken revision")
			}
		})
	}
}

// Force-delete of a drained pod no operation waits on. A roll to a
// revision whose replacement never comes up is rolled back once the row
// has failed. The wreckage sweep drains and deletes the abandoned
// replacement, and the kubelet under it has stopped - before the delete
// or after it - so the pod stays Terminating. The Component converges on
// its running revision on the other nodes: for a single pod the drained
// replacement then belongs to no operation at all, and for a gang the
// abandon of the replacement gang waits on the member the dead node
// holds. Under the force-delete policy the Component pass force-deletes
// the pod, with the event and the audit row, on the first pass at or
// after the later of its two boundaries - the pod's own deletion deadline
// plus the slack, and the node unreachable for the threshold - and that
// pass is woken by the boundary itself. A policy that skips the grace
// period on an unreachable node acts at the node's boundary alone. Before
// it nothing is deleted, and the pods on live nodes are never touched.
// Without the policy the pod stays until its kubelet returns.

const (
	abandonedPodThreshold = 90 * time.Second
	abandonedPodSlack     = 30 * time.Second
)

// abandonedReplacementStory is one shape of the story: the pod shape, and
// whether the node under the replacement died before the wreckage sweep
// deleted it, which puts the deletion deadline plus the slack last, or
// after, which puts the node threshold last. skipGrace sets the policy's
// SkipGracePeriodOnUnreachableNode, which makes the node threshold the
// only boundary.
type abandonedReplacementStory struct {
	name           string
	multiPod       bool
	nodeDiesBefore bool
	skipGrace      bool
}

func abandonedReplacementStories() []abandonedReplacementStory {
	return []abandonedReplacementStory{
		{"single pod, the node dies after the drain", false, false, false},
		{"single pod, the node died before the drain", false, true, false},
		{"gang, the node dies after the drain", true, false, false},
		{"gang, the node died before the drain", true, true, false},
		{"single pod, the node died before the drain, grace period skipped", false, true, true},
		{"gang, the node died before the drain, grace period skipped", true, true, true},
	}
}

// newAbandonedReplacementHarness converges two Instances on v1 over six
// nodes under SurgeThenDrain, rolls them toward a revision whose image
// never pulls, and returns once the first replacement is bound to a node
// and wedging there. The retry ladder is off, so the park that follows
// stands until the rollback.
func newAbandonedReplacementHarness(t *testing.T, story abandonedReplacementStory, policy *workloadtypes.ForceDeletePolicy) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, story.multiPod)
	h.replicas = 2
	recreate := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &recreate
	h.podGrace = 30 * time.Second
	h.stuckGrace = 30 * time.Second
	h.retryPolicy = nil
	h.forceDelete = policy
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes("node-a", "node-b", "node-c", "node-d", "node-e", "node-f")
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1")
	}
	h.setTarget(h.revBad, badImage)
	if !h.run(20, h.replacementBound) {
		h.dumpState("roll to the bad image")
		t.Fatalf("no replacement was bound to a node under the image that never pulls")
	}
	return h
}

// replacementBound reports whether the replacement pod the story strands
// is bound to a node.
func (h *recoveryHarness) replacementBound() bool {
	for _, pod := range h.podsOnImage(badImage) {
		if (!h.multiPod || pod.Labels[query.LabelRunner] == "leader") && pod.Spec.NodeName != "" {
			return true
		}
	}
	return false
}

// anyRowFailed reports whether any row is parked at Failed.
func (h *recoveryHarness) anyRowFailed() bool {
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseFailed {
			return true
		}
	}
	return false
}

// abandonedReplacementPod is the replacement pod the story strands: the
// one pod of a single-pod replacement, the leader of a replacement gang.
// Its node holds nothing of the serving revision.
func (h *recoveryHarness) abandonedReplacementPod() *corev1.Pod {
	h.t.Helper()
	var victim *corev1.Pod
	for _, pod := range h.podsOnImage(badImage) {
		if !h.multiPod || pod.Labels[query.LabelRunner] == "leader" {
			victim = pod
		}
	}
	if victim == nil || victim.Spec.NodeName == "" {
		h.dumpState("replacement")
		h.t.Fatalf("no bound replacement pod on %s", badImage)
	}
	for _, pod := range h.podsOnNode(victim.Spec.NodeName) {
		if pod.Spec.Containers[0].Image == goodImage {
			h.t.Fatalf("node model placed serving pod %s beside the replacement on %s", pod.Name, victim.Spec.NodeName)
		}
	}
	return victim
}

// terminatingPod reports whether the pod object is still in the API and
// Terminating.
func (h *recoveryHarness) terminatingPod(pod *corev1.Pod) bool {
	h.t.Helper()
	cur := &corev1.Pod{}
	if err := h.c.Get(h.ctx, client.ObjectKeyFromObject(pod), cur); err != nil {
		if apierrors.IsNotFound(err) {
			return false
		}
		h.t.Fatalf("get pod %s: %v", pod.Name, err)
	}
	return cur.UID == pod.UID && cur.DeletionTimestamp != nil
}

// nodeNotReadySince is the transition time the API holds for name's
// NodeReady condition - the instant the node-death clock runs from.
func (h *recoveryHarness) nodeNotReadySince(name string) time.Time {
	h.t.Helper()
	node := &corev1.Node{}
	if err := h.c.Get(h.ctx, types.NamespacedName{Name: name}, node); err != nil {
		h.t.Fatalf("get node %s: %v", name, err)
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue {
			return cond.LastTransitionTime.Time
		}
	}
	h.t.Fatalf("node %s is not NotReady", name)
	return time.Time{}
}

// deletionDeadline is the deletion deadline the API presents for pod.
func (h *recoveryHarness) deletionDeadline(pod *corev1.Pod) time.Time {
	h.t.Helper()
	cur := &corev1.Pod{}
	if err := h.c.Get(h.ctx, client.ObjectKeyFromObject(pod), cur); err != nil {
		h.t.Fatalf("get pod %s: %v", pod.Name, err)
	}
	if cur.DeletionTimestamp == nil {
		h.t.Fatalf("pod %s is not Terminating", pod.Name)
	}
	return cur.DeletionTimestamp.Time
}

// requireServingPodsKept fails when the serving revision's pods are not
// exactly the ones in kept, each live.
func (h *recoveryHarness) requireServingPodsKept(kept map[string]bool) {
	h.t.Helper()
	pods := h.podsOnImage(goodImage)
	if len(pods) != len(kept) {
		h.dumpState("serving pods")
		h.t.Fatalf("serving revision has %d pod(s), want its original %d", len(pods), len(kept))
	}
	for _, pod := range pods {
		if !kept[wedgeKey(pod)] || pod.DeletionTimestamp != nil {
			h.t.Fatalf("serving pod %s was replaced or deleted; pods on live nodes are never touched", pod.Name)
		}
	}
}

// forceDeleteRecord returns the force-delete audit row for pod, or nil.
func (h *recoveryHarness) forceDeleteRecord(pod *corev1.Pod) *audit.Entry {
	h.t.Helper()
	ledger, err := audit.LoadLedgerForOwner(h.ctx, h.c, h.isvc)
	if err != nil {
		h.t.Fatalf("load audit ledger: %v", err)
	}
	for i := range ledger.Entries {
		if ledger.Entries[i].Reason == audit.ReasonForceDelete && ledger.Entries[i].RequestUUID == string(pod.UID) {
			return &ledger.Entries[i]
		}
	}
	return nil
}

// strandAbandonedReplacement lets the wedged replacement park its row at
// Failed, rolls the Component back to v1 and leaves the replacement pod
// Terminating on a dead node: the kubelet under it stops while the pod is
// still wedging, or once the pod is Terminating, as the story says. A
// gang's failed replacement is abandoned by the update pass as soon as
// its row fails, with or without the rollback, so the first timing is
// what puts the deletion deadline plus the slack past the node threshold.
// Returns the pod and the instant it turns actionable under policy: the
// later of its deletion deadline plus the slack, strictly past, and the
// node's recorded transition plus the threshold, both read back from the
// API as the pass reads them. A policy that skips the grace period on an
// unreachable node makes it the node's instant alone, or now once that
// has passed.
func (h *recoveryHarness) strandAbandonedReplacement(story abandonedReplacementStory, policy *workloadtypes.ForceDeletePolicy) (*corev1.Pod, time.Time) {
	h.t.Helper()
	victim := h.abandonedReplacementPod()
	deadNode := victim.Spec.NodeName
	if story.nodeDiesBefore {
		h.failNode(deadNode)
	}
	if !h.run(40, h.anyRowFailed) {
		h.dumpState("roll to the bad image")
		h.t.Fatalf("no row parked at Failed under the image that never pulls")
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(10, func() bool { return h.terminatingPod(victim) }) {
		h.dumpState("rollback")
		h.t.Fatalf("the rollback never drained and deleted the replacement %s", victim.Name)
	}
	if !story.nodeDiesBefore {
		h.failNode(deadNode)
	}
	slackAt := h.deletionDeadline(victim).Add(policy.OverdueSlack + time.Nanosecond)
	nodeAt := h.nodeNotReadySince(deadNode).Add(policy.NodeUnreachableThreshold)
	if story.nodeDiesBefore == nodeAt.After(slackAt) {
		h.t.Fatalf("story shape: node threshold at %v, slack boundary at %v; the timing must make the other clock last",
			nodeAt.Format(time.TimeOnly), slackAt.Format(time.TimeOnly))
	}
	boundary := laterOf(slackAt, nodeAt)
	if policy.SkipGracePeriodOnUnreachableNode {
		boundary = laterOf(h.clk.Now(), nodeAt)
	}
	return victim, boundary
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// Cells: instance/Ready/timer.forceDelete[nodeUnreachable]/before, instance/Ready/timer.forceDelete[overdueSlack]/before, instance/Failed/timer.forceDelete[nodeUnreachable]/before, instance/Failed/timer.forceDelete[overdueSlack]/before, instance/Update/GangSurgeTargetCleanup/timer.forceDelete[nodeUnreachable]/before, instance/Update/GangSurgeTargetCleanup/timer.forceDelete[overdueSlack]/before
func TestForceDelete_DrainedPodNoOperationWaitsOnIsSweptAtThePolicyBoundary(t *testing.T) {
	for _, story := range abandonedReplacementStories() {
		t.Run(story.name, func(t *testing.T) {
			policy := &workloadtypes.ForceDeletePolicy{
				NodeUnreachableThreshold:         abandonedPodThreshold,
				OverdueSlack:                     abandonedPodSlack,
				SkipGracePeriodOnUnreachableNode: story.skipGrace,
			}
			h := newAbandonedReplacementHarness(t, story, policy)
			serving := podIdentities(h.podsOnImage(goodImage))
			victim, boundary := h.strandAbandonedReplacement(story, policy)
			deadNode := victim.Spec.NodeName

			untouched := func() {
				t.Helper()
				if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
					t.Fatalf("a pod was force-deleted at %v, before the policy boundary %v", h.clk.Now().Format(time.TimeOnly), boundary.Format(time.TimeOnly))
				}
				if !h.terminatingPod(victim) {
					t.Fatalf("the drained pod %s left the API before the boundary without a force-delete", victim.Name)
				}
				h.requireServingPodsKept(serving)
			}
			// A controller with nothing else to do is woken only by the
			// wait its last pass asked for; an idle hour stands in for
			// the resync a pass that asked for nothing would wait on. A
			// pass that would oversleep the boundary is noted, and the
			// clock is taken to the boundary anyway so the sweep's own
			// claim is judged first.
			lateWake := ""
			for h.clk.Now().Before(boundary) {
				untouched()
				res, err := h.pass()
				if err != nil {
					t.Fatalf("Reconcile: %v", err)
				}
				wait := h.sleepAfter(res, time.Hour)
				if wake := h.clk.Now().Add(wait); wake.After(boundary) {
					if lateWake == "" {
						lateWake = fmt.Sprintf("the pass at %v asked to wake at %v, past the policy boundary %v",
							h.clk.Now().Format(time.TimeOnly), wake.Format(time.TimeOnly), boundary.Format(time.TimeOnly))
					}
					wait = boundary.Sub(h.clk.Now())
				}
				h.clk.Step(wait)
			}
			untouched()

			if _, err := h.pass(); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if !h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
				h.dumpState("at the boundary")
				t.Fatalf("the drained pod %s on %s was not force-deleted at the policy boundary %v, with no operation waiting on it",
					victim.Name, deadNode, boundary.Format(time.TimeOnly))
			}
			if lateWake != "" {
				t.Fatalf("%s: a Terminating pod on a dying node must wake the pass at its boundary", lateWake)
			}
			named := false
			for _, e := range h.events {
				if strings.Contains(e, string(workloadtypes.EventReasonPodForceDeleted)) && strings.Contains(e, victim.Name) && strings.Contains(e, deadNode) {
					named = true
				}
			}
			if !named {
				t.Fatalf("the force-delete event must name pod %s and node %s; events: %v", victim.Name, deadNode, h.events)
			}
			idx, _ := query.InstanceIdxFromLabels(victim)
			if e := h.forceDeleteRecord(victim); e == nil || e.Outcome != audit.OutcomeForceDeleteUnreachable || e.FromNode != deadNode || e.SourceInstance != idx {
				t.Fatalf("audit row for %s = %+v, want a force-delete-unreachable row from %s on instance %d", victim.Name, e, deadNode, idx)
			}
			if on := h.podsOnNode(deadNode); len(on) != 0 {
				t.Fatalf("%d pod object(s) still bound to %s after the force delete", len(on), deadNode)
			}
			h.requireServingPodsKept(serving)

			// The Component is at rest on v1, and stays so when the kubelet
			// returns to a node with nothing of it left.
			if !h.run(10, func() bool { return h.settledOn(h.revV1, 2) }) {
				h.dumpState("after the force delete")
				t.Fatalf("the Component did not come to rest on v1 once the dead node's pod was freed")
			}
			h.recoverNode(deadNode)
			for i := 0; i < 3; i++ {
				h.step()
				h.requireServingPodsKept(serving)
			}
			if !h.settledOn(h.revV1, 2) || len(h.podsOnNode(deadNode)) != 0 {
				h.dumpState("after the node returned")
				t.Fatalf("the Component moved after the node returned")
			}
		})
	}
}

// Cells: instance/Ready/timer.forceDelete[nodeUnreachable]/before, instance/Failed/timer.forceDelete[nodeUnreachable]/before
func TestForceDelete_WithoutThePolicyADrainedPodOnADeadNodeWaitsForItsKubelet(t *testing.T) {
	for _, story := range abandonedReplacementStories() {
		if story.nodeDiesBefore {
			continue
		}
		t.Run(story.name, func(t *testing.T) {
			h := newAbandonedReplacementHarness(t, story, nil)
			serving := podIdentities(h.podsOnImage(goodImage))
			victim, boundary := h.strandAbandonedReplacement(story, &workloadtypes.ForceDeletePolicy{
				NodeUnreachableThreshold: abandonedPodThreshold,
				OverdueSlack:             abandonedPodSlack,
			})
			deadNode := victim.Spec.NodeName

			// Long past the boundary such a policy would carry.
			for h.clk.Now().Before(boundary.Add(10 * abandonedPodThreshold)) {
				h.step()
				if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
					t.Fatalf("without a force-delete policy nothing may force-delete; events: %v", h.events)
				}
				if !h.terminatingPod(victim) {
					t.Fatalf("the drained pod %s left the API while its kubelet was down and no policy was configured", victim.Name)
				}
				h.requireServingPodsKept(serving)
			}

			// The kubelet returns and finishes the termination it owed.
			h.recoverNode(deadNode)
			if !h.run(10, func() bool { return h.settledOn(h.revV1, 2) && len(h.podsOnNode(deadNode)) == 0 }) {
				h.dumpState("after the node returned")
				t.Fatalf("the returning kubelet did not finish the termination, or the Component did not come to rest on v1")
			}
			h.requireServingPodsKept(serving)
		})
	}
}

// Teardown with a Terminating pod whose index no row covers: the wave has
// no candidate to escalate it through, so the sweep force-deletes it on
// actionable node-death evidence with the event and the audit row, and
// inside the threshold the pass wakes at the boundary and touches nothing.
// Inside the pod's own grace period the same holds only when the policy
// skips the grace period on an unreachable node. Otherwise the pass wakes
// when the grace period plus the slack ends.
func TestReconcile_Teardown_SweepsATerminatingPodOfARowlessIndex(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	const deadNode = "dead-node"
	policy := &workloadtypes.ForceDeletePolicy{OverdueSlack: 2 * time.Minute, NodeUnreachableThreshold: 5 * time.Minute}
	cases := []struct {
		name        string
		notReadyFor time.Duration
		// deadlineIn places the pod's own deletion deadline from now:
		// negative is past it, positive is still inside its grace period.
		deadlineIn time.Duration
		skipGrace  bool
		deleted    bool
		wake       time.Duration
	}{
		{"node unreachable past the threshold", 10 * time.Minute, -10 * time.Minute, false, true, 0},
		{"node unreachable inside the threshold", 2 * time.Minute, -10 * time.Minute, false, false, 3 * time.Minute},
		{"inside the grace period, node unreachable past the threshold", 10 * time.Minute, 9 * time.Minute, false, false, 11*time.Minute + time.Nanosecond},
		{"inside the grace period, grace skipped, node unreachable past the threshold", 10 * time.Minute, 9 * time.Minute, true, true, 0},
		{"inside the grace period, grace skipped, node unreachable inside the threshold", 2 * time.Minute, 9 * time.Minute, true, false, 3 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			in.Teardown = true
			in.Clock = clocktesting.NewFakeClock(now)
			in.ForceDelete = &workloadtypes.ForceDeletePolicy{
				OverdueSlack:                     policy.OverdueSlack,
				NodeUnreachableThreshold:         policy.NodeUnreachableThreshold,
				SkipGracePeriodOnUnreachableNode: tc.skipGrace,
			}
			in.ObservedState.InstanceStatuses = nil
			installTestAtomicMutationStore(&in)

			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: deadNode}}
			setNodeReady(node, corev1.ConditionUnknown, now.Add(-tc.notReadyFor))
			// The apiserver holds the pod until a kubelet acknowledges the
			// termination; a stand-in finalizer keeps the fake object the
			// same way, and the live read presents the pod as the
			// apiserver would, Terminating with no finalizer of its own.
			pod := enginePod(in.Key.OwnerName, in.Key.Namespace, 3)
			pod.Spec.NodeName = deadNode
			stored := pod.DeepCopy()
			stored.Finalizers = []string{"test.example.com/kubelet"}
			c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(in.OwnerObject, node, stored).Build()
			deletedAt := metav1.NewTime(now.Add(tc.deadlineIn))
			observed := pod.DeepCopy()
			observed.DeletionTimestamp = &deletedAt
			in.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{
				Pods:       []*corev1.Pod{observed},
				ByInstance: map[int32][]*corev1.Pod{3: {observed}},
			}
			rec := record.NewFakeRecorder(16)

			result, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
				Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations(), Recorder: rec,
			}, in, minimalPlan(), nil)
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			events := drainFakeEvents(rec)
			cur := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), cur); err != nil {
				t.Fatalf("get pod: %v", err)
			}
			ledger, lerr := audit.LoadLedgerForOwner(context.Background(), c, in.OwnerObject)
			if lerr != nil {
				t.Fatalf("load ledger: %v", lerr)
			}
			if !tc.deleted {
				if len(events) != 0 || cur.DeletionTimestamp != nil || len(ledger.Entries) != 0 {
					t.Fatalf("before its boundary nothing may be deleted, evented or ledgered: events=%v deleted=%v entries=%d", events, cur.DeletionTimestamp != nil, len(ledger.Entries))
				}
				if result.Requeue || result.RequeueAfter != tc.wake { //nolint:staticcheck // the bare backoff has no non-deprecated spelling
					t.Fatalf("result = %+v, want a wake-up at the boundary in %v", result, tc.wake)
				}
				return
			}
			if cur.DeletionTimestamp == nil {
				t.Fatalf("the rowless pod was not force-deleted on actionable node-death evidence")
			}
			if len(events) != 1 || !strings.Contains(events[0], string(workloadtypes.EventReasonPodForceDeleted)) ||
				!strings.Contains(events[0], pod.Name) || !strings.Contains(events[0], deadNode) {
				t.Fatalf("events = %v, want one PodForceDeleted naming %s and %s", events, pod.Name, deadNode)
			}
			if len(ledger.Entries) != 1 || ledger.Entries[0].Reason != audit.ReasonForceDelete ||
				ledger.Entries[0].RequestUUID != string(pod.UID) || ledger.Entries[0].FromNode != deadNode || ledger.Entries[0].SourceInstance != 3 {
				t.Fatalf("ledger = %+v, want one force-delete row for %s from %s on instance 3", ledger.Entries, pod.UID, deadNode)
			}
		})
	}
}

// drainFakeEvents moves every event the recorder holds into a slice.
func drainFakeEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// A crash-loop park follows its pod set through a corrected roll. While
// the roll waits to take a parked gang, the gang serving again between
// crashes returns its row to Ready in the pass that observes every member
// serving, whichever pass each member came back in; the roll then takes
// the gang as the serving Instance it is. The parked gang keeps serving
// through its leader while its worker is down, so it waits its turn
// behind the budget; a parked gang whose leader is down serves nothing
// and is taken first instead
// (TestCrashLoopAfterPromotion_ParkedGangWithItsLeaderDownIsRebuiltFirst).
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/spec.revision/before, instance/Ready/gate.deny[Held]/before
func TestCrashLoopAfterPromotion_ParkedGangFollowsItsSetThroughTheCorrectedRoll(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.replicas = replicas
	repair := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &repair
	// Only the worker dies, a few passes after it serves and inside a
	// grace that outlives every pod; the leader stays up, so the gang is
	// whole again in the pass its worker comes back.
	h.crashAfterServed = 4
	h.crashWorkerOnly = true
	h.stuckGrace = 10 * time.Minute
	h.stepCap = recoveryStepFloor
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d gangs", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	// gangServes reports whether every member of the Instance is
	// ContainersReady and in rotation.
	gangServes := func(idx int32) bool {
		pods := h.podsOf(idx)
		if len(pods) < len(h.desired.Runners) {
			return false
		}
		for _, pod := range pods {
			if !podreadiness.IsContainersReady(pod) || !podreadiness.IsServing(pod) {
				return false
			}
		}
		return true
	}
	// The ladder holds and the second gang is parked with its worker down
	// while the first is settled on the crashing revision: the push lands
	// on that shape, so the roll takes the first gang and the parked one
	// waits behind the unavailability budget.
	parkedBehind := func() bool {
		first, second := h.instance(0), h.instance(1)
		return h.heldOn(revCrash.Name) && first != nil && second != nil &&
			first.RunningRevision == revCrash.Name && first.Operation == nil &&
			second.RunningRevision == revCrash.Name && second.Operation == nil &&
			second.Phase == workloadtypes.InstancePhaseFailed && !gangServes(1)
	}
	if !h.run(160, parkedBehind) {
		h.dumpState("parked gang")
		t.Fatalf("the story never reached a held ladder with the second gang parked on %s (held=%v, rows=%+v)", revCrash.Name, h.heldOn(revCrash.Name), h.irStatuses())
	}

	h.setTarget(h.revFixed, fixedImage)
	servedWhileParkedBehind := false
	observe := func() {
		second := h.instance(1)
		if second == nil || second.Operation != nil || second.RunningRevision != revCrash.Name || !gangServes(1) {
			return
		}
		if second.Phase == workloadtypes.InstancePhaseFailed {
			h.dumpState("failed while serving")
			t.Fatalf("Instance 1 reads Failed while its gang serves again (leader and worker ContainersReady and in rotation) and the corrected roll is on another Instance; the park must return to Ready in the pass that observes the set serving (rows=%+v)", h.irStatuses())
		}
		if first := h.instance(0); second.Phase == workloadtypes.InstancePhaseReady && first != nil && first.RunningRevision != h.revFixed.Name {
			servedWhileParkedBehind = true
		}
	}
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, replicas) }, observe) {
		h.dumpState("corrected revision")
		t.Fatalf("the corrected revision did not land on every gang")
	}
	if !servedWhileParkedBehind {
		h.dumpState("shape")
		t.Fatalf("the parked gang never served again while the roll was on the other Instance; the story did not exercise the unpark")
	}
}

// A parked gang whose leader is down serves nothing, however many workers
// keep the gate: its row publishes no serving pod while the leader is
// down. Once the corrected revision is pushed, the roll rebuilds that gang
// first, without consulting the coordination gate for an outage the gate
// already counts, and the gang that still serves follows within the
// budget. Counting the gang's Ready worker as serving would put the gang's
// own outage against its rebuild and, under maxUnavailable 1, deny the
// only start that can end it on every pass.
//
// Cells: instance/Failed/spec.revision/before
func TestCrashLoopAfterPromotion_ParkedGangWithItsLeaderDownIsRebuiltFirst(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.replicas = replicas
	repair := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &repair
	// Only the leader dies, a few passes after it serves and inside a
	// grace that outlives every pod; the worker stays up and keeps the
	// gate, so the gang holds a pod that is Ready while nobody can reach it.
	h.crashAfterServed = 4
	h.crashLeaderOnly = true
	h.stuckGrace = 10 * time.Minute
	h.stepCap = recoveryStepFloor
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d gangs", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	member := func(idx int32, runner string) *corev1.Pod {
		for _, pod := range h.podsOf(idx) {
			if pod.Labels[query.LabelRunner] == runner {
				return pod
			}
		}
		return nil
	}
	memberServes := func(idx int32, runner string) bool {
		pod := member(idx, runner)
		return pod != nil && podreadiness.IsContainersReady(pod) && podreadiness.IsServing(pod)
	}
	// The ladder holds, the first gang is settled on the crashing revision
	// and the second is parked with its leader down and its worker serving.
	parkedDark := func() bool {
		first, second := h.instance(0), h.instance(1)
		return h.heldOn(revCrash.Name) && first != nil && second != nil &&
			first.RunningRevision == revCrash.Name && first.Operation == nil &&
			second.RunningRevision == revCrash.Name && second.Operation == nil &&
			second.Phase == workloadtypes.InstancePhaseFailed &&
			!memberServes(1, workloadtypes.RunnerLeader) && memberServes(1, workloadtypes.RunnerWorker)
	}
	if !h.run(160, parkedDark) {
		h.dumpState("parked gang")
		t.Fatalf("the story never reached a held ladder with the second gang parked on %s with its leader down (held=%v, rows=%+v)", revCrash.Name, h.heldOn(revCrash.Name), h.irStatuses())
	}
	// From here the leader stays down: the gang keeps a Ready worker and
	// nobody can reach it.
	h.keepRunnerDown(member(1, workloadtypes.RunnerLeader))
	h.step()
	if !parkedDark() {
		h.dumpState("leader down")
		t.Fatalf("the parked gang did not keep its shape once its leader stayed down (rows=%+v)", h.irStatuses())
	}
	rows, _ := h.publication()
	if got := h.publishedRow(rows, 1).ServingPodCount; got != 0 {
		t.Fatalf("the parked gang publishes %d serving pod(s) with its leader down and its worker Ready; want 0: an Instance nobody can reach serves nothing", got)
	}

	// The coordination gate reads the Component's serving count: the parked
	// gang is the one unavailable Instance maxUnavailable 1 allows.
	consults := 0
	h.gate = coordinationUnavailabilityGate(h, replicas, 1, &consults)
	// The corrected revision is minted at the push, as a push mints it, so
	// a set built on it is read by its own serving state and never as the
	// comeback of a crash recorded before the revision existed.
	corrected := h.pushRevision(correctedImage)
	updatingTo := func(idx int32, rev string) bool {
		row := h.instance(idx)
		return row != nil && row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate && row.Operation.TargetRevision == rev
	}
	if !h.runWithInvariant(4, func() bool { return updatingTo(1, corrected.Name) }, func() {
		if first := h.instance(0); first != nil && first.Operation != nil && !updatingTo(1, corrected.Name) {
			h.dumpState("order")
			t.Fatalf("the gang that still serves started its roll ahead of the gang nobody can reach: %+v", first.Operation)
		}
	}) {
		h.dumpState("parked gang not rebuilt")
		t.Fatalf("the parked gang with its leader down was not rebuilt in the first passes of the corrected roll: its own outage was counted against its rebuild (last hold %+v, rows=%+v)", h.lastHold(), h.irStatuses())
	}
	if !h.run(200, func() bool { return h.settledOn(corrected, replicas) }) {
		h.dumpState("corrected revision")
		t.Fatalf("the corrected revision did not land on every gang")
	}
}

// A crash loop over several Instances of a pushed revision is one ladder:
// its attempt rebuilds every Instance that crashed on the revision, one
// rebuild at a time, and the hold that announces the attempt names each
// of them, so every rebuild is one the status announced before it opened.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before, instance/Ready/gate.deny[Held]/before
func TestCrashLoopAfterPromotion_TheLadderNamesEveryInstanceItsAttemptRebuilds(t *testing.T) {
	const replicas = 4
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = replicas
	repair := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &repair
	h.crashAfterServed = 4
	h.stuckGrace = 10 * time.Minute
	h.stepCap = recoveryStepFloor
	// A backoff long enough for the next promoted Instance to crash inside
	// it, so one attempt has two Instances to rebuild.
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 2 * time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	// announced is, per attempt time the ladder announced, the Instances
	// the hold named as the attempt's rebuilds. A hold reported while the
	// attempt runs names the Instances still to rebuild under it, and adds
	// to the latest time announced.
	announced := map[time.Time]map[int32]bool{}
	var times []time.Time
	var latest time.Time
	verdicts := h.holdVerdicts
	readAnnouncement := func() {
		if block := h.findBlock(revCrash.Name); block != nil && block.State == workloadtypes.RetryBlockBackoff && block.NextRetryAt != nil {
			at := block.NextRetryAt.Time
			if _, ok := announced[at]; !ok {
				announced[at] = map[int32]bool{}
				times = append(times, at)
			}
			latest = at
		}
		if h.holdVerdicts == verdicts {
			return
		}
		verdicts = h.holdVerdicts
		hold := h.verdict
		if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || hold.Target != revCrash.Name || latest.IsZero() {
			return
		}
		for _, idx := range namedRebuilds(hold.Reason) {
			announced[latest][idx] = true
		}
	}
	// The first crash-revision pod of an Instance is the roll's; every
	// later one is a rebuild, owed to an announced attempt that named its
	// Instance.
	seen := map[types.UID]struct{}{}
	rolled := map[int32]bool{}
	rebuilt := map[int32]int{}
	checkRebuilds := func() {
		for _, pod := range h.livePods() {
			if pod.Spec.Containers[0].Image != flapAfterServingImage {
				continue
			}
			if _, ok := seen[pod.UID]; ok {
				continue
			}
			seen[pod.UID] = struct{}{}
			idx := instanceIndexOf(pod)
			if !rolled[idx] {
				rolled[idx] = true
				continue
			}
			rebuilt[idx]++
			var window time.Time
			for _, at := range times {
				if !at.After(h.clk.Now()) && at.After(window) {
					window = at
				}
			}
			if window.IsZero() {
				h.dumpState("rebuild before any announcement")
				t.Fatalf("crash-revision pod %s of Instance %d appeared at %s before the ladder announced any attempt", pod.Name, idx, h.clk.Now().Format(time.RFC3339))
			}
			if !announced[window][idx] {
				var named []int32
				for i := range announced[window] {
					named = append(named, i)
				}
				h.dumpState("unannounced rebuild")
				t.Fatalf("crash-revision pod %s of Instance %d appeared at %s under the attempt announced for %s, which named Instances %v: the rebuild was not announced for its Instance (last hold %+v)",
					pod.Name, idx, h.clk.Now().Format(time.RFC3339), window.Format(time.RFC3339), named, h.lastHold())
			}
		}
	}
	h.runWithInvariant(200, func() bool { return h.heldOn(revCrash.Name) }, func() {
		readAnnouncement()
		checkRebuilds()
	})
	if !h.heldOn(revCrash.Name) {
		h.dumpState("ladder never held")
		t.Fatalf("the retry ladder never held %s (held warnings=%v, rebuilt=%v)", revCrash.Name, h.heldWarnings, rebuilt)
	}
	if len(rebuilt) < 2 {
		h.dumpState("one Instance")
		t.Fatalf("the story rebuilt %v; two Instances must crash and be rebuilt under one announced attempt", rebuilt)
	}

	h.setTarget(h.revFixed, fixedImage)
	if !h.run(120, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		h.dumpState("corrected revision")
		t.Fatalf("the corrected revision did not land on every Instance")
	}
}

// A push of two leader+worker gangs under RecreatePod maxUnavailable 1
// moves both gangs onto a revision whose leader dies after promotion and
// comes back between crashes, under RecreateInstanceOnPodRestart. With no
// Instance left to start the budget is never asked for a start, and the
// policy's repair owns the passes it runs in; the hold the roll stands
// behind is still reported within one cadence of the first crash after
// Ready, on the crashing revision and naming the gang whose pushed pod
// restarted: the Budget hold, or the revision's ladder once it has
// counted the crash, so status says why the roll parked at once.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Budget]/before, instance/Ready/gate.deny[RetryBlock]/before
func TestCrashAfterPromotion_FullyRolledGangSaysWhyWithinACadence(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.replicas = replicas
	repair := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &repair
	// The leader serves long enough for the roll to move the second gang
	// before it dies, only the leader dies, and it dies well inside the
	// stuck-pod grace, so the loop is the ladder's story alone.
	h.crashAfterServed = 4
	h.crashLeaderOnly = true
	h.stuckGrace = 10 * time.Minute
	h.stepCap = recoveryStepFloor
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	revCrash := h.crashRevision(flapAfterServingImage)
	crashedIndex := int32(-1)
	// crashedGang is the index of the first gang promoted onto the
	// crashing revision whose pod has crashed, -1 before any has.
	crashedGang := func() int32 {
		for _, s := range h.irStatuses() {
			if s.RunningRevision != revCrash.Name {
				continue
			}
			for _, pod := range h.podsOf(s.Index) {
				if h.crashes[wedgeKey(pod)] > 0 {
					return s.Index
				}
			}
		}
		return -1
	}
	namesTheCrashedGang := func(hold *workloadtypes.RolloutHold) bool {
		if hold == nil || hold.Target != revCrash.Name {
			return false
		}
		saysWhy := hold.Gate == workloadtypes.RolloutHoldGateBudget || hold.Gate == workloadtypes.RolloutHoldGateRetryBlock || hold.Gate == workloadtypes.RolloutHoldGateHeld
		return saysWhy && strings.Contains(hold.Reason, "not serving") && strings.Contains(hold.Reason, fmt.Sprintf("Instance %d", crashedIndex))
	}
	// holdsBeforeCrash counts the holds reported before the pass that
	// first reads the crash, so that pass's own report counts.
	holdsBeforeCrash, stepsSinceCrash, namedAfter := 0, -1, -1
	h.runWithInvariant(120, func() bool { return namedAfter >= 0 }, func() {
		if crashedIndex < 0 {
			if idx := crashedGang(); idx >= 0 {
				crashedIndex, stepsSinceCrash = idx, 0
			} else {
				holdsBeforeCrash = len(h.holds)
			}
		} else {
			stepsSinceCrash++
		}
		if crashedIndex >= 0 && namedAfter < 0 && len(h.holds) > holdsBeforeCrash && namesTheCrashedGang(h.lastHold()) {
			namedAfter = stepsSinceCrash
		}
	})
	if crashedIndex < 0 {
		h.dumpState("no crash")
		t.Fatalf("no promoted gang crashed; the story did not run")
	}
	if namedAfter < 0 {
		h.dumpState("silent")
		t.Fatalf("status never said why the roll parked: no Budget or ladder hold on %s named gang %d, whose pushed leader restarted after Ready (holds=%v, failed warnings=%v)",
			revCrash.Name, crashedIndex, h.holds, h.failedWarnings)
	}
	if namedAfter > 1 {
		t.Fatalf("the hold named gang %d only %d cadences after its leader crashed; the roll's standing is owed within one", crashedIndex, namedAfter)
	}
}

// Two leader+worker gangs are pushed under a rolling budget of one onto a
// revision whose leader dies once after every promotion, under the gang's
// default restart policy. The roll completes before the first death, so
// no start is left for the budget to deny; the policy rebuilds the first
// dead set at once, and the death of the rebuilt set counts on the
// revision's ladder. From the pass after that count until the ladder
// holds, every pass reports the ladder as the hold the roll stands
// behind: the RetryBlock gate on the crashing revision naming the failed
// attempts, through the backoff, through the rebuild the attempt opens,
// which it names as the attempt's, and while the rebuilt set proves
// itself. No row parks Failed and no RetryHeld warning is raised before
// the ladder has spent its attempts; once it has, the row the hold parks
// reads Failed with an InstanceFailed warning.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[RetryBlock]/before, instance/Ready/gate.deny[Held]/before
func TestCrashAfterPromotion_FullyRolledGangLadderSaysWhyFromItsFirstRebuild(t *testing.T) {
	for _, tc := range []struct {
		strategy workloadtypes.UpdateStrategyType
		// served is how many passes a promoted leader serves before it
		// dies: long enough for the roll to land the second gang first,
		// which a gang surge takes more passes to do.
		served int
	}{
		{strategy: workloadtypes.UpdateStrategyRecreatePod, served: 6},
		{strategy: workloadtypes.UpdateStrategySurgeThenDrain, served: 12},
	} {
		t.Run(string(tc.strategy), func(t *testing.T) {
			const replicas = int32(2)
			const attempts = int32(3)
			h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(512)
			h.replicas = replicas
			// Only the leader dies, well inside the crash window, and every
			// set built on the revision dies once.
			h.crashLeaderOnly = true
			h.crashEverySet = true
			h.crashAfterServed = tc.served
			h.stuckGrace = 10 * time.Minute
			h.stepFloor = 5 * time.Second
			h.stepCap = h.stepFloor
			h.kubeletLag = time.Second
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: attempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
			h.useRollingBudget(tc.strategy)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d gangs", replicas)
			}

			revCrash := h.crashRevision(crashOnceAfterServingImage)
			if !h.run(80, func() bool { return h.settledOn(revCrash, replicas) }) {
				h.dumpState("push")
				t.Fatalf("the push never landed on both gangs")
			}
			if len(h.crashedInstances) > 0 {
				h.dumpState("early crash")
				t.Fatalf("a promoted leader died before the roll completed; the story needs a completed roll")
			}

			namesTheLadder := func(hold *workloadtypes.RolloutHold) bool {
				return hold != nil && hold.Target == revCrash.Name &&
					(hold.Gate == workloadtypes.RolloutHoldGateRetryBlock || hold.Gate == workloadtypes.RolloutHoldGateHeld) &&
					strings.Contains(hold.Reason, "failed attempt")
			}
			failedRow := func() bool {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseFailed && s.RunningRevision == revCrash.Name {
						return true
					}
				}
				return false
			}
			// rebuilding lists the Instances whose set the ladder's attempt
			// is rebuilding this pass: a Restart in flight at the revision.
			rebuilding := func() []int32 {
				var out []int32
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseRestarting && s.RunningRevision == revCrash.Name {
						out = append(out, s.Index)
					}
				}
				return out
			}
			seen := map[types.UID]struct{}{}
			pass, countedAt, setsAtCount := 0, -1, 0
			rebuiltUnderTheLadder := false
			var silent []string
			done := func() bool { return h.heldOn(revCrash.Name) && failedRow() && len(h.failedWarnings) > 0 }
			h.runWithInvariant(400, done, func() {
				pass++
				h.trackPodsOnImage(crashOnceAfterServingImage, seen)()
				b := h.findBlock(revCrash.Name)
				if countedAt < 0 {
					if b != nil {
						countedAt, setsAtCount = pass, len(seen)
					}
					return
				}
				// The pass that counted the crash reported the roll's standing
				// as it was before the count; every pass after it reads the
				// ladder.
				if pass == countedAt {
					return
				}
				if b.AttemptsStarted > attempts {
					t.Fatalf("the ladder counted %d attempts, bound %d", b.AttemptsStarted, attempts)
				}
				if b.State != workloadtypes.RetryBlockHeld && (failedRow() || len(h.heldWarnings) > 0) {
					h.dumpState("parked early")
					t.Fatalf("a row parked Failed or the ladder was announced held after %d of %d attempts (failed warnings=%v, held warnings=%v)", b.AttemptsStarted, attempts, h.failedWarnings, h.heldWarnings)
				}
				if len(seen) > setsAtCount {
					rebuiltUnderTheLadder = true
				}
				if !namesTheLadder(h.verdict) {
					silent = append(silent, fmt.Sprintf("pass %d (block %s after %d attempt(s), rebuilding %v): %+v", pass, b.State, b.AttemptsStarted, rebuilding(), h.verdict))
					return
				}
				if b.State == workloadtypes.RetryBlockRetryInProgress {
					named := map[int32]bool{}
					for _, idx := range namedRebuilds(h.verdict.Reason) {
						named[idx] = true
					}
					for _, idx := range rebuilding() {
						if !named[idx] {
							h.dumpState("unnamed rebuild")
							t.Fatalf("the ladder's attempt is rebuilding Instance %d and the hold does not name it: %+v", idx, h.verdict)
						}
					}
				}
			})
			if countedAt < 0 {
				h.dumpState("no count")
				t.Fatalf("the ladder never counted a crash of a promoted set on %s; the story did not run (crashed=%v)", revCrash.Name, h.crashedInstances)
			}
			if !rebuiltUnderTheLadder {
				h.dumpState("no rebuild")
				t.Fatalf("no set was rebuilt under the ladder; the story did not run")
			}
			if len(silent) > 0 {
				h.dumpState("silent")
				t.Fatalf("%d pass(es) after the ladder counted the crash did not report the ladder as the hold the roll stands behind:\n%s", len(silent), strings.Join(silent, "\n"))
			}
			if !done() {
				h.dumpState("ladder end")
				t.Fatalf("the ladder never held %s with a Failed row and an InstanceFailed warning (blocks=%+v, failed warnings=%v)", revCrash.Name, h.blocks, h.failedWarnings)
			}
			if b := h.findBlock(revCrash.Name); b.AttemptsStarted != attempts {
				t.Fatalf("the held ladder must record %d attempts, got %+v", attempts, b)
			}
		})
	}
}

// unreadyRollPolicies are the restart policies a roll over an unready
// Instance is driven under.
var unreadyRollPolicies = []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance}

// unreadyVictimHarness converges replicas single-pod Instances on v1 under
// the named strategy, budget and restart policy, fails the readiness probe
// of the highest Instance's pod, and lets the kubelet report it: the row
// stays Ready with its pod out of rotation. The stuck-pod grace outlasts
// a step, so the fault is read inside its window first.
func unreadyVictimHarness(t *testing.T, policy workloadtypes.RestartPolicy, strategy workloadtypes.UpdateStrategyType, surge, unavail, replicas int32) (*recoveryHarness, int32) {
	t.Helper()
	return unreadyVictimHarnessUnder(t, false, &policy, "", strategy, surge, unavail, replicas)
}

// unreadyVictimHarnessUnder is unreadyVictimHarness over the Instance's
// shape, with a nil policy left to the plan to resolve to the shape's
// default and the fault confined to the named runner (every pod when "").
func unreadyVictimHarnessUnder(t *testing.T, gang bool, policy *workloadtypes.RestartPolicy, runner string, strategy workloadtypes.UpdateStrategyType, surge, unavail, replicas int32) (*recoveryHarness, int32) {
	t.Helper()
	converge := workloadtypes.RestartPolicyNone
	if policy != nil {
		converge = *policy
	}
	h := offTargetCrashHarness(t, gang, strategy, surge, unavail, converge, replicas)
	if policy == nil {
		h.lifecycle.RestartPolicy = nil
		h.setTarget(h.revV1, goodImage)
	}
	h.stuckGrace = 5 * time.Minute
	victim := replicas - 1
	h.failReadiness(victim, runner)
	h.step()
	row := h.instance(victim)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.ServingPodCount >= row.PodCount {
		h.dumpState("after the fault")
		t.Fatalf("instance %d after the fault = %+v, want a Ready row with its pod out of rotation", victim, row)
	}
	return h, victim
}

// TestReconcile_UnreadyVictimPastTheWindow_DrainFirstRollTakesItFirst:
// four Instances serve v1 under a drain-first strategy with
// maxUnavailable 1, listed alone in a rollout group, and the highest
// Instance's pod stops passing readiness while its row stays Ready. A
// push inside the stuck-pod grace starts nothing: the unready pod spends
// the group's one unavailable slot and the gate denies every start. Once
// the pod has been unready for the grace it is dark: its start skips the
// gate consult, lands the fix first at no cost in capacity, and the peers
// roll after it within the budget; no repair opens under either restart
// policy. RecreatePod and InPlaceIfPossible, under None and
// RecreateInstanceOnPodRestart.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-inplace, instance/Ready/pod.containersNotReady[source]/before, instance/Ready/spec.revision/before
func TestReconcile_UnreadyVictimPastTheWindow_DrainFirstRollTakesItFirst(t *testing.T) {
	const replicas = 4
	for _, policy := range unreadyRollPolicies {
		for _, sc := range offTargetStrategies[1:3] {
			t.Run(string(policy)+"/"+string(sc.strategy), func(t *testing.T) {
				h, victim := unreadyVictimHarness(t, policy, sc.strategy, sc.surge, sc.unavail, replicas)
				consults := 0
				h.gate = coordinationUnavailabilityGate(h, replicas, sc.unavail, &consults)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)

				// Inside the window nothing changes: the push is held at the gate.
				for i := 0; i < 3; i++ {
					h.step()
					for idx := int32(0); idx < replicas; idx++ {
						if !h.untouchedOn(idx, h.revV1) {
							h.dumpState("inside the window")
							t.Fatalf("instance %d moved while the unready pod was inside its window", idx)
						}
					}
				}
				if h.verdict == nil || h.verdict.Gate != workloadtypes.RolloutHoldGateBudget {
					t.Fatalf("hold inside the window = %+v, want the gate's budget denial", h.verdict)
				}

				h.clk.Step(h.stuckGrace)
				requireDarkInstanceRollsFirst(t, h, victim, []int32{0, 1, 2}, nil, sc.strategy, sc.surge, sc.unavail,
					func() bool { return h.settledOn(h.revFixed, replicas) })
				if n := h.servingInstances(); n != replicas {
					h.dumpState("after the roll")
					t.Fatalf("%d Instances serve after the roll, want %d: the roll replaced the unready pod", n, replicas)
				}
			})
		}
	}
}

// TestReconcile_UnpinnedPlanHoldsTheDarkInstanceToo: four Instances serve
// v1 under a drain-first strategy with maxUnavailable 1, listed in a
// rollout group whose run is not pinned, and the highest Instance's pod
// has been unready past the stuck-pod grace while its row stays Ready. A
// push moves nothing while the plan is unpinned, the dark Instance
// included: its loss of service waives the capacity consults, whose count already
// carries it, not the pin, and the hold reads Plan. Once a run pins the
// plan the dark Instance rolls first at no cost in capacity and the peers
// follow within the budget; no repair opens under either restart policy.
// RecreatePod and InPlaceIfPossible, under None and
// RecreateInstanceOnPodRestart.
//
// Cells: instance/Ready/gate.deny[Plan]/before, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-inplace
func TestReconcile_UnpinnedPlanHoldsTheDarkInstanceToo(t *testing.T) {
	const replicas = 4
	for _, policy := range unreadyRollPolicies {
		for _, sc := range offTargetStrategies[1:3] {
			t.Run(string(policy)+"/"+string(sc.strategy), func(t *testing.T) {
				h, victim := unreadyVictimHarness(t, policy, sc.strategy, sc.surge, sc.unavail, replicas)
				h.clk.Step(h.stuckGrace)
				gateConsults, pinConsults := 0, 0
				// The group's gate holds every start it is asked about on the
				// plan, as it does while no run is open; the plan seam says the
				// same for the starts that never reach the gate.
				h.gate = planHoldGate(&gateConsults)
				h.planGate = unpinnedPlanGate(&pinConsults)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)

				for i := 0; i < 3; i++ {
					h.step()
					for idx := int32(0); idx < replicas; idx++ {
						if !h.untouchedOn(idx, h.revV1) {
							h.dumpState("unpinned")
							t.Fatalf("instance %d moved while the plan was unpinned", idx)
						}
					}
					if h.livePodOnImage(fixedImage) {
						h.dumpState("unpinned")
						t.Fatal("a pod of the pushed revision exists while the plan is unpinned")
					}
				}
				if pinConsults == 0 {
					t.Fatal("the plan seam was never asked while the plan was unpinned")
				}
				if h.verdict == nil || h.verdict.Gate != workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan) {
					t.Fatalf("hold while unpinned = %+v, want the plan gate's hold", h.verdict)
				}

				// A run pins the plan: the gate answers on capacity again and the
				// plan seam admits.
				h.planGate = nil
				h.gate = coordinationUnavailabilityGate(h, replicas, sc.unavail, &gateConsults)
				requireDarkInstanceRollsFirst(t, h, victim, []int32{0, 1, 2}, nil, sc.strategy, sc.surge, sc.unavail,
					func() bool { return h.settledOn(h.revFixed, replicas) })
				if n := h.servingInstances(); n != replicas {
					h.dumpState("after the roll")
					t.Fatalf("%d Instances serve after the roll, want %d: the roll replaced the unready pod", n, replicas)
				}
			})
		}
	}
}

// TestRollback_OverAnUnreadyVictimPastTheWindow_SettlesOnTheStartingRevision:
// four Instances serve v1 under SurgeThenDrain with maxSurge 1, and the
// highest Instance's pod has been unready past the stuck-pod grace while
// its row stays Ready. A push surges the dark Instance first; once the
// first Instance has landed the new revision, v1 is re-applied. The
// rollback settles with every row Ready on v1 and no operation open: the
// starting revision is never held behind the unready pod, no pod of the
// new revision remains, the capacity floor the fault lowered holds
// throughout, and the Instance the roll replaced serves again. No repair
// opens under either restart policy. Standalone and listed in a rollout
// group, under None and RecreateInstanceOnPodRestart.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-surge, instance/Update/Surge/spec.revision/before, instance/Ready/spec.revision/before
func TestRollback_OverAnUnreadyVictimPastTheWindow_SettlesOnTheStartingRevision(t *testing.T) {
	const replicas = 4
	for _, policy := range unreadyRollPolicies {
		for _, roll := range rollShapes {
			t.Run(string(policy)+"/"+roll.name, func(t *testing.T) {
				h, victim := unreadyVictimHarness(t, policy, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, replicas)
				if roll.gated {
					consults := 0
					h.gate = rollingGroupGate(h, replicas, 1, 0, &consults)
				}
				h.clk.Step(h.stuckGrace)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)

				floorHolds := func() {
					if h.repairInFlight() || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
						h.dumpState("repair")
						t.Fatalf("a repair opened on the unready Instance under policy None: %v", h.events)
					}
					if n := h.servingInstances(); n < replicas-1 {
						h.dumpState("floor")
						t.Fatalf("%d Instances in rotation, floor %d", n, replicas-1)
					}
				}
				if !h.runWithInvariant(40, func() bool { return len(h.landedOn(h.revFixed)) > 0 }, floorHolds) {
					h.dumpState("push")
					t.Fatalf("no Instance landed the new revision")
				}
				if landed := h.landedOn(h.revFixed); landed[0] != victim {
					t.Fatalf("instances on the new revision = %v, want the dark instance %d to land first", landed, victim)
				}

				h.setTarget(h.revV1, goodImage)
				if !h.runWithInvariant(80, func() bool { return h.settledOn(h.revV1, replicas) }, floorHolds) {
					h.dumpState("after the rollback")
					t.Fatalf("the rollback did not settle on %s: %d of %d Instances Ready on it", h.revV1.Name, len(h.landedOn(h.revV1)), replicas)
				}
				if h.livePodOnImage(fixedImage) {
					t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
				}
				if n := h.servingInstances(); n != replicas {
					h.dumpState("after the rollback")
					t.Fatalf("%d Instances serve after the rollback, want %d: the roll replaced the unready pod", n, replicas)
				}
			})
		}
	}
}

// podUIDsOf is the sorted UIDs of pods: the identity of a pod set.
func podUIDsOf(pods []*corev1.Pod) string {
	uids := make([]string, 0, len(pods))
	for _, pod := range pods {
		uids = append(uids, string(pod.UID))
	}
	sort.Strings(uids)
	return strings.Join(uids, ",")
}

// TestReconcile_IdleInstanceUnreadyPastTheWindow_NoPolicyRebuildsIt: an
// Instance at rest whose pod keeps running but stops passing readiness
// leaves rotation at once and, once unready for the stuck-pod grace, is
// dark: its row stays Ready with the serving count down, the Component's
// floor drops by that Instance, and nothing rebuilds it under any restart
// policy — readiness is the runtime's own signal, not a runner restart —
// so the same pod stays, no repair opens, no restart event is raised, no
// attempt is charged to the running revision's ladder and the peers are
// untouched. Single-pod and gang Instances, under each policy and under
// the shape's default.
//
// Cells: instance/Ready/pod.runningNotReady[source]/before, instance/Ready/pod.containersNotReady[source]/before, instance/Ready/timer.stuckPodGrace/before
func TestReconcile_IdleInstanceUnreadyPastTheWindow_NoPolicyRebuildsIt(t *testing.T) {
	const replicas = 3
	none, recreate := workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance
	policies := []struct {
		name   string
		policy *workloadtypes.RestartPolicy
	}{{string(none), &none}, {string(recreate), &recreate}, {"default", nil}}
	shapes := []struct {
		name   string
		gang   bool
		runner string
	}{{"single", false, ""}, {"gang leader", true, "leader"}, {"gang worker", true, "worker"}}
	for _, shape := range shapes {
		for _, pc := range policies {
			t.Run(shape.name+"/"+pc.name, func(t *testing.T) {
				h, victim := unreadyVictimHarnessUnder(t, shape.gang, pc.policy, shape.runner, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, replicas)
				before := podUIDsOf(h.podsOf(victim))
				h.events = nil
				h.clk.Step(h.stuckGrace)
				for i := 0; i < 6; i++ {
					h.step()
					if h.repairInFlight() || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
						h.dumpState("repair")
						t.Fatalf("a repair opened on the dark Instance: %v", h.events)
					}
					row := h.instance(victim)
					if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.ServingPodCount >= row.PodCount || row.RunningRevision != h.revV1.Name {
						h.dumpState("row")
						t.Fatalf("instance %d = %+v, want Ready on v1 with its serving count down and nothing open", victim, row)
					}
					if after := podUIDsOf(h.podsOf(victim)); after != before {
						h.dumpState("pods")
						t.Fatalf("instance %d's pods changed from %s to %s: a pod that fails readiness is not replaced", victim, before, after)
					}
					if b := h.findBlock(h.revV1.Name); b != nil {
						t.Fatalf("no attempt is charged to the running revision's ladder; got %+v", b)
					}
					if n := h.servingInstances(); n != replicas-1 {
						t.Fatalf("%d Instances serve, want %d: the dark Instance is out and its peers untouched", n, replicas-1)
					}
					for peer := int32(0); peer < victim; peer++ {
						if !h.untouchedOn(peer, h.revV1) {
							t.Fatalf("instance %d moved while nothing was pushed", peer)
						}
					}
				}
			})
		}
	}
}

// TestReconcile_UnreadyVictimInsideTheWindow_RollTakesItFirst: four
// Instances serve v1 and the highest Instance's pod stops passing
// readiness while its row stays Ready; the push lands while the pod is
// still inside the stuck-pod grace, so its start is charged and
// consulted like any other. The roll takes the Instance out of rotation
// first all the same, under a surge and a drain-first strategy alike:
// the fix lands on it while every serving peer is untouched and in
// rotation, before the pod's grace has run, and the roll then settles
// within its budget with every Instance serving; no repair opens under
// policy None. Standalone, and listed in a rollout group for the surge
// strategy, whose gate paces surges alone; a gated drain-first push
// inside the grace is held by the gate until the pod is dark.
//
// Cells: instance/Ready/pod.containersNotReady[source]/before, instance/Ready/spec.revision/boundary@T-ready-surge, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestReconcile_UnreadyVictimInsideTheWindow_RollTakesItFirst(t *testing.T) {
	const replicas = 4
	for _, sc := range offTargetStrategies[:3] {
		for _, roll := range rollShapes {
			if roll.gated && sc.strategy != workloadtypes.UpdateStrategySurgeThenDrain {
				continue
			}
			t.Run(fmt.Sprintf("%s/%s", sc.strategy, roll.name), func(t *testing.T) {
				h, victim := unreadyVictimHarness(t, workloadtypes.RestartPolicyNone, sc.strategy, sc.surge, sc.unavail, replicas)
				if roll.gated {
					consults := 0
					h.gate = rollingGroupGate(h, replicas, sc.surge, sc.unavail, &consults)
				}
				requireUnreadyVictimRollsFirstInsideTheWindow(t, h, victim, []int32{0, 1, 2}, sc.strategy, sc.surge, sc.unavail, replicas)
			})
		}
	}
}

// TestReconcile_UnreadyGangLeaderInsideTheWindow_RollTakesItFirst: a gang
// serves through its leader. Two leader+worker gangs serve v1 and the
// higher gang's leader stops passing readiness beside its serving worker,
// its row staying Ready; a push inside the stuck-pod grace takes that
// gang first under a drain-first strategy: the fix lands on it while the
// serving gang is untouched and in rotation, before the leader's grace
// has run, and the roll settles within its budget with both gangs
// serving; no repair opens under policy None.
//
// Cells: instance/Ready/pod.containersNotReady[source]/before, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestReconcile_UnreadyGangLeaderInsideTheWindow_RollTakesItFirst(t *testing.T) {
	const replicas = 2
	for _, sc := range offTargetStrategies[1:3] {
		t.Run(string(sc.strategy), func(t *testing.T) {
			h := offTargetCrashHarness(t, true, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
			h.stuckGrace = 5 * time.Minute
			const victim = int32(replicas - 1)
			h.failReadiness(victim, "leader")
			h.step()
			row := h.instance(victim)
			if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.ServingPodCount >= row.PodCount {
				h.dumpState("after the fault")
				t.Fatalf("gang %d after the fault = %+v, want a Ready row with its leader out of rotation", victim, row)
			}
			requireUnreadyVictimRollsFirstInsideTheWindow(t, h, victim, []int32{0}, sc.strategy, sc.surge, sc.unavail, replicas)
		})
	}
}

// requireUnreadyVictimRollsFirstInsideTheWindow pushes the fix over an
// Instance whose promoted pod is unready and still inside its grace, and
// requires the roll to land the fix on it first (requireDarkInstanceRollsFirst),
// before the grace has run, then to settle with every Instance serving.
func requireUnreadyVictimRollsFirstInsideTheWindow(t *testing.T, h *recoveryHarness, victim int32, serving []int32, strategy workloadtypes.UpdateStrategyType, surge, unavail, replicas int32) {
	t.Helper()
	var unreadySince time.Time
	for _, pod := range h.podsOf(victim) {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.ContainersReady && cond.Status == corev1.ConditionFalse {
				unreadySince = cond.LastTransitionTime.Time
			}
		}
	}
	if unreadySince.IsZero() {
		t.Fatalf("instance %d has no pod reporting its containers not ready", victim)
	}
	h.events = nil
	h.setTarget(h.revFixed, fixedImage)
	var firstLanding time.Time
	done := func() bool {
		if firstLanding.IsZero() && len(h.landedOn(h.revFixed)) > 0 {
			firstLanding = h.clk.Now()
		}
		return h.settledOn(h.revFixed, replicas)
	}
	requireDarkInstanceRollsFirst(t, h, victim, serving, nil, strategy, surge, unavail, done)
	if firstLanding.IsZero() || firstLanding.Sub(unreadySince) >= h.stuckGrace {
		t.Fatalf("the fix landed first %s after the pod left rotation, not inside the grace of %s: the order must not wait for the pod to be dark", firstLanding.Sub(unreadySince), h.stuckGrace)
	}
	if n := h.servingInstances(); n != replicas {
		h.dumpState("after the roll")
		t.Fatalf("%d Instances serve after the roll, want %d: the roll replaced the unready pod", n, replicas)
	}
}

// Single-pod Instances serve one revision with nothing in flight, under
// restart policy None, and one Instance's pod is taken by hand three
// times, each time once the Instance is back and serving: deleted, with
// the kubelet reporting the stopped pod first, or evicted. Each loss
// exhausts the unavailability budget, and while the Instance is short the
// pass reports the Budget hold naming it, so status says why the
// Component is below its floor. Once the pod is back in rotation and
// every row is Ready with no operation open, the next pass reports no
// hold and neither does any pass after it, inside the window the rebuilt
// pod has yet to hold Ready for: a roll with nothing left to start has
// nothing to stand behind, and the status writer publishes the nil
// verdict as it publishes a hold. Under SurgeThenDrain maxSurge 1 and
// RecreatePod maxUnavailable 1, on four engine Instances and on two
// router Instances, which run the same loop.
//
// Cells: instance/Ready/pod.deleted[source]/before, instance/Ready/pod.phaseTerminal[Succeeded]/before, instance/Ready/pod.evicted/before, instance/Ready/gate.deny[Budget]/before
func TestSteadyService_PodLossHoldClearsOnceTheInstanceServesAgain(t *testing.T) {
	const repetitions = 3
	components := []struct {
		component workloadtypes.ComponentType
		replicas  int32
	}{
		{component: workloadtypes.ComponentEngine, replicas: 4},
		{component: workloadtypes.ComponentRouter, replicas: 2},
	}
	for _, shape := range components {
		for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyRecreatePod} {
			for _, story := range []struct {
				name  string
				evict bool
			}{
				{name: "the pod is deleted and the kubelet reports it stopped first"},
				{name: "the pod is evicted", evict: true},
			} {
				t.Run(string(shape.component)+"/"+string(strategy)+"/"+story.name, func(t *testing.T) {
					replicas := shape.replicas
					h := newComponentRecoveryHarness(t, false, "main", shape.component)
					h.recorder = record.NewFakeRecorder(512)
					h.replicas = replicas
					none := workloadtypes.RestartPolicyNone
					h.lifecycle.RestartPolicy = &none
					// Several passes fit inside the window a rebuilt pod has
					// yet to hold Ready for.
					h.stuckGrace = 60 * time.Second
					h.stepFloor = 5 * time.Second
					h.stepCap = h.stepFloor
					h.kubeletLag = time.Second
					if !story.evict {
						h.podGrace = 30 * time.Second
					}
					h.useRollingBudget(strategy)
					if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
						h.dumpState("initial create")
						t.Fatalf("initial create never settled on v1 for %d Instances", replicas)
					}
					serving := func() bool {
						return h.settledOn(h.revV1, replicas) && h.instancesServingOn(goodImage) == int(replicas)
					}
					take := func() {
						pod := h.podOf(0, "")
						if story.evict {
							h.evictPods(0)
							return
						}
						if h.exitsCleanOnStop == nil {
							h.exitsCleanOnStop = map[string]bool{}
						}
						h.exitsCleanOnStop[pod.Name] = true
						if err := h.c.Delete(h.ctx, pod); err != nil {
							t.Fatalf("delete %s: %v", pod.Name, err)
						}
					}
					for rep := 0; rep < repetitions; rep++ {
						take()
						namedWhileShort := false
						if !h.runWithInvariant(40, serving, func() {
							if serving() {
								return
							}
							if hold := h.verdict; hold != nil && hold.Gate == workloadtypes.RolloutHoldGateBudget && hold.Target == h.revV1.Name && holdNamesInstance(hold, 0) {
								namedWhileShort = true
							}
						}) {
							h.dumpState("loss")
							t.Fatalf("loss %d: Instance 0 never came back serving", rep)
						}
						if !namedWhileShort {
							h.dumpState("silent loss")
							t.Fatalf("loss %d: no pass reported the Budget hold naming Instance 0 while it was short; the story did not run (holds=%v)", rep, h.holds)
						}
						for i := 0; i < 3; i++ {
							h.step()
							if !serving() {
								h.dumpState("left serving")
								t.Fatalf("loss %d: the Component left its settled state with nothing taking it", rep)
							}
							if h.verdict != nil {
								h.dumpState("hold left behind")
								t.Fatalf("loss %d: a hold is left behind while every Instance is Ready and serving: %+v", rep, h.verdict)
							}
						}
					}
				})
			}
		}
	}
}

// Four single-pod Instances serve the revision the Component is at with
// nothing in flight, and that revision's retry ladder is Held. A pass
// with nothing to run reports the Held ladder as the roll's hold, pass
// after pass: a converged subject whose ladder gave up on its revision
// says so rather than reading idle, and the status writer publishes what
// the pass reports.
//
// Cells: instance/Ready/gate.deny[Held]/before
func TestConvergedSubject_HeldLadderOnItsRevisionIsReportedWithNothingToRun(t *testing.T) {
	const replicas = int32(4)
	h := newRecoveryHarness(t, false)
	h.replicas = replicas
	// The rows stay inside the window the block's prune waits out.
	h.stuckGrace = 10 * time.Minute
	h.stepFloor = 5 * time.Second
	h.stepCap = h.stepFloor
	h.kubeletLag = time.Second
	h.setTarget(h.revV1, goodImage)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d Instances", replicas)
	}
	h.blocks = append(h.blocks, workloadtypes.RetryBlock{TargetRevision: h.target.Name, State: workloadtypes.RetryBlockHeld, AttemptsStarted: 3, Reason: "Error"})
	for i := 0; i < 3; i++ {
		verdicts := h.holdVerdicts
		h.step()
		if h.holdVerdicts == verdicts {
			t.Fatalf("pass %d reported no verdict at the update position", i+1)
		}
		if hold := h.verdict; hold == nil || hold.Gate != workloadtypes.RolloutHoldGateHeld || hold.Target != h.target.Name || !strings.Contains(hold.Reason, "3 failed attempt") {
			h.dumpState("held ladder")
			t.Fatalf("pass %d must report the Held ladder on %s, got %+v", i+1, h.target.Name, hold)
		}
		if !h.settledOn(h.revV1, replicas) {
			h.dumpState("moved")
			t.Fatalf("pass %d moved a settled Instance under a Held ladder with nothing to run", i+1)
		}
	}
}

// darkRollShapes are the shapes a roll over a dark Instance is driven
// under: each drain-first arm under its unavailability budget and the
// surge arm under its floor, standalone and listed in a rollout group
// whose gate counts surges alone or waives an in-place start.
var darkRollShapes = []struct {
	name           string
	strategy       workloadtypes.UpdateStrategyType
	surge, unavail int32
	gated          bool
}{
	{"surge standalone", workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, false},
	{"surge rolling group", workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, true},
	{"recreate standalone", workloadtypes.UpdateStrategyRecreatePod, 0, 1, false},
	{"in-place standalone", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1, false},
	{"in-place rolling group", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1, true},
}

// rollbackHooks are the moments of a roll a rollback is started at: the
// first pod of the new revision alive, and the roll's last step, every
// Instance but one landed on it.
var rollbackHooks = []struct {
	name    string
	reached func(h *recoveryHarness, replicas int32) bool
}{
	{"rotating", func(h *recoveryHarness, _ int32) bool { return h.livePodOnImage(fixedImage) }},
	{"last", func(h *recoveryHarness, replicas int32) bool { return int32(len(h.landedOn(h.revFixed))) >= replicas-1 }},
}

// keepReadinessCause re-arms the readiness fault on the Instance's pods
// each time a fresh set of them serves at rest: the cause outlives the
// pod it was set in, as a fault in the Instance's own configuration does.
func (h *recoveryHarness) keepReadinessCause(idx int32) {
	row := h.instance(idx)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
		return
	}
	for _, pod := range h.podsOf(idx) {
		if podConditionTrue(pod, corev1.PodReady) {
			h.readinessFails[pod.UID] = true
		}
	}
}

// unreadyInsideGraceAt reports whether a pod of the Instance had, at the
// given instant, failed readiness for less than the stuck-pod grace: out
// of rotation, not yet dark.
func (h *recoveryHarness) unreadyInsideGraceAt(idx int32, at time.Time) bool {
	for _, pod := range h.podsOf(idx) {
		if evidence.UnreadyGraceLeft(pod, at, h.stuckGrace) > 0 {
			return true
		}
	}
	return false
}

// TestReconcile_RollOverADarkInstanceOnTheTarget_ReachesItsEndAndTheRollbackLands
// is the closed-loop story of a push over an Instance whose readiness
// cause outlives its pods. Four Instances; the highest one's promoted pod
// keeps running and fails readiness, and every fresh set of that Instance
// serves and then fails the same way. Once dark the Instance rolls first
// at no cost in capacity; on the target its new set goes dark again, and
// from then on it holds no slot in the roll's budget and opens no floor
// hold: a hold may name it only while its pod is inside the grace, and
// the roll reaches its end past it, the first pod of the new revision and
// then every Instance but one landed. A rollback started at either moment
// lands: every Instance settles Ready on the starting revision with no
// operation, no pod of the new revision remains, the peers serve, and the
// victim's row stays Ready with its serving and ready counts below its
// pod count while its cause stays. No repair opens under either restart
// policy, and the capacity floor the fault lowered holds throughout.
//
// Cells: instance/Ready/pod.runningNotReady[source]/after@T-ready-surge, instance/Ready/pod.runningNotReady[source]/after@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/after@T-ready-inplace, instance/Ready/pod.runningNotReady[source]/after@T-ready-rollback-surge, instance/Ready/pod.runningNotReady[source]/after@T-ready-rollback-recreate, instance/Ready/pod.runningNotReady[source]/after@T-ready-rollback-inplace, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-surge, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-inplace, instance/Ready/gate.deny[Budget]/before, instance/Update/Surge/gate.deny[Budget]/before, instance/Update/Surge/spec.revision/before, instance/Ready/spec.revision/before
func TestReconcile_RollOverADarkInstanceOnTheTarget_ReachesItsEndAndTheRollbackLands(t *testing.T) {
	const replicas = 4
	for _, policy := range unreadyRollPolicies {
		for _, sc := range darkRollShapes {
			for _, hook := range rollbackHooks {
				t.Run(string(policy)+"/"+sc.name+"/"+hook.name, func(t *testing.T) {
					h, victim := unreadyVictimHarness(t, policy, sc.strategy, sc.surge, sc.unavail, replicas)
					if sc.gated {
						consults := 0
						h.gate = rollingGroupGate(h, replicas, sc.surge, sc.unavail, &consults)
					}
					h.clk.Step(h.stuckGrace)
					h.events = nil
					floor := int32(replicas-1) - sc.unavail
					// A step runs its pass and then moves the clock, so the
					// verdict it leaves was read at the clock the previous
					// check saw.
					passAt := h.clk.Now()
					invariant := func() {
						readAt := passAt
						passAt = h.clk.Now()
						h.keepReadinessCause(victim)
						if h.repairInFlight() || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
							h.dumpState("repair")
							t.Fatalf("a repair opened on the dark Instance: %v", h.events)
						}
						if n := h.servingInstances(); n < floor {
							h.dumpState("floor")
							t.Fatalf("%d Instances in rotation, floor %d", n, floor)
						}
						if holdNamesInstance(h.verdict, victim) && !h.unreadyInsideGraceAt(victim, readAt) {
							h.dumpState("held on the dark Instance")
							t.Fatalf("the roll is held on the dark Instance %d: %q", victim, h.verdict.Reason)
						}
					}
					h.setTarget(h.revFixed, fixedImage)
					if !h.runWithInvariant(120, func() bool { return hook.reached(h, replicas) }, invariant) {
						h.dumpState("roll")
						t.Fatalf("the roll never reached its %s step; last hold %+v", hook.name, h.lastHold())
					}

					h.setTarget(h.revV1, goodImage)
					landed := func() bool {
						row := h.instance(victim)
						return h.settledOn(h.revV1, replicas) && row != nil &&
							row.ServingPodCount < row.PodCount && row.ReadyPodCount < row.PodCount
					}
					if !h.runWithInvariant(120, landed, invariant) {
						h.dumpState("after the rollback")
						t.Fatalf("the rollback did not settle on %s with the victim's row reporting its loss; victim = %+v", h.revV1.Name, h.instance(victim))
					}
					if h.livePodOnImage(fixedImage) {
						t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
					}
					if n := h.servingInstances(); n != replicas-1 || h.instanceServes(victim) {
						h.dumpState("after the rollback")
						t.Fatalf("%d Instances serve after the rollback, want %d with the victim out of rotation", n, replicas-1)
					}
				})
			}
		}
	}
}

// A one-down, no-surge roll stops at the Instance a bad push breaks and the
// next push lands there first. Three single-pod Instances under RecreatePod
// with maxSurge 0 and maxUnavailable 1; a push whose container dies at every
// start takes one Instance down and the ladder holds the revision there: the
// row carries the disposed attempt parked on the hold, Failed with no attempt
// in flight, the two others serve v1 untouched, no second Instance is taken
// and no pod of the crashing revision is made past the bound. The corrected
// push lands on the parked Instance first, since replacing a set that serves
// nothing costs no capacity, with both peers still serving v1, then on the
// peers one at a time; nothing rebuilds the crashing revision once the fix is
// the target and no repair opens on the parked Instance.
//
// Cells: instance/Update/Drain/pod.waiting[CrashLoopBackOff]/before, instance/Update/Parked/gate.deny[Held]/before, instance/Update/Parked/spec.revision/before, instance/Failed/spec.revision/before
func TestOneDownNoSurge_BadPushParksOneInstanceAndTheFixLandsThereFirst(t *testing.T) {
	const replicas = 3
	h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, workloadtypes.RestartPolicyNone, replicas)
	h.retryPolicy = pushRetryLadder

	seen := map[types.UID]struct{}{}
	revCrash := h.crashRevision(crashStartImage)
	oneDown := func() {
		h.trackPodsOnImage(crashStartImage, seen)()
		if n := h.servingInstances(); n < replicas-1 {
			h.dumpState("two down")
			t.Fatalf("%d Instances in rotation, want at least %d: at most one Instance may be out of rotation", n, replicas-1)
		}
	}
	if !h.runWithInvariant(120, func() bool { return h.heldOn(revCrash.Name) }, oneDown) {
		h.dumpState("crash loop never held")
		t.Fatalf("the crashing revision was never Held: attempts at it are unbounded")
	}
	parked := int32(-1)
	for _, s := range h.irStatuses() {
		if !workloadtypes.OperationParked(s.Operation) {
			if !h.untouchedOn(s.Index, h.revV1) {
				h.dumpState("second Instance taken")
				t.Fatalf("instance %d = %+v, want it untouched on v1: the bad push may cost one Instance", s.Index, s)
			}
			continue
		}
		if parked >= 0 {
			h.dumpState("two parked")
			t.Fatalf("instances %d and %d both carry the parked attempt; the bad push may cost one Instance", parked, s.Index)
		}
		parked = s.Index
		if s.Phase != workloadtypes.InstancePhaseFailed || s.Operation.TargetRevision != revCrash.Name ||
			s.Operation.Waiting != string(workloadtypes.RolloutHoldGateHeld) || !s.Operation.Deadline.IsZero() || s.LastFailure == nil {
			h.dumpState("parked row")
			t.Fatalf("the parked row = %+v, want Failed with the attempt at %s parked on the hold and the crash recorded", s, revCrash.Name)
		}
	}
	if parked < 0 {
		h.dumpState("no parked row")
		t.Fatal("no Instance carries the attempt the ladder held")
	}
	for _, pod := range h.podsOnImage(crashStartImage) {
		if idx, _ := query.InstanceIdxFromLabels(pod); idx != parked {
			t.Fatalf("pod %s of the crashing revision belongs to instance %d, want only the parked instance %d", pod.Name, idx, parked)
		}
	}
	if len(seen) > int(pushRetryLadder.MaxAttempts) {
		t.Fatalf("%d pods were made on the crashing revision, want at most the ladder's bound %d", len(seen), pushRetryLadder.MaxAttempts)
	}
	var peers []int32
	for idx := int32(0); idx < replicas; idx++ {
		if idx != parked {
			peers = append(peers, idx)
		}
	}
	// Held has no time bound: nothing re-opens the parked row and no peer moves.
	h.runWithInvariant(6, func() bool { return false }, func() {
		oneDown()
		if s := h.instance(parked); attemptOpen(s) || s.Phase == workloadtypes.InstancePhaseUpdating {
			h.dumpState("attempt after Held")
			t.Fatalf("an attempt at the held revision was reopened: %+v", s)
		}
		for _, peer := range peers {
			if !h.untouchedOn(peer, h.revV1) {
				h.dumpState("peer taken under the hold")
				t.Fatalf("instance %d left v1 while the crashing revision is held", peer)
			}
		}
	})
	if len(seen) > int(pushRetryLadder.MaxAttempts) {
		t.Fatalf("a pod of the crashing revision was made under the hold: %d seen, bound %d", len(seen), pushRetryLadder.MaxAttempts)
	}

	h.events = nil
	h.setTarget(h.revFixed, fixedImage)
	requireDarkInstanceRollsFirst(t, h, parked, peers, nil, workloadtypes.UpdateStrategyRecreatePod, 0, 1,
		func() bool { return h.settledOn(h.revFixed, replicas) })
	if n := h.servingInstances(); n != replicas {
		h.dumpState("after the fix")
		t.Fatalf("%d Instances serve after the fix, want %d", n, replicas)
	}
	if pods := h.podsOnImage(crashStartImage); len(pods) != 0 {
		t.Fatalf("%d pod(s) of the crashing revision are still alive after the fix landed", len(pods))
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("a repair opened on the parked Instance; it is the update pass's once the fix is the target: %v", h.events)
	}
}

// A roll onto a revision whose runner dies after serving, under a
// minReadySeconds window the runner never holds: the recreate attempt
// never promotes, its deadline ends it, and the revision's retry ladder
// paces the next one. Between the two the kubelet keeps restarting the
// runner in place and the pod set serves between crashes. The phase says
// what the pods do: the row keeps the attempt, parked on the wait the
// ladder names, reads Failed while the set sits in the kubelet's back-off
// and not Failed while the full set serves, keeps its reading across a
// restart in place inside the stuck-pod grace, records the crash, and the
// ladder is charged one attempt per disposal until it holds, where the
// phase keeps following the pods. The next attempt replaces the pods as a
// fresh recreate, the Instance the roll never reached serves throughout,
// and a corrected revision lands through the ordinary roll.
//
// Cells: instance/Update/Drain/timer.operationDeadline/before, instance/Failed/pod.containersReady[source]/before, instance/Update/Parked/pod.containersNotReady[source]/before, instance/Update/Parked/pod.waiting[CrashLoopBackOff]/before, instance/Update/Parked/gate.deny[Held]/before, instance/Update/Parked/timer.retryAt/before, instance/Failed/timer.retryAt/before
func TestCrashBeforePromotion_DisposedRollAttemptFollowsItsPods(t *testing.T) {
	for _, shape := range []struct {
		name     string
		multiPod bool
	}{
		{name: "single pod"},
		{name: "gang whose leader dies", multiPod: true},
	} {
		t.Run(shape.name, func(t *testing.T) {
			const replicas = 2
			h := newRecoveryHarnessFor(t, shape.multiPod, constants.MainContainerName)
			h.replicas = replicas
			repair := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &repair
			// The runner serves one pass and dies, and the promote needs a
			// window of several passes, so no attempt at the crashing
			// revision promotes: only the attempt deadline ends it.
			h.crashAfterServed = 1
			h.crashLeaderOnly = shape.multiPod
			h.stuckGrace = 10 * time.Minute
			h.stepCap = recoveryStepFloor
			h.minReadySeconds = int32(4 * recoveryStepFloor / time.Second)
			h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * recoveryStepFloor}
			h.retryPolicy = pushRetryLadder
			h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", replicas)
			}
			peerPods := map[types.UID]bool{}
			for _, pod := range h.podsOf(1) {
				peerPods[pod.UID] = true
			}

			revCrash := h.crashRevision(flapAfterServingImage)
			parkedOn := func(op *workloadtypes.InstanceOperation) bool {
				return workloadtypes.OperationParked(op) && op.TargetRevision == revCrash.Name && workloadtypes.ParkedWaitingReason(op.Waiting)
			}
			waitingReason := func(pod *corev1.Pod) string {
				for _, cs := range pod.Status.ContainerStatuses {
					if cs.State.Waiting != nil {
						return cs.State.Waiting.Reason
					}
				}
				return ""
			}
			// crashSet reports whether Instance 0 holds its full pod set on
			// the crashing revision, whether every member of it serves, and
			// whether the set is dark: its routed runner in the kubelet's
			// back-off, which reads out of service at once.
			crashSet := func() (full, serving, dark bool) {
				live := 0
				serving = true
				for _, pod := range h.podsOf(0) {
					if pod.Spec.Containers[0].Image != flapAfterServingImage || pod.DeletionTimestamp != nil {
						continue
					}
					live++
					if !podreadiness.IsContainersReady(pod) || !podreadiness.IsServing(pod) {
						serving = false
					}
					if query.RoutedRunner(pod) && !podreadiness.ReadyAndServing(pod) && waitingReason(pod) == "CrashLoopBackOff" {
						dark = true
					}
				}
				full = live == len(h.desired.Runners)
				return full, full && serving, dark
			}
			attempts := func() int32 {
				if block := h.findBlock(revCrash.Name); block != nil {
					return block.AttemptsStarted
				}
				return 0
			}
			seen := map[types.UID]struct{}{}
			var sawParkedServing, sawParkedDown, sawHeldServing, sawFreshAttempt bool
			var lastParkedPhase workloadtypes.InstancePhase
			observe := func() {
				h.trackPodsOnImage(flapAfterServingImage, seen)()
				if peer := h.instance(1); peer == nil || peer.Phase != workloadtypes.InstancePhaseReady || peer.RunningRevision != h.revV1.Name {
					h.dumpState("peer taken")
					t.Fatalf("Instance 1 must stay Ready on v1 while the roll parks on Instance 0, got %+v", peer)
				}
				for _, pod := range h.podsOf(1) {
					if !peerPods[pod.UID] {
						h.dumpState("peer pod replaced")
						t.Fatalf("Instance 1 serves through a pod the roll never made: %s", pod.Name)
					}
				}
				row := h.instance(0)
				if row == nil || row.RunningRevision == revCrash.Name {
					return
				}
				full, serving, dark := crashSet()
				if row.Phase == workloadtypes.InstancePhaseFailed && serving {
					h.dumpState("failed while serving")
					t.Fatalf("Instance 0 reads Failed while its full pod set is Ready and in rotation: %+v", *row)
				}
				if !parkedOn(row.Operation) {
					lastParkedPhase = ""
					if attempts() > 0 && row.Phase == workloadtypes.InstancePhaseUpdating && row.Operation != nil &&
						row.Operation.TargetRevision == revCrash.Name && row.Operation.Waiting == "" {
						sawFreshAttempt = true
					}
					return
				}
				if row.LastFailure == nil {
					t.Fatalf("a parked attempt records the crash that ended it: %+v", *row)
				}
				held := h.heldOn(revCrash.Name)
				switch {
				case serving:
					if row.Phase != workloadtypes.InstancePhaseUpdating {
						h.dumpState("parked while serving")
						t.Fatalf("a parked attempt whose full set serves reads as the roll in progress, got %s: %+v", row.Phase, *row)
					}
					sawParkedServing = true
					if held {
						sawHeldServing = true
					}
				case dark:
					if row.Phase != workloadtypes.InstancePhaseFailed {
						h.dumpState("parked while down")
						t.Fatalf("a parked attempt whose set is in the kubelet's back-off reads Failed, got %s: %+v", row.Phase, *row)
					}
					sawParkedDown = true
				case full && lastParkedPhase != "":
					if row.Phase != lastParkedPhase {
						h.dumpState("parked while restarting")
						t.Fatalf("a parked attempt whose runner restarts in place inside the grace keeps reading %s, got %s: %+v", lastParkedPhase, row.Phase, *row)
					}
				}
				lastParkedPhase = row.Phase
			}
			reached := h.runWithInvariant(240, func() bool {
				return h.heldOn(revCrash.Name) && sawHeldServing && sawParkedDown
			}, observe)
			if !reached {
				h.dumpState("ladder")
				t.Fatalf("the story never reached a held ladder with the parked attempt observed serving and down (held=%v serving=%v down=%v attempts=%d)",
					h.heldOn(revCrash.Name), sawHeldServing, sawParkedDown, attempts())
			}
			if !sawParkedServing || !sawFreshAttempt {
				t.Fatalf("the story must observe the parked attempt serving (%v) and a fresh attempt replacing it (%v)", sawParkedServing, sawFreshAttempt)
			}
			block := h.findBlock(revCrash.Name)
			if block.AttemptsStarted != pushRetryLadder.MaxAttempts {
				t.Fatalf("attempts counted = %d, want one per disposal up to the ladder's bound %d", block.AttemptsStarted, pushRetryLadder.MaxAttempts)
			}
			if want := int(pushRetryLadder.MaxAttempts) * len(h.desired.Runners); len(seen) != want {
				h.dumpState("attempts")
				t.Fatalf("%d pods were made on the crashing revision, want %d: one pod set per attempt of the ladder", len(seen), want)
			}
			row := h.instance(0)
			if !parkedOn(row.Operation) || row.Operation.Waiting != string(workloadtypes.RolloutHoldGateHeld) {
				t.Fatalf("under a held ladder the parked attempt names the hold as its wait, got %+v", row.Operation)
			}
			// The phase keeps following the pods under the hold.
			h.runWithInvariant(6, func() bool { return false }, observe)

			// A runner the kubelet restarts in place, back inside the stuck-pod
			// grace, moves nothing: the row keeps reading as the roll in
			// progress and the pass writes no status.
			if !h.runWithInvariant(6, func() bool {
				_, serving, _ := crashSet()
				return serving && h.instance(0).Phase == workloadtypes.InstancePhaseUpdating
			}, observe) {
				h.dumpState("serving under the hold")
				t.Fatalf("the parked set never read serving under the hold")
			}
			var routed *corev1.Pod
			for _, pod := range h.podsOf(0) {
				if pod.Spec.Containers[0].Image == flapAfterServingImage && query.RoutedRunner(pod) {
					routed = pod
				}
			}
			h.killRunnerOnce(routed)
			writes := h.statusWrites
			h.step()
			var restarted *corev1.Pod
			for _, pod := range h.podsOf(0) {
				if pod.Name == routed.Name {
					restarted = pod
				}
			}
			if restarted == nil || restarted.Status.Phase != corev1.PodRunning || podreadiness.IsContainersReady(restarted) || waitingReason(restarted) != "" {
				t.Fatalf("the kubelet model must report the runner restarting in place, got %+v", restarted)
			}
			if row := h.instance(0); !parkedOn(row.Operation) || row.Phase != workloadtypes.InstancePhaseUpdating {
				h.dumpState("restart in place")
				t.Fatalf("a parked attempt whose runner restarts in place inside the grace keeps reading Updating, got %+v", *row)
			}
			if h.statusWrites != writes {
				t.Fatalf("the restart in place must write no status, got %d write(s)", h.statusWrites-writes)
			}

			h.setTarget(h.revFixed, fixedImage)
			if !h.run(80, func() bool {
				return h.settledOn(h.revFixed, replicas) && len(h.podsOnImage(flapAfterServingImage)) == 0
			}) {
				h.dumpState("corrected push")
				t.Fatalf("the corrected push did not land on every Instance after the crashing revision was held")
			}
		})
	}
}

// ensureRevisionWithMeta is ensureRevision with the pod template's own
// metadata folded into the hash: a metadata-only edit mints a revision an
// in-place step lands by patching the pod, replacing no container.
func (h *recoveryHarness) ensureRevisionWithMeta(spec *corev1.PodSpec, meta *metav1.ObjectMeta) *appsv1.ControllerRevision {
	h.t.Helper()
	var workerSpec *corev1.PodSpec
	if h.multiPod {
		workerSpec = spec.DeepCopy()
	}
	cr, _, err := revision.EnsureControllerRevisionWithWorker(
		h.ctx, h.c, h.c, h.isvc,
		v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		h.revisionKey(), spec, workerSpec, meta, nil, h.isvc.UID,
	)
	if err != nil {
		h.t.Fatalf("EnsureControllerRevision: %v", err)
	}
	if cr.CreationTimestamp.IsZero() {
		cr.CreationTimestamp = metav1.NewTime(h.clk.Now())
		if err := h.c.Update(h.ctx, cr); err != nil {
			h.t.Fatalf("stamp ControllerRevision creation: %v", err)
		}
	}
	return cr
}

// pushMetadataRevision publishes a revision that differs from the running
// template by the pod's release annotation alone and points the loop at
// it: the push an in-place step lands by patching metadata.
func (h *recoveryHarness) pushMetadataRevision(release string) *appsv1.ControllerRevision {
	h.t.Helper()
	meta := &metav1.ObjectMeta{Annotations: map[string]string{"release": release}}
	rev := h.ensureRevisionWithMeta(h.podSpec(goodImage), meta)
	h.setTarget(rev, goodImage)
	h.desired.PodTemplateObjectMeta = meta
	return rev
}

// livePodOnRevision reports whether a live pod carries rev's hash label.
func (h *recoveryHarness) livePodOnRevision(rev *appsv1.ControllerRevision) bool {
	hash := query.RevisionOf(rev).Hash()
	for _, pod := range h.livePods() {
		if pod.Labels[query.LabelRevisionHash] == hash {
			return true
		}
	}
	return false
}

// TestReconcile_MetadataPushOverADarkInstance_InPlaceStepRecreatesIt: four
// Instances serve v1 under InPlaceIfPossible with maxUnavailable 1, and
// the highest Instance's promoted pod has failed readiness past the
// stuck-pod grace while its row stays Ready. A push that changes the pod
// template's metadata alone is a diff an in-place step patches without
// replacing a container, which would leave that pod exactly as dark as it
// found it with the one unavailable slot spent on the wait. The roll takes
// the dark Instance first as a recreate: its pod is replaced at the target
// and serves again, the peers are patched in place after it within the
// budget, and the roll completes with every Instance serving on the new
// revision; no repair opens under policy None. Standalone and listed in a
// rollout group whose gate waives an in-place start.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Update/InPlace/timer.stuckPodGrace/before
func TestReconcile_MetadataPushOverADarkInstance_InPlaceStepRecreatesIt(t *testing.T) {
	const replicas = 4
	for _, shape := range []struct {
		name  string
		gated bool
	}{{"standalone", false}, {"rolling group", true}} {
		t.Run(shape.name, func(t *testing.T) {
			h, victim := unreadyVictimHarness(t, workloadtypes.RestartPolicyNone, workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1, replicas)
			if shape.gated {
				consults := 0
				h.gate = rollingGroupGate(h, replicas, 0, 1, &consults)
			}
			h.clk.Step(h.stuckGrace)
			h.events = nil
			before := map[int32]string{}
			for idx := int32(0); idx < replicas; idx++ {
				before[idx] = podUIDsOf(h.podsOf(idx))
			}
			rev := h.pushMetadataRevision("two")
			var firstLanded []int32
			invariant := func() {
				if h.repairInFlight() || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
					h.dumpState("repair")
					t.Fatalf("a repair opened on the dark Instance under policy None: %v", h.events)
				}
				if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > 1 {
					h.dumpState("budget")
					t.Fatalf("%d Instances offline for the roll, budget 1", n)
				}
				if n := h.servingInstances(); n < replicas-2 {
					h.dumpState("floor")
					t.Fatalf("%d Instances in rotation, floor %d", n, replicas-2)
				}
				if firstLanded != nil {
					return
				}
				if landed := h.landedOn(rev); len(landed) > 0 {
					firstLanded = landed
					for peer := int32(0); peer < victim; peer++ {
						if !h.untouchedOn(peer, h.revV1) {
							h.dumpState("first landing")
							t.Fatalf("instance %d was rolled before the dark instance %d landed (landed %v)", peer, victim, landed)
						}
					}
				}
			}
			if !h.runWithInvariant(100, func() bool { return h.settledOn(rev, replicas) }, invariant) {
				h.dumpState("roll")
				t.Fatalf("the roll never completed over the dark Instance; last hold %+v", h.lastHold())
			}
			if firstLanded == nil || firstLanded[0] != victim {
				t.Fatalf("instances landed first = %v, want the dark instance %d", firstLanded, victim)
			}
			if podUIDsOf(h.podsOf(victim)) == before[victim] {
				t.Fatalf("instance %d keeps its dark pod: a patch that replaces no container cannot restore it", victim)
			}
			for peer := int32(0); peer < victim; peer++ {
				if podUIDsOf(h.podsOf(peer)) != before[peer] {
					t.Fatalf("instance %d was rebuilt; a serving peer is patched in place", peer)
				}
			}
			if n := h.servingInstances(); n != replicas {
				h.dumpState("after the roll")
				t.Fatalf("%d Instances serve after the roll, want %d", n, replicas)
			}
			if !h.sawEvent(workloadtypes.EventReasonInPlaceUpdateNotPossible) {
				t.Fatalf("the fallback to recreate must be announced: %v", h.events)
			}
		})
	}
}

// The rows the Create pass does not own. A Failed row that ran a revision,
// and an attempt parked after its disposition while any pod of its set
// stands, belong to the roll and its ladder: the Create pass neither
// promotes nor refills them. The one Failed row it adopts was never
// promoted, holds every pod at its active ordinal on the target, and its
// target's ladder admits.

// parkedRetryLadder paces the parked stories: a first backoff long enough
// that the parked attempt is observed over several passes before the
// ladder admits a fresh one.
var parkedRetryLadder = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 10 * time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}

// attemptParkedAt reports whether Instance 0 carries an attempt parked
// after its disposition, pinned to rev.
func (h *recoveryHarness) attemptParkedAt(rev *appsv1.ControllerRevision) bool {
	row := h.instance(0)
	return row != nil && workloadtypes.OperationParked(row.Operation) && row.Operation.TargetRevision == rev.Name
}

// newParkedRecreateHarness is one Instance, a single pod or a
// leader+worker gang, serving v1 under RecreatePod with restartPolicy
// None, pushed onto the unpullable revision until its attempt is parked:
// the drained set was rebuilt at the pushed revision, every member sits
// in ImagePullBackOff, the stuck-pod grace disposed the attempt, and the
// row keeps it parked, reading Failed, with the pushed revision's block in
// Backoff. prepare runs before the initial create, for a story that needs
// the node model or a termination grace.
func newParkedRecreateHarness(t *testing.T, multiPod bool, prepare func(h *recoveryHarness)) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, multiPod)
	h.recorder = record.NewFakeRecorder(256)
	none := workloadtypes.RestartPolicyNone
	h.lifecycle.RestartPolicy = &none
	h.retryPolicy = parkedRetryLadder
	h.stepCap = recoveryStepFloor
	if prepare != nil {
		prepare(h)
	}
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	h.driveToReadyOnV1()
	h.setTarget(h.revBad, badImage)
	if !h.run(40, func() bool { return h.attemptParkedAt(h.revBad) }) {
		h.dumpState("push")
		t.Fatalf("the recreate onto the unpullable revision never parked its attempt")
	}
	row := h.instance(0)
	if row.Phase != workloadtypes.InstancePhaseFailed || row.RunningRevision != h.revV1.Name {
		h.dumpState("parked")
		t.Fatalf("a parked attempt whose set is wedged reads Failed on the running revision, got %+v", *row)
	}
	if block := h.findBlock(h.revBad.Name); block == nil || block.State != workloadtypes.RetryBlockBackoff {
		h.dumpState("parked")
		t.Fatalf("the disposition counts the wave on the pushed revision's ladder, got %+v", block)
	}
	if pods := h.podsOf(0); len(pods) != len(h.desired.Runners) || len(h.podsOfOnImage(0, badImage)) != len(pods) {
		h.dumpState("parked")
		t.Fatalf("the parked set is the whole pod set at the pushed revision, got %d pod(s), %d on the pushed image", len(pods), len(h.podsOfOnImage(0, badImage)))
	}
	if len(h.servingPods()) != 0 {
		t.Fatalf("a set parked before its promotion carries no serving gate")
	}
	h.events = nil
	return h
}

// requireParkedRowLeftAlone is the per-step invariant of the parked
// stories: the row keeps the parked attempt and reads Failed, no Create
// attempt opens over it, no pod of the Instance runs the running
// revision, and the Create pass promotes nothing.
func (h *recoveryHarness) requireParkedRowLeftAlone() {
	h.t.Helper()
	row := h.instance(0)
	if row == nil || !h.attemptParkedAt(h.revBad) || row.Phase != workloadtypes.InstancePhaseFailed {
		h.dumpState("parked row taken")
		h.t.Fatalf("the parked attempt is the roll's while a pod of its set stands; the row moved: %+v", row)
	}
	if workloadtypes.StateOf(row) == workloadtypes.StateCreateCreatePods {
		h.t.Fatalf("a Create attempt opened over the parked one: %+v", *row)
	}
	if pods := h.podsOfOnImage(0, goodImage); len(pods) != 0 {
		h.dumpState("mixed revisions")
		h.t.Fatalf("%s was rebuilt at the running revision beside the parked set's members on the pushed one", pods[0].Name)
	}
	if h.sawEvent(workloadtypes.EventReasonInstanceReady) {
		h.t.Fatalf("the Create pass promoted the parked row: %v", h.events)
	}
	if len(h.servingPods()) != 0 {
		h.t.Fatalf("a pod of the parked set was marked serving outside any attempt's promote")
	}
}

// requireFreshAttemptLands heals the pushed image and lets the ladder
// admit a fresh attempt: the Instance settles on the pushed revision
// through pods that fresh attempt made, none of the parked set among
// them, and the Create pass never promoted the row on the way.
func (h *recoveryHarness) requireFreshAttemptLands(parkedSet map[string]bool) {
	h.t.Helper()
	h.badImageHeals = true
	if !h.run(80, func() bool { return h.settledOn(h.revBad, 1) }) {
		h.dumpState("fresh attempt")
		h.t.Fatalf("the ladder's fresh attempt never settled the Instance on the pushed revision")
	}
	for _, pod := range h.podsOf(0) {
		if parkedSet[wedgeKey(pod)] {
			h.t.Fatalf("%s of the parked set serves the promoted Instance; a parked set is replaced by the attempt that promotes", pod.Name)
		}
	}
	if h.sawEvent(workloadtypes.EventReasonInstanceReady) {
		h.t.Fatalf("the Create pass promoted the row; only the fresh attempt's promote may: %v", h.events)
	}
	if !h.sawEvent(workloadtypes.EventReasonRecreateUpdateCompleted) {
		h.t.Fatalf("the fresh recreate attempt never reported its promote: %v", h.events)
	}
}

// TestParkedRecreate_HealedSetIsNotPromotedByTheCreatePass: the parked
// set's image becomes pullable and every member reports ContainersReady
// on the pushed revision. A set parked before its promotion carries no
// serving gate and is promoted only by a later attempt: the row keeps the
// parked attempt and reads Failed, no member is marked serving, the
// ladder keeps its count, and the fresh attempt the ladder admits
// replaces the set and promotes.
//
// Cells: instance/Failed/Parked/pod.containersReady[source]/before, instance/Failed/Parked/pod.ready[source]/before
func TestParkedRecreate_HealedSetIsNotPromotedByTheCreatePass(t *testing.T) {
	for _, shape := range []struct {
		name     string
		multiPod bool
	}{
		{name: "single pod"},
		{name: "gang", multiPod: true},
	} {
		t.Run(shape.name, func(t *testing.T) {
			h := newParkedRecreateHarness(t, shape.multiPod, nil)
			parkedSet := podIdentities(h.podsOf(0))
			block := *h.findBlock(h.revBad.Name)
			h.badImageHeals = true
			healed := false
			h.runWithInvariant(6, func() bool { return false }, func() {
				t.Helper()
				h.requireParkedRowLeftAlone()
				if b := h.findBlock(h.revBad.Name); b == nil || b.State != block.State || b.AttemptsStarted != block.AttemptsStarted {
					t.Fatalf("the pushed revision's ladder moved without an attempt: %+v -> %+v", block, b)
				}
				ready := 0
				for _, pod := range h.podsOf(0) {
					if podreadiness.IsContainersReady(pod) {
						ready++
					}
				}
				if ready == len(h.desired.Runners) {
					healed = true
				}
			})
			if !healed {
				t.Fatalf("the healed set never reported ContainersReady in full; the story observed nothing")
			}
			h.requireFreshAttemptLands(parkedSet)
		})
	}
}

// TestRollback_AtTheLastStepOfAMetadataRollOverADarkInstance_Lands: the
// metadata push above, rolled back once every Instance but one has landed
// it. The dark Instance was replaced first, so the roll reaches that step
// instead of stalling on it; the rollback settles every Instance on the
// starting revision with no pod of the new revision left and the capacity
// floor held. With the readiness cause lifted by the replacement the
// Instance serves on the start; with the cause outliving every pod of the
// Instance, each fresh set serves and goes dark again, and the row ends
// Ready with its serving count below its pod count, held behind by nothing.
//
// Cells: instance/Ready/pod.runningNotReady[source]/after@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/after@T-ready-rollback-recreate, instance/Ready/spec.revision/before
func TestRollback_AtTheLastStepOfAMetadataRollOverADarkInstance_Lands(t *testing.T) {
	const replicas = 4
	for _, cause := range []struct {
		name string
		kept bool
	}{{"cause lifted with the pod", false}, {"cause kept", true}} {
		t.Run(cause.name, func(t *testing.T) {
			h, victim := unreadyVictimHarness(t, workloadtypes.RestartPolicyNone, workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1, replicas)
			h.clk.Step(h.stuckGrace)
			h.events = nil
			passAt := h.clk.Now()
			invariant := func() {
				readAt := passAt
				passAt = h.clk.Now()
				if cause.kept {
					h.keepReadinessCause(victim)
				}
				if h.repairInFlight() || h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
					h.dumpState("repair")
					t.Fatalf("a repair opened on the dark Instance: %v", h.events)
				}
				if n := h.servingInstances(); n < replicas-2 {
					h.dumpState("floor")
					t.Fatalf("%d Instances in rotation, floor %d", n, replicas-2)
				}
				if holdNamesInstance(h.verdict, victim) && !h.unreadyInsideGraceAt(victim, readAt) {
					h.dumpState("held on the dark Instance")
					t.Fatalf("the roll is held on the dark Instance %d: %q", victim, h.verdict.Reason)
				}
			}
			rev := h.pushMetadataRevision("two")
			if !h.runWithInvariant(120, func() bool { return int32(len(h.landedOn(rev))) >= replicas-1 }, invariant) {
				h.dumpState("roll")
				t.Fatalf("the roll never reached its last step; last hold %+v", h.lastHold())
			}

			h.setTarget(h.revV1, goodImage)
			landed := func() bool {
				if !h.settledOn(h.revV1, replicas) {
					return false
				}
				row := h.instance(victim)
				if cause.kept {
					return row != nil && row.ServingPodCount < row.PodCount && row.ReadyPodCount < row.PodCount
				}
				return h.servingInstances() == replicas
			}
			if !h.runWithInvariant(120, landed, invariant) {
				h.dumpState("after the rollback")
				t.Fatalf("the rollback did not settle on %s; victim = %+v", h.revV1.Name, h.instance(victim))
			}
			if h.livePodOnRevision(rev) {
				t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
			}
			if cause.kept && h.instanceServes(victim) {
				t.Fatalf("instance %d serves while its cause stays", victim)
			}
		})
	}
}

// A gang source stamped Failed at its drain step is past the point of no
// return: it has left rotation behind a replacement gang that is in
// rotation, so the replacement is the Instance's only serving set. The
// stories below pin that an operator edit reaching the row there never
// takes that set down: the cycle finishes on its pin and the edit takes
// effect from the promoted replacement.

// failedGangSurgeAtDrainStep drives a gang Component through a push whose
// replacement clears the promote bar and takes the source out of rotation,
// then fails a replacement member's readiness until the operation deadline
// stamps the source Failed at its drain step with the operation kept. It
// returns the harness, the replacement's index and the replacement's pods.
func failedGangSurgeAtDrainStep(t *testing.T) (*recoveryHarness, int32, []*corev1.Pod) {
	t.Helper()
	h := newRecoveryHarness(t, true)
	h.atomicStatus = true
	h.routed = true
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.driveToReadyOnV1()
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	h.setTarget(h.revFixed, fixedImage)

	atDrainStep := func() bool {
		s := h.instance(0)
		return s != nil && s.Operation != nil && s.Operation.SurgeIndex != nil &&
			s.Operation.Step == workloadtypes.UpdateStepSurgeDrain
	}
	if !h.run(20, atDrainStep) {
		h.dumpState("surge never reached the drain step")
		t.Fatalf("the gang surge never took the source out of rotation")
	}
	surgeIdx := *h.instance(0).Operation.SurgeIndex
	replacement := h.podsOf(surgeIdx)
	if len(replacement) != 2 {
		h.dumpState("replacement gang")
		t.Fatalf("replacement gang: got %d pods, want the leader and the worker", len(replacement))
	}
	for _, pod := range replacement {
		if !podreadiness.IsServing(pod) {
			t.Fatalf("replacement pod %s is not in rotation at the drain step", pod.Name)
		}
	}

	h.failReadiness(surgeIdx, "worker")
	failedAtDrainStep := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation != nil &&
			s.Operation.SurgeIndex != nil && s.Operation.Step == workloadtypes.UpdateStepSurgeDrain
	}
	if !h.run(20, failedAtDrainStep) {
		h.dumpState("deadline never stamped the source Failed")
		t.Fatalf("the operation deadline never stamped the drain-step source Failed")
	}
	return h, surgeIdx, replacement
}

// gangHandoffKept is the invariant both stories hold from the edit to the
// end of the handoff: every replacement pod is the same object, alive and
// in rotation; the replacement's row is never handed to the delete wave;
// and the source row, while it exists, still carries its surge continuation
// at the drain step rather than a recreate.
func (h *recoveryHarness) gangHandoffKept(surgeIdx int32, replacement []*corev1.Pod) func() {
	return func() {
		h.t.Helper()
		live := map[types.UID]*corev1.Pod{}
		for _, pod := range h.podsOf(surgeIdx) {
			live[pod.UID] = pod
		}
		for _, want := range replacement {
			pod, ok := live[want.UID]
			if !ok {
				h.dumpState("replacement pod gone")
				h.t.Fatalf("replacement pod %s was deleted behind a drained source", want.Name)
			}
			if !podreadiness.IsServing(pod) {
				h.dumpState("replacement pod unrouted")
				h.t.Fatalf("replacement pod %s left rotation behind a drained source", want.Name)
			}
		}
		if s := h.instance(surgeIdx); s != nil && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationDelete {
			h.dumpState("replacement handed to the delete wave")
			h.t.Fatalf("the replacement's row was handed to the delete wave while it was the only serving set")
		}
		if s := h.instance(0); s != nil && (s.Incarnation != 1 || s.Operation == nil || s.Operation.SurgeIndex == nil ||
			s.Operation.Step == workloadtypes.UpdateStepDrain) {
			h.dumpState("source left the surge machine")
			h.t.Fatalf("the drain-step source left the surge machine: %+v", s)
		}
	}
}

// gangHandedOver reports the end of the handoff: the source row is gone and
// the replacement is Ready on the pinned revision with no operation.
func (h *recoveryHarness) gangHandedOver(surgeIdx int32, pinned string) func() bool {
	return func() bool {
		if h.instance(0) != nil {
			return false
		}
		s := h.instance(surgeIdx)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.RunningRevision == pinned && s.Operation == nil
	}
}

// The roll is pinned back onto the running revision while a gang source
// sits Failed at its drain step. Zero revision distance reaches the row
// through no trigger of its own, and past the Surge step the cycle finishes
// on its pin: the replacement keeps serving through the rollback, is
// promoted once the drained source is gone, and the rolled-back target then
// re-enters with a fresh surge from the promoted gang.
//
// Cells: instance/Failed/GangSurgeDrain/spec.rollbackTarget[set]/before
func TestFailedGangSurgeAtDrainStep_RollbackKeepsTheReplacementAndFinishesTheHandoff(t *testing.T) {
	h, surgeIdx, replacement := failedGangSurgeAtDrainStep(t)
	kept := h.gangHandoffKept(surgeIdx, replacement)

	h.setTarget(h.revV1, goodImage)
	h.step()
	kept()

	h.restoreReadiness(surgeIdx, "worker")
	if !h.runWithInvariant(40, h.gangHandedOver(surgeIdx, h.revFixed.Name), kept) {
		h.dumpState("handoff never finished")
		t.Fatalf("the handoff never finished on the pinned revision after the rollback")
	}
	if !h.run(60, func() bool { return h.converged(h.revV1.Name) }) {
		h.dumpState("rollback never re-entered")
		t.Fatalf("the rolled-back target never re-entered from the promoted replacement")
	}
}

// The strategy is switched to RecreatePod while a gang source sits Failed
// at its drain step. The edit pins nothing on an attempt past its point of
// no return: no recreate opens on the drained source, the replacement keeps
// serving, the handoff finishes under the pinned strategy, and the failed
// attempt charges no ladder; the edit reaches the Instance at its next
// attempt.
//
// Cells: instance/Failed/GangSurgeDrain/spec.strategy/before
func TestFailedGangSurgeAtDrainStep_StrategyEditKeepsTheReplacementAndFinishesTheHandoff(t *testing.T) {
	h, surgeIdx, replacement := failedGangSurgeAtDrainStep(t)
	kept := h.gangHandoffKept(surgeIdx, replacement)

	h.useStrategy(workloadtypes.UpdateStrategyRecreatePod)
	h.step()
	kept()

	h.restoreReadiness(surgeIdx, "worker")
	if !h.runWithInvariant(40, h.gangHandedOver(surgeIdx, h.revFixed.Name), kept) {
		h.dumpState("handoff never finished")
		t.Fatalf("the handoff never finished under the pinned strategy after the edit")
	}
	h.settle(3)
	if !h.converged(h.revFixed.Name) {
		h.dumpState("not settled on the pinned revision")
		t.Fatalf("the Instance did not settle on the pinned revision after the handoff")
	}
	if b := h.findBlock(h.revFixed.Name); b != nil {
		t.Fatalf("the finished handoff charged the revision's ladder: %+v", *b)
	}
}

// TestParkedRecreate_LostGangMemberIsNotRefilledBesideTheParkedSet: a
// parked gang loses its worker. The gang is the roll's to replace whole
// at the target when its ladder admits: no member is rebuilt at the
// running revision beside the parked leader on the pushed one, the row
// keeps the parked attempt, and the fresh attempt rebuilds both members
// at the pushed revision.
//
// Cells: instance/Failed/Parked/pod.deleted[source]/before
func TestParkedRecreate_LostGangMemberIsNotRefilledBesideTheParkedSet(t *testing.T) {
	h := newParkedRecreateHarness(t, true, nil)
	parkedSet := podIdentities(h.podsOf(0))
	leader := h.podOf(0, "leader")
	h.loseRunner(0, "worker")
	h.runWithInvariant(6, func() bool { return false }, func() {
		t.Helper()
		h.requireParkedRowLeftAlone()
		pods := h.podsOf(0)
		if len(pods) != 1 || pods[0].UID != leader.UID {
			h.dumpState("short gang")
			t.Fatalf("the parked leader alone holds the index until the roll's next attempt, got %d pod(s)", len(pods))
		}
	})
	h.requireFreshAttemptLands(parkedSet)
	for _, pod := range h.podsOf(0) {
		if pod.Labels[query.LabelRevisionHash] != h.revBad.Labels[query.LabelRevisionHash] && !query.RevisionFromPod(pod).Same(query.RevisionOf(h.revBad)) {
			t.Fatalf("%s is not on the pushed revision after the fresh attempt", pod.Name)
		}
	}
}

// TestParkedRecreate_ForceDeletedMemberIsNotRecreatedInTheSweepsPass: a
// parked gang's worker is deleted by another hand on a node whose kubelet
// has stopped, so it wedges Terminating with no finalizer; the configured
// force-delete policy frees its name. The sweep acts on the pod, not on
// the row: the pass that force-deletes the worker rebuilds nothing, the
// row keeps the parked attempt, and the fresh attempt the ladder admits
// rebuilds the gang at the pushed revision.
//
// Cells: instance/Failed/Parked/pod.terminating[source]/before, instance/Failed/Parked/timer.forceDelete[overdueSlack]/before, instance/Failed/Parked/timer.forceDelete[nodeUnreachable]/before
func TestParkedRecreate_ForceDeletedMemberIsNotRecreatedInTheSweepsPass(t *testing.T) {
	h := newParkedRecreateHarness(t, true, func(h *recoveryHarness) {
		h.useNodes("node-a", "node-b")
		h.podGrace = recoveryStepFloor
		h.forceDelete = &workloadtypes.ForceDeletePolicy{OverdueSlack: recoveryStepFloor, NodeUnreachableThreshold: recoveryStepFloor}
	})
	parkedSet := podIdentities(h.podsOf(0))
	worker := h.podOf(0, "worker")
	leader := h.podOf(0, "leader")
	if worker.Spec.NodeName == "" || worker.Spec.NodeName == leader.Spec.NodeName {
		t.Fatalf("story shape: the worker needs a node of its own, got worker=%q leader=%q", worker.Spec.NodeName, leader.Spec.NodeName)
	}
	h.failNode(worker.Spec.NodeName)
	if err := h.c.Delete(h.ctx, worker); err != nil {
		t.Fatalf("delete worker: %v", err)
	}
	swept := false
	for i := 0; i < 10 && !swept; i++ {
		h.step()
		h.requireParkedRowLeftAlone()
		if !h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
			if !h.terminatingPod(worker) {
				t.Fatalf("the worker left the API before the policy acted")
			}
			continue
		}
		swept = true
		if h.terminatingPod(worker) {
			t.Fatalf("the sweep reported a force-delete but the worker still stands")
		}
		for _, pod := range h.podsOf(0) {
			if pod.Labels[query.LabelRunner] == "worker" {
				h.dumpState("refilled in the sweep's pass")
				t.Fatalf("the pass that freed the worker's name rebuilt %s under the parked attempt", pod.Name)
			}
		}
	}
	if !swept {
		h.dumpState("sweep")
		t.Fatalf("the force-delete policy never freed the wedged worker")
	}
	h.runWithInvariant(6, func() bool { return false }, func() {
		t.Helper()
		h.requireParkedRowLeftAlone()
		for _, pod := range h.podsOf(0) {
			if pod.Labels[query.LabelRunner] == "worker" {
				t.Fatalf("the freed worker name was refilled under the parked attempt by %s", pod.Name)
			}
		}
	})
	h.requireFreshAttemptLands(parkedSet)
}

// TestParkedRecreate_TerminalMemberDoesNotOpenACreateAttempt: the parked
// gang's leader is evicted and sits in phase Failed while the worker
// stands. A dead member of a parked set is not the Create pass's to
// recycle while a live member remains: no Create attempt opens, nothing
// is rebuilt at the running revision, and the fresh attempt the ladder
// admits drains the dead leader with the rest and rebuilds the gang.
//
// Cells: instance/Failed/Parked/pod.phaseTerminal[Failed]/before
func TestParkedRecreate_TerminalMemberDoesNotOpenACreateAttempt(t *testing.T) {
	h := newParkedRecreateHarness(t, true, nil)
	parkedSet := podIdentities(h.podsOf(0))
	leader := h.podOf(0, "leader")
	if h.evicted == nil {
		h.evicted = map[string]bool{}
	}
	h.evicted[wedgeKey(leader)] = true
	h.reportEvicted(leader)
	h.runWithInvariant(6, func() bool { return false }, func() {
		t.Helper()
		h.requireParkedRowLeftAlone()
		if h.sawEvent(workloadtypes.EventReasonTerminalPodRecycled) {
			t.Fatalf("the dead leader was recycled under a Create attempt: %v", h.events)
		}
		dead := false
		for _, pod := range h.podsOf(0) {
			if pod.UID == leader.UID && pod.Status.Phase == corev1.PodFailed {
				dead = true
			}
		}
		if !dead {
			h.dumpState("dead leader")
			t.Fatalf("the dead leader was removed outside any attempt")
		}
	})
	h.requireFreshAttemptLands(parkedSet)
}

// newHeldSurgeHarness is one single-pod Instance serving v1 whose surge
// onto the unpullable revision exhausted its ladder: the revision is Held,
// the row is Failed with no operation on the running revision, the source
// serves alone, and the last wedged replacement still stands beside it.
func newHeldSurgeHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(5)
	row := h.instance(0)
	if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || row.Operation != nil || row.RunningRevision != h.revV1.Name {
		h.dumpState("held")
		t.Fatalf("a Held single-pod surge leaves its source Failed with no operation on the running revision, got %+v", row)
	}
	if serving := h.servingPods(); len(serving) != 1 || serving[0].Spec.Containers[0].Image != goodImage {
		h.dumpState("held")
		t.Fatalf("the source alone serves at Held, got %d serving pod(s)", len(serving))
	}
	if bad := h.badPods(); len(bad) != 1 {
		h.dumpState("held")
		t.Fatalf("the last wedged replacement stands beside the source at Held, got %d", len(bad))
	}
	h.events = nil
	return h
}

// requireFailedSourceUntouched is the per-step invariant of the Held
// surge stories: the row stays Failed with no operation on the running
// revision at its ordinal, the source alone serves, no replacement
// carries the serving gate, the hold stands and nothing promotes.
func (h *recoveryHarness) requireFailedSourceUntouched(source *corev1.Pod) {
	h.t.Helper()
	row := h.instance(0)
	if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || row.Operation != nil ||
		row.RunningRevision != h.revV1.Name || row.ActiveOrdinal != 0 {
		h.dumpState("source adopted")
		h.t.Fatalf("a Failed row that ran a revision is never adopted; the row moved: %+v", row)
	}
	serving := h.servingPods()
	if len(serving) != 1 || serving[0].UID != source.UID {
		h.dumpState("rotation")
		h.t.Fatalf("the source alone serves through the hold, got %d serving pod(s)", len(serving))
	}
	for _, pod := range h.badPods() {
		if podreadiness.IsServing(pod) {
			h.t.Fatalf("the replacement %s was marked serving outside the surge", pod.Name)
		}
	}
	if !h.heldOn(h.revBad.Name) {
		h.t.Fatalf("the Held block on %s was dropped", h.revBad.Name)
	}
	if h.sawEvent(workloadtypes.EventReasonInstanceReady) {
		h.t.Fatalf("the Create pass promoted the Failed source: %v", h.events)
	}
}

// TestHeldSurge_LateReadyReplacementIsNotAdoptedByTheCreatePass: the
// registry comes back and the wedged replacement reports ContainersReady
// beside the Failed source. A replacement becoming runtime-ready does not
// rescue a Failed source: the row stays Failed on the running revision,
// the source alone serves, and the replacement is never marked serving.
//
// Cells: instance/Failed/pod.containersReady[target]/before, instance/Failed/pod.ready[target]/before, instance/Update/Surge/pod.ready[target]/after@T-surge-stuckgrace
func TestHeldSurge_LateReadyReplacementIsNotAdoptedByTheCreatePass(t *testing.T) {
	h := newHeldSurgeHarness(t)
	source := h.servingPods()[0]
	h.badImageHeals = true
	healed := false
	h.runWithInvariant(8, func() bool { return false }, func() {
		t.Helper()
		h.requireFailedSourceUntouched(source)
		for _, pod := range h.badPods() {
			if podreadiness.IsContainersReady(pod) {
				healed = true
			}
		}
	})
	if !healed {
		t.Fatalf("the healed replacement never reported ContainersReady; the story observed nothing")
	}
}

// TestHeldSurge_SourceLeftAloneStaysFailedWhileTheHoldStands: the wedged
// replacement is deleted by another hand and is gone, leaving the Failed
// source as the Instance's only pod. The source alone serving does not
// return the row to Ready: it stays Failed with no operation on the
// running revision while the Held block stands, and only the roll may
// move it from there.
//
// Cells: instance/Failed/pod.terminating[target]/before, instance/Failed/pod.deleted[target]/before
func TestHeldSurge_SourceLeftAloneStaysFailedWhileTheHoldStands(t *testing.T) {
	h := newHeldSurgeHarness(t)
	source := h.servingPods()[0]
	replacement := h.badPods()[0]
	if err := h.c.Delete(h.ctx, replacement); err != nil {
		t.Fatalf("delete replacement: %v", err)
	}
	h.runWithInvariant(8, func() bool { return false }, func() {
		t.Helper()
		h.requireFailedSourceUntouched(source)
		if pods := h.podsOf(0); len(pods) != 1 || pods[0].UID != source.UID {
			h.dumpState("source alone")
			t.Fatalf("the source is the Instance's only pod, got %d", len(pods))
		}
	})
}

// TestFailedSurgeSource_RolledBackReturnsToReadyWhileItsWreckageTerminates:
// a single-pod surge onto an image that never pulls parks the Instance at
// Failed with its wedged replacement standing; the replacement's node dies
// and the template is rolled back to the running revision, so the wreckage
// cleanup drains and deletes the replacement, which its dead kubelet never
// finishes. The Instance's own pod serves the roll target throughout, so
// the row returns to Ready on its running revision with no operation while
// the drained pod is still in the API: the promote reads the pods at the
// active ordinal and leaves the terminating alien to the sweep, and nothing
// touches the serving pod or removes the drained one before the policy
// boundary.
//
// Cells: instance/Failed/spec.revision/before, instance/Failed/pod.terminating[target]/before
func TestFailedSurgeSource_RolledBackReturnsToReadyWhileItsWreckageTerminates(t *testing.T) {
	story := abandonedReplacementStory{name: "single pod, the node dies after the drain"}
	policy := &workloadtypes.ForceDeletePolicy{NodeUnreachableThreshold: abandonedPodThreshold, OverdueSlack: abandonedPodSlack}
	h := newAbandonedReplacementHarness(t, story, policy)
	serving := podIdentities(h.podsOnImage(goodImage))
	victim, boundary := h.strandAbandonedReplacement(story, policy)
	idx, ok := query.InstanceIdxFromLabels(victim)
	if !ok {
		t.Fatalf("the drained pod %s carries no instance index", victim.Name)
	}
	// Passes with the clock still: no deadline is owed for the row to come
	// back, and the drained pod stays short of the policy boundary.
	returned := false
	for i := 0; i < 6 && !returned; i++ {
		if _, err := h.pass(); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		row := h.instance(idx)
		returned = row != nil && row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil && row.RunningRevision == h.revV1.Name
	}
	if h.clk.Now().After(boundary) {
		t.Fatalf("story shape: the clock crossed the policy boundary %v while the row was read", boundary.Format(time.TimeOnly))
	}
	if !h.terminatingPod(victim) || h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
		h.dumpState("drained pod")
		t.Fatalf("the drained pod %s must still be Terminating in the API before the policy boundary", victim.Name)
	}
	if !returned {
		h.dumpState("rolled back")
		t.Fatalf("the Instance never returned to Ready on its serving pod while its drained replacement stood: %+v", h.instance(idx))
	}
	h.requireServingPodsKept(serving)
}

// The escalation judges an attempt on the observation the pass opened
// with; a promote the same pass lands from a fresher read wins, and the
// deadline stamp leaves the promoted row alone.
//
// Cells: instance/Update/InPlace/timer.operationDeadline/boundary@T-inplace-ready
func TestDeadlineOnThePromotePass_InPlaceRowStaysReady(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.retryPolicy = nil
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	h.useStrategy(workloadtypes.UpdateStrategyInPlaceIfPossible)
	h.driveToReadyOnV1()

	h.setTarget(h.revFixed, fixedImage)
	// The patched container is back up and the roll has restored the gate;
	// the kubelet has not folded it into PodReady yet, so nothing promoted.
	restored := func() bool {
		row, pods := h.instance(0), h.podsOf(0)
		return row != nil && row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepInPlace &&
			len(pods) == 1 && pods[0].Spec.Containers[0].Image == fixedImage &&
			podreadiness.IsContainersReady(pods[0]) && podreadiness.IsServing(pods[0]) && !podreadiness.IsPodReady(pods[0])
	}
	if !h.run(40, restored) {
		h.dumpState("in-place gate restored")
		t.Fatalf("the in-place roll never restored the serving gate on the patched pod")
	}

	h.clk.Step(31 * time.Minute)
	h.cacheLagOnce = true
	h.step()

	row := h.instance(0)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.RunningRevision != h.revFixed.Name {
		h.dumpState("deadline on the promote pass")
		t.Fatalf("row = %+v, want Ready on %s with no operation: the promote landed before the deadline stamp", row, h.revFixed.Name)
	}
	if len(h.failedWarnings) != 0 {
		t.Fatalf("InstanceFailed warnings = %v, want none for a row the pass promoted", h.failedWarnings)
	}
}

// Cells: instance/Update/SurgeDrain/timer.operationDeadline/boundary@T-surgedrain-promote
func TestDeadlineOnThePromotePass_SinglePodSurgeRowStaysReady(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.routed = true
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	h.useStrategy(workloadtypes.UpdateStrategySurgeThenDrain)
	h.driveToReadyOnV1()

	h.setTarget(h.revFixed, fixedImage)
	// The drained source is gone and the replacement is the only pod left;
	// the next pass would promote it.
	sourceGone := func() bool {
		row, pods := h.instance(0), h.podsOf(0)
		return row != nil && row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepSurgeDrain &&
			len(pods) == 1 && pods[0].Labels[query.LabelPodOrdinal] == "1"
	}
	if !h.run(40, sourceGone) {
		h.dumpState("surge drain")
		t.Fatalf("the surge never deleted its drained source")
	}
	// The replacement is lost first, so the drain step rebuilds it and the
	// rebuilt pod reaches ContainersReady on the pass the deadline elapses.
	if err := h.c.Delete(h.ctx, h.podsOf(0)[0]); err != nil {
		t.Fatalf("lose the replacement: %v", err)
	}
	h.step()
	if pods := h.podsOf(0); len(pods) != 1 || podreadiness.IsServing(pods[0]) {
		h.dumpState("replacement rebuilt")
		t.Fatalf("pods = %d, want the one rebuilt replacement not yet serving", len(pods))
	}

	h.clk.Step(31 * time.Minute)
	h.step()

	row := h.instance(0)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.RunningRevision != h.revFixed.Name {
		h.dumpState("deadline on the promote pass")
		t.Fatalf("row = %+v, want Ready on %s with no operation: the promote landed before the deadline stamp", row, h.revFixed.Name)
	}
	if len(h.failedWarnings) != 0 {
		t.Fatalf("InstanceFailed warnings = %v, want none for a row the pass promoted", h.failedWarnings)
	}
	if b := h.findBlock(h.revFixed.Name); b != nil {
		t.Fatalf("RetryBlock for %s = %+v, want none: an attempt that won its promote counts no wave on its revision's ladder", h.revFixed.Name, b)
	}
}

// Cells: instance/Create/CreatePods/timer.operationDeadline/boundary@T-create-ready
func TestDeadlineOnThePromotePass_CreateRowStaysReady(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	h.setTarget(h.revV1, goodImage)
	// The create pass has written the serving gate on the ContainersReady
	// pod; the kubelet has not folded it into PodReady yet.
	gated := func() bool {
		row, pods := h.instance(0), h.podsOf(0)
		return row != nil && row.Phase == workloadtypes.InstancePhaseCreating && len(pods) == 1 &&
			podreadiness.IsServing(pods[0]) && !podreadiness.IsPodReady(pods[0])
	}
	if !h.run(10, gated) {
		h.dumpState("create gate written")
		t.Fatalf("the create pass never wrote the serving gate")
	}

	h.clk.Step(31 * time.Minute)
	h.cacheLagOnce = true
	h.step()

	row := h.instance(0)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil || row.RunningRevision != h.revV1.Name {
		h.dumpState("deadline on the promote pass")
		t.Fatalf("row = %+v, want Ready on %s with no operation: the promote landed before the deadline stamp", row, h.revV1.Name)
	}
	if len(h.failedWarnings) != 0 {
		t.Fatalf("InstanceFailed warnings = %v, want none for a row the pass promoted", h.failedWarnings)
	}
	if b := h.findBlock(h.revV1.Name); b != nil {
		t.Fatalf("RetryBlock for %s = %+v, want none: an attempt that won its promote counts no wave on its revision's ladder", h.revV1.Name, b)
	}
}

// A surge holds its source out of rotation under its own writer for the
// endpoint-convergence window before deleting it; a deadline that elapses
// inside that window, with the replacement Ready and routed, finds the
// Instance serving and fails nothing.
//
// Cells: instance/Update/SurgeDrain/timer.operationDeadline/before
func TestDeadlineInsideTheSurgeDrainWindow_DoesNotFailTheSurge(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.routed = true
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	h.useStrategy(workloadtypes.UpdateStrategySurgeThenDrain)
	h.driveToReadyOnV1()

	h.setTarget(h.revFixed, fixedImage)
	// The step has advanced: the replacement serves and the source's gate
	// is off under the surge's writer, with the source still routed.
	draining := func() bool {
		row := h.instance(0)
		if row == nil || row.Operation == nil || row.Operation.Step != workloadtypes.UpdateStepSurgeDrain {
			return false
		}
		for _, pod := range h.podsOf(0) {
			if pod.Labels[query.LabelPodOrdinal] == "0" && podreadiness.HeldNotServing(pod) {
				return true
			}
		}
		return false
	}
	if !h.run(40, draining) {
		h.dumpState("surge drain")
		t.Fatalf("the surge never reached its drain step")
	}

	h.clk.Step(31 * time.Minute)
	h.step()

	row := h.instance(0)
	if row == nil || row.Phase == workloadtypes.InstancePhaseFailed || row.LastFailure != nil {
		h.dumpState("deadline inside the drain window")
		t.Fatalf("row = %+v, want the surge still in flight or promoted, not Failed", row)
	}
	if len(h.failedWarnings) != 0 {
		t.Fatalf("InstanceFailed warnings = %v, want none for a serving Instance", h.failedWarnings)
	}
	if !h.run(20, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("after the drain window")
		t.Fatalf("the surge did not complete on %s after the deadline elapsed inside its drain window", h.revFixed.Name)
	}
}

// After the hand-over of a gang surge, with the replacement in rotation and
// the source out of it, the replacement is the Instance's only serving set.
// The stories below pin what happens when that set dies there: it is
// rebuilt under a fresh deadline, every rebuild counts on the pinned
// revision's ladder, and the ladder's limit fails the Instance and holds.

// The whole replacement gang is deleted after the hand-over, while the
// source is out of rotation behind it. The loss closes the attempt: the
// source is Failed with its surge kept and the pinned revision's ladder
// counts the attempt. The next pass rebuilds the gang at once under a
// fresh deadline with the retry counted on the operation, without waiting
// out the ladder's backoff, and the hand-over finishes on the pinned
// revision.
//
// Cells: instance/Update/SurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/timer.retryAt/before, instance/Update/GangSurgeTarget/pod.deleted[target]/before
func TestGangSurgeAfterHandover_ReplacementLostIsRebuiltUnderAFreshDeadlineAndCounted(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	before := *h.instance(0).Operation

	h.losePods(surgeIdx)
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 0)

	if !h.run(10, h.rearmedRebuild(1)) {
		h.dumpState("never re-armed")
		t.Fatalf("the replacement was not rebuilt after the loss")
	}
	h.requireFreshWindow(before)
	if got := len(h.podsOf(surgeIdx)); got != 2 {
		h.dumpState("rebuild")
		t.Fatalf("rebuilt replacement: got %d pods, want the leader and the worker", got)
	}
	if !h.run(40, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("handoff never finished")
		t.Fatalf("the rebuilt replacement was never promoted on the pinned revision")
	}
	if b := h.findBlock(h.revFixed.Name); b != nil {
		t.Fatalf("the finished handoff left the ladder standing: %+v", *b)
	}
}

// One member of the replacement gang is deleted after the hand-over. The
// loss closes the attempt as a whole loss does and counts it; the surviving
// member keeps serving; the next pass rebuilds the member at once under a
// fresh deadline, and the hand-over finishes on the pinned revision.
//
// Cells: instance/Update/SurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/pod.deleted[target]/before, instance/Update/GangSurgeTarget/pod.deleted[target]/before
func TestGangSurgeAfterHandover_LostMemberIsRebuiltUnderAFreshDeadlineAndCounted(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	before := *h.instance(0).Operation
	leader := h.podOf(surgeIdx, "leader").UID

	h.loseRunner(surgeIdx, "worker")
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 1)
	if pod := h.podOf(surgeIdx, "leader"); pod.UID != leader || !podreadiness.IsServing(pod) {
		t.Fatalf("the surviving leader did not keep serving through the loss")
	}

	if !h.run(10, h.rearmedRebuild(1)) {
		h.dumpState("never re-armed")
		t.Fatalf("the lost member was not rebuilt after the loss")
	}
	h.requireFreshWindow(before)
	pods := h.podsOf(surgeIdx)
	if len(pods) != 2 {
		h.dumpState("rebuild")
		t.Fatalf("rebuilt replacement: got %d pods, want the leader and the worker", len(pods))
	}
	for _, pod := range pods {
		if pod.Labels[query.LabelRunner] == "leader" && pod.UID != leader {
			t.Fatalf("the surviving leader was rebuilt along with the lost member")
		}
	}
	if !h.run(40, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("handoff never finished")
		t.Fatalf("the rebuilt replacement was never promoted on the pinned revision")
	}
}

// The whole replacement gang dies after the hand-over and the loss closes
// the attempt; the operator then re-applies the starting revision while the
// attempt is parked. The pin is withdrawn, so nothing is rebuilt at it when
// the ladder's backoff comes due: the pair ends, the source gang returns to
// rotation on the starting revision with its drain hold lifted, the marker
// is removed, and no pod of the withdrawn revision is created again.
//
// Cells: instance/Failed/GangSurgeDrain/spec.revision/before, instance/Failed/GangSurgeDrain/timer.retryAt/before
func TestGangSurgeAfterHandover_ReplacementLostThenRollbackEndsThePairOnTheStartingRevision(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	h.losePods(surgeIdx)
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 0)
	source := map[types.UID]struct{}{}
	for _, pod := range h.podsOf(0) {
		source[pod.UID] = struct{}{}
	}

	h.setTarget(h.revV1, goodImage)
	noWithdrawnPod := h.noPodOnRevisionInvariant(h.revFixed)
	ended := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
			s.RunningRevision == h.revV1.Name && h.instance(surgeIdx) == nil
	}
	if !h.runWithInvariant(10, ended, noWithdrawnPod) {
		h.dumpState("pair never ended")
		t.Fatalf("the rollback did not end the pair whose replacement was lost: %+v", h.instance(0))
	}
	pods := h.podsOf(0)
	if len(pods) != 2 {
		t.Fatalf("source gang after the rollback: got %d pods, want the leader and the worker it kept", len(pods))
	}
	for _, pod := range pods {
		if _, kept := source[pod.UID]; !kept {
			t.Fatalf("source pod %s was rebuilt; the source gang runs the starting revision and keeps its pods", pod.Name)
		}
		if !podreadiness.IsServing(pod) {
			t.Fatalf("source pod %s is not back in rotation after the pair ended", pod.Name)
		}
	}
	// The ladder's backoff elapses with the revision withdrawn: nothing
	// re-arms, and no repair opens on the source.
	h.runWithInvariant(15, func() bool { return false }, noWithdrawnPod)
	if got := len(h.podsOf(surgeIdx)); got != 0 {
		t.Fatalf("replacement index %d holds %d pod(s) after the ladder's clock; a withdrawn revision is not retried", surgeIdx, got)
	}
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("restarts recorded = %d, want none: the rollback owns the Instance: %v", n, h.events)
	}
	if !ended() {
		h.dumpState("after the ladder's clock")
		t.Fatalf("the Instance left Ready on the starting revision after the ladder's clock: %+v", h.instance(0))
	}
}

// The drained source is deleted and the whole replacement gang dies before
// the promote; the loss closes the attempt. The operator then re-applies
// the starting revision. The pin is withdrawn and no source pod stands, so
// the pair ends as a fresh start: the source row re-enters Failed with no
// attempt on the revision it ran, which is the roll target again, and the
// Create pass rebuilds the gang there without a repair; no pod of the
// withdrawn revision is created again.
//
// Cells: instance/Failed/GangSurgeDrain/spec.revision/before, instance/Failed/GangSurgeDrain/timer.retryAt/before
func TestGangSurgeAfterHandover_ReplacementLostWithSourceGoneThenRollbackRebuildsAtTheTarget(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	sourceGone := func() bool { return len(h.podsOf(0)) == 0 && h.instance(0) != nil && h.instance(0).Operation != nil }
	if !h.run(30, sourceGone) {
		h.dumpState("source never drained")
		t.Fatalf("the drained source was never deleted behind the serving replacement")
	}
	h.losePods(surgeIdx)
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 0)

	h.setTarget(h.revV1, goodImage)
	noWithdrawnPod := h.noPodOnRevisionInvariant(h.revFixed)
	rebuilt := func() bool {
		s := h.instance(0)
		return s != nil && s.Operation == nil && s.RunningRevision == h.revV1.Name &&
			h.instance(surgeIdx) == nil && len(h.podsOf(0)) == 2
	}
	if !h.runWithInvariant(15, rebuilt, noWithdrawnPod) {
		h.dumpState("never rebuilt at the target")
		t.Fatalf("the source was not rebuilt at the starting revision after the rollback: %+v", h.instance(0))
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	if !h.runWithInvariant(40, func() bool { return h.converged(h.revV1.Name) }, noWithdrawnPod) {
		h.dumpState("never converged")
		t.Fatalf("the rebuilt gang never settled Ready on the starting revision")
	}
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("restarts recorded = %d, want none: the fresh start is the Create pass's, not a repair's: %v", n, h.events)
	}
}

// noPodOnRevisionInvariant fails the test as soon as a live pod carries
// rev's hash: the invariant a rollback leaves behind for the revision it
// withdrew.
func (h *recoveryHarness) noPodOnRevisionInvariant(rev *appsv1.ControllerRevision) func() {
	hash := query.RevisionOf(rev).Hash()
	return func() {
		for _, pod := range h.livePods() {
			if pod.Labels[query.LabelRevisionHash] == hash {
				h.dumpState("withdrawn revision retried")
				h.t.Fatalf("pod %s was created on the withdrawn revision %s after the rollback", pod.Name, rev.Name)
			}
		}
	}
}

// A replacement member is deleted by hand with a grace period after the
// hand-over and exits cleanly, so it reads Succeeded while it is removed.
// The recycle takes the dead member, and once the object is gone the
// attempt recreates it at once, as it stands: the source never reads
// Failed, the recycle is counted once, no wave lands on the pinned
// revision's ladder, nothing is announced as a rebuilt replacement, and
// the hand-over finishes with the whole gang on the pinned revision.
//
// Cells: instance/Update/SurgeDrain/pod.phaseTerminal[Succeeded]/before, instance/Update/SurgeDrain/pod.deleted[target]/before
func TestGangSurgeAfterHandover_RecycledMemberIsRecreatedAtOnce(t *testing.T) {
	for _, runner := range []string{"leader", "worker"} {
		t.Run(runner, func(t *testing.T) {
			h, surgeIdx := gangSurgeHandedOver(t)
			// Deletes are graceful from here: the kubelet publishes the
			// stopped pod before it removes the object.
			h.podGrace = 30 * time.Second
			victim := h.podOf(surgeIdx, runner)
			h.deleteExitingClean(victim)

			attemptStands := func() {
				s := h.instance(0)
				if s == nil || s.Phase != workloadtypes.InstancePhaseUpdating || s.Operation == nil {
					h.dumpState("attempt closed")
					t.Fatalf("the recycled member's removal closed the attempt: %+v", s)
				}
				if b := h.findBlock(h.revFixed.Name); b != nil {
					h.dumpState("ladder charged")
					t.Fatalf("the recycled member's removal was counted as a lost replacement: %+v", *b)
				}
			}
			recreated := func() bool {
				pods := h.podsOf(surgeIdx)
				if len(pods) != 2 {
					return false
				}
				for _, pod := range pods {
					if pod.Name == victim.Name && pod.UID != victim.UID {
						return true
					}
				}
				return false
			}
			if !h.runWithInvariant(8, recreated, attemptStands) {
				h.dumpState("not recreated at once")
				t.Fatalf("the recycled %s was not recreated as soon as its object was gone", runner)
			}
			if s := h.instance(0); s.Operation.RetryCount != 1 {
				t.Fatalf("RetryCount = %d, want the recycle counted once and no re-arm", s.Operation.RetryCount)
			}
			if !h.run(40, func() bool { return h.converged(h.revFixed.Name) }) {
				h.dumpState("handoff never finished")
				t.Fatalf("the hand-over did not finish on the pinned revision after the recreate")
			}
			for _, e := range h.events {
				if strings.Contains(e, "GangSurgeRebuilt") {
					t.Fatalf("a recycled member was announced as a rebuilt replacement: %s", e)
				}
			}
		})
	}
}

// deleteExitingClean is a pod deleted by hand with a grace period whose
// process exits 0 on SIGTERM: the kubelet publishes it Succeeded while it
// is removed, then removes it.
func (h *recoveryHarness) deleteExitingClean(pod *corev1.Pod) {
	h.t.Helper()
	if h.exitsCleanOnStop == nil {
		h.exitsCleanOnStop = map[string]bool{}
	}
	h.exitsCleanOnStop[pod.Name] = true
	if err := h.c.Delete(h.ctx, pod); err != nil {
		h.t.Fatalf("delete %s: %v", pod.Name, err)
	}
}

// The rebuilt replacement dies again, after it came up and the drained
// source was deleted, with the ladder at its limit. The second loss holds
// the pinned revision: the pair is abandoned, the Instance is marked Failed
// with no attempt, and nothing is rebuilt until a corrected revision or an
// operator reset.
//
// Cells: instance/Update/SurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/pod.deleted[target]/before
func TestGangSurgeAfterHandover_ReplacementLostAgainHoldsTheRevisionAndFailsTheInstance(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	h.losePods(surgeIdx)
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 0)

	cameUpAgain := func() bool {
		s := h.instance(0)
		if s == nil || s.Phase != workloadtypes.InstancePhaseUpdating || s.Operation == nil ||
			s.Operation.RetryCount != 1 || len(h.podsOf(0)) != 0 {
			return false
		}
		rebuilt := h.podsOf(surgeIdx)
		if len(rebuilt) != 2 {
			return false
		}
		for _, pod := range rebuilt {
			if !podreadiness.IsServing(pod) {
				return false
			}
		}
		return true
	}
	if !h.run(30, cameUpAgain) {
		h.dumpState("rebuild never came up")
		t.Fatalf("the rebuilt replacement never came up behind the deleted source")
	}
	h.losePods(surgeIdx)
	if !h.run(10, func() bool { return h.heldOn(h.revFixed.Name) }) {
		h.dumpState("ladder never held")
		t.Fatalf("the second loss did not hold the pinned revision")
	}
	h.settle(6)
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != h.revV1.Name {
		h.dumpState("not held at Failed")
		t.Fatalf("the exhausted ladder did not mark the Instance Failed with its attempt released: %+v", s)
	}
	if h.instance(surgeIdx) != nil {
		t.Fatalf("the replacement index was not released with the held surge")
	}
	if pods := h.livePods(); len(pods) != 0 {
		h.dumpState("rebuilt after the hold")
		t.Fatalf("%d pod(s) were rebuilt after the ladder held", len(pods))
	}
	if !h.heldOn(h.revFixed.Name) {
		t.Fatalf("the hold on %s did not last", h.revFixed.Name)
	}
	if len(h.heldWarnings) != 1 || !strings.HasPrefix(h.heldWarnings[0], h.revFixed.Name) {
		t.Fatalf("WarnRetryHeld: got %v, want exactly one warning for %s", h.heldWarnings, h.revFixed.Name)
	}
}

// The whole replacement gang is deleted after the hand-over and the
// apiserver sheds the rebuild's creates on two consecutive passes. Members
// missing since the last published count are a rebuild still pending, not
// a new loss: the ladder shows the one wave the loss counted, the source
// stays as the loss left it, and the third pass creates the members and
// re-arms the attempt under a fresh deadline.
//
// Cells: instance/Failed/GangSurgeDrain/api.throttled[TooManyRequests]/before, instance/Failed/GangSurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/timer.retryAt/before
func TestGangSurgeAfterHandover_ThrottledRebuildChargesNoFurtherWave(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	before := *h.instance(0).Operation

	h.losePods(surgeIdx)
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 0)
	closed := *h.instance(0)

	h.shedCreates = 2
	for pass := 1; pass <= 2; pass++ {
		h.step()
		if h.shedCreates != 2-pass {
			t.Fatalf("pass %d: the apiserver shed %d create(s), want one per pass", pass, 2-pass-h.shedCreates+1)
		}
		s := h.instance(0)
		if s.Phase != closed.Phase || s.Operation == nil || s.Operation.RetryCount != closed.Operation.RetryCount ||
			!s.Operation.Deadline.Equal(&closed.Operation.Deadline) {
			h.dumpState("source moved under the throttle")
			t.Fatalf("pass %d: the source did not stay as the loss left it: %+v", pass, s)
		}
		if b := h.findBlock(h.revFixed.Name); b == nil || b.State != workloadtypes.RetryBlockBackoff || b.AttemptsStarted != 1 {
			h.dumpState("ladder under the throttle")
			t.Fatalf("pass %d: the throttled rebuild moved the ladder: %+v", pass, b)
		}
		if got := len(h.podsOf(surgeIdx)); got != 0 {
			t.Fatalf("pass %d: %d replacement pod(s) exist behind a shed create", pass, got)
		}
	}

	h.step()
	if got := len(h.podsOf(surgeIdx)); got != 2 {
		h.dumpState("rebuild after the throttle")
		t.Fatalf("the pass after the throttle created %d pod(s), want the leader and the worker", got)
	}
	if !h.rearmedRebuild(1)() {
		h.dumpState("not re-armed")
		t.Fatalf("the rebuild did not re-arm the attempt once its members were created: %+v", h.instance(0))
	}
	h.requireFreshWindow(before)
	if !h.run(40, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("handoff never finished")
		t.Fatalf("the rebuilt replacement was never promoted on the pinned revision")
	}
}

// TestGangVerdict_FailedCreateOpensNoSurgeToTheSameRevision: a gang's
// Create ended by the gang verdict leaves a row that never ran a
// revision. A never-promoted row has no source for a surge to keep, so
// the passes that follow must not open a gang surge to the same
// revision: a second gang beside the failed one is a phantom that
// doubles the capacity asked for and serves nothing. Nor does the name
// freeing re-drive the attempt: the row stays Failed with its Create
// kept until the reset mailbox or a corrective revision arrives.
//
// Cells: instance/Failed/Create/ctrl.resync/before, instance/Failed/Create/gang.podGroup[Deleted]/before
func TestGangVerdict_FailedCreateOpensNoSurgeToTheSameRevision(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.useStrategy(workloadtypes.UpdateStrategySurgeThenDrain)
	h.stuckGrace = time.Hour
	h.setTarget(h.revBad, badImage)
	h.step()
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseCreating || len(h.podsOf(0)) != 2 {
		h.dumpState("after the first materialization")
		t.Fatalf("the gang's first materialization did not open: %+v", s)
	}

	h.gangs = gangObservations(0, workloadtypes.GangStateOwnershipConflict, gangConflictMessage)
	h.step()
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.LastFailure == nil || s.LastFailure.Reason != workloadtypes.PodGroupOwnershipConflictReason {
		h.dumpState("after the verdict")
		t.Fatalf("the gang verdict did not end the Create: %+v", s)
	}
	ended, warnings := *s.Operation, len(h.failedWarnings)

	stays := func(label string) {
		t.Helper()
		if marker := h.gangSurgeMarker(); marker != nil {
			t.Errorf("%s: a gang surge opened over the never-promoted row: marker %+v", label, marker)
		}
		got := h.instance(0)
		if got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Operation == nil || got.Operation.ID != ended.ID || got.Incarnation != s.Incarnation {
			t.Errorf("%s: the row did not keep the ended Create: %+v", label, got)
		}
		if pods := h.podsOf(1); len(pods) != 0 {
			t.Errorf("%s: a second gang was built beside the failed one: %d pod(s) at index 1", label, len(pods))
		}
		if len(h.failedWarnings) != warnings {
			t.Errorf("%s: the conflict was announced again: %v", label, h.failedWarnings[warnings:])
		}
	}
	for i := 0; i < 3; i++ {
		h.step()
	}
	stays("while the name stays foreign")

	h.gangs = nil
	for i := 0; i < 3; i++ {
		h.step()
	}
	stays("after the name freed")
}

// TestGangVerdict_FailedRecreateIsNotRedrivenOnItsOwn: a gang's recreate
// ended by the gang verdict is not driven again while the name stays
// foreign, and not when it frees either. A pass with nothing new leaves
// the incarnation where the verdict found it and announces the conflict
// no second time; the row waits for the reset mailbox or a corrective
// revision.
//
// Cells: instance/Failed/Drain/ctrl.resync/before, instance/Failed/Drain/gang.podGroup[Deleted]/before
func TestGangVerdict_FailedRecreateIsNotRedrivenOnItsOwn(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.useStrategy(workloadtypes.UpdateStrategyRecreatePod)
	h.stuckGrace = time.Hour
	h.driveToReadyOnV1()

	h.pushRevision(badImage)
	if !h.run(20, func() bool {
		s := h.instance(0)
		return s != nil && s.Incarnation == 2 && len(h.podsOf(0)) == 2
	}) {
		h.dumpState("recreate never rebuilt the gang")
		t.Fatalf("the recreate did not rebuild the gang at the bumped incarnation")
	}

	h.gangs = gangObservations(0, workloadtypes.GangStateOwnershipConflict, gangConflictMessage)
	h.step()
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.LastFailure == nil || s.LastFailure.Reason != workloadtypes.PodGroupOwnershipConflictReason {
		h.dumpState("after the verdict")
		t.Fatalf("the gang verdict did not end the recreate: %+v", s)
	}
	ended, warnings := *s.Operation, len(h.failedWarnings)

	stays := func(label string) {
		t.Helper()
		got := h.instance(0)
		if got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Incarnation != s.Incarnation || got.Operation == nil || got.Operation.ID != ended.ID {
			t.Errorf("%s: the row did not keep the ended recreate at incarnation %d: %+v", label, s.Incarnation, got)
		}
		if len(h.failedWarnings) != warnings {
			t.Errorf("%s: the conflict was announced again: %v", label, h.failedWarnings[warnings:])
		}
	}
	for i := 0; i < 4; i++ {
		h.step()
	}
	stays("while the name stays foreign")

	h.gangs = nil
	for i := 0; i < 4; i++ {
		h.step()
	}
	stays("after the name freed")
}

// TestGangVerdict_CorrectiveRevisionResumesTheFailedCreate: a corrective
// revision is one of the two ways out of a Create the gang verdict
// ended. With the name this controller's again, the roll replaces the
// kept Create with a recreate at the new revision, no surge, since the
// row never ran a revision and has no source to keep, and the gang is
// rebuilt at its own index and promoted on the corrective revision.
//
// Cells: instance/Failed/Create/spec.revision/before
func TestGangVerdict_CorrectiveRevisionResumesTheFailedCreate(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.useStrategy(workloadtypes.UpdateStrategySurgeThenDrain)
	h.stuckGrace = time.Hour
	h.setTarget(h.revBad, badImage)
	h.step()
	h.gangs = gangObservations(0, workloadtypes.GangStateOwnershipConflict, gangConflictMessage)
	h.step()
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationCreate {
		h.dumpState("after the verdict")
		t.Fatalf("the gang verdict did not end the Create with its operation kept: %+v", s)
	}
	h.gangs = nil
	h.step()
	h.step()
	if got := h.instance(0); got == nil || got.Phase != workloadtypes.InstancePhaseFailed || got.Operation == nil || got.Operation.ID != s.Operation.ID {
		t.Fatalf("the freed name re-drove the ended Create: %+v", got)
	}

	fix := h.pushRevision(goodImage)
	h.step()
	got := h.instance(0)
	if got == nil || got.Phase != workloadtypes.InstancePhaseUpdating || got.Operation == nil ||
		got.Operation.Type != workloadtypes.InstanceOperationUpdate || got.Operation.Step != workloadtypes.UpdateStepDrain ||
		got.Operation.TargetRevision != fix.Name || got.Incarnation != s.Incarnation+1 {
		h.dumpState("after the corrective revision")
		t.Fatalf("the corrective revision did not replace the kept Create with a recreate at the fix: %+v", got)
	}
	if marker := h.gangSurgeMarker(); marker != nil {
		t.Errorf("the corrective roll surged over the never-promoted row: marker %+v", marker)
	}
	if !h.run(30, func() bool { return h.converged(fix.Name) }) {
		h.dumpState("corrective rollout")
		t.Fatalf("the gang never converged on the corrective revision")
	}
	if pods := h.podsOf(1); len(pods) != 0 {
		t.Errorf("a second gang was built beside the rebuilt one: %d pod(s) at index 1", len(pods))
	}
	if pods := h.podsOf(0); len(pods) != 2 {
		t.Errorf("the gang was not rebuilt at its own index: %d pod(s) at index 0", len(pods))
	}
}

// noLivePodOnRevision fails the test as soon as a live pod carries rev's
// hash: what a withdrawal leaves behind for the revision it took away.
func (h *recoveryHarness) noLivePodOnRevision(rev *appsv1.ControllerRevision) func() {
	hash := query.RevisionOf(rev).Hash()
	return func() {
		for _, pod := range h.livePods() {
			if pod.Labels[query.LabelRevisionHash] == hash {
				h.dumpState("withdrawn revision rebuilt")
				h.t.Fatalf("pod %s was created on the withdrawn revision %s", pod.Name, rev.Name)
			}
		}
	}
}

// A single-pod surge hands over, the operator re-applies the starting
// revision, and the replacement is lost before the source's drain
// converges. Nothing is rebuilt at the withdrawn revision: the roll ends,
// the source returns to rotation on the starting revision with the pod it
// had, and the row is Ready there.
//
// Cells: instance/Update/SurgeDrain/spec.revision/before, instance/Update/SurgeDrain/pod.deleted[target]/before
func TestSurgeAfterHandover_RollbackThenReplacementLostEndsTheRollOnTheStartingRevision(t *testing.T) {
	h := surgeHandedOver(t)
	source, replacement := h.podsOfOnImage(0, goodImage), h.podsOfOnImage(0, fixedImage)
	if len(source) != 1 || len(replacement) != 1 {
		t.Fatalf("hand-over shape: %d source pod(s), %d replacement pod(s), want one of each", len(source), len(replacement))
	}
	h.setTarget(h.revV1, goodImage)
	h.losePod(replacement[0])
	noWithdrawnPod := h.noLivePodOnRevision(h.revFixed)
	ended := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
			s.RunningRevision == h.revV1.Name && h.instanceInRotation(0)
	}
	if !h.runWithInvariant(5, ended, noWithdrawnPod) {
		h.dumpState("roll never ended")
		t.Fatalf("the rollback did not end the roll whose replacement was lost: %+v", h.instance(0))
	}
	if !h.sawEvent(workloadtypes.EventReasonSurgeAbandoned) {
		t.Fatalf("no SurgeAbandoned event for the ended roll: %v", h.events)
	}
	if pods := h.podsOf(0); len(pods) != 1 || pods[0].UID != source[0].UID {
		t.Fatalf("the source was rebuilt or joined; it runs the starting revision and keeps its pod: %d pod(s)", len(pods))
	}
	// The clock passes: nothing re-opens and no repair runs on the source.
	h.runWithInvariant(15, func() bool { return false }, noWithdrawnPod)
	if !ended() {
		h.dumpState("after the clock")
		t.Fatalf("the Instance left Ready on the starting revision: %+v", h.instance(0))
	}
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("restarts recorded = %d, want none: the rollback owns the Instance: %v", n, h.events)
	}
}

// A single-pod surge hands over, the operator pushes a corrected revision,
// and the replacement is lost before the source's drain converges. The roll
// ends with the source back in rotation on the starting revision, and the
// corrected revision rolls from there through the ordinary gates until the
// Instance serves it; no pod of the withdrawn revision is created again.
//
// Cells: instance/Update/SurgeDrain/spec.revision/before, instance/Update/SurgeDrain/pod.deleted[target]/before
func TestSurgeAfterHandover_CorrectivePushThenReplacementLostRollsToTheCorrectedRevision(t *testing.T) {
	h := surgeHandedOver(t)
	replacement := h.podsOfOnImage(0, fixedImage)
	if len(replacement) != 1 {
		t.Fatalf("hand-over shape: %d replacement pod(s), want one", len(replacement))
	}
	const correctedImage = "registry.test/serving:v3"
	corrected := h.pushRevision(correctedImage)
	h.losePod(replacement[0])
	noWithdrawnPod := h.noLivePodOnRevision(h.revFixed)
	h.step()
	noWithdrawnPod()
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil ||
		s.RunningRevision != h.revV1.Name || !h.instanceInRotation(0) {
		h.dumpState("roll never ended")
		t.Fatalf("the corrected push did not end the roll whose replacement was lost with the source back in rotation: %+v", h.instance(0))
	}
	if !h.sawEvent(workloadtypes.EventReasonSurgeAbandoned) {
		t.Fatalf("no SurgeAbandoned event for the ended roll: %v", h.events)
	}
	if !h.runWithInvariant(40, func() bool { return h.converged(corrected.Name) && h.instanceInRotation(0) }, noWithdrawnPod) {
		h.dumpState("never converged")
		t.Fatalf("the Instance never settled on the corrected revision: %+v", h.instance(0))
	}
	h.requirePodsRender(0, corrected, correctedImage)
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("restarts recorded = %d, want none: the roll owns the Instance: %v", n, h.events)
	}
}

// A single-pod surge hands over and the drained source is deleted; the
// replacement is then lost in the same window in which the operator
// re-applies the starting revision. The roll ends as a fresh start: the row
// re-enters Failed with no attempt on the revision it ran, and the Create
// pass rebuilds the Instance there without a repair; no pod of the
// withdrawn revision is created again.
//
// Cells: instance/Update/SurgeDrain/pod.deleted[target]/before, instance/Update/SurgeDrain/spec.revision/before
func TestSurgeAfterHandover_ReplacementLostWithSourceGoneThenRollbackRebuildsAtTheStartingRevision(t *testing.T) {
	h := surgeHandedOver(t)
	sourceGone := func() bool {
		s, pods := h.instance(0), h.podsOf(0)
		return s != nil && s.Operation != nil && s.Operation.Step == workloadtypes.UpdateStepSurgeDrain &&
			len(pods) == 1 && pods[0].Spec.Containers[0].Image == fixedImage
	}
	if !h.run(10, sourceGone) {
		h.dumpState("source never drained")
		t.Fatalf("the drained source was never deleted behind the serving replacement")
	}
	h.setTarget(h.revV1, goodImage)
	h.losePod(h.podsOf(0)[0])
	noWithdrawnPod := h.noLivePodOnRevision(h.revFixed)
	h.step()
	noWithdrawnPod()
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != h.revV1.Name {
		h.dumpState("no fresh start")
		t.Fatalf("the roll did not end as a fresh start on the revision the source ran: %+v", h.instance(0))
	}
	if !h.runWithInvariant(20, func() bool { return h.converged(h.revV1.Name) && h.instanceInRotation(0) }, noWithdrawnPod) {
		h.dumpState("never rebuilt")
		t.Fatalf("the Instance was not rebuilt at the starting revision after the rollback: %+v", h.instance(0))
	}
	h.requirePodsRender(0, h.revV1, goodImage)
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("restarts recorded = %d, want none: the fresh start is the Create pass's, not a repair's: %v", n, h.events)
	}
}

// A push lands on a fleet whose broken gang is under repair, and version 1
// is re-applied at the first pod of version 2. Two gangs of a leader and a
// worker under RecreatePod with maxUnavailable 1 serve version 1. The
// ConfigMap key gang 1's leader reads is removed and the leader restarts into
// CreateContainerConfigError, so the repair drains the gang; version 2 is
// pushed before the rebuild creates a pod, so the rebuild renders version 2
// and the row records it as running before any pod of it serves. Version 1
// is re-applied while that set starts, and the repair replaces the set at
// version 1 at once. The set it builds on version 1 never serves either,
// since the key is still missing, so the repair stops on the failure and
// waits for the configuration the pod needs.
//
// Once the version 2 pods are gone and a version 1 set stands, the row no
// longer names version 2 as running. The Component's revision rollup, the
// current revision the adapter publishes, never reports the rollback done
// while a row names another revision, and a broken restore does not close
// and reopen the rollout: the rollup closes at most once and stays closed.
//
// Cells: instance/Failed/spec.revision/before, instance/Update/Drain/spec.revision/before
func TestRollback_OverARebuildThatNeverServed_TheRowFollowsTheSetThatStandsAndTheRolloutClosesOnce(t *testing.T) {
	const replicas = 2
	const broken = int32(1)
	h := newRecoveryHarness(t, true)
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = replicas
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 2 * time.Minute, Multiplier: 2}
	policy := workloadtypes.RestartPolicyRecreateInstance
	maxSurge, maxUnavailable := intstr.FromInt32(0), intstr.FromInt32(1)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: 90 * time.Second},
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategyRecreatePod,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("the two gangs never settled on %s", h.revV1.Name)
	}
	if h.currentRevision != h.revV1.Name {
		t.Fatalf("the starting revision must be promoted before the fault, got %q", h.currentRevision)
	}

	// The key is gone: the broken gang's leader restarts into the kubelet's
	// waiting reason, and so does every leader built from now on.
	h.armWedge(missingKeyReason, false)
	h.wedgeRunner = "leader"
	h.wedgePod(h.podOf(broken, "leader"), missingKeyReason)
	drained := func() bool {
		row := h.instance(broken)
		return row != nil && row.Phase == workloadtypes.InstancePhaseRestarting && len(h.podsOf(broken)) == 0
	}
	if !h.run(10, drained) {
		h.dumpState("repair")
		t.Fatalf("the repair never drained the broken gang: %+v", h.instance(broken))
	}

	// The push lands before the rebuild creates a pod, so the rebuild
	// renders version 2 and records it on the row.
	pushed := h.pushRevision(correctedImage)
	if !h.run(10, func() bool { return len(h.podsOfOnImage(broken, correctedImage)) > 0 }) {
		h.dumpState("push")
		t.Fatalf("no pod of the pushed revision was built under the broken gang")
	}
	if row := h.instance(broken); row.RunningRevision != pushed.Name {
		t.Fatalf("precondition: the rebuild records the pushed revision as running before it serves, got %+v", row)
	}

	// Version 1 is re-applied at the first pod of version 2. The rollup is
	// the current revision the adapter would publish, carried from pass to
	// pass as the persisted value is.
	h.setTarget(h.revV1, goodImage)
	rollup, emptiedFrom := h.currentRevision, ""
	closes, reopens, reopensAfterClose := 0, 0, 0
	readRollup := func() string {
		next := status.CurrentRevisionFor(h.irStatuses(), rollup, h.target.Name, h.blocks, emptiedFrom, h.podRevisions())
		switch {
		case rollup == h.revV1.Name && next == "":
			reopens++
			if closes > 0 {
				reopensAfterClose++
			}
		case rollup == "" && next == h.revV1.Name:
			closes++
		}
		emptiedFrom = status.WithdrawnRevisionAfter(emptiedFrom, rollup, next, h.target.Name)
		rollup = next
		return rollup
	}
	namesOther := func(row *workloadtypes.InstanceStatus) bool {
		return row != nil && row.RunningRevision != "" && row.RunningRevision != h.revV1.Name
	}
	invariant := func() {
		t.Helper()
		got := readRollup()
		for _, row := range h.irStatuses() {
			row := row
			if got == h.revV1.Name && namesOther(&row) {
				h.dumpState("closed while a row names another revision")
				t.Fatalf("the rollup reports the rollback done on %s while Instance %d names %s as running", h.revV1.Name, row.Index, row.RunningRevision)
			}
		}
		row := h.instance(broken)
		pushedGone := len(h.podsOfOnImage(broken, correctedImage)) == 0
		restoreStands := len(h.podsOfOnImage(broken, goodImage)) > 0
		if pushedGone && restoreStands && row != nil && row.RunningRevision == pushed.Name {
			h.dumpState("row names the pushed revision after its pods are gone")
			t.Fatalf("Instance %d still names the pushed revision %s as running while every pod it has carries %s: %+v", broken, pushed.Name, h.revV1.Name, row)
		}
		if !h.untouchedOn(0, h.revV1) {
			h.dumpState("peer taken")
			t.Fatalf("Instance 0 left %s during the rollback", h.revV1.Name)
		}
	}
	restoreStopped := func() bool {
		row := h.instance(broken)
		return row != nil && row.Phase == workloadtypes.InstancePhaseFailed &&
			workloadtypes.ClaimOf(row) == workloadtypes.OwnerRestart && row.RunningRevision == h.revV1.Name &&
			!h.livePodOnRevision(pushed) && h.sawEvent(workloadtypes.EventReasonRepairWaitingOnWorkload)
	}
	if !h.runWithInvariant(60, restoreStopped, invariant) {
		h.dumpState("restore")
		t.Fatalf("the repair's restore on %s never stopped on the missing key; closes=%d reopens=%d", h.revV1.Name, closes, reopens)
	}
	if !h.sawEvent(workloadtypes.EventReasonRestartRetargeted) {
		t.Fatalf("the repair did not name the set it replaced at %s: %v", h.revV1.Name, h.events)
	}
	h.runWithInvariant(6, func() bool { return false }, invariant)
	if h.livePodOnRevision(pushed) {
		t.Fatalf("a pod of the pushed revision is still live after the rollback")
	}
	if row := h.instance(broken); row == nil || row.Phase != workloadtypes.InstancePhaseFailed || namesOther(row) {
		t.Fatalf("Instance %d ends %+v, want it Failed on the key, naming no revision it never served", broken, row)
	}
	if closes > 1 || reopensAfterClose > 0 {
		t.Fatalf("the rollup closed %d times and reopened %d times after a close; a failed restore attempt must not close and reopen the rollout", closes, reopensAfterClose)
	}
	if rollup != h.revV1.Name {
		t.Fatalf("the rollup ends %q, want %s: a rollback whose Instance comes back broken reads landed with a Failed Instance", rollup, h.revV1.Name)
	}
}

// podAtSlot is the live pod of Instance idx at the pod-name slot ordinal,
// nil when none stands there.
func (h *recoveryHarness) podAtSlot(idx, ordinal int32) *corev1.Pod {
	for _, pod := range h.livePods() {
		i, ok := query.InstanceIdxFromLabels(pod)
		o, ok2 := query.PodOrdinalFromLabels(pod)
		if ok && ok2 && i == idx && o == ordinal {
			return pod
		}
	}
	return nil
}

// TestSurgeRetry_EveryAttemptBuildsItsOwnReplacementAndCountsOnce shows
// the retry of a surge whose replacement the kubelet cannot pull. Three
// single-pod Instances roll one surge at a time; the first replacement
// fails on its image and counts one failed attempt. Each time the
// schedule comes due the retry deletes the pod the previous attempt failed
// on and builds a fresh one, so the record counts the next attempt only
// when that fresh pod has waited past its own grace: as many pods as
// attempts, never the same pod twice, and the revision Holds at the
// policy's bound with every source still serving.
//
// Cells: instance/Failed/timer.retryAt/before, instance/Update/Surge/pod.waiting[ImagePullBackOff]/before
func TestSurgeRetry_EveryAttemptBuildsItsOwnReplacementAndCountsOnce(t *testing.T) {
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = 3
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for 3 Instances")
	}

	h.setTarget(h.revBad, badImage)
	type counted struct {
		attempts int32
		pod      types.UID
	}
	var attempts []counted
	var last int32
	held := func() bool {
		b := h.findBlock(h.revBad.Name)
		return b != nil && b.State == workloadtypes.RetryBlockHeld
	}
	h.runWithInvariant(200, held, func() {
		b := h.findBlock(h.revBad.Name)
		if b == nil || b.AttemptsStarted == last {
			return
		}
		last = b.AttemptsStarted
		pod := h.podAtSlot(0, 1)
		if pod == nil {
			h.dumpState("attempt counted with no replacement")
			t.Fatalf("attempt %d was counted with no replacement standing at the first Instance's surge slot", last)
		}
		attempts = append(attempts, counted{attempts: last, pod: pod.UID})
		if serving := h.instancesServingOn(goodImage); serving != 3 {
			h.dumpState("source left rotation")
			t.Fatalf("attempt %d was counted with %d of 3 sources serving", last, serving)
		}
	})
	if !held() {
		h.dumpState("the schedule never ran out")
		t.Fatalf("the revision never reached Held; attempts counted: %+v", attempts)
	}
	if want := int(h.retryPolicy.MaxAttempts); len(attempts) != want {
		t.Fatalf("the record counted %d attempt(s), want %d: %+v", len(attempts), want, attempts)
	}
	for i := 1; i < len(attempts); i++ {
		if attempts[i].pod == attempts[i-1].pod {
			t.Fatalf("attempt %d was counted against the pod attempt %d already failed on (%s): a retry builds its own replacement", attempts[i].attempts, attempts[i-1].attempts, attempts[i].pod)
		}
	}
}

func decoderRetriesExhausted(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
	return false, workloadtypes.RolloutHoldGateHeld, "The decoder exhausted its retries."
}

func failedFourthPrefill(t *testing.T, attempts int32) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = 3
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: attempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for 3 Instances")
	}

	h.setTarget(h.revBad, badImage)
	firstFailed := func() bool {
		b, s := h.findBlock(h.revBad.Name), h.instance(0)
		return b != nil && b.AttemptsStarted == 1 && s != nil && s.Phase == workloadtypes.InstancePhaseFailed
	}
	if !h.run(30, firstFailed) {
		h.dumpState("first attempt")
		t.Fatalf("the first surge never failed on the image")
	}
	// A batch wait allows the fourth Instance to start while holding new surges.
	h.gate = func(_ int32, _ string, strategy workloadtypes.UpdateStrategyType, _ workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			return false, workloadtypes.RolloutHoldGateRatio, "engine batch 2 waits for decoder batch 2 to serve (0 of 1 serving)"
		}
		return true, "", ""
	}
	h.replicas = 4
	h.setTarget(h.revBad, badImage)
	fourthFailed := func() bool {
		s := h.instance(3)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && h.podAtSlot(3, 0) != nil
	}
	if !h.run(60, fourthFailed) {
		h.dumpState("fourth Instance")
		t.Fatalf("the fourth Instance was never built and failed on the image")
	}
	return h
}

func checkRebuildDuringDecoderWaits(t *testing.T, attempts int32, check func(*testing.T, *recoveryHarness)) {
	t.Helper()
	t.Run("decoder batch is starting", func(t *testing.T) {
		check(t, failedFourthPrefill(t, attempts))
	})
	t.Run("decoder exhausted its retries", func(t *testing.T) {
		h := failedFourthPrefill(t, attempts)
		h.gate = decoderRetriesExhausted
		check(t, h)
	})
}

func TestScaleUpWhileTheRollIsHeld_LostPodRetriesWhileNewInstanceWaits(t *testing.T) {
	h := failedFourthPrefill(t, 4)
	first := h.podAtSlot(3, 0)
	h.loseRunner(3, first.Labels[query.LabelRunner])
	h.gate = decoderRetriesExhausted
	h.replicas = 5
	h.setTarget(h.revBad, badImage)

	replaced := func() bool {
		pod := h.podAtSlot(3, 0)
		return pod != nil && pod.UID != first.UID && pod.Spec.Containers[0].Image == badImage
	}
	fifthWaits := func() {
		if h.instance(4) != nil || len(h.podsOf(4)) != 0 {
			t.Fatal("the fifth prefill started while the decoder held its version")
		}
	}
	if !h.runWithInvariant(40, replaced, fifthWaits) {
		t.Fatalf("the fourth prefill has no replacement after its retry became due. Its hold reads %+v", h.hold)
	}
	if h.hold == nil || h.hold.Gate != workloadtypes.RolloutHoldGateHeld || h.hold.Target != h.revBad.Name ||
		h.hold.Reason != "The decoder exhausted its retries. Instance 4 waits as an empty slot until the roll resumes." {
		t.Fatalf("the hold should name the fifth prefill. It reads %+v", h.hold)
	}
}

// A fourth Instance can start while the decoder brings its batch into
// service. Each retry replaces its own failed pod and costs no extra slot.
//
// Cells: instance/Failed/gate.deny[Budget]/before, instance/Failed/timer.retryAt/before
func TestSurgeRetry_AnotherInstancesFailedReplacementDoesNotHoldARebuildThatAddsNoPod(t *testing.T) {
	checkRebuildDuringDecoderWaits(t, 3, checkFourthPrefillRebuild)
}

func checkFourthPrefillRebuild(t *testing.T, h *recoveryHarness) {
	t.Helper()
	first := h.podAtSlot(3, 0).UID
	mark := len(h.holds)
	lastHold := func() *workloadtypes.RolloutHold {
		if len(h.holds) == 0 {
			return nil
		}
		return &h.holds[len(h.holds)-1]
	}

	rebuilt := func() bool {
		pod := h.podAtSlot(3, 0)
		return pod != nil && pod.UID != first
	}
	if !h.run(40, rebuilt) {
		h.dumpState("the rebuild never ran")
		t.Fatalf("the fourth Instance's rebuild never opened while the first Instance's failed replacement stood; the last hold reads %+v", lastHold())
	}
	for _, hold := range h.holds[mark:] {
		if hold.Gate == workloadtypes.RolloutHoldGateBudget && strings.Contains(hold.Reason, "holds a surge slot") {
			t.Fatalf("the rebuild of a pod set that serves nothing was held on the slot another Instance's failed replacement holds: %q", hold.Reason)
		}
	}

	held := func() bool {
		b := h.findBlock(h.revBad.Name)
		return b != nil && b.State == workloadtypes.RetryBlockHeld
	}
	if !h.run(200, held) {
		h.dumpState("the schedule never ran out")
		t.Fatalf("the revision never reached Held once the rebuilds ran")
	}
	h.settle(2)
	if hold := lastHold(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGateHeld {
		t.Fatalf("the Component must report the Held hold once the schedule ran out, got %+v", hold)
	}
}

// TestSurgeRetry_AnotherInstancesFailedReplacementDoesNotHoldTheNextRebuildEither
// is the story above with one attempt more on the schedule. The fourth
// Instance's first rebuild fails on the image too, so its attempt stops
// with the pod it could not start still standing. The next rebuild
// replaces that pod in place: it adds no pod and takes
// nothing out of service, so the slot the first Instance's failed
// replacement holds is no reason to refuse it, exactly as it was none for
// the rebuild before it. The schedule then runs out and the revision
// reads Held.
//
// Cells: instance/Failed/Parked/timer.retryAt/before, instance/Failed/Parked/gate.deny[Budget]/before
func TestSurgeRetry_AnotherInstancesFailedReplacementDoesNotHoldTheNextRebuildEither(t *testing.T) {
	checkRebuildDuringDecoderWaits(t, 4, checkFourthPrefillRebuildsTwice)
}

func checkFourthPrefillRebuildsTwice(t *testing.T, h *recoveryHarness) {
	t.Helper()
	first := h.podAtSlot(3, 0).UID
	mark := len(h.holds)
	lastHold := func() *workloadtypes.RolloutHold {
		if len(h.holds) == 0 {
			return nil
		}
		return &h.holds[len(h.holds)-1]
	}

	rebuiltOnce := func() bool {
		pod := h.podAtSlot(3, 0)
		return pod != nil && pod.UID != first
	}
	if !h.run(40, rebuiltOnce) {
		h.dumpState("the first rebuild never ran")
		t.Fatalf("the fourth Instance's first rebuild never opened while the first Instance's failed replacement stood; the last hold reads %+v", lastHold())
	}
	second := h.podAtSlot(3, 0).UID
	attemptStopped := func() bool {
		return workloadtypes.OperationParked(h.instance(3).Operation)
	}
	if !h.run(60, attemptStopped) {
		h.dumpState("the first rebuild never stopped")
		t.Fatalf("the fourth Instance's first rebuild never failed on the image and stopped")
	}
	rebuiltTwice := func() bool {
		pod := h.podAtSlot(3, 0)
		return pod != nil && pod.UID != first && pod.UID != second
	}
	if !h.run(200, rebuiltTwice) {
		h.dumpState("the second rebuild never ran")
		t.Fatalf("the fourth Instance's second rebuild never opened while the first Instance's failed replacement stood; the last hold reads %+v", lastHold())
	}
	for _, hold := range h.holds[mark:] {
		if hold.Gate == workloadtypes.RolloutHoldGateBudget && strings.Contains(hold.Reason, "holds a surge slot") {
			t.Fatalf("the rebuild of a pod set that serves nothing was held on the slot another Instance's failed replacement holds: %q", hold.Reason)
		}
	}

	held := func() bool {
		b := h.findBlock(h.revBad.Name)
		return b != nil && b.State == workloadtypes.RetryBlockHeld
	}
	if !h.run(200, held) {
		h.dumpState("the schedule never ran out")
		t.Fatalf("the revision never reached Held once the rebuilds ran")
	}
	h.settle(2)
	if hold := lastHold(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGateHeld {
		t.Fatalf("the Component must report the Held hold once the schedule ran out, got %+v", hold)
	}
}

// TestSurgeScaleDown_KeepsTheSourceWhoseReplacementIsComingUp: 8 engines
// roll under SurgeThenDrain one surge at a time. Instance 0's replacement
// exists and has not passed readiness when the operator scales to 6. The
// two highest Instances with no replacement coming up, 6 and 7, leave;
// Instance 0 keeps its old pod serving and its replacement standing, and
// the fleet never serves fewer than 6. Once the replacement passes
// readiness the surge finishes on the pod it had already created, and the
// roll ends with Instances 0 to 5 on the new revision.
//
// Cells: instance/Update/Surge/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
func TestSurgeScaleDown_KeepsTheSourceWhoseReplacementIsComingUp(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.replicas = 8
	// The replacement takes the whole story to pass readiness; a grace
	// longer than the story keeps the sweep away from it.
	h.stuckGrace = time.Hour
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(40, func() bool { return h.allReady(8) }) {
		h.dumpState("initial create")
		t.Fatalf("eight Instances never converged on v1")
	}

	h.setTarget(h.revFixed, fixedImage)
	replacementsOf := func(idx int32) []*corev1.Pod {
		var out []*corev1.Pod
		for _, pod := range h.podsOf(idx) {
			if pod.Spec.Containers[0].Image == fixedImage {
				out = append(out, pod)
			}
		}
		return out
	}
	if !h.run(6, func() bool { return h.surgeOpen(0) && len(replacementsOf(0)) == 1 }) {
		h.dumpState("first surge")
		t.Fatalf("the roll never opened a surge on Instance 0 with one replacement")
	}
	replacement := replacementsOf(0)[0]
	h.readinessFails[replacement.UID] = true
	for _, row := range h.irStatuses() {
		if row.Index != 0 && row.Phase != workloadtypes.InstancePhaseReady {
			t.Fatalf("a second Instance moved under a surge budget of one: %+v", row)
		}
	}

	h.replicas = 6
	h.setTarget(h.revFixed, fixedImage)
	removed := func() bool {
		return h.instance(6) == nil && h.instance(7) == nil && len(podObjectsOf(h, 6)) == 0 && len(podObjectsOf(h, 7)) == 0
	}
	fleetHolds := func() {
		if got := len(h.servingPods()); got < 6 {
			h.dumpState("scale-down under a surge")
			t.Fatalf("the fleet serves %d pods, below the 6 the count allows", got)
		}
		if !h.surgeOpen(0) {
			h.dumpState("scale-down under a surge")
			t.Fatalf("the scale-down took the source whose replacement is coming up: %+v", h.instance(0))
		}
		for idx := int32(1); idx <= 5; idx++ {
			if row := h.instance(idx); row == nil || row.Phase != workloadtypes.InstancePhaseReady {
				h.dumpState("scale-down under a surge")
				t.Fatalf("Instance %d left or moved under the scale-down: %+v", idx, row)
			}
		}
	}
	if !h.runWithInvariant(12, removed, fleetHolds) {
		h.dumpState("scale-down under a surge")
		t.Fatalf("Instances 6 and 7 never left; indices = %s", indicesString(observedIndices(h)))
	}
	if got := indicesString(observedIndices(h)); got != "[0 1 2 3 4 5]" {
		t.Fatalf("indices after the scale-down = %s, want [0 1 2 3 4 5]", got)
	}
	if standing := replacementsOf(0); len(standing) != 1 || standing[0].UID != replacement.UID {
		h.dumpState("scale-down under a surge")
		t.Fatalf("the replacement created before the scale-down must still stand, got %d replacement(s)", len(standing))
	}

	delete(h.readinessFails, replacement.UID)
	if !h.run(120, func() bool { return h.settledOn(h.revFixed, 6) }) {
		h.dumpState("roll after the scale-down")
		t.Fatalf("the roll never settled six Instances on the new revision")
	}
	if got := indicesString(observedIndices(h)); got != "[0 1 2 3 4 5]" {
		t.Fatalf("indices after the roll = %s, want [0 1 2 3 4 5]", got)
	}
	promoted := h.podsOf(0)
	if len(promoted) != 1 || promoted[0].UID != replacement.UID {
		h.dumpState("roll after the scale-down")
		t.Fatalf("Instance 0 must be served by the replacement it had already created, got %d pod(s)", len(promoted))
	}
}

func TestScaleUpWhileTheRollIsHeld_AnAcceptedCreateFinishesOnItsAcceptedRevision(t *testing.T) {
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.replicas = 3
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 3) }) {
		t.Fatal("three Instances did not serve version 1")
	}
	h.replicas = 4
	h.setTarget(h.revV1, goodImage)
	h.step()
	newPod := h.podAtSlot(3, 0)
	row := h.instance(3)
	if newPod == nil || row == nil || row.Operation == nil || row.Operation.TargetRevision != h.revV1.Name {
		t.Fatalf("the fourth Instance did not start on version 1: %+v", row)
	}
	h.readinessFails[newPod.UID] = true
	h.gate = func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		return false, workloadtypes.RolloutHoldGateHeld, "The decoder exhausted its retries."
	}
	h.setTarget(h.revBad, badImage)
	h.step()
	if got := h.instance(3); got == nil || got.Operation == nil || got.Operation.ID != row.Operation.ID || got.Operation.TargetRevision != h.revV1.Name {
		t.Fatalf("the decoder stopped version 2 while the fourth prefill was starting on version 1: %+v", got)
	}
	delete(h.readinessFails, newPod.UID)
	if !h.run(20, func() bool { return h.instancesServingOn(goodImage) == 4 }) || h.podAtSlot(3, 0).UID != newPod.UID {
		t.Fatal("the accepted version 1 pod did not finish while the decoder held version 2")
	}
}

// Memory use for a pass on a stable workload.

var updatePassAtRestGoldens = flag.Bool("update-pass-at-rest", false, "re-record testdata/pass_at_rest_allocations.json from this run")

// restingFleetSizes are the budget's shapes: the largest reference replica
// at 4,000 single-pod Instances and a quarter of it.
var restingFleetSizes = []int{1000, 4000}

// restingFleet is one Component of single-pod Instances at rest: every row
// Ready on the spec revision, every pod Running, Ready and serving on a
// Node the cluster holds, behind a fake client that serves the pods through
// the OMENative pod index as the informer cache does, with the pod lists
// and the writes of each pass counted. The rows live in the in-memory
// store the engine's tests write through.
type restingFleet struct {
	client       client.Client
	input        workloadtypes.ReconcileInput
	plan         workloadtypes.ComponentPlan
	target       *appsv1.ControllerRevision
	expectations *workloadtypes.Expectations
	rows         *testAtomicMutationStore
	podLists     *fakeclient.Calls
	writes       *fakeclient.Calls
}

// newRestingFleet builds the fleet and runs passes over it until one writes
// nothing, so the measured pass is the steady one.
func newRestingFleet(t testing.TB, ctx context.Context, instances int) *restingFleet {
	t.Helper()
	const running = "svc-engine-rev-a"
	input := fleetInput(instances, instances, 1, running)
	rows := installTestAtomicMutationStore(&input)
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	target := revisionWithPodSpec(t, running, input.Key.Namespace, input.DesiredSpec.PodSpec)
	objects := []client.Object{target}
	for i := 0; i < restingFleetNodes; i++ {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}})
	}
	for i := 0; i < instances; i++ {
		objects = append(objects, restingPod(input, int32(i), running))
	}
	podLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	writes := fakeclient.CountingWrites()
	c := fakeclient.New(t, fakeclient.WithObjects(objects...),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		podLists, writes)
	f := &restingFleet{
		client:       c,
		input:        input,
		plan:         plan,
		target:       target,
		expectations: workloadtypes.NewExpectations(),
		rows:         rows,
		podLists:     podLists,
		writes:       writes,
	}
	f.settle(t, ctx)
	return f
}

// restingPod is the serving pod of the single-pod Instance at index as the
// renderer labels it, running the revision the Instance's row names, bound
// to one of the fleet's Nodes.
func restingPod(input workloadtypes.ReconcileInput, index int32, running string) *corev1.Pod {
	return restingRunnerPod(input, index, workloadtypes.RunnerDefault, 0, running)
}

// pass runs one engine pass over the fleet with the deps and the input a
// pass is given: the pass's cached pod list over the client, as the adapter
// wires it.
func (f *restingFleet) pass(ctx context.Context) error {
	cachedPods := workloadtypes.NewCachedPodList(f.client)
	input := f.input
	input.CachedPods = cachedPods
	deps := workloadtypes.Deps{Client: cachedPods.Client(), Expectations: f.expectations}
	_, err := workload.Reconcile(ctx, deps, input, f.plan, f.target)
	return err
}

// passCounting runs one pass and returns the pod lists it made through the
// client, and its writes: the client's and the rows'.
func (f *restingFleet) passCounting(t testing.TB, ctx context.Context) (podLists, writes int) {
	t.Helper()
	listsBefore, writesBefore, rowWritesBefore := f.podLists.Count(), f.writes.Count(), f.rows.writes
	if err := f.pass(ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	f.rows.sync(&f.input)
	return f.podLists.Count() - listsBefore, f.writes.Count() - writesBefore + f.rows.writes - rowWritesBefore
}

// settle runs passes until one writes nothing: the first ones write what
// the fixture leaves to the engine.
func (f *restingFleet) settle(t testing.TB, ctx context.Context) {
	t.Helper()
	for i := 0; i < 8; i++ {
		if _, writes := f.passCounting(t, ctx); writes == 0 {
			return
		}
	}
	t.Fatalf("the fleet did not come to rest in 8 passes")
}

// passCost is the cost of one pass over the resting fleet: the smallest of
// allocbudget.Samples passes after one that is not read. A pass at rest does
// the same work every time, so the first fills the buffer pools the
// stand-in's encoders draw from and the reading is the pass's own cost
// whatever the collector did to the pools; another goroutine can add to a
// reading, never take from it, so the smallest is the pass's own.
func (f *restingFleet) passCost(t testing.TB, ctx context.Context) (allocations, bytes int64) {
	t.Helper()
	var err error
	allocations, bytes = allocbudget.Smallest(func() {
		if err == nil {
			err = f.pass(ctx)
		}
	})
	if err != nil {
		t.Fatalf("pass: %v", err)
	}
	return allocations, bytes
}

// BenchmarkPassAtRest is the cost of one engine pass over a Component at
// rest at fleet size, with the pod lists it makes beside the time.
func BenchmarkPassAtRest(b *testing.B) {
	ctx := logr.NewContext(context.Background(), logr.Discard())
	for _, instances := range restingFleetSizes {
		b.Run(fmt.Sprintf("%dx1", instances), func(b *testing.B) {
			f := newRestingFleet(b, ctx, instances)
			b.ReportAllocs()
			start := f.podLists.Count()
			b.ResetTimer()
			for b.Loop() {
				if err := f.pass(ctx); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(f.podLists.Count()-start)/float64(b.N), "pod-lists/op")
		})
	}
}

// TestPassAtRestStaysWithinBudget holds the cost of one engine pass over a
// Component at rest, at 1,000 and 4,000 single-pod Instances, to the
// recorded golden: its allocations and its bytes at the golden's tolerance,
// and its cached lists of the Component's pods exactly. A pass at rest
// writes nothing.
func TestPassAtRestStaysWithinBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("fleet-size budget; skipped under -short")
	}
	golden := allocbudget.Open(t, filepath.Join("testdata", "pass_at_rest_allocations.json"), *updatePassAtRestGoldens)
	defer golden.Close()
	ctx := logr.NewContext(context.Background(), logr.Discard())
	for _, instances := range restingFleetSizes {
		name := fmt.Sprintf("%dx1", instances)
		f := newRestingFleet(t, ctx, instances)
		allocations, bytes := f.passCost(t, ctx)
		golden.CheckCount(name+"/allocations", allocations)
		golden.CheckCount(name+"/bytes", bytes)
		podLists, writes := f.passCounting(t, ctx)
		golden.CheckCount(name+"/pod-lists", int64(podLists))
		if writes != 0 {
			t.Errorf("%s: the pass wrote %d times; a Component at rest is not written", name, writes)
		}
	}
}

// Handling a failed replacement while its instance waits.

const thirdImage = "registry.test/serving:v3"

// newHeldFailedReplacementHarness is nine single-pod Instances serving
// version 1 under SurgeThenDrain with one surge at a time. The operator
// holds Instances 0 to 4 with a partition of 5 and pushes version 2, whose
// image never pulls: Instance 5 surges, its replacement waits in
// ImagePullBackOff until the grace ends the attempt, and the row is Failed
// on version 1 with version 2 recorded as its target, the serving source
// standing beside the failed replacement and version 2's retry record in
// backoff. The operator then raises the partition to 9, which holds every
// Instance still off the target, so the roll may take none of them.
func newHeldFailedReplacementHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(1024)
	h.replicas = 9
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.setTarget(h.revV1, goodImage)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 9) }) {
		h.dumpState("initial create")
		t.Fatalf("the initial create never converged on nine Instances")
	}

	five := int32(5)
	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &five
	h.setTarget(h.revBad, badImage)
	failed := func() bool {
		row := h.instance(5)
		return row != nil && row.Phase == workloadtypes.InstancePhaseFailed && row.Operation == nil &&
			row.RunningRevision == h.revV1.Name && row.TargetRevision == h.revBad.Name &&
			h.findBlock(h.revBad.Name) != nil
	}
	if !h.run(60, failed) {
		h.dumpState("replacement failed")
		t.Fatalf("Instance 5's replacement never failed beside its serving source")
	}
	if extra := h.extraPodsOf(5); len(extra) != 1 {
		h.dumpState("replacement failed")
		t.Fatalf("the failed replacement must stand beside the source, got %d", len(extra))
	}
	for idx := int32(0); idx < 9; idx++ {
		if idx != 5 && len(h.podsOf(idx)) != 1 {
			h.dumpState("replacement failed")
			t.Fatalf("only Instance 5 may have started, Instance %d has %d pods", idx, len(h.podsOf(idx)))
		}
	}

	nine := int32(9)
	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &nine
	h.setTarget(h.target, h.desired.PodSpec.Containers[0].Image)
	h.events = nil
	return h
}

// sourcePodOf is the one pod of Instance idx that serves its running
// revision.
func (h *recoveryHarness) sourcePodOf(idx int32) *corev1.Pod {
	h.t.Helper()
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image == goodImage {
			return pod
		}
	}
	h.t.Fatalf("Instance %d has no source pod on version 1", idx)
	return nil
}

// extraPodsOf is every pod of Instance idx beside its source on version 1.
func (h *recoveryHarness) extraPodsOf(idx int32) []*corev1.Pod {
	var out []*corev1.Pod
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image != goodImage {
			out = append(out, pod)
		}
	}
	return out
}

// rowsAsTheStatusWriterReadsThem is the published rows read back the way
// the InferenceReplica status writer reads them: a row published Ready
// over a failed replacement reads Failed again.
func rowsAsTheStatusWriterReadsThem(rows []workloadtypes.InstanceStatus) []workloadtypes.InstanceStatus {
	out := make([]workloadtypes.InstanceStatus, 0, len(rows))
	for _, row := range rows {
		out = append(out, v1beta1convert.InstanceStatusToWorkload(v1beta1convert.InstanceStatusFromWorkload(row)))
	}
	return out
}

// A failed replacement toward the revision the push still asks for stays
// under the held Instance: the retry is a start on that Instance, which the
// partition refuses. Once the backoff is due nothing starts, the extra pod
// stands, and the member's hold names Instance 5, its failed replacement
// and the exit.
//
// Cells: instance/Failed/spec.partition/before, instance/Failed/timer.retryAt/before
func TestHeldInstance_FailedReplacementTowardTheTargetStaysUnderTheHoldThatNamesIt(t *testing.T) {
	h := newHeldFailedReplacementHarness(t)
	replacement := h.extraPodsOf(5)[0]
	source := h.sourcePodOf(5)

	due := func() bool {
		b := h.findBlock(h.revBad.Name)
		return b != nil && b.NextRetryAt != nil && !h.clk.Now().Before(b.NextRetryAt.Time)
	}
	if !h.run(20, due) {
		h.dumpState("backoff due")
		t.Fatalf("version 2's retry record never came due")
	}
	holdsBefore := len(h.holds)
	h.settle(4)

	row := h.instance(5)
	if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || row.Operation != nil ||
		row.RunningRevision != h.revV1.Name || row.TargetRevision != h.revBad.Name {
		h.dumpState("still wanted")
		t.Fatalf("the failed attempt toward version 2 must stay on the held Instance while the push still asks for version 2, got %+v", row)
	}
	if extra := h.extraPodsOf(5); len(extra) != 1 || extra[0].UID != replacement.UID {
		h.dumpState("still wanted")
		t.Fatalf("the failed replacement toward a revision the push still asks for must stay under the hold, got %d extra pod(s)", len(extra))
	}
	if pods := h.podsOf(5); len(pods) != 2 || h.sourcePodOf(5).UID != source.UID {
		h.dumpState("still wanted")
		t.Fatalf("the serving source of Instance 5 must stand untouched beside the failed replacement, got %d pod(s)", len(pods))
	}
	for idx := int32(0); idx < 9; idx++ {
		if r := h.instance(idx); r != nil && r.Operation != nil {
			h.dumpState("still wanted")
			t.Fatalf("the partition holds every Instance, so nothing may start; Instance %d carries %+v", idx, r.Operation)
		}
	}
	hold := h.lastHold()
	if len(h.holds) == holdsBefore || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || hold.Target != h.revBad.Name ||
		!strings.Contains(hold.Reason, "Instance 5") || !strings.Contains(hold.Reason, "failed replacement") ||
		!strings.Contains(hold.Reason, "partition of 9") || !strings.Contains(hold.Reason, "lower the partition") {
		t.Fatalf("while the failed replacement stands under the partition every pass must report the hold naming Instance 5, the failed replacement and the exit, got %v", hold)
	}
}

// A push to version 3 removes version 2's retry record, and with it the
// only revision the failed replacement was for. The hold protects the
// serving source, not that extra: the failed replacement is removed under
// the held Instance, the row returns to Ready on version 1, and the member
// rests at its staged shape under the partition with nothing to hold on.
//
// Cells: instance/Failed/spec.revision/before, instance/Failed/pod.deleted[target]/before
func TestHeldInstance_FailedReplacementOfALeftRevisionIsRemovedAndTheMemberRests(t *testing.T) {
	h := newHeldFailedReplacementHarness(t)
	replacement := h.extraPodsOf(5)[0]
	source := h.sourcePodOf(5)

	third := h.pushRevision(thirdImage)
	rested := func() bool {
		row := h.instance(5)
		return row != nil && row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil &&
			row.RunningRevision == h.revV1.Name && row.TargetRevision == "" && len(h.extraPodsOf(5)) == 0
	}
	if !h.run(20, rested) {
		h.dumpState("left revision")
		t.Fatalf("the failed replacement toward version 2, which no push asks for, must leave the held Instance and the row return to version 1; got row=%+v, extra pods=%d", h.instance(5), len(h.extraPodsOf(5)))
	}
	if h.findBlock(h.revBad.Name) != nil {
		t.Fatalf("the push to version 3 removes version 2's retry record, got %+v", h.findBlock(h.revBad.Name))
	}
	for _, pod := range h.podsOf(5) {
		if pod.UID == replacement.UID {
			t.Fatalf("the failed replacement %s must be gone", pod.Name)
		}
	}
	if pods := h.podsOf(5); len(pods) != 1 || pods[0].UID != source.UID {
		h.dumpState("left revision")
		t.Fatalf("the serving source of Instance 5 must be its only pod and untouched, got %d pod(s)", len(pods))
	}
	if !h.sawEvent(workloadtypes.EventReasonSupersededWreckageCleaned) || !h.sawEvent(workloadtypes.EventReasonSurgeAbandoned) {
		t.Fatalf("the removal and the return to version 1 are both recorded as events, got %v", h.events)
	}

	holdsBefore := len(h.holds)
	h.settle(3)
	rows, _ := h.publication()
	read := rowsAsTheStatusWriterReadsThem(rows)
	if !status.ReachedDesiredShape(read, third.Name, 9, 9) {
		t.Fatalf("the member must rest at its staged shape under partition 9 once the failed replacement is gone, got %+v", read)
	}
	for idx := int32(0); idx < 9; idx++ {
		if r := h.instance(idx); r == nil || r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil {
			t.Fatalf("every Instance rests Ready on the revision the partition holds it on, Instance %d reads %+v", idx, r)
		}
	}
	if len(h.holds) != holdsBefore {
		t.Fatalf("a member at rest holds on nothing, got %v", h.lastHold())
	}
}

// Repairing a pod that never ran on a lost node.

// A repair's new pod on a node whose kubelet stops before the pod starts,
// under a force-delete policy. Two single-pod Instances serve version 1 and
// roll to version 2 under RecreatePod with one Instance out of rotation at
// a time. Instance 0 serves version 2 first. Its pod is deleted by hand, so
// a repair creates a replacement. The scheduler binds the replacement to
// the node under Instance 1's pod, and the kubelet there stops in the same
// second, before the node reads NotReady.
//
// The rule under test: a pod of the rebuilt set that never ran a container
// served nothing and holds no state, so once the node under it has read
// NotReady for the policy's threshold the repair removes the object and
// creates the name again on a live node. A pod that ran a container keeps
// its name until its kubelet returns, since the container may still run.

// newLostNodeRebuildHarness is the node-loss harness one pass after the
// kubelet under the replacement stopped. ranFirst lets the replacement run
// its container (never Ready) before the node stops. It returns the
// harness, the replacement pod as bound, and the name of the lost node.
func newLostNodeRebuildHarness(t *testing.T, ranFirst bool) (*recoveryHarness, *corev1.Pod, string) {
	t.Helper()
	story := nodeLossStory{name: "single pod under RecreateInstanceOnPodRestart", policy: workloadtypes.RestartPolicyRecreateInstance}
	h := newNodeLossHarness(t, story, &workloadtypes.ForceDeletePolicy{
		NodeUnreachableThreshold: nodeLossThreshold,
		OverdueSlack:             nodeLossSlack,
	})

	one := intstr.FromInt32(1)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategyRecreatePod,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxUnavailable: &one},
	}
	h.setTarget(h.revFixed, fixedImage)
	if !h.run(30, func() bool { return h.instanceReadyOn(0, h.revFixed) }) {
		h.dumpState("first version 2 pod")
		t.Fatalf("Instance 0 never served version 2")
	}
	peer := h.podsOf(1)
	if len(peer) != 1 || peer[0].Spec.NodeName == "" {
		t.Fatalf("Instance 1 has %d pod(s), want one bound pod", len(peer))
	}
	lostNode := peer[0].Spec.NodeName

	// The first version 2 pod is deleted by hand. Once its kubelet has let
	// it go the pass opens the repair and creates the replacement, which
	// no scheduler has bound yet.
	h.losePods(0)
	opened := func() bool {
		s, pods := h.instance(0), h.podsOf(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseRestarting && len(pods) == 1 && pods[0].Spec.NodeName == ""
	}
	if !h.run(6, opened) {
		h.dumpState("repair opened")
		t.Fatalf("after the loss want one unbound replacement under an open repair, got row %+v and %d pod(s)", h.instance(0), len(h.podsOf(0)))
	}
	replacement := h.podsOf(0)[0]

	// The scheduler binds the replacement to the node under Instance 1's
	// pod while that node still reads Ready.
	now := h.clk.Now()
	replacement.Spec.NodeName = lostNode
	replacement.CreationTimestamp = metav1.NewTime(now)
	if err := h.c.Update(h.ctx, replacement); err != nil {
		t.Fatalf("bind %s to %s: %v", replacement.Name, lostNode, err)
	}
	setPodScheduled(replacement, corev1.ConditionTrue, "", "", now)
	if err := h.c.Status().Update(h.ctx, replacement); err != nil {
		t.Fatalf("mark %s scheduled: %v", replacement.Name, err)
	}
	if ranFirst {
		// The kubelet starts the container, which never passes readiness,
		// and reports that before it stops.
		h.readinessFails[replacement.UID] = true
		h.step()
	}

	// The kubelet under the node stops before the node reads NotReady.
	h.failNode(lostNode)
	bound := h.podsOf(0)
	if len(bound) != 1 || bound[0].Spec.NodeName != lostNode || bound[0].UID != replacement.UID {
		h.dumpState("replacement on the lost node")
		t.Fatalf("the replacement is not the one bound pod on %s", lostNode)
	}
	return h, bound[0], lostNode
}

// instanceServingOff reports whether Instance idx is Ready on rev with
// every pod serving and PodReady on a node other than node.
func (h *recoveryHarness) instanceServingOff(idx int32, rev *appsv1.ControllerRevision, node string) bool {
	if !h.instanceReadyOn(idx, rev) {
		return false
	}
	pods := h.podsOf(idx)
	if len(pods) != len(h.desired.Runners) {
		return false
	}
	for _, pod := range pods {
		if pod.Spec.NodeName == node || !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
			return false
		}
	}
	return true
}

// podUIDs is the set of UIDs of pods.
func podUIDs(pods []*corev1.Pod) map[types.UID]bool {
	out := make(map[types.UID]bool, len(pods))
	for _, pod := range pods {
		out[pod.UID] = true
	}
	return out
}

// sawEventNaming reports whether an event with reason carries every one
// of the given words.
func (h *recoveryHarness) sawEventNaming(reason workloadtypes.EventReason, words ...string) bool {
	for _, e := range h.events {
		if !strings.Contains(e, string(reason)) {
			continue
		}
		named := true
		for _, w := range words {
			named = named && strings.Contains(e, w)
		}
		if named {
			return true
		}
	}
	return false
}

// Cells: instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestRepairRebuild_PodThatNeverRanOnALostNodeIsRebuiltElsewhereAtTheThreshold(t *testing.T) {
	h, replacement, lostNode := newLostNodeRebuildHarness(t, false)
	stoppedAt := h.clk.Now()

	// The threshold is three passes of the harness clock; the pass that
	// reads it elapsed removes the pod, so a fourth pass at most.
	removed := func() bool {
		return h.sawEventNaming(workloadtypes.EventReasonPodForceDeleted, replacement.Name, "never ran a container")
	}
	passes := 0
	for ; passes < 10 && !removed(); passes++ {
		h.step()
	}
	if !removed() {
		h.dumpState("replacement past the threshold")
		t.Fatalf("the repair's pod %s never ran a container on %s, whose kubelet stopped, and was not removed within %v of the node's %v threshold: the Instance waits; events: %v",
			replacement.Name, lostNode, h.clk.Now().Sub(stoppedAt), nodeLossThreshold, h.events)
	}
	if passes > 4 {
		t.Fatalf("the replacement was removed %d passes (%v) after its node stopped, want within the %v threshold plus one pass", passes, h.clk.Now().Sub(stoppedAt), nodeLossThreshold)
	}
	for _, pod := range h.podsOnNode(lostNode) {
		if pod.UID == replacement.UID {
			t.Fatalf("the replacement %s is still bound to %s after its removal", pod.Name, lostNode)
		}
	}

	// The same repair creates the name again, and the scheduler places it
	// on a live node: Instance 0 serves version 2 while the kubelet of the
	// lost node is still down.
	if !h.run(40, func() bool { return h.instanceServingOff(0, h.revFixed, lostNode) }) {
		h.dumpState("rebuild off the lost node")
		t.Fatalf("Instance 0 never came back Ready and serving version 2 on another node while the kubelet of %s was down", lostNode)
	}
	for _, pod := range h.podsOf(0) {
		if pod.UID == replacement.UID {
			t.Fatalf("Instance 0 serves on the very pod %s that never ran; the repair had to create a new one", pod.Name)
		}
	}

	// Nothing else of the Component waits on the lost node: the roll
	// finishes on version 2 and the lost node holds no pod of it.
	if !h.run(60, func() bool { return h.settledOn(h.revFixed, 2) }) {
		h.dumpState("roll end")
		t.Fatalf("the Component did not settle on version 2 while the kubelet of %s was down", lostNode)
	}
	if on := h.podsOnNode(lostNode); len(on) != 0 {
		t.Fatalf("%d pod object(s) still bound to %s once the Component settled", len(on), lostNode)
	}

	// The kubelet returns and finds nothing of this Component to run; no
	// Instance is rebuilt again.
	settled := podUIDs(h.livePods())
	h.recoverNode(lostNode)
	for i := 0; i < 3; i++ {
		h.step()
	}
	if !h.settledOn(h.revFixed, 2) {
		h.dumpState("after the node returned")
		t.Fatalf("the Component did not stay settled on version 2 after the node returned")
	}
	for _, pod := range h.livePods() {
		if !settled[pod.UID] {
			t.Fatalf("pod %s was replaced after the node returned", pod.Name)
		}
	}
}

// Cells: instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestRepairRebuild_PodThatRanOnALostNodeKeepsWaitingForItsKubelet(t *testing.T) {
	h, replacement, lostNode := newLostNodeRebuildHarness(t, true)
	if replacement.Status.Phase != corev1.PodRunning {
		t.Fatalf("the replacement must have run its container before the node stopped, got phase %q", replacement.Status.Phase)
	}
	stoppedAt := h.clk.Now()

	// Long past the threshold the replacement is untouched: it may still be
	// running on the node, so only its kubelet or the operator's own
	// eviction may end it.
	for h.clk.Now().Sub(stoppedAt) < 10*nodeLossThreshold {
		h.step()
		if h.sawEventNaming(workloadtypes.EventReasonPodForceDeleted, replacement.Name) {
			t.Fatalf("the replacement %s ran a container and must keep its name while its node is down; events: %v", replacement.Name, h.events)
		}
	}
	pods := h.podsOf(0)
	if len(pods) != 1 || pods[0].UID != replacement.UID || pods[0].DeletionTimestamp != nil || pods[0].Spec.NodeName != lostNode {
		h.dumpState("replacement that ran")
		t.Fatalf("Instance 0 must keep the replacement that ran on %s untouched, got %d pod(s)", lostNode, len(pods))
	}
	if s := h.instance(0); s == nil || s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Fatalf("Instance 0 must still carry its repair while the replacement waits for its kubelet, got %+v", h.instance(0))
	}

	// The kubelet returns and the container passes readiness: the repair
	// finishes on the very pod it waited for.
	delete(h.readinessFails, replacement.UID)
	h.recoverNode(lostNode)
	if !h.run(20, func() bool { return h.instanceReadyOn(0, h.revFixed) }) {
		h.dumpState("after the node returned")
		t.Fatalf("Instance 0 did not finish its repair once the kubelet under its replacement returned")
	}
	for _, pod := range h.podsOf(0) {
		if pod.UID != replacement.UID {
			t.Fatalf("Instance 0 was rebuilt on %s instead of finishing on the replacement that ran", pod.Name)
		}
	}
}

// Cells: instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestRepairRebuild_PassBeforeTheThresholdRequeuesAtTheThreshold(t *testing.T) {
	h, _, lostNode := newLostNodeRebuildHarness(t, false)
	stoppedAt := h.clk.Now()

	// Well inside the threshold the pass keeps the repair's own cadence.
	res, err := h.pass()
	if err != nil {
		t.Fatalf("pass: %v", err)
	}
	if res.RequeueAfter != testRequeueIntervals.Operation {
		t.Fatalf("a pass %v after the node stopped asked to come back in %v, want the repair's cadence %v", h.clk.Now().Sub(stoppedAt), res.RequeueAfter, testRequeueIntervals.Operation)
	}

	// Closer to the threshold than the cadence, the pass comes back at the
	// threshold itself: a node that stopped reporting emits no event when
	// it comes of age, so nothing else would run the pass at that moment.
	// The threshold counts from the condition time the Node carries,
	// which the API stores to the second.
	node := &corev1.Node{}
	if err := h.c.Get(h.ctx, types.NamespacedName{Name: lostNode}, node); err != nil {
		t.Fatalf("get node %s: %v", lostNode, err)
	}
	var comesOfAge time.Time
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			comesOfAge = cond.LastTransitionTime.Add(nodeLossThreshold)
		}
	}
	if comesOfAge.IsZero() {
		t.Fatalf("node %s carries no Ready condition", lostNode)
	}
	remaining := testRequeueIntervals.Operation / 2
	h.clk.Step(comesOfAge.Add(-remaining).Sub(h.clk.Now()))
	res, err = h.pass()
	if err != nil {
		t.Fatalf("pass: %v", err)
	}
	if res.RequeueAfter != remaining {
		t.Fatalf("a pass %v before the threshold asked to come back in %v, want %v", remaining, res.RequeueAfter, remaining)
	}
}

// Releasing pods on a lost node during a pause.

// pausedNodeLossPolicies are the restart policies a lost node under a
// paused Component is read against. They decide what follows the freed
// names: under None the row is written Pending and rebuilt when the pause
// clears; under RecreateInstanceOnPodRestart the repair rebuilds the
// Instance at once, since a plain pause holds the roll and not the repair.
func pausedNodeLossPolicies() []nodeLossStory {
	return []nodeLossStory{
		{"single pod under None", false, workloadtypes.RestartPolicyNone},
		{"single pod under RecreateInstanceOnPodRestart", false, workloadtypes.RestartPolicyRecreateInstance},
	}
}

// newPausedNodeLossHarness is the harness with four single-pod Instances
// converged on v1 over four nodes, one pod per node in creation order, so
// Instance 0 sits on node-a and the other three on nodes the loss never
// touches. The force-delete policy is on.
func newPausedNodeLossHarness(t *testing.T, story nodeLossStory) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, story.multiPod, constants.MainContainerName)
	h.replicas = 4
	restart := story.policy
	h.lifecycle.RestartPolicy = &restart
	h.podGrace = 30 * time.Second
	h.forceDelete = &workloadtypes.ForceDeletePolicy{
		NodeUnreachableThreshold: nodeLossThreshold,
		OverdueSlack:             nodeLossSlack,
	}
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes(nodeLossLostNode, "node-b", "node-c", "node-d")
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 4) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1")
	}
	if on := h.podsOnNode(nodeLossLostNode); len(on) != 1 || !podBelongsToInstance(on[0], 0) {
		h.dumpState("placement")
		t.Fatalf("node model placed %d pod(s) on %s, want exactly one pod of Instance 0", len(on), nodeLossLostNode)
	}
	return h
}

func podBelongsToInstance(pod *corev1.Pod, idx int32) bool {
	got, ok := query.InstanceIdxFromLabels(pod)
	return ok && got == idx
}

// requireLiveInstancesUntouched is the per-step invariant of both paused
// node-loss stories: Instances 1 to 3 keep the very pods they had, each
// serving and PodReady, nothing renders a revision other than v1, and no
// graceful delete is ever issued on the lost node.
func (h *recoveryHarness) requireLiveInstancesUntouched(live map[int32]map[string]bool) {
	h.t.Helper()
	for idx, want := range live {
		pods := h.podsOf(idx)
		if !maps.Equal(podIdentities(pods), want) {
			h.dumpState("live Instances")
			h.t.Fatalf("Instance %d has %d live pod(s) and not its original %d: a pause must start nothing on an Instance the loss did not touch, and must replace none of its pods", idx, len(pods), len(want))
		}
		for _, pod := range pods {
			if !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
				h.t.Fatalf("pod %s of Instance %d left the rotation", pod.Name, idx)
			}
		}
	}
	if n := h.podsOnRevision(h.revFixed); n != 0 {
		h.t.Fatalf("%d pod(s) render version 2 while the Component is paused: the pause must hold the roll", n)
	}
	h.requireNoGracefulDeleteOn(nodeLossLostNode)
}

// podsOnRevision counts the live pods carrying rev's revision hash.
func (h *recoveryHarness) podsOnRevision(rev *appsv1.ControllerRevision) int {
	h.t.Helper()
	hash := query.RevisionOf(rev).Hash()
	n := 0
	for _, pod := range h.livePods() {
		if pod.Labels[query.LabelRevisionHash] == hash {
			n++
		}
	}
	return n
}

// liveIdentities is the pod identity of every Instance in idx, the way
// the kubelet model tells a rebuilt pod from the one it replaced.
func (h *recoveryHarness) liveIdentities(idx ...int32) map[int32]map[string]bool {
	out := make(map[int32]map[string]bool, len(idx))
	for _, i := range idx {
		out[i] = podIdentities(h.podsOf(i))
	}
	return out
}

// idlePassAdvance is how far the harness moves its clock for one pass
// that asks for no requeue: the least a pass costs, and so the most a
// force delete due at a boundary may run late by.
func (h *recoveryHarness) idlePassAdvance() time.Duration {
	h.t.Helper()
	before := h.clk.Now()
	h.step()
	return h.clk.Now().Sub(before)
}

// TestNodeLoss_PausedComponentFreesTheLostNodesPods: four engines serve
// version 1 and the operator pauses the Component. The node under
// Instance 0 then stops reporting. The force-delete policy must free the
// pods on it at the node threshold while the pause stands, as it does for
// an unpaused Component, and the pause must still start nothing new: the
// three Instances on live nodes keep their pods. What follows the freed
// names is the pause's own rule for a lost pod. Under restart policy None
// the row is written Pending with its revision kept and nothing is rebuilt
// until the pause clears; under RecreateInstanceOnPodRestart the repair
// rebuilds the Instance on another node while the pause stands.
//
// Cells: instance/Ready/spec.pauseTrue/before, instance/Ready/pod.nodeLost[NodeNotReady]/before, instance/Pending/spec.unpause/boundary@T-pending-create
func TestNodeLoss_PausedComponentFreesTheLostNodesPods(t *testing.T) {
	for _, story := range pausedNodeLossPolicies() {
		t.Run(story.name, func(t *testing.T) {
			h := newPausedNodeLossHarness(t, story)
			h.desired.Paused = true
			h.step()
			onePass := h.idlePassAdvance()
			live := h.liveIdentities(1, 2, 3)
			before := h.instance(0).Incarnation
			untouched := func() { h.requireLiveInstancesUntouched(live) }

			h.failNode(nodeLossLostNode)
			failedAt := h.clk.Now()

			freed := func() bool { return h.sawEvent(workloadtypes.EventReasonPodForceDeleted) }
			if !h.runWithInvariant(10, freed, untouched) {
				h.dumpState("paused, node down past the threshold")
				t.Fatalf("the pod on %s was never force-deleted while the Component was paused: a pause must not keep a lost node's pods in place", nodeLossLostNode)
			}
			if elapsed := h.clk.Now().Sub(failedAt); elapsed > nodeLossThreshold+onePass {
				t.Fatalf("the pod was freed %v after the node stopped reporting, want within the %v threshold plus one pass", elapsed, nodeLossThreshold)
			}
			if on := h.podsOnNode(nodeLossLostNode); len(on) != 0 {
				t.Fatalf("%d pod object(s) still bound to %s after the force delete", len(on), nodeLossLostNode)
			}

			switch story.policy {
			case workloadtypes.RestartPolicyNone:
				// The pause holds the rebuild: the row is written Pending
				// with its revision kept and no pod is created until the
				// pause clears.
				for i := 0; i < 3; i++ {
					h.step()
					untouched()
				}
				if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhasePending || s.Operation != nil || s.RunningRevision != h.revV1.Name {
					h.dumpState("paused after the force delete")
					t.Fatalf("Instance 0 reads %+v, want Pending with no operation and its v1 revision kept while the pause stands", s)
				}
				if pods := h.podsOf(0); len(pods) != 0 {
					t.Fatalf("the paused pass rebuilt Instance 0 (%d pod(s)); under policy None the rebuild waits for the unpause", len(pods))
				}
				h.desired.Paused = false
				if !h.runWithInvariant(40, func() bool { return h.servingElsewhere(nodeLossLostNode) }, untouched) {
					h.dumpState("rebuild after the unpause")
					t.Fatalf("Instance 0 never came back Ready and serving on another node after the unpause")
				}
				if s := h.instance(0); s.Incarnation != before {
					t.Fatalf("policy None re-materializes the missing pod in place at the same generation, got %d (was %d)", s.Incarnation, before)
				}
			case workloadtypes.RestartPolicyRecreateInstance:
				// A plain pause holds the roll and not the repair: the
				// Instance is rebuilt on another node while the pause stands.
				if !h.runWithInvariant(40, func() bool { return h.servingElsewhere(nodeLossLostNode) }, untouched) {
					h.dumpState("paused rebuild off the lost node")
					t.Fatalf("Instance 0 never came back Ready and serving on another node while the Component was paused")
				}
				if s := h.instance(0); s.Incarnation <= before {
					t.Fatalf("RecreateInstanceOnPodRestart rebuilds the whole Instance at the next generation, got %d (was %d)", s.Incarnation, before)
				}
				h.desired.Paused = false
			}
			h.requirePodsRender(0, h.revV1, goodImage)
			if !h.run(30, func() bool { return h.settledOn(h.revV1, 4) }) {
				h.dumpState("after the unpause")
				t.Fatalf("the Component did not settle on v1 after the unpause")
			}
		})
	}
}

// TestNodeLoss_PauseStillHoldsTheRollWhileALostNodesPodsAreFreed: four
// engines serve version 1, version 2 is pushed and the operator pauses
// the Component before the roll starts. The node under Instance 0 then
// stops reporting and the pause lasts past the node threshold. Whatever
// the sweep does about the lost node's pod, the pause holds the roll
// itself: no pod renders version 2 while the pause stands, the three
// Instances on live nodes keep their pods, and a rebuild under the pause
// stays on version 1. When the pause clears the roll runs to the end.
//
// Cells: instance/Ready/spec.pauseTrue/before, instance/Ready/spec.unpause/before
func TestNodeLoss_PauseStillHoldsTheRollWhileALostNodesPodsAreFreed(t *testing.T) {
	for _, story := range pausedNodeLossPolicies() {
		t.Run(story.name, func(t *testing.T) {
			h := newPausedNodeLossHarness(t, story)
			v2 := h.pushRevision(fixedImage)
			h.desired.Paused = true
			h.step()
			live := h.liveIdentities(1, 2, 3)
			untouched := func() { h.requireLiveInstancesUntouched(live) }

			h.failNode(nodeLossLostNode)
			for i := 0; i < 12; i++ {
				h.step()
				untouched()
			}
			if s := h.instance(0); s == nil || s.RunningRevision != h.revV1.Name {
				h.dumpState("paused past the threshold")
				t.Fatalf("Instance 0 reads %+v, want its v1 revision kept while the pause stands", s)
			}
			for _, pod := range h.podsOf(0) {
				if pod.Labels[query.LabelRevisionHash] != query.RevisionOf(h.revV1).Hash() {
					t.Fatalf("pod %s of Instance 0 renders %s while the Component is paused; a rebuild under a pause stays on the revision the Instance ran", pod.Name, pod.Labels[query.LabelRevisionHash])
				}
			}

			h.desired.Paused = false
			if !h.run(60, func() bool { return h.settledOn(v2, 4) }) {
				h.dumpState("roll after the unpause")
				t.Fatalf("the roll to version 2 did not finish after the unpause")
			}
		})
	}
}

// Starting pods only when their revision can run.

// Read the stored retry record at each pod write. A hold and a create can
// both land between two observations of the same rollout.
type retryPodCreates struct {
	client.Client
	h         *recoveryHarness
	revision  string
	created   map[types.UID]string
	afterHold []string
}

func (c *retryPodCreates) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Labels[query.LabelRevisionHash] != query.RevisionFromName(c.revision).Hash() {
		return c.Client.Create(ctx, obj, opts...)
	}
	held := c.h.heldOn(c.revision)
	if err := c.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	if _, seen := c.created[pod.UID]; seen || pod.UID == "" {
		c.h.t.Fatalf("pod %s has a missing or repeated UID %q", pod.Name, pod.UID)
	}
	c.created[pod.UID] = pod.Labels[query.LabelRunner]
	if held {
		c.afterHold = append(c.afterHold, pod.Name)
	}
	return nil
}

func (c *retryPodCreates) checkCounts(t *testing.T, gangs int32, wantLeaders int) {
	t.Helper()
	leaders := 0
	for _, runner := range c.created {
		if runner == workloadtypes.RunnerLeader {
			leaders++
		}
	}
	t.Logf("%d gangs created %d version 2 leaders and %d pods after the hold", gangs, leaders, len(c.afterHold))
	if len(c.afterHold) != 0 || leaders != wantLeaders || len(c.created) != 2*wantLeaders {
		t.Fatalf("want %d leaders, one worker each, and zero pods after the hold, got %d leaders, %d pods in all, late pods %v",
			wantLeaders, leaders, len(c.created), c.afterHold)
	}
}

func rollingGangsWithCrashingLeaders(t *testing.T, gangs int32, stepsToExit int) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.clk.SetTime(h.clk.Now().Truncate(time.Second))
	h.replicas = gangs
	h.routed, h.atomicStatus = true, true
	h.lifecycle.RestartPolicy = ptr.To(workloadtypes.RestartPolicyRecreateInstance)
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	h.crashEverySet = true
	h.crashExitCode = ptr.To(int32(0))
	h.crashAfterServed = stepsToExit
	h.kubeletLag = 100 * time.Millisecond
	h.stepFloor = 20*time.Second/time.Duration(stepsToExit) - h.kubeletLag
	h.stepCap = h.stepFloor
	h.stuckGrace = time.Minute
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 5 * time.Second, MaxDelay: 20 * time.Second, Multiplier: 2}
	if !h.run(90, func() bool { return h.settledOn(h.revV1, gangs) }) {
		t.Fatal("the gangs did not settle on version 1")
	}
	h.step()
	h.desired.PodSpec = h.podSpec(crashOnceAfterServingImage)
	h.target = desiredRevisionForTest(t, h.c, h.buildInput())
	return h
}

func TestReconcile_NoPodStartsAfterThePassHoldsItsRevision(t *testing.T) {
	for _, tc := range []struct {
		gangs       int32
		stepsToExit int
		wantLeaders int
	}{{2, 4, 8}, {4, 8, 11}} {
		t.Run(fmt.Sprintf("%d gangs", tc.gangs), func(t *testing.T) {
			h := rollingGangsWithCrashingLeaders(t, tc.gangs, tc.stepsToExit)
			writes := &retryPodCreates{Client: h.c, h: h, revision: h.target.Name, created: make(map[types.UID]string)}
			h.c = writes
			if !h.run(200, func() bool { return h.heldOn(writes.revision) }) {
				t.Fatal("version 2 never reached Held")
			}
			podsAtEndOfPass := len(writes.created)
			if tc.gangs == 4 {
				row := h.instance(2)
				if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || row.Operation != nil {
					t.Errorf("gang 2 still has an open repair when the pass that stored the hold ends: %+v", row)
				}
			}
			for range 24 {
				h.step()
			}
			if added := len(writes.created) - podsAtEndOfPass; added != 0 {
				t.Errorf("created %d more version 2 pods in the 24 passes following the hold", added)
			}
			b := h.findBlock(writes.revision)
			if b == nil || b.State != workloadtypes.RetryBlockHeld || b.AttemptsStarted != 3 || len(h.heldWarnings) != 1 {
				t.Fatalf("want one warning and version 2 held after three failures, got record %+v and warnings %v", b, h.heldWarnings)
			}
			writes.checkCounts(t, tc.gangs, tc.wantLeaders)
			h.setTarget(h.revV1, goodImage)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, tc.gangs) }) {
				t.Fatal("the gangs did not recover after restoring version 1")
			}
		})
	}
}

// Counting a crash during an open attempt.

// siblingCrashStory drives the recovery harness through a crash loop two
// Instances of one revision share: rows by index, the set number each is
// Ready on, and the revision's retry record as the pass left it.
type siblingCrashStory struct {
	t   *testing.T
	h   *recoveryHarness
	rev string
}

// newSiblingCrashStory settles eight single-pod Instances on version 1
// under RecreateInstanceOnPodRestart with a retry schedule of three
// attempts, the first backoff 30 s.
func newSiblingCrashStory(t *testing.T) *siblingCrashStory {
	t.Helper()
	const replicas = int32(8)
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(1024)
	h.replicas = replicas
	rebuild := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &rebuild
	h.stepCap = 5 * time.Second
	h.kubeletLag = time.Second
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 30 * time.Second, MaxDelay: 2 * time.Minute, Multiplier: 2}
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	s := &siblingCrashStory{t: t, h: h, rev: h.revV1.Name}
	s.mustReach("the initial create never settled on v1", 200, func() bool { return h.settledOn(h.revV1, replicas) })
	return s
}

// mustReach drives up to passes passes until the reading holds, or dumps
// the state and stops the test with what.
func (s *siblingCrashStory) mustReach(what string, passes int, reading func() bool) {
	s.t.Helper()
	if !s.h.run(passes, reading) {
		s.h.dumpState(what)
		s.t.Fatalf("%s; record %+v", what, s.record())
	}
}

func (s *siblingCrashStory) row(idx int32) workloadtypes.InstanceStatus {
	s.t.Helper()
	for _, row := range s.h.irStatuses() {
		if row.Index == idx {
			return row
		}
	}
	s.t.Fatalf("Instance %d has no row", idx)
	return workloadtypes.InstanceStatus{}
}

// readyOn reports whether idx is Ready with no operation on its set
// number n; every rebuild raises the number by one.
func (s *siblingCrashStory) readyOn(idx int32, n int64) bool {
	row := s.row(idx)
	return row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil && row.Incarnation == n
}

// remembers reports whether idx's row records a death of the set it is
// Ready on.
func (s *siblingCrashStory) remembers(idx int32) bool {
	row := s.row(idx)
	return row.LastFailure != nil && row.ReadySince != nil && row.LastFailure.Time.After(row.ReadySince.Time)
}

// runnerDies has the kubelet report idx's runner ended on a signal, once.
func (s *siblingCrashStory) runnerDies(idx int32) {
	s.h.killRunnerOnce(s.h.podOf(idx, ""))
}

// record is the revision's retry record, empty before the first count.
func (s *siblingCrashStory) record() workloadtypes.RetryBlock {
	if b := s.h.findBlock(s.rev); b != nil {
		return *b
	}
	return workloadtypes.RetryBlock{}
}

// requireRecord checks the record's count and state after a step.
func (s *siblingCrashStory) requireRecord(attempts int32, state workloadtypes.RetryBlockState, what string) {
	s.t.Helper()
	if b := s.record(); b.AttemptsStarted != attempts || b.State != state {
		s.t.Fatalf("%s; record %+v, want %d attempt(s) in %s", what, b, attempts, state)
	}
}

// lastHold is the reason of the latest hold the roll reported, "" when
// it reported none.
func (s *siblingCrashStory) lastHold() string {
	if len(s.h.holds) == 0 {
		return ""
	}
	return s.h.holds[len(s.h.holds)-1].Reason
}

// Eight single-pod Instances serve version 1 under
// RecreateInstanceOnPodRestart with a retry schedule of three attempts.
// Instance 0's runner dies after Ready and the policy rebuilds the set
// once for free; the rebuilt set dies inside the crash window, so the
// revision's retry record counts attempt 1 and waits for its backoff.
// Instance 1's runner dies next and the policy rebuilds that set for free
// too; it serves again before the record comes due. The backoff comes
// due and the record's attempt rebuilds Instance 0. While that set is
// still coming up, Instance 1's rebuilt set dies.
//
// Instance 1's set was built before the record came due, so the record
// never admitted it. Its death is remembered on the row and folded into
// the attempt under way: the count stays at 1, the hold names Instance 1
// among the attempt's rebuilds, and the attempt rebuilds Instance 1 once
// Instance 0's set is up, with the count unchanged. The count moves to 2
// only when a set the attempt built dies, Instance 0's. The operator's
// three attempts are therefore three sets the record built and watched
// die; a death the policy answered on its own spends none of them.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/timer.retryAt/before
func TestCrashAfterReady_PolicyRebuildOfASiblingDiesUnderTheOpenAttempt_CountsNoAttempt(t *testing.T) {
	s := newSiblingCrashStory(t)

	// Instance 0: the first death after Ready is the policy's free rebuild.
	s.runnerDies(0)
	s.mustReach("the policy did not rebuild Instance 0 after its first death", 40, func() bool { return s.readyOn(0, 2) })
	// The rebuilt set dies inside the crash window: attempt 1 counts.
	s.runnerDies(0)
	s.mustReach("the death of Instance 0's rebuilt set was not counted", 40, func() bool { return s.record().AttemptsStarted == 1 })
	s.requireRecord(1, workloadtypes.RetryBlockBackoff, "after the first count the record must wait in backoff")
	// Instance 1: its first death, the policy's free rebuild, serving
	// again before the record comes due.
	s.runnerDies(1)
	s.mustReach("the policy did not rebuild Instance 1 after its first death", 40, func() bool { return s.readyOn(1, 2) })
	s.requireRecord(1, workloadtypes.RetryBlockBackoff, "the record came due before Instance 1's rebuilt set served, so the story did not run")
	// The backoff comes due: the record's attempt rebuilds Instance 0.
	s.mustReach("the record's attempt never opened on Instance 0", 60, func() bool {
		return s.record().State == workloadtypes.RetryBlockRetryInProgress && s.row(0).Phase == workloadtypes.InstancePhaseRestarting
	})
	// Instance 1's rebuilt set dies while Instance 0's new set is coming up.
	s.runnerDies(1)
	s.mustReach("the death of Instance 1's rebuilt set was never read", 10, func() bool { return s.remembers(1) })
	if phase := s.row(0).Phase; phase != workloadtypes.InstancePhaseRestarting {
		t.Fatalf("Instance 0's attempt set was already up (%s) when Instance 1's death was read, so the story did not run", phase)
	}
	s.requireRecord(1, workloadtypes.RetryBlockRetryInProgress, "the death of a set the record never admitted spent an attempt")
	if row := s.row(1); row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
		t.Fatalf("Instance 1 must wait for its turn in the attempt under way; got phase %s operation %+v", row.Phase, row.Operation)
	}
	if hold := s.lastHold(); !slices.Contains(namedRebuilds(hold), 1) {
		t.Fatalf("the hold must name Instance 1 among the attempt's rebuilds; got %q", hold)
	}
	// Once Instance 0's set is up, the attempt rebuilds Instance 1 with
	// the count unchanged.
	s.mustReach("Instance 0's attempt set never came up", 40, func() bool { return s.readyOn(0, 3) })
	s.mustReach("the attempt did not rebuild Instance 1 once Instance 0's set was up", 10, func() bool { return s.row(1).Incarnation == 3 })
	s.requireRecord(1, workloadtypes.RetryBlockRetryInProgress, "Instance 1's rebuild inside the attempt moved the count")
	// Instance 0's attempt set dies: that is the attempt's failure, and
	// the record counts attempt 2.
	s.runnerDies(0)
	s.mustReach("the death of the set the attempt built was not counted", 10, func() bool { return s.record().AttemptsStarted == 2 })
	s.requireRecord(2, workloadtypes.RetryBlockBackoff, "after the second count the record must wait in backoff")
	if !s.remembers(0) {
		t.Fatal("after the second count Instance 0 must remember the death of the set the attempt built")
	}
}

// Removing retry records for instances that have left.

// One of four Instances cannot pull version 2. Scaling down retires it,
// and the next scale-up can build its replacement on version 2.
//
// Cells: instance/Failed/Parked/spec.replicasDown/before, instance/Ready/spec.replicasUp/before
func TestRetryRecord_HeldRecordOfARetiredInstanceIsRemovedAndAScaleUpBuilds(t *testing.T) {
	shapes := []struct {
		name string
		gang bool
		pods int
	}{
		{name: "single pod", gang: false, pods: 1},
		{name: "gang of a leader and a worker", gang: true, pods: 2},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			heldRecordOfARetiredInstanceIsRemoved(t, shape.gang, shape.pods)
		})
	}
}

func heldRecordOfARetiredInstanceIsRemoved(t *testing.T, gang bool, podsPerInstance int) {
	t.Helper()
	s := newRetiredRecordStory(t, gang, podsPerInstance)
	s.pushUntilHeld()
	s.scaleDownRetiresTheFailedInstance()
	s.recordGoesAndTheCurrentRevisionMoves()
	s.scaleUpBuildsAtThePushedRevision()
}

// Three healthy Instances keep their pods while the fourth fails and retires.
type retiredRecordStory struct {
	t               *testing.T
	h               *recoveryHarness
	pushed          string
	podsPerInstance int
	broken          int32
	faultOn         bool
	rollup          string
	emptiedFrom     string
	survivors       map[int32]types.UID
}

func newRetiredRecordStory(t *testing.T, gang bool, podsPerInstance int) *retiredRecordStory {
	t.Helper()
	h := offTargetCrashHarness(t, gang, workloadtypes.UpdateStrategyRecreatePod, 0, 2, workloadtypes.RestartPolicyRecreateInstance, 4)
	h.atomicStatus = true
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	s := &retiredRecordStory{t: t, h: h, podsPerInstance: podsPerInstance, broken: 1, faultOn: true, rollup: h.currentRevision, survivors: map[int32]types.UID{}}
	s.pushed = h.pushRevision(correctedImage).Name
	return s
}

// Each pass reads the current revision that the previous pass would have published.
func (s *retiredRecordStory) readRollup() string {
	next := status.CurrentRevisionFor(s.h.irStatuses(), s.rollup, s.h.target.Name, s.h.blocks, s.emptiedFrom, s.h.podRevisions())
	s.emptiedFrom = status.WithdrawnRevisionAfter(s.emptiedFrom, s.rollup, next, s.h.target.Name)
	s.rollup = next
	return s.rollup
}

// A gang serves the pushed revision only when every member serves it.
func (s *retiredRecordStory) servingOnPushed(idx int32) bool {
	pods := s.h.podsOfOnImage(idx, correctedImage)
	if len(pods) != s.podsPerInstance {
		return false
	}
	for _, pod := range pods {
		if !podreadiness.IsServing(pod) {
			return false
		}
	}
	return true
}

// Keep the image pull failing until scale-down, and check the healthy Instances on every pass.
func (s *retiredRecordStory) eachPass() {
	s.t.Helper()
	if s.faultOn {
		for _, pod := range s.h.podsOfOnImage(s.broken, correctedImage) {
			s.h.wedgePod(pod, "ImagePullBackOff")
		}
	}
	if got := s.readRollup(); got == s.pushed && s.h.findBlock(s.pushed) != nil {
		s.h.dumpState("current revision")
		s.t.Fatalf("the current revision reads the pushed revision %s while its retry record still stands", s.pushed)
	}
	for idx, uid := range s.survivors {
		if !s.servingOnPushed(idx) {
			s.h.dumpState("serving lost")
			s.t.Fatalf("Instance %d stopped serving on the pushed revision", idx)
		}
		if got := s.h.podsOfOnImage(idx, correctedImage)[0].UID; got != uid {
			s.h.dumpState("pod replaced")
			s.t.Fatalf("Instance %d serves through a different pod than before the scale-down", idx)
		}
	}
}

// Three Instances serve version 2 when the fourth spends its last attempt.
func (s *retiredRecordStory) pushUntilHeld() {
	s.t.Helper()
	if !s.h.runWithInvariant(80, func() bool { return s.h.heldOn(s.pushed) }, s.eachPass) {
		s.h.dumpState("push")
		s.t.Fatalf("the pushed revision %s was never Held", s.pushed)
	}
	for _, idx := range []int32{0, 2, 3} {
		if !s.servingOnPushed(idx) {
			s.h.dumpState("push")
			s.t.Fatalf("Instance %d must serve on the pushed revision before the scale-down", idx)
		}
		s.survivors[idx] = s.h.podsOfOnImage(idx, correctedImage)[0].UID
	}
	if row := s.h.instance(s.broken); row == nil || row.Phase != workloadtypes.InstancePhaseFailed {
		s.h.dumpState("push")
		s.t.Fatalf("Instance %d must read Failed with the revision Held, got %+v", s.broken, row)
	}
}

// Scale-down must retire the failed Instance and preserve the three serving Instances.
func (s *retiredRecordStory) scaleDownRetiresTheFailedInstance() {
	s.t.Helper()
	s.h.replicas = 3
	s.h.setTarget(s.h.target, correctedImage)
	retired := func() bool {
		rows := s.h.irStatuses()
		if len(rows) != 3 || s.h.instance(s.broken) != nil || len(s.h.podsOf(s.broken)) != 0 {
			return false
		}
		for _, row := range rows {
			if row.Phase != workloadtypes.InstancePhaseReady {
				return false
			}
		}
		return true
	}
	if !s.h.runWithInvariant(40, retired, s.eachPass) {
		s.h.dumpState("scale-down")
		s.t.Fatalf("the scale-down never retired the failed Instance %d and left the three healthy ones Ready", s.broken)
	}
	s.faultOn = false
}

// The current revision can advance once the failed Instance and its record are gone.
func (s *retiredRecordStory) recordGoesAndTheCurrentRevisionMoves() {
	s.t.Helper()
	if !s.h.runWithInvariant(8, func() bool { return s.h.findBlock(s.pushed) == nil }, s.eachPass) {
		s.h.dumpState("record")
		s.t.Fatalf("the Held record of %s still stands 8 passes after the Instance that failed was retired, with every Instance left serving on it: %+v", s.pushed, *s.h.findBlock(s.pushed))
	}
	if got := s.readRollup(); got != s.pushed {
		s.h.dumpState("current revision")
		s.t.Fatalf("the current revision must move to the pushed revision %s once the record is gone, got %q", s.pushed, got)
	}
}

// The new Instance must serve version 2 after the operator restores the replica count.
func (s *retiredRecordStory) scaleUpBuildsAtThePushedRevision() {
	s.t.Helper()
	s.h.replicas = 4
	s.h.setTarget(s.h.target, correctedImage)
	built := func() bool {
		row := s.h.instance(s.broken)
		return row != nil && row.Phase == workloadtypes.InstancePhaseReady && s.servingOnPushed(s.broken)
	}
	if !s.h.runWithInvariant(20, built, s.eachPass) {
		s.h.dumpState("scale-up")
		s.t.Fatalf("the scale-up never built Instance %d at the pushed revision %s: %+v", s.broken, s.pushed, s.h.instance(s.broken))
	}
	if row := s.h.instance(s.broken); row.RunningRevision != s.pushed {
		s.t.Fatalf("Instance %d must run the pushed revision %s, got %+v", s.broken, s.pushed, row)
	}
	if s.h.findBlock(s.pushed) != nil {
		s.t.Fatalf("no retry record may stand on %s after the scale-up: %+v", s.pushed, *s.h.findBlock(s.pushed))
	}
	if got := s.readRollup(); got != s.pushed {
		s.t.Fatalf("the current revision must stay at the pushed revision %s after the scale-up, got %q", s.pushed, got)
	}
}

// With one unavailable Instance allowed, two still serve version 1 after
// scale-down. Their next attempt at version 2 still needs the held record.
//
// Cells: instance/Failed/spec.replicasDown/before
func TestRetryRecord_HeldRecordStandsWhileAnInstanceIsStillOffTheTarget(t *testing.T) {
	const broken = int32(1)
	h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, workloadtypes.RestartPolicyRecreateInstance, 4)
	h.atomicStatus = true
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	pushed := h.pushRevision(correctedImage)
	fault := func() {
		for _, pod := range h.podsOfOnImage(broken, correctedImage) {
			h.wedgePod(pod, "ImagePullBackOff")
		}
	}
	if !h.runWithInvariant(80, func() bool { return h.heldOn(pushed.Name) }, fault) {
		h.dumpState("push")
		t.Fatalf("the pushed revision %s was never Held", pushed.Name)
	}
	onV1 := map[int32]types.UID{}
	for _, idx := range []int32{2, 3} {
		pods := h.podsOfOnImage(idx, goodImage)
		if len(pods) != 1 || !podreadiness.IsServing(pods[0]) {
			h.dumpState("push")
			t.Fatalf("Instance %d must still serve on version 1 when the revision is Held under a budget of one", idx)
		}
		onV1[idx] = pods[0].UID
	}

	h.replicas = 3
	h.setTarget(pushed, correctedImage)
	retired := func() bool {
		return h.instance(broken) == nil && len(h.podsOf(broken)) == 0 && len(h.irStatuses()) == 3
	}
	if !h.runWithInvariant(40, retired, fault) {
		h.dumpState("scale-down")
		t.Fatalf("the scale-down never retired the failed Instance %d", broken)
	}
	for i := 0; i < 8; i++ {
		h.step()
		if h.findBlock(pushed.Name) == nil {
			h.dumpState("record")
			t.Fatalf("the Held record of %s was removed while Instances 2 and 3 still run version 1", pushed.Name)
		}
		for idx, uid := range onV1 {
			pods := h.podsOfOnImage(idx, goodImage)
			if len(pods) != 1 || pods[0].UID != uid || !podreadiness.IsServing(pods[0]) {
				h.dumpState("attempt opened")
				t.Fatalf("Instance %d left version 1 behind the Held record", idx)
			}
		}
	}
	if got := status.CurrentRevisionFor(h.irStatuses(), h.revV1.Name, h.target.Name, h.blocks, "", h.podRevisions()); got != h.revV1.Name {
		t.Fatalf("the current revision must stay at version 1 while the record stands, got %q", got)
	}
}

// Starting work when a revision's retry is due.

// The retry record is one per revision for the whole Component, and it
// decides when the next attempt at that revision may start. The tests in
// this file lock two of its readings. Both are intended behaviour: a change
// to either is a change of the rule, not a quieter test.
//
//   - Another Instance promoting at the revision removes the record. An
//     attempt the escalation stopped behind that record starts again on
//     the next pass, not when the record's wait would have ended.
//   - A record that comes due admits one attempt per owner in the pass:
//     the roll's start on one Instance and the Create pass's first attempt
//     on a new Instance open together, because the Create pass reads the
//     record as it stood before the roll's start flipped it.

// retryRecordStory settles three single-pod Instances on version 1 under
// RecreatePod with unavail Instances out of rotation at a time, on a retry
// schedule whose first wait is one hour, and sets the fault: every pod
// created from now on waits in ImagePullBackOff until the fault is
// cleared, and a pod already waiting keeps waiting after that.
func retryRecordStory(t *testing.T, unavail int32) *recoveryHarness {
	t.Helper()
	h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, unavail, workloadtypes.RestartPolicyNone, 3)
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Hour, MaxDelay: 2 * time.Hour, Multiplier: 2}
	h.stuckGrace = 2 * time.Minute
	h.stepCap = 5 * time.Second
	h.armWedge("ImagePullBackOff", true)
	return h
}

// rollingInstance is the index of the one Instance whose row reads
// Updating, or -1 when none or more than one does.
func rollingInstance(h *recoveryHarness) int32 {
	found := int32(-1)
	for _, row := range h.irStatuses() {
		if row.Phase != workloadtypes.InstancePhaseUpdating {
			continue
		}
		if found >= 0 {
			return -1
		}
		found = row.Index
	}
	return found
}

// podOnImage is the live pod of idx that renders image, nil when none.
func podOnImage(h *recoveryHarness, idx int32, image string) *corev1.Pod {
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image == image {
			return pod
		}
	}
	return nil
}

// waitingIn reports whether the pod's container waits in reason.
func waitingIn(pod *corev1.Pod, reason string) bool {
	if pod == nil || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	waiting := pod.Status.ContainerStatuses[0].State.Waiting
	return waiting != nil && waiting.Reason == reason
}

// stoppedAttempt reports a Failed row keeping the attempt the escalation
// stopped with its pod: the operation stays on the row at the stopped step.
func stoppedAttempt(s *workloadtypes.InstanceStatus) bool {
	return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && workloadtypes.OperationParked(s.Operation)
}

// firstStartCannotPull pushes version 2 and drives the passes until the
// one start the roll opened has a new pod waiting in ImagePullBackOff,
// then clears the fault so every pod created from now on starts, while
// that pod keeps waiting. It returns the Instance that started.
func firstStartCannotPull(t *testing.T, h *recoveryHarness) int32 {
	t.Helper()
	h.setTarget(h.revFixed, fixedImage)
	started := int32(-1)
	if !h.run(20, func() bool {
		started = rollingInstance(h)
		return started >= 0 && waitingIn(podOnImage(h, started, fixedImage), "ImagePullBackOff")
	}) {
		h.dumpState("after the push")
		t.Fatalf("no start of the roll has a version 2 pod waiting in ImagePullBackOff")
	}
	h.clearWedge()
	return started
}

// recordAfterTheStop drives the passes until the escalation stops the
// attempt on idx with its pod kept and counts the failure, and returns the
// record: Backoff, one attempt, the next due about an hour from now.
func recordAfterTheStop(t *testing.T, h *recoveryHarness, idx int32, rev string) workloadtypes.RetryBlock {
	t.Helper()
	if !h.run(80, func() bool {
		b := h.findBlock(rev)
		return stoppedAttempt(h.instance(idx)) && b != nil && b.State == workloadtypes.RetryBlockBackoff
	}) {
		h.dumpState("waiting for the stop")
		t.Fatalf("Instance %d's attempt was not stopped with its failure counted; row %+v record %+v", idx, h.instance(idx), h.findBlock(rev))
	}
	b := *h.findBlock(rev)
	if b.AttemptsStarted != 1 || b.NextRetryAt == nil || b.NextRetryAt.Time.Sub(h.clk.Now()) < 50*time.Minute {
		t.Fatalf("record after the stop = %+v at %s, want one attempt counted and the next due about an hour out", b, h.clk.Now())
	}
	return b
}

// siblingStarted drives the passes until an Instance other than stopped
// has an open attempt with a version 2 pod, and returns it.
func siblingStarted(t *testing.T, h *recoveryHarness, stopped int32) int32 {
	t.Helper()
	sibling := int32(-1)
	if !h.run(20, func() bool {
		for _, row := range h.irStatuses() {
			if row.Index != stopped && row.Phase == workloadtypes.InstancePhaseUpdating && podOnImage(h, row.Index, fixedImage) != nil {
				sibling = row.Index
				return true
			}
		}
		return false
	}) {
		h.dumpState("after the gate opened")
		t.Fatalf("no sibling of Instance %d opened an attempt with a version 2 pod", stopped)
	}
	return sibling
}

// TestReconcile_ASiblingsPromoteRemovesTheRecordAndTheStoppedAttemptStartsAgainAtOnce:
// three single-pod Instances roll to version 2 under RecreatePod with two
// Instances out of rotation at a time, behind a rollout group's gate that
// admits one start and holds the next until the test opens it. The first
// Instance's new pod cannot pull its image: once it has waited past the
// grace the escalation allows, the escalation stops the attempt, keeps
// the pod, and counts the failure, so
// the revision's record reads Backoff with the next attempt due in an
// hour. The sibling's attempt, opened once the gate let it through and
// before the count, runs with a pod that is not Ready yet. When that pod
// turns Ready the sibling promotes, and the promote removes the record: a
// revision one Instance now serves is not held back by another's failure.
// On the next pass the stopped attempt starts again, an hour before the
// record's time, and the roll finishes.
//
// Cells: instance/Failed/Parked/timer.retryAt/before, instance/Failed/Parked/ctrl.resync/before
func TestReconcile_ASiblingsPromoteRemovesTheRecordAndTheStoppedAttemptStartsAgainAtOnce(t *testing.T) {
	h := retryRecordStory(t, 2)
	gate := &heldGate{admit: 1}
	h.gate = gate.answer
	rev := h.revFixed.Name
	stopped := firstStartCannotPull(t, h)

	// The gate opens: the sibling starts while the first attempt still runs
	// and no failure is counted yet. Its new pod runs but fails readiness.
	gate.open = true
	sibling := siblingStarted(t, h, stopped)
	h.failReadiness(sibling, "")

	record := recordAfterTheStop(t, h, stopped, rev)
	if row := h.instance(sibling); row == nil || row.Phase != workloadtypes.InstancePhaseUpdating {
		t.Fatalf("the sibling's attempt should still run at the count; row %+v", row)
	}

	// The sibling's pod turns Ready: the promote removes the record.
	h.restoreReadiness(sibling, "")
	if !h.run(20, func() bool { return h.instanceReadyOn(sibling, h.revFixed) }) {
		h.dumpState("waiting for the sibling's promote")
		t.Fatalf("Instance %d never promoted on version 2", sibling)
	}
	if b := h.findBlock(rev); b != nil {
		t.Fatalf("the sibling's promote should remove the record; record %+v", b)
	}

	// The stopped attempt starts again on the next pass, not at the record's time.
	restarted := func() bool {
		row := h.instance(stopped)
		return row != nil && !stoppedAttempt(row) && row.Phase != workloadtypes.InstancePhaseFailed
	}
	passes := 0
	for !restarted() && passes < 3 {
		h.step()
		passes++
	}
	if !restarted() || !h.clk.Now().Before(record.NextRetryAt.Time) {
		h.dumpState("after the promote")
		t.Fatalf("Instance %d should start again within a pass of the promote (intended behaviour: a sibling's promote removes the record a stopped attempt waits behind); after %d pass(es) at %s the row is %+v and the record was due at %s",
			stopped, passes, h.clk.Now(), h.instance(stopped), record.NextRetryAt.Time)
	}
	if !h.run(120, func() bool { return h.settledOn(h.revFixed, 3) }) {
		h.dumpState("finishing the roll")
		t.Fatalf("the roll never finished on version 2")
	}
}

// TestReconcile_TheDueRecordOpensTheRollsStartAndAScaleUpsCreateInOnePass:
// three single-pod Instances roll to version 2 under RecreatePod one
// Instance at a time. The first Instance's new pod cannot pull its image,
// so the escalation stops the attempt with its pod kept and the
// revision's record reads Backoff, due in an hour. During the wait the
// operator asks for a fourth Instance and lets two Instances be out of
// rotation at a time; the new Instance's first attempt waits on the same
// record. In the pass the record comes due, the roll starts the stopped
// attempt again, which flips the record to RetryInProgress, and the
// Create pass of the same pass, reading the record as it stood before
// that flip, opens Instance 3's first attempt too: two attempts at one
// revision in one pass, one per owner. (With the budget left at one, the
// Instance that has no pods yet fills it: the Create pass opens its
// attempt alone and the roll's start waits for it to serve.) Each attempt
// runs its own course; the first promote removes the record and the roll
// finishes with four Instances on version 2.
//
// Cells: instance/Failed/Parked/timer.retryAt/boundary@T-failedparked-retry, instance/Failed/Parked/spec.replicasUp/before
func TestReconcile_TheDueRecordOpensTheRollsStartAndAScaleUpsCreateInOnePass(t *testing.T) {
	h := retryRecordStory(t, 1)
	rev := h.revFixed.Name
	stopped := firstStartCannotPull(t, h)
	record := recordAfterTheStop(t, h, stopped, rev)
	attempt := h.instance(stopped).Incarnation

	// A fourth Instance is asked for during the wait, with room in the
	// budget for it beside one more start: its first attempt waits on the
	// record, and no row is written for it.
	two := intstr.FromInt32(2)
	h.lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &two
	h.replicas = 4
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	if h.instance(3) != nil || len(h.podsOf(3)) != 0 {
		t.Fatalf("the new Instance should wait on the record; row %+v pods %d", h.instance(3), len(h.podsOf(3)))
	}
	if hold := h.lastHold(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock {
		t.Fatalf("hold = %+v, want the retry record named", hold)
	}

	// The record comes due: one pass opens both attempts.
	h.clk.SetTime(record.NextRetryAt.Time.Add(time.Second))
	h.step()
	row, created, b := h.instance(stopped), h.instance(3), h.findBlock(rev)
	switch {
	case row == nil || row.Phase != workloadtypes.InstancePhaseUpdating || workloadtypes.OperationParked(row.Operation) || row.Incarnation <= attempt:
		t.Fatalf("the roll should start Instance %d's attempt again in the due pass; row %+v", stopped, row)
	case created == nil || created.Phase != workloadtypes.InstancePhaseCreating || created.Operation == nil ||
		created.Operation.Type != workloadtypes.InstanceOperationCreate || created.Operation.TargetRevision != rev || len(h.podsOf(3)) != 1:
		t.Fatalf("the Create pass should open Instance 3's first attempt at version 2 in the same pass (intended behaviour: the due record admits one attempt per owner, the Create pass reading it as it stood before the roll's start flipped it); row %+v pods %d",
			created, len(h.podsOf(3)))
	case b == nil || b.State != workloadtypes.RetryBlockRetryInProgress || b.AttemptsStarted != 1:
		t.Fatalf("record after the due pass = %+v, want RetryInProgress with the one counted attempt", b)
	}
	if !h.run(160, func() bool { return h.settledOn(h.revFixed, 4) }) {
		h.dumpState("finishing the roll")
		t.Fatalf("the roll never finished with four Instances on version 2")
	}
	if b := h.findBlock(rev); b != nil {
		t.Fatalf("the record should be removed once an Instance promotes at the revision; record %+v", b)
	}
}

// Rebuilding a stopped replacement during rollback.

// newStoppedReplacementHarness is three single-pod Instances serving
// version 1 under RecreatePod, one Instance offline at a time, with a
// 10-minute ready timeout. The operator pushes version 2. The first
// Instance the roll replaces serves version 2. The second Instance's
// version 2 pod runs but never passes readiness, so the ready timeout stops
// that update: the row reads Failed and keeps its stopped Update toward
// version 2, and its version 2 pod stands. The operator then holds every
// Instance with a partition of 3, as a stopped canary does. It returns the
// harness, the Instance that serves version 2 and the stopped Instance.
func newStoppedReplacementHarness(t *testing.T) (*recoveryHarness, int32, int32) {
	t.Helper()
	const replicas = 3
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(1024)
	h.replicas = replicas
	policy := workloadtypes.RestartPolicyRecreateInstance
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: 10 * time.Minute},
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategyRecreatePod,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	// The first retry comes due long after the story ends, so the stopped
	// update stays stopped until the operator acts.
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 6 * time.Hour, MaxDelay: 12 * time.Hour, Multiplier: 2}
	h.stepCap = 30 * time.Second
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("the initial create never settled three Instances on version 1")
	}

	h.setTarget(h.revFixed, fixedImage)
	fault := &secondReplacementFault{h: h, replicas: replicas, served: -1, stopped: -1}
	if !h.runWithInvariant(120, fault.updateStopped, fault.apply) {
		h.dumpState("second replacement")
		t.Fatalf("the ready timeout never stopped the second Instance's update toward version 2: served=%d stopped=%d row=%+v",
			fault.served, fault.stopped, h.instance(fault.stopped))
	}
	served, stopped := fault.served, fault.stopped
	if !servingReady(h, served, 1) || h.instance(served).RunningRevision != h.revFixed.Name {
		h.dumpState("second replacement")
		t.Fatalf("Instance %d must serve version 2 when the second update stops, got %+v", served, h.instance(served))
	}

	all := int32(replicas)
	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &all
	h.setTarget(h.target, h.desired.PodSpec.Containers[0].Image)
	h.settle(3)
	if !fault.updateStopped() || !anyPodOnImage(h, stopped, fixedImage) {
		h.dumpState("held")
		t.Fatalf("under the partition the stopped update must keep its row and its version 2 pod, got row=%+v pods=%d",
			h.instance(stopped), len(h.podsOf(stopped)))
	}
	h.events = nil
	return h, served, stopped
}

// secondReplacementFault makes the version 2 pod of the second Instance the
// roll replaces fail readiness, once the first replaced Instance serves
// version 2. served and stopped name those two Instances, -1 until known.
type secondReplacementFault struct {
	h               *recoveryHarness
	replicas        int32
	served, stopped int32
}

// apply finds the first Instance that serves version 2, then marks the
// version 2 pod of the next Instance the roll replaces as never ready.
func (f *secondReplacementFault) apply() {
	if f.stopped >= 0 {
		return
	}
	if f.served < 0 {
		f.served = f.firstServingVersion2()
	}
	if f.served >= 0 {
		f.stopped = f.markNextReplacementUnready()
	}
}

// firstServingVersion2 is the first Instance that serves version 2, or -1.
func (f *secondReplacementFault) firstServingVersion2() int32 {
	for idx := int32(0); idx < f.replicas; idx++ {
		if servingReady(f.h, idx, 1) && f.h.instance(idx).RunningRevision == f.h.revFixed.Name {
			return idx
		}
	}
	return -1
}

// markNextReplacementUnready marks the not-yet-ready version 2 pod of an
// Instance other than served as failing readiness and returns its Instance,
// or -1 when no such pod exists yet.
func (f *secondReplacementFault) markNextReplacementUnready() int32 {
	for idx := int32(0); idx < f.replicas; idx++ {
		if idx == f.served {
			continue
		}
		for _, pod := range f.h.podsOf(idx) {
			if pod.Spec.Containers[0].Image == fixedImage && !podConditionTrue(pod, corev1.ContainersReady) {
				f.h.readinessFails[pod.UID] = true
				return idx
			}
		}
	}
	return -1
}

// updateStopped reports that the ready timeout stopped the marked
// Instance's update: the row reads Failed and keeps its stopped Update
// toward version 2.
func (f *secondReplacementFault) updateStopped() bool {
	if f.stopped < 0 {
		return false
	}
	row := f.h.instance(f.stopped)
	return row != nil && row.Phase == workloadtypes.InstancePhaseFailed && row.Operation != nil &&
		row.Operation.Type == workloadtypes.InstanceOperationUpdate && row.Operation.Step == workloadtypes.UpdateStepParked &&
		row.Operation.TargetRevision == f.h.revFixed.Name
}

// anyPodOnImage reports whether Instance idx has a live pod running image.
func anyPodOnImage(h *recoveryHarness, idx int32, image string) bool {
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image == image {
			return true
		}
	}
	return false
}

// A rollback to version 1 removes the version 2 pod of the stopped update,
// which no push asks for any more. The Instance it leaves has no pod, so
// the rollback must also rebuild it on version 1. Until that Instance
// serves, it holds the one Instance the rollback may take offline, so the
// Instance that serves version 2 can roll back only after it. The rollback
// ends with all three Instances serving version 1.
//
// Cells: instance/Failed/Parked/spec.revision/before
func TestRollBack_RebuildsTheInstanceWhoseStoppedReplacementItRemoved(t *testing.T) {
	h, served, stopped := newStoppedReplacementHarness(t)
	stoppedV2 := map[string]bool{}
	for _, pod := range h.podsOf(stopped) {
		stoppedV2[string(pod.UID)] = true
	}

	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = nil
	h.setTarget(h.revV1, goodImage)
	withinBudget := func() {
		if got := h.instancesServingOn(goodImage) + h.instancesServingOn(fixedImage); got < 2 {
			h.dumpState("rollback")
			t.Fatalf("the rollback took a second Instance offline under a budget of one: %d of 3 serve", got)
		}
		for _, pod := range h.podsOf(stopped) {
			if pod.Spec.Containers[0].Image == fixedImage && !stoppedV2[string(pod.UID)] {
				h.dumpState("rollback")
				t.Fatalf("the rollback rebuilt Instance %d on version 2, which no push asks for: pod %s", stopped, pod.Name)
			}
		}
	}
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revV1, 3) }, withinBudget) {
		hold := ""
		if last := h.lastHold(); last != nil {
			hold = string(last.Gate) + ": " + last.Reason
		}
		h.dumpState("rollback")
		t.Fatalf("the rollback never settled every Instance on version 1: stopped Instance %d reads %+v with %d pod(s), Instance %d reads %+v, last hold %q",
			stopped, h.instance(stopped), len(h.podsOf(stopped)), served, h.instance(served), hold)
	}
	if !h.sawEvent(workloadtypes.EventReasonSupersededWreckageCleaned) {
		t.Fatalf("the rollback deletes the stopped update's version 2 pod and records the delete as an event, got events %v", h.events)
	}
	for idx := int32(0); idx < 3; idx++ {
		for _, pod := range h.podsOf(idx) {
			if !podreadiness.IsServing(pod) || pod.Spec.Containers[0].Image != goodImage {
				t.Fatalf("Instance %d must serve version 1 after the rollback, pod %s runs %s", idx, pod.Name, pod.Spec.Containers[0].Image)
			}
		}
	}
}

// Restoring traffic to the old instance after its replacement fails.

// requireSourceServes fails unless the one pod of Instance idx on image is
// in rotation: the serving gate reads True and no surge drain holds it.
func (h *recoveryHarness) requireSourceServes(idx int32, image, when string) {
	h.t.Helper()
	pods := h.podsOfOnImage(idx, image)
	if len(pods) != 1 {
		h.dumpState(when)
		h.t.Fatalf("%s: %d pod(s) of Instance %d on %s, want the one source", when, len(pods), idx, image)
	}
	if !podreadiness.IsServing(pods[0]) || podreadiness.HeldNotServingBy(pods[0], podreadiness.WriterUpdateSurgeDrain) {
		h.dumpState(when)
		h.t.Fatalf("%s: the source %s is out of rotation: conditions=%+v", when, pods[0].Name, pods[0].Status.Conditions)
	}
}

// crashReplacement makes the one replacement of Instance 0 on image stay
// down in CrashLoopBackOff from the next kubelet pass on, and returns it.
func (h *recoveryHarness) crashReplacement(image string) *corev1.Pod {
	h.t.Helper()
	pods := h.podsOfOnImage(0, image)
	if len(pods) != 1 {
		h.dumpState("replacement to crash")
		h.t.Fatalf("%d replacement pod(s) on %s, want one", len(pods), image)
	}
	h.wedgePod(pods[0], "CrashLoopBackOff")
	return pods[0]
}

// A single-pod surge takes its source out of rotation once the replacement
// serves. The replacement then crashes and stays down past the grace, so
// the attempt ends and the retry schedule counts it. The source pod is
// healthy the whole time: the ending puts it back in rotation before the
// row is written Failed, the retry drains it again behind its own
// replacement, and when that one dies too and the schedule holds the
// revision, the source serves under the hold for as long as it stands.
// Nothing is rebuilt while the revision holds.
//
// Cells: instance/Update/SurgeDrain/pod.waiting[CrashLoopBackOff]/before, instance/Update/SurgeDrain/timer.stuckPodGrace/before, instance/Failed/timer.retryAt/before, instance/Failed/gate.deny[Held]/before
func TestSurgeAfterTakingOver_AReplacementThatKeepsDyingHandsTheSourceBackAtEveryEnding(t *testing.T) {
	h := surgeHandedOver(t)
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	source := h.podsOfOnImage(0, goodImage)
	if len(source) != 1 {
		t.Fatalf("%d source pod(s), want one", len(source))
	}
	sourceKept := func() {
		if pods := h.podsOfOnImage(0, goodImage); len(pods) != 1 || pods[0].UID != source[0].UID {
			h.dumpState("source replaced")
			t.Fatalf("the source pod was deleted or rebuilt; it serves the Instance until a replacement takes over for good")
		}
	}
	firstReplacement := h.crashReplacement(fixedImage)

	ended := func(attempts int32) func() bool {
		return func() bool {
			s, b := h.instance(0), h.findBlock(h.revFixed.Name)
			return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation == nil &&
				b != nil && b.AttemptsStarted == attempts
		}
	}
	if !h.runWithInvariant(20, ended(1), sourceKept) {
		h.dumpState("first ending")
		t.Fatalf("the crashed replacement did not end the first attempt: %+v", h.instance(0))
	}
	h.requireSourceServes(0, goodImage, "after the first ending")

	// The retry removes the pod the first attempt died on, builds its own
	// replacement and, once that serves, takes the source out again.
	handedOverAgain := func() bool {
		s := h.instance(0)
		if s == nil || s.Operation == nil || s.Operation.Step != workloadtypes.UpdateStepSurgeDrain {
			return false
		}
		pods := h.podsOfOnImage(0, fixedImage)
		return len(pods) == 1 && pods[0].UID != firstReplacement.UID && podreadiness.IsServing(pods[0])
	}
	servedThroughTheWait := func() {
		sourceKept()
		if s := h.instance(0); s != nil && s.Operation == nil && h.instancesServingOn(goodImage) != 1 {
			h.dumpState("source out of rotation between attempts")
			t.Fatalf("the source left rotation while no attempt was open: %+v", s)
		}
	}
	if !h.runWithInvariant(30, handedOverAgain, servedThroughTheWait) {
		h.dumpState("second takeover")
		t.Fatalf("the retry never took over serving with its own replacement: %+v", h.instance(0))
	}
	if pods := h.podsOfOnImage(0, goodImage); len(pods) != 1 || podreadiness.IsServing(pods[0]) {
		t.Fatalf("the source is still in rotation behind the retry's serving replacement: %d pod(s)", len(pods))
	}

	h.crashReplacement(fixedImage)
	if !h.runWithInvariant(20, func() bool { return ended(2)() && h.heldOn(h.revFixed.Name) }, sourceKept) {
		h.dumpState("held")
		t.Fatalf("the second crash did not hold the revision with the Instance Failed: %+v block=%+v", h.instance(0), h.findBlock(h.revFixed.Name))
	}
	h.requireSourceServes(0, goodImage, "under the hold")
	if got := h.instancesServingOn(goodImage); got != 1 {
		t.Fatalf("%d Instance(s) serve on the starting revision under the hold, want 1", got)
	}

	// The clock passes under the hold: the source keeps serving, the row
	// stays Failed with no attempt, and nothing is built.
	live := len(h.livePods())
	h.runWithInvariant(15, func() bool { return false }, sourceKept)
	h.requireSourceServes(0, goodImage, "after the clock under the hold")
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != h.revV1.Name {
		t.Fatalf("the row left Failed with no attempt on the starting revision under the hold: %+v", s)
	}
	if got := len(h.livePods()); got != live {
		h.dumpState("built under the hold")
		t.Fatalf("live pods went %d to %d under the hold; nothing is built while the revision holds", live, got)
	}
}

// A gang surge hands over and its replacement gang is deleted from outside
// while the source gang is still draining. The schedule allows one attempt,
// so the loss holds the revision: the pair ends with the source Failed and
// no attempt, and the source's members, out of rotation since the
// takeover, serve again before that write lands.
//
// Cells: instance/Update/SurgeDrain/pod.deleted[target]/before, instance/Failed/GangSurgeDrain/pod.deleted[target]/before
func TestGangSurgeAfterTakingOver_AHeldLossHandsTheStandingSourceBack(t *testing.T) {
	h, surgeIdx := gangSurgeHandedOver(t)
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 1, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	sourceUIDs := map[string]bool{}
	for _, pod := range h.podsOf(0) {
		sourceUIDs[string(pod.UID)] = true
	}
	if len(sourceUIDs) != 2 {
		t.Fatalf("%d source member(s), want the leader and the worker", len(sourceUIDs))
	}
	sourceKept := func() {
		pods := h.podsOf(0)
		if len(pods) != 2 || !sourceUIDs[string(pods[0].UID)] || !sourceUIDs[string(pods[1].UID)] {
			h.dumpState("source gang changed")
			t.Fatalf("the source gang was deleted or rebuilt while its surge ended: %d member(s)", len(pods))
		}
	}

	h.losePods(surgeIdx)
	held := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation == nil &&
			h.heldOn(h.revFixed.Name) && h.instance(surgeIdx) == nil
	}
	if !h.runWithInvariant(10, held, sourceKept) {
		h.dumpState("not held")
		t.Fatalf("the loss did not end the pair with the revision held: %+v block=%+v", h.instance(0), h.findBlock(h.revFixed.Name))
	}
	for _, pod := range h.podsOf(0) {
		if !podreadiness.IsServing(pod) || podreadiness.HeldNotServingBy(pod, podreadiness.WriterUpdateSurgeDrain) {
			h.dumpState("source member out of rotation")
			t.Fatalf("source member %s is out of rotation after the pair ended: conditions=%+v", pod.Name, pod.Status.Conditions)
		}
	}
	if !h.instanceInRotation(0) {
		t.Fatalf("the source gang does not serve as a whole after the pair ended")
	}
	h.settle(6)
	sourceKept()
	if !h.instanceInRotation(0) || !held() {
		h.dumpState("after settling")
		t.Fatalf("the source gang left rotation or the hold moved after the pair ended: %+v", h.instance(0))
	}
}

// Resuming a rollout after the condition that held it clears.

// This file drives the production engine of a prefill/decode service out
// of every state in which a roll stands held, and asks whether each way
// out the operator or the world has takes the roll to its end. The shared
// scaleWorld supplies one workload.Reconcile
// loop per Component on the recovery harness, the coordination gates
// wired between the Components the way the replica adapter wires them,
// the follower count of a scaling policy and the partition a canary step
// projects, all from production code.
//
// The ways in. A roll stands held when the retry schedule of a side's
// target revision is spent (the Held record: an image no pod can pull,
// every attempt the schedule allows failed), when the operator pauses it,
// when the cluster has no room for the pods an attempt builds (the
// attempt waits for placement and the budget it holds admits nothing
// else) and when the admission webhook refuses every pod create. Each is
// reached on every configuration of the scale model (a reference shape,
// pods per Instance, a strategy per side at ten percent, with or without
// a ratio rule, keepRatio, a first side, a partition, a canary, a scaling
// policy, a router beside the pair, a Sequential chain) at the moments of
// a roll.
//
// The ways out. From a spent schedule: a corrected push, a push back to
// version 1, the operator's release of the held revision (the record
// removed, as the ome.io/release-held-revision annotation does) once the
// registry serves the image again; each alone and after a scale of the
// held side or the other side, a partition change, a policy change, a
// pause, a lost pod, node or gang member, or a promoted canary. From a
// pause: the resume, alone and after a push, a push back or a scale. From
// no room: the room coming back, alone and after a push or a push back.
// From a refusing webhook: the webhook answering again, alone and after a
// push or a push back.
//
// What fails the test. A way out that should end the roll and leaves it
// held, waiting on a hold with nothing to wait for, or with two gates
// waiting on each other; a release that admits no fresh attempt; a world
// that never settles; a side above its budget at any tick (the per-tick
// checks of the scale model run here too). The ends the engine owes are
// counted, not failed: a release of a revision that is still broken ends
// held again with the schedule counted from the start; the image coming
// back alone, a scale, a partition change or a policy change alone leave
// the roll held; a pause alone ends paused; a fault still standing holds
// the roll.
//
// OME_HELD_EXITS_HUNT=full widens the configurations, the moments, the
// ways out and the random runs; OME_HELD_EXITS_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	heldExitsFullEnv = "OME_HELD_EXITS_HUNT"
	heldExitsOnlyEnv = "OME_HELD_EXITS_HUNT_ONLY"
	// heldExitsNoRoom is the scheduler's answer while the cluster has no
	// room for a pod.
	heldExitsNoRoom = "0/4 nodes are available: insufficient accelerators"
)

// heldEntry is a way a roll comes to stand held.
type heldEntry uint8

const (
	entrySpentSchedule heldEntry = iota // the target's retry schedule is spent on a side by an image no pod can pull
	entrySpentCrash                     // the target's retry schedule is spent on a side by a runner that crashes on start
	entryPaused                         // the operator paused the rollout
	entryNoRoom                         // the cluster has no room for an attempt's pods
	entryWebhookDown                    // the admission webhook refuses every pod create
)

var heldEntries = []heldEntry{entrySpentSchedule, entrySpentCrash, entryPaused, entryNoRoom, entryWebhookDown}

var heldEntryNames = [...]string{"spent-schedule", "spent-crash", "paused", "no-room", "webhook-down"}

// spent reports an entry whose roll stands on a spent retry schedule.
func (e heldEntry) spent() bool { return e == entrySpentSchedule || e == entrySpentCrash }

func (e heldEntry) String() string { return heldEntryNames[e] }

// heldStepKind is one step of a way out: a move of the scale model, or
// one of the operator's and the world's moves this file adds.
type heldStepKind uint8

const (
	stepMove        heldStepKind = iota // the scaleMove in the step
	stepRelease                         // the Held record of every held side is removed
	stepImageBack                       // the registry serves the broken image again
	stepRoomBack                        // the cluster has room again
	stepWebhookBack                     // the admission webhook answers again
	stepPauseOnly                       // the operator pauses and leaves the pause standing
)

var heldStepKindNames = [...]string{"", "release the held revision", "image back", "room back", "webhook back", "pause"}

// heldStep is one step of a way out.
type heldStep struct {
	kind heldStepKind
	move scaleMove
}

func (s heldStep) String() string {
	if s.kind == stepMove {
		return s.move.String()
	}
	return heldStepKindNames[s.kind]
}

func moveStep(kind scaleMoveKind, side int, delta int32) heldStep {
	return heldStep{kind: stepMove, move: scaleMove{kind: kind, side: side, delta: delta}}
}

func plainStep(kind heldStepKind) heldStep { return heldStep{kind: kind} }

// heldOutcome is the end a way out owes.
type heldOutcome uint8

const (
	owesComplete  heldOutcome = iota // every side complete at its count
	owesHeldAgain                    // the schedule spent again, counted from the start: a release while the image is still broken
	owesHeld                         // the roll still held: no corrective step was taken
	owesPaused                       // the run ends paused: the operator did not resume
	owesFault                        // the fault still stands: no room, or the webhook still refusing
)

// heldSequence is one way out: its steps in order and the end it owes.
type heldSequence struct {
	steps []heldStep
	owes  heldOutcome
}

func (q heldSequence) String() string {
	parts := make([]string, 0, len(q.steps))
	for _, s := range q.steps {
		parts = append(parts, s.String())
	}
	return strings.Join(parts, " then ")
}

func wayOut(owes heldOutcome, steps ...heldStep) heldSequence {
	return heldSequence{steps: steps, owes: owes}
}

// joinSteps is one step list made of several, each copied.
func joinSteps(parts ...[]heldStep) []heldStep {
	var out []heldStep
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// heldPrelude is a move the operator or the world makes while the roll
// stands held, before any corrective step: the end it owes when nothing
// follows it, and the step that follows the corrective one (the resume
// of a pause).
type heldPrelude struct {
	steps []heldStep
	alone heldOutcome
	after []heldStep
}

// heldModel runs the ways out over one configuration of the scale world.
type heldModel struct {
	w    *scaleWorld
	full bool
	// entry is the way in under exploration.
	entry heldEntry
	// bound is the most ticks one play may take; budget the most ticks
	// one configuration may spend, the ways out left past it counted as
	// skipped so a slower machine reads the same first ways out.
	bound, budget int
	// releasedAt is, per side, when its Held record was removed by the
	// release step, so a record counted again can be told from the one
	// released.
	releasedAt map[*scaleSide]time.Time
	probes     int
	skipped    int
	runs       int
}

func newHeldModel(w *scaleWorld, full bool) *heldModel {
	budget := 6000
	if full {
		budget = 40000
	}
	return &heldModel{w: w, full: full, bound: scaleTickBound(full), budget: budget, releasedAt: map[*scaleSide]time.Time{}}
}

// heldSideIndex is the position in w.sides of the side the held roll
// pushes to the image no pod can pull.
func (m *heldModel) heldSideIndex() int {
	for i, s := range m.w.sides {
		if s == m.w.heldSide() {
			return i
		}
	}
	return 0
}

// otherSideIndex is the position of the pairing peer of the held side, or
// -1 on an engine-only service.
func (m *heldModel) otherSideIndex() int {
	if m.w.decode() == nil {
		return -1
	}
	return 1 - m.heldSideIndex()
}

// scaleOf is the operator's scale of a side by delta: through the anchor
// when a scaling policy sizes the decoder, which a direct write on the
// follower would not hold.
func (m *heldModel) scaleOf(side int, delta int32) heldStep {
	if m.w.policy != nil && side != 0 {
		return moveStep(moveAnchorScale, 0, delta)
	}
	return moveStep(moveScale, side, delta)
}

// partitionStep is the operator's change of the partition on the prefill
// side: cleared when one stands, set to two otherwise, and raised by one
// in full mode as a second step.
func (m *heldModel) partitionStep() []heldStep {
	if p := m.w.prefill().partition; p > 0 {
		out := []heldStep{moveStep(movePartition, 0, 0)}
		if m.full {
			out = append(out, moveStep(movePartition, 0, p+1))
		}
		return out
	}
	return []heldStep{moveStep(movePartition, 0, 2)}
}

// policyStep is the operator's change of the scaling policy: edited when
// one stands, added otherwise.
func (m *heldModel) policyStep() heldStep {
	if m.w.policy != nil {
		return moveStep(movePolicyEdit, 0, 0)
	}
	return moveStep(movePolicyAdd, 0, 0)
}

// lossSteps are the world's losses on a side: a pod of the first Instance
// a loss touches, and in full mode the node under it and, in a gang, a
// worker of it.
func (m *heldModel) lossSteps(side int) []heldStep {
	if side < 0 {
		return nil
	}
	indices := m.w.lossIndices(m.w.sides[side])
	if len(indices) == 0 {
		return nil
	}
	loss := func(kind scaleMoveKind) heldStep {
		return heldStep{kind: stepMove, move: scaleMove{kind: kind, side: side, index: indices[0]}}
	}
	out := []heldStep{loss(moveLosePod)}
	if m.full {
		out = append(out, loss(moveLoseNode))
		if m.w.cfg.shape.pods > 1 {
			out = append(out, loss(moveLoseMember))
		}
	}
	return out
}

// preludesAtHeld lists the moves made while the schedule is spent: a
// scale of the held side each way, a pause, a partition change, a change
// of the standing policy, a loss on the held side, a promoted canary; in
// full mode a policy added too, a scale of the other side and of both,
// the ratio rule changed, the policy removed and the losses of the other
// side.
func (m *heldModel) preludesAtHeld() []heldPrelude {
	held, other := m.heldSideIndex(), m.otherSideIndex()
	resume := []heldStep{moveStep(moveResume, 0, 0)}
	out := []heldPrelude{
		{steps: []heldStep{m.scaleOf(held, 1)}, alone: owesHeld},
		{steps: []heldStep{m.scaleOf(held, -1)}, alone: owesHeld},
		{steps: []heldStep{plainStep(stepPauseOnly)}, alone: owesPaused, after: resume},
		{steps: m.partitionStep(), alone: owesHeld},
	}
	if m.full || m.w.policy != nil {
		out = append(out, heldPrelude{steps: []heldStep{m.policyStep()}, alone: owesHeld})
	}
	for _, loss := range m.lossSteps(held) {
		out = append(out, heldPrelude{steps: []heldStep{loss}, alone: owesHeld})
	}
	if m.w.canaryStep >= 0 {
		out = append(out, heldPrelude{steps: []heldStep{moveStep(moveCanaryPromote, 0, 0)}, alone: owesHeld})
	}
	if !m.full || other < 0 {
		return out
	}
	step := m.w.stepOf(m.w.sides[held].h.replicas)
	out = append(out,
		heldPrelude{steps: []heldStep{m.scaleOf(other, 1)}, alone: owesHeld},
		heldPrelude{steps: []heldStep{m.scaleOf(other, -1)}, alone: owesHeld},
		heldPrelude{steps: []heldStep{m.scaleOf(held, step)}, alone: owesHeld},
		heldPrelude{steps: []heldStep{m.scaleOf(held, -m.w.sides[held].h.replicas/2)}, alone: owesHeld},
	)
	if m.w.policy == nil {
		out = append(out, heldPrelude{steps: []heldStep{moveStep(moveScaleBoth, 0, 1)}, alone: owesHeld})
	} else {
		out = append(out, heldPrelude{steps: []heldStep{moveStep(movePolicyRemove, 0, 0)}, alone: owesHeld})
	}
	ratio := moveRatioRuleAdd
	if m.w.maintainRatio {
		ratio = moveRatioRuleRemove
	}
	if m.w.canaryStep < 0 {
		out = append(out, heldPrelude{steps: []heldStep{moveStep(ratio, 0, 0)}, alone: owesHeld})
	}
	for _, loss := range m.lossSteps(other) {
		out = append(out, heldPrelude{steps: []heldStep{loss}, alone: owesHeld})
	}
	return out
}

// correctives are the steps that take a roll out of a spent schedule: a
// corrected push, a push back to version 1 and, for the image no pod can
// pull, the image back and the held revision released (in full mode the
// release before the image too). A crashing runner has no registry to
// come back: its correctives are the two pushes.
func (m *heldModel) correctives() [][]heldStep {
	out := [][]heldStep{
		{moveStep(movePush, 0, 0)},
		{moveStep(moveRollBack, 0, 0)},
	}
	if m.entry == entrySpentCrash {
		return out
	}
	out = append(out, []heldStep{plainStep(stepImageBack), plainStep(stepRelease)})
	if m.full {
		out = append(out, []heldStep{plainStep(stepRelease), plainStep(stepImageBack)})
	}
	return out
}

// spentSequences lists the ways out of a spent retry schedule: the release
// alone and the image back alone, every corrective alone, every prelude
// followed by the first corrective, and in full mode every prelude alone
// and before every corrective. In bounded mode a prelude alone is played
// for the pause only: the scale model plays the other moves alone at the
// held moment.
func (m *heldModel) spentSequences() []heldSequence {
	correctives := m.correctives()
	out := []heldSequence{wayOut(owesHeldAgain, plainStep(stepRelease))}
	if m.entry == entrySpentSchedule {
		out = append(out, wayOut(owesHeld, plainStep(stepImageBack)))
	}
	for _, c := range correctives {
		out = append(out, wayOut(owesComplete, c...))
	}
	for _, p := range m.preludesAtHeld() {
		if m.full || p.alone == owesPaused {
			out = append(out, wayOut(p.alone, joinSteps(p.steps, p.after)...))
		}
		for i, c := range correctives {
			if i > 0 && !m.full {
				break
			}
			out = append(out, wayOut(owesComplete, joinSteps(p.steps, c, p.after)...))
		}
	}
	return out
}

// pausedSequences lists the ways out of a pause: the resume alone and
// after a push, a push back or a scale; a push alone leaves the run
// paused. Full mode adds a scale-down, a partition change, a policy change
// and a loss before the resume, and a push after it.
func (m *heldModel) pausedSequences() []heldSequence {
	resume, push, back := moveStep(moveResume, 0, 0), moveStep(movePush, 0, 0), moveStep(moveRollBack, 0, 0)
	out := []heldSequence{
		wayOut(owesComplete, resume),
		wayOut(owesComplete, push, resume),
		wayOut(owesComplete, back, resume),
		wayOut(owesComplete, m.scaleOf(0, 1), resume),
		wayOut(owesPaused, push),
	}
	if !m.full {
		return out
	}
	out = append(out,
		wayOut(owesComplete, m.scaleOf(0, -1), resume),
		wayOut(owesComplete, joinSteps(m.partitionStep(), []heldStep{resume})...),
		wayOut(owesComplete, m.policyStep(), resume),
		wayOut(owesComplete, resume, push),
	)
	for _, loss := range m.lossSteps(0) {
		out = append(out, wayOut(owesComplete, loss, resume))
	}
	return out
}

// faultSequences lists the ways out of a standing fault (no room, or the
// webhook refusing): the fault's end alone and after a push or a push
// back; a push alone leaves the fault standing. Full mode adds a scale
// each way, a pause resumed after the fault ends, and a loss.
func (m *heldModel) faultSequences(end heldStepKind) []heldSequence {
	back, push, rollBack := plainStep(end), moveStep(movePush, 0, 0), moveStep(moveRollBack, 0, 0)
	out := []heldSequence{
		wayOut(owesComplete, back),
		wayOut(owesComplete, push, back),
		wayOut(owesComplete, rollBack, back),
		wayOut(owesFault, push),
	}
	if !m.full {
		return out
	}
	out = append(out,
		wayOut(owesComplete, m.scaleOf(0, 1), back),
		wayOut(owesComplete, m.scaleOf(0, -1), back),
		wayOut(owesComplete, plainStep(stepPauseOnly), back, moveStep(moveResume, 0, 0)),
	)
	for _, loss := range m.lossSteps(0) {
		out = append(out, wayOut(owesComplete, loss, back))
	}
	return out
}

// sequencesFrom lists the ways out tried from an entry.
func (m *heldModel) sequencesFrom(e heldEntry) []heldSequence {
	switch e {
	case entrySpentSchedule, entrySpentCrash:
		return m.spentSequences()
	case entryPaused:
		return m.pausedSequences()
	case entryNoRoom:
		return m.faultSequences(stepRoomBack)
	case entryWebhookDown:
		return m.faultSequences(stepWebhookBack)
	}
	return nil
}

// heldStart is one state an entry is laid on: a moment of the roll and
// the snapshot of the world at it.
type heldStart struct {
	moment scaleMoment
	snap   *scaleSnapshot
}

// pushCrash pushes a revision whose runner crashes on start on the held
// side and version 2 on the other; where the decoder is named to move
// first both sides get the crashing revision, as pushHeld does with the
// image no pod can pull.
func (m *heldModel) pushCrash() {
	w := m.w
	both := w.cfg.settings.firstSide == v1beta1.DecoderComponent
	for _, s := range w.sides {
		s.image = fixedImage
		if s == w.heldSide() || (both && s.comp == workloadtypes.ComponentEngine) {
			s.image = crashStartImage
		}
		w.render(s)
	}
	w.recordPlan()
	w.path = append(w.path, "push a revision whose runner crashes on start")
}

// captureCrashHeld plays the crashing push from idle and keeps the state
// where the held side's retry schedule is spent; nil when the bound
// passes first, which is counted as a class of its own.
func (m *heldModel) captureCrashHeld(idle *scaleSnapshot) *scaleSnapshot {
	w := m.w
	w.restore(idle)
	m.pushCrash()
	settled := w.playOut(m.bound)
	if !w.momentReached(scaleAtHeld) {
		w.note("held-not-reached", "the crashing push did not spend the held side's retry schedule within the bound: %s", w.picture())
		return nil
	}
	if !settled {
		w.note("entry-spent-crash-not-settled", "the crashing push spent the schedule and the world still moves: %s", w.picture())
	}
	return w.snapshot()
}

// startsFor lists the states an entry is laid on: the held roll's own
// state for a spent schedule; for the others, in bounded mode the
// rotating moment of the plain roll (the settling one, then the last,
// then the canary step when the roll never shows it), every moment in
// full mode.
func (m *heldModel) startsFor(e heldEntry, snaps map[scaleMoment]*scaleSnapshot) []heldStart {
	switch e {
	case entrySpentSchedule:
		return []heldStart{{moment: scaleAtHeld, snap: snaps[scaleAtHeld]}}
	case entrySpentCrash:
		return []heldStart{{moment: scaleAtHeld, snap: m.captureCrashHeld(snaps[scaleAtIdle])}}
	}
	moments := []scaleMoment{scaleAtRotating, scaleAtSettling, scaleAtLast, scaleAtCanaryStep}
	if m.full {
		moments = []scaleMoment{scaleAtSettling, scaleAtRotating, scaleAtDraining, scaleAtLast, scaleAtCanaryStep}
	}
	var out []heldStart
	for _, moment := range moments {
		if snaps[moment] == nil {
			continue
		}
		out = append(out, heldStart{moment: moment, snap: snaps[moment]})
		if !m.full {
			break
		}
	}
	return out
}

// reachEntry restores a start's snapshot and lays the entry on it: the
// held roll stands as captured; the pause, the missing room and the
// refusing webhook are laid on the plain roll and the world is played
// until it settles or the bound is reached. The entry's end is counted
// under its own class.
func (m *heldModel) reachEntry(e heldEntry, start heldStart) {
	w := m.w
	w.restore(start.snap)
	if e.spent() {
		return
	}
	w.path = append(w.path, "at "+start.moment.String())
	switch e {
	case entryPaused:
		w.setPaused(true)
	case entryNoRoom:
		for _, s := range w.sides {
			s.h.holdPlacement(heldExitsNoRoom)
		}
	case entryWebhookDown:
		for _, s := range w.sides {
			s.h.admissionDown = true
		}
	}
	w.path = append(w.path, e.String())
	class := "entry-" + e.String()
	if !w.playOut(m.bound) {
		class += "-not-settled"
	}
	w.note(class, "the %s entry at the %s moment: %s", e, start.moment, w.picture())
}

// applyStep makes one step of a way out on the world.
func (m *heldModel) applyStep(st heldStep) {
	w := m.w
	switch st.kind {
	case stepMove:
		w.apply(st.move)
		return
	case stepRelease:
		for _, s := range w.sides {
			if s.h.heldOn(s.h.target.Name) {
				m.releasedAt[s] = w.clk.Now()
				removeRetryBlock(s.h, s.h.target.Name)
			}
		}
	case stepImageBack:
		for _, s := range w.sides {
			s.h.badImageHeals = true
		}
	case stepRoomBack:
		for _, s := range w.sides {
			s.h.releasePlacement()
		}
	case stepWebhookBack:
		for _, s := range w.sides {
			s.h.admissionDown = false
		}
	case stepPauseOnly:
		w.setPaused(true)
	}
	w.path = append(w.path, st.String())
}

// play restores the entry, makes the steps of one way out with a tick
// between them, plays the world out and reads the end against what the
// way out owes.
func (m *heldModel) play(entry *scaleSnapshot, q heldSequence) {
	w := m.w
	if w.ticks >= m.budget {
		m.skipped++
		return
	}
	w.restore(entry)
	m.releasedAt = map[*scaleSide]time.Time{}
	for i, st := range q.steps {
		if i > 0 {
			w.tick()
		}
		m.applyStep(st)
	}
	m.probes++
	m.classify(q, w.playOut(m.bound))
}

// classify reads the end of a way out against what it owes.
func (m *heldModel) classify(q heldSequence, settled bool) {
	w := m.w
	switch q.owes {
	case owesFault:
		w.note("fault-still-standing", "the fault stands and the roll waits on it: %s", w.picture())
		return
	case owesHeld, owesPaused:
		w.classifyEnd(settled)
		return
	}
	if !settled {
		w.note("did-not-settle", "the world kept changing to the end of the bound after %s: %s", q, w.picture())
		return
	}
	if w.complete() {
		w.note("complete", "the roll ended after %s", q)
		return
	}
	if q.owes == owesHeldAgain {
		m.classifyHeldAgain()
		return
	}
	m.classifyLeftHeld(q)
}

// anyHeld reports a side whose target's retry schedule is spent.
func (m *heldModel) anyHeld() bool {
	for _, s := range m.w.sides {
		if s.h.heldOn(s.h.target.Name) {
			return true
		}
	}
	return false
}

// classifyHeldAgain reads the end of a release made while the image is
// still broken: a released side must have counted a fresh attempt, and
// the roll then holds on the schedule spent again.
func (m *heldModel) classifyHeldAgain() {
	w := m.w
	fresh := false
	for s, at := range m.releasedAt {
		b := s.h.findBlock(s.h.target.Name)
		if b != nil && b.FirstFailureAt != nil && !b.FirstFailureAt.Time.Before(at) {
			fresh = true
		}
	}
	switch {
	case !fresh:
		w.note("release-admits-no-attempt", "the release of the held revision admitted no fresh attempt: %s", w.picture())
	case m.anyHeld():
		w.note("held-again-after-release", "the released schedule was counted again and is spent: %s", w.picture())
	default:
		w.classifyEnd(true)
	}
}

// classifyLeftHeld reads the end of a way out that owed a complete roll
// and left an unfinished one: a roll still held is the way out leaving it
// so; a side still paused is a resume not taken; a roll waiting on an
// Instance the partition holds with a failed attempt toward the target is
// a known picture; every other picture is the scale model's reading of an
// unfinished roll at rest.
func (m *heldModel) classifyLeftHeld(q heldSequence) {
	w := m.w
	if m.anyHeld() {
		w.note("held-after-the-way-out", "%s left the roll held: %s", q, w.picture())
		return
	}
	for _, s := range w.sides {
		if s.paused {
			w.note("paused-after-the-way-out", "%s left a side paused: %s", q, w.picture())
			return
		}
	}
	if class := m.heldFailedAttemptClass(); class != "" {
		w.note(class, "%s left the roll waiting on an Instance the partition holds with a failed attempt toward the target: %s", q, w.picture())
		return
	}
	w.classifyEnd(true)
}

// heldFailedAttemptClass reads the picture of a roll whose every unfinished
// side waits on Instances the partition holds with a failed attempt toward
// the target, named by the side's hold (the RetryBlock gate with the
// partition in its reason). Empty for any other picture.
func (m *heldModel) heldFailedAttemptClass() string {
	w := m.w
	class := ""
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		hold := s.h.hold
		if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || !strings.Contains(hold.Reason, "which the partition of") {
			return ""
		}
		class = knownHeldFailedAttemptNamed
	}
	return class
}

// correctiveFor is the step that ends an entry in a random run: one of
// the correctives for a spent schedule, the resume for a pause, the
// fault's end otherwise.
func (m *heldModel) correctiveFor(e heldEntry, rng *rand.Rand) []heldStep {
	switch e {
	case entrySpentSchedule, entrySpentCrash:
		correctives := m.correctives()
		return correctives[rng.Intn(len(correctives))]
	case entryPaused:
		return []heldStep{moveStep(moveResume, 0, 0)}
	case entryNoRoom:
		return []heldStep{plainStep(stepRoomBack)}
	}
	return []heldStep{plainStep(stepWebhookBack)}
}

// randomRuns plays, from an entry, one or two moves drawn at random from
// the scale model's held-moment moves, then the entry's corrective step,
// under a fixed seed; every such run owes a complete roll. The moves are
// drawn one at a time on the world as it stands after the one before, so
// a move always fits the state it lands on (a policy edit follows no
// policy removal), and the recorded steps are then replayed from the
// entry.
func (m *heldModel) randomRuns(entry *scaleSnapshot, e heldEntry, seed int64) {
	w := m.w
	if w.decode() == nil {
		return
	}
	runs := 1
	if m.full {
		runs = 8
	}
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		w.restore(entry)
		var steps []heldStep
		for k := 1 + rng.Intn(2); k > 0; k-- {
			mv, ok := m.drawMove(rng)
			if !ok {
				continue
			}
			step := heldStep{kind: stepMove, move: mv}
			steps = append(steps, step)
			m.applyStep(step)
			w.tick()
		}
		steps = append(steps, m.correctiveFor(e, rng)...)
		m.runs++
		m.play(entry, wayOut(owesComplete, steps...))
	}
}

// drawMove draws one of the scale model's held-moment moves that fits the
// world as it stands: the list names the policy moves from the
// configuration's setting, so a policy is edited or removed only while
// one stands and added only while none does. False when eight draws fit
// nothing.
func (m *heldModel) drawMove(rng *rand.Rand) (scaleMove, bool) {
	moves := m.w.allMoves(scaleAtHeld)
	for try := 0; try < 8; try++ {
		mv := moves[rng.Intn(len(moves))]
		switch mv.kind {
		case movePolicyEdit, movePolicyRemove:
			if m.w.policy == nil {
				continue
			}
		case movePolicyAdd:
			if m.w.policy != nil {
				continue
			}
		}
		return mv, true
	}
	return scaleMove{}, false
}

// explore runs one configuration: the plain roll with its moments kept
// and the held roll, then every entry at its moments with every way out
// played from it, then the random runs.
func (m *heldModel) explore(seed int64) {
	w := m.w
	w.reachIdle()
	snaps := w.captureMoments(m.bound)
	for _, e := range heldEntries {
		m.entry = e
		for _, start := range m.startsFor(e, snaps) {
			if start.snap == nil {
				continue
			}
			m.reachEntry(e, start)
			entry := w.snapshot()
			for _, q := range m.sequencesFrom(e) {
				m.play(entry, q)
			}
			m.randomRuns(entry, e, seed)
		}
	}
}

// The known picture of this model: reported, not failed, until a change
// of behaviour removes its entry and the lock test that holds it.
const knownHeldFailedAttemptNamed = "known-held-failed-attempt-named-by-the-hold"

// knownHeldExitClasses are the finding classes this model shows on the
// current engine, each with the picture behind it.
var knownHeldExitClasses = map[string]string{
	knownHeldFailedAttemptNamed: "an Instance whose attempt toward the target failed under the spent schedule is held by a partition after the release (a canary step's partition raised by a scale-up, or the operator's) and the roll never retries it while the partition holds it; the hold names the Instance and the two ways out, lowering the partition (the canary's next step does) or pushing another revision (held by TestHeldExits_ACanaryStepRaisedByAScaleUpHoldsTheFailedInstanceUntilThePromote and TestHeldExits_APartitionSetAtHeldNamesTheFailedInstancesItHoldsAfterTheRelease)",
}

// heldExitsExpected reports an end the engine owes, counted and not
// failed: the roll complete, held with no corrective step taken, paused
// with the pause standing, held again after a release of a revision still
// broken, waiting on a fault still standing, or an entry's own end once
// the world settled. An entry whose world never settles is not owed.
func heldExitsExpected(class string) bool {
	switch class {
	case "complete", "held", "ends-paused", "held-again-after-release", "fault-still-standing":
		return true
	}
	return strings.HasPrefix(class, "entry-") && !strings.HasSuffix(class, "-not-settled")
}

// TestHeldExitsExpected_AnEntryThatNeverSettlesIsNotOwed holds the
// reader's own rule: an entry's end is owed only once the world settled.
func TestHeldExitsExpected_AnEntryThatNeverSettlesIsNotOwed(t *testing.T) {
	for class, want := range map[string]bool{
		"entry-paused": true, "entry-no-room": true, "held": true,
		"entry-paused-not-settled": false, "entry-spent-crash-not-settled": false,
	} {
		if got := heldExitsExpected(class); got != want {
			t.Errorf("heldExitsExpected(%q) = %t, want %t", class, got, want)
		}
	}
}

// heldResult is what one configuration's exploration found.
type heldResult struct {
	cfg                                                     scaleConfig
	states, ticks, passes, gateCalls, probes, skipped, runs int
	counts                                                  map[string]int
	findings                                                map[string]scaleFinding
	took                                                    time.Duration
}

// heldExitsExplore runs the model over every configuration, one subtest
// per configuration in parallel, and reports every class, failing on the
// classes that are neither owed ends nor known.
func heldExitsExplore(t *testing.T) {
	t.Helper()
	full := os.Getenv(heldExitsFullEnv) == "full"
	only := os.Getenv(heldExitsOnlyEnv)
	start := time.Now()
	var configs []scaleConfig
	for _, cfg := range scaleConfigs(full) {
		if only == "" || strings.Contains(cfg.String(), only) {
			configs = append(configs, cfg)
		}
	}
	results := make([]heldResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				w := newScaleWorld(t, cfg)
				m := newHeldModel(w, full)
				m.explore(int64(i + 1))
				results[i] = heldResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, gateCalls: w.gateCalls,
					probes: m.probes, skipped: m.skipped, runs: m.runs, counts: w.counts, findings: w.findings, took: time.Since(began)}
			})
		}
	})
	heldExitsReport(t, configs, results, time.Since(start))
}

// heldExitsReport prints every configuration's counts and every class with
// its examples, and fails the classes the engine does not owe.
func heldExitsReport(t *testing.T, configs []scaleConfig, results []heldResult, took time.Duration) {
	t.Helper()
	totals, configurations := map[string]int{}, map[string]int{}
	examples := map[string][]scaleExample{}
	var states, ticks, passes, gateCalls, probes, skipped, runs int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		passes += res.passes
		gateCalls += res.gateCalls
		probes += res.probes
		skipped += res.skipped
		runs += res.runs
		var parts []string
		for class, c := range res.counts {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d ways out (%d skipped past the tick budget), %d random runs, %s: %s",
			n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.runs, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 6 {
				examples[class] = append(examples[class], scaleExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d gate questions, %d ways out (%d skipped past the tick budget), %d random runs, %s",
		len(configs), states, ticks, passes, gateCalls, probes, skipped, runs, took.Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals[class], configurations[class])
		if heldExitsExpected(class) {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		if known := knownHeldExitClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		if known := knownScaleFindingClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
	}
}

// TestHeldExits_EveryWayOutEndsTheRoll explores every configuration: a
// roll held by a spent retry schedule, a pause, a cluster with no room or
// a refusing webhook, and every way out of it the operator or the world
// has, ends complete at every side's count, or in the end the engine owes
// (held again after a release of a revision still broken, held with no
// corrective step taken, paused with the pause standing, waiting on a
// fault still standing), within its budgets.
func TestHeldExits_EveryWayOutEndsTheRoll(t *testing.T) {
	heldExitsExplore(t)
}

// heldWorldAt builds a configuration's world, pushes the decoder's image no
// pod can pull and plays the roll until the decoder's retry schedule is
// spent, failing the test when it never is.
func heldWorldAt(t *testing.T, cfg scaleConfig) (*scaleWorld, *heldModel) {
	t.Helper()
	w := newScaleWorld(t, cfg)
	m := newHeldModel(w, false)
	w.reachIdle()
	w.pushHeld()
	if !w.playOut(m.bound) || !w.momentReached(scaleAtHeld) {
		t.Fatalf("the held side's retry schedule was not spent: %s", w.picture())
	}
	return w, m
}

// heldFailedRows lists a side's Failed rows the partition holds, with the
// pods each has, one line per row.
func heldFailedRows(w *scaleWorld, s *scaleSide) []string {
	held := w.heldIndices(s)
	byIndex := w.livePodsByIndex(s)
	var out []string
	for _, r := range w.rows(s) {
		if r.Phase != workloadtypes.InstancePhaseFailed || !held[r.Index] {
			continue
		}
		var pods []string
		for _, pod := range byIndex[r.Index] {
			pods = append(pods, fmt.Sprintf("%s on %s %s ready=%t", pod.Name, scaleImageShort(pod.Spec.Containers[0].Image), pod.Status.Phase, podConditionTrue(pod, corev1.PodReady)))
		}
		step := "no operation"
		if r.Operation != nil {
			step = fmt.Sprintf("%s/%s toward %s waiting %q", r.Operation.Type, r.Operation.Step, w.short(s, r.Operation.TargetRevision), r.Operation.Waiting)
		}
		out = append(out, fmt.Sprintf("Instance %d: %s on %s, target %s, %s, pods [%s]", r.Index, r.Phase, w.short(s, r.RunningRevision), w.short(s, r.TargetRevision), step, strings.Join(pods, "; ")))
	}
	return out
}

// TestHeldExits_APartitionSetAtHeldNamesTheFailedInstancesItHoldsAfterTheRelease:
// 15 prefill and 15 decode under RecreatePod at ten percent with keepRatio
// and the decoder first; both sides are pushed to an image no pod can pull
// until the decoder's retry schedule is spent. The operator sets a
// partition of 2 on the prefill side, the registry serves the image
// again, and the operator releases the held revision. Both sides roll; the
// partition holds the two lowest prefill Instances, whose recreate
// attempts had failed under the spent schedule: their old pods are gone,
// their rows read Failed with the attempt stopped and kept on the row, and nothing serves on
// them. The prefill side must name them in its hold with the two ways
// out, and clearing the partition must end the roll.
func TestHeldExits_APartitionSetAtHeldNamesTheFailedInstancesItHoldsAfterTheRelease(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := scaleConfig{shape: scaleShape{15, 15, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent}}
	w, m := heldWorldAt(t, cfg)
	for _, st := range []heldStep{moveStep(movePartition, 0, 2), plainStep(stepImageBack), plainStep(stepRelease)} {
		m.applyStep(st)
		w.tick()
	}
	if !w.playOut(m.bound) {
		t.Fatalf("the world did not settle after the release: %s", w.picture())
	}
	prefill := w.prefill()
	rows := heldFailedRows(w, prefill)
	t.Logf("after the release: %s\n  %s", w.picture(), strings.Join(rows, "\n  "))
	if w.complete() || w.sideComplete(prefill) {
		t.Fatalf("the picture moved: the prefill side ended complete under the partition; retire this lock: %s", w.picture())
	}
	if len(rows) == 0 {
		t.Fatalf("the picture moved: no held prefill Instance reads Failed; retire this lock: %s", w.picture())
	}
	hold := prefill.h.hold
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || !strings.Contains(hold.Reason, "Instances 0, 1") ||
		!strings.Contains(hold.Reason, "partition of 2") || !strings.Contains(hold.Reason, "lower the partition") {
		t.Fatalf("the prefill side must name the two held Instances, the partition and the ways out; got %v", hold)
	}
	m.applyStep(moveStep(movePartition, 0, 0))
	if !w.playOut(m.bound) || !w.complete() {
		t.Fatalf("clearing the partition must end the roll: %s", w.picture())
	}
	t.Logf("clearing the partition ends the roll: %s", w.picture())
}

// TestHeldExits_ACanaryStepRaisedByAScaleUpHoldsTheFailedInstanceUntilThePromote
// holds the picture the model found. 20 prefill and 10 decode, the prefill
// under RecreatePod and the decoder under SurgeThenDrain at ten percent,
// rolled as a canary unit stepping 25 then 100 percent; the decoder is
// pushed to an image no pod can pull until its retry schedule is spent.
// The operator scales the decoder to 11, the registry serves the image
// again, and the operator releases the held revision. The step's partition
// now holds 8 of 11, Instance 7 among them, whose replacement had failed
// under the spent schedule; the decoder rolls 3 and then holds, naming
// Instance 7, the partition and the two ways out. Promoting the canary
// lowers the partition and ends the roll. When the step retries the held
// Instance on its own, this test fails and the known class goes with it.
func TestHeldExits_ACanaryStepRaisedByAScaleUpHoldsTheFailedInstanceUntilThePromote(t *testing.T) {
	cfg := scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod, decode: workloadtypes.UpdateStrategySurgeThenDrain, canary: true}}
	w, m := heldWorldAt(t, cfg)
	for _, st := range []heldStep{moveStep(moveScale, 1, 1), plainStep(stepImageBack), plainStep(stepRelease)} {
		m.applyStep(st)
		w.tick()
	}
	if !w.playOut(m.bound) {
		t.Fatalf("the world did not settle after the release: %s", w.picture())
	}
	decode := w.decode()
	rows := heldFailedRows(w, decode)
	t.Logf("after the release: %s\n  %s", w.picture(), strings.Join(rows, "\n  "))
	if w.complete() {
		t.Fatalf("the picture moved: the roll ended at the step; remove the known class and this lock: %s", w.picture())
	}
	hold := decode.h.hold
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || !strings.Contains(hold.Reason, "which the partition of") {
		t.Fatalf("the picture moved: the decoder's hold reads %v, not the held Instance with its failed replacement; remove the known class and this lock", hold)
	}
	m.applyStep(moveStep(moveCanaryPromote, 0, 0))
	if !w.playOut(m.bound) || !w.complete() {
		t.Fatalf("promoting the canary must end the roll: %s", w.picture())
	}
	t.Logf("promoting the canary ends the roll: %s", w.picture())
}

// Starting work when a crash and another request reach the same pass.

// These tests make a pod crash in the same pass as another start. The revision must wait until its retry time
// and reach Held when it spends its attempts. OME_RETRY_DUE_HUNT=full explores more configurations.

// Both moves crash a serving runner alongside a second event. countBesideMove first waits for a retry to finish rebuilding its pods.
const (
	crashBesideMove = "crash-beside"
	countBesideMove = "count-beside"
)

// These events can share a pass with a crash.
const (
	besideNothing        = "nothing"
	besideSecondCrash    = "second-crash"
	besideScaleUp        = "resize:+1"
	besideScaleDown      = "resize:-1"
	besidePartitionClear = "partition:clear"
	besidePartitionOne   = "partition:1"
	besidePush           = "push:v2"
	besidePause          = "pause"
	besideResume         = "resume"
)

var besideEvents = []string{besideNothing, besideSecondCrash, besideScaleUp, besideScaleDown, besidePartitionClear, besidePartitionOne, besidePush, besidePause, besideResume}

// newRetryDueWorld is the crash-loop world with this file's moves.
func newRetryDueWorld(t *testing.T, cfg crashLoopConfig) *crashLoopWorld {
	t.Helper()
	w := newCrashLoopWorld(t, cfg)
	w.moreMoves = w.crashBesideMoves
	w.playMore = w.playCrashBeside
	return w
}

// servingOnCrashRevision lists the Instances below the spec's replicas
// that serve whole on the crashing revision with nothing open, lowest
// first.
func (w *crashLoopWorld) servingOnCrashRevision(n *crashNode, h *recoveryHarness) []int32 {
	var out []int32
	for _, s := range h.irStatuses() {
		if s.Index < h.replicas && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == n.mem.crashRev && w.servingSet(h, s.Index) {
			out = append(out, s.Index)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// crashBesideMoves pairs the death of a serving runner with another change in the same pass.
func (w *crashLoopWorld) crashBesideMoves(n *crashNode, h *recoveryHarness, all bool) []repairMove {
	block := h.findBlock(n.mem.crashRev)
	if n.mem.crashRev == "" || block == nil {
		return nil
	}
	serving := w.servingOnCrashRevision(n, h)
	var out []repairMove
	for _, event := range besideEvents {
		if !besideEventApplies(event, h, len(serving), all) {
			continue
		}
		if len(serving) > 0 {
			out = append(out, repairMove{kind: crashBesideMove, arg: event, idx: serving[0]})
		}
		if block.State != workloadtypes.RetryBlockHeld && !h.desired.Paused && event != besideSecondCrash {
			out = append(out, repairMove{kind: countBesideMove, arg: event})
		}
	}
	return out
}

// Each event needs a live target. Only seeded runs pause and resume the rollout.
func besideEventApplies(event string, h *recoveryHarness, serving int, all bool) bool {
	switch event {
	case besideSecondCrash:
		return serving >= 2
	case besideScaleDown:
		return h.replicas > 1
	case besidePartitionClear:
		return partitionOf(h) > 0
	case besidePartitionOne:
		return partitionOf(h) == 0 && h.replicas >= 2
	case besidePush:
		return h.desired.PodSpec.Containers[0].Image != fixedImage
	case besidePause:
		return all && !h.desired.Paused
	case besideResume:
		return all && h.desired.Paused
	}
	return true
}

// playCrashBeside makes the runner exit on the kubelet's next report and applies the other change before OME runs.
func (w *crashLoopWorld) playCrashBeside(n *crashNode, h *recoveryHarness, mv repairMove) bool {
	w.t.Helper()
	idx := mv.idx
	switch mv.kind {
	case crashBesideMove:
	case countBesideMove:
		promoted, ok := w.runUntilAttemptPromoted(n, h)
		if !ok {
			return true
		}
		idx = promoted
	default:
		return false
	}
	w.exitServingRunner(h, idx)
	switch {
	case mv.arg == besideNothing:
	case mv.arg == besideSecondCrash:
		if serving := w.servingOnCrashRevision(n, h); len(serving) > 1 {
			w.exitServingRunner(h, serving[1])
		}
	case strings.HasPrefix(mv.arg, "push:"):
		w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(mv.arg, "push:")})
	case strings.HasPrefix(mv.arg, "resize:"):
		w.playRollMove(h, repairMove{kind: "resize", arg: strings.TrimPrefix(mv.arg, "resize:")})
	case strings.HasPrefix(mv.arg, "partition:"):
		w.playRollMove(h, repairMove{kind: "partition", arg: strings.TrimPrefix(mv.arg, "partition:")})
	default:
		w.playRollMove(h, repairMove{kind: mv.arg})
	}
	return true
}

// runUntilAttemptPromoted finds the Instance whose repair finished during an open retry.
// It stops if the retry record disappears, becomes Held or the model reaches its pass limit.
func (w *crashLoopWorld) runUntilAttemptPromoted(n *crashNode, h *recoveryHarness) (int32, bool) {
	w.t.Helper()
	prev := ""
	for i := 0; i < 8*w.settlePasses; i++ {
		before := len(h.events)
		w.fresh(n, h)
		block := h.findBlock(n.mem.crashRev)
		if block == nil || block.State == workloadtypes.RetryBlockHeld {
			return 0, false
		}
		if block.State == workloadtypes.RetryBlockRetryInProgress {
			for _, e := range h.events[before:] {
				if !strings.Contains(e, " "+string(workloadtypes.EventReasonRestartCompleted)+" ") {
					continue
				}
				for _, s := range h.irStatuses() {
					if s.RunningRevision == n.mem.crashRev && strings.Contains(e, " "+workloadtypes.InstanceKey(h.component, s.Index)+" ") {
						return s.Index, true
					}
				}
			}
		}
		key := w.stableKey(h)
		if key == prev {
			timers := w.timers(h)
			if len(timers) == 0 {
				return 0, false
			}
			stepPast(h, timers[0].at)
		}
		prev = key
	}
	return 0, false
}

// exitServingRunner stops the single pod or the gang leader on the kubelet's next report.
func (w *crashLoopWorld) exitServingRunner(h *recoveryHarness, idx int32) {
	runner := ""
	if w.cfg.repair.shape.pods > 1 {
		runner = workloadtypes.RunnerLeader
	}
	if pod := w.podFor(h, idx, runner); pod != nil && containerRunning(pod) {
		h.killRunnerOnce(pod)
	}
}

// retryDueConfigs covers both update strategies, restart policies and schedules. Some gangs wait an extra pass for their worker.
func retryDueConfigs(full bool) []crashLoopConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	short := repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}
	recreate, none := v1beta1.InstanceRestartPolicyRecreateInstance, v1beta1.InstanceRestartPolicyNone
	recreatePod, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	cfg := func(shape repairShape, policy v1beta1.InstanceRestartPolicy, knobs repairKnobs, strategy workloadtypes.UpdateStrategyType, tag string, late bool, partition int32) crashLoopConfig {
		return crashLoopConfig{repair: repairConfig{shape: shape, policy: policy, knobs: knobs, story: storyPushCrashLoop, strategy: strategy, partition: partition}, tag: tag, lateWorker: late}
	}
	out := []crashLoopConfig{
		cfg(repairShape{2, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 1}, none, chart, recreatePod, crashTagFlaps, false, 0),
		cfg(repairShape{3, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 1),
		cfg(repairShape{4, 1}, recreate, short, surge, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 2}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 2}, recreate, chart, recreatePod, crashTagStaysDown, true, 0),
		cfg(repairShape{2, 2}, none, chart, surge, crashTagFlaps, true, 0),
		cfg(repairShape{3, 2}, recreate, short, recreatePod, crashTagFlaps, true, 1),
		cfg(repairShape{2, 4}, recreate, chart, surge, crashTagStaysDown, true, 0),
		cfg(repairShape{3, 1}, none, short, recreatePod, crashTagAtStart, false, 0),
		cfg(repairShape{4, 1}, recreate, chart, surge, crashTagAtStart, false, 1),
		cfg(repairShape{2, 8}, recreate, chart, recreatePod, crashTagStaysDown, true, 0),
		cfg(repairShape{1, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{1, 2}, none, chart, recreatePod, crashTagFlaps, true, 0),
	}
	if !full {
		return out
	}
	shapes := []repairShape{{4, 1}, {8, 1}, {12, 1}, {3, 2}, {4, 2}, {4, 4}, {2, 8}, {3, 3}, {6, 1}, {5, 2}}
	rng := rand.New(rand.NewSource(20261111))
	for k := 0; k < 36; k++ {
		shape := shapes[rng.Intn(len(shapes))]
		policy := recreate
		if rng.Intn(2) == 0 {
			policy = none
		}
		knobs := chart
		if rng.Intn(3) == 0 {
			knobs = short
		}
		strategy := recreatePod
		if rng.Intn(2) == 0 {
			strategy = surge
		}
		tag := crashTags[rng.Intn(len(crashTags))]
		if policy == none && tag == crashTagStaysDown {
			tag = crashTagFlaps
		}
		partition := int32(0)
		if shape.instances > 2 && rng.Intn(2) == 0 {
			partition = 1
		}
		out = append(out, cfg(shape, policy, knobs, strategy, tag, shape.pods > 1 && rng.Intn(2) == 0, partition))
	}
	return out
}

// retryDueLockConfig uses the chart's retry schedule for a runner that stays down.
func retryDueLockConfig(instances, pods int32, policy v1beta1.InstanceRestartPolicy) crashLoopConfig {
	return crashLoopConfig{repair: repairConfig{shape: repairShape{instances, pods}, policy: policy, knobs: repairKnobs{deadlines: "chart", tries: 3},
		story: storyPushCrashLoop, strategy: workloadtypes.UpdateStrategyRecreatePod}, tag: crashTagStaysDown}
}

// runUntilRecord runs fresh passes until the crashing revision has a
// record.
func (w *crashLoopWorld) runUntilRecord(n *crashNode, h *recoveryHarness) *workloadtypes.RetryBlock {
	w.t.Helper()
	return w.runUntilRecordReads(n, h, "present", func(block *workloadtypes.RetryBlock) bool { return block != nil })
}

// runUntilRecordReads advances one pass at a time so a serving pod can crash inside its revision's crash window.
func (w *crashLoopWorld) runUntilRecordReads(n *crashNode, h *recoveryHarness, what string, want func(*workloadtypes.RetryBlock) bool) *workloadtypes.RetryBlock {
	w.t.Helper()
	for i := 0; i < 8*w.settlePasses; i++ {
		w.fresh(n, h)
		if block := h.findBlock(n.mem.crashRev); want(block) {
			return block
		}
	}
	w.t.Fatalf("[%s] the crashing revision's record never read %s; picture:\n%s", w.cfg, what, w.picture(h))
	return nil
}

// When a scale-up and a crash share a pass, the new Instance starts and the revision keeps its retry time.
func TestRetryBlockDue_AScaleUpBesideACountLeavesTheRecordWaiting(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(1, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(1, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			w.runUntilRecord(n, h)
			if !w.playCrashBeside(n, h, repairMove{kind: countBesideMove, arg: besideScaleUp}) {
				t.Fatalf("the count-beside move was not played")
			}
			w.fresh(n, h)
			block := h.findBlock(n.mem.crashRev)
			if block == nil || block.State != workloadtypes.RetryBlockBackoff || block.NextRetryAt == nil || !h.clk.Now().Before(block.NextRetryAt.Time) {
				t.Fatalf("the pass after the scale must leave the record in backoff with its retry time ahead; record %+v; picture:\n%s", block, w.picture(h))
			}
			if created := h.instance(1); created == nil || !w.crashSetBuilt(n, h, 1, created.Incarnation) {
				t.Fatalf("the scale should create Instance 1's set on the crashing revision. Got:\n%s", w.picture(h))
			}
			t.Logf("the record waits in backoff (%d attempts, %s to its retry time) while Instance 1 is started on the crashing revision", block.AttemptsStarted, block.NextRetryAt.Sub(h.clk.Now()).Round(time.Second))
			requireHeldAfterTheSchedule(t, w, n, h, cfg.repair.knobs.tries)
		})
	}
}

// A repair admitted before another Instance fails can build its set while the revision waits for the next retry.
func TestRetryBlockDue_ARepairTheRecordAdmittedBuildsItsSetWhileTheRecordWaits(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(2, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			w.runUntilRecord(n, h)
			crashed, ok := w.runUntilAttemptPromoted(n, h)
			if !ok {
				t.Fatal("the retry did not finish rebuilding an Instance")
			}
			w.exitServingRunner(h, crashed)
			w.fresh(n, h)
			block := h.findBlock(n.mem.crashRev)
			opened := int32(-1)
			for _, s := range h.irStatuses() {
				if s.Index != crashed && s.Phase == workloadtypes.InstancePhaseRestarting && s.Index < h.replicas {
					opened = s.Index
				}
			}
			if block == nil || block.State != workloadtypes.RetryBlockBackoff || opened < 0 {
				t.Fatalf("the pass that counted the attempt's set must leave the record in backoff and the other Instance's repair open; record %+v; picture:\n%s", block, w.picture(h))
			}
			set, built := h.instance(opened).Incarnation, false
			for i := 0; i < w.settlePasses && !built; i++ {
				w.fresh(n, h)
				live := h.findBlock(n.mem.crashRev)
				built = live != nil && live.State == workloadtypes.RetryBlockBackoff && live.NextRetryAt != nil &&
					h.clk.Now().Before(live.NextRetryAt.Time) && w.crashSetBuilt(n, h, opened, set)
			}
			if !built {
				t.Fatalf("the repair the record admitted builds its set while the record waits; picture:\n%s", w.picture(h))
			}
			t.Logf("Instance %d got set %d while the record waits in backoff (%d attempts)", opened, set, block.AttemptsStarted)
			requireHeldAfterTheSchedule(t, w, n, h, cfg.repair.knobs.tries)
		})
	}
}

func (w *crashLoopWorld) crashSetBuilt(n *crashNode, h *recoveryHarness, idx int32, set int64) bool {
	pods := h.podsOf(idx)
	if len(pods) != int(w.cfg.repair.shape.pods) || !h.atIncarnation(idx, set) {
		return false
	}
	hash := query.RevisionFromName(n.mem.crashRev).Hash()
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || pod.Labels[query.LabelRevisionHash] != hash {
			return false
		}
	}
	return true
}

// A partition keeps one Instance on the crashing revision while its sibling updates.
// Repairs on the old revision leave the retry count unchanged.
func TestRetryBlockDue_AnInstanceHeldOnACrashingOldVersionIsRebuiltOutsideTheSchedule(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(2, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			before := *w.runUntilRecord(n, h)
			w.setPartition(h, 1)
			w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
			rebuilt := w.rebuildsOnCrashRevision(n, h, 4)
			after := h.findBlock(n.mem.crashRev)
			if rebuilt < 4 {
				t.Fatalf("the held Instance is rebuilt again and again; it was rebuilt %d times; picture:\n%s", rebuilt, w.picture(h))
			}
			if after != nil && (after.State == workloadtypes.RetryBlockHeld || after.AttemptsStarted != before.AttemptsStarted) {
				t.Fatalf("the record stands still, or is removed with the target gone, while the held Instance is rebuilt; before %+v after %+v; picture:\n%s", before, after, w.picture(h))
			}
			record := "removed once the target moved on"
			if after != nil {
				record = fmt.Sprintf("at %s with %d attempts", after.State, after.AttemptsStarted)
			}
			t.Logf("the held Instance was rebuilt %d times while the record stayed %s", rebuilt, record)
		})
	}
}

// A new Instance can become Ready while a sibling rebuilds. Its success releases the revision's retry record.
// A later failure starts a new count.
func TestRetryBlockDue_AScaleUpDuringAnAttemptRestartsTheSchedule(t *testing.T) {
	cfg := retryDueLockConfig(1, 2, v1beta1.InstanceRestartPolicyNone)
	cfg.tag, cfg.lateWorker = crashTagFlaps, true
	w := newRetryDueWorld(t, cfg)
	n := w.start()
	h := w.prepare(w.restore(n.snap))
	w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
	w.runUntilRecord(n, h)
	if _, ok := w.runUntilAttemptPromoted(n, h); !ok {
		t.Fatalf("the first attempt's set was never promoted; picture:\n%s", w.picture(h))
	}
	before := *w.runUntilRecordReads(n, h, "a backoff after the first attempt's set died", func(block *workloadtypes.RetryBlock) bool {
		return block != nil && block.State == workloadtypes.RetryBlockBackoff && block.AttemptsStarted == 2
	})
	w.playRollMove(h, repairMove{kind: "resize", arg: "+1"})
	w.runUntilRecordReads(n, h, "released", func(block *workloadtypes.RetryBlock) bool { return block == nil })
	if !rowRebuildingOn(h.irStatuses(), h.replicas, n.mem.crashRev) {
		t.Fatalf("the record was released with no row being rebuilt on the crashing revision; picture:\n%s", w.picture(h))
	}
	after := w.runUntilRecord(n, h)
	if after.AttemptsStarted != 1 || after.FirstFailureAt == nil || before.FirstFailureAt == nil || !after.FirstFailureAt.After(before.FirstFailureAt.Time) {
		t.Fatalf("the next record starts the schedule over at attempt one; before %+v after %+v; picture:\n%s", before, after, w.picture(h))
	}
	// The new instance already has its first set when it releases the record.
	// A further set in backoff needs its own admission.
	idx := int32(1)
	pods := h.podsOf(idx)
	if len(pods) == 0 || after.State != workloadtypes.RetryBlockBackoff {
		t.Fatalf("need a surviving pod and the new wait, got %d pods and %s", len(pods), after.State)
	}
	extra := pods[0].DeepCopy()
	extra.Name += "-extra"
	extra.ResourceVersion, extra.UID = "", ""
	extra.Labels[query.LabelInstanceIncarnation] = fmt.Sprint(h.instance(idx).Incarnation + 1)
	if err := h.c.Create(h.ctx, extra); err != nil {
		t.Fatal(err)
	}
	previous := len(n.found)
	w.watchSets(n, h, h.irStatuses())
	rejected := false
	for _, f := range n.found[previous:] {
		rejected = rejected || f.class == classSetOutsideAttempt
	}
	if !rejected {
		t.Fatal("a new pod set without an admitted repair passed during the next retry wait")
	}
	t.Logf("the record with %d attempts started was released while Instance 0 was being rebuilt; the next record starts at attempt %d, %s later",
		before.AttemptsStarted, after.AttemptsStarted, after.FirstFailureAt.Sub(before.FirstFailureAt.Time).Round(time.Second))
}

// rebuildsOnCrashRevision counts new sets on Instances still running the crashing version.
// Advancing one pass at a time keeps each crash inside the crash window.
func (w *crashLoopWorld) rebuildsOnCrashRevision(n *crashNode, h *recoveryHarness, want int) int {
	w.t.Helper()
	rebuilt, last := 0, map[int32]int64{}
	for i := 0; i < 8*w.settlePasses && rebuilt < want; i++ {
		w.fresh(n, h)
		for _, s := range h.irStatuses() {
			if s.RunningRevision != n.mem.crashRev || s.Index >= h.replicas {
				continue
			}
			if seen, ok := last[s.Index]; ok && s.Incarnation > seen {
				rebuilt++
			}
			last[s.Index] = s.Incarnation
		}
	}
	return rebuilt
}

// The model checks the retry times and attempt counts through crashes, concurrent starts and operator edits.
func TestRetryBlockDue_AnAttemptOpensOnlyOnceItsRetryTimeHasPassed(t *testing.T) {
	t.Parallel()
	full := os.Getenv("OME_RETRY_DUE_HUNT") == "full"
	runCrashLoopHunt(t, keptConfigs(retryDueConfigs(full), os.Getenv("OME_RETRY_DUE_HUNT_ONLY")), crashHuntBoundsFor(full), newRetryDueWorld)
}

func TestRetryBlockDue_TheModelChecksEachConfiguredRolloutBudget(t *testing.T) {
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain} {
		t.Run(string(strategy), func(t *testing.T) {
			cfg := retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)
			cfg.repair.strategy = strategy
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			first := w.runUntilUpdateStarts(n, h)
			rows := h.irStatuses()
			n.found = nil
			w.watchBudget(n, h, rows)
			if len(n.found) != 0 {
				t.Fatalf("one admitted update exceeded the budget: %+v", n.found)
			}
			second := *first
			second.Index = 1 - first.Index
			for i := range rows {
				if rows[i].Index == second.Index {
					rows[i] = second
				}
			}
			w.watchBudget(n, h, rows)
			if len(n.found) != 1 || n.found[0].class != classOverBudget {
				t.Fatalf("the model accepted two %s starts under a limit of one: %+v", strategy, n.found)
			}
		})
	}
}

func (w *crashLoopWorld) runUntilUpdateStarts(n *crashNode, h *recoveryHarness) *workloadtypes.InstanceStatus {
	w.t.Helper()
	var first *workloadtypes.InstanceStatus
	for i := 0; i < w.settlePasses && first == nil; i++ {
		w.fresh(n, h)
		for _, s := range h.irStatuses() {
			if s.Phase == workloadtypes.InstancePhaseUpdating && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate {
				first = &s
			}
		}
	}
	if first == nil {
		w.t.Fatal("the controller did not open the update")
	}
	return first
}

// Changing the instance count during a rollout.

// This file drives the production engine of a prefill/decode service while
// the operator scales it beside an open roll: one workload.Reconcile loop
// per Component on the recovery harness's kubelet, scheduler and node
// models, the coordination gates wired between the Components the way the
// replica adapter wires them (EvaluateUpdateGate, EvaluatePlanGate,
// EvaluatePairingDrain), the follower count of a proportional scaling
// policy resolved by scaling.ResolveTargets, the ratio reference the
// service pass records (coordination.SnapshotOriginal) and the partition a
// canary step projects (canary.StepPartition). The plan's choice of which
// Instance a scale-down removes (BuildPlan) and the create pass's choice of
// the revision a scale-up Instance is built on are the engine's own.
//
// Every configuration (a reference shape, pods per Instance, a strategy
// per side at ten percent, with or without a ratio rule, keepRatio, a
// first side, a partition, a canary, a scaling policy, a router beside the
// pair) is rolled once from version 1 to version 2, and the moments of
// that roll are kept: idle, settling, rotating, draining, the last
// Instance, held on an image no pod can pull, a canary step. At each
// moment the operator's moves and the world's are tried one at a time
// (a scale of one side, both sides or the ratio, by one Instance, a step
// or half; the same through the anchor of a scaling policy; a partition
// set, raised, lowered or cleared; a policy added, edited or removed; the
// ratio rule added or removed; pause and resume; a roll back; a second
// push; a pod, a node or a gang member lost; the canary promoted), and the
// roll is then played to its end. Seeded random runs mix several moves
// into one roll.
//
// At every tick the model checks that each side holds no more attempts in
// flight than its own budget and the group's, and that under a ratio rule
// the two sides' new-version shares sit within the tolerance plus one step
// of each other. At every settled state (no change for three ticks) the
// roll must be complete, or paused, or stopped on a spent retry schedule;
// every side must carry the Instance count its spec asks for; no two gates
// may wait on each other; and a side that stands still must name a hold.
// OME_SCALE_ROLL_HUNT=full widens the configurations, the moves and the
// bounds; OME_SCALE_ROLL_HUNT_ONLY=<text> keeps the configurations whose
// name carries the text.

func (r scaleReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch out := obj.(type) {
	case *v1beta1.InferenceReplica:
		for _, s := range r.w.sides {
			if key.Namespace != recoveryNS || key.Name != s.h.irKey().Name {
				continue
			}
			ir, err := r.w.replicaOf(s)
			if err != nil {
				return err
			}
			ir.DeepCopyInto(out)
			return nil
		}
		return apierrors.NewNotFound(v1beta1.Resource("inferencereplicas"), key.Name)
	case *v1beta1.InferenceService:
		if key.Namespace == r.w.isvc.Namespace && key.Name == r.w.isvc.Name {
			r.w.isvc.DeepCopyInto(out)
			return nil
		}
		return apierrors.NewNotFound(v1beta1.Resource("inferenceservices"), key.Name)
	}
	var last error
	for _, s := range r.w.sides {
		err := s.h.c.Get(ctx, key, obj, opts...)
		if err == nil || !apierrors.IsNotFound(err) {
			return err
		}
		last = err
	}
	return last
}

func (r scaleReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch out := list.(type) {
	case *corev1.PodList:
		out.Items = nil
		for _, s := range r.w.sides {
			part := &corev1.PodList{}
			if err := s.h.c.List(ctx, part, opts...); err != nil {
				return err
			}
			out.Items = append(out.Items, part.Items...)
		}
		return nil
	case *appsv1.ControllerRevisionList:
		out.Items = nil
		for _, s := range r.w.sides {
			part := &appsv1.ControllerRevisionList{}
			if err := s.h.c.List(ctx, part, opts...); err != nil {
				return err
			}
			out.Items = append(out.Items, part.Items...)
		}
		return nil
	case *v1beta1.InferenceReplicaList:
		out.Items = nil
		for _, s := range r.w.sides {
			ir, err := r.w.replicaOf(s)
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return err
			}
			out.Items = append(out.Items, *ir)
		}
		return nil
	}
	return r.w.sides[0].h.c.List(ctx, list, opts...)
}

// replicaOf is a side's InferenceReplica as the service pass projects it
// and the status writer publishes it: the stored rows under the spec the
// side rolls on, with the counters, the revisions and the retry records
// the gates read.
func (w *scaleWorld) replicaOf(s *scaleSide) (*v1beta1.InferenceReplica, error) {
	if at, ok := w.cachedAt[s]; ok && at == w.consult {
		return w.replicas[s], nil
	}
	h := s.h
	ir := &v1beta1.InferenceReplica{}
	if err := h.c.Get(w.ctx, h.irKey(), ir); err != nil {
		return nil, err
	}
	ir.Spec.ParentRef = &v1beta1.ParentReference{Name: recoveryOwner}
	ir.Spec.Component = s.component()
	ir.Spec.Replicas = ptr.To(h.replicas)
	ir.Spec.Lifecycle = w.lifecycleSpec(s)
	ir.Spec.Runners = nil
	for _, r := range h.desired.Runners {
		ir.Spec.Runners = append(ir.Spec.Runners, v1beta1.Runner{Name: v1beta1.RunnerName(r.Name), Size: r.Size})
	}
	if h.desired.Pacing != nil && h.desired.Pacing.Partition != nil {
		ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(*h.desired.Pacing.Partition)}
	}
	if ir.Annotations == nil {
		ir.Annotations = map[string]string{}
	}
	ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(w.isvc.Generation, 10)
	ir.Generation, ir.Status.ObservedGeneration = 1, 1
	_, counters := h.publication()
	ir.Status.Replicas = counters.Replicas
	ir.Status.ReadyReplicas = counters.ReadyReplicas
	ir.Status.ServingReplicas = counters.ServingReplicas
	ir.Status.AvailableReplicas = counters.AvailableReplicas
	ir.Status.UpdatedReplicas = counters.UpdatedReplicas
	ir.Status.CurrentRevision = h.currentRevision
	ir.Status.UpdateRevision = h.target.Name
	ir.Status.RetryBlocks = nil
	for _, b := range h.blocks {
		ir.Status.RetryBlocks = append(ir.Status.RetryBlocks, v1beta1.RetryBlock{
			TargetRevision: b.TargetRevision, State: v1beta1.RetryBlockState(b.State), AttemptsStarted: b.AttemptsStarted,
			NextRetryAt: b.NextRetryAt, FirstFailureAt: b.FirstFailureAt, LastFailureAt: b.LastFailureAt, Reason: b.Reason,
		})
	}
	ready := metav1.ConditionFalse
	if w.sideComplete(s) {
		ready = metav1.ConditionTrue
	}
	ir.Status.Conditions = []metav1.Condition{{Type: scaleRollReadyType, Status: ready, Reason: "Observed", LastTransitionTime: metav1.NewTime(w.clk.Now())}}
	w.replicas[s], w.cachedAt[s] = ir, w.consult
	return ir, nil
}

// lifecycleSpec is a side's update strategy as the projector writes it on
// the replica.
func (w *scaleWorld) lifecycleSpec(s *scaleSide) *v1beta1.LifecycleSpec {
	strategy := s.h.lifecycle.UpdateStrategy
	out := &v1beta1.UpdateStrategy{Type: v1beta1convert.UpdateStrategyTypeFromWorkload(strategy.Type)}
	if strategy.RollingUpdate != nil {
		out.RollingUpdate = &v1beta1.RollingUpdate{
			MaxSurge:       strategy.RollingUpdate.MaxSurge,
			MaxUnavailable: strategy.RollingUpdate.MaxUnavailable,
			Partition:      strategy.RollingUpdate.Partition,
		}
	}
	return &v1beta1.LifecycleSpec{UpdateStrategy: out}
}

func TestScaleBesideARoll_TheHoldNamesEveryMissingInstance(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{3, 3, 1}, settings: scaleSettings{prefill: surge, decode: surge}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	side := w.prefill()
	w.setReplicas(side, 5)
	for _, tc := range []struct {
		reason string
		want   int
	}{
		{"Instance 3 waits as an empty slot until the roll resumes.", 1},
		{"Instances 3, 5 wait as empty slots until the roll resumes.", 1},
		{"Instances 3, 4 wait as empty slots until the roll resumes.", 0},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			side.h.hold = &workloadtypes.RolloutHold{Gate: workloadtypes.RolloutHoldGateHeld, Target: side.h.target.Name, Reason: tc.reason}
			w.belowCount[side] = 0
			clear(w.counts)
			for range 3 {
				w.checkScaleUpBuiltAtOnce()
			}
			if got := w.counts["scale-up-not-built-at-once"]; got != tc.want {
				t.Errorf("after three passes with slots 3 and 4 empty, the model found %d count errors, want %d", got, tc.want)
			}
		})
	}
}

// scaleExplore runs the scaling hunt over the configurations keep admits.
func scaleExplore(t *testing.T, keep func(scaleConfig) bool) {
	t.Helper()
	full, only := scaleHuntMode(scaleRollFullEnv, scaleRollOnlyEnv)
	runScaleHunt(t, scaleHunt{
		full:         full,
		runs:         scaleHuntRuns(full),
		configs:      keepScaleConfigs(scaleConfigs(full), keep, only),
		expectedEnds: scaleExpectedEnds,
		known:        knownScaleFindingClasses,
	})
}

// TestScaleBesideARoll_EveryMoveLeavesTheRollAWayOut explores every
// configuration: under every shape, strategy pair and setting, a scale, a
// partition change, a policy change, a pause, a roll back, a second push
// or a loss at any moment of a roll leaves a roll that finishes, holds on
// a spent retry schedule, or waits paused, with every side at its count,
// within its budgets, and with the version mix inside the ratio rule.
func TestScaleBesideARoll_EveryMoveLeavesTheRollAWayOut(t *testing.T) {
	scaleExplore(t, func(scaleConfig) bool { return true })
}

// Eight decoders exhaust their retries on a broken image. The ninth waits
// on the decoder's own retry record, which reports the failed attempts.
func TestScaleBesideARoll_AScaleUpOfAHeldSideLeavesAnEmptySlotTheHoldDoesNotName(t *testing.T) {
	cfg := scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod, decode: workloadtypes.UpdateStrategyRecreatePod}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.pushHeld()
	if !w.playOut(scaleTickBound(false)) || !w.momentReached(scaleAtHeld) {
		t.Fatalf("the decoder's retry schedule was not spent: %s", w.picture())
	}
	w.apply(scaleMove{kind: moveScale, side: 1, delta: 1})
	if !w.playOut(scaleTickBound(false)) {
		t.Fatalf("the world did not settle after the scale: %s", w.picture())
	}
	decode := w.decode()
	if rows := len(w.rows(decode)); rows != 8 {
		t.Fatalf("the picture moved: the decoder has %d Instances for 9 wanted; if the ninth now waits as a named slot, remove the known class and this lock: %s", rows, w.picture())
	}
	hold := decode.h.hold
	if hold == nil || strings.Contains(hold.Reason, "slot") {
		t.Fatalf("the picture moved: the decoder's hold reads %v; if it names the empty slot now, remove the known class and this lock", hold)
	}
	t.Logf("the ninth decoder Instance is not built while the revision is broken, and the hold reads: %s", hold.Reason)
}

// Three decoders try the broken image first. The fourth prefill Instance
// waits for the decoder's stop to clear and comes up on the corrected image.
func TestScaleBesideARoll_AScaleUpOfTheWaitingSideWaitsAsAnEmptySlotTheHoldNames(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{3, 3, 1}, settings: scaleSettings{prefill: surge, decode: surge, firstSide: v1beta1.DecoderComponent}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.pushHeld()
	if !w.playOut(scaleTickBound(false)) || !w.momentReached(scaleAtHeld) {
		t.Fatalf("the decoder's retry schedule was not spent: %s", w.picture())
	}
	prefill := w.prefill()
	attempts := func() int32 {
		if b := prefill.h.findBlock(prefill.h.target.Name); b != nil {
			return b.AttemptsStarted
		}
		return 0
	}
	attemptsBefore := attempts()
	w.apply(scaleMove{kind: moveScale, side: 0, delta: 1})
	if !w.playOut(scaleTickBound(false)) {
		t.Fatalf("the world did not settle after the scale: %s", w.picture())
	}
	if rows := len(w.rows(prefill)); rows != 3 || len(prefill.h.podsOf(3)) != 0 {
		t.Fatalf("the prefill side has %d rows and %d pods for Instance 3 during the stop", rows, len(prefill.h.podsOf(3)))
	}
	if serving := prefill.h.instancesServingOn(goodImage); serving != 3 {
		t.Fatalf("%d prefill Instances serve the original image during the stop, want 3", serving)
	}
	hold := prefill.h.hold
	if !slotsWaitOnTheHeldRoll(prefill) || !strings.Contains(hold.Reason, "Instance 3 waits as an empty slot") {
		t.Fatalf("the prefill hold reads %v, want the Held hold naming Instance 3 as an empty slot", hold)
	}
	if got := attempts(); got != attemptsBefore {
		t.Fatalf("the prefill retry record went from %d to %d attempt(s) while the slot waited", attemptsBefore, got)
	}
	w.push(fixedImage)
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the corrected push did not finish the roll with the fourth prefill Instance: %s", w.picture())
	}
	if serving := prefill.h.instancesServingOn(fixedImage); serving != 4 {
		t.Fatalf("%d prefill Instances serve the corrected image after release, want 4", serving)
	}
	t.Logf("the fourth prefill Instance waited as a named empty slot and was built by the corrected push: %s", w.picture())
}

// Doubling prefill capacity cannot open an update while the decoder's first
// batch is held. The existing prefills must keep serving the old version.
func TestScaleBesideARoll_PrefillScaleUpWaitsForAFailedDecoder(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.pushHeld()
	if !w.playOut(scaleTickBound(false)) || !w.momentReached(scaleAtHeld) {
		t.Fatalf("the decoder's retry schedule was not spent: %s", w.picture())
	}
	prefill := w.prefill()
	ask := func() (bool, string) {
		w.consult++
		allowed, _, reason := coordination.EvaluateUpdateGate(w.ctx, w.reader(), w.isvc, v1beta1.EngineComponent, prefill.h.revV1.Name, prefill.h.target, nil, w.defaults, surge, 0, 0)
		return allowed, reason
	}
	if allowed, reason := ask(); allowed {
		t.Fatalf("the step admits a prefill start beside the held decoder before the scale: %s", reason)
	}
	w.apply(scaleMove{kind: moveScale, side: 0, delta: 12})
	if allowed, reason := ask(); allowed || !strings.Contains(reason, "decoder") {
		t.Fatalf("fresh prefill after scaling from 12 to 24: allowed=%t, reason=%s", allowed, reason)
	}
	w.tick()
	if open := escalation.CurrentSurgeInFlight(w.rows(prefill)); open != 0 {
		t.Fatalf("%d prefill updates opened beside the held decoder, want 0: %s", open, w.picture())
	}
}

// TestScaleBesideARoll_ADecoderScaledToElevenOutrunsTheEngineUnderTheRatioRule
// holds the picture the model found: 20 prefill and 10 decode under
// RecreatePod at ten percent with maintainRatio at a tolerance of 20. The
// operator scales the decoder to 11 while the first batch is open. From
// then on each batch moves 2 of 20 on the prefill side and 2 of 11 on the
// decode side, the batch step pairs the batch numbers, and the lockstep
// is not asked for the members the step governs: the decoder finishes
// its roll while the prefill side stands at 10 of 20, 50 percent apart,
// with no hold on the way. When the step keeps the shares within the
// tolerance, this test fails, and the known class and this lock go with
// it.
func TestScaleBesideARoll_ADecoderScaledToElevenOutrunsTheEngineUnderTheRatioRule(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.push(fixedImage)
	for i := 0; i < 40 && !w.momentReached(scaleAtSettling); i++ {
		w.tick()
	}
	if !w.momentReached(scaleAtSettling) {
		t.Fatalf("the first batch did not open: %s", w.picture())
	}
	w.apply(scaleMove{kind: moveScale, side: 1, delta: 1})
	tolerance := float64(scaleRollTolerance) / 100
	widest, holds := 0.0, 0
	for i := 0; i < 80 && !w.complete(); i++ {
		w.tick()
		if hold := w.decode().h.hold; hold != nil && hold.Gate == workloadtypes.RolloutHoldGateRatio {
			holds++
		}
		if gap, _, ok := w.mixGap(tolerance, false); ok && gap > widest {
			widest = gap
		}
	}
	if widest <= tolerance+2.0/11+1e-9 {
		t.Fatalf("the picture moved: the two sides stayed within %.0f%% of each other after the scale; if the step now pairs the shares, remove the known class and this lock: %s", widest*100, w.picture())
	}
	t.Logf("after the scale the two sides' new-version shares drift %.0f%% apart with %d ratio holds on the decoder on the way: %s", widest*100, holds, w.picture())
}

// TestScaleBesideARoll_ANodeLossNamedForAnUnplacedInstanceTakesTheLowestPlacedInstancesNode
// holds the model's own rule for a node loss named for an Instance whose
// pods are not placed: the node lost is the one under the lowest Instance
// of the side with a placed pod, so the state a lost node leaves is the
// same on every run. Four prefill Instances each on a node of their own;
// the cluster runs out of room, Instance 0's pod is lost and its rebuilt
// pod waits unplaced; the loss named for Instance 0 takes Instance 1's node.
func TestScaleBesideARoll_ANodeLossNamedForAnUnplacedInstanceTakesTheLowestPlacedInstancesNode(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := scaleConfig{shape: scaleShape{4, 2, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}}
	w := newScaleWorld(t, cfg)
	prefill := w.prefill()
	prefill.h.addNodes(fmt.Sprintf("%s-node-%d", prefill.comp, len(prefill.h.nodeNames)))
	w.reachIdle()
	prefill.h.holdPlacement("no room")
	w.apply(scaleMove{kind: moveLosePod, side: 0, index: 0})
	var byIndex map[int32][]*corev1.Pod
	for i := 0; i < 10; i++ {
		w.tick()
		byIndex = w.livePodsByIndex(prefill)
		if len(byIndex[0]) > 0 && placedNode(byIndex[0]) == "" {
			break
		}
	}
	if len(byIndex[0]) == 0 || placedNode(byIndex[0]) != "" {
		t.Fatalf("Instance 0's rebuilt pod is not waiting unplaced: %s", w.picture())
	}
	nodeOf := map[int32]string{}
	for idx := int32(1); idx <= 3; idx++ {
		nodeOf[idx] = placedNode(byIndex[idx])
	}
	if nodeOf[1] == "" || nodeOf[1] == nodeOf[2] || nodeOf[1] == nodeOf[3] || nodeOf[2] == nodeOf[3] {
		t.Fatalf("the premise does not hold: Instances 1, 2 and 3 are not each on a node of their own: %v", nodeOf)
	}
	w.apply(scaleMove{kind: moveLoseNode, side: 0, index: 0})
	for idx := int32(1); idx <= 3; idx++ {
		want := corev1.ConditionTrue
		if idx == 1 {
			want = corev1.ConditionUnknown
		}
		if got := nodeReadyCondition(t, prefill, nodeOf[idx]); got != want {
			t.Errorf("after a node loss named for the unplaced Instance 0, the node under Instance %d reads Ready %s, want %s", idx, got, want)
		}
	}
}

// nodeReadyCondition reads a node's Ready condition from the side's cluster.
func nodeReadyCondition(t *testing.T, s *scaleSide, name string) corev1.ConditionStatus {
	t.Helper()
	node := &corev1.Node{}
	if err := s.h.c.Get(s.h.ctx, client.ObjectKey{Name: name}, node); err != nil {
		t.Fatalf("get node %s: %v", name, err)
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status
		}
	}
	return ""
}

func TestScaleBesideARoll_ScalingFromZeroWaitsForTheDecoder(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{3, 3, 1}, settings: scaleSettings{prefill: surge, decode: surge, firstSide: v1beta1.DecoderComponent}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.pushHeld()
	if !w.playOut(scaleTickBound(false)) || !w.momentReached(scaleAtHeld) {
		t.Fatal("the decoder did not exhaust its retries")
	}
	prefill := w.prefill()
	w.isvc.Spec.Engine.MinReplicas = ptr.To(0)
	prefill.h.replicas = 0
	w.render(prefill)
	prefill.h.desired.AllowZeroReplicas = true
	if !w.playOut(scaleTickBound(false)) || len(w.rows(prefill)) != 0 || len(w.pods(prefill)) != 0 {
		t.Fatalf("scaling prefill to zero left %d rows and %d pods", len(w.rows(prefill)), len(w.pods(prefill)))
	}
	w.apply(scaleMove{kind: moveScale, side: 0, delta: 1})
	allowed, gate, reason := prefill.h.gate(0, "", surge, workloadtypes.InFlightStarts{})
	if allowed || gate != workloadtypes.RolloutHoldGateHeld {
		t.Fatalf("the decoder answered %s (%s) after prefill scaled to one", gate, reason)
	}
	w.servicePass()
	result, err := prefill.h.pass()
	if err != nil || result.RequeueAfter != prefill.h.requeue.Gate {
		t.Fatalf("prefill requested another pass after %v, want %v, error %v", result.RequeueAfter, prefill.h.requeue.Gate, err)
	}
	if row, pods := prefill.h.instance(0), prefill.h.podsOf(0); row != nil || len(pods) != 0 {
		t.Fatalf("prefill has %d pods and row %+v while the decoder holds version 2", len(pods), row)
	}
	if !slotsWaitOnTheHeldRoll(prefill) || !strings.Contains(prefill.h.hold.Reason, "Instance 0 waits as an empty slot") {
		t.Fatalf("the hold for Instance 0 reads %+v", prefill.h.hold)
	}
	w.push(fixedImage)
	if !w.playOut(scaleTickBound(false)) || !w.complete() || prefill.h.instancesServingOn(fixedImage) != 1 {
		t.Fatal("the corrected version did not bring the one requested prefill into service")
	}
}

// Scaling down when the requested revision cannot serve.

// This file drives the production engine of a prefill/decode service while
// the operator scales a side down during a push that cannot land: the new
// revision's image cannot be pulled, or its runner crashes on start.
// The shared scaleWorld supplies one
// workload.Reconcile loop per Component on the recovery harness, the
// coordination gates wired between the Components, the plan's choice of
// which Instance a scale-down removes (BuildPlan, scaleDownRank) and the
// scale-down wave (ops.DeleteBatch) the engine's own.
//
// Every configuration (a reference shape, pods per Instance, a strategy
// per side at ten percent, the sides in one rolling group or in none, the
// kubelet stopping a deleted pod at once or two passes later, as a slow
// kubelet does) is pushed from version 1 to the broken revision
// three ways: both sides to an image no pod can pull, both sides to a
// runner that crashes on start, and the decoder alone to the unpullable
// image beside a sound version 2 on the prefill side. The moments of that
// push are kept: the first replacement standing with no failure recorded
// yet, the first attempt failed, a later attempt in flight, the retry
// schedule spent. At each moment the operator scales a side down by one,
// to one, by a step or half, or both sides at once, and the roll is played
// to its end; in full mode the operator then corrects the push and the
// roll must finish at the new counts. Seeded random runs mix two scales
// and the correction into one push.
//
// At every tick after the scale the model reads the rows the wave took
// against the rows that stay: a sound serving Instance must never leave
// while an Instance on the failing revision (a Failed row, or a row whose
// revision the retry schedule reads as failing) stays; a Component whose
// roll is open must say so in its status (a hold, a retry record with an
// attempt, a Failed row or an open attempt); the Ready and serving counts
// the replica publishes must agree with its pods. At the held moment the
// scale must leave the Held record standing. The scale world's own checks
// run beside these: the budgets, the version mix under a ratio rule, a
// source kept under its surge, and at every settled state the roll must be
// complete or held with the hold named, with every side at its count.
// OME_BROKEN_PUSH_SCALE_HUNT=full widens the configurations, the moves and
// the bounds; OME_BROKEN_PUSH_SCALE_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	brokenPushFullEnv = "OME_BROKEN_PUSH_SCALE_HUNT"
	brokenPushOnlyEnv = "OME_BROKEN_PUSH_SCALE_HUNT_ONLY"
	// brokenPushStopLag is how many kubelet passes a deleted pod keeps
	// running before a slow kubelet reports it
	// stopped, so the rows the wave is deleting outlive the scale's settle
	// by a few passes.
	brokenPushStopLag = 2
	// brokenPushReportTicks is how many ticks in a row a Component whose
	// roll is open may stand with nothing in its status that says why
	// before the model reads it as a push not reported: one pass between
	// an attempt ending and the next being admitted says nothing yet.
	brokenPushReportTicks = 2
)

// brokenPushWay is how the push is broken.
type brokenPushWay uint8

const (
	// wayUnpullable pushes both sides to an image no pod can pull.
	wayUnpullable brokenPushWay = iota
	// wayCrashStart pushes both sides to a runner that crashes on start.
	wayCrashStart
	// wayMixed pushes the decoder to the unpullable image and the prefill
	// side to version 2 (the scale world's held roll).
	wayMixed
)

var brokenPushWayNames = [...]string{"unpullable", "crash-start", "mixed"}

func (y brokenPushWay) String() string { return brokenPushWayNames[y] }

// brokenPushMoment is where in the broken push the scale lands.
type brokenPushMoment uint8

const (
	// pushAtPending: the first replacement stands and no failure is
	// recorded yet; the revision is not read as failing.
	pushAtPending brokenPushMoment = iota
	// pushAtFailed: the first attempt failed; a Failed row or a Backoff
	// record names the revision.
	pushAtFailed
	// pushAtRetrying: a later attempt is in flight after a failure.
	pushAtRetrying
	// pushAtHeld: the retry schedule is spent.
	pushAtHeld
)

var brokenPushMomentNames = [...]string{"pending", "failed", "retrying", "held"}

var brokenPushMoments = []brokenPushMoment{pushAtPending, pushAtFailed, pushAtRetrying, pushAtHeld}

func (m brokenPushMoment) String() string { return brokenPushMomentNames[m] }

// brokenPushConfig is one configuration: a scale world configuration, the
// sides in one rolling group or in none, and the kubelet's stop timing.
type brokenPushConfig struct {
	scaleConfig
	ungrouped bool
	slowStop  bool
}

func (c brokenPushConfig) String() string {
	name := c.scaleConfig.String()
	if c.ungrouped {
		name += "+ungrouped"
	}
	if c.slowStop {
		name += "+slowstop"
	}
	return name
}

// brokenPushMoveKind is the operator's scale-down.
type brokenPushMoveKind uint8

const (
	downByOne brokenPushMoveKind = iota
	downToOne
	downByStep
	downByHalf
	bothByOne
	bothToOne
)

var brokenPushMoveKindNames = [...]string{"down by one", "down to one", "down by a step", "down by half", "both sides down by one", "both sides down to one"}

// brokenPushMove is one scale-down at one moment: the kind and, for the
// one-side kinds, the position of the side in w.sides.
type brokenPushMove struct {
	kind brokenPushMoveKind
	side int
}

func (m brokenPushMove) String() string {
	if m.kind == bothByOne || m.kind == bothToOne {
		return brokenPushMoveKindNames[m.kind]
	}
	return fmt.Sprintf("side %d %s", m.side, brokenPushMoveKindNames[m.kind])
}

// rowReading is one row as the model read it before a pass: sound and
// serving, on the failing revision, a source whose replacement is coming
// up, or a rebuild in progress.
type rowReading struct {
	sound    bool
	failing  bool
	surging  bool
	rebuild  bool
	leaving  bool
	deleting bool
	// surgeStep is the scale world's own reading of a surging source: an
	// update at the Surge step of a source that has not failed.
	surgeStep bool
}

// brokenPushModel runs the scale-downs over one configuration of the scale
// world.
type brokenPushModel struct {
	w    *scaleWorld
	cfg  brokenPushConfig
	full bool
	way  brokenPushWay
	// bound is the most ticks one play may take; budget the most ticks
	// one configuration may spend, the plays left past it counted as
	// skipped so a slower machine reads the same first plays.
	bound, budget int
	// broken names the sides whose image the push broke.
	broken map[*scaleSide]bool
	// prev is each side's rows as the model read them before the last
	// tick, by index.
	prev map[*scaleSide]map[int32]rowReading
	// unreported counts, per side, the ticks in a row an open roll said
	// nothing about itself.
	unreported map[*scaleSide]int
	// releases counts the held records the model removed itself, as the
	// release annotation does.
	releases int
	// choices counts what the wave took, by kind, for the report.
	choices map[string]int
	probes  int
	skipped int
	runs    int
}

func newBrokenPushModel(w *scaleWorld, cfg brokenPushConfig, full bool) *brokenPushModel {
	budget := 6000
	if full {
		budget = 60000
	}
	return &brokenPushModel{w: w, cfg: cfg, full: full, bound: scaleTickBound(full), budget: budget,
		broken: map[*scaleSide]bool{}, prev: map[*scaleSide]map[int32]rowReading{}, unreported: map[*scaleSide]int{},
		choices: map[string]int{}}
}

// prepare shapes the world the configuration names: the members in no
// rollout group, and the kubelet's slower stop.
func (m *brokenPushModel) prepare() {
	w := m.w
	if m.cfg.ungrouped {
		w.isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
		w.recordPlan()
	}
	if m.cfg.slowStop {
		for _, s := range w.sides {
			s.h.stopLag = brokenPushStopLag
		}
	}
}

// pushBroken points the prefill and decode sides at image and records the
// plan, as a push of the service does; the router keeps its revision, as
// it does in the reference cases.
func (m *brokenPushModel) pushBroken(image string, text string) {
	w := m.w
	m.broken = map[*scaleSide]bool{}
	for _, s := range w.sides {
		if s.comp == workloadtypes.ComponentRouter {
			continue
		}
		s.image = image
		m.broken[s] = true
		w.render(s)
	}
	w.recordPlan()
	w.path = append(w.path, text)
}

// push breaks the push the way names.
func (m *brokenPushModel) push(way brokenPushWay) {
	w := m.w
	m.way = way
	switch way {
	case wayUnpullable:
		m.pushBroken(badImage, "push an image no pod can pull on both sides")
	case wayCrashStart:
		m.pushBroken(crashStartImage, "push a runner that crashes on start on both sides")
	case wayMixed:
		w.pushHeld()
		m.broken = map[*scaleSide]bool{w.heldSide(): true}
		if w.cfg.settings.firstSide == v1beta1.DecoderComponent {
			m.broken[w.prefill()] = true
		}
	}
}

// watched is the side the moments are read on: the decoder, or the
// engine of an engine-only service.
func (m *brokenPushModel) watched() *scaleSide { return m.w.heldSide() }

// attemptToward reports whether the row carries an Update attempt toward
// the revision.
func attemptToward(r workloadtypes.InstanceStatus, rev string) bool {
	return r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate && r.Operation.TargetRevision == rev
}

// failedToward reports whether the row is Failed with the revision as the
// target of the attempt that failed.
func failedToward(r workloadtypes.InstanceStatus, rev string) bool {
	return r.Phase == workloadtypes.InstancePhaseFailed && (r.TargetRevision == rev || attemptToward(r, rev))
}

// momentOf reads the furthest moment of the broken push a side has
// reached, and whether it has reached any. A Failed row keeps the
// attempt that ended on it, which is not an attempt in flight.
func (m *brokenPushModel) momentOf(s *scaleSide) (brokenPushMoment, bool) {
	target := s.h.target.Name
	blk := s.h.findBlock(target)
	if blk != nil && blk.State == workloadtypes.RetryBlockHeld {
		return pushAtHeld, true
	}
	failed := blk != nil && (blk.State == workloadtypes.RetryBlockBackoff || blk.LastFailureAt != nil || blk.AttemptsStarted >= 2)
	open := false
	for _, r := range m.w.rows(s) {
		if failedToward(r, target) {
			failed = true
			continue
		}
		if attemptToward(r, target) {
			open = true
		}
	}
	switch {
	case failed && open:
		return pushAtRetrying, true
	case failed:
		return pushAtFailed, true
	case open:
		return pushAtPending, true
	}
	return pushAtPending, false
}

// captureMoments plays the broken push from idle and keeps a snapshot at
// the first tick of each moment on the watched side; the held moment is
// the settled end with the schedule spent. A push that never spends the
// schedule within the bound is counted under its own class.
func (m *brokenPushModel) captureMoments(idle *scaleSnapshot, way brokenPushWay) map[brokenPushMoment]*scaleSnapshot {
	w := m.w
	w.restore(idle)
	m.push(way)
	snaps := map[brokenPushMoment]*scaleSnapshot{}
	settling := w.startSettling()
	settled := false
	for i := 0; i < m.bound && !settled; i++ {
		settled = settling.observe(w, w.tick())
		moment, reached := m.momentOf(m.watched())
		if !reached || moment == pushAtHeld || snaps[moment] != nil {
			continue
		}
		w.path = append(w.path, "at "+moment.String())
		snaps[moment] = w.snapshot()
		w.counts["moment-"+moment.String()]++
		w.path = w.path[:len(w.path)-1]
	}
	if moment, reached := m.momentOf(m.watched()); settled && reached && moment == pushAtHeld {
		w.path = append(w.path, "at held")
		snaps[pushAtHeld] = w.snapshot()
		w.counts["moment-held"]++
		w.path = w.path[:len(w.path)-1]
	} else {
		w.note("held-not-reached", "the %s push did not spend the retry schedule within the bound: %s", way, w.picture())
	}
	return snaps
}

// sideIndex is the position of a side in w.sides.
func (m *brokenPushModel) sideIndex(s *scaleSide) int {
	for i, side := range m.w.sides {
		if side == s {
			return i
		}
	}
	return 0
}

// brokenSides names the sides whose image the push broke, read off the
// spec each side rolls on.
func (m *brokenPushModel) brokenSides() []*scaleSide {
	var out []*scaleSide
	for _, s := range m.w.sides {
		if s.image == badImage || s.image == crashStartImage {
			out = append(out, s)
		}
	}
	return out
}

// moves lists the scale-downs tried from a moment: the watched side by
// one and to one, the other side by one and both sides by one; in full
// mode the watched side by a step and by half, the other side to one and
// both sides to one.
func (m *brokenPushModel) moves() []brokenPushMove {
	watched := m.sideIndex(m.watched())
	out := []brokenPushMove{{kind: downByOne, side: watched}, {kind: downToOne, side: watched}}
	other := -1
	if m.w.decode() != nil {
		other = 1 - watched
	}
	if other >= 0 {
		out = append(out, brokenPushMove{kind: downByOne, side: other}, brokenPushMove{kind: bothByOne})
	}
	if m.full {
		out = append(out, brokenPushMove{kind: downByStep, side: watched}, brokenPushMove{kind: downByHalf, side: watched})
		if other >= 0 {
			out = append(out, brokenPushMove{kind: downToOne, side: other}, brokenPushMove{kind: bothToOne})
		}
	}
	return out
}

// countAfter is the count a side is asked for by a kind of scale-down.
func (m *brokenPushModel) countAfter(s *scaleSide, kind brokenPushMoveKind) int32 {
	n := s.h.replicas
	switch kind {
	case downByOne, bothByOne:
		return n - 1
	case downToOne, bothToOne:
		return 1
	case downByStep:
		return n - m.w.stepOf(n)
	case downByHalf:
		return n - n/2
	}
	return n
}

// scaleSide writes a side's new count: through the anchor when a scaling
// policy sizes the decoder, which a direct write on the follower would
// not hold.
func (m *brokenPushModel) scaleSide(s *scaleSide, n int32) {
	w := m.w
	if w.policy != nil && s.comp == workloadtypes.ComponentDecoder {
		w.setReplicas(w.prefill(), w.prefill().h.replicas-(s.h.replicas-n))
		return
	}
	w.setReplicas(s, n)
}

// applyMove makes one scale-down on the world.
func (m *brokenPushModel) applyMove(mv brokenPushMove) {
	w := m.w
	w.path = append(w.path, mv.String())
	if mv.kind == bothByOne || mv.kind == bothToOne {
		for _, s := range []*scaleSide{w.prefill(), w.decode()} {
			if s == nil {
				continue
			}
			if w.policy != nil && s.comp == workloadtypes.ComponentDecoder {
				continue
			}
			w.setReplicas(s, m.countAfter(s, mv.kind))
		}
		return
	}
	s := w.sides[mv.side]
	m.scaleSide(s, m.countAfter(s, mv.kind))
}

// readRows classifies a side's rows as the plan reads them before a
// pass: sound and serving (Ready, no operation open, the whole pod set in
// rotation, the revision not read as failing), on the failing revision
// (Failed toward the target, or on a revision the retry schedule reads as
// failing), a source whose SurgeThenDrain replacement is coming up, a
// rebuild in progress, a row that is not an Instance of the count, and a
// row the delete wave owns.
func (m *brokenPushModel) readRows(s *scaleSide) map[int32]rowReading {
	w := m.w
	byIndex := w.livePodsByIndex(s)
	target := s.h.target.Name
	out := map[int32]rowReading{}
	for _, r := range w.rows(s) {
		row := r
		failing := failedToward(row, target) || workloadtypes.RowOnFailingRevision(&row, s.h.blocks)
		update := row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate
		surging := row.Phase == workloadtypes.InstancePhaseUpdating && update &&
			(row.Operation.Step == workloadtypes.UpdateStepSurge || row.Operation.Step == workloadtypes.UpdateStepSurgeDrain || row.Operation.Step == workloadtypes.UpdateStepSurgeDrainSettle)
		out[row.Index] = rowReading{
			sound:     row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil && !failing && w.servingSet(s, byIndex[row.Index]),
			failing:   failing,
			surging:   surging,
			rebuild:   workloadtypes.RebuildComingUp(&row),
			leaving:   replacementOrLeaving(row),
			deleting:  workloadtypes.Owner(&row) == workloadtypes.OwnerDelete,
			surgeStep: update && row.Operation.Step == workloadtypes.UpdateStepSurge && row.Phase != workloadtypes.InstancePhaseFailed,
		}
	}
	return out
}

// beginReadings takes every side's rows as they stand when the operator's
// move lands, so the next passes' choices are read against them.
func (m *brokenPushModel) beginReadings() {
	w := m.w
	for _, s := range w.sides {
		m.prev[s] = m.readRows(s)
		m.unreported[s] = 0
	}
}

// checkSelection reads what the last pass took on every side, against
// the rows as the model read them before it.
func (m *brokenPushModel) checkSelection() {
	for _, s := range m.w.sides {
		before := m.prev[s]
		now := m.readRows(s)
		m.prev[s] = now
		if before != nil {
			m.readSideSelection(s, before, now)
		}
	}
}

// readSideSelection compares one side's rows before and after a pass: a
// row that became the delete wave's or left the rows was taken. A sound
// serving Instance taken while an Instance on the failing revision stays
// is the finding this model is for; the staying Instance's attempt in
// flight or not names the class.
func (m *brokenPushModel) readSideSelection(s *scaleSide, before, now map[int32]rowReading) {
	var removedSound, staysFailed, staysRetrying []int32
	surgingBefore := 0
	for _, was := range before {
		if was.surgeStep {
			surgingBefore++
		}
	}
	countBelow := int(s.h.replicas) < surgingBefore
	for idx, was := range before {
		after, present := now[idx]
		switch {
		case !present || (after.deleting && !was.deleting):
			if m.countRemoval(was, countBelow) {
				removedSound = append(removedSound, idx)
			}
		case after.deleting || !was.failing || was.leaving:
		case m.attemptOpen(s, idx):
			staysRetrying = append(staysRetrying, idx)
		default:
			staysFailed = append(staysFailed, idx)
		}
	}
	sortIndices(removedSound)
	sortIndices(staysFailed)
	sortIndices(staysRetrying)
	if len(removedSound) == 0 {
		return
	}
	w := m.w
	if len(staysFailed) > 0 {
		w.note("serving-removed-while-a-failed-one-stays", "%s: the scale-down takes serving Instance(s) %v while Instance(s) %v, failed or idle on the failing revision, stay: %s", s.comp, removedSound, staysFailed, w.picture())
	}
	if len(staysRetrying) > 0 {
		w.note("serving-removed-while-a-retry-stays", "%s: the scale-down takes serving Instance(s) %v while Instance(s) %v retry an attempt on the failing revision: %s", s.comp, removedSound, staysRetrying, w.picture())
	}
}

// countRemoval counts a row the wave took by what it was, for the
// report, and reports whether it was a sound serving Instance. A source
// the scale world read as surging and the plan's own rule took (its
// replacement retried on the failing revision, or the asked count below
// the surging sources) moves from the scale world's
// finding class into the expected one.
func (m *brokenPushModel) countRemoval(was rowReading, countBelow bool) bool {
	switch {
	case was.leaving || was.deleting:
	case was.failing && was.surging:
		m.choices["took a source retrying on the failing revision"]++
		if was.surgeStep {
			m.expectSurgeRemoval("retrying-source-removed")
		}
	case was.failing:
		m.choices["took an Instance on the failing revision"]++
	case was.surging && countBelow:
		m.choices["took a source under its surge, the count below the surging sources"]++
		if was.surgeStep {
			m.expectSurgeRemoval("source-removed-count-below-surging")
		}
	case was.surging:
		m.choices["took a source under its surge"]++
	case was.rebuild:
		m.choices["took a rebuild in progress"]++
	case was.sound:
		m.choices["took a sound serving Instance"]++
		return true
	default:
		m.choices["took another row"]++
	}
	return false
}

// expectSurgeRemoval moves one count of the scale world's reading of a
// source removed under its surge, taken at this tick, into the expected
// class; the scale world's example goes with its last count.
func (m *brokenPushModel) expectSurgeRemoval(class string) {
	w := m.w
	const finding = "source-removed-under-its-surge"
	if w.counts[finding] <= 0 {
		return
	}
	w.counts[finding]--
	w.counts[class]++
	if w.counts[finding] == 0 {
		delete(w.counts, finding)
		delete(w.findings, finding)
	}
}

// sortIndices orders Instance indices ascending, in place.
func sortIndices(indices []int32) {
	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
}

// attemptOpen reports whether the row at idx carries an Update attempt in
// flight now.
func (m *brokenPushModel) attemptOpen(s *scaleSide, idx int32) bool {
	for _, r := range m.w.rows(s) {
		if r.Index == idx {
			return r.Phase != workloadtypes.InstancePhaseFailed && attemptToward(r, s.h.target.Name)
		}
	}
	return false
}

// checkPushReported holds the status of a side whose roll is open to
// saying why: a hold the pass recorded, a retry record with an attempt
// started, a Failed row, an attempt open toward the target, or a row the
// delete wave is draining, since the scale-down runs before the update
// pass and is visible work. Two ticks in a row with none of them is a
// push the operator cannot see.
func (m *brokenPushModel) checkPushReported() {
	w := m.w
	for _, s := range m.brokenSides() {
		if w.sideComplete(s) || s.paused {
			m.unreported[s] = 0
			continue
		}
		target := s.h.target.Name
		said := s.h.hold != nil
		if blk := s.h.findBlock(target); blk != nil && (blk.AttemptsStarted > 0 || blk.State != workloadtypes.RetryBlockRetryInProgress) {
			said = true
		}
		for _, r := range w.rows(s) {
			row := r
			if row.Phase == workloadtypes.InstancePhaseFailed || attemptToward(row, target) || workloadtypes.Owner(&row) == workloadtypes.OwnerDelete {
				said = true
			}
		}
		if said {
			m.unreported[s] = 0
			continue
		}
		m.unreported[s]++
		if m.unreported[s] == brokenPushReportTicks {
			w.note("push-not-reported", "%s: the roll is open and the status names no hold, no retry record, no Failed row and no attempt for %d ticks: %s", s.comp, brokenPushReportTicks, w.picture())
		}
	}
}

// podCounts reads the band the published Ready and serving counts of a
// side must fall in. The low end counts the settled Instances (Ready with
// no operation open, not leaving) whose live pods are Ready and in the
// serving gate; the high end counts every row with a pod set whose
// containers pass their probes, or whose serving gate is set, the pods
// being deleted counted in. An Instance counts when at least its pod count of pods
// qualifies: a surge source keeps its old pod beside the replacement.
func (m *brokenPushModel) podCounts(s *scaleSide) (lowReady, highReady, lowServing, highServing int32) {
	w := m.w
	live := w.livePodsByIndex(s)
	all := query.BucketPodsByInstanceIdx(w.pods(s))
	per := w.podsPerInstance(s)
	count := func(pods []*corev1.Pod, ready, serving func(*corev1.Pod) bool) (bool, bool) {
		var readyPods, servingPods int32
		for _, pod := range pods {
			if ready(pod) {
				readyPods++
			}
			if serving(pod) {
				servingPods++
			}
		}
		return readyPods >= per, servingPods >= per
	}
	podReady := func(pod *corev1.Pod) bool { return podConditionTrue(pod, corev1.PodReady) }
	podServing := func(pod *corev1.Pod) bool {
		return podConditionTrue(pod, corev1.PodReady) && podreadiness.IsServing(pod)
	}
	processUp := func(pod *corev1.Pod) bool {
		return podConditionTrue(pod, corev1.ContainersReady) || podConditionTrue(pod, corev1.PodReady)
	}
	for _, r := range w.rows(s) {
		row := r
		kept := workloadtypes.Owner(&row) != workloadtypes.OwnerDelete && row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil
		if ready, serving := count(live[row.Index], podReady, podServing); kept {
			if ready {
				lowReady++
			}
			if serving {
				lowServing++
			}
		}
		if ready, serving := count(all[row.Index], processUp, podreadiness.IsServing); true {
			if ready {
				highReady++
			}
			if serving {
				highServing++
			}
		}
	}
	return lowReady, highReady, lowServing, highServing
}

// checkCounters holds the counts the replica publishes to the pods: the
// Instance count to the rows, the Ready and serving counts inside the
// band the pods allow (podCounts).
func (m *brokenPushModel) checkCounters() {
	w := m.w
	for _, s := range w.sides {
		rows := w.rows(s)
		if len(rows) == 0 {
			continue
		}
		_, counters := s.h.publication()
		lowReady, highReady, lowServing, highServing := m.podCounts(s)
		if counters.Replicas != int32(len(rows)) {
			w.note("replica-count-off", "%s publishes %d replicas for %d rows: %s", s.comp, counters.Replicas, len(rows), w.picture())
		}
		if counters.ReadyReplicas < lowReady || counters.ReadyReplicas > highReady {
			w.note("ready-count-off", "%s publishes %d Ready Instances while its pods allow %d to %d: %s", s.comp, counters.ReadyReplicas, lowReady, highReady, w.picture())
		}
		if counters.ServingReplicas < lowServing || counters.ServingReplicas > highServing {
			w.note("serving-count-off", "%s publishes %d serving Instances while its pods allow %d to %d: %s", s.comp, counters.ServingReplicas, lowServing, highServing, w.picture())
		}
	}
}

// playOutReading ticks until the world has settled or the bound is
// reached, reading the wave's choices, the status and the counters after
// every tick; it reports whether the world settled.
func (m *brokenPushModel) playOutReading() bool {
	w := m.w
	settling := w.startSettling()
	for i := 0; i < m.bound; i++ {
		key := w.tick()
		m.checkSelection()
		m.checkPushReported()
		m.checkCounters()
		if settling.observe(w, key) {
			return true
		}
	}
	return false
}

// releaseHeldRecord removes the record of rev from a loop's records, as
// the status write behind the release annotation does.
func releaseHeldRecord(h *recoveryHarness, rev string) {
	h.mutateRetryBlock(rev, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})
}

// correct is the operator's way out of the broken push: the registry
// serves the image again and the held revisions are released, or a
// corrected revision is pushed over the runner that crashes.
func (m *brokenPushModel) correct() {
	w := m.w
	text := "image back"
	switch m.way {
	case wayUnpullable, wayMixed:
		for _, s := range w.sides {
			s.h.badImageHeals = true
		}
	case wayCrashStart:
		for _, s := range m.brokenSides() {
			s.image = fixedImage
			w.render(s)
		}
		w.recordPlan()
		text = "push a corrected revision"
	}
	m.releaseHeld()
	w.path = append(w.path, text+", held revisions released")
}

// releaseHeld removes the Held record of every side held on its target,
// as the operator's release does, and reports how many it removed.
func (m *brokenPushModel) releaseHeld() int {
	released := 0
	for _, s := range m.w.sides {
		if s.h.heldOn(s.h.target.Name) {
			releaseHeldRecord(s.h, s.h.target.Name)
			m.releases++
			released++
		}
	}
	return released
}

// finishCorrection reads the end after the correction. A retry schedule
// whose last attempt was in its backoff at the correction turns Held one
// pass later, which the operator answers with a release; the roll must
// then finish.
func (m *brokenPushModel) finishCorrection(settled bool) {
	w := m.w
	if settled && !w.complete() && m.releaseHeld() > 0 {
		w.counts["released-again-after-the-correction"]++
		w.path = append(w.path, "release the held revisions again")
		settled = m.playOutReading()
	}
	m.classifyCorrection(settled)
}

// classifyCorrection reads the end after the correction: the roll must be
// complete at every side's count. A roll left open only by a partition
// that holds an Instance with a failed replacement, the hold naming the
// Instance and its ways out, is the known class of the held-exits model.
func (m *brokenPushModel) classifyCorrection(settled bool) {
	w := m.w
	switch {
	case !settled:
		w.note("did-not-settle-after-the-correction", "the world kept changing to the end of the bound after the correction: %s", w.picture())
	case w.complete():
		w.counts["complete-after-the-correction"]++
	case m.partitionHoldsAFailedInstance():
		w.note(knownPartitionHoldsFailedInstance, "after the correction the partition holds an Instance with a failed replacement, and the hold names it: %s", w.picture())
	default:
		w.note("roll-open-after-the-correction", "the roll did not finish after the correction: %s", w.picture())
	}
}

// partitionHoldsAFailedInstance reports whether every side whose roll is
// open holds on a retry record because the partition keeps an Instance
// with a failed replacement toward the target, the hold naming the
// partition.
func (m *brokenPushModel) partitionHoldsAFailedInstance() bool {
	w := m.w
	open := 0
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		open++
		hold := s.h.hold
		if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRetryBlock || !strings.Contains(hold.Reason, "partition") {
			return false
		}
	}
	return open > 0
}

// checkHoldKept reads a play from the held moment: without a release, the
// Held record the operator saw before the scale must still stand after it.
func (m *brokenPushModel) checkHoldKept(moment brokenPushMoment, heldAtEntry map[*scaleSide]bool) {
	w := m.w
	if moment != pushAtHeld || m.releases > 0 {
		return
	}
	for _, s := range m.brokenSides() {
		if heldAtEntry[s] && !s.h.heldOn(s.h.target.Name) && !w.sideComplete(s) {
			w.note("held-record-removed-by-the-scale", "%s was held before the scale and its Held record is gone after it with no release: %s", s.comp, w.picture())
		}
	}
}

// play restores a moment, makes one scale-down, reads the passes after
// it to the settled end and, in full mode or at the held moment, corrects
// the push and asks that the roll finish.
func (m *brokenPushModel) play(entry *scaleSnapshot, way brokenPushWay, moment brokenPushMoment, mv brokenPushMove) {
	w := m.w
	if w.ticks >= m.budget {
		m.skipped++
		return
	}
	w.restore(entry)
	m.way = way
	m.releases = 0
	heldAtEntry := map[*scaleSide]bool{}
	for _, s := range m.brokenSides() {
		heldAtEntry[s] = s.h.heldOn(s.h.target.Name)
	}
	m.applyMove(mv)
	m.beginReadings()
	m.probes++
	settled := m.playOutReading()
	m.checkHoldKept(moment, heldAtEntry)
	w.classifyEnd(settled)
	if m.full || moment == pushAtHeld {
		m.correct()
		m.finishCorrection(m.playOutReading())
	}
}

// ways lists the ways the push is broken for this world: both sides to
// the unpullable image, both to the crashing runner, and, where a decoder
// exists, the decoder alone beside a sound version 2.
func (m *brokenPushModel) ways() []brokenPushWay {
	out := []brokenPushWay{wayUnpullable, wayCrashStart}
	if m.w.decode() != nil {
		out = append(out, wayMixed)
	}
	return out
}

// explore runs one configuration: each way of breaking the push with its
// moments kept, every scale-down from every moment played to its end,
// then the random runs.
func (m *brokenPushModel) explore(seed int64) {
	w := m.w
	m.prepare()
	w.reachIdle()
	idle := w.snapshot()
	for _, way := range m.ways() {
		snaps := m.captureMoments(idle, way)
		for _, moment := range brokenPushMoments {
			snap := snaps[moment]
			if snap == nil {
				continue
			}
			for _, mv := range m.moves() {
				m.play(snap, way, moment, mv)
			}
		}
	}
	m.randomRuns(idle, seed)
}

// randomRuns plays the broken push from idle with up to two scale-downs
// at random ticks and the correction at a later one, under a fixed seed.
func (m *brokenPushModel) randomRuns(idle *scaleSnapshot, seed int64) {
	w := m.w
	rng := rand.New(rand.NewSource(seed))
	runs := 2
	if m.full {
		runs = 8
	}
	ways := m.ways()
	for run := 0; run < runs; run++ {
		if w.ticks >= m.budget {
			m.skipped++
			continue
		}
		w.restore(idle)
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		m.push(ways[rng.Intn(len(ways))])
		m.releases = 0
		m.runs++
		m.probes++
		m.beginReadings()
		left, corrected := 2, false
		settling := w.startSettling()
		settled := false
		for i := 0; i < m.bound && !settled; i++ {
			switch {
			case left > 0 && rng.Intn(6) == 0:
				moves := m.moves()
				m.applyMove(moves[rng.Intn(len(moves))])
				left--
				m.beginReadings()
				settling = w.startSettling()
			case left == 0 && !corrected && rng.Intn(6) == 0:
				m.correct()
				corrected = true
				settling = w.startSettling()
			}
			key := w.tick()
			m.checkSelection()
			m.checkPushReported()
			m.checkCounters()
			settled = settling.observe(w, key)
		}
		if corrected {
			m.finishCorrection(settled)
		} else {
			w.classifyEnd(settled)
		}
	}
}

// brokenPushReferenceConfigs are the configurations every run explores:
// the reference shape of three and three with a router under both
// strategies, the reference shapes under their reference settings,
// the sides in one rolling group and in none, the gangs on the smallest
// shape, an engine-only service, and the kubelet's slower stop.
func brokenPushReferenceConfigs() []brokenPushConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []brokenPushConfig{
		{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 1}, settings: scaleSettings{prefill: surge, decode: surge, router: true}}},
		{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, router: true}}, slowStop: true},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}}},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}}},
		{scaleConfig: scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}}, ungrouped: true},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 4, 1}, settings: scaleSettings{prefill: surge, decode: surge}}, ungrouped: true, slowStop: true},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: recreate, decode: recreate}}},
		{scaleConfig: scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, router: true}}},
		{scaleConfig: scaleConfig{shape: scaleShape{15, 15, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, firstSide: v1beta1.DecoderComponent}}},
		{scaleConfig: scaleConfig{shape: scaleShape{3, 0, 1}, settings: scaleSettings{prefill: surge, decode: surge}}},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}}, slowStop: true},
	}
}

// brokenPushFullSample is how many sampled configurations the full run
// adds to the reference ones.
const brokenPushFullSample = 36

// brokenPushConfigs lists the configurations of a run: the reference ones
// and, in full mode, a seeded sample of the product of shapes, gang
// sizes, strategy pairs, settings, the group and the stop timing.
func brokenPushConfigs(full bool) []brokenPushConfig {
	configs := brokenPushReferenceConfigs()
	if !full {
		return configs
	}
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	var all []brokenPushConfig
	for _, shape := range brokenPushShapes {
		for _, p := range []int32{1, 2, 4, 8} {
			if (shape[0]+shape[1])*p <= scaleFullPodCeiling {
				all = append(all, brokenPushShapeConfigs(scaleShape{shape[0], shape[1], p}, seen)...)
			}
		}
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if len(all) > brokenPushFullSample {
		all = all[:brokenPushFullSample]
	}
	return append(configs, all...)
}

// brokenPushShapes are the reference prefill:decode shapes the full run
// samples, the three-and-three shape and an engine-only service
// among them.
var brokenPushShapes = [][2]int32{{12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}, {3, 3}, {12, 0}}

// brokenPushVariants are the settings the full run crosses the shapes
// with.
var brokenPushVariants = []scaleSettings{
	{},
	{maintainRatio: true},
	{keepRatio: true},
	{keepRatio: true, firstSide: v1beta1.DecoderComponent},
	{partition: 2},
	{policy: true},
	{router: true},
	{canary: true},
}

// brokenPushStrategies are the strategy pairs the full run crosses the
// shapes with.
var brokenPushStrategies = [][2]workloadtypes.UpdateStrategyType{
	{workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategyRecreatePod},
	{workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategySurgeThenDrain},
	{workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain},
	{workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyRecreatePod},
}

// brokenPushShapeConfigs lists one shape's configurations: every strategy
// pair and variant that fits it, grouped and ungrouped, with the kubelet
// stopping at once and two passes later, the ones already listed left out.
func brokenPushShapeConfigs(shape scaleShape, seen map[string]bool) []brokenPushConfig {
	var out []brokenPushConfig
	for _, pair := range brokenPushStrategies {
		for _, variant := range brokenPushVariants {
			settings := variant
			settings.prefill, settings.decode = pair[0], pair[1]
			for _, ungrouped := range []bool{false, true} {
				if !brokenPushSettingsFit(shape, settings, ungrouped) {
					continue
				}
				out = append(out, brokenPushTimings(scaleConfig{shape: shape, settings: settings}, ungrouped, seen)...)
			}
		}
	}
	return out
}

// brokenPushSettingsFit reports whether a variant makes sense on a shape:
// the pair settings need a decoder, and the group settings need a group.
func brokenPushSettingsFit(shape scaleShape, settings scaleSettings, ungrouped bool) bool {
	pairSetting := settings.keepRatio || settings.maintainRatio || settings.policy || settings.canary
	groupSetting := settings.keepRatio || settings.maintainRatio || settings.canary
	if shape.decode == 0 && pairSetting {
		return false
	}
	return !(ungrouped && groupSetting)
}

// brokenPushTimings lists a configuration with the kubelet stopping a
// deleted pod at once and two passes later, each once.
func brokenPushTimings(cfg scaleConfig, ungrouped bool, seen map[string]bool) []brokenPushConfig {
	var out []brokenPushConfig
	for _, slow := range []bool{false, true} {
		full := brokenPushConfig{scaleConfig: cfg, ungrouped: ungrouped, slowStop: slow}
		if !seen[full.String()] {
			seen[full.String()] = true
			out = append(out, full)
		}
	}
	return out
}

// brokenPushExpectedEnds are the ends a play may reach that are not
// findings: the roll held on the spent schedule, paused, complete after
// the correction (with a second release where the schedule turned Held
// after the first), and a source removed by the plan's own rule, because
// its replacement was being retried on the failing revision or the asked
// count was below the surging sources.
var brokenPushExpectedEnds = map[string]bool{
	"held": true, "ends-paused": true, "complete-after-the-correction": true, "released-again-after-the-correction": true,
	"source-removed-count-below-surging": true, "retrying-source-removed": true,
}

// knownPartitionHoldsFailedInstance is the known picture of this model.
const knownPartitionHoldsFailedInstance = "known-partition-holds-the-failed-instance-named-by-the-hold"

// knownBrokenPushClasses are the finding classes this model shows on the
// current engine, each with the picture behind it. A finding in a known class is
// reported and does not fail the run; a change of behaviour removes its entry and the
// lock test that holds the picture.
var knownBrokenPushClasses = map[string]string{
	knownPartitionHoldsFailedInstance: "a scale to one under a partition of two keeps the one Instance the partition holds, whose replacement failed before the image came back; the roll never retries it while the partition holds it, and the hold names the Instance and the two ways out, lowering the partition or pushing another revision (the held-exits model's known class; held by TestScaleDownBrokenPush_AScaleToOneUnderAPartitionKeepsTheFailedInstanceAfterTheCorrection)",
}

// brokenPushResult is what one configuration's exploration found.
type brokenPushResult struct {
	cfg                                                     brokenPushConfig
	states, ticks, passes, gateCalls, probes, skipped, runs int
	counts, choices                                         map[string]int
	findings                                                map[string]scaleFinding
	took                                                    time.Duration
}

// brokenPushExplore runs the model over every configuration, one subtest
// per configuration in parallel, and reports every class, failing on the
// classes that are neither expected ends nor known.
func brokenPushExplore(t *testing.T) {
	t.Helper()
	full := os.Getenv(brokenPushFullEnv) == "full"
	only := os.Getenv(brokenPushOnlyEnv)
	start := time.Now()
	var configs []brokenPushConfig
	for _, cfg := range brokenPushConfigs(full) {
		if only == "" || strings.Contains(cfg.String(), only) {
			configs = append(configs, cfg)
		}
	}
	results := make([]brokenPushResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				w := newScaleWorld(t, cfg.scaleConfig)
				m := newBrokenPushModel(w, cfg, full)
				m.explore(int64(i + 1))
				results[i] = brokenPushResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, gateCalls: w.gateCalls,
					probes: m.probes, skipped: m.skipped, runs: m.runs, counts: w.counts, choices: m.choices, findings: w.findings, took: time.Since(began)}
			})
		}
	})
	brokenPushReport(t, configs, results, time.Since(start))
}

// brokenPushReport prints every configuration's counts, what the waves
// took, and every class with its examples, and fails the classes the
// engine does not owe.
func brokenPushReport(t *testing.T, configs []brokenPushConfig, results []brokenPushResult, took time.Duration) {
	t.Helper()
	totals, configurations, choices := map[string]int{}, map[string]int{}, map[string]int{}
	examples := map[string][]scaleExample{}
	var states, ticks, passes, gateCalls, probes, skipped, runs int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		passes += res.passes
		gateCalls += res.gateCalls
		probes += res.probes
		skipped += res.skipped
		runs += res.runs
		var parts []string
		for class, c := range res.counts {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		for choice, c := range res.choices {
			choices[choice] += c
		}
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d plays (%d skipped past the tick budget), %d random runs, %s: %s",
			n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.runs, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 6 {
				examples[class] = append(examples[class], scaleExample{cfg: res.cfg.scaleConfig, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	var taken []string
	for choice, c := range choices {
		taken = append(taken, fmt.Sprintf("%s: %d", choice, c))
	}
	sort.Strings(taken)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d gate questions, %d plays (%d skipped past the tick budget), %d random runs, %s; the waves %s",
		len(configs), states, ticks, passes, gateCalls, probes, skipped, runs, took.Round(time.Second), strings.Join(taken, "; "))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals[class], configurations[class])
		if brokenPushExpectedEnds[class] || strings.HasPrefix(class, "moment-") {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		if known := knownBrokenPushClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		if known := knownScaleFindingClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
	}
}

// TestScaleDownBrokenPush_EveryScaleDownLeavesTheRollAWayOut explores
// every configuration: a scale-down of one side or both, by one, to one,
// by a step or half, at every moment of a push whose image cannot be
// pulled or whose runner crashes on start, takes the Instances on the
// failing revision before a sound serving one, leaves the status saying
// the push has not landed, keeps the published counts true to the pods,
// keeps a Held record standing until a release, and ends held or, after
// the correction, complete at every side's count, within its budgets.
func TestScaleDownBrokenPush_EveryScaleDownLeavesTheRollAWayOut(t *testing.T) {
	brokenPushExplore(t)
}

// TestScaleDownBrokenPush_AScaleToOneUnderAPartitionKeepsTheFailedInstanceAfterTheCorrection
// holds the picture the model found: 20 prefill under SurgeThenDrain with
// a partition of 2 and 10 decode under RecreatePod, both pushed to an
// image no pod can pull. While the first prefill replacements stand, the
// operator scales the prefill side to 1. The plan keeps a source whose
// replacement is coming up; its attempt fails; the registry serves the
// image again and the operator releases the held revisions. The one
// Instance left is held by the partition of 2 with its failed replacement
// toward the target, so the roll never retries it, and the hold names the
// Instance and the two ways out. When the engine retries it, or the
// partition no longer holds a failed Instance, this test fails, and the
// known class and this lock go with it.
func TestScaleDownBrokenPush_AScaleToOneUnderAPartitionKeepsTheFailedInstanceAfterTheCorrection(t *testing.T) {
	surge, recreate := workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyRecreatePod
	cfg := brokenPushConfig{scaleConfig: scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: surge, decode: recreate, partition: 2}}}
	w := newScaleWorld(t, cfg.scaleConfig)
	m := newBrokenPushModel(w, cfg, false)
	m.prepare()
	w.reachIdle()
	idle := w.snapshot()
	snaps := m.captureMoments(idle, wayUnpullable)
	if snaps[pushAtPending] == nil {
		t.Fatalf("the first replacement never stood: %s", w.picture())
	}
	w.restore(snaps[pushAtPending])
	m.way = wayUnpullable
	m.applyMove(brokenPushMove{kind: downToOne, side: 0})
	m.beginReadings()
	if !m.playOutReading() {
		t.Fatalf("the world did not settle after the scale: %s", w.picture())
	}
	m.correct()
	settled := m.playOutReading()
	if settled && !w.complete() && m.releaseHeld() > 0 {
		settled = m.playOutReading()
	}
	if !settled {
		t.Fatalf("the world did not settle after the correction: %s", w.picture())
	}
	prefill := w.prefill()
	if w.complete() || !m.partitionHoldsAFailedInstance() {
		t.Fatalf("the picture moved: the roll ends %s; if the partition no longer holds a failed Instance after the correction, remove the known class and this lock", w.picture())
	}
	t.Logf("after the correction the prefill side holds: %s", prefill.h.hold.Reason)
}

package workload_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Moving an instance off its node.

// TestReconcile_SkipsMigrateWhenModeNever asserts the dispatcher
// short-circuits the migration pass when plan.MigrationMode==never,
// even with a dispatchable non-terminal Manual record present.
func TestReconcile_SkipsMigrateWhenModeNever(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.Migrations = []types.MigrationRecord{{
		RequestUUID: "u-never", Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
	}}
	migrationMutated := false
	in.MutateMigration = func(_ context.Context, _ string, _ func(*types.MigrationRecord) bool) error {
		migrationMutated = true
		return nil
	}
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeNever

	_, err := workload.Reconcile(context.Background(), deps, in, plan, desiredRevisionForTest(t, c, in))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if migrationMutated {
		t.Errorf("migration pass must NOT fire when MigrationMode=never")
	}
}

// TestReconcile_MigrationWorkSelection is the structural work-loop
// contract: the dispatcher selects ONLY non-terminal Manual records.
// Terminal records (any trigger) and Auto records (born terminal —
// Relocated) are records, never work; they must never be picked even
// when they are the only records present. The exclusion is structural
// (phase and trigger), not a reason-string filter.
func TestReconcile_MigrationWorkSelection(t *testing.T) {
	scheme := makeScheme(t)

	terminalAndAuto := []types.MigrationRecord{
		// Terminal Manual — finished work, never re-picked.
		{RequestUUID: "u-done", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseCompleted, SourceInstance: 0},
		// Terminal Manual failure — same.
		{RequestUUID: "u-failed", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseFailed, SourceInstance: 0},
		// Auto relocation record — born terminal, structurally excluded.
		{RequestUUID: "u-auto", Trigger: types.MigrationTriggerAuto,
			Phase: types.MigrationPhaseRelocated, SourceInstance: 0},
	}
	if rec := types.NextManualMigration(terminalAndAuto); rec != nil {
		t.Fatalf("terminal/Auto records must never be selected as work; picked %q", rec.RequestUUID)
	}

	// Dispatcher-level proof: with only terminal/Auto records the
	// migration pass performs zero record mutations.
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	in := minimalInput(t)
	in.ObservedState.Migrations = terminalAndAuto
	migrationMutated := false
	in.MutateMigration = func(_ context.Context, _ string, _ func(*types.MigrationRecord) bool) error {
		migrationMutated = true
		return nil
	}
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeAuto
	if _, err := workload.Reconcile(context.Background(), types.Deps{Client: c}, in, plan, desiredRevisionForTest(t, c, in)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if migrationMutated {
		t.Errorf("terminal/Auto records must not reach the executor")
	}

	// Positive control: a non-terminal Manual record IS selected — and
	// the oldest StartedAt wins when several are in flight.
	older := metav1.NewTime(fixedMigrationTime())
	newer := metav1.NewTime(fixedMigrationTime().Add(time.Minute))
	work := append(append([]types.MigrationRecord(nil), terminalAndAuto...),
		types.MigrationRecord{RequestUUID: "u-newer", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0, StartedAt: newer},
		types.MigrationRecord{RequestUUID: "u-older", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseSurgePending, SourceInstance: 0, StartedAt: older},
	)
	rec := types.NextManualMigration(work)
	if rec == nil || rec.RequestUUID != "u-older" {
		t.Fatalf("expected oldest non-terminal Manual record u-older, got %+v", rec)
	}
}

// TestReconcile_FreshMigrateOnNonReadySource_FallsThroughToUpdate pins
// the Migrate-defer fall-through: when a fresh Accepted
// migration record exists (no surge allocated, no stamped Operation)
// but the source InstanceStatus is NOT in a state where Migrate can
// accept it (Phase=Updating, Creating, Restarting, or any Operation !=
// Migrate in flight), Migrate defers without taking ownership. The
// dispatcher MUST then fall through to the Update / Create passes so
// the in-flight op can converge — otherwise the dispatcher loops
// indefinitely in the Migrate-defer branch, the in-flight Update never
// completes, and the source never reaches Ready so the migration can
// never proceed (silent deadlock).
//
// Shape: a spec edit (NodeAffinity on the Engine PodSpec, say) while the
// source pod is Running fires Update (Phase=Updating), and a migration
// request is accepted into status.migrations before the Update
// converges. The dispatcher picks the record; Migrate sees
// Phase=Updating and returns done=false without stamping. Without the
// fall-through the dispatcher would requeue at MigrateRequeueInterval
// indefinitely and Update would never run.
//
// Test shape: instrument MutateInstance to count calls. Without the
// fall-through: zero mutations (Migrate's defer doesn't mutate; Update
// never runs). With it: Update fires and at minimum touches
// MutateInstance to stamp Op.Step=Surge.
func TestReconcile_FreshMigrateOnNonReadySource_FallsThroughToUpdate(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// Phase=Updating: an in-flight Update from a recent spec edit
		// (e.g., adding NodeAffinity to ISVC PodSpec). Migrate's fresh-
		// request branch defers because source.Phase != Ready.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev"},
	}
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain}
	plan.MigrationMode = types.MigrationModeAuto

	// A fresh Accepted record — the dispatcher does NOT pre-check source
	// state; that's Migrate's job. The point of the test is the
	// post-Migrate fall-through.
	in.ObservedState.Migrations = []types.MigrationRecord{{
		RequestUUID:    "fresh-uuid-during-update",
		Trigger:        types.MigrationTriggerManual,
		Phase:          types.MigrationPhaseAccepted,
		SourceInstance: 0,
		FromNode:       "node5",
	}}

	// Count MutateInstance calls to detect Update firing. Migrate's
	// defer path doesn't mutate; Update's stamp does, so a dispatcher
	// that falls through to Update leaves the count > 0.
	mutateCount := 0
	in.MutateInstance = func(_ context.Context, _ int32, fn func(*types.InstanceStatus) bool) error {
		mutateCount++
		// Apply mutation against the seeded ObservedState so subsequent
		// reads inside the same reconcile see the result.
		for i := range in.ObservedState.InstanceStatuses {
			if in.ObservedState.InstanceStatuses[i].Index == 0 {
				_ = fn(&in.ObservedState.InstanceStatuses[i])
				break
			}
		}
		return nil
	}

	// Provide a non-nil target so the Update loop is considered.
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	_, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		// Per-op machines (Update's surge body) can error against the
		// empty fake client (no CRs, no pods to drain). The contract this
		// test pins is the dispatcher-level fall-through, not the op-body
		// success. Log and continue to the load-bearing assertion.
		t.Logf("Reconcile op error (expected against empty fake client): %v", err)
	}

	// Load-bearing assertion: MutateInstance was called at least once,
	// which means the dispatcher reached the Update pass after Migrate
	// deferred. A dispatcher that returned on Migrate's silent defer
	// would leave mutateCount at 0.
	if mutateCount == 0 {
		t.Errorf("expected dispatcher to fall through to Update after Migrate deferred; MutateInstance was never called (silent Migrate-defer deadlock)")
	}
}

// parkedDrainFixture wires a Reconcile input whose Manual record u-parked
// is Draining on a source pod the kubelet is not removing: the pod is
// Terminating (finalizer-pinned so the fake client keeps the object) and
// the fixture clock runs an hour past its deletion, so the pod is well
// past its own deadline. Its serving surge sits at index 1. withQueued
// adds u-queued, a fresh Manual request for the steady Instance at index
// 2, whose recorded revision the fake client carries so the request can
// allocate its surge.
type parkedDrainFixture struct {
	client       client.Client
	deps         types.Deps
	input        types.ReconcileInput
	plan         types.ComponentPlan
	records      []types.MigrationRecord
	parkedSource *corev1.Pod
}

func newParkedDrainFixture(t *testing.T, withQueued bool) *parkedDrainFixture {
	t.Helper()
	const parked, queued = "u-parked", "u-queued"
	const queuedRevision = "llama-70b-engine-revb"
	scheme := makeScheme(t)

	parkedSource := enginePod("llama-70b", "prod", 0)
	parkedSource.Spec.NodeName = "node-a"
	parkedSource.Finalizers = []string{"example.com/hold"}
	parkedSurge := enginePod("llama-70b", "prod", 1)
	parkedSurge.Spec.NodeName = "node-c"
	queuedSource := enginePod("llama-70b", "prod", 2)
	queuedSource.Spec.NodeName = "node-b"
	queuedSource.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
	raw, err := json.Marshal(revision.DataPayload{PodSpec: &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
	}})
	if err != nil {
		t.Fatalf("marshal revision payload: %v", err)
	}
	queuedCR := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: queuedRevision, Namespace: "prod"}}
	queuedCR.Data.Raw = raw
	// The nodes the pods are bound to exist: a pod on a Node the cluster
	// does not hold is read as gone, which is not this fixture's story.
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(parkedSource, parkedSurge, queuedSource, queuedCR,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-c"}}).Build()
	if err := c.Delete(context.Background(), parkedSource); err != nil {
		t.Fatalf("delete the parked source pod: %v", err)
	}
	clk := clocktesting.NewFakeClock(time.Now().Add(time.Hour))
	now := clk.Now()

	f := &parkedDrainFixture{
		client:       c,
		deps:         types.Deps{Client: c, Clock: clk, Expectations: types.NewExpectations()},
		parkedSource: parkedSource,
	}
	surgeIdx := int32(1)
	f.records = []types.MigrationRecord{{
		RequestUUID: parked, Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseDraining, SourceInstance: 0, SurgeInstance: &surgeIdx, FromNode: "node-a",
		StartedAt: metav1.NewTime(now.Add(-time.Hour)), Deadline: metav1.NewTime(now.Add(time.Hour)),
	}}
	if withQueued {
		f.records = append(f.records, types.MigrationRecord{
			RequestUUID: queued, Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 2, FromNode: "node-b",
			StartedAt: metav1.NewTime(now.Add(-time.Minute)), Deadline: metav1.NewTime(now.Add(time.Hour)),
		})
	}

	in := minimalInput(t)
	in.Clock = clk
	in.MigrationAudit = &types.MigrationAuditPolicy{MaxInFlight: 3, MaxPerWindow: 10, Window: time.Hour}
	migratePin := func(uuid string) *types.InstanceOperation {
		return &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: uuid}
	}
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "llama-70b-engine-reva", Operation: migratePin(parked)},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating, Operation: migratePin(parked)},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: queuedRevision},
	}
	in.ObservedState.Migrations = append([]types.MigrationRecord(nil), f.records...)
	in.MutateMigration = func(_ context.Context, uuid string, mutate func(*types.MigrationRecord) bool) error {
		for i := range f.records {
			if f.records[i].RequestUUID == uuid {
				r := f.records[i]
				if mutate(&r) {
					f.records[i] = r
				}
				return nil
			}
		}
		return nil
	}
	f.input = in
	f.plan = types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      2,
		MigrationMode: types.MigrationModeAuto,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	return f
}

func (f *parkedDrainFixture) record(t *testing.T, uuid string) types.MigrationRecord {
	t.Helper()
	for _, r := range f.records {
		if r.RequestUUID == uuid {
			return r
		}
	}
	t.Fatalf("record %s missing", uuid)
	return types.MigrationRecord{}
}

// TestReconcile_ParkedDrainTendsTheRecordAndDispatchesTheNext pins the
// dispatch-head rule at the dispatcher: a Draining record whose source
// pod is Terminating past its own deletion deadline is parked on a
// kubelet that is not removing the pod, and a parked record must not
// hold the head. The pass still tends it — the drive re-reads the pair
// and runs the escalation it is configured for — but the queued Manual
// request behind it is dispatched in the same pass: its surge index is
// allocated while the parked record keeps its Draining phase and its
// pods untouched.
//
// Cells: instance/Migrate/CreateSurge/spec.migrateRequest/before
func TestReconcile_ParkedDrainTendsTheRecordAndDispatchesTheNext(t *testing.T) {
	f := newParkedDrainFixture(t, true)
	if _, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, nil); err != nil {
		// The queued request's surge materialization runs against a
		// minimal fake client; the contract pinned here is the dispatch
		// that precedes it.
		t.Logf("Reconcile op error (tolerated against the minimal fake client): %v", err)
	}

	if got := f.record(t, "u-queued"); !got.SurgeAllocated() || got.Phase != types.MigrationPhaseSurgePending {
		t.Fatalf("the queued request must dispatch behind the parked record; got %+v", got)
	}
	if got := f.record(t, "u-parked"); got.Phase != types.MigrationPhaseDraining {
		t.Fatalf("the parked record keeps its Draining phase; got %+v", got)
	}
	live := &corev1.Pod{}
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.parkedSource), live); err != nil {
		t.Fatalf("the parked source pod is left to its kubelet, never force-deleted without a policy: %v", err)
	}
}

// A record waiting on its source teardown with nothing queued behind it
// is still a migration in flight, and it still paces the pass at the
// Migrate interval. It does not end the pass: it waits on a kubelet, not
// on anything the engine does, so the Create pass runs beside the pair it
// owns and a newly planned index is materialized without waiting for it.
func TestReconcile_DrainWaitingOnItsKubeletAloneLetsTheCreatePassRun(t *testing.T) {
	f := newParkedDrainFixture(t, false)
	createReached := false
	f.input.MutateInstance = func(_ context.Context, idx int32, _ func(*types.InstanceStatus) bool) error {
		if idx == 2 {
			createReached = true
		}
		return nil
	}
	// Index 2 has neither a row nor a pod, so the Create pass materializes
	// it when it runs.
	f.input.ObservedState.InstanceStatuses = f.input.ObservedState.InstanceStatuses[:2]
	if err := f.client.Delete(context.Background(), enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, 2)); err != nil {
		t.Fatalf("empty index 2: %v", err)
	}
	res, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, desiredRevisionForTest(t, f.client, f.input))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != testRequeueIntervals.Operation {
		t.Fatalf("a record waiting on its kubelet still paces the pass at the Migrate interval; got %+v", res)
	}
	if !createReached {
		t.Fatalf("a record waiting on its kubelet lets the Create pass run beside it")
	}
	if got := f.record(t, "u-parked"); got.Phase != types.MigrationPhaseDraining {
		t.Fatalf("the waiting record keeps its Draining phase; got %+v", got)
	}
}

// teardownWaitFixture is a four-Instance engine under SurgeThenDrain maxSurge
// 1 whose Instance 0 is being moved: the replacement serves at index 4,
// the source pod sits Terminating on a node whose kubelet is gone, and the
// record reads Draining. With the source pod past its own deletion
// deadline the move waits on that kubelet; inFlight leaves the pod inside
// its grace, which is a move still making progress. Instances 1 to 3 serve the prior
// revision. replicas above 4 plans the extra indices after the pair's.
type teardownWaitFixture struct {
	client  client.Client
	deps    types.Deps
	input   types.ReconcileInput
	plan    types.ComponentPlan
	target  *appsv1.ControllerRevision
	records []types.MigrationRecord
	// created lists the indices the Create pass wrote, in order.
	created []int32
}

const teardownWaitUUID = "u-teardown-wait"

func newTeardownWaitFixture(t *testing.T, replicas int32, inFlight bool) *teardownWaitFixture {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clocktesting.NewFakeClock(now)
	in := minimalInput(t)
	in.Clock = clk
	in.DesiredSpec.Replicas = replicas
	in.MigrationAudit = &types.MigrationAuditPolicy{MaxInFlight: 3, MaxPerWindow: 10, Window: time.Hour}

	prior := in.Key.OwnerName + "-engine-priorrev"
	stored := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(teardownWaitObjects(t, in, prior, inFlight)...).Build()
	c := oldPodView{Client: stored, pod: enginePod(in.Key.OwnerName, in.Key.Namespace, teardownWaitSourceIdx).Name}

	f := &teardownWaitFixture{
		client: c,
		deps:   types.Deps{Client: c, Clock: clk, Expectations: types.NewExpectations()},
	}
	in.ObservedState.InstanceStatuses = teardownWaitRows(prior)
	f.records = []types.MigrationRecord{teardownWaitRecord(now)}
	in.ObservedState.Migrations = append([]types.MigrationRecord(nil), f.records...)
	f.input = in
	f.routeWrites()
	f.plan = teardownWaitPlan(replicas)
	f.target = desiredRevisionForTest(t, c, f.input)
	return f
}

// The fake client keeps the source pod visible while its kubelet is gone.
// The source is overdue unless inFlight leaves it inside its deletion grace.
// The replacement serves through its routed Service in both cases.
func teardownWaitObjects(t *testing.T, in types.ReconcileInput, prior string, inFlight bool) []client.Object {
	t.Helper()
	now := in.Clock.Now()
	source := enginePod(in.Key.OwnerName, in.Key.Namespace, 0)
	source.Spec.NodeName = "node-a"
	source.Finalizers = []string{terminationFinalizer}
	deadline := now.Add(-time.Minute)
	if inFlight {
		deadline = now.Add(time.Minute)
	}
	deleted := metav1.NewTime(deadline)
	source.DeletionTimestamp = &deleted
	priorPayload, err := json.Marshal(revision.DataPayload{PodSpec: &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
	}})
	if err != nil {
		t.Fatalf("marshal revision payload: %v", err)
	}
	priorCR := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: prior, Namespace: in.Key.Namespace}}
	priorCR.Data.Raw = priorPayload
	// The node the source pod is bound to exists with its kubelet gone: a pod
	// on a Node the cluster does not hold is read as gone, which is not this
	// fixture's story.
	objs := []client.Object{source, priorCR, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}}
	for _, idx := range []int32{1, 2, 3, 4} {
		objs = append(objs, servingEnginePod(idx))
	}
	// The replacement is in rotation: its routed Service lists it as a
	// Ready endpoint, which the move's tail gate reads every pass.
	replacement := servingEnginePod(4)
	ready := true
	return append(objs, &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: "replacement-slice", Namespace: in.Key.Namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: query.PerRevisionServiceName(in.Key.OwnerName, types.ComponentEngine, replacement.Labels[query.LabelRevisionHash])},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.0.0.4"},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: replacement.Namespace, Name: replacement.Name},
		}},
	})
}

// The pair of the fixture's move: Instance 0 is the source, index 4 the
// replacement.
const (
	teardownWaitSourceIdx int32 = 0
	teardownWaitSurgeIdx  int32 = 4
)

// teardownWaitMove is the move's operation as one row of the pair carries
// it, naming the other row as its sibling.
func teardownWaitMove(sibling int32) *types.InstanceOperation {
	return &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: teardownWaitUUID, SurgeIndex: &sibling}
}

// teardownWaitRows is the Component's status: the source Migrating on the
// prior revision, Instances 1 to 3 Ready on it, and the replacement
// Creating with its one pod Ready and available.
func teardownWaitRows(prior string) []types.InstanceStatus {
	return []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: prior, Operation: teardownWaitMove(teardownWaitSurgeIdx)},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: prior},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: prior},
		{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: prior},
		{Index: 4, Incarnation: 1, Phase: types.InstancePhaseCreating, Operation: teardownWaitMove(teardownWaitSourceIdx), PodCount: 1, ReadyPodCount: 1, AvailablePodCount: 1},
	}
}

// teardownWaitRecord is the move's record, Draining for an hour with an
// hour left before its deadline.
func teardownWaitRecord(now time.Time) types.MigrationRecord {
	surgeIdx := teardownWaitSurgeIdx
	return types.MigrationRecord{
		RequestUUID: teardownWaitUUID, Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseDraining, SourceInstance: teardownWaitSourceIdx, SurgeInstance: &surgeIdx, FromNode: "node-a",
		StartedAt: metav1.NewTime(now.Add(-time.Hour)), Deadline: metav1.NewTime(now.Add(time.Hour)),
	}
}

// routeWrites lands the pass's writes in the fixture: a record mutation on
// the record with that uuid in f.records, a row mutation on the row with
// that index, and a mutation of an index with no row creates the row and
// notes the index in created.
func (f *teardownWaitFixture) routeWrites() {
	f.input.MutateMigration = func(_ context.Context, uuid string, mutate func(*types.MigrationRecord) bool) error {
		for i := range f.records {
			if f.records[i].RequestUUID == uuid {
				r := f.records[i]
				if mutate(&r) {
					f.records[i] = r
				}
				return nil
			}
		}
		return nil
	}
	f.input.MutateInstance = func(_ context.Context, idx int32, fn func(*types.InstanceStatus) bool) error {
		for i := range f.input.ObservedState.InstanceStatuses {
			if f.input.ObservedState.InstanceStatuses[i].Index == idx {
				_ = fn(&f.input.ObservedState.InstanceStatuses[i])
				return nil
			}
		}
		row := types.InstanceStatus{Index: idx}
		if fn(&row) {
			f.created = append(f.created, idx)
			f.input.ObservedState.InstanceStatuses = append(f.input.ObservedState.InstanceStatuses, row)
		}
		return nil
	}
}

// teardownWaitPlan plans the engine under SurgeThenDrain maxSurge 1 with
// the pair's two indices beside the count, the way the planner keeps a
// move's replacement above the replica cap; a count above four plans the
// next free indices after them.
func teardownWaitPlan(replicas int32) types.ComponentPlan {
	plan := types.ComponentPlan{
		Component:            types.ComponentEngine,
		Replicas:             replicas,
		MigrationMode:        types.MigrationModeAuto,
		InstanceReadyTimeout: 30 * time.Minute,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(1), MaxUnavailable: intOrStringInt(0)},
		},
	}
	indices := []int32{0, 1, 2, 3, 4}
	for idx := int32(5); idx <= replicas; idx++ {
		indices = append(indices, idx)
	}
	for _, idx := range indices {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	return plan
}

// keepRunningRevision puts every serving Instance on the target, so the
// pass carries no push.
func (f *teardownWaitFixture) keepRunningRevision() {
	for i := range f.input.ObservedState.InstanceStatuses {
		if f.input.ObservedState.InstanceStatuses[i].Phase == types.InstancePhaseReady {
			f.input.ObservedState.InstanceStatuses[i].RunningRevision = f.target.Name
		}
	}
}

func (f *teardownWaitFixture) pass(t *testing.T) ctrl.Result {
	t.Helper()
	res, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return res
}

// started lists the serving Instances whose row now carries an Update.
func (f *teardownWaitFixture) started() []int32 {
	var out []int32
	for _, idx := range []int32{1, 2, 3} {
		if row := f.input.ObservedState.Instance(idx); row != nil && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
			out = append(out, idx)
		}
	}
	return out
}

// requirePairKept fails unless both rows of the move still carry its
// operation and the record still reads Draining.
func (f *teardownWaitFixture) requirePairKept(t *testing.T) {
	t.Helper()
	source := f.input.ObservedState.Instance(0)
	if source == nil || source.Phase != types.InstancePhaseMigrating || source.Operation == nil || source.Operation.Type != types.InstanceOperationMigrate {
		t.Fatalf("the source row stays the move's; got %+v", source)
	}
	surge := f.input.ObservedState.Instance(4)
	if surge == nil || surge.Phase != types.InstancePhaseCreating || surge.Operation == nil || surge.Operation.Type != types.InstanceOperationMigrate {
		t.Fatalf("the replacement row stays the move's; got %+v", surge)
	}
	if got := f.records[0]; got.Phase != types.MigrationPhaseDraining {
		t.Fatalf("the record keeps its Draining phase; got %+v", got)
	}
}

// Four Instances serve version 1 and the move of Instance 0 waits on a
// kubelet that is gone: its source pod is Terminating past its own
// deletion deadline on that node, and nothing but that kubelet or an
// operator can remove it. The operator pushes version 2: one of the other three Instances
// starts its surge under the budget of one in the same pass, while the
// pair's two rows and the record stay the move's. The operator raises the
// count from 4 to 6: the two new Instances are created in the same pass.
// The record still names its wait and keeps the pass's cadence.
//
// Cells: instance/Migrate/CreateSurge/spec.revision/before, instance/Migrate/SurgeTarget/spec.revision/before, instance/Migrate/CreateSurge/spec.replicasUp/before, instance/Migrate/SurgeTarget/spec.replicasUp/before
func TestReconcile_MoveWaitingOnItsKubeletYieldsToThePushAndTheScaleUp(t *testing.T) {
	t.Run("push", func(t *testing.T) {
		f := newTeardownWaitFixture(t, 4, false)
		res := f.pass(t)
		if got := f.started(); len(got) != 1 {
			t.Fatalf("the push starts one Instance beside the waiting move under maxSurge 1; started %v", got)
		}
		f.requirePairKept(t)
		if msg := f.records[0].Message; !strings.Contains(msg, "parked on source teardown") || !strings.Contains(msg, oldPodOnlyAPerson) {
			t.Fatalf("the record must say who can remove the pod, got %q", msg)
		}
		if res.RequeueAfter <= 0 || res.RequeueAfter > testRequeueIntervals.Operation {
			t.Fatalf("the pass keeps the waiting record's cadence; got %+v", res)
		}
	})
	t.Run("scale-up", func(t *testing.T) {
		f := newTeardownWaitFixture(t, 6, false)
		f.keepRunningRevision()
		res := f.pass(t)
		if len(f.created) != 2 || f.created[0] != 5 || f.created[1] != 6 {
			t.Fatalf("the scale-up creates its two Instances beside the waiting move; created %v", f.created)
		}
		for _, idx := range []int32{5, 6} {
			pod := &corev1.Pod{}
			key := client.ObjectKey{Namespace: f.input.Key.Namespace, Name: enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, idx).Name}
			if err := f.client.Get(context.Background(), key, pod); err != nil {
				t.Fatalf("the new Instance %d has its pod requested: %v", idx, err)
			}
		}
		f.requirePairKept(t)
		if res.RequeueAfter <= 0 || res.RequeueAfter > testRequeueIntervals.Operation {
			t.Fatalf("the pass keeps the waiting record's cadence; got %+v", res)
		}
	})
}

// The same move with its source pod still inside its deletion grace is a
// move making progress: it serializes the Component's pass, so a push
// starts nothing and a scale-up creates nothing until the move ends.
func TestReconcile_MoveInFlightStillSerializesThePass(t *testing.T) {
	t.Run("push", func(t *testing.T) {
		f := newTeardownWaitFixture(t, 4, true)
		res := f.pass(t)
		if got := f.started(); len(got) != 0 {
			t.Fatalf("a move in flight ends the pass ahead of the roll; started %v", got)
		}
		f.requirePairKept(t)
		if res.RequeueAfter != testRequeueIntervals.Operation {
			t.Fatalf("a move in flight paces the pass at the Migrate interval; got %+v", res)
		}
	})
	t.Run("scale-up", func(t *testing.T) {
		f := newTeardownWaitFixture(t, 6, true)
		f.keepRunningRevision()
		res := f.pass(t)
		if len(f.created) != 0 {
			t.Fatalf("a move in flight ends the pass ahead of the Create pass; created %v", f.created)
		}
		f.requirePairKept(t)
		if res.RequeueAfter != testRequeueIntervals.Operation {
			t.Fatalf("a move in flight paces the pass at the Migrate interval; got %+v", res)
		}
	})
}

// A pause does not spend a move's window. Three single-pod Instances serve
// version 1 under a thirty-minute ready timeout. The operator asks the third
// off its node, the move surges a replacement whose readiness probe never
// passes, and ten seconds later the operator pauses the Component. The
// pause clears the record's deadline with the deadlines of the move's two
// rows. Thirty-one minutes under the pause pass. The first pass after the
// pause clears keeps the move open: its record reads SurgePending with a
// full window measured from that pass. The move closes Failed only when
// that window runs out, with the source back at Ready. The deadline step
// the InferenceReplica reconciler runs around every pass runs here too.
//
// Cells: instance/Migrate/CreateSurge/spec.pauseTrue/before, instance/Migrate/CreateSurge/spec.unpause/before, instance/Migrate/SurgeTarget/spec.pauseTrue/before, instance/Migrate/SurgeTarget/spec.unpause/before, instance/Migrate/CreateSurge/timer.migrationDeadline/before
func TestReconcile_MovePausedPastItsWindowKeepsTheMoveAndRunsAFreshWindow(t *testing.T) {
	const move = "move-off-node"
	const moved = int32(2)
	const window = 30 * time.Minute
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.routed = true
	h.replicas = 3
	h.lifecycle = types.Lifecycle{InstanceReadyTimeout: &metav1.Duration{Duration: window}}
	h.useNodes("node-a", "node-b", "node-c", "node-d")
	h.migrationAudit = &types.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 10, Window: time.Hour}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("the Component never settled on v1")
	}

	// The adapter's deadline step: under the pause every row is held and
	// the move records follow; a released clock starts again from now.
	holdDeadlines := func(paused bool) {
		t.Helper()
		in := h.buildInput()
		rows := h.irStatuses()
		held := map[int32]bool{}
		if paused {
			for _, row := range rows {
				held[row.Index] = true
			}
		}
		if err := escalation.ReconcileGatedDeadlines(h.ctx, in, rows, held, window); err != nil {
			t.Fatalf("ReconcileGatedDeadlines: %v", err)
		}
		if err := escalation.ReconcilePausedMigrationDeadlines(h.ctx, in, paused, window); err != nil {
			t.Fatalf("ReconcilePausedMigrationDeadlines: %v", err)
		}
	}
	// passLikeTheAdapter runs one reconcile the way the InferenceReplica
	// reconciler does: the clocks are held before a paused pass and settled
	// after every pass. The test moves the clock itself between passes.
	passLikeTheAdapter := func() {
		t.Helper()
		if h.desired.Paused {
			holdDeadlines(true)
		}
		if _, err := h.pass(); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		holdDeadlines(h.desired.Paused)
	}

	// The move is admitted and surges its replacement, which never passes
	// its readiness probe.
	h.requestMove(move, moved)
	h.migration(move).Deadline = metav1.NewTime(h.clk.Now().Add(window))
	passLikeTheAdapter()
	rec := h.migration(move)
	if rec.Phase != types.MigrationPhaseSurgePending || rec.SurgeInstance == nil {
		h.dumpState("after the move request")
		t.Fatalf("the move must be admitted at once; got %+v", *rec)
	}
	replacement := h.podsOf(*rec.SurgeInstance)
	if len(replacement) == 0 {
		h.dumpState("after the move request")
		t.Fatalf("the move created no replacement pod at index %d", *rec.SurgeInstance)
	}
	for _, pod := range replacement {
		h.readinessFails[pod.UID] = true
	}

	// Ten seconds later the operator pauses the Component: the record's
	// clock is cleared with the pair's.
	h.clk.Step(10 * time.Second)
	h.desired.Paused = true
	passLikeTheAdapter()
	if rec = h.migration(move); rec.Phase != types.MigrationPhaseSurgePending || !rec.Deadline.IsZero() {
		t.Fatalf("under the pause the record must stand SurgePending with no deadline; got %+v", *rec)
	}

	// Thirty-one minutes pass under the pause: the move stands.
	h.clk.Step(window + time.Minute)
	passLikeTheAdapter()
	if rec = h.migration(move); rec.Phase.Terminal() || !rec.Deadline.IsZero() {
		t.Fatalf("a paused pass changed the record; got %+v", *rec)
	}

	// The pause clears. The first pass keeps the move and gives it a full
	// window measured from this pass; the source is still being moved.
	h.desired.Paused = false
	cleared := h.clk.Now()
	passLikeTheAdapter()
	rec = h.migration(move)
	if rec.Phase.Terminal() {
		t.Fatalf("the move was closed in the pass the pause cleared: %s", rec.Message)
	}
	if rec.Phase != types.MigrationPhaseSurgePending {
		t.Fatalf("the move must still read SurgePending after the pause; got %+v", *rec)
	}
	if want := cleared.Add(window); !rec.Deadline.Time.Equal(want) {
		t.Fatalf("the move's deadline = %s, want %s: a full window from the pass the pause clears", rec.Deadline.Time, want)
	}
	if source := h.instance(moved); source == nil || source.Phase != types.InstancePhaseMigrating {
		t.Fatalf("the source must still be Migrating after the pause; got %+v", source)
	}

	// That window runs out with the replacement still not Ready: the expiry
	// closes the move and restores the source.
	h.clk.Step(window + time.Minute)
	passLikeTheAdapter()
	rec = h.migration(move)
	if rec.Phase != types.MigrationPhaseFailed || !strings.Contains(rec.Message, "deadline exceeded in phase SurgePending") {
		t.Fatalf("the move must close on the window measured from the unpause; got %+v", *rec)
	}
	if source := h.instance(moved); source == nil || source.Phase != types.InstancePhaseReady {
		t.Fatalf("the source must be restored to Ready when the move closes; got %+v", source)
	}
}

// A move's deadline comes due while another Instance's repair is in
// flight. Three single-pod Instances serve; the operator asks the third
// off its node, so a replacement is surged at a fourth index and never
// comes up; then the second Instance loses its pod, so the restart policy
// rebuilds it, and the rebuilt pod is still coming up when the move's
// deadline passes. The move is closed in the pass its deadline comes due:
// the record reads Failed naming the deadline, the source returns to
// Ready on the revision it kept serving, the replacement index is
// released and torn down, and the repair goes on untouched until its
// rebuilt pod serves. A repair in flight consumes the pass, so the expiry
// stands ahead of it.
//
// Cells: instance/Restart/Drain/timer.migrationDeadline/before, instance/Ready/timer.migrationDeadline/before, instance/Migrate/CreateSurge/timer.migrationDeadline/before, instance/Migrate/SurgeTarget/timer.migrationDeadline/before
func TestReconcile_MoveDeadlineDueBesideARepairClosesTheMoveThatPass(t *testing.T) {
	const move = "move-off-node"
	const repaired, moved = int32(1), int32(2)
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	h.atomicStatus = true
	h.routed = true
	h.replicas = 3
	recreate := types.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &recreate
	h.useNodes("node-a", "node-b", "node-c", "node-d")
	h.migrationAudit = &types.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 10, Window: time.Hour}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("initial create")
		t.Fatalf("the Component never settled on v1")
	}

	h.requestMove(move, moved)
	h.step()
	rec := h.migration(move)
	if rec == nil || rec.Phase != types.MigrationPhaseSurgePending || rec.SurgeInstance == nil {
		h.dumpState("after the move request")
		t.Fatalf("the move did not surge a replacement: %+v", rec)
	}
	replacement := *rec.SurgeInstance
	// The replacement runs but never passes its readiness probe, so the
	// move never gets past waiting for it. No repair reading acts on that
	// shape; only the clock moves the move.
	h.failReadiness(replacement, "")

	generation := h.instance(repaired).Incarnation
	h.losePods(repaired)
	h.step()
	row := h.instance(repaired)
	if row == nil || row.Phase != types.InstancePhaseRestarting || row.Operation == nil || row.Operation.Type != types.InstanceOperationRestart {
		h.dumpState("after the pod loss")
		t.Fatalf("the restart policy did not open a repair on instance %d: %+v", repaired, row)
	}
	if pods := h.podsOf(repaired); len(pods) != 1 || podConditionTrue(pods[0], corev1.PodReady) {
		h.dumpState("after the pod loss")
		t.Fatalf("instance %d should have one rebuilt pod still coming up; got %d pod(s)", repaired, len(pods))
	}
	if n := h.restartsRecorded(); n != 1 {
		t.Fatalf("restarts recorded = %d, want the one repair the pod loss opened: %v", n, h.events)
	}
	// The rebuilt pod runs but fails its readiness probe until the fault
	// is removed, so the repair stays in flight.
	h.failReadiness(repaired, "")

	// The deadline comes due with the rebuilt pod still coming up.
	h.migration(move).Deadline = metav1.NewTime(h.clk.Now().Add(-time.Second))
	h.events = nil
	h.step()
	rec = h.migration(move)
	if !rec.Phase.Terminal() {
		phaseAtDeadline := rec.Phase
		openPasses := 0
		for openPasses < 5 && !h.migration(move).Phase.Terminal() {
			h.step()
			openPasses++
		}
		stillOpen := !h.migration(move).Phase.Terminal()
		h.restoreReadiness(repaired, "")
		closedAfter := 0
		for closedAfter < 10 && !h.migration(move).Phase.Terminal() {
			h.step()
			closedAfter++
		}
		h.dumpState("the move outlived its deadline")
		t.Fatalf("the move read %s in the pass its deadline came due; still open after %d more passes with the repair in flight: %v; closed %d pass(es) after the rebuilt pod was let start, with the repair complete: %v (record %+v)",
			phaseAtDeadline, openPasses, stillOpen, closedAfter, !h.repairInFlight(), *h.migration(move))
	}
	if rec.Phase != types.MigrationPhaseFailed || rec.CompletedAt == nil ||
		rec.Message != "deadline exceeded in phase SurgePending: 0 of 1 replacement pods Available; waiting on pod llama-70b-engine-3-default-0 to be Ready" {
		t.Fatalf("the move must close Failed naming its deadline and its waiting pod; got %+v", *rec)
	}
	if !h.sawEventWith(types.EventReasonMigrationExpired, "deadline exceeded in phase SurgePending") {
		t.Fatalf("no MigrationExpired event named the deadline: %v", h.events)
	}
	if source := h.instance(moved); source == nil || source.Phase != types.InstancePhaseReady || source.Operation != nil || source.RunningRevision != h.revV1.Name {
		h.dumpState("after the expiry")
		t.Fatalf("the source must return to Ready on the revision it kept serving; got %+v", source)
	}
	if surge := h.instance(replacement); surge == nil || surge.Operation != nil {
		h.dumpState("after the expiry")
		t.Fatalf("the replacement index must be released by the expiry; got %+v", surge)
	}
	if row := h.instance(repaired); row == nil || row.Phase != types.InstancePhaseRestarting || row.Operation == nil ||
		row.Operation.Type != types.InstanceOperationRestart || row.Incarnation != generation+1 {
		h.dumpState("after the expiry")
		t.Fatalf("the repair must go on untouched beside the expiry; got %+v", row)
	}

	// The released replacement is torn down while the repair still waits.
	if !h.run(10, func() bool { return h.instance(replacement) == nil && len(podObjectsOf(h, replacement)) == 0 }) {
		h.dumpState("tearing down the replacement")
		t.Fatalf("the released replacement %d was not torn down", replacement)
	}
	if row := h.instance(repaired); row == nil || row.Phase != types.InstancePhaseRestarting || row.Incarnation != generation+1 {
		h.dumpState("after the teardown")
		t.Fatalf("the repair must still be the one that opened on the pod loss; got %+v", row)
	}

	// The rebuilt pod passes its readiness probe: the repair completes and
	// the Component is whole.
	h.restoreReadiness(repaired, "")
	if !h.run(20, func() bool { return h.settledOn(h.revV1, 3) }) {
		h.dumpState("after the rebuilt pod started")
		t.Fatalf("the Component never settled back on three Instances")
	}
	if row := h.instance(repaired); row.Incarnation != generation+1 {
		t.Fatalf("instance %d generation number = %d, want %d: the Instance is rebuilt once", repaired, row.Incarnation, generation+1)
	}
	if n := h.restartsRecorded(); n != 0 {
		t.Fatalf("%d repair(s) opened after the pod loss's, want none: %v", n, h.events)
	}
	if !h.sawEvent(types.EventReasonRestartCompleted) {
		t.Fatalf("the repair never reported complete: %v", h.events)
	}
}

// A move requested while a roll is in flight waits for the roll. Four
// single-pod Instances serve version 1 under SurgeThenDrain with a surge
// budget of two. The operator pushes version 2, so Instances 0 and 1
// surge replacements that run but stay not Ready, and then asks Instance
// 2 off its node. The request is recorded, and the record and one event
// say it waits for the roll. Its deadline does not run while the roll is
// in flight: thirty-one minutes later the record is still Accepted. Once
// both surge replacements are released the move starts on the next pass,
// ahead of the roll's next surge, with its deadline measured from then,
// and the push waits for the move as it always has.
//
// Cells: instance/Update/Surge/spec.migrateRequest/before, instance/Update/Surge/timer.migrationDeadline/before, instance/Ready/timer.migrationDeadline/before
func TestReconcile_MoveRequestedDuringARollWaitsUntilNoSurgeIsInFlight(t *testing.T) {
	const move = "move-off-node"
	const moved = int32(2)
	const window = 30 * time.Minute
	h := newMoveWaitsForRollHarness(t)
	moveWaitsForRollPush(t, h)
	moveWaitsForRollRequest(t, h, move, moved, window)
	moveWaitsForRollWindowPasses(t, h, move, window)
	surgesReleased := moveWaitsForRollSurgesReleased(t, h, move)
	moveWaitsForRollStarts(t, h, move, moved, window, surgesReleased)
	moveWaitsForRollFinishes(t, h, move)
}

// newMoveWaitsForRollHarness builds the story's Component: four single-pod
// Instances settled on version 1 under SurgeThenDrain with a surge budget of
// two, nodes for a move and a migration capacity policy.
func newMoveWaitsForRollHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	h.atomicStatus = true
	h.routed = true
	h.replicas = 4
	maxSurge := intstr.FromInt32(2)
	maxUnavailable := intstr.FromInt32(0)
	h.lifecycle = types.Lifecycle{
		UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
		// Long enough that the roll's own attempts outlive the move's
		// thirty-minute window.
		InstanceReadyTimeout: &metav1.Duration{Duration: 2 * time.Hour},
	}
	h.useNodes("node-a", "node-b", "node-c", "node-d", "node-e")
	h.migrationAudit = &types.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 10, Window: time.Hour}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 4) }) {
		h.dumpState("initial create")
		t.Fatalf("the Component never settled on v1")
	}
	return h
}

// moveWaitsForRollSurging counts the roll's surge replacements in flight.
func moveWaitsForRollSurging(h *recoveryHarness) int32 {
	return escalation.CurrentSurgeInFlight(h.irStatuses())
}

// moveWaitsForRollReplacementsReady lets the first two Instances'
// replacements pass readiness, or holds them short of it.
func moveWaitsForRollReplacementsReady(t *testing.T, h *recoveryHarness, ready bool) {
	t.Helper()
	for _, idx := range []int32{0, 1} {
		pods := h.podsOfOnImage(idx, fixedImage)
		if len(pods) == 0 {
			t.Fatalf("instance %d has no replacement on the pushed image", idx)
		}
		for _, pod := range pods {
			if ready {
				delete(h.readinessFails, pod.UID)
			} else {
				h.readinessFails[pod.UID] = true
			}
		}
	}
}

// moveWaitsForRollPush pushes version 2: the first two Instances surge
// replacements under the budget of two; the replacements run but never
// pass readiness, so the roll holds both slots.
func moveWaitsForRollPush(t *testing.T, h *recoveryHarness) {
	t.Helper()
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	if n := moveWaitsForRollSurging(h); n != 2 {
		h.dumpState("after the push")
		t.Fatalf("%d surge(s) in flight after the push, want 2", n)
	}
	moveWaitsForRollReplacementsReady(t, h, false)
}

// moveWaitsForRollRequest asks the Instance off its node while the roll's
// surges are in flight: the request is recorded with the window as its
// deadline, and the record and one event say the move waits for the roll.
func moveWaitsForRollRequest(t *testing.T, h *recoveryHarness, move string, moved int32, window time.Duration) {
	t.Helper()
	h.requestMove(move, moved)
	accepted := h.clk.Now()
	h.migration(move).Deadline = metav1.NewTime(accepted.Add(window))
	h.events = nil
	h.step()
	rec := h.migration(move)
	if rec.Phase != types.MigrationPhaseAccepted || rec.SurgeInstance != nil {
		h.dumpState("after the move request")
		t.Fatalf("the move must wait for the roll, not start beside it; got %+v", *rec)
	}
	if !strings.Contains(rec.Message, "waiting for the roll") || !strings.Contains(rec.Message, h.revFixed.Name) {
		t.Fatalf("the record must say it waits for the roll to %s; got %q", h.revFixed.Name, rec.Message)
	}
	if !h.sawEventWith(types.EventReasonMigrationDeferred, "waiting for the roll") {
		t.Fatalf("no event said the move waits for the roll: %v", h.events)
	}
}

// moveWaitsForRollWindowPasses lets thirty-one minutes pass with the roll
// still in flight. The window the request was accepted with is behind the
// record, and the record is still open: its deadline does not run while it
// waits for the roll, and a pass of the wait says nothing.
func moveWaitsForRollWindowPasses(t *testing.T, h *recoveryHarness, move string, window time.Duration) {
	t.Helper()
	h.clk.Step(window + time.Minute)
	h.events = nil
	h.step()
	rec := h.migration(move)
	if rec.Phase.Terminal() {
		t.Fatalf("the move was closed while the roll was in flight: %s", rec.Message)
	}
	if rec.Phase != types.MigrationPhaseAccepted || rec.SurgeInstance != nil {
		t.Fatalf("the move must still wait for the roll; got %+v", *rec)
	}
	if n := moveWaitsForRollSurging(h); n != 2 {
		h.dumpState("while the move waits")
		t.Fatalf("%d surge(s) in flight while the move waits, want the roll's 2", n)
	}
	if n := len(h.events); n != 0 {
		t.Fatalf("a pass of the wait raised %d event(s), want none: %v", n, h.events)
	}
}

// moveWaitsForRollSurgesReleased lets the replacements pass readiness: the
// roll's first two Instances promote and both surge slots are released. It
// returns the time of the release; the record has not moved yet.
func moveWaitsForRollSurgesReleased(t *testing.T, h *recoveryHarness, move string) time.Time {
	t.Helper()
	moveWaitsForRollReplacementsReady(t, h, true)
	if !h.run(20, func() bool { return moveWaitsForRollSurging(h) == 0 }) {
		h.dumpState("the roll never released its surges")
		t.Fatalf("the roll's surges were never released")
	}
	surgesReleased := h.clk.Now()
	if rec := h.migration(move); rec.Phase != types.MigrationPhaseAccepted {
		t.Fatalf("the move changed phase before the pass after the surges were released; got %+v", *rec)
	}
	return surgesReleased
}

// moveWaitsForRollStarts runs the pass after the release: the move starts,
// its replacement is allocated and its deadline is the accepted window
// measured from the surges' release. The push waits for the move, so no
// further surge opens in that pass.
func moveWaitsForRollStarts(t *testing.T, h *recoveryHarness, move string, moved int32, window time.Duration, surgesReleased time.Time) {
	t.Helper()
	h.step()
	rec := h.migration(move)
	if rec.Phase != types.MigrationPhaseSurgePending || rec.SurgeInstance == nil {
		h.dumpState("the pass after the surges were released")
		t.Fatalf("the move must start in the pass after the surges were released; got %+v", *rec)
	}
	if rec.Deadline.Time.Before(surgesReleased.Add(window)) {
		t.Fatalf("the move's deadline = %s, want at least %s: the window measured from the surges' release", rec.Deadline.Time, surgesReleased.Add(window))
	}
	if n := moveWaitsForRollSurging(h); n != 0 {
		h.dumpState("the pass after the surges were released")
		t.Fatalf("%d surge(s) opened beside the move, want none: the push waits for the move", n)
	}
	if source := h.instance(moved); source == nil || source.Phase != types.InstancePhaseMigrating {
		t.Fatalf("the source must be Migrating once the move starts; got %+v", source)
	}
}

// moveWaitsForRollFinishes drives the move to completion; the roll then
// finishes on every Instance.
func moveWaitsForRollFinishes(t *testing.T, h *recoveryHarness, move string) {
	t.Helper()
	if !h.run(60, func() bool { return h.migration(move).Phase.Terminal() }) {
		h.dumpState("the move never finished")
		t.Fatalf("the move did not finish; record=%+v", *h.migration(move))
	}
	if rec := h.migration(move); rec.Phase != types.MigrationPhaseCompleted {
		t.Fatalf("the move must complete; got %+v", *rec)
	}
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, 4) }) {
		h.dumpState("the roll never finished")
		t.Fatalf("the push did not land on every Instance after the move")
	}
}

func refuseMigrationWrites(_ context.Context, _ string, _ func(*types.MigrationRecord) bool) error {
	return errMigrationWriteRefused
}

func TestReconcile_MigratePassReturnPaths(t *testing.T) {
	rows := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"a move waiting on its teardown that finishes ends the pass with a bare requeue", migratePassTeardownWaitFinishes},
		{"a head move that finishes ends the pass with a bare requeue", migratePassHeadFinishes},
		{"a move waiting on its teardown that fails ends the pass with its error", migratePassTeardownWaitFails},
		{"a head move that fails ends the pass with its error", migratePassHeadFails},
		{"a roll wait that fails to record ends the pass with its error", migratePassRollWaitFails},
		{"a teardown wait alone still paces the pass", migratePassTeardownWaitPaces},
		{"every teardown wait is driven in order", migratePassEveryTeardownWaitInOrder},
		{"no move requests write no migration record", migratePassQuietWithoutMoves},
	}
	for _, row := range rows {
		t.Run(row.name, row.run)
	}
}

func (f *teardownWaitFixture) requestSecondMove() {
	queued := types.MigrationRecord{
		RequestUUID: "u-queued-behind", Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseAccepted, SourceInstance: 1, FromNode: "node-b",
		StartedAt: metav1.NewTime(f.input.Clock.Now()),
	}
	f.records = append(f.records, queued)
	f.input.ObservedState.Migrations = append(f.input.ObservedState.Migrations, queued)
}

func migratePassTeardownWaitFinishes(t *testing.T) {
	t.Helper()
	f := newTeardownWaitFixture(t, 4, false)
	// The cache still lists the terminating source. A live read sees that it has gone.
	prior := f.input.Key.OwnerName + "-engine-priorrev"
	gone := enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, teardownWaitSourceIdx).Name
	var liveObjects []client.Object
	for _, obj := range teardownWaitObjects(t, f.input, prior, false) {
		if obj.GetName() == gone {
			continue
		}
		liveObjects = append(liveObjects, obj)
	}
	f.deps.APIReader = fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(liveObjects...).Build()
	f.requestSecondMove()
	res, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("a finished move ends the pass with a bare requeue; got %+v", res)
	}
	if got := f.records[0]; got.Phase != types.MigrationPhaseCompleted {
		t.Fatalf("the waiting move must finish; got %+v", got)
	}
	if got := f.records[1]; got.Phase != types.MigrationPhaseAccepted || got.SurgeInstance != nil {
		t.Fatalf("the request behind a finished move stays untouched; got %+v", got)
	}
}

func migratePassHeadFinishes(t *testing.T) {
	t.Helper()
	f := newTeardownWaitFixture(t, 4, false)
	// Deleting the source lets the next move finish on this pass.
	key := client.ObjectKey{Namespace: f.input.Key.Namespace,
		Name: enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, teardownWaitSourceIdx).Name}
	pod := &corev1.Pod{}
	if err := f.client.Get(context.Background(), key, pod); err != nil {
		t.Fatalf("read the source pod: %v", err)
	}
	pod.Finalizers = nil
	if err := f.client.Update(context.Background(), pod); err != nil {
		t.Fatalf("clear the source pod finalizers: %v", err)
	}
	// Clearing the last finalizer can delete the pod immediately.
	if err := f.client.Delete(context.Background(), pod); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("delete the source pod: %v", err)
	}
	res, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("a finished move ends the pass with a bare requeue; got %+v", res)
	}
	if got := f.records[0]; got.Phase != types.MigrationPhaseCompleted {
		t.Fatalf("the head move must finish; got %+v", got)
	}
	if got := f.started(); len(got) != 0 {
		t.Fatalf("a finished move ends the pass ahead of the roll; started %v", got)
	}
	if len(f.created) != 0 {
		t.Fatalf("a finished move ends the pass ahead of the Create pass; created %v", f.created)
	}
}

var errMigrationWriteRefused = errors.New("test: the record store refused the write")

func migratePassTeardownWaitFails(t *testing.T) {
	t.Helper()
	f := newTeardownWaitFixture(t, 4, false)
	f.requestSecondMove()
	f.input.MutateMigration = refuseMigrationWrites
	_, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, f.target)
	if !errors.Is(err, errMigrationWriteRefused) || !strings.Contains(err.Error(), "workload.Reconcile: migrate instance 0") {
		t.Fatalf("a failing teardown wait ends the pass with its error; got %v", err)
	}
	if got := f.records[1]; got.Phase != types.MigrationPhaseAccepted || got.SurgeInstance != nil {
		t.Fatalf("the request behind a failing move stays untouched; got %+v", got)
	}
}

func migratePassHeadFails(t *testing.T) {
	t.Helper()
	f := newParkedDrainFixture(t, true)
	// Keep only the fresh request: it is the head, and its
	// surge allocation fails on the refused record write.
	kept := f.records[:0]
	for _, r := range f.records {
		if r.RequestUUID == "u-queued" {
			kept = append(kept, r)
		}
	}
	f.records = kept
	f.input.ObservedState.Migrations = append([]types.MigrationRecord(nil), kept...)
	f.input.MutateMigration = refuseMigrationWrites
	_, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, nil)
	if !errors.Is(err, errMigrationWriteRefused) || !strings.Contains(err.Error(), "workload.Reconcile: migrate instance 2") {
		t.Fatalf("a failing head move ends the pass with its error; got %v", err)
	}
	if got := f.record(t, "u-queued"); got.Phase != types.MigrationPhaseAccepted || got.SurgeInstance != nil {
		t.Fatalf("a move that fails to allocate keeps its fresh record; got %+v", got)
	}
}

func migratePassRollWaitFails(t *testing.T) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a"},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a",
			TargetRevision: "rev-b", Operation: &types.InstanceOperation{
				Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: "rev-b",
			}},
	}
	in.ObservedState.Migrations = []types.MigrationRecord{{
		RequestUUID: "u-waits-for-roll", Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseAccepted, SourceInstance: 0, FromNode: "node-a",
	}}
	in.MutateMigration = refuseMigrationWrites
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeAuto
	// The plan covers both rows, so no scale-down runs ahead
	// of the migrate pass.
	plan.Replicas = 2
	plan.Instances = append(plan.Instances, types.InstancePlan{Index: 1, Incarnation: 1,
		Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	_, err := workload.Reconcile(context.Background(), types.Deps{Client: c}, in, plan, nil)
	want := "workload.Reconcile: record the wait of migration u-waits-for-roll for the roll: record deferred migration: " + errMigrationWriteRefused.Error()
	if !errors.Is(err, errMigrationWriteRefused) || err.Error() != want {
		t.Fatalf("a roll wait that fails to record ends the pass with its error; got %v", err)
	}
}

func migratePassTeardownWaitPaces(t *testing.T) {
	t.Helper()
	f := newTeardownWaitFixture(t, 4, false)
	f.keepRunningRevision()
	res := f.pass(t)
	f.requirePairKept(t)
	if res.RequeueAfter != testRequeueIntervals.Operation {
		t.Fatalf("a teardown wait lends the pass its cadence; got %+v", res)
	}
}

func migratePassEveryTeardownWaitInOrder(t *testing.T) {
	t.Helper()
	f := newTeardownWaitFixture(t, 4, false)
	// The second source is also past its deletion deadline, and its replacement serves traffic.
	const secondRequest = "u-teardown-wait-second"
	now := f.input.Clock.Now()
	secondSource := enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, 5)
	secondSource.Spec.NodeName = "node-d"
	secondSource.Finalizers = []string{terminationFinalizer}
	secondSource.DeletionTimestamp = &metav1.Time{Time: now.Add(-time.Minute)}
	secondReplacement := servingEnginePod(6)
	ready := true
	secondEndpoints := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: "replacement-slice-b", Namespace: f.input.Key.Namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: query.PerRevisionServiceName(f.input.Key.OwnerName, types.ComponentEngine, secondReplacement.Labels[query.LabelRevisionHash])},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.0.0.6"},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: secondReplacement.Namespace, Name: secondReplacement.Name},
		}},
	}
	prior := f.input.Key.OwnerName + "-engine-priorrev"
	objects := append(teardownWaitObjects(t, f.input, prior, false),
		secondSource, secondReplacement, secondEndpoints, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-d"}})
	stored := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).Build()
	view := oldPodView{Client: stored, pod: enginePod(f.input.Key.OwnerName, f.input.Key.Namespace, teardownWaitSourceIdx).Name}
	f.client = view
	f.deps.Client = view
	secondReplacementIndex := int32(6)
	secondSourceIndex := int32(5)
	f.input.ObservedState.InstanceStatuses = append(f.input.ObservedState.InstanceStatuses,
		types.InstanceStatus{Index: 5, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: prior,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: secondRequest, SurgeIndex: &secondReplacementIndex}},
		types.InstanceStatus{Index: 6, Incarnation: 1, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: secondRequest, SurgeIndex: &secondSourceIndex},
			PodCount:  1, ReadyPodCount: 1, AvailablePodCount: 1},
	)
	f.records = append(f.records, types.MigrationRecord{
		RequestUUID: secondRequest, Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseDraining, SourceInstance: 5, SurgeInstance: &secondReplacementIndex, FromNode: "node-d",
		StartedAt: metav1.NewTime(now.Add(-30 * time.Minute)), Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
	})
	f.input.ObservedState.Migrations = append([]types.MigrationRecord(nil), f.records...)
	f.plan.Instances = append(f.plan.Instances,
		types.InstancePlan{Index: 5, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		types.InstancePlan{Index: 6, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
	)
	writeMove := f.input.MutateMigration
	f.input.MutateMigration = func(callContext context.Context, request string, change func(*types.MigrationRecord) bool) error {
		if request == secondRequest {
			return refuseMigrationWrites(callContext, request, change)
		}
		return writeMove(callContext, request, change)
	}
	_, err := workload.Reconcile(context.Background(), f.deps, f.input, f.plan, f.target)
	if err == nil || !strings.Contains(err.Error(), "workload.Reconcile: migrate instance 5") {
		t.Fatalf("the pass drives every teardown wait in order; got %v", err)
	}
	if msg := f.records[0].Message; !strings.Contains(msg, oldPodOnlyAPerson) {
		t.Fatalf("the first teardown wait is driven before the second fails; got %q", msg)
	}
}

func migratePassQuietWithoutMoves(t *testing.T) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	in := minimalInput(t)
	writes := 0
	in.MutateMigration = func(_ context.Context, _ string, _ func(*types.MigrationRecord) bool) error {
		writes++
		return nil
	}
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeAuto
	if _, err := workload.Reconcile(context.Background(), types.Deps{Client: c}, in, plan, desiredRevisionForTest(t, c, in)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if writes != 0 {
		t.Fatalf("a pass with no move writes no record; wrote %d", writes)
	}
}

func TestReconcile_WaitingMoveKeepsItsIntervalWhenTheNextMoveFinishes(t *testing.T) {
	fixture := newParkedDrainFixture(t, true)
	fixture.input.Requeue.Operation = 17 * time.Second
	waitingRequest := fixture.records[0].RequestUUID
	nextRequest := fixture.records[1].RequestUUID
	// The second source already left the node named in its request.
	fixture.records[1].FromNode = fixture.records[0].FromNode
	fixture.input.ObservedState.Migrations[1] = fixture.records[1]

	result, err := workload.Reconcile(t.Context(), fixture.deps, fixture.input, fixture.plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	if move := fixture.record(t, nextRequest); move.Phase != types.MigrationPhaseCompleted || move.SurgeAllocated() {
		t.Fatalf("the second move should finish without creating a replacement, got %+v", move)
	}
	if move := fixture.record(t, waitingRequest); move.Phase != types.MigrationPhaseDraining {
		t.Fatalf("the first move should still be waiting for its pod to leave, got %+v", move)
	}
	if result.Requeue || result.RequeueAfter != fixture.input.Requeue.Operation {
		t.Fatalf("the first move requests another check in %v, got %+v", fixture.input.Requeue.Operation, result)
	}
}

// Tracking the old pod until it leaves its node.

// This file follows the old pod of a move from the moment OME deletes it.
//
// The story. A service runs 12 prefill and 8 decode Instances and nothing
// is rolling. The operator asks OME to move prefill Instance 6 off its
// node, and then Instance 0 off its own. OME takes the two moves one
// after the other. For the first it builds a replacement on another
// node, waits until it serves, and deletes the old pod. Kubernetes gives
// the pod 60 seconds to stop.
//
// Two readers look at the old pod from then on. The plan asks whether
// the move has nothing left to do but wait, so that the next move may
// start. The move's own pass tells the operator: it writes the wait on
// the move's record and records one Warning.
//
// Both read the pod's deletion time against the clock. A deletion time
// is not a time the pod missed. The API server sets it one grace ahead
// when the pod is deleted. When the kubelet has stopped the pod it sends
// one last delete, and the API server answers in two writes: the first
// moves the deletion time to the present second, the second removes the
// pod. So a pod that stopped in 2 of its 60 seconds reads, between those
// writes, like a pod that never stopped.
//
// The plan lets the next move start as soon as the deletion time is
// behind the clock. The pass speaks only once the pod has stood past its
// deletion time for one operation requeue, the interval the operator
// sets for a pass to come back. A pod that is leaving is gone by then.
//
// The table below is what both readers make of every picture of the old
// pod: how far the clock stands from its deletion time, whether its node
// still reports, whether a force-delete policy is set, and whether a
// finalizer of another controller holds it. The walks after the table
// run four of those pictures on the engine's own cadence and say when
// each Warning comes.

// oldPodAge is how far the clock stands from the old pod's deletion time.
type oldPodAge uint8

const (
	insideItsGrace oldPodAge = iota
	atThePresentSecond
	oneSecondPast
	oneRequeuePast
	minutesPast
)

var oldPodAges = [...]string{
	"inside its grace",
	"deletion time is the present second",
	"one second past",
	"one operation requeue past",
	"minutes past",
}

func (a oldPodAge) String() string { return oldPodAges[a] }

// past is how long the pod has stood past its deletion time at the pass
// that reads it.
func (a oldPodAge) past(requeue time.Duration) time.Duration {
	switch a {
	case atThePresentSecond:
		return oldPodIntoTheSecond
	case oneSecondPast:
		return time.Second
	case oneRequeuePast:
		return requeue
	case minutesPast:
		return 10 * time.Minute
	}
	return 0
}

// The three columns of the table: where the old pod stands.
type (
	oldPodNode   bool
	oldPodPolicy bool
	oldPodHold   bool
)

const (
	// nodeReports: the pod's node still reports. nodeStopped: it stopped
	// reporting when OME deleted the pod.
	nodeReports oldPodNode = true
	nodeStopped oldPodNode = false
	// policySet: the operator set a force-delete policy.
	policySet oldPodPolicy = true
	noPolicy  oldPodPolicy = false
	// finalizerHolds: a finalizer of another controller holds the pod.
	finalizerHolds oldPodHold = true
	noFinalizer    oldPodHold = false
)

// oldPodOutcome is what the plan and one pass make of a picture.
type oldPodOutcome uint8

const (
	// waitsUnsaid: no Warning. The record still reads "source draining".
	// The move stays first in line and the later move waits behind it.
	waitsUnsaid oldPodOutcome = iota
	// waitsWhileTheLaterMoveStarts: no Warning, and the record still reads
	// "source draining": the pod has not stood past its deletion time for
	// one operation requeue. The plan sets the move aside all the same
	// and the later move starts in the same pass.
	waitsWhileTheLaterMoveStarts
	// warnsOnlyAPerson: one Warning MigrationParked, with the same words
	// on the record: the pod is past its deletion time, no force-delete
	// policy is set, so only its kubelet or an operator can remove it.
	// The plan sets the move aside and the later move starts in the same
	// pass.
	warnsOnlyAPerson
	// warnsPastItsTime: one Warning MigrationParked that says the pod is
	// past its deletion time, and no more. The plan sets the move aside
	// and the later move starts in the same pass.
	warnsPastItsTime
	// warnsHeldByFinalizers: one Warning MigrationParked that names the
	// finalizers on the pod and says their owner must release it. The
	// plan sets the move aside and the later move starts in the same
	// pass.
	warnsHeldByFinalizers
	// warnsAndNamesTheFinalizer: as warnsHeldByFinalizers, and a second
	// Warning, PodDeleteBlockedByFinalizer, names the finalizer again at
	// the force-delete policy's own threshold.
	warnsAndNamesTheFinalizer
	// policyRemovesThePod: the force-delete policy removes the pod with the
	// Warning PodForceDeleted, and the move completes in the same pass. No
	// MigrationParked is recorded. The later move starts on the next pass.
	policyRemovesThePod
)

var oldPodOutcomes = [...]string{
	"no Warning; the record reads \"source draining\"; the later move waits",
	"no Warning; the record reads \"source draining\"; the later move starts",
	"Warning: past its deletion time, no policy, only its kubelet or an operator can remove it; the later move starts",
	"Warning: past its deletion time; the later move starts",
	"Warning: past its deletion time, held by finalizers; the later move starts",
	"Warning: past its deletion time, held by finalizers; a second Warning names the finalizer; the later move starts",
	"no Warning of the move: the policy removes the pod and the move completes",
}

func (o oldPodOutcome) String() string { return oldPodOutcomes[o] }

// oldPodCell is one picture of the old pod and what OME makes of it.
type oldPodCell struct {
	age     oldPodAge
	node    oldPodNode
	policy  oldPodPolicy
	hold    oldPodHold
	outcome oldPodOutcome
}

func (c oldPodCell) String() string {
	return fmt.Sprintf("%s, %s", c.age, c.place())
}

// place names the three columns of the picture.
func (c oldPodCell) place() string {
	parts := []string{"node stopped reporting", "no policy", "no finalizer"}
	if c.node == nodeReports {
		parts[0] = "node reports"
	}
	if c.policy == policySet {
		parts[1] = "policy set"
	}
	if c.hold == finalizerHolds {
		parts[2] = "finalizer"
	}
	return strings.Join(parts, ", ")
}

// oldPodTable is what OME makes of every picture of the old pod.
var oldPodTable = []oldPodCell{
	// The pod has 30 of its 60 seconds left. Nothing is said, wherever it
	// stands.
	{insideItsGrace, nodeReports, noPolicy, noFinalizer, waitsUnsaid},
	{insideItsGrace, nodeReports, noPolicy, finalizerHolds, waitsUnsaid},
	{insideItsGrace, nodeReports, policySet, noFinalizer, waitsUnsaid},
	{insideItsGrace, nodeReports, policySet, finalizerHolds, waitsUnsaid},
	{insideItsGrace, nodeStopped, noPolicy, noFinalizer, waitsUnsaid},
	{insideItsGrace, nodeStopped, noPolicy, finalizerHolds, waitsUnsaid},
	{insideItsGrace, nodeStopped, policySet, noFinalizer, waitsUnsaid},
	{insideItsGrace, nodeStopped, policySet, finalizerHolds, waitsUnsaid},

	// The deletion time is the present second. On a node that reports
	// this is the kubelet's last delete at work: the pod is gone within
	// the second unless a finalizer holds it. Nothing is said yet,
	// wherever the pod stands, and the later move starts at once.
	{atThePresentSecond, nodeReports, noPolicy, noFinalizer, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeReports, noPolicy, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeReports, policySet, noFinalizer, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeReports, policySet, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeStopped, noPolicy, noFinalizer, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeStopped, noPolicy, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeStopped, policySet, noFinalizer, waitsWhileTheLaterMoveStarts},
	{atThePresentSecond, nodeStopped, policySet, finalizerHolds, waitsWhileTheLaterMoveStarts},

	// One second past. A pass that reads the pod right after the last
	// delete still sees this: the stored time is up to a second behind
	// the write. Nothing is said yet here either.
	{oneSecondPast, nodeReports, noPolicy, noFinalizer, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeReports, noPolicy, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeReports, policySet, noFinalizer, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeReports, policySet, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeStopped, noPolicy, noFinalizer, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeStopped, noPolicy, finalizerHolds, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeStopped, policySet, noFinalizer, waitsWhileTheLaterMoveStarts},
	{oneSecondPast, nodeStopped, policySet, finalizerHolds, waitsWhileTheLaterMoveStarts},

	// One operation requeue past: the pod outlived a whole pass interval
	// behind its deletion time, so OME says it stays. A kubelet that
	// reports is late with it.
	{oneRequeuePast, nodeReports, noPolicy, noFinalizer, warnsOnlyAPerson},
	{oneRequeuePast, nodeReports, noPolicy, finalizerHolds, warnsHeldByFinalizers},
	{oneRequeuePast, nodeReports, policySet, noFinalizer, warnsPastItsTime},
	{oneRequeuePast, nodeReports, policySet, finalizerHolds, warnsHeldByFinalizers},
	{oneRequeuePast, nodeStopped, noPolicy, noFinalizer, warnsOnlyAPerson},
	{oneRequeuePast, nodeStopped, noPolicy, finalizerHolds, warnsHeldByFinalizers},
	{oneRequeuePast, nodeStopped, policySet, noFinalizer, warnsPastItsTime},
	{oneRequeuePast, nodeStopped, policySet, finalizerHolds, warnsHeldByFinalizers},

	// Ten minutes past, beyond both thresholds of the policy. The policy
	// removes a pod on a node that stopped reporting, and names the
	// finalizer of a pod it may not remove.
	{minutesPast, nodeReports, noPolicy, noFinalizer, warnsOnlyAPerson},
	{minutesPast, nodeReports, noPolicy, finalizerHolds, warnsHeldByFinalizers},
	{minutesPast, nodeReports, policySet, noFinalizer, warnsPastItsTime},
	{minutesPast, nodeReports, policySet, finalizerHolds, warnsAndNamesTheFinalizer},
	{minutesPast, nodeStopped, noPolicy, noFinalizer, warnsOnlyAPerson},
	{minutesPast, nodeStopped, noPolicy, finalizerHolds, warnsHeldByFinalizers},
	{minutesPast, nodeStopped, policySet, noFinalizer, policyRemovesThePod},
	{minutesPast, nodeStopped, policySet, finalizerHolds, warnsAndNamesTheFinalizer},
}

// oldPodReading is what the plan and one pass made of a picture.
type oldPodReading struct {
	// laterMovePasses: the plan sets the move aside and takes the later
	// move as the one the pass drives.
	laterMovePasses bool
	// laterMoveStarts: the pass built the later move's replacement.
	laterMoveStarts bool
	// warning is the text of the Warning MigrationParked after the move's
	// id and the engine's one word, empty when the pass recorded none.
	warning string
	// record is the move's record after the pass: its phase, then its
	// text without the engine's one word.
	record string
	// also names the other events the pass recorded about the move or
	// its old pod.
	also string
}

// reading is what the outcome says the plan and the pass do.
func (o oldPodOutcome) reading(st *oldPodStage) oldPodReading {
	past := fmt.Sprintf(oldPodPastItsTime, st.pod)
	held := fmt.Sprintf(oldPodHeldByFinalizers, st.pod)
	later := fmt.Sprintf(oldPodLaterMovesPass, st.side.comp, oldPodMoved)
	switch o {
	case waitsWhileTheLaterMoveStarts:
		return oldPodReading{laterMovePasses: true, laterMoveStarts: true, record: "Draining: " + oldPodDraining}
	case warnsOnlyAPerson:
		return oldPodReading{laterMovePasses: true, laterMoveStarts: true, warning: past + oldPodOnlyAPerson + later, record: "Draining: " + past + oldPodOnlyAPerson}
	case warnsPastItsTime:
		return oldPodReading{laterMovePasses: true, laterMoveStarts: true, warning: past + later, record: "Draining: " + past}
	case warnsHeldByFinalizers:
		return oldPodReading{laterMovePasses: true, laterMoveStarts: true, warning: held + later, record: "Draining: " + held}
	case warnsAndNamesTheFinalizer:
		return oldPodReading{laterMovePasses: true, laterMoveStarts: true, warning: held + later, record: "Draining: " + held,
			also: string(workloadtypes.EventReasonPodDeleteBlockedByFinalizer)}
	case policyRemovesThePod:
		return oldPodReading{laterMovePasses: true, record: fmt.Sprintf("Completed: migrated to instance=%d", st.replacement),
			also: string(workloadtypes.EventReasonPodForceDeleted) + ", " + string(workloadtypes.EventReasonMigrationCompleted)}
	}
	return oldPodReading{record: "Draining: " + oldPodDraining}
}

// oldPodStage is the service with the first move's old pod deleted and
// the second move waiting its turn.
type oldPodStage struct {
	w    *moveWorld
	side *scaleSide
	// moved and next are the ids of the two moves' records.
	moved, next string
	// pod is the first move's old pod and node the node under it.
	pod, node string
	// replacement is the index the first move built its replacement at.
	replacement int32
	// deletedAt is when OME deleted the old pod.
	deletedAt time.Time
	// nextPass is when the engine asked for its next pass.
	nextPass time.Time
	// seen counts the events already read, and lines is what the passes
	// recorded since, each with the time since the delete.
	seen  int
	lines []string
	// laterStarted says the later move has built its replacement.
	laterStarted bool
}

func (v oldPodView) show(pod *corev1.Pod) {
	if pod.Name != v.pod {
		return
	}
	pod.Finalizers = removeString(pod.Finalizers, terminationFinalizer)
	if len(pod.Finalizers) == 0 {
		pod.Finalizers = nil
	}
}

func (v oldPodView) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := v.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		v.show(pod)
	}
	return nil
}

func (v oldPodView) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := v.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		for i := range pods.Items {
			v.show(&pods.Items[i])
		}
	}
	return nil
}

// newOldPodWorld brings the service up, files the two move requests and
// runs the prefill side on the engine's own cadence until the first move
// deletes its old pod. It returns the world's picture at that instant.
// The model's kubelet leaves the pod as it is from there: the tests
// place it themselves.
func newOldPodWorld(t *testing.T) (*moveWorld, *scaleSnapshot) {
	t.Helper()
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}}
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	w.startProbe(w.snapshot())
	s := w.prefill()
	s.h.podGrace = oldPodTemplateGrace
	moved := w.fileMoveRequest(s, oldPodMoved)
	w.clk.Step(time.Second)
	w.fileMoveRequest(s, oldPodNext)
	for i := 0; i < oldPodStartPasses; i++ {
		res, err := s.h.pass()
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if pod := deletedPodOf(w, s, oldPodMoved); pod != nil {
			if rec := s.h.migration(moved); rec == nil || rec.Phase != workloadtypes.MigrationPhaseDraining || rec.Message != oldPodDraining {
				t.Fatalf("the old pod is deleted while the move's record reads %v", rec)
			}
			if res.RequeueAfter != s.h.requeue.Operation {
				t.Fatalf("the pass that deleted the old pod asked to come back in %s, want the operation requeue %s", res.RequeueAfter, s.h.requeue.Operation)
			}
			s.h.stillStopping = map[string]int{pod.Name: 1 << 30}
			return w, w.snapshot()
		}
		w.clk.Step(max(res.RequeueAfter, s.h.requeue.Operation))
	}
	t.Fatalf("the first move never deleted its old pod; picture: %s", w.picture())
	return nil, nil
}

// deletedPodOf is the pod of Instance idx that has been asked to leave,
// nil when there is none.
func deletedPodOf(w *moveWorld, s *scaleSide, idx int32) *corev1.Pod {
	for _, pod := range w.pods(s) {
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx && pod.DeletionTimestamp != nil {
			return pod
		}
	}
	return nil
}

// openOldPodStage puts the world back at the instant OME deleted the old
// pod. Without a policy the force-delete policy is dropped, and a held
// pod gets a finalizer of another controller.
func openOldPodStage(t *testing.T, w *moveWorld, snap *scaleSnapshot, policy oldPodPolicy, hold oldPodHold) *oldPodStage {
	t.Helper()
	w.startProbe(snap)
	s := w.prefill()
	h := s.h
	pod := deletedPodOf(w, s, oldPodMoved)
	if pod == nil {
		t.Fatalf("the old pod is gone from the restored world")
	}
	st := &oldPodStage{w: w, side: s, pod: pod.Name, node: pod.Spec.NodeName, deletedAt: w.clk.Now()}
	for _, rec := range h.migrations {
		switch rec.SourceInstance {
		case oldPodMoved:
			st.moved = rec.RequestUUID
			if rec.SurgeInstance != nil {
				st.replacement = *rec.SurgeInstance
			}
		case oldPodNext:
			st.next = rec.RequestUUID
		}
	}
	if until := h.terminatingUntil[st.pod]; !until.Equal(st.deletedAt.Add(oldPodTemplateGrace)) {
		t.Fatalf("the old pod's deletion time stands %s after its delete, want its grace of %s", until.Sub(st.deletedAt), oldPodTemplateGrace)
	}
	if hold == finalizerHolds {
		pod.Finalizers = append(pod.Finalizers, oldPodFinalizer)
		if err := h.c.Update(h.ctx, pod); err != nil {
			t.Fatalf("add the finalizer: %v", err)
		}
	}
	if policy == noPolicy {
		h.forceDelete = nil
	} else if h.forceDelete == nil {
		t.Fatalf("the world carries no force-delete policy to set")
	}
	h.c = oldPodView{Client: h.c, pod: st.pod}
	st.seen = len(h.events)
	st.nextPass = st.deletedAt.Add(h.requeue.Operation)
	return st
}

// stageOldPodCell places the old pod as the cell says. A pod inside its
// grace has half of it left. Any other pod's deletion time is set to the
// present second, as the kubelet's last delete or the end of the grace
// leaves it, and the clock then moves past it by the cell's age.
func stageOldPodCell(t *testing.T, w *moveWorld, snap *scaleSnapshot, cell oldPodCell) *oldPodStage {
	t.Helper()
	st := openOldPodStage(t, w, snap, cell.policy, cell.hold)
	h := st.side.h
	if cell.node == nodeStopped {
		h.failNode(st.node)
	}
	if cell.age == insideItsGrace {
		w.clk.Step(oldPodTemplateGrace / 2)
		return st
	}
	h.terminatingUntil[st.pod] = w.clk.Now()
	w.clk.Step(cell.age.past(h.requeue.Operation))
	return st
}

// planLetsTheLaterMovePass is the plan's reading of the picture before
// the pass runs: true when it sets the first move aside as one that can
// only wait and takes the later move as the one the pass drives, false
// when the first move stays the one the pass drives.
func (st *oldPodStage) planLetsTheLaterMovePass(t *testing.T) bool {
	t.Helper()
	h := st.side.h
	in := h.buildInput()
	plan, err := workload.BuildPlan(h.component, h.desired, in.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	deps := workloadtypes.Deps{Client: h.c, APIReader: h.c, Expectations: workloadtypes.NewExpectations()}
	decision, err := workload.Plan(h.ctx, in, plan, h.target, workload.NewObservedSnapshot(deps, in, plan.Component, in.ObservedState.InstanceStatuses))
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	action := findAction(decision, workload.ActionMigrate)
	if action == nil || action.Migration == nil || action.Migration.Head == nil {
		t.Fatalf("the plan drives no move")
	}
	setAside := slices.ContainsFunc(action.Migration.Parked, func(rec workloadtypes.MigrationRecord) bool { return rec.RequestUUID == st.moved })
	head := action.Migration.Head.RequestUUID
	if setAside != (head == st.next) || !setAside != (head == st.moved) {
		t.Fatalf("the plan sets the first move aside: %t, and drives %s", setAside, head)
	}
	return setAside
}

// onePass reads the plan, runs one pass and returns what both made of
// the picture.
func (st *oldPodStage) onePass(t *testing.T) oldPodReading {
	t.Helper()
	got := oldPodReading{laterMovePasses: st.planLetsTheLaterMovePass(t)}
	h := st.side.h
	if _, err := h.pass(); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	moved, next := h.migration(st.moved), h.migration(st.next)
	if moved == nil || next == nil {
		t.Fatalf("a move's record is gone: %v, %v", moved, next)
	}
	got.laterMoveStarts = next.SurgeAllocated()
	got.record = string(moved.Phase) + ": " + afterTheFirstWord(moved.Message)
	var also []string
	said := "Warning " + string(workloadtypes.EventReasonMigrationParked) + " OMENative migration uuid=" + st.moved + " "
	for _, e := range h.events[st.seen:] {
		if text, ok := strings.CutPrefix(e, said); ok {
			if got.warning != "" {
				t.Fatalf("one pass recorded the Warning twice: %q", e)
			}
			got.warning = afterTheFirstWord(text)
			continue
		}
		if reason := oldPodEventReason(e); st.names(e) && reason != "" {
			also = append(also, reason)
		}
	}
	got.also = strings.Join(also, ", ")
	return got
}

// names reports an event that names the first move or its old pod.
func (st *oldPodStage) names(event string) bool {
	return strings.Contains(event, st.moved) || strings.Contains(event, st.pod)
}

// oldPodEventReason is the reason of an event the tests follow, empty for
// any other event.
func oldPodEventReason(event string) string {
	for _, reason := range []workloadtypes.EventReason{
		workloadtypes.EventReasonMigrationParked,
		workloadtypes.EventReasonMigrationCompleted,
		workloadtypes.EventReasonPodForceDeleted,
		workloadtypes.EventReasonPodDeleteBlockedByFinalizer,
	} {
		if strings.Contains(event, " "+string(reason)+" ") {
			return string(reason)
		}
	}
	return ""
}

// afterTheFirstWord drops the first word of a text that goes on as the
// wait on the old pod opens, and returns any other text as it is.
func afterTheFirstWord(text string) string {
	if _, rest, found := strings.Cut(text, " "); found && strings.HasPrefix(rest, oldPodWaitOpens) {
		return rest
	}
	return text
}

// TestReconcile_WhatAMoveSaysAboutItsOldPod holds the plan and one pass
// to oldPodTable, picture by picture, and prints the table. No picture
// of a pod that is leaving by itself gets a Warning. Eight of the 40
// pictures name the finalizer that holds the pod: a pod a finalizer
// holds, a requeue or more past its deletion time, on either kind of
// node, with or without a force-delete policy.
//
// Cells: instance/Migrate/CreateSurge/pod.terminating[source]/before
func TestReconcile_WhatAMoveSaysAboutItsOldPod(t *testing.T) {
	w, snap := newOldPodWorld(t)
	seen := map[string]bool{}
	held := 0
	printed := []string{"| the old pod | where it stands | what OME does |", "|---|---|---|"}
	for _, cell := range oldPodTable {
		seen[cell.String()] = true
		t.Run(cell.String(), func(t *testing.T) {
			st := stageOldPodCell(t, w, snap, cell)
			got, want := st.onePass(t), cell.outcome.reading(st)
			if got != want {
				t.Errorf("the plan and the pass read the picture another way:\n got  %+v\n want %+v", got, want)
			}
		})
		if cell.hold == finalizerHolds && (cell.outcome == warnsHeldByFinalizers || cell.outcome == warnsAndNamesTheFinalizer) {
			held++
		}
		printed = append(printed, fmt.Sprintf("| %s | %s | %s |", cell.age, cell.place(), cell.outcome))
	}
	if len(seen) != oldPodPictures || len(oldPodTable) != oldPodPictures {
		t.Errorf("the table holds %d pictures, %d of them distinct, want %d", len(oldPodTable), len(seen), oldPodPictures)
	}
	if held != oldPodHeldPictures {
		t.Errorf("%d pictures name the finalizer that holds the pod, want %d", held, oldPodHeldPictures)
	}
	t.Log("\n" + strings.Join(printed, "\n"))
}

// advanceTo moves the clock to offset after the delete and runs, on the
// way, every pass the engine asked for.
func (st *oldPodStage) advanceTo(t *testing.T, offset time.Duration) {
	t.Helper()
	target := st.deletedAt.Add(offset)
	for !st.nextPass.After(target) {
		st.w.clk.Step(st.nextPass.Sub(st.w.clk.Now()))
		st.passNow(t)
	}
	st.w.clk.Step(target.Sub(st.w.clk.Now()))
}

// passNow runs one pass at the present instant, as a change to a pod or
// a node starts one, and keeps what it recorded about the move and its
// old pod.
func (st *oldPodStage) passNow(t *testing.T) {
	t.Helper()
	h := st.side.h
	res, err := h.pass()
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	st.nextPass = st.w.clk.Now().Add(max(res.RequeueAfter, h.requeue.Operation))
	at := "+" + st.w.clk.Now().Sub(st.deletedAt).String()
	for _, e := range h.events[st.seen:] {
		if reason := oldPodEventReason(e); st.names(e) && reason != "" {
			kind, _, _ := strings.Cut(e, " ")
			st.lines = append(st.lines, at+" "+kind+" "+reason)
		}
	}
	st.seen = len(h.events)
	if next := h.migration(st.next); !st.laterStarted && next != nil && next.SurgeAllocated() {
		st.laterStarted = true
		st.lines = append(st.lines, at+" the later move starts")
	}
}

// lastDeleteMovesTheDeletionTime plays the first write of the kubelet's
// last delete: the API server moves the pod's deletion time to the
// present second. The pod stays until it is removed.
func (st *oldPodStage) lastDeleteMovesTheDeletionTime() {
	st.side.h.terminatingUntil[st.pod] = st.w.clk.Now().Truncate(time.Second)
}

// removeThePod takes the old pod out of the API server: the second write
// of the last delete, or the release of the last finalizer.
func (st *oldPodStage) removeThePod(t *testing.T) {
	t.Helper()
	h := st.side.h
	pod := deletedPodOf(st.w, st.side, oldPodMoved)
	if pod == nil {
		t.Fatalf("the old pod is already gone")
	}
	pod.Finalizers = nil
	if err := h.c.Update(h.ctx, pod); err != nil {
		t.Fatalf("remove the old pod: %v", err)
	}
	delete(h.terminatingUntil, st.pod)
}

// operatorForceDeletesThePod is what an operator does about a pod that
// nobody else removes: a delete with a grace of zero.
func (st *oldPodStage) operatorForceDeletesThePod(t *testing.T) {
	t.Helper()
	h := st.side.h
	pod := deletedPodOf(st.w, st.side, oldPodMoved)
	if pod == nil {
		t.Fatalf("the old pod is already gone")
	}
	if err := h.c.Delete(h.ctx, pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("force-delete the old pod: %v", err)
	}
}

// recordReads is the first move's record: its phase, then its text
// without the engine's one word.
func (st *oldPodStage) recordReads(t *testing.T) string {
	t.Helper()
	rec := st.side.h.migration(st.moved)
	if rec == nil {
		t.Fatalf("the first move's record is gone")
	}
	return string(rec.Phase) + ": " + afterTheFirstWord(rec.Message)
}

// requireOldPodLines fails unless the passes recorded exactly want.
func requireOldPodLines(t *testing.T, st *oldPodStage, want ...string) {
	t.Helper()
	if !slices.Equal(st.lines, want) {
		t.Fatalf("the passes recorded\n  %s\nwant\n  %s", strings.Join(st.lines, "\n  "), strings.Join(want, "\n  "))
	}
}

// requireOldPodRecord fails unless the first move's record reads want.
func requireOldPodRecord(t *testing.T, st *oldPodStage, want string) {
	t.Helper()
	if got := st.recordReads(t); got != want {
		t.Fatalf("the move's record reads %q, want %q", got, want)
	}
}

// TestReconcile_MoveWhoseOldPodLeavesInTwoSeconds is the healthy move.
// The old pod stops 2 seconds into its 60. Its kubelet sends the last
// delete, and a pass reads the pod between the two writes of that delete:
// still there, its deletion time the present second.
//
// That pass says nothing. The record still reads "source draining" and
// no Warning is recorded, since the pod has not stood past its deletion
// time for an operation requeue. The later move starts in that pass. The
// API server removes the pod in the same instant and the next pass
// completes the move.
func TestReconcile_MoveWhoseOldPodLeavesInTwoSeconds(t *testing.T) {
	w, snap := newOldPodWorld(t)
	st := openOldPodStage(t, w, snap, noPolicy, noFinalizer)
	st.advanceTo(t, oldPodStopsIn+oldPodIntoTheSecond)
	requireOldPodLines(t, st)

	st.lastDeleteMovesTheDeletionTime()
	st.passNow(t)
	requireOldPodRecord(t, st, "Draining: "+oldPodDraining)

	st.removeThePod(t)
	st.passNow(t)
	requireOldPodLines(t, st,
		"+2.5s the later move starts",
		"+2.5s Normal MigrationCompleted",
	)
	requireOldPodRecord(t, st, fmt.Sprintf("Completed: migrated to instance=%d", st.replacement))
}

// TestReconcile_MoveWhoseOldPodSitsOnANodeThatStoppedReporting is the pod
// nobody stops. The node stops reporting 2 seconds after the delete, so
// the pod's deletion time stays where the delete put it, 60 seconds out,
// and the pod stays past it. No force-delete policy is set.
//
// The first pass after the 60 seconds runs 2 seconds past them. It lets
// the later move start and says nothing yet. The Warning comes one
// operation requeue later, 7 seconds past the deletion time. Its words
// are true: only the kubelet, once it is back, or an operator can remove
// the pod. Nothing else happens until the operator removes it.
func TestReconcile_MoveWhoseOldPodSitsOnANodeThatStoppedReporting(t *testing.T) {
	w, snap := newOldPodWorld(t)
	st := openOldPodStage(t, w, snap, noPolicy, noFinalizer)
	st.advanceTo(t, 2*time.Second)
	st.side.h.failNode(st.node)
	st.passNow(t)

	st.advanceTo(t, oldPodTemplateGrace)
	requireOldPodLines(t, st)
	requireOldPodRecord(t, st, "Draining: "+oldPodDraining)

	st.advanceTo(t, oldPodTemplateGrace+2*time.Second)
	requireOldPodLines(t, st, "+1m2s the later move starts")
	requireOldPodRecord(t, st, "Draining: "+oldPodDraining)

	st.advanceTo(t, 10*time.Minute)
	requireOldPodLines(t, st,
		"+1m2s the later move starts",
		"+1m7s Warning MigrationParked",
	)
	requireOldPodRecord(t, st, "Draining: "+fmt.Sprintf(oldPodPastItsTime, st.pod)+oldPodOnlyAPerson)

	st.operatorForceDeletesThePod(t)
	st.passNow(t)
	requireOldPodLines(t, st,
		"+1m2s the later move starts",
		"+1m7s Warning MigrationParked",
		"+10m0s Normal MigrationCompleted",
	)
}

// TestReconcile_MoveWhoseOldPodAFinalizerHolds is the pod another
// controller holds, on a node that reports. The pod stops 2 seconds into
// its 60 and its kubelet sends the last delete. The API server moves the
// deletion time to the present second and keeps the pod for the
// finalizer.
//
// The pass that reads that write lets the later move start and says
// nothing. The Warning comes one operation requeue later, when the pod
// has stood 5.5 seconds past its deletion time. Its words name the
// finalizer and say its owner must release it, with or without a
// force-delete policy. With a policy set, two minutes on, at the
// policy's own threshold, a second Warning names the finalizer again.
// The move completes when the finalizer's owner releases the pod.
func TestReconcile_MoveWhoseOldPodAFinalizerHolds(t *testing.T) {
	w, snap := newOldPodWorld(t)
	t.Run("no force-delete policy", func(t *testing.T) {
		st := openOldPodStage(t, w, snap, noPolicy, finalizerHolds)
		st.advanceTo(t, oldPodStopsIn+oldPodIntoTheSecond)
		st.lastDeleteMovesTheDeletionTime()
		st.passNow(t)
		requireOldPodLines(t, st, "+2.5s the later move starts")
		requireOldPodRecord(t, st, "Draining: "+oldPodDraining)

		st.advanceTo(t, 10*time.Minute)
		requireOldPodLines(t, st,
			"+2.5s the later move starts",
			"+7.5s Warning MigrationParked",
		)
		requireOldPodRecord(t, st, "Draining: "+fmt.Sprintf(oldPodHeldByFinalizers, st.pod))

		st.removeThePod(t)
		st.passNow(t)
		requireOldPodLines(t, st,
			"+2.5s the later move starts",
			"+7.5s Warning MigrationParked",
			"+10m0s Normal MigrationCompleted",
		)
	})
	t.Run("a force-delete policy is set", func(t *testing.T) {
		st := openOldPodStage(t, w, snap, policySet, finalizerHolds)
		st.advanceTo(t, oldPodStopsIn+oldPodIntoTheSecond)
		st.lastDeleteMovesTheDeletionTime()
		st.passNow(t)
		st.advanceTo(t, 3*time.Minute)
		requireOldPodLines(t, st,
			"+2.5s the later move starts",
			"+7.5s Warning MigrationParked",
			"+2m2.5s Warning PodDeleteBlockedByFinalizer",
		)
		requireOldPodRecord(t, st, "Draining: "+fmt.Sprintf(oldPodHeldByFinalizers, st.pod))
	})
}

// TestReconcile_MoveWhoseOldPodTheForceDeletePolicyRemoves is the pod on
// a node that stopped reporting, with a force-delete policy set. The
// Warning comes as it does without a policy, one operation requeue after
// the first pass past the pod's 60 seconds, and its words stop at the
// deletion time.
//
// The policy acts on its own two thresholds, whatever the move has said.
// It removes the pod with the Warning PodForceDeleted once the node has
// not reported for the threshold, and the move completes in the same
// pass.
func TestReconcile_MoveWhoseOldPodTheForceDeletePolicyRemoves(t *testing.T) {
	w, snap := newOldPodWorld(t)
	st := openOldPodStage(t, w, snap, policySet, noFinalizer)
	st.advanceTo(t, 2*time.Second)
	st.side.h.failNode(st.node)
	st.passNow(t)

	st.advanceTo(t, 4*time.Minute)
	requireOldPodLines(t, st,
		"+1m2s the later move starts",
		"+1m7s Warning MigrationParked",
	)
	requireOldPodRecord(t, st, "Draining: "+fmt.Sprintf(oldPodPastItsTime, st.pod))

	st.advanceTo(t, 6*time.Minute)
	requireOldPodLines(t, st,
		"+1m2s the later move starts",
		"+1m7s Warning MigrationParked",
		"+5m2s Warning PodForceDeleted",
		"+5m2s Normal MigrationCompleted",
	)
}

// Moving a gang during a rollout or a change in instance count.

// This file drives the production engine over a move request on a gang
// Instance (one leader and its workers) while a push is in flight. It
// uses moveWorld to supply one
// workload.Reconcile loop per Component on the recovery harness, the
// coordination gates wired between the Components, one pod per node, and
// the chart's lifecycle values. A gang rolls as a unit: under
// SurgeThenDrain the roll builds a whole new gang at a free index, takes
// the old gang out of rotation once the new one serves, removes it and
// frees its index; under RecreatePod the gang is rebuilt in place at its
// own index. A move binds to the Instance, not to an index: the record of
// a request still waiting when a gang surge rebuilds its Instance under
// another index follows it there, and a request whose Instance already
// left the node it names closes with nothing to move.
//
// The requests land on the gang the roll is replacing or rebuilding now,
// on one still waiting its turn, on one already moved, and on one the
// partition holds; naming the leader's node or a worker's; alone, with a
// member lost right after, and with a worker's node stopping right after;
// while the roll settles, rotates, drains, moves its last gangs, rests at
// a canary step, holds on a spent retry schedule, is paused, or absorbs a
// scale. The shapes are the reference gang shapes: two gangs of two
// under a surge of one, eight gangs of eight under RecreatePod and under
// a surge of two, three prefill and three decode gangs of eight under
// RecreatePod, one gang of four.
//
// What every probe must end with, beside the move model's readings: the
// record names the Instance the operator asked about at every pass,
// wherever the roll put it; a request closed with nothing to move leaves
// no pod of that Instance on the node it names; the Instance is built at
// most once between the request and the move's answer; no two attempts
// claim one index; the live gangs never exceed the count plus the
// larger of the surge budget and the one gang a move adds; a request that
// waited for the roll and then followed its Instance keeps its named
// wait, so the move's window is measured again from the roll's release.
//
// OME_MOVE_GANG_HUNT=full widens the configurations, the moments, the
// probes and the bounds; OME_MOVE_GANG_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	moveGangFullEnv = "OME_MOVE_GANG_HUNT"
	moveGangOnlyEnv = "OME_MOVE_GANG_HUNT_ONLY"
	// gangTickBudgetBounded and gangTickBudgetFull bound the ticks one
	// configuration spends; the probes left when a budget is spent are
	// counted as skipped, so a run on a slower machine reads the same
	// first probes.
	gangTickBudgetBounded = 900
	gangTickBudgetFull    = 14000
	// gangWorkers bounds the configurations explored at once in full
	// mode, so a full run leaves the machine room for other work.
	gangWorkers = 16
	// gangWaitTicks is how long a probe lets a request stand before its
	// second verb lands, so the record has been read by at least one pass.
	gangWaitTicks = 2
	// gangFollowText is the note the engine writes on a record it rebinds
	// to the index a gang surge rebuilt its Instance under, when the
	// record names no wait of its own.
	gangFollowText = "following the Instance rebuilt as"
)

// gangVerb is what the operator does to the gang.
type gangVerb uint8

const (
	gangRequest           gangVerb = iota // the operator asks the gang off its leader's node
	gangRequestWorkerNode                 // the request names the node of one of the gang's workers
	gangRequestMemberLost                 // the request is filed, then one worker pod of the gang is lost
	gangRequestWorkerDown                 // the request is filed, then the kubelet under one worker stops for good
	gangSecondRequest                     // the request closes, then a second request names the same index
)

var gangVerbNames = [...]string{"request", "request-worker-node", "request-then-member-lost", "request-then-worker-node-lost", "request-then-second-request-on-the-index"}

func (v gangVerb) String() string { return gangVerbNames[v] }

// gangTarget picks the gang the request lands on.
type gangTarget uint8

const (
	gangOpen   gangTarget = iota // the gang the roll is replacing or rebuilding now
	gangBehind                   // the lowest gang still on the old version with no attempt open
	gangDone                     // the highest gang already on the new version
	gangHeld                     // the lowest gang the partition holds on the old version
)

var gangTargetNames = [...]string{"open", "behind", "done", "held"}

func (t gangTarget) String() string { return gangTargetNames[t] }

// gangProbe is one request on one gang at one moment.
type gangProbe struct {
	moment moveMoment
	verb   gangVerb
	side   int
	target gangTarget
}

func (p gangProbe) String() string {
	return fmt.Sprintf("%s at %s on side %d (%s)", p.verb, p.moment, p.side, p.target)
}

// gangConfig is the move model's configuration with the default
// scheduler's timing as an option: the workers of a new gang placed one
// tick after its leader.
type gangConfig struct {
	moveConfig
	staggered bool
}

func (c gangConfig) String() string {
	if c.staggered {
		return c.moveConfig.String() + "+staggered"
	}
	return c.moveConfig.String()
}

// gangRecordTrail is what this file remembers of one record across ticks.
type gangRecordTrail struct {
	// waited says the record has named the roll as what it waits for;
	// followed says the engine rebound it to a rebuilt Instance's index.
	waited, followed bool
	// windowRead says the window reading was taken at the allocation.
	windowRead bool
	// closedRead says the close was read.
	closedRead bool
}

// gangWorld is the move model's world with the gang verbs and the
// readings a request on a gang beside a push needs.
type gangWorld struct {
	*moveWorld
	gcfg gangConfig
	// gside, source, identity and fromNode are the probe's request: the
	// side, the index the request named, the Instance it stands for, and
	// the node it named.
	gside    *scaleSide
	source   int32
	identity int32
	fromNode string
	// second is the second request of the second-request verb, nil for
	// the other verbs.
	second *moveRequestFacts
	// trails is what this file remembers of every record, by request id.
	trails map[string]*gangRecordTrail
	// unnamedSince is the tick a record was first read with no text.
	unnamedSince map[string]int
	// passClock is the clock the last tick's passes ran at: the readings
	// run after the tick stepped the clock, and a record's times made
	// through the harness's Deps read the wall clock, not the world's.
	passClock time.Time
	// podsAtRequest names the pods the request's Instance had when the
	// request was filed; nodesSince names every node a member built
	// since then has stood on, leader or worker, by build number.
	podsAtRequest map[k8stypes.UID]bool
	nodesSince    map[string]int
	// lossVerb says the probe's verb loses a member or a worker's node
	// after the request, so the gang's repair rebuilds it once.
	lossVerb bool
	// unnamedScene is the scene last seen holding each record of this
	// probe while it stood with no text, by request id.
	unnamedScene map[string]string
	// servedBuilds names every build whose leader pod has been Ready: a
	// build the roll gave up before it served is an attempt, not a rebuild.
	servedBuilds map[k8stypes.UID]bool
}

func newGangWorld(t *testing.T, cfg gangConfig) *gangWorld {
	t.Helper()
	w := &gangWorld{moveWorld: newMoveWorld(t, cfg.moveConfig), gcfg: cfg}
	w.unnamedClass = w.unnamedWaitClass
	w.overdueClass = w.overdueWaitClass
	w.failedClass = w.failedRecordClass
	w.moreChecks = w.readTick
	w.resetGangTrails()
	return w
}

// resetGangTrails forgets what this file remembered of the last probe.
func (w *gangWorld) resetGangTrails() {
	w.gside, w.source, w.identity, w.fromNode, w.second = nil, 0, 0, "", nil
	w.trails = map[string]*gangRecordTrail{}
	w.unnamedSince = map[string]int{}
	w.podsAtRequest = map[k8stypes.UID]bool{}
	w.nodesSince = map[string]int{}
	w.lossVerb = false
	w.unnamedScene = map[string]string{}
	w.servedBuilds = map[k8stypes.UID]bool{}
}

// startProbe puts the world at a snapshot with every reading cleared,
// the move model's and this file's.
func (w *gangWorld) startProbe(snap *scaleSnapshot) {
	w.moveWorld.startProbe(snap)
	w.resetGangTrails()
	w.passClock = w.clk.Now()
}

// unnamedWaitClass names an unnamed wait by the scene holding the record
// now, or by the scene that held it while it stood with no text: a wait
// whose scene ends on the tick the reading counts it is still named by
// what held it. Any other unnamed wait is the move model's to name.
func (w *gangWorld) unnamedWaitClass(s *scaleSide, rec workloadtypes.MigrationRecord) string {
	if scene := w.liveUnnamedScene(s, rec); scene != "" {
		return scene
	}
	return w.unnamedScene[rec.RequestUUID]
}

// liveUnnamedScene names what holds a record with no text on this pass:
// the roll rebuilding its gang in place, a repair rebuilding its gang
// (the drive defers a source mid-update or mid-repair without a word,
// since the attempt in flight ends by itself, and a gang's rebuild takes
// as long as its members take to come up), or a move already in flight
// on the same Instance, behind which a second request stands with no
// text while no surge of the roll is in flight.
func (w *gangWorld) liveUnnamedScene(s *scaleSide, rec workloadtypes.MigrationRecord) string {
	if w.podsPerInstance(s) < 2 {
		return ""
	}
	if row := s.h.instance(rec.SourceInstance); row != nil && row.Operation != nil {
		switch row.Operation.Type {
		case workloadtypes.InstanceOperationUpdate:
			if row.Operation.Step == workloadtypes.UpdateStepDrain || row.Operation.Step == workloadtypes.UpdateStepInPlace {
				return "move-waits-unnamed-while-the-roll-rebuilds-its-gang-in-place"
			}
		case workloadtypes.InstanceOperationRestart:
			return "move-waits-unnamed-while-the-repair-rebuilds-its-gang"
		}
	}
	if f := w.factsOf(rec.RequestUUID); f != nil && f.surgeInFlight {
		return ""
	}
	for i := range s.h.migrations {
		other := &s.h.migrations[i]
		if other.RequestUUID != rec.RequestUUID && !other.Phase.Terminal() && other.SurgeAllocated() &&
			w.identityOf(s, other.SourceInstance) == w.identityOf(s, rec.SourceInstance) {
			return "move-waits-unnamed-behind-the-move-in-flight-on-its-instance"
		}
	}
	return ""
}

// rememberUnnamedScenes keeps, for every record of this probe standing
// open with no text, the scene holding it, and forgets it once the record
// carries a text, starts or closes.
func (w *gangWorld) rememberUnnamedScenes() {
	for _, req := range w.filed {
		s := req.side
		rec := s.h.migration(req.uuid)
		if rec == nil || rec.Phase.Terminal() || rec.SurgeAllocated() || rec.Message != "" {
			delete(w.unnamedScene, req.uuid)
			continue
		}
		if scene := w.liveUnnamedScene(s, *rec); scene != "" {
			w.unnamedScene[req.uuid] = scene
		}
	}
}

// overdueWaitClass names a record past the deadline it was accepted with
// while its text names the roll: that deadline stands still for the wait
// and is measured again once no surge of the roll is in flight.
func (w *gangWorld) overdueWaitClass(_ *scaleSide, rec workloadtypes.MigrationRecord) string {
	if !rec.SurgeAllocated() && moveWaitsForTheRoll(&rec) {
		return "move-past-its-accept-deadline-while-waiting-for-the-roll"
	}
	return ""
}

// failedRecordClass names a request on a gang the scale-down is removing
// while the side has more Instances than it wants: the gang is out of
// the plan, so the move refuses it naming the scale-down.
func (w *gangWorld) failedRecordClass(s *scaleSide, rec workloadtypes.MigrationRecord) string {
	if w.podsPerInstance(s) > 1 && int32(len(w.rows(s))) > s.h.replicas && s.h.scaleDownRefusedMove(rec) {
		return "move-on-a-gang-the-scale-down-removes-refused-as-beyond-the-count"
	}
	return ""
}

// readServedBuilds remembers every build whose leader pod has been Ready.
func (w *gangWorld) readServedBuilds() {
	s := w.gside
	if s == nil {
		return
	}
	for _, pod := range w.pods(s) {
		if !query.RoutedRunner(pod) || w.servedBuilds[pod.UID] {
			continue
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				w.servedBuilds[pod.UID] = true
			}
		}
	}
}

// memberPendingOnAStoppedNode reports a pod of the probe's side bound to
// a node whose kubelet stopped before the pod ran.
func (w *gangWorld) memberPendingOnAStoppedNode() bool {
	s := w.gside
	if s == nil {
		return false
	}
	for _, pod := range s.h.livePods() {
		if pod.Spec.NodeName != "" && s.h.deadNodes[pod.Spec.NodeName] && pod.Status.Phase != corev1.PodRunning {
			return true
		}
	}
	return false
}

// stagger applies the default scheduler's timing when the configuration
// asks for it: the workers of a new gang are placed one tick after its
// leader.
func (w *gangWorld) stagger() {
	if w.gcfg.staggered {
		staggerWorkerPlacement(w.scaleWorld)
	}
}

// readTick runs this file's readings after every pass of every side: the
// scheduler timing, the record's Instance, the index claims, the gangs
// with live pods against the ceiling, and the window of a record that followed
// its Instance.
func (w *gangWorld) readTick() {
	w.stagger()
	passClock := w.passClock
	w.passClock = w.clk.Now()
	if len(w.filed) == 0 {
		return
	}
	w.readRecordInstances()
	w.readIndexClaims()
	w.readCeiling()
	w.readWindows(passClock)
	w.readMemberNodes()
	w.readServedBuilds()
	w.rememberUnnamedScenes()
}

// readMemberNodes records the node of every member of the request's
// Instance built since the request, leader or worker, with the side's
// build number at the time: a request may name a worker's node, and a
// rebuilt gang may put a worker back on it while its leader lands off it.
func (w *gangWorld) readMemberNodes() {
	s := w.gside
	if s == nil {
		return
	}
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || w.identityOf(s, idx) != w.identity || w.podsAtRequest[pod.UID] || pod.Spec.NodeName == "" {
			continue
		}
		if _, seen := w.nodesSince[pod.Spec.NodeName]; !seen {
			w.nodesSince[pod.Spec.NodeName] = w.seq[s]
		}
	}
}

// readRecordInstances reads every record this probe filed against the
// Instance the operator asked about: the record names that Instance's
// index at every pass, wherever the roll put it, until it closes; a
// record that names an index another Instance holds would move the wrong
// gang.
func (w *gangWorld) readRecordInstances() {
	for _, req := range w.filed {
		s := req.side
		rec := s.h.migration(req.uuid)
		if rec == nil {
			continue
		}
		trail := w.trailOf(req.uuid)
		if rec.Phase.Terminal() {
			if trail.closedRead {
				continue
			}
			trail.closedRead = true
			w.readUnmovedCloseAgainstTheNode(req, rec)
		}
		if rec.SurgeAllocated() && rec.Phase.Terminal() {
			// The source row is gone once the move completed; the
			// replacement's index stands for the Instance.
			continue
		}
		if id := w.identityOf(s, rec.SourceInstance); id != req.identity {
			w.note("move-record-names-another-instance", "the move %s was filed for %s Instance %d; its record names index %d, which stands for another Instance (%d): %s", req.uuid, s.comp, req.source, rec.SourceInstance, id, w.picture())
		}
	}
}

// trailOf is this file's trail of a record, made on first sight.
func (w *gangWorld) trailOf(uuid string) *gangRecordTrail {
	trail := w.trails[uuid]
	if trail == nil {
		trail = &gangRecordTrail{}
		w.trails[uuid] = trail
	}
	return trail
}

// readUnmovedCloseAgainstTheNode reads a close with nothing to move on
// the pass it lands: a live pod of the Instance the request was filed
// for still on the node it named is a request closed unsatisfied, even
// when a later rebuild moves the pod off before the world settles.
func (w *gangWorld) readUnmovedCloseAgainstTheNode(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance != nil || req.fromNode == "" {
		return
	}
	s := req.side
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if ok && w.identityOf(s, idx) == req.identity && pod.DeletionTimestamp == nil && pod.Spec.NodeName == req.fromNode {
			w.note("already-left-with-a-pod-still-on-the-node", "the move %s closed Completed (%s) on this pass and %s Instance %d, the one it was filed for, still runs pod %s on %s, the node it was asked to leave: %s", rec.RequestUUID, rec.Message, s.comp, idx, pod.Name, req.fromNode, w.picture())
		}
	}
}

// readIndexClaims reads every side's rows for an index two rows share or
// a replacement index two attempts claim: a gang surge and a move both
// take the lowest free index, and a claim both make would build two gangs
// under one name.
func (w *gangWorld) readIndexClaims() {
	for _, s := range w.sides {
		rows := map[int32]bool{}
		claims := map[int32]int32{}
		for _, r := range w.rows(s) {
			if rows[r.Index] {
				w.note("two-rows-at-one-index", "%s has two rows at index %d: %s", s.comp, r.Index, w.picture())
			}
			rows[r.Index] = true
			op := r.Operation
			if op == nil || op.SurgeIndex == nil || *op.SurgeIndex == r.Index {
				continue
			}
			if op.Type == workloadtypes.InstanceOperationUpdate && (op.Step == workloadtypes.UpdateStepGangSurgeTarget || op.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
				continue
			}
			if op.Type == workloadtypes.InstanceOperationMigrate && r.Phase != workloadtypes.InstancePhaseMigrating {
				continue
			}
			if other, taken := claims[*op.SurgeIndex]; taken {
				w.note("surge-index-claimed-twice", "%s rows %d and %d both claim index %d as their replacement: %s", s.comp, other, r.Index, *op.SurgeIndex, w.picture())
			}
			claims[*op.SurgeIndex] = r.Index
		}
	}
}

// readCeiling reads the live gangs on a side against the count plus the
// larger of the surge budget and the one gang a move adds: the roll's
// surges wait for a move in flight and a move waits for the roll's
// surges, so they never stack. A side a scale moved is the scaling
// model's to read.
func (w *gangWorld) readCeiling() {
	if w.scaled {
		return
	}
	for _, s := range w.sides {
		live := map[int32]bool{}
		for _, pod := range w.pods(s) {
			if idx, ok := query.InstanceIdxFromLabels(pod); ok && pod.DeletionTimestamp == nil {
				live[idx] = true
			}
		}
		extra := int32(1)
		if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			if budget := escalation.PerComponentMaxSurgeBudget(s.h.lifecycle.UpdateStrategy.RollingUpdate, s.h.replicas); budget != escalation.BudgetNoLimit && budget > extra {
				extra = budget
			}
		}
		if int32(len(live)) > s.h.replicas+extra {
			w.note("gangs-over-the-ceiling", "%s has %d Instances with live pods against %d wanted and %d allowed beside them: %s", s.comp, len(live), s.h.replicas, extra, w.picture())
		}
	}
}

// readWindows reads every record this probe filed for its wait and its
// window: a record that named the roll as what it waits for and was
// then rebound to its rebuilt Instance's index has its window measured
// again when the move starts, as the wait promised; a record closed
// Failed at its deadline after such a wait expired on a window the wait
// spent.
func (w *gangWorld) readWindows(passClock time.Time) {
	for _, req := range w.filed {
		s := req.side
		rec := s.h.migration(req.uuid)
		if rec == nil {
			continue
		}
		trail := w.trailOf(req.uuid)
		if moveWaitsForTheRoll(rec) {
			trail.waited = true
		}
		if rec.SourceInstance != req.source || strings.Contains(rec.Message, gangFollowText) {
			trail.followed = true
		}
		window := s.h.lifecycle.InstanceReadyTimeout.Duration
		switch {
		case !trail.windowRead && rec.SurgeAllocated() && !rec.Deadline.IsZero() && !passClock.IsZero():
			trail.windowRead = true
			if short := window - rec.Deadline.Sub(passClock); trail.waited && trail.followed && short > 0 {
				w.note("move-starts-with-the-window-the-rolls-wait-spent", "the move %s waited for the roll, followed its Instance to index %d, and started with %s of its %s window already spent: %s", req.uuid, rec.SourceInstance, short.Round(time.Second), window, w.picture())
			}
		case rec.Phase == workloadtypes.MigrationPhaseFailed && trail.waited && strings.Contains(rec.Message, "while "+gangFollowText):
			w.note("move-expired-after-a-named-wait-while-following-the-gang-surge", "the move %s named its wait for the roll, followed its Instance, and was closed Failed at a deadline the wait had spent: %s: %s", req.uuid, rec.Message, w.picture())
		}
	}
}

// pickGang is the gang a probe's target names on a side, or false when
// the side has none: the move model's picks, with the open gang read
// through the attempt the roll has on it.
func (w *gangWorld) pickGang(s *scaleSide, target gangTarget) (int32, bool) {
	switch target {
	case gangBehind:
		return w.pick(s, targetBehind)
	case gangDone:
		return w.pick(s, targetDone)
	case gangHeld:
		return w.pick(s, targetHeld)
	}
	return w.pick(s, targetOpen)
}

// workerPods lists the live worker pods of an Instance, by name.
func (w *gangWorld) workerPods(s *scaleSide, idx int32) []*corev1.Pod {
	var out []*corev1.Pod
	for _, pod := range s.h.podsOf(idx) {
		if pod.Labels[query.LabelRunner] == "worker" && pod.DeletionTimestamp == nil {
			out = append(out, pod)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// land plays the probe on the world: the request, the node it names, and
// the second verb after it. It reports false when no gang fits the
// probe's target.
func (w *gangWorld) land(p gangProbe) bool {
	s := w.sides[p.side]
	idx, ok := w.pickGang(s, p.target)
	if !ok {
		return false
	}
	w.path = append(w.path, fmt.Sprintf("%s on Instance %d of %s", p.verb, idx, s.comp))
	if w.landed == 0 {
		w.markBuilds()
	}
	w.landed++
	w.probe, w.probeTick = moveProbe{moment: p.moment, verb: verbRequest, side: p.side, target: targetBehind}, w.mticks
	w.backoffAtMove = w.targetInBackoff(s)
	w.gside, w.source, w.identity = s, idx, w.identityOf(s, idx)
	w.lossVerb = p.verb == gangRequestMemberLost || p.verb == gangRequestWorkerDown
	for _, pod := range s.h.podsOf(idx) {
		w.podsAtRequest[pod.UID] = true
	}
	workers := w.workerPods(s, idx)
	uuid := w.fileMoveRequest(s, idx)
	w.fromNode = w.request.fromNode
	if p.verb == gangRequestWorkerNode && len(workers) > 0 {
		w.nameNode(uuid, workers[len(workers)-1].Spec.NodeName)
	}
	switch p.verb {
	case gangRequestMemberLost:
		w.waitTicks(gangWaitTicks)
		w.loseMember(s, idx)
	case gangRequestWorkerDown:
		w.waitTicks(gangWaitTicks)
		w.loseWorkerNode(s, idx)
	}
	if p.moment == whenIdle {
		// With nothing under way the push is what lands beside the
		// request: the roll must go on around it.
		w.push(fixedImage)
		w.request.pushedAfter = true
	}
	return true
}

// nameNode names node on the request as the node the operator saw the
// gang on: a worker's node, when the operator means a worker.
func (w *gangWorld) nameNode(uuid, node string) {
	if rec := w.gside.h.migration(uuid); rec != nil {
		rec.FromNode = node
	}
	w.request.fromNode = node
	w.fromNode = node
	w.path = append(w.path, "the request names "+node)
}

// waitTicks ticks n times, so a request stands through at least one pass.
func (w *gangWorld) waitTicks(n int) {
	for i := 0; i < n; i++ {
		w.tick()
	}
}

// loseMember deletes one worker pod of the gang at idx, as a node
// reboot or an eviction would: the gang's restart policy rebuilds the
// whole gang. The Instance counts as one a verb took the pods of.
func (w *gangWorld) loseMember(s *scaleSide, idx int32) {
	cur := w.indexOf(s, w.identityOf(s, idx))
	workers := w.workerPods(s, cur)
	if len(workers) == 0 {
		return
	}
	w.takePodsOf(s, cur)
	if err := s.h.c.Delete(s.h.ctx, workers[0]); err != nil {
		w.t.Fatalf("delete worker pod %s: %v", workers[0].Name, err)
	}
	w.path = append(w.path, "worker pod "+workers[0].Name+" is lost")
}

// loseWorkerNode stops the kubelet under one worker of the gang at idx
// for good: the force-delete policy, when set, frees the pod at its
// threshold and the gang is rebuilt. A fresh node joins for the one lost.
func (w *gangWorld) loseWorkerNode(s *scaleSide, idx int32) {
	cur := w.indexOf(s, w.identityOf(s, idx))
	workers := w.workerPods(s, cur)
	if len(workers) == 0 || workers[0].Spec.NodeName == "" {
		return
	}
	node := workers[0].Spec.NodeName
	w.takePodsOf(s, cur)
	w.lostNodes[s][node] = true
	s.h.failNode(node)
	s.h.addNodes(fmt.Sprintf("%s-node-%d", s.comp, len(s.h.nodeNames)))
	w.path = append(w.path, "the kubelet under worker node "+node+" stops")
}

// takePodsOf records the Instance at idx as one a verb took the pods of,
// as the move model does for a loss: a replacement already standing
// elsewhere makes the loss a touch, not a loss.
func (w *gangWorld) takePodsOf(s *scaleSide, idx int32) {
	if w.replacementElsewhere(s, idx) {
		w.touched[s][w.identityOf(s, idx)] = true
		return
	}
	w.markMoved(s, idx)
}

// fileSecondRequest files a second request naming the index the first
// request named, as an operator who read the first request's index off
// the first record would: the Instance at that index now is whatever the
// roll put there.
func (w *gangWorld) fileSecondRequest() {
	s := w.gside
	row := s.h.instance(w.source)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.Operation != nil {
		return
	}
	w.fileMoveRequest(s, w.source)
	w.second = w.request
	w.path = append(w.path, fmt.Sprintf("a second request names index %d", w.source))
}

// play ticks the probe to its settled end; the second-request verb files
// its second request once the first has closed and plays out again. It
// reports whether the world settled.
func (w *gangWorld) play(p gangProbe) bool {
	settled := w.playOut()
	if settled && w.gside != nil && !w.sideComplete(w.gside) && w.memberPendingOnAStoppedNode() {
		// The roll's surge waits its placement grace on a member bound
		// to a node whose kubelet stopped, then retires the attempt; the
		// probe waits that out once.
		w.path = append(w.path, "the surge's placement grace is waited out")
		settled = w.playOut()
	}
	if p.verb != gangSecondRequest || !settled {
		return settled
	}
	w.fileSecondRequest()
	if w.second == nil {
		return settled
	}
	return w.playOut()
}

// finishProbe reads a probe's end: the move model's readings, then this
// file's.
func (w *gangWorld) finishProbe(settled bool) {
	w.classifyProbe(settled)
	w.readGang(settled)
}

// readGang reads the settled end of a probe: the builds of the Instance
// since the request, where the Instance stands against the node the
// request names, who holds that node now, and the second request's end.
func (w *gangWorld) readGang(settled bool) {
	if !settled || w.gside == nil || len(w.filed) == 0 {
		return
	}
	first := w.filed[0]
	rec := first.side.h.migration(first.uuid)
	if rec == nil {
		return
	}
	w.readBuildsSinceTheRequest(first, rec)
	w.readWhereTheGangStands(first, rec)
	if w.second != nil {
		w.readSecondRequest()
	}
}

// readBuildsSinceTheRequest counts the builds of the Instance the request
// named between the request and the move's own replacement, or the close
// of a request answered without a move, by the node each landed on. One
// build the roll made off the node answers the request; one build on the
// node the request names, moved again by the move, is two builds for one
// request; more is a finding of its own.
func (w *gangWorld) readBuildsSinceTheRequest(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted {
		return
	}
	s := req.side
	var since []moveBuild
	for _, b := range w.buildsBetween(s, req.identity, req.seqAt, 0) {
		if w.servedBuilds[b.uid] {
			since = append(since, b)
		}
	}
	if rec.SurgeInstance == nil {
		trail := w.records[rec.RequestUUID]
		var before []moveBuild
		for _, b := range since {
			if trail == nil || b.seq <= trail.completedSeq {
				before = append(before, b)
			}
		}
		before, repair := w.withoutTheRepairsRebuild(req, before)
		switch {
		case len(before) == 0 && repair != nil && w.memberLandedOn(w.fromNode, repair.seq):
			w.note("rebuilt-on-the-node-and-the-move-closed-satisfied", "the repair rebuilt %s Instance %d on %s, the node the move %s names, and the move still closed as already left: %s", s.comp, req.source, repair.node, rec.RequestUUID, w.picture())
		case len(before) == 0 && repair != nil:
			w.note("repaired-after-the-loss-off-the-node-and-the-move-closed-satisfied", "the repair rebuilt %s Instance %d once after the loss, at its index off %s, and the move %s closed as already left", s.comp, req.source, w.fromNode, rec.RequestUUID)
		case len(before) == 0:
			w.note("answered-without-a-build-since-the-request", "the move %s closed as already left with no build of %s Instance %d since the request: %s", rec.RequestUUID, s.comp, req.source, rec.Message)
		case len(before) == 1 && repair != nil && !w.memberLandedOn(w.fromNode, before[0].seq):
			w.note("repaired-after-the-loss-then-rebuilt-off-the-node-and-the-move-closed-satisfied", "the repair rebuilt %s Instance %d after the loss and the roll rebuilt it once more, at index %d off %s, and the move %s closed as already left", s.comp, req.source, before[0].index, w.fromNode, rec.RequestUUID)
		case len(before) == 1 && !w.memberLandedOn(w.fromNode, before[0].seq):
			w.note("rebuilt-off-the-node-and-the-move-closed-satisfied", "the roll rebuilt %s Instance %d once since the move %s was filed, at index %d off %s, and the move closed as already left", s.comp, req.source, rec.RequestUUID, before[0].index, w.fromNode)
		case len(before) == 1:
			w.note("rebuilt-on-the-node-and-the-move-closed-satisfied", "the roll rebuilt %s Instance %d on %s, the node the move %s names, and the move still closed as already left: %s", s.comp, req.source, before[0].node, rec.RequestUUID, w.picture())
		default:
			w.note("rebuilt-more-than-once-before-the-move-closed", "%s Instance %d was built %d times between the move %s and its close (%s): %s", s.comp, req.source, len(before), rec.RequestUUID, buildNodes(before), w.picture())
		}
		return
	}
	own := w.ownBuildSeq(req)
	if own == 0 {
		return
	}
	var before []moveBuild
	for _, b := range since {
		if b.seq < own {
			before = append(before, b)
		}
	}
	switch {
	case len(before) == 0:
		w.note("built-once-since-the-request", "%s Instance %d was built once since the move %s was filed, by the move, at index %d", s.comp, req.source, rec.RequestUUID, *rec.SurgeInstance)
	case len(before) == 1 && w.memberLandedOn(w.fromNode, own):
		w.note("rebuilt-on-the-requests-node-then-moved-again", "the roll or the repair rebuilt %s Instance %d on %s, the node the move %s names, and the move built it again at index %d: 2 builds for one request (%s)", s.comp, req.source, before[0].node, rec.RequestUUID, *rec.SurgeInstance, buildNodes(before))
	case len(before) == 1:
		w.note("moved-again-after-a-rebuild-off-the-requests-node", "%s Instance %d was rebuilt on %s, off %s, and the move %s still built it again at index %d: 2 builds for one request (%s): %s", s.comp, req.source, before[0].node, w.fromNode, rec.RequestUUID, *rec.SurgeInstance, buildNodes(before), w.picture())
	default:
		w.note("rebuilt-more-than-once-before-the-move", "%s Instance %d was built %d times between the move %s and its replacement (%s): %s", s.comp, req.source, len(before), rec.RequestUUID, buildNodes(before), w.picture())
	}
}

// withoutTheRepairsRebuild splits off the first build when the probe's
// verb lost a member and the gang's repair rebuilt it at its own index on
// the revision it ran: that build answers the loss, not the request.
func (w *gangWorld) withoutTheRepairsRebuild(req *moveRequestFacts, builds []moveBuild) ([]moveBuild, *moveBuild) {
	if !w.lossVerb || len(builds) == 0 || builds[0].index != req.source || builds[0].revision != req.sourceRev {
		return builds, nil
	}
	repair := builds[0]
	return builds[1:], &repair
}

// memberLandedOn reports a member of the request's Instance, built since
// the request and before build number until, standing on node.
func (w *gangWorld) memberLandedOn(node string, until int) bool {
	seq, seen := w.nodesSince[node]
	return seen && seq <= until
}

// buildNodes describes builds as index:revision@node in the order built.
func buildNodes(builds []moveBuild) string {
	var parts []string
	for _, b := range builds {
		parts = append(parts, fmt.Sprintf("%d:%s@%s", b.index, b.revision, b.node))
	}
	return strings.Join(parts, " ")
}

// readWhereTheGangStands reads a completed request against the node it
// names: a live pod of the Instance the operator asked about still there
// is a request closed unsatisfied; a pod of another Instance there is the
// roll's own placement, which a request binds nothing against.
func (w *gangWorld) readWhereTheGangStands(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted || w.fromNode == "" {
		return
	}
	s := req.side
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil || pod.Spec.NodeName != w.fromNode {
			continue
		}
		if w.identityOf(s, idx) == req.identity {
			// A moved Instance's pod on the node is the move model's
			// reading of the replacement; an unmoved one is this file's.
			if rec.SurgeInstance == nil {
				w.note("already-left-with-a-pod-still-on-the-node", "the move %s closed Completed (%s) and %s Instance %d, the one it was filed for, still runs pod %s on %s, the node it was asked to leave: %s", rec.RequestUUID, rec.Message, s.comp, idx, pod.Name, w.fromNode, w.picture())
			}
			continue
		}
		class := "another-instance-landed-on-the-moves-node"
		if idx == req.source {
			class = "the-next-gang-took-the-requests-index-and-its-node"
		}
		w.note(class, "the move %s closed Completed (%s); %s Instance %d, another gang, runs pod %s on %s, the node the request named: %s", rec.RequestUUID, rec.Message, s.comp, idx, pod.Name, w.fromNode, w.picture())
	}
}

// readSecondRequest reads the second request's end: it named an index,
// and the Instance at that index now is what it moved or found already
// off the node.
func (w *gangWorld) readSecondRequest() {
	req := w.second
	rec := req.side.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted {
		return
	}
	same := req.identity == w.identity
	switch {
	case rec.SurgeInstance == nil && same:
		w.note("second-request-on-the-same-instance-closed-already-left", "the second request %s named index %d, still the first request's Instance, and closed as already left: %s", req.uuid, req.source, rec.Message)
	case rec.SurgeInstance == nil:
		w.note("second-request-on-the-reused-index-closed-already-left", "the second request %s named index %d, now another Instance's, and closed as already left: %s", req.uuid, req.source, rec.Message)
	case same:
		w.note("second-request-moved-the-same-instance-again", "the second request %s named index %d, still the first request's Instance, and moved it to index %d", req.uuid, req.source, *rec.SurgeInstance)
	default:
		w.note("second-request-moved-the-instance-now-at-the-index", "the second request %s named index %d, now another Instance's, and moved that Instance to index %d: a request names an index, and the Instance under it may have changed", req.uuid, req.source, *rec.SurgeInstance)
	}
}

// gangMoments lists the moments a probe may land at, in the order the
// explore plays them.
var gangMoments = []moveMoment{whenIdle, whenSettling, whenRotating, whenDraining, whenLast, whenCanaryStep, whenHeld, whenPaused, whenScalingUp, whenScalingDown}

// gangShape is one probe shape: the verb and the gang it lands on.
type gangShape struct {
	verb   gangVerb
	target gangTarget
}

// boundedGangShapes keeps, per moment, the probes operators meet most,
// so the bounded run stays inside its time: the request on
// the gang the roll is replacing now, the one it reaches next, the one
// already moved; a member lost and a worker named beside the roll.
var boundedGangShapes = map[moveMoment][]gangShape{
	whenIdle:     {{gangRequest, gangDone}, {gangRequestMemberLost, gangDone}},
	whenSettling: {{gangRequest, gangOpen}, {gangRequest, gangBehind}},
	whenRotating: {{gangRequest, gangOpen}, {gangRequest, gangDone}, {gangRequestWorkerNode, gangOpen}, {gangRequestMemberLost, gangBehind}, {gangRequestWorkerDown, gangBehind}, {gangSecondRequest, gangOpen}},
	whenDraining: {{gangRequest, gangOpen}},
	whenLast:     {{gangRequest, gangOpen}, {gangRequestWorkerNode, gangOpen}},
	whenPaused:   {{gangRequest, gangBehind}},
}

// probesAt lists the probes tried from a moment: the bounded table on the
// first side, the decode side's request on the gang the roll is replacing
// while it rotates, plus the held gang where a partition stands; in full
// mode every verb on every target on both sides.
func (w *gangWorld) probesAt(m moveMoment, full bool) []gangProbe {
	if !full {
		var out []gangProbe
		for _, shape := range boundedGangShapes[m] {
			out = append(out, gangProbe{moment: m, verb: shape.verb, side: 0, target: shape.target})
		}
		if d := w.decodeSideIndex(); d >= 0 && m == whenRotating {
			out = append(out, gangProbe{moment: m, verb: gangRequest, side: d, target: gangOpen})
		}
		if w.cfg.settings.partition > 0 && m == whenRotating {
			out = append(out, gangProbe{moment: m, verb: gangRequest, side: 0, target: gangHeld})
		}
		return out
	}
	sides := []int{0}
	if d := w.decodeSideIndex(); d >= 0 {
		sides = append(sides, d)
	}
	targets := []gangTarget{gangOpen, gangBehind, gangDone}
	if w.cfg.settings.partition > 0 {
		targets = append(targets, gangHeld)
	}
	var out []gangProbe
	for _, side := range sides {
		for verb := gangRequest; verb <= gangSecondRequest; verb++ {
			for _, target := range targets {
				out = append(out, gangProbe{moment: m, verb: verb, side: side, target: target})
			}
		}
	}
	return out
}

// decodeSideIndex is the index of the decode side among the sides, -1
// when the shape has none.
func (w *gangWorld) decodeSideIndex() int {
	for i, s := range w.sides {
		if s.comp == workloadtypes.ComponentDecoder {
			return i
		}
	}
	return -1
}

// explore runs one configuration: the moments kept, every probe from
// every moment played to its end, then the random runs.
func (w *gangWorld) explore(full bool, seed int64, runs int) {
	w.t.Helper()
	budget := gangTickBudgetBounded
	if full {
		budget = gangTickBudgetFull
	}
	w.reachIdle()
	snaps := w.momentSnapshots(full)
	probesAt := func(m moveMoment) []gangProbe { return w.probesAt(m, full) }
	playProbesFromTheMoments(w.moveWorld, w, snaps, gangMoments, probesAt, budget)
	w.randomRuns(snaps[whenIdle], seed, runs, budget)
}

// randomRuns plays the roll from idle and lands one probe of a random
// shape at a random tick of it, under a fixed seed.
func (w *gangWorld) randomRuns(idle *scaleSnapshot, seed int64, runs, budget int) {
	w.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		if w.mticks >= budget || idle == nil {
			w.skipped++
			continue
		}
		w.startProbe(idle)
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		w.push(fixedImage)
		w.probes++
		p := gangProbe{moment: whenRotating, verb: gangVerb(rng.Intn(int(gangSecondRequest) + 1)), target: gangTarget(rng.Intn(3))}
		if d := w.decodeSideIndex(); d >= 0 && rng.Intn(2) == 0 {
			p.side = d
		}
		for i, wait := 0, rng.Intn(12); i < wait; i++ {
			w.tick()
		}
		if !w.land(p) {
			w.finishProbe(w.playOut())
			continue
		}
		w.finishProbe(w.play(p))
	}
}

// gangReferenceConfigs are the configurations every run explores: the
// reference gang shapes. Two gangs of two under a surge of one; eight
// gangs of eight under RecreatePod at the chart's budget and under a
// surge of a quarter; three prefill and three decode gangs of eight under
// RecreatePod; one gang of four under RecreatePod.
func gangReferenceConfigs() []gangConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []gangConfig{
		{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: surge, budget: "1"}}}},
		{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: recreate}}}},
		{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: surge, budget: "25%"}}}},
		{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 8}, settings: scaleSettings{prefill: recreate, decode: recreate}}}},
		{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{1, 0, 4}, settings: scaleSettings{prefill: recreate}}}},
	}
}

// gangConfigs lists the configurations of a run: the reference ones and,
// in full mode, the default scheduler's timing beside each, the
// force-delete policy left out, a partition, the ratio rule on the pair,
// six prefill and two decode gangs of eight, and the pairs of gangs the
// move model drives.
func gangConfigs(full bool) []gangConfig {
	configs := gangReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	for _, cfg := range gangReferenceConfigs() {
		cfg.staggered = true
		configs = append(configs, cfg)
	}
	for _, cfg := range gangReferenceConfigs()[:3] {
		cfg.forceDeleteOff = true
		configs = append(configs, cfg)
	}
	return append(configs,
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{6, 2, 8}, settings: scaleSettings{prefill: recreate, decode: recreate}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: recreate, partition: 2}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: surge, partition: 2, budget: "25%"}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 8}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 4}, settings: scaleSettings{prefill: recreate}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{4, 0, 8}, settings: scaleSettings{prefill: surge, budget: "50%"}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 2, 8}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}}}},
		gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{4, 4, 4}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true}}}},
	)
}

// gangExpectedClasses are the readings of this file a probe may end
// with that are not findings, beside the move model's.
var gangExpectedClasses = map[string]bool{
	"move-on-a-gang-the-scale-down-removes-refused-as-beyond-the-count": true,
	"built-once-since-the-request":                                      true,
	"answered-without-a-build-since-the-request":                        true,
	"rebuilt-off-the-node-and-the-move-closed-satisfied":                true,
	"second-request-on-the-same-instance-closed-already-left":           true,
	"second-request-on-the-reused-index-closed-already-left":            true,
	"second-request-moved-the-same-instance-again":                      true,
	"second-request-moved-the-instance-now-at-the-index":                true,
	// After a lost member the gang's repair rebuilds it once at its own
	// index; that build answers the loss, not the request.
	"repaired-after-the-loss-off-the-node-and-the-move-closed-satisfied":              true,
	"repaired-after-the-loss-then-rebuilt-off-the-node-and-the-move-closed-satisfied": true,
	// The scaling world notes a shape whose held moment it does not reach
	// within the bound; no probe lands at that moment for the shape.
	"held-not-reached": true,
}

// knownGangClasses are the readings of this file the model shows on
// the current engine, each with the picture behind it. A finding in a
// known class is reported and does not fail the run; a change of
// behaviour removes its entry and the lock test that holds the picture.
var knownGangClasses = map[string]string{
	"the-next-gang-took-the-requests-index-and-its-node":           "a gang surge frees the index of the gang it replaced, the next gang surge takes that index as the lowest free one, and its members land on the least-loaded nodes, among them the node the request named once the old gang left it; the request closed as already left since the Instance it was filed for runs elsewhere; a request binds the Instance, not the node, and no rule keeps the Component's later builds off a node a request named; whether one should is a choice for the maintainers (held by TestMoveGang_TheRequestsIndexIsReusedByTheNextGangOnTheNodeTheRequestNamed)",
	"another-instance-landed-on-the-moves-node":                    "the same placement under another index: a gang built after the request closed lands on the node the request named, as the least-loaded node then (the same choice)",
	"move-waits-unnamed-while-the-roll-rebuilds-its-gang-in-place": "a request on a gang the roll is rebuilding in place is deferred without a word until the rebuilt gang is Ready, since an attempt in flight is expected to end by itself; a gang of eight takes as long as its slowest member; it is the wait every source mid-update gets, and nothing names it",
	"move-waits-unnamed-while-the-repair-rebuilds-its-gang":        "a request on a gang its repair is rebuilding is deferred without a word until the gang is Ready again (the same unnamed wait)",
	"move-waits-unnamed-behind-the-move-in-flight-on-its-instance": "a second request on an Instance whose first request is still moving it stands Accepted with no text until the first closes: the pass drives one record per Instance and says nothing on the one behind it: a queued request carries no text",
	"move-past-its-accept-deadline-while-waiting-for-the-roll":     "a request waiting for the roll's surge replacements keeps the deadline it was accepted with on its record while the clock passes it: the deadline stands still for that wait and is measured again from the first pass with no surge in flight, as the text says",
}

// A failure message alone cannot show which copy the scale-down removed.
func TestMoveGang_ARefusalForAKeptCopyIsUnexpected(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 0, 8}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	s := w.sides[0]
	w.setReplicas(s, 2)
	w.tick()
	uuid := w.fileMoveRequest(s, 0)
	rec := *s.h.migration(uuid)
	rec.Phase = workloadtypes.MigrationPhaseFailed
	rec.Message = "source Instance 0 is beyond the Component's count of 2; the scale-down removes it"
	w.readCompletion(s, rec)
	if w.counts["move-failed"] != 1 {
		t.Fatalf("expected one unexpected refusal for a kept copy, got %v", sortedFindingClasses(w.findings))
	}
}

// gangKnownClasses are every known class a run reads against: the
// scaling model's, the move model's and this file's.
func gangKnownClasses() map[string]string {
	out := scaleKnownClasses()
	for class, text := range knownGangClasses {
		out[class] = text
	}
	return out
}

// exploreGangConfig explores one configuration and reports what it found.
func exploreGangConfig(t *testing.T, cfg gangConfig, full bool, seed int64, runs int) probeResult[gangConfig] {
	t.Helper()
	began := time.Now()
	w := newGangWorld(t, cfg)
	w.explore(full, seed, runs)
	return probeResultOf(w.moveWorld, cfg, began)
}

// gangExplore runs the model over the configurations keep admits, a
// bounded number at a time in parallel, and reports every class.
func gangExplore(t *testing.T, keep func(gangConfig) bool) {
	t.Helper()
	runModel(t, modelRun[gangConfig]{fullEnv: moveGangFullEnv, onlyEnv: moveGangOnlyEnv, runs: 1, fullRuns: 4, fullWorkers: gangWorkers, configs: gangConfigs, explore: exploreGangConfig, known: gangKnownClasses(), expected: gangExpectedClasses}, keep)
}

// TestMoveGang_EveryRequestOnAGangBesideAPushEndsOnTheInstance explores
// every configuration: a move request on a gang while a push is in
// flight, at every moment of the roll, naming the leader's node or a
// worker's, alone, with a member lost after it, with a worker's node
// stopped after it, and with a second request on the same index, leaves
// the record naming the Instance the operator asked about, the Instance
// built at most once between the request and its answer and off the node
// a completed request names, no index claimed twice, no gang over the
// ceiling, the record closed or naming its wait, and the roll finished
// or holding for a reason it names.
func TestMoveGang_EveryRequestOnAGangBesideAPushEndsOnTheInstance(t *testing.T) {
	gangExplore(t, func(gangConfig) bool { return true })
}

// playOneGangProbe plays one probe from a moment on a fresh world to its
// settled end and returns the world for a test's own reading.
func playOneGangProbe(t *testing.T, cfg gangConfig, p gangProbe) *gangWorld {
	t.Helper()
	w := newGangWorld(t, cfg)
	playOneProbeFromTheMoment(t, w.moveWorld, w, p.moment, p, "gang")
	return w
}

// podsOfTheInstanceOffTheNode fails the test when a live pod of the
// Instance the request named still stands on the node it names.
func (w *gangWorld) podsOfTheInstanceOffTheNode(t *testing.T) {
	t.Helper()
	s := w.gside
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if ok && w.identityOf(s, idx) == w.identity && pod.DeletionTimestamp == nil && pod.Spec.NodeName == w.fromNode {
			t.Errorf("%s Instance %d, the one the request was filed for, still runs pod %s on %s, the node it was asked to leave; picture: %s", s.comp, idx, pod.Name, w.fromNode, w.picture())
		}
	}
}

// eventsNaming counts the side's events with the reason and the request
// id, from the request on.
func (w *gangWorld) eventsNaming(req *moveRequestFacts, reason workloadtypes.EventReason) int {
	n := 0
	s := req.side
	for _, e := range s.h.events[min(req.eventsAt, len(s.h.events)):] {
		if strings.Contains(e, " "+string(reason)+" ") && strings.Contains(e, "uuid="+req.uuid) {
			n++
		}
	}
	return n
}

// TestMoveGang_ARequestOnTheGangTheRollIsSurgingFollowsItAndClosesAlreadyLeft
// holds the reference picture of two gangs of a leader and a worker
// under SurgeThenDrain with a surge of one. Version 2 is pushed; while
// the roll's copy of gang 0 comes up at index 2, the operator asks gang 0
// off its leader's node. The record names the roll as what it waits for.
// The copy serves, the old gang 0 leaves, and the record follows the
// Instance to index 2, saying so once. On the first pass with no surge in
// flight the request closes Completed with nothing to move: the Instance
// runs at index 2 off the node, no replacement is built, one completion
// event says so. The roll finishes with both gangs on version 2.
func TestMoveGang_ARequestOnTheGangTheRollIsSurgingFollowsItAndClosesAlreadyLeft(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, budget: "1"}}}}
	w := playOneGangProbe(t, cfg, gangProbe{moment: whenSettling, verb: gangRequest, side: 0, target: gangOpen})
	s := w.gside
	req := w.request
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance != nil || !strings.Contains(rec.Message, "nothing to move") {
		t.Fatalf("the move should close Completed with nothing to move; got %v; picture: %s", rec, w.picture())
	}
	if !w.trailOf(req.uuid).waited {
		t.Errorf("the record should have named the roll as what it waits for while the copy of gang %d came up", req.source)
	}
	if rec.SourceInstance == req.source {
		t.Errorf("the record should follow the Instance to the copy's index; it still names %d; picture: %s", req.source, w.picture())
	}
	if idx := w.indexOf(s, req.identity); rec.SourceInstance != idx {
		t.Errorf("the record names index %d; the Instance the request was filed for stands at index %d; picture: %s", rec.SourceInstance, idx, w.picture())
	}
	if n := w.eventsNaming(req, workloadtypes.EventReasonMigrationSourceRebuilt); n != 1 {
		t.Errorf("one event should say the record follows the rebuilt Instance; got %d", n)
	}
	if n := w.eventsNaming(req, workloadtypes.EventReasonMigrationCompleted); n != 1 {
		t.Errorf("one event should say the move completed; got %d", n)
	}
	w.podsOfTheInstanceOffTheNode(t)
	if !w.complete() {
		t.Errorf("the roll should finish around the request; picture: %s", w.picture())
	}
	builds := w.buildsBetween(s, req.identity, req.seqAt, 0)
	if len(builds) > 1 {
		t.Errorf("the roll's copy should be the only build of gang %d since the request; builds %s", req.source, buildNodes(builds))
	}
	for _, b := range builds {
		if b.node == w.fromNode {
			t.Errorf("the roll's copy of gang %d landed on %s, the node the request names; builds %s", req.source, w.fromNode, buildNodes(builds))
		}
	}
}

// TestMoveGang_TheRequestsIndexIsReusedByTheNextGangOnTheNodeTheRequestNamed
// holds the current placement on the same shape and probe: once gang 0 has
// gone to index 2 and the request has closed, the roll's copy of gang 1
// takes index 0, the lowest free, and its members land on the
// least-loaded nodes, the node the request named among them. The Instance
// the operator asked about is off that node; the gang now at index 0 is
// another Instance, which the request never bound. A rule that keeps a
// request's node off the Component's later builds flips the last check.
func TestMoveGang_TheRequestsIndexIsReusedByTheNextGangOnTheNodeTheRequestNamed(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, budget: "1"}}}}
	w := playOneGangProbe(t, cfg, gangProbe{moment: whenSettling, verb: gangRequest, side: 0, target: gangOpen})
	s := w.gside
	req := w.request
	if rec := s.h.migration(req.uuid); rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance != nil {
		t.Fatalf("the move should close Completed with nothing to move; got %v; picture: %s", rec, w.picture())
	}
	w.podsOfTheInstanceOffTheNode(t)
	row := s.h.instance(req.source)
	if row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.RunningRevision != s.h.target.Name || w.identityOf(s, req.source) == req.identity {
		t.Fatalf("index %d should hold another gang, Ready on version 2; row %v, identity %d against the request's %d; picture: %s", req.source, row, w.identityOf(s, req.source), req.identity, w.picture())
	}
	onNode := false
	for _, pod := range s.h.podsOf(req.source) {
		if pod.Spec.NodeName == w.fromNode {
			onNode = true
		}
	}
	if !onNode {
		t.Errorf("current placement: the gang at index %d has a member on %s, the node the request named; its pods stand on %s; picture: %s", req.source, w.fromNode, w.nodesOfIndex(s, req.source), w.picture())
	}
	if n := w.counts["the-next-gang-took-the-requests-index-and-its-node"]; n != 1 {
		t.Errorf("the model should read the reused index on the request's node once; classes %v", sortedFindingClasses(w.findings))
	}
}

// nodesOfIndex lists the nodes the live pods at an index stand on.
func (w *gangWorld) nodesOfIndex(s *scaleSide, idx int32) string {
	var nodes []string
	for _, pod := range s.h.podsOf(idx) {
		nodes = append(nodes, pod.Spec.NodeName)
	}
	sort.Strings(nodes)
	return strings.Join(nodes, ",")
}

// TestMoveGang_AMoveOfAWholeGangLandsEveryMemberOffTheNode holds the
// move of a gang with no roll open: eight gangs of a leader and seven
// workers under RecreatePod. The operator asks gang 7 off its leader's
// node, and version 2 is pushed beside the request. The move builds one
// whole gang at the next free index with no member on that node, drains
// the old gang and removes its row; the request closes Completed once;
// the push finishes with eight whole gangs on version 2.
func TestMoveGang_AMoveOfAWholeGangLandsEveryMemberOffTheNode(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}}
	w := playOneGangProbe(t, cfg, gangProbe{moment: whenIdle, verb: gangRequest, side: 0, target: gangDone})
	s := w.gside
	req := w.request
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		t.Fatalf("the move should close Completed with a replacement; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the push should finish around the move; picture: %s", w.picture())
	}
	if pods := s.h.podsOf(*rec.SurgeInstance); int32(len(pods)) != w.podsPerInstance(s) {
		t.Errorf("the replacement gang %d should be whole with %d pods; it has %d", *rec.SurgeInstance, w.podsPerInstance(s), len(pods))
	}
	w.podsOfTheInstanceOffTheNode(t)
	if row := s.h.instance(req.source); row != nil {
		t.Errorf("the source row %d should be gone after the move; it reads %v", req.source, row)
	}
	if n := w.eventsNaming(req, workloadtypes.EventReasonMigrationCompleted); n != 1 {
		t.Errorf("one event should say the move completed; got %d", n)
	}
	if n := w.counts["built-once-since-the-request"]; n != 1 {
		t.Errorf("the model should read one build since the request, the move's; classes %v", sortedFindingClasses(w.findings))
	}
}

// TestMoveGang_TheRollsSurgesAndTheMoveNeverClaimOneIndex holds the index
// rule on eight gangs of eight under a surge of two: a request on the
// gang the roll is replacing, one on a gang already moved and one on a
// gang still waiting, each while the roll rotates with two copies coming
// up. At no pass do two rows share an index or two attempts claim one
// replacement index, and the live gangs never exceed ten. Every request
// closes Completed and the roll finishes.
func TestMoveGang_TheRollsSurgesAndTheMoveNeverClaimOneIndex(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, budget: "25%"}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	snap := w.momentSnapshots(false)[whenRotating]
	if snap == nil {
		t.Fatalf("the roll never reached its rotating moment")
	}
	for _, target := range []gangTarget{gangOpen, gangDone, gangBehind} {
		w.startProbe(snap)
		w.path = append(w.path, "at rotating")
		if !w.land(gangProbe{moment: whenRotating, verb: gangRequest, side: 0, target: target}) {
			t.Fatalf("no gang fits the target %s; picture: %s", target, w.picture())
		}
		settled := w.playOut()
		w.finishProbe(settled)
		if !settled || !w.complete() {
			t.Fatalf("the roll should finish around the request on the %s gang; picture: %s", target, w.picture())
		}
		if rec := w.gside.h.migration(w.request.uuid); rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted {
			t.Fatalf("the request on the %s gang should close Completed; got %v; picture: %s", target, rec, w.picture())
		}
	}
	for _, class := range []string{"surge-index-claimed-twice", "two-rows-at-one-index", "gangs-over-the-ceiling", "move-record-names-another-instance"} {
		if f, read := w.findings[class]; read {
			t.Errorf("%s: %s", class, f.message)
		}
	}
}

// During a roll from three gangs to two, a move on the departing gang names the scale-down.
// Both surviving gangs finish with eight pods on the new version.
func TestMoveGang_ARequestOnAGangTheScaleDownRemovesIsRefusedNamingTheScaleDown(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 0, 8}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	snap := w.momentSnapshots(false)[whenRotating]
	if snap == nil {
		t.Fatalf("the roll never reached its rotating moment")
	}
	w.startProbe(snap)
	s := w.sides[0]
	w.setReplicas(s, 2)
	uuid := w.fileMoveRequest(s, 2)
	w.gside, w.source = s, 2
	w.identity = w.identityOf(s, 2)
	w.fromNode = w.request.fromNode
	for _, pod := range s.h.podsOf(2) {
		w.podsAtRequest[pod.UID] = true
	}
	settled := w.playOut()
	w.finishProbe(settled)
	rec := s.h.migration(uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseFailed {
		t.Fatalf("the move should close Failed; got %v; picture: %s", rec, w.picture())
	}
	if want := "Instance 2 is an extra copy beyond the Component's count of 2. Let the scale-down remove it."; rec.Message != want {
		t.Errorf("the refusal should name the scale-down; got %q, want %q", rec.Message, want)
	}
	if rec.SurgeInstance != nil {
		t.Errorf("a refused move must not build a replacement; record=%+v", *rec)
	}
	if n := w.eventsNaming(w.request, workloadtypes.EventReasonMigrationRequestRejected); n != 1 {
		t.Errorf("one event should say the move was refused; got %d", n)
	}
	if n := w.eventsNaming(w.request, workloadtypes.EventReasonMigrationFromNodeMismatch); n != 0 {
		t.Errorf("no event should blame the nodes; got %d", n)
	}
	if n := w.counts["move-on-a-gang-the-scale-down-removes-refused-as-beyond-the-count"]; n != 1 {
		t.Errorf("the model should read the refusal once; classes %v", sortedFindingClasses(w.findings))
	}
	if !settled || !w.complete() {
		t.Fatalf("the roll and the scale-down should finish around the refusal; picture: %s", w.picture())
	}
	rows := w.rows(s)
	if len(rows) != 2 {
		t.Fatalf("two gangs should stand after the scale-down; got %d; picture: %s", len(rows), w.picture())
	}
	for _, r := range rows {
		if r.Phase != workloadtypes.InstancePhaseReady {
			t.Errorf("gang %d should stand Ready; it reads %v", r.Index, r.Phase)
		}
		if live := len(s.h.podsOf(r.Index)); live != 8 {
			t.Errorf("gang %d should be whole with 8 pods; it has %d", r.Index, live)
		}
	}
}

// The scale-down can keep the two higher-numbered gangs when the first gang is on a cordoned node.
func TestMoveGang_TheScaleDownCanRemoveTheLowestIndex(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 0, 8}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	snap := w.momentSnapshots(false)[whenRotating]
	if snap == nil {
		t.Fatal("the roll did not start")
	}
	w.startProbe(snap)
	s := w.sides[0]
	for _, pod := range s.h.podsOf(0) {
		if query.RoutedRunner(pod) {
			s.h.cordonNode(pod.Spec.NodeName)
		}
	}
	w.setReplicas(s, 2)
	uuid := w.fileMoveRequest(s, 0)
	w.tick()
	rec := s.h.migration(uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseFailed || rec.SurgeAllocated() {
		t.Fatalf("expected the move to end without a replacement, got %+v", rec)
	}
	if want := "Instance 0 is an extra copy beyond the Component's count of 2. Let the scale-down remove it."; rec.Message != want {
		t.Errorf("move says %q, want %q", rec.Message, want)
	}
}

// TestMoveGang_ARequestOnAGangTheRollRebuildsInPlaceWaitsUnnamedUntilItIsReady
// holds the current picture on eight gangs of eight under RecreatePod:
// while the roll rotates the operator asks the gang the roll is rebuilding
// right now off its leader's node. The record stands Accepted with no
// text through the rebuild, since the drive names only the waits no
// attempt in flight ends, and closes Completed once the gang is Ready
// again: as already left when the rebuilt leader landed elsewhere, else
// with a replacement built off the node. A rule that names the wait on
// the record flips the first check.
func TestMoveGang_ARequestOnAGangTheRollRebuildsInPlaceWaitsUnnamedUntilItIsReady(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 8}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	snap := w.momentSnapshots(false)[whenRotating]
	if snap == nil {
		t.Fatalf("the roll never reached its rotating moment")
	}
	w.startProbe(snap)
	w.path = append(w.path, "at rotating")
	if !w.land(gangProbe{moment: whenRotating, verb: gangRequest, side: 0, target: gangOpen}) {
		t.Fatalf("no gang is being rebuilt; picture: %s", w.picture())
	}
	s := w.gside
	req := w.request
	unnamed := 0
	for i := 0; i < moveSettleTicks; i++ {
		rec := s.h.migration(req.uuid)
		if rec == nil || rec.Phase.Terminal() {
			break
		}
		row := s.h.instance(req.source)
		rebuilding := row != nil && row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate
		if rebuilding && rec.Message == "" {
			unnamed++
		}
		if rebuilding && rec.Message != "" {
			t.Fatalf("the record named a wait while the gang was rebuilt in place: %q; a rule change, not the current picture; picture: %s", rec.Message, w.picture())
		}
		w.tick()
	}
	if unnamed == 0 {
		t.Fatalf("current picture: the record stands Accepted with no text through the rebuild; it was never read so; picture: %s", w.picture())
	}
	if !w.playOut() {
		t.Fatalf("the world never settled; picture: %s", w.picture())
	}
	w.finishProbe(true)
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted {
		t.Fatalf("the request should close Completed once the gang is Ready again; got %v; picture: %s", rec, w.picture())
	}
	w.podsOfTheInstanceOffTheNode(t)
	if !w.complete() {
		t.Errorf("the roll should finish around the request; picture: %s", w.picture())
	}
	t.Logf("the record stood unnamed for %d tick(s) of the rebuild and closed %q; classes %v", unnamed, rec.Message, sortedFindingClasses(w.findings))
}

// cordonEveryNodeBut marks every live node of a side unschedulable except
// the ones named, so the next pods placed land among those.
func (w *gangWorld) cordonEveryNodeBut(s *scaleSide, keep ...string) {
	kept := map[string]bool{}
	for _, name := range keep {
		kept[name] = true
	}
	for _, name := range s.h.nodeNames {
		if !kept[name] && !s.h.deadNodes[name] && !s.h.cordonedNodes[name] {
			s.h.cordonNode(name)
		}
	}
	w.path = append(w.path, fmt.Sprintf("every node but %v is cordoned", keep))
}

// uncordonEveryNode removes every cordon of a side.
func (w *gangWorld) uncordonEveryNode(s *scaleSide) {
	for name := range s.h.cordonedNodes {
		node := &corev1.Node{}
		if err := s.h.c.Get(s.h.ctx, k8stypes.NamespacedName{Name: name}, node); err != nil {
			w.t.Fatalf("get node %s: %v", name, err)
		}
		node.Spec.Unschedulable = false
		if err := s.h.c.Update(s.h.ctx, node); err != nil {
			w.t.Fatalf("uncordon node %s: %v", name, err)
		}
	}
	s.h.cordonedNodes = map[string]bool{}
	w.path = append(w.path, "every cordon is removed")
}

func (w *gangWorld) waitForCopyOnLeaderNode(s *scaleSide, source int32) {
	w.t.Helper()
	node := s.h.podOf(source, workloadtypes.RunnerLeader).Spec.NodeName
	for range moveSettleTicks {
		w.tick()
		row := s.h.instance(source)
		if row == nil || row.Operation == nil || row.Operation.SurgeIndex == nil {
			continue
		}
		for _, pod := range s.h.podsOf(*row.Operation.SurgeIndex) {
			if query.RoutedRunner(pod) && pod.Spec.NodeName != "" && pod.Spec.NodeName == node {
				return
			}
		}
	}
	w.t.Fatalf("the rollout did not place the copy of gang %d's leader on %q", source, node)
}

// The copy's leader already occupies the requested node when the operator files the move.
// The request follows the gang and gets its full timeout when the rollout releases it.
func TestMoveGang_ARequestThatFollowedItsGangMeasuresItsWindowFromTheRollsRelease(t *testing.T) {
	cfg := gangConfig{moveConfig: moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, budget: "1"}}}}
	w := newGangWorld(t, cfg)
	w.reachIdle()
	s := w.prefill()
	w.startProbe(w.snapshot())
	var held []string
	for _, pod := range s.h.livePods() {
		held = append(held, pod.Spec.NodeName)
	}
	w.cordonEveryNodeBut(s, held...)
	w.push(fixedImage)
	w.waitForCopyOnLeaderNode(s, 0)
	if !w.land(gangProbe{moment: whenSettling, verb: gangRequest, side: 0, target: gangOpen}) {
		t.Fatalf("the roll should be surging a gang; picture: %s", w.picture())
	}
	req := w.request
	window := s.h.lifecycle.InstanceReadyTimeout.Duration
	rec, _ := w.tickUntilTheWaitIsNamed(s, req.uuid)
	if rec == nil || !moveWaitsForTheRoll(rec) {
		t.Fatalf("the record should name the roll as what it waits for; got %v; picture: %s", rec, w.picture())
	}
	waitedFrom := w.clk.Now()
	for i := 0; i < moveSettleTicks; i++ {
		rec = s.h.migration(req.uuid)
		if rec == nil || rec.Phase.Terminal() || rec.SourceInstance != req.source {
			break
		}
		w.tick()
	}
	if rec == nil || rec.Phase.Terminal() || rec.SourceInstance == req.source {
		t.Fatalf("the record should follow the Instance to the copy's index while open; got %v; picture: %s", rec, w.picture())
	}
	waited := w.clk.Now().Sub(waitedFrom)
	w.uncordonEveryNode(s)
	startedAt := w.clk.Now()
	for i := 0; i < moveSettleTicks; i++ {
		rec = s.h.migration(req.uuid)
		if rec == nil || rec.Phase.Terminal() || rec.SurgeAllocated() {
			break
		}
		startedAt = w.clk.Now()
		w.tick()
	}
	if rec == nil || !rec.SurgeAllocated() {
		t.Fatalf("the move should start once no surge is in flight, since the Instance sits on %s; got %v; picture: %s", w.fromNode, rec, w.picture())
	}
	// The pass that started the move ran at the clock before its tick.
	left := rec.Deadline.Sub(startedAt)
	if !w.playOut() {
		t.Fatalf("the world never settled after the move started; picture: %s", w.picture())
	}
	w.finishProbe(true)
	w.podsOfTheInstanceOffTheNode(t)
	if final := s.h.migration(req.uuid); final == nil || final.Phase != workloadtypes.MigrationPhaseCompleted {
		t.Errorf("the move should close Completed; got %v; picture: %s", final, w.picture())
	}
	if waited < scaleRollLeastStep {
		t.Fatalf("the wait for the roll should span at least one tick for the reading to hold; it spanned %s", waited)
	}
	if !rec.Deadline.After(rec.StartedAt.Add(window)) || left != window {
		t.Errorf("the move should start with its whole %s window measured from the roll's release; the deadline reads %s for a request accepted at %s, and the move started at %s with %s left", window, rec.Deadline.Time, rec.StartedAt.Time, startedAt, left)
	}
	if n := w.counts["move-starts-with-the-window-the-rolls-wait-spent"]; n != 0 {
		t.Errorf("the model should read no spent window; classes %v", sortedFindingClasses(w.findings))
	}
	t.Logf("the request waited %s for the roll and started with %s of its %s window", waited, left, window)
}

// Moving an instance when its node stops reporting.

// This file drives the real engine over a move request on an
// Instance whose node's kubelet stops reporting and, in most probes,
// starts again later. It uses moveWorld to supply
// one workload.Reconcile loop per Component on the
// recovery harness, the coordination gates wired between the Components,
// one pod per node, and the chart's lifecycle values. The kubelet stops
// before the request is filed, right after it is recorded, while the
// replacement is coming up, or while the source drains; it starts again
// within a minute, once the force-delete policy has had time to act, once
// everything else has settled, or never. Each lands at every moment of a
// roll on the reference shapes, single pods and gangs, with and without
// the force-delete policy, on the Instance the push reaches next, the one
// it reaches last and one it has already moved.
//
// What the operator asked for, and what every probe must end with: from
// the request on, the Instance is built once, off the node the request
// names, and the record closes Completed; or the record closes Failed
// naming why; or it waits with its text naming the wait. A second build
// for one request, an Instance left on the node it was asked to leave, a
// source row left behind a completed move, two rows for one Instance, or
// a record still open once the kubelet is back and the roll has finished
// is a finding. The move model's own readings (a hold with no way out, two
// gates waiting on each other, a budget exceeded, a record that steps back, a wait with
// nothing named) run beside these.
//
// OME_MOVE_KUBELET_OUTAGE_HUNT=full widens the configurations, the
// moments, the probes and the bounds; OME_MOVE_KUBELET_OUTAGE_HUNT_ONLY=<text>
// keeps the configurations whose name carries the text.

const (
	kubeletOutageFullEnv = "OME_MOVE_KUBELET_OUTAGE_HUNT"
	kubeletOutageOnlyEnv = "OME_MOVE_KUBELET_OUTAGE_HUNT_ONLY"
	// outageTickBudgetBounded and outageTickBudgetFull bound the ticks one
	// configuration spends; the probes left when a budget is spent are
	// counted as skipped, so a run on a slower machine reads the same
	// first probes.
	outageTickBudgetBounded = 1400
	outageTickBudgetFull    = 16000
	// outageWorkers is the most configurations explored at once in full
	// mode, to keep the suite's CPU use bounded.
	outageWorkers = 28
	// outageAllocateTicks is how long a probe waits for the record to
	// reach the phase it stops the kubelet at.
	outageAllocateTicks = 30
	// outageSoon and outageLater are how long the kubelet stays away:
	// under the force-delete policy's threshold, and past the threshold
	// and its slack, so the policy has had time to act.
	outageSoon  = time.Minute
	outageLater = scaleRollNodeUnreachable + scaleRollOverdueSlack + time.Minute
)

// outageStart is when the kubelet under the move's source stops.
type outageStart uint8

const (
	stopBeforeRequest outageStart = iota // the Instance leaves rotation on a stopped node, then the operator asks it off that node
	stopAtAccept                         // the request is recorded and the kubelet stops before the engine's next pass
	stopAtSurge                          // the replacement is allocated and coming up when the kubelet stops
	stopAtDrain                          // the replacement serves and the source drains when the kubelet stops
)

var outageStartNames = [...]string{"before-the-request", "at-accept", "at-surge", "at-drain"}

func (s outageStart) String() string { return outageStartNames[s] }

// outageEnd is when the kubelet starts again.
type outageEnd uint8

const (
	backNever        outageEnd = iota // the kubelet never reports again
	backSoon                          // back within a minute, before any policy acts
	backLater                         // back once the force-delete policy has had time to act
	backAfterTheRest                  // back once everything else has settled, done or holding
)

var outageEndNames = [...]string{"never-back", "back-soon", "back-later", "back-after-the-rest"}

func (e outageEnd) String() string { return outageEndNames[e] }

// outageTarget picks the Instance asked off its node.
type outageTarget uint8

const (
	outageBehind outageTarget = iota // the lowest Instance still on the old version with no attempt open
	outageLast                       // the highest such Instance: the one the push reaches last
	outageDone                       // the highest Instance already on the new version
	outageHeld                       // the lowest Instance the partition holds on the old version
)

var outageTargetNames = [...]string{"behind", "last", "done", "held"}

func (t outageTarget) String() string { return outageTargetNames[t] }

// outageProbe is one move request with one kubelet outage around it, at
// one moment, on one Instance.
type outageProbe struct {
	moment moveMoment
	start  outageStart
	end    outageEnd
	side   int
	target outageTarget
}

func (p outageProbe) String() string {
	return fmt.Sprintf("kubelet stops %s, %s, at %s on side %d (%s)", p.start, p.end, p.moment, p.side, p.target)
}

// outageWorld is the move model's world with the kubelet's return and
// the readings a request under an outage needs.
type outageWorld struct {
	*moveWorld
	// oside, source, identity and node are the probe's move: the side,
	// the Instance asked off its node, the Instance it stands for, and
	// the node whose kubelet stops.
	oside    *scaleSide
	source   int32
	identity int32
	node     string
	// podBefore is the routable pod of the source when the kubelet
	// stopped; stoppedAt is the clock then; back and backAt say the
	// kubelet started again and when.
	podBefore k8stypes.UID
	stoppedAt time.Time
	back      bool
	backAt    time.Time
	backTick  int
}

func newOutageWorld(t *testing.T, cfg moveConfig) *outageWorld {
	t.Helper()
	w := &outageWorld{moveWorld: newMoveWorld(t, cfg)}
	w.unnamedClass = w.unnamedWaitClass
	for _, s := range w.sides {
		// The status pass's deadline step runs after every pass, as it
		// does in the controller: a pause stops the clocks.
		s.h.statusDeadlineStep = true
	}
	return w
}

// unnamedWaitClass names an unnamed wait of a record whose source the
// roll's own attempt holds on a pod the stopped kubelet never removed:
// the drive defers a source mid-update without a word, and nothing ends
// the update while the kubelet stays away. Any other unnamed wait is the
// move model's to name.
func (w *outageWorld) unnamedWaitClass(s *scaleSide, rec workloadtypes.MigrationRecord) string {
	row := s.h.instance(rec.SourceInstance)
	if row == nil || row.Operation == nil || row.Operation.Type != workloadtypes.InstanceOperationUpdate || !w.podOnALostNode(s, w.identityOf(s, rec.SourceInstance)) {
		return ""
	}
	return "move-waits-unnamed-while-the-rolls-attempt-on-its-source-waits-on-a-lost-kubelet"
}

// startProbe puts the world at a snapshot with every reading cleared,
// the move model's and this file's.
func (w *outageWorld) startProbe(snap *scaleSnapshot) {
	w.moveWorld.startProbe(snap)
	w.oside, w.source, w.identity, w.node = nil, 0, 0, ""
	w.podBefore, w.stoppedAt, w.back, w.backAt, w.backTick = "", time.Time{}, false, time.Time{}, -1
}

// pickTarget is the Instance a probe's target names on a side, or false
// when the side has none.
func (w *outageWorld) pickTarget(s *scaleSide, target outageTarget) (int32, bool) {
	switch target {
	case outageBehind:
		return w.pick(s, targetBehind)
	case outageDone:
		return w.pick(s, targetDone)
	case outageHeld:
		return w.pick(s, targetHeld)
	}
	return w.pickLast(s)
}

// pickLast is the highest Instance still on the old version with no
// attempt open, a placed pod, and no partition holding it: the Instance
// the push reaches last.
func (w *outageWorld) pickLast(s *scaleSide) (int32, bool) {
	held := w.heldIndices(s)
	byIndex := w.livePodsByIndex(s)
	chosen, found := int32(0), false
	for _, r := range w.rows(s) {
		steady := r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil && routablePodPlaced(byIndex[r.Index])
		if !steady || r.RunningRevision == s.h.target.Name || held[r.Index] {
			continue
		}
		if !found || r.Index > chosen {
			chosen, found = r.Index, true
		}
	}
	return chosen, found
}

// routablePodPlaced reports a routable pod among pods that is bound to a
// node and not deleting.
func routablePodPlaced(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if query.RoutedRunner(pod) && pod.Spec.NodeName != "" && pod.DeletionTimestamp == nil {
			return true
		}
	}
	return false
}

// land plays the probe on the world: the request and the kubelet's stop
// in the order the probe names, and at idle the push after them, since
// with nothing under way the push is what lands beside the waiting move.
// It reports false when no Instance fits the probe's target.
func (w *outageWorld) land(p outageProbe) bool {
	s := w.sides[p.side]
	idx, ok := w.pickTarget(s, p.target)
	if !ok {
		return false
	}
	w.path = append(w.path, fmt.Sprintf("move of Instance %d of %s with the kubelet stopping %s and %s", idx, s.comp, p.start, p.end))
	if w.landed == 0 {
		w.markBuilds()
	}
	w.landed++
	w.probe, w.probeTick = moveProbe{moment: p.moment, verb: verbRequest, side: p.side, target: targetBehind}, w.mticks
	w.backoffAtMove = w.targetInBackoff(s)
	w.oside, w.source, w.identity = s, idx, w.identityOf(s, idx)
	switch p.start {
	case stopBeforeRequest:
		w.stopKubeletUnder(s, idx)
		w.tick()
		w.fileMoveRequestFrom(s, idx, w.node)
	case stopAtAccept:
		w.fileMoveRequest(s, idx)
		w.stopKubeletUnder(s, idx)
	default:
		uuid := w.fileMoveRequest(s, idx)
		w.tickUntilTheRecordReaches(s, uuid, p.start)
		if rec := s.h.migration(uuid); rec != nil && !rec.Phase.Terminal() {
			w.stopKubeletUnder(s, idx)
		}
	}
	if p.moment == whenIdle {
		w.push(fixedImage)
		w.request.pushedAfter = true
	}
	return true
}

// fileMoveRequestFrom files the operator's move of Instance idx off node,
// the node the operator sees the Instance on: a pod the roll has already
// deleted on a stopped kubelet is no longer live, and a request filed
// from the live pods would name no node.
func (w *outageWorld) fileMoveRequestFrom(s *scaleSide, idx int32, node string) string {
	uuid := w.fileMoveRequest(s, idx)
	if rec := s.h.migration(uuid); rec != nil && rec.FromNode == "" {
		rec.FromNode = node
		w.request.fromNode = node
	}
	return uuid
}

// tickUntilTheRecordReaches ticks until the record has allocated its
// replacement (at-surge) or reached its drain (at-drain), is terminal,
// or the wait is spent; under a pause the record cannot get there, so
// the kubelet goes at once.
func (w *outageWorld) tickUntilTheRecordReaches(s *scaleSide, uuid string, start outageStart) {
	for i := 0; i < outageAllocateTicks && !s.paused; i++ {
		rec := s.h.migration(uuid)
		if rec == nil || rec.Phase.Terminal() {
			return
		}
		if start == stopAtSurge && rec.SurgeInstance != nil {
			return
		}
		if start == stopAtDrain && workloadtypes.MigrationPhaseAtOrPast(rec.Phase, workloadtypes.MigrationPhaseDraining) {
			return
		}
		w.tick()
	}
}

// stopKubeletUnder stops the kubelet under Instance idx's routable pod,
// through the move model's node loss, and remembers the node, the pod
// and the clock for the readings.
func (w *outageWorld) stopKubeletUnder(s *scaleSide, idx int32) {
	w.node = placedNode(w.livePodsByIndex(s)[idx])
	w.stoppedAt, w.back = w.clk.Now(), false
	for _, pod := range s.h.podsOf(idx) {
		if query.RoutedRunner(pod) {
			w.podBefore = pod.UID
		}
	}
	w.loseNodeUnder(s, idx)
	w.path = append(w.path, "the kubelet under "+w.node+" stops")
}

// kubeletBack starts the kubelet under the probe's node again: the node
// posts Ready, the pods still on it report again, and a pod deleted on
// it finishes terminating. The node is no longer a lost one for the move
// model's readings.
func (w *outageWorld) kubeletBack() {
	if w.node == "" || w.back || !w.lostNodes[w.oside][w.node] {
		return
	}
	w.oside.h.recoverNode(w.node)
	delete(w.lostNodes[w.oside], w.node)
	w.back, w.backAt, w.backTick = true, w.clk.Now(), w.mticks
	w.path = append(w.path, "the kubelet under "+w.node+" starts again")
}

// play ticks the probe to its settled end under the probe's return plan:
// the kubelet comes back after its time away or once the world has
// settled without it, and the world plays out again after it. It reports
// whether the world settled.
func (w *outageWorld) play(p outageProbe) bool {
	switch p.end {
	case backNever:
		return w.playOut()
	case backSoon, backLater:
		away := outageSoon
		if p.end == backLater {
			away = outageLater
		}
		settling := w.startSettling()
		for i := 0; i < moveSettleTicks && w.clk.Now().Sub(w.stoppedAt) < away; i++ {
			if settling.observe(w.moveWorld, w.tick()) {
				break
			}
		}
	default:
		w.playOut()
	}
	w.kubeletBack()
	return w.playOut()
}

// excuseThePodThatCameBack takes off the move model's lost-Instance list
// an Instance whose routable pod is the one the outage stopped, live and
// Ready again after the kubelet's return: nothing rebuilt it because
// nothing had to. The move model would read it as never rebuilt.
func (w *outageWorld) excuseThePodThatCameBack() {
	if !w.back || w.oside == nil {
		return
	}
	s := w.oside
	for id := range w.moved[s] {
		if w.servesAgain(s, id) {
			delete(w.moved[s], id)
			w.note("pod-served-again-after-the-kubelet-returned", "%s Instance %d kept its pod through the outage and serves again on %s", s.comp, w.indexOf(s, id), w.node)
		}
	}
}

// servesAgain reports the pod the outage stopped standing live and Ready
// for the Instance id.
func (w *outageWorld) servesAgain(s *scaleSide, id int32) bool {
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || w.identityOf(s, idx) != id || pod.UID != w.podBefore {
			continue
		}
		return pod.DeletionTimestamp == nil && podConditionTrue(pod, corev1.PodReady)
	}
	return false
}

// readOutage reads the settled end of a probe that filed a request: the
// builds since the request, where the Instance stands, the rows left
// behind the move, and the record after the kubelet's return.
func (w *outageWorld) readOutage(settled bool) {
	if !settled || w.request == nil || w.node == "" {
		return
	}
	req := w.request
	rec := req.side.h.migration(req.uuid)
	if rec == nil {
		return
	}
	w.readBuildsSinceTheRequest(req, rec)
	w.readWhereTheInstanceStands(req, rec)
	w.readRowsAfterTheMove(req, rec)
	w.readRecordAfterTheReturn(req, rec)
}

// leaving is the node the request names, or the node the outage stopped
// when the record names none.
func (w *outageWorld) leaving(rec *workloadtypes.MigrationRecord) string {
	if rec.FromNode != "" {
		return rec.FromNode
	}
	return w.node
}

// readBuildsSinceTheRequest counts the builds of the moved Instance
// between the request and the move's own replacement, at any index: a
// rebuild by the roll or the repair that the move did not count as done.
// None is the promise; one is a second build for one request, named by
// where it landed. The builds after the replacement are the roll's, which
// the move model reads. A move closed as already left is satisfied by the
// rebuild, whose count the move model's lost-Instance reading holds.
func (w *outageWorld) readBuildsSinceTheRequest(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted {
		return
	}
	s := req.side
	since := w.buildsBetween(s, req.identity, req.seqAt, 0)
	idx := w.indexOf(s, req.identity)
	if rec.SurgeInstance == nil {
		if len(since) == 0 {
			w.note("rebuilt-off-the-node-before-the-request-and-the-move-closed-satisfied", "the roll had rebuilt %s Instance %d off %s before the move %s was filed, and the move closed as already left: %s", s.comp, idx, w.leaving(rec), rec.RequestUUID, rec.Message)
			return
		}
		w.note("rebuilt-off-the-node-and-the-move-closed-satisfied", "%s Instance %d was rebuilt %d time(s) since the move %s was filed (%s), off %s, and the move closed as already left", s.comp, idx, len(since), rec.RequestUUID, buildList(since), w.leaving(rec))
		return
	}
	own := w.ownBuildSeq(req)
	if own == 0 {
		return
	}
	var before []moveBuild
	for _, b := range since {
		if b.seq < own {
			before = append(before, b)
		}
	}
	list := buildList(before)
	switch {
	case len(before) == 0:
		w.note("built-once-since-the-request", "%s Instance %d was built once since the move %s was filed, by the move, at index %d", s.comp, req.source, rec.RequestUUID, *rec.SurgeInstance)
	case len(before) == 1 && before[0].node == w.leaving(rec) && w.back && before[0].tick >= w.backTick:
		w.note("rebuilt-on-the-requests-node-after-the-kubelet-returned-then-moved-again", "the roll rebuilt %s Instance %d on %s, the node the move %s names, once its kubelet was back, and the move built it again at index %d: 2 builds for one request (%s)", s.comp, req.source, before[0].node, rec.RequestUUID, *rec.SurgeInstance, list)
	case len(before) == 1 && before[0].node == w.leaving(rec):
		w.note("rebuilt-on-the-requests-node-while-its-kubelet-was-away-then-moved-again", "%s Instance %d was rebuilt on %s while its kubelet was away, and the move %s built it again: 2 builds for one request (%s)", s.comp, req.source, before[0].node, rec.RequestUUID, list)
	case len(before) == 1:
		w.note("moved-again-after-a-rebuild-off-the-requests-node", "%s Instance %d was rebuilt on %s, off %s, and the move %s still built it again at index %d: 2 builds for one request (%s): %s", s.comp, req.source, before[0].node, w.leaving(rec), rec.RequestUUID, *rec.SurgeInstance, list, w.picture())
	default:
		w.note("rebuilt-more-than-once-before-the-move", "%s Instance %d was built %d times between the move %s and its replacement (%s): %s", s.comp, req.source, len(before), rec.RequestUUID, list, w.picture())
	}
}

// buildList describes builds as index:revision@node in the order built.
func buildList(builds []moveBuild) string {
	var parts []string
	for _, b := range builds {
		parts = append(parts, fmt.Sprintf("%d:%s@%s", b.index, b.revision, b.node))
	}
	return strings.Join(parts, " ")
}

// nodesOf lists the nodes the live routable pods of an Instance stand on.
func (w *outageWorld) nodesOf(s *scaleSide, id int32) string {
	var nodes []string
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if ok && w.identityOf(s, idx) == id && query.RoutedRunner(pod) && pod.DeletionTimestamp == nil {
			nodes = append(nodes, pod.Spec.NodeName)
		}
	}
	if len(nodes) == 0 {
		return "no node"
	}
	return strings.Join(nodes, ",")
}

// readWhereTheInstanceStands reads a completed move whose Instance has a
// live routable pod on the node the request names: a pod the move itself
// left there is a finding; a pod the roll built there after the move
// closed is the roll's placement, which a completed request does not
// bind.
func (w *outageWorld) readWhereTheInstanceStands(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted {
		return
	}
	s := req.side
	closedAt := 0
	if trail := w.records[rec.RequestUUID]; trail != nil {
		closedAt = trail.completedSeq
	}
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || w.identityOf(s, idx) != req.identity || !query.RoutedRunner(pod) || pod.DeletionTimestamp != nil || pod.Spec.NodeName != w.leaving(rec) {
			continue
		}
		if w.buildSeqOf(s, pod.UID) > closedAt {
			w.note("rolled-back-onto-the-node-after-the-move-completed", "the move %s closed Completed (%s); the roll then rebuilt %s Instance %d and placed pod %s on %s, the node the move left: %s", rec.RequestUUID, rec.Message, s.comp, idx, pod.Name, pod.Spec.NodeName, w.picture())
			continue
		}
		w.note("instance-left-on-the-node-the-move-names", "the move %s closed Completed (%s) and %s Instance %d still runs pod %s on %s, the node it was asked to leave: %s", rec.RequestUUID, rec.Message, s.comp, idx, pod.Name, pod.Spec.NodeName, w.picture())
	}
}

// buildSeqOf is the build number of the pod with uid on side s, zero for
// a pod the model never saw as a build.
func (w *outageWorld) buildSeqOf(s *scaleSide, uid k8stypes.UID) int {
	for _, b := range w.builds[s] {
		if b.uid == uid {
			return b.seq
		}
	}
	return 0
}

// readRowsAfterTheMove reads the rows a completed move with a replacement
// leaves: one row for the Instance, and none at the source's index.
func (w *outageWorld) readRowsAfterTheMove(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		return
	}
	s := req.side
	var at []int32
	for _, r := range w.rows(s) {
		if w.identityOf(s, r.Index) == req.identity {
			at = append(at, r.Index)
		}
	}
	if len(at) > 1 {
		w.note("moved-instance-at-two-indexes", "%s Instance %d has rows at %v after the move %s completed: %s", s.comp, req.source, at, rec.RequestUUID, w.picture())
	}
	for _, idx := range at {
		if idx == rec.SourceInstance {
			w.note("source-row-left-after-the-move-completed", "%s row %d, the source of the move %s, is still there after the move completed: %s", s.comp, idx, rec.RequestUUID, w.picture())
		}
	}
}

// readRecordAfterTheReturn reads the record once the kubelet is back: a
// request that expired after its Instance could report again, or one
// still open after the roll finished around it.
func (w *outageWorld) readRecordAfterTheReturn(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if !w.back {
		return
	}
	s := req.side
	trail := w.records[rec.RequestUUID]
	switch {
	case rec.Phase == workloadtypes.MigrationPhaseFailed && strings.Contains(rec.Message, "surge never allocated") && trail != nil && trail.completedAt >= w.backTick:
		w.note("move-expired-after-the-kubelet-returned", "the move %s expired after the kubelet under %s was back, with %s Instance %d on %s: %s: %s", rec.RequestUUID, w.node, s.comp, w.indexOf(s, req.identity), w.nodesOf(s, req.identity), rec.Message, w.picture())
	case !rec.Phase.Terminal() && !s.paused && w.complete():
		w.note("move-open-after-the-roll-finished-and-the-kubelet-returned", "the move %s stands in phase %s with the text %q after the kubelet under %s came back and the roll finished: %s", rec.RequestUUID, rec.Phase, rec.Message, w.node, w.picture())
	}
}

// outageMoments lists the moments a probe may land at, in the order the
// explore plays them.
var outageMoments = []moveMoment{whenIdle, whenSettling, whenRotating, whenDraining, whenLast, whenCanaryStep, whenHeld, whenPaused, whenScalingUp, whenScalingDown}

// outageShape is one probe shape: when the kubelet stops, when it
// returns, and which Instance is asked off its node.
type outageShape struct {
	start  outageStart
	end    outageEnd
	target outageTarget
}

// boundedOutageShapes keeps, per moment, the probes operators
// meet most, so the bounded run stays inside its time: the picture of a
// kubelet that stops before the request and returns once the push has
// gone around the Instance, and a probe of every other start and end.
var boundedOutageShapes = map[moveMoment][]outageShape{
	whenIdle:        {{stopBeforeRequest, backAfterTheRest, outageDone}, {stopAtDrain, backSoon, outageDone}, {stopAtAccept, backNever, outageDone}, {stopAtSurge, backNever, outageDone}},
	whenSettling:    {{stopBeforeRequest, backSoon, outageLast}},
	whenRotating:    {{stopBeforeRequest, backLater, outageBehind}, {stopAtAccept, backSoon, outageBehind}, {stopAtSurge, backLater, outageDone}, {stopAtDrain, backNever, outageDone}, {stopBeforeRequest, backAfterTheRest, outageLast}, {stopAtSurge, backSoon, outageBehind}, {stopAtDrain, backLater, outageBehind}, {stopBeforeRequest, backNever, outageLast}},
	whenDraining:    {{stopAtAccept, backLater, outageBehind}},
	whenLast:        {{stopBeforeRequest, backSoon, outageLast}, {stopBeforeRequest, backLater, outageLast}, {stopAtAccept, backAfterTheRest, outageLast}, {stopAtDrain, backSoon, outageDone}},
	whenCanaryStep:  {{stopAtAccept, backSoon, outageDone}},
	whenPaused:      {{stopAtAccept, backAfterTheRest, outageBehind}},
	whenScalingUp:   {{stopBeforeRequest, backSoon, outageBehind}},
	whenScalingDown: {{stopAtDrain, backLater, outageDone}},
}

// decodeOutageShapes are the decode side's probes of the bounded run at
// the rotating moment: the two gang pictures, a kubelet that never
// returns before the request and at the drain, and one that returns
// soon on the Instance the push reaches last.
var decodeOutageShapes = []outageShape{{stopBeforeRequest, backNever, outageBehind}, {stopAtDrain, backNever, outageDone}, {stopBeforeRequest, backSoon, outageLast}}

// probesAt lists the probes tried from a moment: the bounded table on the
// prefill side with the decode side's shapes at the rotating moment; in
// full mode every start, end and target on both sides at the rotating and
// last moments, where every known picture lands, and the bounded
// table elsewhere.
func (w *outageWorld) probesAt(m moveMoment, full bool) []outageProbe {
	if !full || (m != whenRotating && m != whenLast) {
		return w.boundedProbesAt(m)
	}
	sides := []int{0}
	if d := w.decodeSide(); d >= 0 {
		sides = append(sides, d)
	}
	targets := []outageTarget{outageBehind, outageLast, outageDone}
	if w.cfg.settings.partition > 0 {
		targets = append(targets, outageHeld)
	}
	var out []outageProbe
	for _, side := range sides {
		for start := stopBeforeRequest; start <= stopAtDrain; start++ {
			for end := backNever; end <= backAfterTheRest; end++ {
				for _, target := range targets {
					out = append(out, outageProbe{moment: m, start: start, end: end, side: side, target: target})
				}
			}
		}
	}
	return out
}

// boundedProbesAt is the bounded table's probes at a moment.
func (w *outageWorld) boundedProbesAt(m moveMoment) []outageProbe {
	var out []outageProbe
	for _, shape := range boundedOutageShapes[m] {
		out = append(out, outageProbe{moment: m, start: shape.start, end: shape.end, side: 0, target: shape.target})
	}
	if d := w.decodeSide(); d >= 0 && m == whenRotating {
		for _, shape := range decodeOutageShapes {
			out = append(out, outageProbe{moment: m, start: shape.start, end: shape.end, side: d, target: shape.target})
		}
	}
	return out
}

// decodeSide is the index of the decode side among the sides, -1 when
// the shape has none.
func (w *outageWorld) decodeSide() int {
	for i, s := range w.sides {
		if s.comp == workloadtypes.ComponentDecoder {
			return i
		}
	}
	return -1
}

// explore runs one configuration: the moments kept, every probe from
// every moment played to its end under its return plan, then the random
// runs.
func (w *outageWorld) explore(full bool, seed int64, runs int) {
	w.t.Helper()
	budget := outageTickBudgetBounded
	if full {
		budget = outageTickBudgetFull
	}
	w.reachIdle()
	snaps := w.momentSnapshots(full)
	probesAt := func(m moveMoment) []outageProbe { return w.probesAt(m, full) }
	playProbesFromTheMoments(w.moveWorld, w, snaps, outageMoments, probesAt, budget)
	w.randomRuns(snaps[whenIdle], seed, runs, budget)
}

// finishProbe reads a probe's end: the move model's readings, with the
// pod that came back excused, then this file's.
func (w *outageWorld) finishProbe(settled bool) {
	w.excuseThePodThatCameBack()
	w.classifyProbe(settled)
	w.readOutage(settled)
}

// randomRuns plays the roll from idle and lands one probe of a random
// shape at a random tick of it, under a fixed seed.
func (w *outageWorld) randomRuns(idle *scaleSnapshot, seed int64, runs, budget int) {
	w.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		if w.mticks >= budget || idle == nil {
			w.skipped++
			continue
		}
		w.startProbe(idle)
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		w.push(fixedImage)
		w.probes++
		p := outageProbe{moment: whenRotating, start: outageStart(rng.Intn(4)), end: outageEnd(rng.Intn(4)), target: outageTarget(rng.Intn(3))}
		if d := w.decodeSide(); d >= 0 && rng.Intn(2) == 0 {
			p.side = d
		}
		for i, wait := 0, rng.Intn(12); i < wait; i++ {
			w.tick()
		}
		if !w.land(p) {
			w.finishProbe(w.playOut())
			continue
		}
		w.finishProbe(w.play(p))
	}
}

// outageReferenceConfigs are the configurations every run explores: the
// single-pod 12:8 recreate shape and the 3:3 gangs of two under surge,
// the engine-only reference shape, and the prefill/decode surge pair, each
// under its reference force-delete setting.
func outageReferenceConfigs() []moveConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []moveConfig{
		{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}, forceDeleteOff: true},
		{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 2}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}},
		{scaleConfig: scaleConfig{shape: scaleShape{16, 0, 1}, settings: scaleSettings{prefill: recreate}}, forceDeleteOff: true},
		{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, firstSide: v1beta1.DecoderComponent}}},
	}
}

// outageConfigs lists the configurations of a run: the reference ones,
// and in full mode the same with the policy flipped, every reference
// prefill/decode shape under the two reference settings, gangs, a
// partition, a canary, a blueGreen group, a 25 percent budget and a
// scaling policy.
func outageConfigs(full bool) []moveConfig {
	configs := outageReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	for _, cfg := range outageReferenceConfigs() {
		cfg.forceDeleteOff = !cfg.forceDeleteOff
		configs = append(configs, cfg)
	}
	for _, shape := range [][2]int32{{15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}} {
		configs = append(configs,
			moveConfig{scaleConfig: scaleConfig{shape: scaleShape{shape[0], shape[1], 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}, forceDeleteOff: true},
			moveConfig{scaleConfig: scaleConfig{shape: scaleShape{shape[0], shape[1], 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, firstSide: v1beta1.DecoderComponent}}})
	}
	return append(configs,
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{4, 4, 4}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 2, 8}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}, forceDeleteOff: true},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{8, 0, 4}, settings: scaleSettings{prefill: recreate}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, partition: 2}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, blueGreen: true, budget: "25%"}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: surge, budget: "25%"}}, forceDeleteOff: true},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent, policy: true}}},
	)
}

// outageExpectedClasses are the readings of this file a probe may end
// with that are not findings, beside the move model's.
var outageExpectedClasses = map[string]bool{
	"built-once-since-the-request":                                          true,
	"rebuilt-off-the-node-and-the-move-closed-satisfied":                    true,
	"rebuilt-off-the-node-before-the-request-and-the-move-closed-satisfied": true,
	"pod-served-again-after-the-kubelet-returned":                           true,
	// The scaling world notes a shape whose held moment it does not reach
	// within the bound; no probe lands at that moment for the shape.
	"held-not-reached": true,
}

// knownOutageClasses are the readings of this file the model shows on
// the current engine, each with the picture behind it. A finding in a known
// class is reported and does not fail the run; a change of behaviour removes its entry
// and the lock test that holds the picture.
var knownOutageClasses = map[string]string{
	"rolled-back-onto-the-node-after-the-move-completed":                               "a completed move leaves no exclusion for the node it left, so a later rebuild by the roll may place the Instance there again once that node is the least loaded (held by TestMoveKubeletOutage_ACompletedMoveLeavesNoExclusionForTheNodeItLeft)",
	"move-waits-unnamed-while-the-rolls-attempt-on-its-source-waits-on-a-lost-kubelet": "a request on an Instance whose roll attempt waits on a pod a stopped kubelet never removes is deferred without a word, since the drive names only the waits no operation in flight ends, and stands Accepted with no text until its deadline closes it Failed (held by TestMoveKubeletOutage_ARequestOnASourceHeldOnALostKubeletWaitsUnnamedAndExpires)",
}

// outageKnownClasses are every known class a run reads against: the
// scaling model's, the move model's and this file's.
func outageKnownClasses() map[string]string {
	out := scaleKnownClasses()
	for class, text := range knownOutageClasses {
		out[class] = text
	}
	return out
}

// exploreOutageConfig explores one configuration and reports what it found.
func exploreOutageConfig(t *testing.T, cfg moveConfig, full bool, seed int64, runs int) probeResult[moveConfig] {
	t.Helper()
	began := time.Now()
	w := newOutageWorld(t, cfg)
	w.explore(full, seed, runs)
	return probeResultOf(w.moveWorld, cfg, began)
}

// outageExplore runs the model over the configurations keep admits, a
// bounded number at a time in parallel, and reports every class.
func outageExplore(t *testing.T, keep func(moveConfig) bool) {
	t.Helper()
	runModel(t, modelRun[moveConfig]{fullEnv: kubeletOutageFullEnv, onlyEnv: kubeletOutageOnlyEnv, runs: 2, fullRuns: 4, fullWorkers: outageWorkers, configs: outageConfigs, explore: exploreOutageConfig, known: outageKnownClasses(), expected: outageExpectedClasses}, keep)
}

// TestMoveKubeletOutage_EveryOutageEndsWithTheInstanceBuiltOnceOffTheNode
// explores every configuration: a move request on an Instance whose
// kubelet stops before, at or after the request and returns soon, later,
// after everything else has settled, or never, at every moment of a
// roll, leaves the Instance built once since the request, off the node
// the request names, with the record closed or naming its wait, the
// roll finished or holding for a reason it names, and no row left behind
// the move.
func TestMoveKubeletOutage_EveryOutageEndsWithTheInstanceBuiltOnceOffTheNode(t *testing.T) {
	outageExplore(t, func(moveConfig) bool { return true })
}

// playOneProbe plays one probe from a moment on a fresh world to its
// settled end and returns the world for a test's own reading.
func playOneProbe(t *testing.T, cfg moveConfig, p outageProbe) *outageWorld {
	t.Helper()
	w := newOutageWorld(t, cfg)
	playOneProbeFromTheMoment(t, w.moveWorld, w, p.moment, p, "Instance")
	return w
}

// podsOffTheNode fails the test when a live routable pod of the moved
// Instance still stands on the node the request names.
func (w *outageWorld) podsOffTheNode(t *testing.T, s *scaleSide, id int32) {
	t.Helper()
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if ok && w.identityOf(s, idx) == id && query.RoutedRunner(pod) && pod.DeletionTimestamp == nil && pod.Spec.NodeName == w.node {
			t.Errorf("%s Instance %d still runs pod %s on %s, the node it was asked to leave; picture: %s", s.comp, idx, pod.Name, w.node, w.picture())
		}
	}
}

// The kubelet returns before the rollout reaches the requested Instance.
// Its one rebuild on version 2 must satisfy the move at the same index.
func TestMoveKubeletOutage_ARebuildAfterTheKubeletReturnsKeepsOffTheNodeTheMoveNames(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}, forceDeleteOff: true}
	w := playOneProbe(t, cfg, outageProbe{moment: whenSettling, start: stopBeforeRequest, end: backSoon, side: 0, target: outageLast})
	s := w.sides[0]
	req := w.request
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted {
		t.Fatalf("the move should close Completed; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the roll should finish around the move; picture: %s", w.picture())
	}
	w.podsOffTheNode(t, s, req.identity)
	builds := w.buildsBetween(s, req.identity, req.seqAt, 0)
	if !w.back || w.node == "" || rec.FromNode != w.node {
		t.Fatalf("the kubelet on the requested node %q should have returned, got node %q and back=%v", rec.FromNode, w.node, w.back)
	}
	if len(builds) != 1 || builds[0].index != req.source || builds[0].node == "" || builds[0].node == w.node || rec.SurgeInstance != nil {
		t.Fatalf("expected one rebuild of Instance %d off %s, got builds %s and record %v", req.source, w.node, buildList(builds), rec)
	}
	if builds[0].tick < w.backTick || builds[0].revision != w.short(s, s.h.target.Name) {
		t.Fatalf("expected a rebuild on the rollout version after the kubelet returned at tick %d, got %+v", w.backTick, builds[0])
	}
	if n := w.counts["rebuilt-off-the-node-and-the-move-closed-satisfied"]; n != 1 {
		t.Fatalf("expected the rebuild to satisfy one request, got %d in classes %v", n, sortedFindingClasses(w.findings))
	}
}

// TestMoveKubeletOutage_ARequestOnASourceHeldOnALostKubeletWaitsUnnamedAndExpires
// holds the current picture on the same shape: while the roll rotates, the
// kubelet under a decode Instance still on version 1 stops; the roll's
// recreate of that Instance deletes its pod, which stays Terminating
// with no force-delete policy; the operator asks the Instance off that
// node. The record stands Accepted with no text for the whole of its
// deadline, then closes Failed as never allocated. A rule that names the
// wait on the record removes the unnamed reading.
func TestMoveKubeletOutage_ARequestOnASourceHeldOnALostKubeletWaitsUnnamedAndExpires(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}, forceDeleteOff: true}
	w := playOneProbe(t, cfg, outageProbe{moment: whenRotating, start: stopBeforeRequest, end: backNever, side: 1, target: outageBehind})
	s := w.sides[1]
	rec := s.h.migration(w.request.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseFailed || !strings.Contains(rec.Message, "surge never allocated") {
		t.Fatalf("current picture: the record expires as never allocated; got %v; picture: %s", rec, w.picture())
	}
	if n := w.counts["move-waits-unnamed-while-the-rolls-attempt-on-its-source-waits-on-a-lost-kubelet"]; n == 0 {
		t.Fatalf("the model should read the unnamed wait on the held source; classes %v", sortedFindingClasses(w.findings))
	}
	if trail := w.records[rec.RequestUUID]; trail == nil || trail.unnamedMost < moveUnnamedTicks {
		t.Fatalf("the record should stand unnamed for at least %d ticks; trail %+v", moveUnnamedTicks, trail)
	}
}

// TestMoveKubeletOutage_ASourcePodThatReportsAgainIsMovedOnce holds the
// engine-only reference shape: 16 Instances under RecreatePod at ten percent,
// no force-delete policy. While the roll rotates the operator asks an
// Instance already on version 2 off its node, and the kubelet under it
// stops before the engine's next pass and starts again a minute later.
// The pod reports again, the move builds its replacement once, off the
// node, and the roll finishes around it.
func TestMoveKubeletOutage_ASourcePodThatReportsAgainIsMovedOnce(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{16, 0, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}, forceDeleteOff: true}
	w := playOneProbe(t, cfg, outageProbe{moment: whenRotating, start: stopAtAccept, end: backSoon, side: 0, target: outageDone})
	s := w.sides[0]
	req := w.request
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		t.Fatalf("the move should close Completed with a replacement; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the roll should finish around the move; picture: %s", w.picture())
	}
	w.podsOffTheNode(t, s, req.identity)
	if builds := w.buildsBetween(s, req.identity, req.seqAt, 0); len(builds) != 1 || builds[0].index != *rec.SurgeInstance {
		t.Fatalf("the Instance should be built once since the request, by the move; builds %s", buildList(builds))
	}
}

// TestMoveKubeletOutage_APairOpenUnderALongPauseIsBuiltOnceAfterTheResume
// holds the world's status step: three prefill and three decode gangs
// of two under SurgeThenDrain with the ratio rule; the roll is paused
// with a gang surge pair open and resumed forty minutes later, longer
// than the pair's thirty-minute window. The pause stops the pair's
// clock and the resume starts it again, so the new gang is built once
// and the roll finishes. Without the step the resume reads the pair as
// overdue, deletes the gang it just built and builds it again.
func TestMoveKubeletOutage_APairOpenUnderALongPauseIsBuiltOnceAfterTheResume(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{3, 3, 2}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}}
	w := newOutageWorld(t, cfg)
	w.reachIdle()
	snap := w.momentSnapshots(false)[whenPaused]
	if snap == nil {
		t.Fatalf("the roll never reached its paused moment")
	}
	w.startProbe(snap)
	s := w.sides[0]
	pairs := 0
	for _, r := range w.rows(s) {
		if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate && r.Operation.Step == workloadtypes.UpdateStepSurge {
			pairs++
		}
	}
	if pairs == 0 {
		t.Fatalf("the pause should hold a gang surge pair open; picture: %s", w.picture())
	}
	w.markBuilds()
	for pausedAt := w.clk.Now(); w.clk.Now().Sub(pausedAt) < 40*time.Minute; {
		w.tick()
	}
	w.setPaused(false)
	w.path = append(w.path, "resume after forty minutes")
	if !w.playOut() || !w.complete() {
		t.Fatalf("the roll should finish after the resume; picture: %s", w.picture())
	}
	for _, e := range s.h.events {
		if strings.Contains(e, " GangSurgeAbandoned ") {
			t.Fatalf("the resume should not retire the pair's new gang: %s", e)
		}
	}
	for _, r := range w.rows(s) {
		if builds := w.buildsSince(s, w.identityOf(s, r.Index)); len(builds) > 1 {
			t.Fatalf("%s Instance %d should be built once after the pause; builds %s", s.comp, r.Index, buildList(builds))
		}
	}
}

// TestMoveKubeletOutage_ACompletedMoveLeavesNoExclusionForTheNodeItLeft
// holds the current rule on two gangs of two under RecreatePod with the
// force-delete policy: the operator asks a gang off its node with no
// roll open, the replacement serves, the kubelet under the source stops
// as the source drains and starts again a minute later, and a push lands
// beside the move. The move closes Completed; the plan then carries no
// exclusion for the node the move left, so the roll's recreate of the
// moved gang may place it there again. A rule that keeps a completed
// move's node off the Instance flips the plan check.
func TestMoveKubeletOutage_ACompletedMoveLeavesNoExclusionForTheNodeItLeft(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}
	w := playOneProbe(t, cfg, outageProbe{moment: whenIdle, start: stopAtDrain, end: backSoon, side: 0, target: outageDone})
	s := w.sides[0]
	req := w.request
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		t.Fatalf("the move should close Completed with a replacement; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the push should finish around the move; picture: %s", w.picture())
	}
	in := s.h.buildInput()
	plan, err := workload.BuildPlan(s.h.component, s.h.desired, in.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	for _, inst := range plan.Instances {
		if w.identityOf(s, inst.Index) != req.identity {
			continue
		}
		for _, exclusion := range inst.ExcludedNodes {
			if exclusion.Node == w.node {
				t.Fatalf("current rule: a completed move leaves no exclusion; Instance %d carries %v", inst.Index, inst.ExcludedNodes)
			}
		}
	}
	t.Logf("the moved gang stands on %s after the push; the node it left was %s; classes %v", w.nodesOf(s, req.identity), w.node, sortedFindingClasses(w.findings))
}

// Completing a move while other work is in progress.

// This file drives the production engine over a move of one Instance
// while something else is under way. Three things move an Instance off
// its node: the operator's move request (a record in status.migrations
// that builds a replacement beside the source, drains the source and
// removes it), a node that stops reporting (the force-delete policy
// frees the pods on it at its threshold and the Instance is rebuilt
// elsewhere), and a repair that rebuilds an Instance whose pods were
// lost. Each lands while the Component is idle, while a roll is
// settling, rotating, draining or at its last Instance, at a canary
// step, while the roll is held on a spent retry schedule, under a pause,
// under a partition that holds part of the fleet, beside a scale-up
// still coming up and beside a scale-down still leaving; under rolling
// groups at 10 and 25 percent and under a blueGreen group; on the
// reference engine-only and prefill/decode shapes, single pods and
// gangs. A fourth move loses the node under a move's source once its
// replacement serves, so the move waits on a kubelet that is gone.
//
// The shared scaleWorld supplies
// one workload.Reconcile loop per Component on the recovery harness, the
// coordination gates wired between the Components, the endpoint model on
// since a move reads its replacement's rotation off the routed Service,
// one pod per node as the reference shapes place engines, and the
// chart's lifecycle values read through the operator's config loaders
// (the ready timeout, the retry schedule, the force-delete policy and
// the migration caps).
//
// The model asks three settled questions: a move during a roll builds its
// replacement
// once, on the roll's target when the roll could take the source (a
// retry record in Backoff counts as a roll that could), else on the
// revision the source runs; a move waiting on a kubelet that is gone
// holds no other Instance's push or create. And what an operator expects
// of any move: the record's phases only go forward and end Completed, or
// Failed naming why; the replacement serves off the node the move left;
// every Instance the move or the roll takes is built once per reason; a
// hold, a wait token or the record's text names every wait; no hold and
// no record text opens and closes on alternate passes; no attempt stands
// past its deadline with nothing named.
//
// OME_MOVE_HUNT=full widens the configurations, the moments, the targets
// and the bounds; OME_MOVE_HUNT_ONLY=<text> keeps the configurations
// whose name carries the text.

var moveVerbNames = [...]string{"move-request", "node-lost", "pods-lost", "move-request-then-source-node-lost"}

func (v moveVerb) String() string { return moveVerbNames[v] }

var moveTargetNames = [...]string{"behind", "done", "held", "open"}

func (t moveTarget) String() string { return moveTargetNames[t] }

func (p moveProbe) String() string {
	return fmt.Sprintf("%s at %s on side %d (%s)", p.verb, p.moment, p.side, p.target)
}

func TestMoveModelRequiresACauseWhenAReplacementTimesOut(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{prefill: 2, pods: 1}}}
	w := newMoveWorld(t, cfg)
	w.filed = []*moveRequestFacts{{uuid: "move", surgeInFlight: true}}
	rec := workloadtypes.MigrationRecord{RequestUUID: "move", Phase: workloadtypes.MigrationPhaseFailed}
	const prefix = "deadline exceeded in phase SurgePending"
	for _, msg := range []string{prefix, prefix + ": unrecognized cause"} {
		rec.Message = msg
		w.readCompletion(w.sides[0], rec)
	}
	if w.counts["move-failed"] != 2 {
		t.Errorf("the model classified two unexplained failures as %v", w.counts)
	}
}

// land plays the probe's verb on the world: the move request, the node
// loss, the pod loss, or the request followed by the node loss under its
// source once the record drains it. It reports false when the target
// Instance does not exist at this moment.
func (w *moveWorld) land(p moveProbe) bool {
	s := w.sides[p.side]
	idx, ok := w.pick(s, p.target)
	if !ok {
		return false
	}
	w.path = append(w.path, fmt.Sprintf("%s Instance %d of %s", p.verb, idx, s.comp))
	if w.landed == 0 {
		w.markBuilds()
	}
	w.landed++
	w.probe, w.probeTick = p, w.mticks
	w.backoffAtMove = w.targetInBackoff(s)
	switch p.verb {
	case verbRequest:
		w.fileMoveRequest(s, idx)
	case verbNodeLost:
		w.loseNodeUnder(s, idx)
	case verbPodsLost:
		if w.replacementElsewhere(s, idx) {
			w.touched[s][w.identityOf(s, idx)] = true
		} else {
			w.markMoved(s, idx)
		}
		s.h.losePods(idx)
	case verbRequestSourceNodeLost:
		// Under a pause the record cannot reach its drain, so the node
		// goes at once, under a move still waiting to start.
		uuid := w.fileMoveRequest(s, idx)
		for i := 0; i < moveDrainingTicks && !s.paused; i++ {
			rec := s.h.migration(uuid)
			if rec == nil || rec.Phase.Terminal() || workloadtypes.MigrationPhaseAtOrPast(rec.Phase, workloadtypes.MigrationPhaseDraining) {
				break
			}
			w.tick()
		}
		if rec := s.h.migration(uuid); rec != nil && !rec.Phase.Terminal() {
			w.loseNodeUnder(s, idx)
		}
		if p.moment == whenIdle {
			// With nothing under way the push is what lands beside the
			// waiting move: the roll must go on around it.
			w.push(fixedImage)
			w.request.pushedAfter = true
		}
	}
	return true
}

// probesAt lists the probes tried from a moment: the bounded list, or in
// full mode every verb on every target of every side.
func (w *moveWorld) probesAt(m moveMoment, full bool) []moveProbe {
	sides := []int{0}
	if full {
		for i := 1; i < len(w.sides); i++ {
			if w.sides[i].comp == workloadtypes.ComponentDecoder {
				sides = append(sides, i)
			}
		}
	}
	verbs := []moveVerb{verbRequest, verbNodeLost, verbPodsLost}
	if w.mcfg.forceDeleteOff {
		verbs = []moveVerb{verbRequest, verbRequestSourceNodeLost}
	} else if full || m == whenRotating || m == whenIdle {
		verbs = append(verbs, verbRequestSourceNodeLost)
	}
	targets := []moveTarget{targetBehind, targetDone}
	if w.cfg.settings.partition > 0 {
		targets = append(targets, targetHeld)
	}
	if full {
		targets = append(targets, targetOpen)
	}
	var out []moveProbe
	for _, side := range sides {
		for _, verb := range verbs {
			for _, target := range targets {
				if !full && !w.boundedProbe(m, verb, target) {
					continue
				}
				out = append(out, moveProbe{moment: m, verb: verb, side: side, target: target})
			}
		}
	}
	if !full && w.decode() != nil && m == whenRotating {
		out = append(out, moveProbe{moment: m, verb: verbRequest, side: 1, target: targetBehind})
	}
	return out
}

// boundedProbe keeps, per moment, the probes operators meet
// most, so the bounded run stays inside its time.
func (w *moveWorld) boundedProbe(m moveMoment, verb moveVerb, target moveTarget) bool {
	switch m {
	case whenIdle:
		return target == targetDone
	case whenCanaryStep:
		return target == targetDone && verb == verbRequest
	case whenLast:
		return target == targetDone && verb != verbPodsLost
	case whenSettling, whenDraining, whenScalingDown:
		return target == targetBehind && verb == verbRequest
	case whenRotating:
		return target == targetHeld || verb == verbRequest || (target == targetBehind && verb != verbRequestSourceNodeLost)
	case whenPaused:
		return target == targetBehind && verb != verbPodsLost
	case whenScalingUp:
		return target == targetBehind && verb != verbNodeLost
	}
	return target == targetBehind
}

// explore runs one configuration: the moments kept, every probe from
// every moment played to its end, then the random runs.
func (w *moveWorld) explore(full bool, seed int64, runs int) {
	w.t.Helper()
	budget := moveTickBudgetBounded
	if full {
		budget = moveTickBudgetFull
	}
	w.reachIdle()
	snaps := w.momentSnapshots(full)
	moments := []moveMoment{whenIdle, whenSettling, whenRotating, whenDraining, whenLast, whenCanaryStep, whenHeld, whenPaused, whenScalingUp, whenScalingDown}
	for _, m := range moments {
		snap := snaps[m]
		if snap == nil {
			continue
		}
		for _, p := range w.probesAt(m, full) {
			if w.mticks >= budget {
				w.skipped++
				continue
			}
			w.startProbe(snap)
			w.path = append(w.path, "at "+m.String())
			if !w.land(p) {
				continue
			}
			w.probes++
			settled := w.playOut()
			if m == whenPaused && settled {
				w.setPaused(false)
				w.path = append(w.path, "resume")
				settled = w.playOut()
			}
			w.classifyProbe(settled)
		}
	}
	w.randomRuns(snaps[whenIdle], seed, runs, budget)
}

// randomRuns plays the roll from idle with up to three moves at random
// ticks, under a fixed seed.
func (w *moveWorld) randomRuns(idle *scaleSnapshot, seed int64, runs, budget int) {
	w.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	verbs := []moveVerb{verbRequest, verbNodeLost, verbPodsLost}
	for run := 0; run < runs; run++ {
		if w.mticks >= budget || idle == nil {
			w.skipped++
			continue
		}
		w.startProbe(idle)
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		w.push(fixedImage)
		w.probes++
		left := 3
		settling := w.startSettling()
		settled := false
		for i := 0; i < moveSettleTicks && !settled; i++ {
			if left > 0 && rng.Intn(5) == 0 {
				p := moveProbe{moment: whenRotating, verb: verbs[rng.Intn(len(verbs))], side: rng.Intn(len(w.sides)), target: moveTarget(rng.Intn(2))}
				if w.sides[p.side].comp == workloadtypes.ComponentRouter {
					p.side = 0
				}
				if w.land(p) {
					left--
					settling = w.startSettling()
				}
			}
			settled = settling.observe(w, w.tick())
		}
		w.classifyProbe(settled)
	}
}

// moveReferenceConfigs are the configurations every run explores: the
// reference shapes under their reference settings, the budgets the
// task names, one blueGreen group, one partition, one gang shape.
func moveReferenceConfigs() []moveConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	configs := []scaleConfig{
		{shape: scaleShape{16, 0, 1}, settings: scaleSettings{prefill: recreate}},
		{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: surge, budget: "25%"}},
		{shape: scaleShape{8, 0, 4}, settings: scaleSettings{prefill: recreate}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, firstSide: v1beta1.DecoderComponent}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, blueGreen: true, budget: "25%"}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, partition: 2}},
	}
	var out []moveConfig
	for _, cfg := range configs {
		out = append(out, moveConfig{scaleConfig: cfg})
	}
	return out
}

// moveConfigs lists the configurations of a run: the reference ones, and
// in full mode the force-delete policy left out beside each, the canary
// pair, and a seeded sample of the whole product of shapes, gang sizes,
// strategies, budgets and settings.
func moveConfigs(full bool) []moveConfig {
	configs := moveReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	for _, cfg := range moveReferenceConfigs() {
		configs = append(configs, moveConfig{scaleConfig: cfg.scaleConfig, forceDeleteOff: true})
	}
	configs = append(configs,
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: recreate, partition: 4, budget: "25%"}}},
		moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, blueGreen: true}}},
	)
	shapes := [][2]int32{{16, 0}, {12, 0}, {6, 0}, {12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}
	pods := []int32{1, 1, 2, 4, 8}
	budgets := []string{"10%", "10%", "25%"}
	variants := []scaleSettings{{}, {}, {maintainRatio: true}, {keepRatio: true, firstSide: v1beta1.DecoderComponent}, {partition: 2}, {blueGreen: true}, {canary: true}, {router: true}, {policy: true}}
	rng := rand.New(rand.NewSource(20261103))
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	for len(configs) < 48 {
		shape := shapes[rng.Intn(len(shapes))]
		p := pods[rng.Intn(len(pods))]
		if (shape[0]+shape[1])*p > scaleFullPodCeiling {
			continue
		}
		settings := variants[rng.Intn(len(variants))]
		settings.prefill, settings.decode = recreate, recreate
		if rng.Intn(2) == 0 {
			settings.prefill = surge
		}
		if rng.Intn(2) == 0 {
			settings.decode = surge
		}
		settings.budget = budgets[rng.Intn(len(budgets))]
		if shape[1] == 0 {
			settings.decode, settings.maintainRatio, settings.keepRatio, settings.firstSide, settings.policy, settings.canary = "", false, false, "", false, false
		}
		if settings.canary && settings.partition > 0 {
			settings.partition = 0
		}
		cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{shape[0], shape[1], p}, settings: settings}, forceDeleteOff: rng.Intn(6) == 0}
		if seen[cfg.String()] {
			continue
		}
		seen[cfg.String()] = true
		configs = append(configs, cfg)
	}
	return configs
}

// exploreMoveConfig explores one configuration and reports what it found.
func exploreMoveConfig(t *testing.T, cfg moveConfig, full bool, seed int64, runs int) probeResult[moveConfig] {
	t.Helper()
	began := time.Now()
	w := newMoveWorld(t, cfg)
	w.explore(full, seed, runs)
	return probeResultOf(w, cfg, began)
}

// moveExplore runs the model over the configurations keep admits, a
// bounded number at a time in parallel, and reports every class, failing
// on the classes that are neither expected nor known.
func moveExplore(t *testing.T, keep func(moveConfig) bool) {
	t.Helper()
	runModel(t, modelRun[moveConfig]{fullEnv: moveHuntFullEnv, onlyEnv: moveHuntOnlyEnv, runs: 1, fullRuns: 4, fullWorkers: moveWorkers, configs: moveConfigs, explore: exploreMoveConfig, known: scaleKnownClasses()}, keep)
}

// TestMove_EveryMoveEndsBuiltOnceOrNamed explores every configuration: a
// move request, a node lost or an Instance's pods lost at every moment of
// a roll, under a pause, a partition, a canary step, a scale-up and a
// scale-down, leaves the Instance built once on the expected revision, the
// record closed or naming its wait, the roll finished or holding for a
// reason it names, with no hold or record text opening and closing on
// alternate passes and nothing past its deadline unnamed.
func TestMove_EveryMoveEndsBuiltOnceOrNamed(t *testing.T) {
	moveExplore(t, func(moveConfig) bool { return true })
}

// A move for a single pod can start even when the scale-down omits its copy.
func TestMove_ARefusalForASingleScheduledPodIsUnexpected(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{
		shape:    scaleShape{3, 0, 1},
		settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod},
	}}
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	snap := w.captureRollMoments(moveSettleTicks)[scaleAtRotating]
	if snap == nil {
		t.Fatal("the update did not reach a mix of old and new pods")
	}
	w.startProbe(snap)
	s := w.sides[0]
	w.setReplicas(s, 2)
	uuid := w.fileMoveRequest(s, 2)
	rec := *s.h.migration(uuid)
	w.tick()

	pods := s.h.podsOf(rec.SourceInstance)
	if len(pods) != 1 || rec.FromNode == "" || pods[0].Spec.NodeName != rec.FromNode {
		t.Fatal("the source must have one pod on the requested node")
	}
	if actual := s.h.migration(uuid); s.h.lastPlan.InstanceAt(rec.SourceInstance) != nil || !actual.SurgeAllocated() {
		t.Fatalf("expected the move to start for the extra copy, got %+v", actual)
	}
	rec.Phase = workloadtypes.MigrationPhaseFailed
	rec.Message = "Instance 2 is an extra copy beyond the Component's count of 2. Let the scale-down remove it."
	w.readCompletion(s, rec)
	if w.counts["move-failed"] != 1 {
		t.Fatalf("the model accepted a refusal for one scheduled pod: %v", sortedFindingClasses(w.findings))
	}
}

// TestMove_AMoveDuringARollBuildsItsReplacementOnTheRollsTarget holds
// the move rules on the reference engine shape: 16 Instances
// under RecreatePod at ten percent, a move request on the lowest Instance
// still on version 1 while the roll rotates, nothing holding the roll off
// it. The move builds its replacement once, on version 2, and the roll
// finishes around it; any other build list fails.
func TestMove_AMoveDuringARollBuildsItsReplacementOnTheRollsTarget(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{16, 0, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	snaps := w.captureRollMoments(moveSettleTicks)
	if snaps[scaleAtRotating] == nil {
		t.Fatalf("the roll never reached its rotating moment")
	}
	w.startProbe(snaps[scaleAtRotating])
	s := w.sides[0]
	idx, ok := w.pick(s, targetBehind)
	if !ok {
		t.Fatalf("no Instance still on version 1 with no attempt open; picture: %s", w.picture())
	}
	uuid := w.fileMoveRequest(s, idx)
	if !w.request.rollCouldTake {
		t.Fatalf("the roll should be free to take Instance %d; picture: %s", idx, w.picture())
	}
	if !w.playOut() {
		t.Fatalf("the world never settled after the move; picture: %s", w.picture())
	}
	rec := s.h.migration(uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		t.Fatalf("the move should close Completed with a replacement; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the roll should finish around the move; picture: %s", w.picture())
	}
	if revs := w.requestRevisions(uuid); revs != "v2" {
		t.Errorf("the replacement %d should be built once, on v2; it was built as %q; picture: %s", *rec.SurgeInstance, revs, w.picture())
	}
}

// buildRevisions lists builds by revision, comma-separated.
func buildRevisions(builds []moveBuild) string {
	var revs []string
	for _, b := range builds {
		revs = append(revs, b.revision)
	}
	return strings.Join(revs, ",")
}

// TestMove_AMoveWaitingOnALostKubeletHoldsOrFreesTheRestOfTheRoll holds the
// move rule on the reference engine shape with no force-delete policy: an
// Instance is asked off its node, its replacement serves, the source
// drains, and the kubelet under the source goes away with the pod left
// Terminating; then version 2 is pushed. Every Instance has a node of its
// own, so the lost kubelet takes nothing but the source with it. The move
// waits on its source teardown for good. The wait ends every pass
// of the Component, so no other Instance is pushed; the other picture
// this test accepts rolls every other Instance to version 2 around the
// waiting move. Either passes; a roll that started and stopped part way
// fails.
func TestMove_AMoveWaitingOnALostKubeletHoldsOrFreesTheRestOfTheRoll(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{16, 0, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}, forceDeleteOff: true}
	w := newMoveWorld(t, cfg)
	s := w.sides[0]
	w.reachIdle()
	w.startProbe(w.snapshot())
	if !w.land(moveProbe{moment: whenIdle, verb: verbRequestSourceNodeLost, side: 0, target: targetDone}) {
		t.Fatalf("no Instance to move; picture: %s", w.picture())
	}
	w.playOut()
	rec := s.h.migration(w.request.uuid)
	if rec == nil || rec.Phase.Terminal() || rec.SurgeInstance == nil || !strings.Contains(rec.Message, "source teardown") {
		t.Fatalf("with no force-delete policy the move should wait on its source teardown; got %v; picture: %s", rec, w.picture())
	}
	others, onTarget, open := 0, 0, 0
	for _, r := range w.rows(s) {
		if r.Index == rec.SourceInstance || r.Index == *rec.SurgeInstance {
			continue
		}
		others++
		if r.RunningRevision == s.h.target.Name {
			onTarget++
		}
		if r.Operation != nil {
			open++
		}
	}
	switch {
	case onTarget == 0 && open == 0:
		t.Logf("current picture: none of the other %d Instances was pushed while the move waits on its source teardown", others)
	case onTarget == others && open == 0:
		t.Logf("rolled picture: all other %d Instances rolled to version 2 around the waiting move", others)
	default:
		t.Errorf("the other %d Instances should all stand on version 1 (none pushed around the waiting move) or all on version 2 (all rolled around it); %d are on version 2 and %d have an attempt open; picture: %s", others, onTarget, open, w.picture())
	}
}

// TestMove_AMoveOfAHeldInstanceHandsItsHoldToTheNextInstance holds
// the current reading of a move of an Instance the partition holds: 12
// Instances under RecreatePod at ten percent with a partition of 2, the
// lowest held Instance asked off its node while the roll rotates. The
// move builds its replacement on version 1 at the highest index; the
// partition holds the lowest-indexed Instances off version 2 by count, so
// the hold passes over the replacement and lands on the next Instance
// still on version 1, and the roll rebuilds the replacement on version 2.
// The operator ends with two Instances on version 1 neither of which they
// picked, and the moved Instance built twice. A change of behaviour flips
// the last two checks: the replacement inherits the hold and is built once.
func TestMove_AMoveOfAHeldInstanceHandsItsHoldToTheNextInstance(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod, partition: 2}}}
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	snaps := w.captureRollMoments(moveSettleTicks)
	if snaps[scaleAtRotating] == nil {
		t.Fatalf("the roll never reached its rotating moment")
	}
	w.startProbe(snaps[scaleAtRotating])
	s := w.sides[0]
	idx, ok := w.pick(s, targetHeld)
	if !ok {
		t.Fatalf("no Instance the partition holds; picture: %s", w.picture())
	}
	before := w.heldIndices(s)
	uuid := w.fileMoveRequest(s, idx)
	if !w.playOut() {
		t.Fatalf("the world never settled after the move; picture: %s", w.picture())
	}
	rec := s.h.migration(uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		t.Fatalf("the move should close Completed with a replacement; got %v; picture: %s", rec, w.picture())
	}
	if !w.complete() {
		t.Fatalf("the roll should finish around the move with the partition's count held; picture: %s", w.picture())
	}
	after := w.heldIndices(s)
	if len(after) != len(before) {
		t.Errorf("the partition should hold %d Instances before and after the move; it holds %d after; picture: %s", len(before), len(after), w.picture())
	}
	var taken []int32
	for k := range after {
		if !before[k] {
			taken = append(taken, k)
		}
	}
	sort.Slice(taken, func(i, j int) bool { return taken[i] < taken[j] })
	if after[*rec.SurgeInstance] || len(taken) == 0 {
		t.Errorf("current reading: the hold passes over the replacement %d and lands on an Instance the operator never picked; held before %v, after %v; picture: %s", *rec.SurgeInstance, sortedKeys(before), sortedKeys(after), w.picture())
	}
	if revs := w.requestRevisions(uuid); revs != "v1,v2" {
		t.Errorf("current reading: the replacement %d is built on v1 by the move and rebuilt on v2 by the roll; it was built as %q; picture: %s", *rec.SurgeInstance, revs, w.picture())
	}
}

// TestMove_AMoveFiledUnderAPauseWithItsSourceNodeLostNamesItsWaitAndClosesAlreadyLeft
// holds the reference engine shape under SurgeThenDrain at 25 percent:
// the roll is paused while rotating, the operator asks the lowest
// Instance still on version 1 off its node, and the node under that
// Instance stops reporting while the move still waits to start. Under
// the pause the record stands Accepted with no text, as a paused side
// may; the sweep frees the pod on the lost node, and at the resume the
// Instance is rebuilt on version 2 on another node in the pass the
// roll's surges start. The move waits for the roll: within six ticks of
// the resume the record names the roll it waits for, written by a pass
// that began with a surge replacement of the roll in flight, and its
// deadline stands still for as long as the text holds. The record stays
// open through every pass that begins with a surge replacement in
// flight, and the first pass that begins with none closes it Completed
// as already left: the Instance runs on version 2 off the node it was
// asked to leave, no replacement was built, and no deadline closed the
// record Failed. The roll finishes around it.
func TestMove_AMoveFiledUnderAPauseWithItsSourceNodeLostNamesItsWaitAndClosesAlreadyLeft(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 0, 1}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, budget: "25%"}}}
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	snaps := w.momentSnapshots(false)
	if snaps[whenPaused] == nil {
		t.Fatalf("the roll never reached its paused moment")
	}
	w.startProbe(snaps[whenPaused])
	w.path = append(w.path, "at "+whenPaused.String())
	if !w.land(moveProbe{moment: whenPaused, verb: verbRequestSourceNodeLost, side: 0, target: targetBehind}) {
		t.Fatalf("no Instance still on version 1 to move; picture: %s", w.picture())
	}
	s := w.sides[0]
	uuid, source, fromNode := w.request.uuid, w.request.source, w.request.fromNode
	if !w.playOut() {
		t.Fatalf("the world never settled under the pause; picture: %s", w.picture())
	}
	if rec := s.h.migration(uuid); rec == nil || rec.Phase != workloadtypes.MigrationPhaseAccepted || rec.Message != "" {
		t.Fatalf("under the pause the move should stand Accepted with no text; got %v; picture: %s", rec, w.picture())
	}
	w.setPaused(false)
	w.path = append(w.path, "resume")
	rec, surgesBefore := w.tickUntilTheWaitIsNamed(s, uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseAccepted || !moveWaitsForTheRoll(rec) {
		t.Fatalf("the move should name the roll it waits for within %d ticks of the resume; the record reads %v; picture: %s", moveUnnamedTicks, rec, w.picture())
	}
	if surgesBefore == 0 {
		t.Errorf("the record says a surge replacement of the roll is in flight, and the pass that wrote it began with none; picture: %s", w.picture())
	}
	if !strings.Contains(rec.Message, s.h.target.Name) {
		t.Errorf("the wait should name the roll's target revision %s; it reads %q", s.h.target.Name, rec.Message)
	}
	rec = w.tickUntilTheMoveCloses(s, uuid, rec.Deadline)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted || !strings.Contains(rec.Message, "already left "+fromNode) || !strings.Contains(rec.Message, "nothing to move") {
		t.Fatalf("the move should close Completed as already left on the first pass with no surge replacement in flight; got %v; picture: %s", rec, w.picture())
	}
	if rec.SurgeInstance != nil {
		t.Errorf("a move closed as already left builds no replacement; the record names Instance %d; picture: %s", *rec.SurgeInstance, w.picture())
	}
	if row := s.h.instance(source); row == nil || row.Phase != workloadtypes.InstancePhaseReady || row.RunningRevision != s.h.target.Name {
		t.Errorf("Instance %d should run Ready on v2, rebuilt off %s; it reads %v; picture: %s", source, fromNode, row, w.picture())
	}
	pods := s.h.podsOf(source)
	if len(pods) == 0 {
		t.Errorf("Instance %d should have a live pod off %s; it has none; picture: %s", source, fromNode, w.picture())
	}
	for _, pod := range pods {
		if pod.Spec.NodeName == fromNode {
			t.Errorf("Instance %d still has pod %s on %s, the node it was asked to leave; picture: %s", source, pod.Name, fromNode, w.picture())
		}
	}
	if !w.playOut() {
		t.Fatalf("the world never settled after the move closed; picture: %s", w.picture())
	}
	if !w.complete() {
		t.Errorf("the roll should finish around the move; picture: %s", w.picture())
	}
	if _, read := w.findings["move-waits-for-the-roll-after-its-instance-left-the-node"]; !read {
		t.Errorf("the model should read the move waiting for the roll while Instance %d already runs off %s; it read %v", source, fromNode, sortedFindingClasses(w.findings))
	}
}

// tickUntilTheMoveCloses ticks until the record is terminal or the
// settling bound is spent, reading each pass of the wait against the
// roll: a pass that began with a surge replacement of the roll in flight
// leaves the record open, with its wait named, its deadline where it
// stood and its phase short of Failed; the first pass that began with
// none closes it.
func (w *moveWorld) tickUntilTheMoveCloses(s *scaleSide, uuid string, deadline metav1.Time) *workloadtypes.MigrationRecord {
	w.t.Helper()
	for i := 0; i < moveSettleTicks; i++ {
		surgesBefore := w.surgeReplacementsInFlight(s)
		w.tick()
		rec := s.h.migration(uuid)
		if rec == nil {
			return nil
		}
		switch {
		case rec.Phase.Terminal() && surgesBefore > 0:
			w.t.Errorf("the move closed in a pass that began with %d surge replacements of the roll in flight: %v; picture: %s", surgesBefore, rec, w.picture())
		case rec.Phase.Terminal():
		case surgesBefore == 0:
			w.t.Errorf("the move should close in the first pass that begins with no surge replacement in flight; after one it still reads %v; picture: %s", rec, w.picture())
		case rec.Phase == workloadtypes.MigrationPhaseFailed, !moveWaitsForTheRoll(rec), !rec.Deadline.Equal(&deadline):
			w.t.Errorf("while the roll's surge replacements are in flight the move should keep its wait and its deadline %s; it reads %v; picture: %s", deadline.Time, rec, w.picture())
		}
		if rec.Phase.Terminal() {
			return rec
		}
	}
	return s.h.migration(uuid)
}

// requestRevisions is the revisions a move's replacement was built on, in
// the order built, joined by commas.
func (w *moveWorld) requestRevisions(uuid string) string {
	builds, _ := w.requestBuilds(w.factsOf(uuid))
	return buildRevisions(builds)
}

// sortedKeys lists a held set in index order.
func sortedKeys(held map[int32]bool) []int32 {
	var out []int32
	for k := range held {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// loseAMemberBehindTheHeldDecoder plays the opening the two walks below
// share: the decoder is pushed to an image no pod can pull and ends Held,
// so the group gate holds the engine side's starts for it; the node under
// one member of an engine gang still on version 1 goes away; the world
// plays out. It fails the test when the gang is left to the roll the gate
// holds, and returns the world and the engine side for the walk's own
// reading of the builds.
func loseAMemberBehindTheHeldDecoder(t *testing.T, cfg moveConfig) (*moveWorld, *scaleSide) {
	t.Helper()
	w := newMoveWorld(t, cfg)
	w.reachIdle()
	snaps := w.captureRollMoments(moveSettleTicks)
	w.captureHeldMoment(snaps, moveSettleTicks)
	if snaps[scaleAtHeld] == nil {
		t.Fatalf("the decoder's retry schedule was never spent; picture: %s", w.picture())
	}
	w.startProbe(snaps[scaleAtHeld])
	s := w.sides[0]
	if s.h.hold == nil {
		t.Fatalf("the engine side should stand behind the group gate for the held decoder; picture: %s", w.picture())
	}
	if !w.land(moveProbe{moment: whenHeld, verb: verbNodeLost, side: 0, target: targetBehind}) {
		t.Fatalf("no engine gang still on version 1 with no attempt open; picture: %s", w.picture())
	}
	w.classifyProbe(w.playOut())
	if n := w.counts["lost-instance-left-to-a-roll-the-group-gate-holds"]; n != 0 {
		t.Fatalf("the gang short of a member was left to the roll the group gate holds: %s", w.findings["lost-instance-left-to-a-roll-the-group-gate-holds"].message)
	}
	if len(w.moved[s]) == 0 {
		t.Fatalf("the node loss took no engine Instance's pod; picture: %s", w.picture())
	}
	return w, s
}

// TestMove_ALostMemberOfAnOldGangIsRebuiltWhileTheGroupGateHoldsTheSide
// holds the rule past the side's own retry schedule: 12 engine
// gangs of two beside 4 decode gangs of two, both SurgeThenDrain at a 10 percent
// budget in one group under maintainRatio. The decoder is pushed
// to an image no pod can pull and ends Held, so the group gate holds the
// engine side's starts for it. The node under one member of an engine
// gang still on version 1 goes away. The gang is off the roll target, so
// the repair leaves it to the roll, and the roll surges it onto version 2
// with no gate asked, since the gang serves nothing already: it is built
// once, on version 2, and no Instance is left to a roll the gate holds.
func TestMove_ALostMemberOfAnOldGangIsRebuiltWhileTheGroupGateHoldsTheSide(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}}
	w, s := loseAMemberBehindTheHeldDecoder(t, cfg)
	for id := range w.moved[s] {
		builds, byMove := w.rebuildsOf(s, id)
		if byMove || len(builds) != 1 || builds[0].revision != w.short(s, s.h.target.Name) {
			t.Fatalf("the gang should be built once, on version 2, by the roll; builds %s; picture: %s", w.buildsOf(s, id), w.picture())
		}
	}
}

// TestMove_ALostMemberOfAnOldGangIsTheRollsLastAttemptOnAnImageNoPodCanPull
// holds the sibling case where the engine's own target is broken too: 16
// engine gangs of two under SurgeThenDrain beside 8 decode gangs of two under
// RecreatePod, the batches planned together with the decoder first, at ten
// percent. Both sides are pushed to an image no pod can pull; the decoder's
// record ends Held while the engine's waits out its delay after two failed
// attempts. The node under one member of an engine gang still on version 1
// goes away. When the delay ends the roll's third attempt is the short
// gang's surge, which asks no group gate; it fails like the two before it,
// the revision is held, and the repair rebuilds the gang on version 1. Two
// builds, and the gang serves again instead of standing short for the hold.
func TestMove_ALostMemberOfAnOldGangIsTheRollsLastAttemptOnAnImageNoPodCanPull(t *testing.T) {
	cfg := moveConfig{scaleConfig: scaleConfig{shape: scaleShape{16, 8, 2}, settings: scaleSettings{
		prefill: workloadtypes.UpdateStrategySurgeThenDrain, decode: workloadtypes.UpdateStrategyRecreatePod,
		keepRatio: true, firstSide: v1beta1.DecoderComponent, budget: "10%"}}}
	w, s := loseAMemberBehindTheHeldDecoder(t, cfg)
	target := w.short(s, s.h.target.Name)
	for id := range w.moved[s] {
		builds, byMove := w.rebuildsOf(s, id)
		if byMove || len(builds) != 2 || builds[0].revision != target || builds[1].revision != "v1" {
			t.Fatalf("the gang should be the roll's last attempt on the unpullable image and then rebuilt on version 1; builds %s; picture: %s", w.buildsOf(s, id), w.picture())
		}
	}
	if n := w.counts["rebuilt-on-the-roll-target-then-on-its-revision-once-held"]; n != 1 {
		t.Fatalf("the reading should name the two builds once, got %d; picture: %s", n, w.picture())
	}
	if !w.targetHeld(s) {
		t.Fatalf("the engine's retry schedule should be spent; picture: %s", w.picture())
	}
}

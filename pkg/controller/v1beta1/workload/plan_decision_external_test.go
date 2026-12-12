package workload_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// Choosing which work can start or continue.

// Plan is the pure decision layer: the tests below assert the Decision
// it produces for each precedence branch — which pass-level actions are
// selected, in what order — and that producing it performs ZERO
// mutations (every ReconcileInput mutation callback is wired to a
// recorder that fails the test on invocation).

// planOrFail runs Plan (nil target) and fails the test on error.
func planOrFail(t *testing.T, input types.ReconcileInput, plan types.ComponentPlan, snapshot *workload.ObservedSnapshot) workload.Decision {
	t.Helper()
	return planTargetOrFail(t, input, plan, nil, snapshot)
}

// kindsEqual compares two ordered ActionKind slices.
func kindsEqual(got, want []workload.ActionKind) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestPlan_ScaleDown_SelectsExtras asserts an observed index the plan
// no longer covers is selected for scale-down, and nothing is selected
// when observation matches the plan.
func TestPlan_ScaleDown_SelectsExtras(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady},
		{Index: 1, Phase: types.InstancePhaseReady}, // extra
	}
	plan := minimalPlan() // covers only index 0

	d := planOrFail(t, in, plan, planSnapshot(in, nil))
	sd := findAction(d, workload.ActionScaleDown)
	if sd == nil {
		t.Fatalf("expected a ScaleDown action, got %v", actionKinds(d))
	}
	if len(sd.Extras) != 1 || sd.Extras[0] != 1 {
		t.Errorf("ScaleDown extras = %v, want [1]", sd.Extras)
	}

	// Converged shape: no extras → no ScaleDown action.
	in.ObservedState.InstanceStatuses = in.ObservedState.InstanceStatuses[:1]
	d = planOrFail(t, in, plan, planSnapshot(in, nil))
	if findAction(d, workload.ActionScaleDown) != nil {
		t.Errorf("converged plan must not select ScaleDown, got %v", actionKinds(d))
	}
}

func TestPlan_DeleteOwnedDesiredIndexFinishesBeforeRecreate(t *testing.T) {
	input := minimalInput(t)
	forbidMutations(t, &input)
	plan := minimalPlan()
	input.ObservedState.InstanceStatuses = []types.InstanceStatus{{
		Index: 0, Incarnation: 3, Phase: types.InstancePhaseDeleting,
		Operation: &types.InstanceOperation{ID: "delete-0", Type: types.InstanceOperationDelete, Step: "Drain"},
	}}
	decision := planOrFail(t, input, plan, planSnapshot(input, nil))
	if len(decision.Actions) == 0 || decision.Actions[0].Kind != workload.ActionScaleDown {
		t.Fatalf("actions = %v, want ScaleDown first", actionKinds(decision))
	}
	if len(decision.Actions[0].Extras) != 0 {
		t.Fatalf("desired Delete-owned index must not be reclassified as a fresh extra: %v", decision.Actions[0].Extras)
	}
}

// TestPlan_Restart_SelectsTriggeredInstances asserts the restart
// selection: a Ready Instance whose live pod count is below desired is
// selected (with the trigger reason), healthy Instances are not, and
// the pass is skipped entirely for non-RecreateInstance policies.
func TestPlan_Restart_SelectsTriggeredInstances(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady},
	}
	plan := types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      2,
		RestartPolicy: types.RestartPolicyRecreateInstance,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	// Index 0 has its pod; index 1 lost its pod (restart trigger).
	pods := map[int32][]*corev1.Pod{
		0: {enginePod("llama-70b", "prod", 0)},
	}

	d := planOrFail(t, in, plan, planSnapshot(in, pods))
	ra := findAction(d, workload.ActionRestart)
	if ra == nil {
		t.Fatalf("expected a Restart action, got %v", actionKinds(d))
	}
	if len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 1 {
		t.Fatalf("restart selection = %+v, want index 1 only", ra.Restarts)
	}
	if ra.Restarts[0].Reason == "" {
		t.Errorf("restart selection must carry the trigger reason")
	}

	// Same shape without the RecreateInstance policy: no restart pass.
	plan.RestartPolicy = ""
	d = planOrFail(t, in, plan, planSnapshot(in, pods))
	if findAction(d, workload.ActionRestart) != nil {
		t.Errorf("restart must not be planned without RestartPolicyRecreateInstance, got %v", actionKinds(d))
	}
}

// TestPlan_ScaleDownPrecedesRestart asserts the precedence ordering:
// when both an extra index and a restart trigger exist, ScaleDown is
// planned before Restart.
func TestPlan_ScaleDownPrecedesRestart(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady}, // pod lost → restart
		{Index: 5, Incarnation: 1, Phase: types.InstancePhaseReady}, // extra → scale-down
	}
	plan := minimalPlan()
	plan.RestartPolicy = types.RestartPolicyRecreateInstance

	d := planOrFail(t, in, plan, planSnapshot(in, nil))
	want := []workload.ActionKind{workload.ActionScaleDown, workload.ActionRestart, workload.ActionCreate}
	if !kindsEqual(actionKinds(d), want) {
		t.Errorf("decision = %v, want %v", actionKinds(d), want)
	}
}

// TestPlan_FullPrecedenceOrder pins the complete precedence: with
// every pass triggered at once, the Decision lists scale-down >
// migration expiry > restart > migration > update > create, in that
// order: the expiry stands ahead of the restart pass so a repair in
// flight, which consumes the pass, never holds a deadline that has come
// due. Selection is not execution — the executor stops at the first
// action whose op outcome requires a requeue, so a later-listed
// selection may not run this reconcile.
func TestPlan_FullPrecedenceOrder(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// Prior revision → update trigger. Its pod is present, so nothing
		// else claims it.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		// Runs the target and lost its pod → restart trigger: a repair is
		// selected only for a row whose revision is still the target.
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target.Name},
		// Extra → scale-down.
		{Index: 9, Incarnation: 1, Phase: types.InstancePhaseReady},
	}
	in.ObservedState.Migrations = []types.MigrationRecord{
		{RequestUUID: "u-expired", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
			Deadline: metav1.NewTime(now.Add(-time.Minute))},
		{RequestUUID: "u-drive", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
			StartedAt: metav1.NewTime(now.Add(-time.Hour))},
	}
	plan := types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      2,
		RestartPolicy: types.RestartPolicyRecreateInstance,
		MigrationMode: types.MigrationModeAuto,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	pods := map[int32][]*corev1.Pod{0: {enginePod("llama-70b", "prod", 0)}}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
	want := []workload.ActionKind{
		workload.ActionScaleDown,
		workload.ActionMigrateExpiry,
		workload.ActionRestart,
		workload.ActionMigrate,
		workload.ActionUpdate,
		workload.ActionCreate,
	}
	if !kindsEqual(actionKinds(d), want) {
		t.Errorf("decision = %v, want %v", actionKinds(d), want)
	}
	if ra := findAction(d, workload.ActionRestart); len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 1 {
		t.Errorf("restart selection = %+v, want index 1 only", ra.Restarts)
	}
	if !d.Escalate {
		t.Errorf("non-paused decision must enable escalation")
	}
}

// TestPlan_Create_AlwaysPlanned asserts the create pass closes every
// decision, last in precedence, the paused one included: the pause
// narrows what the pass builds, and the pass still frees the names a
// lost node holds.
func TestPlan_Create_AlwaysPlanned(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	plan := minimalPlan()

	for _, paused := range []bool{false, true} {
		plan.Paused = paused
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		kinds := actionKinds(d)
		if len(kinds) == 0 || kinds[len(kinds)-1] != workload.ActionCreate {
			t.Errorf("paused=%v: decision = %v, want Create last", paused, kinds)
		}
	}
}

// TestPlan_MigrateExpiry_SelectedFromDeadline asserts the expiry
// selection: a non-terminal Manual record past its Deadline plans
// MigrateExpiry even when MigrationMode=Never (a mode flip must not
// strand the record), ordered before the drive action; a record within
// its Deadline plans no expiry.
func TestPlan_MigrateExpiry_SelectedFromDeadline(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady},
	}
	in.ObservedState.Migrations = []types.MigrationRecord{{
		RequestUUID: "u-expired", Trigger: types.MigrationTriggerManual,
		Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
		Deadline: metav1.NewTime(now.Add(-time.Minute)),
	}}
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeNever

	d := planOrFail(t, in, plan, planSnapshot(in, nil))
	if findAction(d, workload.ActionMigrateExpiry) == nil {
		t.Errorf("expired record must plan MigrateExpiry, got %v", actionKinds(d))
	}
	if findAction(d, workload.ActionMigrate) != nil {
		t.Errorf("MigrationMode=Never must not plan a Migrate drive, got %v", actionKinds(d))
	}

	// Same record still within its Deadline: no expiry.
	in.ObservedState.Migrations[0].Deadline = metav1.NewTime(now.Add(time.Minute))
	d = planOrFail(t, in, plan, planSnapshot(in, nil))
	if findAction(d, workload.ActionMigrateExpiry) != nil {
		t.Errorf("unexpired record must not plan MigrateExpiry, got %v", actionKinds(d))
	}
}

// TestPlan_Migrate_SelectsOldestManualRecord asserts the drive
// selection: terminal and Auto records are never work; the oldest
// non-terminal Manual record is selected; expiry precedes the drive.
func TestPlan_Migrate_SelectsOldestManualRecord(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady},
	}
	in.ObservedState.Migrations = []types.MigrationRecord{
		{RequestUUID: "u-done", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseCompleted, SourceInstance: 0},
		{RequestUUID: "u-auto", Trigger: types.MigrationTriggerAuto,
			Phase: types.MigrationPhaseRelocated, SourceInstance: 0},
		{RequestUUID: "u-newer", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
			StartedAt: metav1.NewTime(now.Add(-time.Minute)),
			// Expired: also plans the expiry action ahead of the drive.
			Deadline: metav1.NewTime(now.Add(-time.Second))},
		{RequestUUID: "u-older", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseSurgePending, SourceInstance: 0,
			StartedAt: metav1.NewTime(now.Add(-time.Hour))},
	}
	plan := minimalPlan()
	plan.MigrationMode = types.MigrationModeAuto

	d := planOrFail(t, in, plan, planSnapshot(in, nil))
	kinds := actionKinds(d)
	wantPrefix := []workload.ActionKind{workload.ActionMigrateExpiry, workload.ActionMigrate}
	if len(kinds) < 2 || !kindsEqual(kinds[:2], wantPrefix) {
		t.Fatalf("decision = %v, want prefix %v", kinds, wantPrefix)
	}
	ma := findAction(d, workload.ActionMigrate)
	if ma.Migration == nil || ma.Migration.Head == nil || ma.Migration.Head.RequestUUID != "u-older" || len(ma.Migration.Parked) != 0 {
		t.Errorf("drive selection = %+v, want oldest non-terminal Manual record u-older as the head", ma.Migration)
	}

	// Only terminal/Auto records: nothing to drive.
	in.ObservedState.Migrations = in.ObservedState.Migrations[:2]
	d = planOrFail(t, in, plan, planSnapshot(in, nil))
	if findAction(d, workload.ActionMigrate) != nil || findAction(d, workload.ActionMigrateExpiry) != nil {
		t.Errorf("terminal/Auto records must plan no migration work, got %v", actionKinds(d))
	}
}

// TestPlan_Migrate_ParkedDrainYieldsTheHead: a Draining record whose
// every live source pod is Terminating past its own deletion deadline
// has nothing left for the drive to do but wait on the kubelet, so it
// is tended without holding the dispatch head — the oldest record that
// is not parked is the head, driven in the same pass. A source pod
// still inside its own grace, or not Terminating at all, keeps the head
// as any in-flight record does.
//
// Cells: instance/Migrate/CreateSurge/spec.migrateRequest/before
func TestPlan_Migrate_ParkedDrainYieldsTheHead(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	surgeIdx := int32(1)
	migratePin := func(uuid string) *types.InstanceOperation {
		return &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: uuid}
	}
	records := func() []types.MigrationRecord {
		return []types.MigrationRecord{
			{RequestUUID: "u-queued", Trigger: types.MigrationTriggerManual,
				Phase: types.MigrationPhaseAccepted, SourceInstance: 2, FromNode: "node-b",
				StartedAt: metav1.NewTime(now.Add(-time.Minute)), Deadline: metav1.NewTime(now.Add(30 * time.Minute))},
			{RequestUUID: "u-parked", Trigger: types.MigrationTriggerManual,
				Phase: types.MigrationPhaseDraining, SourceInstance: 0, SurgeInstance: &surgeIdx, FromNode: "node-a",
				StartedAt: metav1.NewTime(now.Add(-time.Hour)), Deadline: metav1.NewTime(now.Add(30 * time.Minute))},
		}
	}
	plan := types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      2,
		MigrationMode: types.MigrationModeAuto,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	sourcePod := func(deletedAt *time.Time) *corev1.Pod {
		pod := enginePod("llama-70b", "prod", 0)
		pod.Spec.NodeName = "node-a"
		if deletedAt != nil {
			pod.Finalizers = []string{"example.com/hold"}
			ts := metav1.NewTime(*deletedAt)
			pod.DeletionTimestamp = &ts
		}
		return pod
	}
	overdue, inGrace := now.Add(-time.Minute), now.Add(time.Minute)

	for _, tc := range []struct {
		name       string
		pod        *corev1.Pod
		wantParked []string
		wantHead   string
	}{
		{name: "source Terminating past its deadline yields the head", pod: sourcePod(&overdue),
			wantParked: []string{"u-parked"}, wantHead: "u-queued"},
		{name: "source Terminating inside its grace holds the head", pod: sourcePod(&inGrace),
			wantHead: "u-parked"},
		{name: "source not Terminating holds the head", pod: sourcePod(nil),
			wantHead: "u-parked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.Clock = clocktesting.NewFakeClock(now)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "prior-rev", Operation: migratePin("u-parked")},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating, Operation: migratePin("u-parked")},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			}
			in.ObservedState.Migrations = records()
			surgePod := enginePod("llama-70b", "prod", 1)
			queuedSource := enginePod("llama-70b", "prod", 2)
			queuedSource.Spec.NodeName = "node-b"
			pods := map[int32][]*corev1.Pod{0: {tc.pod}, 1: {surgePod}, 2: {queuedSource}}

			d := planOrFail(t, in, plan, planSnapshot(in, pods))
			ma := findAction(d, workload.ActionMigrate)
			if ma == nil || ma.Migration == nil {
				t.Fatalf("no Migrate action planned; actions %v", actionKinds(d))
			}
			var parked []string
			for _, r := range ma.Migration.Parked {
				parked = append(parked, r.RequestUUID)
			}
			if !reflect.DeepEqual(parked, tc.wantParked) {
				t.Fatalf("parked records = %v, want %v", parked, tc.wantParked)
			}
			if ma.Migration.Head == nil || ma.Migration.Head.RequestUUID != tc.wantHead {
				t.Fatalf("head = %+v, want %s", ma.Migration.Head, tc.wantHead)
			}
		})
	}
}

// A fresh migration record is not driven while an update surge is in
// flight: the plan selects it as waiting for the roll, so the pass names
// the wait on it, and drives it once no surge is counted. An allocated
// record resumes whatever is in flight.
func TestPlan_MigrationSurgeWaitsForUpdateSurge(t *testing.T) {
	minusOne := int32(-1)
	allocated := int32(3)
	tests := []struct {
		name          string
		updateStep    string
		surgeInstance *int32
		wantDriven    bool
	}{
		{name: "fresh record waits", updateStep: "Surge", wantDriven: false},
		{name: "legacy fresh record waits", updateStep: "Surge", surgeInstance: &minusOne, wantDriven: false},
		{name: "allocated record resumes", updateStep: "Surge", surgeInstance: &allocated, wantDriven: true},
		{name: "non-surge update does not block", updateStep: "InPlace", wantDriven: true},
		{name: "no update operation", wantDriven: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := minimalInput(t)
			forbidMutations(t, &input)
			statuses := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			}
			if test.updateStep != "" {
				statuses[0].Phase = types.InstancePhaseUpdating
				statuses[0].Operation = &types.InstanceOperation{
					Type: types.InstanceOperationUpdate,
					Step: test.updateStep,
				}
			}
			input.ObservedState.InstanceStatuses = statuses
			phase := types.MigrationPhaseAccepted
			if test.surgeInstance != nil && *test.surgeInstance >= 0 {
				phase = types.MigrationPhaseSurgePending
			}
			input.ObservedState.Migrations = []types.MigrationRecord{{
				RequestUUID:    "migration-during-update",
				Trigger:        types.MigrationTriggerManual,
				Phase:          phase,
				SourceInstance: 2,
				SurgeInstance:  test.surgeInstance,
			}}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       3,
				MigrationMode:  types.MigrationModeAuto,
				UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain},
				Instances: []types.InstancePlan{
					{Index: 0, Incarnation: 1},
					{Index: 1, Incarnation: 1},
					{Index: 2, Incarnation: 1},
				},
			}

			decision := planTargetOrFail(t, input, plan, updateTarget(), planSnapshot(input, nil))
			ma := findAction(decision, workload.ActionMigrate)
			if driven := ma != nil && ma.Migration != nil && ma.Migration.Head != nil; driven != test.wantDriven {
				t.Errorf("Migrate driven = %v, want %v; actions=%v", driven, test.wantDriven, actionKinds(decision))
			}
			if !test.wantDriven && (ma == nil || ma.Migration == nil || ma.Migration.WaitingForRoll == nil) {
				t.Errorf("a fresh record under a surge must be selected as waiting for the roll; actions=%v", actionKinds(decision))
			}
			if test.updateStep != "" && findAction(decision, workload.ActionUpdate) == nil {
				t.Errorf("Update continuation missing; actions=%v", actionKinds(decision))
			}
		})
	}
}

func TestPlan_RemovableInlineFieldsDoNotChangeDecision(t *testing.T) {
	target := updateTarget()
	plan := types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      1,
		RestartPolicy: types.RestartPolicyRecreateInstance,
		Instances: []types.InstancePlan{{
			Index: 0, Incarnation: 1,
			Runners: []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
		}},
	}
	podA := enginePod("llama-70b", "prod", 0)
	podB := enginePod("llama-70b", "prod", 0)
	podB.Name += "-worker"
	staleCachedPod := podA.DeepCopy()
	staleCachedPod.Spec.Containers[0].Image = "test:v0"
	cached := map[int32][]*corev1.Pod{0: {staleCachedPod}}

	tests := []struct {
		name         string
		live         map[int32][]*corev1.Pod
		inlineFields types.InstanceStatus
		wantActions  []workload.ActionKind
	}{
		{
			name: "persisted observation leads partial live gang",
			live: map[int32][]*corev1.Pod{0: {podA}},
			inlineFields: types.InstanceStatus{
				ReadyPodCount: 2, ScheduledPodCount: 2, NodesOccupied: []string{"node-a", "node-b"},
			},
			wantActions: []workload.ActionKind{workload.ActionRestart, workload.ActionUpdate, workload.ActionCreate},
		},
		{
			name: "persisted observation trails complete live gang",
			live: map[int32][]*corev1.Pod{0: {podA, podB}},
			inlineFields: types.InstanceStatus{
				ReadyPodCount: 1, ScheduledPodCount: 1, NodesOccupied: []string{"node-a"},
			},
			wantActions: []workload.ActionKind{workload.ActionUpdate, workload.ActionCreate},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			withoutFields := minimalInput(t)
			forbidMutations(t, &withoutFields)
			withoutFields.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 2,
			}}
			withFields := minimalInput(t)
			forbidMutations(t, &withFields)
			row := withoutFields.ObservedState.InstanceStatuses[0]
			row.ReadyPodCount = test.inlineFields.ReadyPodCount
			row.ScheduledPodCount = test.inlineFields.ScheduledPodCount
			row.NodesOccupied = test.inlineFields.NodesOccupied
			withFields.ObservedState.InstanceStatuses = []types.InstanceStatus{row}

			withoutDecision := planTargetOrFail(t, withoutFields, plan, target,
				workload.SnapshotWithDistinctPodsForTest(withoutFields, test.live, cached))
			withDecision := planTargetOrFail(t, withFields, plan, target,
				workload.SnapshotWithDistinctPodsForTest(withFields, test.live, cached))
			if !reflect.DeepEqual(withoutDecision, withDecision) {
				t.Fatalf("removable fields changed the full decision\nwithout values: %#v\nwith values:    %#v", withoutDecision, withDecision)
			}
			if got := actionKinds(withoutDecision); !kindsEqual(got, test.wantActions) {
				t.Fatalf("ordered actions = %v, want %v", got, test.wantActions)
			}
		})
	}
}

func TestPlanObservationReadFailureFailsClosed(t *testing.T) {
	wantErr := errors.New("pod observation failed")
	funcs := interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			return wantErr
		},
	}
	failing := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithInterceptorFuncs(funcs).Build()
	healthy := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	tests := []struct {
		name     string
		liveFail bool
		target   *appsv1.ControllerRevision
	}{
		{name: "live restart observation", liveFail: true},
		{name: "cached update observation", target: updateTarget()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := minimalInput(t)
			forbidMutations(t, &input)
			input.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-revision",
			}}
			plan := minimalPlan()
			deps := types.Deps{Client: failing, APIReader: healthy}
			if test.liveFail {
				plan.RestartPolicy = types.RestartPolicyRecreateInstance
				deps.Client, deps.APIReader = healthy, failing
			}
			snapshot := workload.NewObservedSnapshot(deps, input, plan.Component, input.ObservedState.InstanceStatuses)

			decision, err := workload.Plan(context.Background(), input, plan, test.target, snapshot)
			if !errors.Is(err, wantErr) {
				t.Fatalf("Plan error = %v, want %v", err, wantErr)
			}
			if !reflect.DeepEqual(decision, workload.Decision{}) {
				t.Fatalf("failed observation returned a partial decision: %#v", decision)
			}
		})
	}
}

func TestPlan_RecreatePolicyCacheFailureFallsBackToLive(t *testing.T) {
	wantErr := errors.New("cached pod observation failed")
	failingCache := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			return wantErr
		},
	}).Build()
	live := fake.NewClientBuilder().WithScheme(makeScheme(t)).Build()
	input := minimalInput(t)
	forbidMutations(t, &input)
	input.ObservedState.InstanceStatuses = []types.InstanceStatus{{
		Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-revision",
	}}
	plan := minimalPlan()
	plan.Paused = true
	plan.RestartPolicy = types.RestartPolicyRecreateInstance
	snapshot := workload.NewObservedSnapshot(types.Deps{Client: failingCache, APIReader: live}, input, plan.Component, input.ObservedState.InstanceStatuses)

	decision, err := workload.Plan(context.Background(), input, plan, nil, snapshot)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	restart := findAction(decision, workload.ActionRestart)
	if restart == nil || len(restart.Restarts) != 1 || restart.Restarts[0].Instance.Index != 0 {
		t.Fatalf("restart selection = %+v, want the live pod-loss selection", restart)
	}
}

// TestPlan_Update_SelectsTriggeredInstances asserts the update
// selection: an Instance on a prior revision is a fresh start, a
// mid-update Instance is a continuation, an Instance already on the
// target is not listed, and a nil target plans no update pass at all.
func TestPlan_Update_SelectsTriggeredInstances(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev"},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target.Name},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  3,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action, got %v", actionKinds(d))
	}
	items := ua.Update.Items
	if len(items) != 2 ||
		items[0].Instance.Index != 0 || !items[0].StartingFresh ||
		items[1].Instance.Index != 1 || items[1].StartingFresh {
		t.Errorf("update items = %+v, want [{0 fresh} {1 continuation}]", items)
	}
	// Empty strategy Type resolves to the SurgeThenDrain default; nil
	// RollingUpdate leaves both per-Component budgets uncapped.
	if ua.Update.Strategy != types.UpdateStrategySurgeThenDrain {
		t.Errorf("strategy = %q, want SurgeThenDrain default", ua.Update.Strategy)
	}
	if ua.Update.SurgeBudget != escalation.BudgetNoLimit || ua.Update.UnavailBudget != escalation.BudgetNoLimit {
		t.Errorf("budgets = (%d, %d), want BudgetNoLimit for nil RollingUpdate",
			ua.Update.SurgeBudget, ua.Update.UnavailBudget)
	}

	// Nil target: the update pass is not planned.
	d = planOrFail(t, in, plan, planSnapshot(in, nil))
	if findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("nil target must not plan an update pass, got %v", actionKinds(d))
	}
}

// TestPlan_Update_RetryBlockWait asserts a not-yet-due Backoff
// RetryBlock for the target denies the fresh start and surfaces the
// wake-up as Decision.RequeueAfter.
func TestPlan_Update_RetryBlockWait(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
	}
	wake := metav1.NewTime(now.Add(30 * time.Second))
	in.ObservedState.RetryBlocks = []types.RetryBlock{{
		TargetRevision: target.Name,
		State:          types.RetryBlockBackoff,
		NextRetryAt:    &wake,
	}}
	plan := minimalPlan()

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a not-yet-due Backoff block must deny the fresh start, got %v", actionKinds(d))
	}
	if d.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v, want 30s (the block's wake-up)", d.RequeueAfter)
	}
}

// TestPlan_Update_IdleRollReportsNoHold pins when Plan marks the update
// stage idle (Decision.UpdateIdle), which is what clears a recorded hold
// once the roll has nothing left to do: every planned Instance runs the
// target with nothing in flight, a parked Instance included, or a
// partition holds every candidate. A fresh start plans the pass instead;
// a same-target block the ladder still holds, whether a candidate reaches
// the trigger or a partition holds every one back, leaves the ladder's
// hold to the status writer; a pause and a nil target leave the hold
// standing. None of those is idle.
func TestPlan_Update_IdleRollReportsNoHold(t *testing.T) {
	target := updateTarget()
	plan := minimalPlan()
	rows := func(phase types.InstancePhase, revision string) types.ReconcileInput {
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: phase, RunningRevision: revision},
		}
		return in
	}

	in := rows(types.InstancePhaseReady, target.Name)
	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if !d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("every Instance on the target with nothing in flight must be idle with no update pass: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	in = rows(types.InstancePhaseFailed, target.Name)
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if !d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("an Instance parked on the target leaves the roll idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	partition := int32(1)
	staged := minimalPlan()
	staged.UpdateStrategy = types.UpdateStrategy{
		Type:          types.UpdateStrategySurgeThenDrain,
		RollingUpdate: &types.RollingUpdate{Partition: &partition},
	}
	in = rows(types.InstancePhaseReady, "prior-rev")
	d = planTargetOrFail(t, in, staged, target, planSnapshot(in, nil))
	if !d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a partition holding every candidate leaves the roll idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	// The same partition under a same-target block the ladder still
	// holds: no candidate reaches the trigger, but the ladder gave up on
	// the revision and the hold must keep saying so. Not idle for a Held
	// block or a Backoff not yet due; idle once the Backoff is due, since
	// the ladder then admits a start and holds nothing.
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	in = rows(types.InstancePhaseReady, "prior-rev")
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: target.Name, State: types.RetryBlockHeld}}
	d = planTargetOrFail(t, in, staged, target, planSnapshot(in, nil))
	if d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a partition holding every candidate under a same-target Held block is the ladder's to report, not idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}
	notDue := metav1.NewTime(now.Add(time.Minute))
	in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: target.Name, State: types.RetryBlockBackoff, NextRetryAt: &notDue}}
	d = planTargetOrFail(t, in, staged, target, planSnapshot(in, nil))
	if d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a partition holding every candidate under a Backoff not yet due is the ladder's to report, not idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}
	due := metav1.NewTime(now.Add(-time.Second))
	in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: target.Name, State: types.RetryBlockBackoff, NextRetryAt: &due}}
	d = planTargetOrFail(t, in, staged, target, planSnapshot(in, nil))
	if !d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a partition holding every candidate under a due Backoff leaves the roll idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	in = rows(types.InstancePhaseReady, "prior-rev")
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if d.UpdateIdle || findAction(d, workload.ActionUpdate) == nil {
		t.Errorf("a fresh start plans the update pass and is not idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: target.Name, State: types.RetryBlockHeld}}
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if d.UpdateIdle || findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("a start the target's Held block denies is the ladder's to report, not idle: idle=%t actions=%v", d.UpdateIdle, actionKinds(d))
	}

	paused := minimalPlan()
	paused.Paused = true
	in = rows(types.InstancePhaseReady, target.Name)
	d = planTargetOrFail(t, in, paused, target, planSnapshot(in, nil))
	if d.UpdateIdle {
		t.Errorf("a paused Component plans no update pass and is not idle: actions=%v", actionKinds(d))
	}

	in = rows(types.InstancePhaseReady, target.Name)
	d = planOrFail(t, in, plan, planSnapshot(in, nil))
	if d.UpdateIdle {
		t.Errorf("a nil target plans no update pass and is not idle: actions=%v", actionKinds(d))
	}
}

// TestPlan_Update_CrashedSetBackInRotationLeavesTheRollIdle pins the
// standing hold's boundary on a roll with nothing left to start: an
// Instance on the target whose promoted set crashed and was rebuilt holds
// the roll while the rebuilt set is out of rotation, and holds nothing
// once every pod of it is Ready and serving, inside the window it has yet
// to hold Ready for. The window paces a further start at the admission; a
// roll with none to start has nothing to stand behind, so the update
// stage reads idle and a recorded hold clears. A block the ladder holds
// for the revision is the ladder's hold either way. Under SurgeThenDrain
// maxUnavailable 0 and RecreatePod maxUnavailable 1.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Ready/gate.deny[RetryBlock]/before
func TestPlan_Update_CrashedSetBackInRotationLeavesTheRollIdle(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	target := updateTarget()
	failedAt := metav1.NewTime(now.Add(-40 * time.Second))
	readyAgain := metav1.NewTime(now.Add(-10 * time.Second))
	// rebuilt is the pod the row built right after its set's failure, Ready
	// again for less than the window or still out of rotation.
	rebuilt := func(inRotation bool) *corev1.Pod {
		pod := liveEnginePod("llama-70b", "prod", 0, 0, "newtarget", failedAt.Add(5*time.Second))
		pod.Status.Phase = corev1.PodRunning
		ready := corev1.ConditionTrue
		if !inRotation {
			ready = corev1.ConditionFalse
		}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "main", Ready: inRotation,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-5 * time.Second))}},
		}}
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: ready, LastTransitionTime: readyAgain},
			{Type: corev1.PodReady, Status: ready, LastTransitionTime: readyAgain},
			{Type: query.ServingConditionType, Status: ready},
		}
		return pod
	}
	one, zero := intstr.FromInt32(1), intstr.FromInt32(0)
	strategies := []struct {
		name     string
		strategy types.UpdateStrategy
	}{
		{name: "SurgeThenDrain maxUnavailable 0", strategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain, RollingUpdate: &types.RollingUpdate{MaxSurge: &one, MaxUnavailable: &zero}}},
		{name: "RecreatePod maxUnavailable 1", strategy: types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod, RollingUpdate: &types.RollingUpdate{MaxSurge: &zero, MaxUnavailable: &one}}},
	}
	for _, sc := range strategies {
		t.Run(sc.name, func(t *testing.T) {
			plan := minimalPlan()
			plan.UpdateStrategy = sc.strategy
			observe := func(pod *corev1.Pod, blocks ...types.RetryBlock) (types.ReconcileInput, *workload.ObservedSnapshot) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.Clock = clocktesting.NewFakeClock(now)
				in.StuckPodGrace = time.Minute
				in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
					Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target.Name,
					ReadySince: &readyAgain, PodCount: 1, ServingPodCount: 1,
					LastFailure: &types.InstanceTermination{PodName: pod.Name, ContainerName: "main", Reason: "Error", Time: failedAt},
				}}
				in.ObservedState.RetryBlocks = blocks
				return in, planSnapshot(in, map[int32][]*corev1.Pod{0: {pod}})
			}

			in, snapshot := observe(rebuilt(true))
			d := planTargetOrFail(t, in, plan, target, snapshot)
			if !d.UpdateIdle || d.StandingHold != nil || findAction(d, workload.ActionUpdate) != nil {
				t.Errorf("a rebuilt set back in rotation inside its window leaves a roll with nothing to start idle: idle=%t standing=%+v actions=%v", d.UpdateIdle, d.StandingHold, actionKinds(d))
			}

			in, snapshot = observe(rebuilt(false))
			d = planTargetOrFail(t, in, plan, target, snapshot)
			if d.UpdateIdle || d.StandingHold == nil || d.StandingHold.Gate != types.RolloutHoldGateBudget || d.StandingHold.Target != target.Name || !strings.Contains(d.StandingHold.Reason, "Instance 0") {
				t.Errorf("a rebuilt set out of rotation holds the roll at the budget and names itself: idle=%t standing=%+v", d.UpdateIdle, d.StandingHold)
			}

			in, snapshot = observe(rebuilt(true), types.RetryBlock{TargetRevision: target.Name, State: types.RetryBlockRetryInProgress, AttemptsStarted: 1, Reason: "Error"})
			d = planTargetOrFail(t, in, plan, target, snapshot)
			if d.UpdateIdle || d.RetryScheduleHold == nil || d.RetryScheduleHold.Gate != types.RolloutHoldGateRetryBlock || d.RetryScheduleHold.Target != target.Name {
				t.Errorf("a rebuilt set proving itself under the retry schedule's attempt is the retry schedule's to report: idle=%t retryScheduleHold=%+v", d.UpdateIdle, d.RetryScheduleHold)
			}
		})
	}
}

// TestPlan_Update_HeldByPartition asserts the canary hold: an Instance
// below the partition is not selected, unless it is already mid-surge
// (it must finish, not strand its surge pod).
func TestPlan_Update_HeldByPartition(t *testing.T) {
	target := updateTarget()
	partition := int32(1)
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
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
			RollingUpdate: &types.RollingUpdate{Partition: &partition},
		},
	}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action, got %v", actionKinds(d))
	}
	if len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 1 {
		t.Errorf("update items = %+v, want index 1 only (index 0 held)", ua.Update.Items)
	}

	// An Instance ALREADY mid-surge is never a hold candidate — it is
	// selected so it can finish (a held mid-surge Instance would strand
	// its surge pod and pin the surge budget). The hold falls to the
	// next old-revision Instance, preserving the Partition count: index
	// 1 is held instead, so exactly one Instance stays on the old
	// revision when the roll settles.
	in.ObservedState.InstanceStatuses[0].Phase = types.InstancePhaseUpdating
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ua = findAction(d, workload.ActionUpdate)
	if ua == nil || len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 0 {
		t.Errorf("mid-surge Instance must stay selected and the hold must fall to index 1; got %+v", ua)
	}
}

// TestPlan_Update_PacingPartitionPrecedence asserts where the hold reads
// its partition: the projected pacing partition (a canary step) holds
// even when the user's rollingUpdate carries none, an explicit pacing 0
// releases every Instance over a user partition, and a nil pacing
// partition defers to the user's rollingUpdate partition.
func TestPlan_Update_PacingPartitionPrecedence(t *testing.T) {
	target := updateTarget()
	part := func(n int32) *int32 { return &n }
	newPlan := func(ru *types.RollingUpdate) types.ComponentPlan {
		return types.ComponentPlan{
			Component: types.ComponentEngine,
			Replicas:  2,
			Instances: []types.InstancePlan{
				{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
				{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			},
			UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain, RollingUpdate: ru},
		}
	}
	cases := []struct {
		name        string
		pacing      *types.WorkloadPacing
		ru          *types.RollingUpdate
		wantIndices []int32
	}{
		{"pacing holds with no user partition", &types.WorkloadPacing{Partition: part(1)}, nil, []int32{1}},
		{"pacing 0 releases over user partition", &types.WorkloadPacing{Partition: part(0)}, &types.RollingUpdate{Partition: part(1)}, []int32{0, 1}},
		{"nil pacing defers to user partition", &types.WorkloadPacing{}, &types.RollingUpdate{Partition: part(1)}, []int32{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.DesiredSpec.Pacing = tc.pacing
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			}
			d := planTargetOrFail(t, in, newPlan(tc.ru), target, planSnapshot(in, nil))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected an Update action, got %v", actionKinds(d))
			}
			var got []int32
			for _, item := range ua.Update.Items {
				got = append(got, item.Instance.Index)
			}
			if len(got) != len(tc.wantIndices) {
				t.Fatalf("update items = %v, want %v", got, tc.wantIndices)
			}
			for i := range got {
				if got[i] != tc.wantIndices[i] {
					t.Fatalf("update items = %v, want %v", got, tc.wantIndices)
				}
			}
		})
	}
}

// TestPlan_Update_PartitionHoldsCountOnSparseIndices asserts the
// partition hold on a SPARSE index set (migration / lowest-unused
// surge allocation leave gaps): Partition counts Instances to hold —
// the lowest-indexed old-revision Instances — not raw index values.
// With old-revision indices {1,2} and Partition=1, exactly the lowest
// (index 1) is held; raw-index comparison would hold nothing and roll
// both.
func TestPlan_Update_PartitionHoldsCountOnSparseIndices(t *testing.T) {
	target := updateTarget()
	partition := int32(1)
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{Partition: &partition},
		},
	}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action, got %v", actionKinds(d))
	}
	if len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 2 {
		t.Errorf("update items = %+v, want index 2 only (index 1 held as rank 0)", ua.Update.Items)
	}

	// Partition == replicas holds the whole steady set: no update items.
	partition = 2
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("Partition=replicas must hold every steady Instance, got %v", actionKinds(d))
	}
}

// TestPlan_Update_PartitionHoldSurvivesGangSurgeReindex asserts the
// hold is keyed to revision membership, not index position. Gang surge
// allocates the lowest unused index for its replacement, so a roll of
// {1,2} with Partition=1 promotes the target-revision replacement at
// index 0 — BELOW the held Instance at index 1. A positional hold
// would let the replacement steal the held slot and un-hold index 1,
// rolling it too: 100% blast radius under Partition=1 and the staged
// shape (Partition Instances Ready on the old revision) permanently
// unreachable. The on-target Instance is past holding; index 1 must
// stay held.
func TestPlan_Update_PartitionHoldSurvivesGangSurgeReindex(t *testing.T) {
	target := updateTarget()
	partition := int32(1)
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// The promoted gang-surge replacement: landed at the freed
		// lowest index, already on the target revision.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target.Name},
		// The canary hold: still on the old revision.
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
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
			RollingUpdate: &types.RollingUpdate{Partition: &partition},
		},
	}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	if ua := findAction(d, workload.ActionUpdate); ua != nil {
		t.Errorf("index 1 must stay held after the replacement re-indexed below it; got update items %+v", ua.Update.Items)
	}
}

// TestPlan_Update_StartingFresh_FailedByOperationType asserts the
// Failed-phase budget exemption is scoped to a preserved UPDATE
// operation — the only shape CurrentUnavailableInFlight charges as
// in-flight. Failed with a non-Update operation (e.g. an expired
// Restart) is not charged, so it must start fresh (budget-gated).
func TestPlan_Update_StartingFresh_FailedByOperationType(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationRestart, Step: "Drain"}},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Drain"}},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action, got %v", actionKinds(d))
	}
	items := ua.Update.Items
	if len(items) != 2 ||
		items[0].Instance.Index != 0 || !items[0].StartingFresh ||
		items[1].Instance.Index != 1 || items[1].StartingFresh {
		t.Errorf("update items = %+v, want [{0 fresh (Failed+Restart)} {1 continuation (Failed+Update)}]", items)
	}
}

// A failed repair and a Failed instance with no operation can both start a new update.
// The group still decides whether instances that serve traffic may start.
func TestPlan_Update_CoordGateExempt_FailedZeroServing(t *testing.T) {
	for _, strategy := range []types.UpdateStrategyType{types.UpdateStrategyRecreatePod, types.UpdateStrategySurgeThenDrain} {
		t.Run(string(strategy), func(t *testing.T) {
			target := updateTarget()
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationRestart, Step: "Drain"}},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
					PodCount: 1, ServingPodCount: 1},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev",
					PodCount: 1, ServingPodCount: 1},
				{Index: 3, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev"},
				{Index: 4, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev",
					PodCount: 1},
			}
			plan := types.ComponentPlan{
				Component: types.ComponentEngine,
				Replicas:  5,
				Instances: []types.InstancePlan{
					{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					{Index: 3, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					{Index: 4, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
				},
				UpdateStrategy: types.UpdateStrategy{Type: strategy},
			}

			// Instance 4 already serves. Its published count is one pass behind its pod.
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{2: {servingEnginePod(2)}, 4: {servingEnginePod(4)}}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected an Update action, got %v", actionKinds(d))
			}
			items := ua.Update.Items
			want := map[int32]bool{0: true, 1: false, 2: false, 3: true, 4: false}
			if len(items) == 0 || items[0].Instance.Index != 0 {
				t.Fatalf("want the failed repair on instance 0 first, got %+v", items)
			}
			for _, item := range items {
				idx := item.Instance.Index
				exempt, present := want[idx]
				if !present {
					t.Fatalf("instance %d is unexpected or appears twice", idx)
				}
				delete(want, idx)
				if !item.StartingFresh || item.CoordGateExempt != exempt {
					t.Errorf("instance %d under %s = %+v, want a fresh start with CoordGateExempt %v", idx, strategy, item, exempt)
				}
			}
			if len(want) != 0 {
				t.Errorf("plan omitted instances %v", want)
			}
		})
	}
}

// TestPlan_Update_RecreateFallback_GangInPlace asserts the selection
// marks the fresh starts whose in-place strategy runs as a recreate on a
// multi-pod Instance, under either in-place variant, and nothing else
// when the running revision differs from the target by an image only.
// The executor consults the coordination gate for such a start as a
// RecreatePod start: it takes the pods out of rotation before anything
// returns, the capacity loss the gate waives only for a same-pod patch.
func TestPlan_Update_RecreateFallback_GangInPlace(t *testing.T) {
	gang := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	single := []types.RunnerPlan{{Name: "default", Size: 1}}
	cases := []struct {
		name     string
		strategy types.UpdateStrategyType
		runners  []types.RunnerPlan
		want     bool
	}{
		{"gang InPlaceIfPossible", types.UpdateStrategyInPlaceIfPossible, gang, true},
		{"gang InPlaceOnly", types.UpdateStrategyInPlaceOnly, gang, true},
		{"single-pod InPlaceIfPossible", types.UpdateStrategyInPlaceIfPossible, single, false},
		{"single-pod InPlaceOnly", types.UpdateStrategyInPlaceOnly, single, false},
		{"gang RecreatePod", types.UpdateStrategyRecreatePod, gang, false},
		{"gang SurgeThenDrain", types.UpdateStrategySurgeThenDrain, gang, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := updateTarget()
			in := minimalInput(t)
			forbidMutations(t, &in)
			podCount := int32(len(tc.runners))
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev",
					PodCount: podCount, ServingPodCount: podCount},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: tc.runners}},
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
			}
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"

			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in, nil, map[string]*corev1.PodSpec{"prior-rev": running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected an Update action, got %v", actionKinds(d))
			}
			items := ua.Update.Items
			if len(items) != 1 || !items[0].StartingFresh {
				t.Fatalf("update items = %+v, want one fresh start", items)
			}
			if items[0].RecreateFallback != tc.want {
				t.Errorf("RecreateFallback = %v, want %v", items[0].RecreateFallback, tc.want)
			}
		})
	}
}

// TestPlan_Update_RecreateFallback_SinglePodDiff asserts the selection
// marks a fresh single-pod InPlaceIfPossible start whose diff against the
// running revision exceeds regular-container images, or whose running
// revision is gone, as a recreate fallback: the update op resolves such a
// start to a recreate, which drains the pod before anything returns, so
// the executor consults the coordination gate for it as RecreatePod. An
// image-only diff stays an in-place start, and InPlaceOnly rejects the
// diff rather than falling back. The classification is a snapshot read:
// Plan writes nothing.
func TestPlan_Update_RecreateFallback_SinglePodDiff(t *testing.T) {
	cases := []struct {
		name     string
		strategy types.UpdateStrategyType
		running  func(target *corev1.PodSpec) *corev1.PodSpec // nil: the revision is gone
		want     bool
	}{
		{"InPlaceIfPossible image-only diff", types.UpdateStrategyInPlaceIfPossible, func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Image = "test:v0"
			return running
		}, false},
		{"InPlaceIfPossible diff beyond images", types.UpdateStrategyInPlaceIfPossible, func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Env = []corev1.EnvVar{{Name: "MODE", Value: "batch"}}
			return running
		}, true},
		{"InPlaceIfPossible gone running revision", types.UpdateStrategyInPlaceIfPossible, nil, true},
		{"InPlaceOnly diff beyond images", types.UpdateStrategyInPlaceOnly, func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Env = []corev1.EnvVar{{Name: "MODE", Value: "batch"}}
			return running
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := updateTarget()
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev",
					PodCount: 1, ServingPodCount: 1},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}}},
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
			}
			specs := map[string]*corev1.PodSpec{}
			if tc.running != nil {
				specs["prior-rev"] = tc.running(in.DesiredSpec.PodSpec)
			}

			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in, nil, specs))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected an Update action, got %v", actionKinds(d))
			}
			items := ua.Update.Items
			if len(items) != 1 || !items[0].StartingFresh {
				t.Fatalf("update items = %+v, want one fresh start", items)
			}
			if items[0].RecreateFallback != tc.want {
				t.Errorf("RecreateFallback = %v, want %v", items[0].RecreateFallback, tc.want)
			}
		})
	}
}

// TestPlan_Update_AdoptRevision asserts the empty-RunningRevision
// adoption selection: runtime-ready pods already carrying the target
// revision's hash select the backfill stamp as an Item (the write
// itself belongs to the executor — forbidMutations proves Plan never
// performs it).
func TestPlan_Update_AdoptRevision(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady},
	}
	plan := minimalPlan()
	pod := enginePod("llama-70b", "prod", 0)
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(target.Name)
	pod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
	}}

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {pod}}))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action carrying the adoption, got %v", actionKinds(d))
	}
	if len(ua.Update.Items) != 1 || !ua.Update.Items[0].AdoptRevision {
		t.Errorf("update items = %+v, want a single AdoptRevision item", ua.Update.Items)
	}

	// Same shape with a NOT-runtime-ready pod: no adoption (Ready is only
	// stamped on proof) — the row takes the ordinary roll instead, which
	// is the recovery its strategy resolves.
	pod.Status.Conditions = nil
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {pod}}))
	ua = findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("an unproven pod set must select the ordinary roll, got %v", actionKinds(d))
	}
	if len(ua.Update.Items) != 1 || ua.Update.Items[0].AdoptRevision {
		t.Errorf("update items = %+v, want a single non-adopting item", ua.Update.Items)
	}
}

// TestPlan_Update_CleanupOnly_RollBackWreckage asserts the wreckage
// scan: an instance the revision-diff trigger declines (target
// == RunningRevision, the corrective roll-back) but that carries a
// live pod on a THIRD revision is selected CleanupOnly — never
// StartingFresh, so it is neither budget-charged nor gated. The same
// instance with only running-revision pods selects nothing.
func TestPlan_Update_CleanupOnly_RollBackWreckage(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: target.Name},
	}
	plan := minimalPlan()

	runningPod := enginePod("llama-70b", "prod", 0)
	runningPod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target.Name).Hash()
	alienPod := enginePod("llama-70b", "prod", 0)
	alienPod.Name += "-alien"
	alienPod.Labels[query.LabelRevisionHash] = "deadrev1"

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {runningPod, alienPod}}))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action carrying the cleanup, got %v", actionKinds(d))
	}
	if len(ua.Update.Items) != 1 || !ua.Update.Items[0].CleanupOnly ||
		ua.Update.Items[0].StartingFresh || ua.Update.Items[0].Instance.Index != 0 {
		t.Errorf("update items = %+v, want a single CleanupOnly (non-fresh) item for index 0", ua.Update.Items)
	}

	// No alien pod → nothing to clean, no Update action.
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {runningPod}}))
	if findAction(d, workload.ActionUpdate) != nil {
		t.Errorf("no wreckage must select no update items, got %v", actionKinds(d))
	}

	// Gang shape: a Failed source whose preserved gang-surge operation
	// targets a superseded revision is wreckage even with no alien pod
	// in its own bucket — the abandon continuation must dispatch.
	k := int32(1)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: target.Name,
			Operation: &types.InstanceOperation{
				Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &k,
				TargetRevision: "llama-70b-engine-deadrev1",
			}},
	}
	d = planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {runningPod}}))
	ua = findAction(d, workload.ActionUpdate)
	if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].CleanupOnly {
		t.Fatalf("expected a CleanupOnly item for the stranded gang continuation, got %v", actionKinds(d))
	}
}

// A partition keeps a held Instance on the revision it serves and nothing
// else. A Failed row the partition holds whose attempt was toward a revision
// the roll has since left lists the pods of that revision for cleanup, and
// once they are gone lists itself once more so the cleanup returns it to
// Ready on its running revision. A failed attempt toward the roll target
// stays as it is under the hold, and the hold the roll stands behind names
// the Instance, its failed replacement and the exit.
func TestPlan_Update_HeldInstanceCleansUpAFailedAttemptOfALeftRevision(t *testing.T) {
	target := updateTarget()
	partition := int32(1)
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{
		Type:          types.UpdateStrategySurgeThenDrain,
		RollingUpdate: &types.RollingUpdate{Partition: &partition},
	}
	source := enginePod("llama-70b", "prod", 0)
	leftPod := enginePod("llama-70b", "prod", 0)
	leftPod.Name += "-1"
	leftPod.Labels[query.LabelPodOrdinal] = "1"
	leftPod.Labels[query.LabelRevisionHash] = "leftrev"
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-leftrev"},
	}

	wantCleanup := func(d workload.Decision, picture string) {
		t.Helper()
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].CleanupOnly ||
			ua.Update.Items[0].StartingFresh || ua.Update.Items[0].Instance.Index != 0 {
			t.Fatalf("%s: want one CleanupOnly item for the held Instance 0, got %v", picture, actionKinds(d))
		}
	}
	wantCleanup(planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {source, leftPod}})), "the failed replacement of the left revision stands")
	wantCleanup(planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {source}})), "the failed replacement of the left revision is gone")

	// The same attempt toward the roll target is the roll's own: the pod
	// stays, nothing is listed, and the hold names the Instance and the exit.
	in.ObservedState.InstanceStatuses[0].TargetRevision = target.Name
	wanted := leftPod.DeepCopy()
	wanted.Labels[query.LabelRevisionHash] = query.RevisionFromName(target.Name).Hash()
	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {source, wanted}}))
	if ua := findAction(d, workload.ActionUpdate); ua != nil {
		t.Fatalf("a failed attempt toward the roll target stays under the hold, got %+v", ua.Update.Items)
	}
	hold := d.StandingHold
	if hold == nil || hold.Gate != types.RolloutHoldGateRetryBlock || hold.Target != target.Name ||
		!strings.Contains(hold.Reason, "Instance 0") || !strings.Contains(hold.Reason, "failed replacement") ||
		!strings.Contains(hold.Reason, "partition of 1") || !strings.Contains(hold.Reason, "lower the partition") {
		t.Fatalf("the hold must name Instance 0, its failed replacement and the exit, got %v", hold)
	}
	if d.UpdateIdle {
		t.Fatalf("a roll holding on a held Instance's failed replacement is not idle")
	}
}

// TestPlan_LiveSurgeUntouchedByCleanup pins the mid-flight safety of
// the wreckage-cleanup machinery: a LIVE (non-Failed) gang surge with its
// marker correctly pinned — source Op.SurgeIndex referencing the
// marker, surge pods on the pinned revision — is selected as a normal
// update continuation, never CleanupOnly, and the marker is neither
// scale-downed nor selected. Holds both while the surge target IS the
// roll target and after the target moved on mid-surge (the superseded
// redirect owns that, not the wreckage scan).
func TestPlan_LiveSurgeUntouchedByCleanup(t *testing.T) {
	for _, tc := range []struct {
		name       string
		liveTarget *appsv1.ControllerRevision
	}{
		{name: "surge toward the current target", liveTarget: updateTarget()},
		{name: "target moved on mid-surge", liveTarget: &appsv1.ControllerRevision{
			ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newerrev", Namespace: "prod"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pinned := updateTarget()
			in := minimalInput(t)
			forbidMutations(t, &in)
			k := int32(1)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating,
					RunningRevision: "llama-70b-engine-priorrev",
					Operation: &types.InstanceOperation{
						Type: types.InstanceOperationUpdate, Step: "Surge",
						SurgeIndex: &k, TargetRevision: pinned.Name,
					}},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating,
					Operation: &types.InstanceOperation{
						Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget,
						TargetRevision: pinned.Name,
					}},
			}
			plan, err := workload.BuildPlan(types.ComponentEngine, in.DesiredSpec, in.ObservedState)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}

			sourcePod := enginePod("llama-70b", "prod", 0)
			surgePod := enginePod("llama-70b", "prod", 1)
			surgePod.Labels[query.LabelRevisionHash] = query.RevisionFromName(pinned.Name).Hash()

			d := planTargetOrFail(t, in, plan, tc.liveTarget, planSnapshot(in, map[int32][]*corev1.Pod{0: {sourcePod}, 1: {surgePod}}))
			if sd := findAction(d, workload.ActionScaleDown); sd != nil {
				t.Fatalf("a live surge pair must not be scale-downed, got extras %v", sd.Extras)
			}
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected the in-flight surge continuation, got %v", actionKinds(d))
			}
			if len(ua.Update.Items) != 1 {
				t.Fatalf("update items = %+v, want exactly the source continuation", ua.Update.Items)
			}
			item := ua.Update.Items[0]
			if item.Instance.Index != 0 || item.CleanupOnly || item.StartingFresh || item.AdoptRevision {
				t.Errorf("live surge source must be a plain continuation, got %+v", item)
			}
		})
	}
}

// TestPlan_Paused_RepairRunsFleetChangesDoNot pins the pause matrix.
// A standard pause keeps the scale-down selection AND the restart pass
// (repair of existing Instances at their current revision) while
// planning no MigrateExpiry / Migrate / Update work and suspending
// escalation; the Create pass is still planned, narrowed by Execute to
// the committed creates it finishes and the lost-node names it frees. A
// frozen pause (PauseFreeze) truncates after scale-down — repair is
// suspended too. RestartPolicy None plans no repair under either depth.
func TestPlan_Paused_RepairRunsFleetChangesDoNot(t *testing.T) {
	now := time.Date(2026, 8, 31, 12, 0, 0, 0, time.UTC)
	// The all-passes fixture: pod-lost + prior-revision Instance
	// (restart + update triggers), an extra index (scale-down), an
	// expired and a drivable Manual migration record. The lost pod is
	// repaired at the prior revision while paused: the roll that would
	// otherwise take the row is what the pause withholds.
	build := func(t *testing.T) (types.ReconcileInput, types.ComponentPlan) {
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.Clock = clocktesting.NewFakeClock(now)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			{Index: 9, Incarnation: 1, Phase: types.InstancePhaseReady}, // extra
		}
		in.ObservedState.Migrations = []types.MigrationRecord{
			{RequestUUID: "u-expired", Trigger: types.MigrationTriggerManual,
				Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
				Deadline: metav1.NewTime(now.Add(-time.Minute))},
			{RequestUUID: "u-drive", Trigger: types.MigrationTriggerManual,
				Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
				StartedAt: metav1.NewTime(now.Add(-time.Hour))},
		}
		plan := minimalPlan()
		plan.Paused = true
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		plan.MigrationMode = types.MigrationModeAuto
		return in, plan
	}

	t.Run("standard pause plans scale-down, repair and the narrowed create", func(t *testing.T) {
		in, plan := build(t)
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		want := []workload.ActionKind{workload.ActionScaleDown, workload.ActionRestart, workload.ActionCreate}
		if !kindsEqual(actionKinds(d), want) {
			t.Errorf("paused decision = %v, want %v", actionKinds(d), want)
		}
		ra := findAction(d, workload.ActionRestart)
		if len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 0 {
			t.Errorf("restart selection = %+v, want index 0 only", ra.Restarts)
		}
		if d.Escalate {
			t.Errorf("paused decision must suspend escalation")
		}
	})

	t.Run("frozen pause truncates after scale-down and the truth pass", func(t *testing.T) {
		in, plan := build(t)
		plan.PauseFreeze = true
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		// Index 0 is Ready with no pods: the freeze suspends the repair
		// that a plain pause would open, so the truth pass demotes it.
		want := []workload.ActionKind{workload.ActionScaleDown, workload.ActionDemote, workload.ActionCreate}
		if !kindsEqual(actionKinds(d), want) {
			t.Errorf("frozen decision = %v, want %v", actionKinds(d), want)
		}
		if d.Escalate {
			t.Errorf("frozen decision must suspend escalation")
		}
	})

	t.Run("standard pause with RestartPolicy None plans truth but no repair", func(t *testing.T) {
		in, plan := build(t)
		plan.RestartPolicy = ""
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		// Index 0 is Ready with no pods and no operation: with no restart
		// pass to own it, the truth pass demotes it — even while paused.
		want := []workload.ActionKind{workload.ActionScaleDown, workload.ActionDemote, workload.ActionCreate}
		if !kindsEqual(actionKinds(d), want) {
			t.Errorf("paused None-policy decision = %v, want %v", actionKinds(d), want)
		}
		da := findAction(d, workload.ActionDemote)
		if len(da.Demotions) != 1 || da.Demotions[0].Index != 0 {
			t.Errorf("demotions = %+v, want index 0 only (the extra belongs to scale-down)", da.Demotions)
		}
	})

	t.Run("unpause restores escalation and the full pipeline", func(t *testing.T) {
		in, plan := build(t)
		plan.Paused = false
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		if !d.Escalate {
			t.Errorf("non-paused decision must enable escalation")
		}
		for _, k := range []workload.ActionKind{workload.ActionMigrateExpiry, workload.ActionMigrate, workload.ActionUpdate, workload.ActionCreate} {
			if findAction(d, k) == nil {
				t.Errorf("non-paused decision missing %s, got %v", k, actionKinds(d))
			}
		}
	})
}

// maximalPlanInput builds the all-passes-triggerable fixture: an extra
// index (scale-down), a pod-lost Instance (restart), an expired plus a
// drivable Manual migration record, prior-revision Instances (update),
// and a covering plan (create closes every non-paused decision). Every
// mutation callback is wired to the forbidMutations recorder.
func maximalPlanInput(t *testing.T, now time.Time) (types.ReconcileInput, types.ComponentPlan) {
	t.Helper()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.Clock = clocktesting.NewFakeClock(now)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// Prior revision → update trigger. Index 1 runs the target and lost
		// its pod → restart trigger; a repair is selected only for a row
		// whose revision is still the target.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: updateTarget().Name},
		// Extra → scale-down.
		{Index: 9, Incarnation: 1, Phase: types.InstancePhaseReady},
	}
	in.ObservedState.Migrations = []types.MigrationRecord{
		{RequestUUID: "u-expired", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
			Deadline: metav1.NewTime(now.Add(-time.Minute))},
		{RequestUUID: "u-drive", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0,
			StartedAt: metav1.NewTime(now.Add(-time.Hour))},
	}
	plan := types.ComponentPlan{
		Component:     types.ComponentEngine,
		Replicas:      2,
		RestartPolicy: types.RestartPolicyRecreateInstance,
		MigrationMode: types.MigrationModeAuto,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	return in, plan
}

// maximalPlanKinds is the complete precedence order the maximal fixture
// must produce — a guard that the fixture really triggers every pass,
// so the purity/determinism assertions on it are not vacuous.
var maximalPlanKinds = []workload.ActionKind{
	workload.ActionScaleDown,
	workload.ActionMigrateExpiry,
	workload.ActionRestart,
	workload.ActionMigrate,
	workload.ActionUpdate,
	workload.ActionCreate,
}

// TestPlan_Determinism_IdenticalInputs asserts Plan is a pure function
// of its inputs: two calls over identical inputs (fake clock, same
// snapshot content) produce deep-equal Decisions, with every pass
// triggered.
func TestPlan_Determinism_IdenticalInputs(t *testing.T) {
	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	target := updateTarget()
	in, plan := maximalPlanInput(t, now)
	pods := map[int32][]*corev1.Pod{0: {enginePod("llama-70b", "prod", 0)}}

	d1 := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
	d2 := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))

	if !kindsEqual(actionKinds(d1), maximalPlanKinds) {
		t.Fatalf("maximal fixture decision = %v, want %v (fixture must trigger every pass)",
			actionKinds(d1), maximalPlanKinds)
	}
	if !reflect.DeepEqual(d1, d2) {
		t.Errorf("Plan is not deterministic over identical inputs:\n first = %+v\nsecond = %+v", d1, d2)
	}
}

// TestPlan_MaximalFixture_NoWrites proves the purity contract over the
// full decision surface at once: with every pass triggered, Plan invokes
// ZERO ReconcileInput mutation callbacks (forbidMutations, wired by
// maximalPlanInput) and issues ZERO client writes — the snapshot's pod
// reads route through a write-intercepting client that fails the test on
// any Create/Update/Patch/Delete, plain or subresource.
func TestPlan_MaximalFixture_NoWrites(t *testing.T) {
	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	target := updateTarget()
	in, plan := maximalPlanInput(t, now)

	podLists := 0
	forbidden := func(op string, obj client.Object) {
		t.Errorf("Plan must not issue client writes (%s %T %s/%s)", op, obj, obj.GetNamespace(), obj.GetName())
	}
	funcs := interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			forbidden("Create", obj)
			return nil
		},
		Update: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			forbidden("Update", obj)
			return nil
		},
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteOption) error {
			forbidden("Delete", obj)
			return nil
		},
		DeleteAllOf: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteAllOfOption) error {
			forbidden("DeleteAllOf", obj)
			return nil
		},
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			forbidden("Patch", obj)
			return nil
		},
		SubResourceCreate: func(_ context.Context, _ client.Client, sub string, obj client.Object, _ client.Object, _ ...client.SubResourceCreateOption) error {
			forbidden("SubResource("+sub+").Create", obj)
			return nil
		},
		SubResourceUpdate: func(_ context.Context, _ client.Client, sub string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			forbidden("SubResource("+sub+").Update", obj)
			return nil
		},
		SubResourcePatch: func(_ context.Context, _ client.Client, sub string, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
			forbidden("SubResource("+sub+").Patch", obj)
			return nil
		},
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				podLists++
			}
			return cl.List(ctx, list, opts...)
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(makeScheme(t)).
		WithObjects(enginePod("llama-70b", "prod", 0)).
		WithInterceptorFuncs(funcs).
		Build()
	deps := types.Deps{Client: c, APIReader: c}
	snapshot := workload.NewObservedSnapshot(deps, in, plan.Component, in.ObservedState.InstanceStatuses)

	d, err := workload.Plan(context.Background(), in, plan, target, snapshot)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !kindsEqual(actionKinds(d), maximalPlanKinds) {
		t.Fatalf("maximal fixture decision = %v, want %v (fixture must trigger every pass)",
			actionKinds(d), maximalPlanKinds)
	}
	// Sanity: the snapshot's live (restart) and cached (update) reads
	// both routed through the intercepted client — the zero-writes
	// assertion above actually covered the client surface Plan touches.
	if podLists < 2 {
		t.Errorf("pod List calls = %d, want >= 2 (live + cached read sources must go through the intercepted client)", podLists)
	}
}

// TestPlan_Demote_UnbackedReadyInstances pins the truth pass: a Ready
// Instance with no live pods and no in-flight Operation is demoted in
// every pause depth when no op pass will act; the pass never fires for
// RecreateInstanceOnPodRestart components (their restart pass owns
// Ready-with-pod-loss), never for Instances with pods or an Operation,
// and never for scale-down extras. The Create pass is planned on every
// decision, the paused ones included, and starts nothing new there, so
// it closes each paused list below.
func TestPlan_Demote_UnbackedReadyInstances(t *testing.T) {
	unbacked := func(t *testing.T) types.ReconcileInput {
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady},
		}
		return in
	}

	t.Run("frozen pause still tells the truth", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		plan.Paused = true
		plan.PauseFreeze = true
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if !kindsEqual(actionKinds(d), []workload.ActionKind{workload.ActionDemote, workload.ActionCreate}) {
			t.Errorf("frozen decision = %v, want [Demote Create]", actionKinds(d))
		}
	})

	t.Run("plain pause demotes", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		plan.Paused = true
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if !kindsEqual(actionKinds(d), []workload.ActionKind{workload.ActionDemote, workload.ActionCreate}) {
			t.Errorf("paused decision = %v, want [Demote Create]", actionKinds(d))
		}
	})

	t.Run("unpaused leaves the correction to Create", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("unpaused reconciles must not demote (Create recovers and re-stamps), got %v", actionKinds(d))
		}
		if findAction(d, workload.ActionCreate) == nil {
			t.Errorf("Create must be planned to re-materialize, got %v", actionKinds(d))
		}
	})

	t.Run("a loss the restart pass repairs this reconcile is not demoted", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		plan.Paused = true
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("a plain pause keeps the restart pass running, so the loss is its to repair, got %v", actionKinds(d))
		}
		if findAction(d, workload.ActionRestart) == nil {
			t.Errorf("the restart pass must own the recovery, got %v", actionKinds(d))
		}
	})

	t.Run("a frozen pause demotes the loss the recreate policy cannot repair", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].RunningRevision = "rev-a"
		plan := minimalPlan()
		plan.Paused = true
		plan.PauseFreeze = true
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if !kindsEqual(actionKinds(d), []workload.ActionKind{workload.ActionDemote, workload.ActionCreate}) {
			t.Errorf("frozen recreate-policy decision = %v, want [Demote Create]: freeze suspends the repair, never the truth", actionKinds(d))
		}
	})

	t.Run("a demoted recreate-policy row is repaired once the restart pass runs", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].Phase = types.InstancePhasePending
		in.ObservedState.InstanceStatuses[0].RunningRevision = "rev-a"
		plan := minimalPlan()
		plan.Paused = true
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		ra := findAction(d, workload.ActionRestart)
		if ra == nil || len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 0 {
			t.Fatalf("restart selection = %+v, want the demoted row repaired at its running revision", ra)
		}
		if ra.Restarts[0].Reason != "pod count 0 below desired 1" {
			t.Errorf("restart reason = %q, want the pod-count trigger", ra.Restarts[0].Reason)
		}
		if ra.Restarts[0].OpensUnavailability {
			t.Errorf("recovering lost capacity must not be put to the unavailability budget")
		}
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("a Pending row has nothing left to demote, got %v", actionKinds(d))
		}
	})

	t.Run("a demoted recreate-policy row waits out a frozen pause", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].Phase = types.InstancePhasePending
		in.ObservedState.InstanceStatuses[0].RunningRevision = "rev-a"
		plan := minimalPlan()
		plan.Paused = true
		plan.PauseFreeze = true
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if !kindsEqual(actionKinds(d), []workload.ActionKind{workload.ActionCreate}) {
			t.Errorf("frozen decision = %v, want [Create] alone: no repair starts and nothing is left to demote", actionKinds(d))
		}
	})

	t.Run("a Pending row that never ran a revision stays with Create", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].Phase = types.InstancePhasePending
		plan := minimalPlan()
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if findAction(d, workload.ActionRestart) != nil {
			t.Errorf("a row with no running revision is a first materialization, got %v", actionKinds(d))
		}
		if findAction(d, workload.ActionCreate) == nil {
			t.Errorf("Create must be planned to materialize it, got %v", actionKinds(d))
		}
	})

	t.Run("a terminal pod backs nothing, so a pause writes the row Pending and names the pod", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		plan.Paused = true
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0-default-0", Namespace: "prod"}}
		pod.Status.Phase = corev1.PodFailed
		pod.Status.Reason = "OutOfcpu"
		d := planOrFail(t, in, plan, planSnapshot(in, map[int32][]*corev1.Pod{0: {pod}}))
		reason := ""
		for _, action := range d.Actions {
			for _, selection := range action.Demotions {
				if selection.Index == 0 {
					reason = selection.Reason
				}
			}
		}
		if reason == "" {
			t.Fatalf("paused decision = %v, want the row whose only pod is terminal written Pending", actionKinds(d))
		}
		if want := "llama-70b-engine-0-default-0 (Failed/OutOfcpu)"; !strings.Contains(reason, want) {
			t.Errorf("reason = %q, want it to name %s", reason, want)
		}
	})

	t.Run("live pods veto the demotion", func(t *testing.T) {
		in := unbacked(t)
		plan := minimalPlan()
		plan.Paused = true
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0-default-0", Namespace: "prod"}}
		d := planOrFail(t, in, plan, planSnapshot(in, map[int32][]*corev1.Pod{0: {pod}}))
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("an Instance with live pods must not be demoted, got %v", actionKinds(d))
		}
	})

	t.Run("an in-flight Operation keeps ownership", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].Operation = &types.InstanceOperation{
			ID: "u-1", Type: types.InstanceOperationUpdate, Step: "Surge",
		}
		plan := minimalPlan()
		plan.Paused = true
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("an Instance with an Operation must not be demoted, got %v", actionKinds(d))
		}
	})

	t.Run("non-Ready phases are never touched", func(t *testing.T) {
		in := unbacked(t)
		in.ObservedState.InstanceStatuses[0].Phase = types.InstancePhasePending
		plan := minimalPlan()
		plan.Paused = true
		d := planOrFail(t, in, plan, planSnapshot(in, nil))
		if findAction(d, workload.ActionDemote) != nil {
			t.Errorf("only Ready demotes, got %v", actionKinds(d))
		}
	})
}

// Cells: instance/Update/Drain/spec.pauseTrue/before, instance/Create/CreatePods/spec.pauseTrue/before, instance/Ready/spec.pauseTrue/before, instance/Ready/spec.unpause/before
func TestPlan_Paused_AdvancesInFlightAttemptsOnly(t *testing.T) {
	build := func(t *testing.T) (types.ReconcileInput, types.ComponentPlan) {
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			// Recreate in flight: the old pods are gone and the new ones
			// are not created yet.
			{Index: 0, Incarnation: 2, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev",
				Operation: &types.InstanceOperation{
					ID: "update-0", Type: types.InstanceOperationUpdate, Step: "Drain",
					TargetRevision: updateTarget().Name,
				}},
			// Off-target but idle: a fresh start.
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			// Create committed to this target: the set is half materialized.
			{Index: 2, Incarnation: 1, Phase: types.InstancePhaseCreating,
				Operation: &types.InstanceOperation{
					ID: "create-2", Type: types.InstanceOperationCreate, Step: "CreatePods",
					TargetRevision: updateTarget().Name,
				}},
		}
		plan := minimalPlan()
		plan.Replicas = 3
		plan.Instances = append(plan.Instances,
			types.InstancePlan{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			types.InstancePlan{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		)
		return in, plan
	}
	// Index 1 is backed, so the truth pass has nothing to correct and the
	// decision is exactly the lifecycle selection under test.
	pods := func(in types.ReconcileInput) map[int32][]*corev1.Pod {
		return map[int32][]*corev1.Pod{1: {enginePod(in.Key.OwnerName, in.Key.Namespace, 1)}}
	}

	t.Run("paused selects the open attempts only", func(t *testing.T) {
		in, plan := build(t)
		plan.Paused = true
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		if !kindsEqual(actionKinds(d), []workload.ActionKind{workload.ActionUpdate, workload.ActionCreate}) {
			t.Fatalf("paused decision = %v, want [Update Create]", actionKinds(d))
		}
		ua := findAction(d, workload.ActionUpdate)
		if len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 0 {
			t.Errorf("update selection = %+v, want the in-flight index 0 only", ua.Update.Items)
		}
		if ua.Update.Items[0].StartingFresh {
			t.Errorf("a paused selection must never start fresh: %+v", ua.Update.Items[0])
		}
		if d.Escalate {
			t.Errorf("paused decision must suspend escalation")
		}
	})

	t.Run("no committed create still plans the Create pass", func(t *testing.T) {
		// Execute narrows the paused pass to the committed creates it
		// finishes, none here; the pass still runs, for the names a lost
		// node holds.
		in, plan := build(t)
		plan.Paused = true
		in.ObservedState.InstanceStatuses = in.ObservedState.InstanceStatuses[:2]
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		if findAction(d, workload.ActionCreate) == nil {
			t.Errorf("paused decision with nothing committed must still plan Create, got %v", actionKinds(d))
		}
	})

	t.Run("unpause restores the fresh start", func(t *testing.T) {
		in, plan := build(t)
		// Index 1 serves, so its fresh start is listed in plan order behind
		// the continuation rather than first as a start out of rotation.
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, map[int32][]*corev1.Pod{1: {servingEnginePod(1)}}))
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil || len(ua.Update.Items) != 2 {
			t.Fatalf("unpaused update selection = %+v, want both indices", ua)
		}
		if !ua.Update.Items[1].StartingFresh {
			t.Errorf("index 1 = %+v, want a fresh start once the pause is cleared", ua.Update.Items[1])
		}
	})
}

// The planner lists fresh starts for the executor to check against the pause.
//
// Cells: instance/Ready/spec.pauseTrue/before
func TestPlan_Paused_ListsAFreshStartForThePauseGate(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 2, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev",
			Operation: &types.InstanceOperation{
				ID: "update-0", Type: types.InstanceOperationUpdate, Step: "Drain",
				TargetRevision: updateTarget().Name,
			}},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
	}
	asked := 0
	in.PauseGate = func() bool {
		asked++
		return false
	}
	plan := minimalPlan()
	plan.Replicas = 2
	plan.Paused = true
	plan.Instances = append(plan.Instances, types.InstancePlan{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})

	d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, map[int32][]*corev1.Pod{1: {servingEnginePod(1)}}))

	ua := findAction(d, workload.ActionUpdate)
	if ua == nil || len(ua.Update.Items) != 2 {
		t.Fatalf("paused update selection = %+v, want the open attempt and the fresh start", ua)
	}
	if ua.Update.Items[0].Instance.Index != 0 || ua.Update.Items[0].StartingFresh {
		t.Errorf("item 0 = %+v, want the open attempt on index 0", ua.Update.Items[0])
	}
	if ua.Update.Items[1].Instance.Index != 1 || !ua.Update.Items[1].StartingFresh {
		t.Errorf("item 1 = %+v, want the fresh start on index 1 listed for the pause gate", ua.Update.Items[1])
	}
	if ua.Update.StandingHold != nil || d.StandingHold != nil {
		t.Errorf("a paused selection reports no standing hold, got %+v / %+v", ua.Update.StandingHold, d.StandingHold)
	}
	if asked != 0 {
		t.Errorf("the plan asked the pause gate %d times; the update pass asks it, per start", asked)
	}
}

// TestPlan_Paused_ReDrivesAFailedUpdateContinuation: a paused Component
// whose only Update row is Failed with the operation preserved — the
// deadline backstop's stamp on a multi-pod roll — is still selected, and
// selected as a continuation. The claim decides, not the owner: nobody
// may advance a Failed row, but the operation it carries is an Update
// half-done, and a pause parks new work rather than leaving a roll
// wedged until the unpause.
//
// Cells: instance/Failed/spec.pauseTrue/before
func TestPlan_Paused_ReDrivesAFailedUpdateContinuation(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
			Operation: &types.InstanceOperation{
				ID: "update-0", Type: types.InstanceOperationUpdate, Step: "Drain",
				TargetRevision: updateTarget().Name,
			}},
	}
	plan := minimalPlan()
	plan.Paused = true
	d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil || len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 0 {
		t.Fatalf("paused decision = %v, want the Failed row's Update continuation selected", actionKinds(d))
	}
	if ua.Update.Items[0].StartingFresh {
		t.Errorf("a Failed row with a preserved Update is a continuation, got %+v", ua.Update.Items[0])
	}
}

// TestPlan_PauseFreeze_ReDrivesAFailedUpdateContinuation: a frozen pause
// deepens the hold onto the restart pass and nothing else, so a Failed
// row whose preserved operation is an Update is still selected as a
// continuation under it, exactly as under the default pause.
//
// Cells: instance/Failed/Drain/spec.pauseFreeze/before
func TestPlan_PauseFreeze_ReDrivesAFailedUpdateContinuation(t *testing.T) {
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 2, Phase: types.InstancePhaseFailed, RunningRevision: "prior-rev",
			Operation: &types.InstanceOperation{
				ID: "update-0", Type: types.InstanceOperationUpdate, Step: "Drain",
				TargetRevision: updateTarget().Name,
			}},
	}
	plan := minimalPlan()
	plan.Paused = true
	plan.PauseFreeze = true
	d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil || len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 0 {
		t.Fatalf("frozen decision = %v, want the Failed row's Update continuation selected", actionKinds(d))
	}
	if ua.Update.Items[0].StartingFresh {
		t.Errorf("a Failed row with a preserved Update is a continuation, got %+v", ua.Update.Items[0])
	}
}

// TestPlan_PauseFreeze_AdvancesOpenRepairOnly: a frozen pause suspends
// the repair pass — a fresh pod-loss trigger is not selected — but a
// repair already under way is still driven, so the pods it deleted are
// recreated instead of staying missing for the length of the hold. A
// standard pause keeps starting repairs.
//
// Cells: instance/Restart/Drain/spec.pauseFreeze/before, instance/Restart/Drain/spec.pauseTrue/before, instance/Ready/spec.pauseFreeze/before
func TestPlan_PauseFreeze_AdvancesOpenRepairOnly(t *testing.T) {
	build := func(t *testing.T) (types.ReconcileInput, types.ComponentPlan) {
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			{Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting,
				Operation: &types.InstanceOperation{
					ID: "restart-0", Type: types.InstanceOperationRestart, Step: "Drain",
				}},
			// Ready with no pods: a fresh pod-loss repair trigger.
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady},
		}
		plan := minimalPlan()
		plan.Replicas = 2
		plan.RestartPolicy = types.RestartPolicyRecreateInstance
		plan.Paused = true
		plan.Instances = append(plan.Instances,
			types.InstancePlan{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		)
		return in, plan
	}

	t.Run("frozen pause drives the open repair only", func(t *testing.T) {
		in, plan := build(t)
		plan.PauseFreeze = true
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		ra := findAction(d, workload.ActionRestart)
		if ra == nil || len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 0 {
			t.Fatalf("frozen restart selection = %+v, want the open repair on index 0 only", ra)
		}
	})

	t.Run("frozen pause with nothing open plans no repair", func(t *testing.T) {
		in, plan := build(t)
		plan.PauseFreeze = true
		in.ObservedState.InstanceStatuses = in.ObservedState.InstanceStatuses[1:]
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		if findAction(d, workload.ActionRestart) != nil {
			t.Errorf("frozen decision must not start a repair, got %v", actionKinds(d))
		}
	})

	t.Run("standard pause keeps repairing", func(t *testing.T) {
		in, plan := build(t)
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, nil))
		ra := findAction(d, workload.ActionRestart)
		if ra == nil || len(ra.Restarts) != 2 {
			t.Fatalf("paused restart selection = %+v, want both the open repair and the fresh one", ra)
		}
	})
}

// TestPlan_PauseFreeze_AdvancesTheOpenRollOnly: a freeze suspends repair
// on top of what a standard pause withholds, but neither withholds a
// step already under way. A recreate mid-gap and an in-place patch
// mid-flight are both still selected as continuations — never as fresh
// starts — and clearing the pause adds the fresh start back without
// disturbing either of them.
//
// Cells: instance/Update/Drain/spec.pauseFreeze/before, instance/Update/InPlace/spec.pauseFreeze/before, instance/Update/Drain/spec.unpause/before
func TestPlan_PauseFreeze_AdvancesTheOpenRollOnly(t *testing.T) {
	build := func(t *testing.T) (types.ReconcileInput, types.ComponentPlan) {
		t.Helper()
		now := time.Now()
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			rollInFlight(0, "Drain", 2, now.Add(30*time.Minute)),
			rollInFlight(1, "InPlace", 1, now.Add(30*time.Minute)),
			// Off-target with no attempt open: the fresh start a pause
			// of either kind withholds.
			{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		}
		plan := minimalPlan()
		plan.Replicas = 3
		plan.Instances = append(plan.Instances,
			types.InstancePlan{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			types.InstancePlan{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		)
		return in, plan
	}
	// Index 2 is backed, so the truth pass has nothing to correct and the
	// decision is exactly the lifecycle selection under test.
	pods := func(in types.ReconcileInput) map[int32][]*corev1.Pod {
		return map[int32][]*corev1.Pod{2: {enginePod(in.Key.OwnerName, in.Key.Namespace, 2)}}
	}

	openIndices := func(t *testing.T, d workload.Decision) []int32 {
		t.Helper()
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil {
			t.Fatalf("no Update action selected; got %v", actionKinds(d))
		}
		var out []int32
		for _, item := range ua.Update.Items {
			out = append(out, item.Instance.Index)
		}
		return out
	}

	t.Run("frozen pause drives both open rolls and starts nothing", func(t *testing.T) {
		in, plan := build(t)
		plan.Paused, plan.PauseFreeze = true, true
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		got := openIndices(t, d)
		if len(got) != 2 || got[0] != 0 || got[1] != 1 {
			t.Fatalf("frozen update selection = %v, want the two open rolls [0 1]", got)
		}
		for _, item := range findAction(d, workload.ActionUpdate).Update.Items {
			if item.StartingFresh {
				t.Errorf("index %d = %+v, want a continuation under a freeze", item.Instance.Index, item)
			}
		}
		if d.Escalate {
			t.Errorf("a frozen decision must suspend escalation")
		}
	})

	t.Run("unpause adds the fresh start and leaves the open rolls alone", func(t *testing.T) {
		in, plan := build(t)
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		got := openIndices(t, d)
		if len(got) != 3 {
			t.Fatalf("unpaused update selection = %v, want all three indices", got)
		}
		for _, item := range findAction(d, workload.ActionUpdate).Update.Items {
			fresh := item.Instance.Index == 2
			if item.StartingFresh != fresh {
				t.Errorf("index %d StartingFresh = %v, want %v (the unpause restamps no open roll)",
					item.Instance.Index, item.StartingFresh, fresh)
			}
		}
	})
}

// TestPlan_PauseFreeze_AdvancesTheOpenDrain: a drain step is past the
// point where a hold is free — the source is already out of rotation and
// the replacement is the Instance's only capacity — so neither a standard
// pause nor a freeze withholds it. It is selected as a continuation, and
// clearing the pause adds back the fresh start it was withholding without
// disturbing the drain.
//
// Cells: instance/Update/SurgeDrain/spec.pauseFreeze/before, instance/Update/SurgeDrain/spec.unpause/before
func TestPlan_PauseFreeze_AdvancesTheOpenDrain(t *testing.T) {
	build := func(t *testing.T) (types.ReconcileInput, types.ComponentPlan) {
		t.Helper()
		now := time.Now()
		in := minimalInput(t)
		forbidMutations(t, &in)
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			rollInFlight(0, types.UpdateStepSurgeDrain, 1, now.Add(30*time.Minute)),
			// Off-target with no attempt open: the fresh start a pause of
			// either kind withholds.
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
		}
		plan := minimalPlan()
		plan.Replicas = 2
		plan.Instances = append(plan.Instances,
			types.InstancePlan{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
		return in, plan
	}
	pods := func(in types.ReconcileInput) map[int32][]*corev1.Pod {
		return map[int32][]*corev1.Pod{1: {enginePod(in.Key.OwnerName, in.Key.Namespace, 1)}}
	}
	openIndices := func(t *testing.T, d workload.Decision) []int32 {
		t.Helper()
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil {
			t.Fatalf("no Update action selected; got %v", actionKinds(d))
		}
		var out []int32
		for _, item := range ua.Update.Items {
			out = append(out, item.Instance.Index)
		}
		return out
	}

	t.Run("frozen pause drives the open drain and starts nothing", func(t *testing.T) {
		in, plan := build(t)
		plan.Paused, plan.PauseFreeze = true, true
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		got := openIndices(t, d)
		if len(got) != 1 || got[0] != 0 {
			t.Fatalf("frozen update selection = %v, want the open drain [0]", got)
		}
		if findAction(d, workload.ActionUpdate).Update.Items[0].StartingFresh {
			t.Errorf("the open drain was restamped as a fresh attempt under a freeze")
		}
		if d.Escalate {
			t.Errorf("a frozen decision must suspend escalation")
		}
	})

	t.Run("unpause adds the fresh start and leaves the drain alone", func(t *testing.T) {
		in, plan := build(t)
		d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods(in)))
		got := openIndices(t, d)
		if len(got) != 2 {
			t.Fatalf("unpaused update selection = %v, want both indices", got)
		}
		for _, item := range findAction(d, workload.ActionUpdate).Update.Items {
			fresh := item.Instance.Index == 1
			if item.StartingFresh != fresh {
				t.Errorf("index %d StartingFresh = %v, want %v (the unpause restamps no open roll)",
					item.Instance.Index, item.StartingFresh, fresh)
			}
		}
	})
}

// offTargetRepairPlan is the two-Instance plan the yield tests run:
// single-pod Instances, or a leader+worker gang when gang is set.
func offTargetRepairPlan(gang bool, strategy types.UpdateStrategyType) types.ComponentPlan {
	runners := []types.RunnerPlan{{Name: "default", Size: 1}}
	if gang {
		runners = []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	}
	return types.ComponentPlan{
		Component:      types.ComponentEngine,
		Replicas:       2,
		RestartPolicy:  types.RestartPolicyRecreateInstance,
		UpdateStrategy: types.UpdateStrategy{Type: strategy},
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: runners},
			{Index: 1, Incarnation: 1, Runners: runners},
		},
	}
}

// TestPlan_Restart_YieldsARowOffTheTargetToTheUpdatePass pins the
// ownership rule between the two passes: an Instance whose running
// revision is not the roll target belongs to the update pass, whatever
// evidence the restart trigger holds against it — a crash loop, a lost
// pod or a lost gang member — because the roll replaces the pod set at
// the target and a repair would rebuild a revision the Component does not want. The
// same evidence on a row that still runs the target opens the repair.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-crashloop-restart, instance/Ready/spec.revision/boundary@T-ready-restart, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/pod.deleted[source]/boundary@T-ready-restart
func TestPlan_Restart_YieldsARowOffTheTargetToTheUpdatePass(t *testing.T) {
	target := updateTarget()
	cases := []struct {
		name string
		gang bool
		// pods of the row under test, stamped with the revision it runs
		pods func(running string) []*corev1.Pod
	}{
		{name: "crash loop", pods: func(running string) []*corev1.Pod {
			return []*corev1.Pod{podOnRevision(wedgedEnginePod(1), running)}
		}},
		{name: "pod lost", pods: func(string) []*corev1.Pod { return nil }},
		{name: "gang member lost", gang: true, pods: func(running string) []*corev1.Pod {
			leader := podOnRevision(enginePod("llama-70b", "prod", 1), running)
			leader.Labels[query.LabelRunner] = "leader"
			return []*corev1.Pod{leader}
		}},
	}
	for _, tc := range cases {
		for _, onTarget := range []bool{false, true} {
			name := tc.name + " off the target"
			if onTarget {
				name = tc.name + " on the target"
			}
			t.Run(name, func(t *testing.T) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.StuckPodGrace = time.Minute
				running := crashLoopRepairRevision
				if onTarget {
					running = target.Name
				}
				// The Component's promoted revision is the one the row under
				// test runs; the crash-loop evidence is scoped to it.
				in.ObservedState.CurrentRevision = running
				in.ObservedState.InstanceStatuses = []types.InstanceStatus{
					{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: target.Name},
					{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: running},
				}
				plan := offTargetRepairPlan(tc.gang, types.UpdateStrategyRecreatePod)
				healthy := []*corev1.Pod{podOnRevision(enginePod("llama-70b", "prod", 0), target.Name)}
				if tc.gang {
					in.ObservedState.InstanceStatuses[0].PodCount = 2
					in.ObservedState.InstanceStatuses[1].PodCount = 2
					healthy[0].Labels[query.LabelRunner] = "leader"
					worker := podOnRevision(enginePod("llama-70b", "prod", 0), target.Name)
					worker.Name += "-worker"
					worker.Labels[query.LabelRunner] = "worker"
					healthy = append(healthy, worker)
				}
				pods := map[int32][]*corev1.Pod{0: healthy, 1: tc.pods(running)}
				d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))

				ra := findAction(d, workload.ActionRestart)
				ua := findAction(d, workload.ActionUpdate)
				if onTarget {
					if ra == nil || len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 1 {
						t.Fatalf("a row on the target is repaired; restart action = %+v (actions %v)", ra, actionKinds(d))
					}
					if ua != nil {
						t.Fatalf("nothing is off the target, so no update is selected; got %+v", ua.Update.Items)
					}
					return
				}
				if ra != nil {
					t.Fatalf("a row off the target is never repaired; restart selection = %+v", ra.Restarts)
				}
				if ua == nil || len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 1 || !ua.Update.Items[0].StartingFresh {
					t.Fatalf("the update pass must start on the off-target row; update action = %+v (actions %v)", ua, actionKinds(d))
				}
			})
		}
	}
}

// TestPlan_Restart_OpenRepairIsDrivenWhateverTheTarget: a Restart
// already in flight is driven to completion even though the target has
// moved on; the roll starts once the repair ends. Only a repair that has
// not opened yields.
//
// Cells: instance/Ready/spec.revision/after@T-ready-crashloop-restart, instance/Ready/spec.revision/after@T-ready-restart, instance/Restart/Drain/spec.revision/before
func TestPlan_Restart_OpenRepairIsDrivenWhateverTheTarget(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
		Index: 0, Incarnation: 2, Phase: types.InstancePhaseRestarting, RunningRevision: crashLoopRepairRevision,
		Operation: &types.InstanceOperation{ID: "restart-0", Type: types.InstanceOperationRestart, Step: types.RestartStepDrain},
	}}
	plan := minimalPlan()
	plan.RestartPolicy = types.RestartPolicyRecreateInstance

	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, nil))
	ra := findAction(d, workload.ActionRestart)
	if ra == nil || len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 0 {
		t.Fatalf("an open repair must keep advancing; actions = %v", actionKinds(d))
	}
	if ua := findAction(d, workload.ActionUpdate); ua != nil {
		t.Fatalf("the roll waits for the open repair; update action = %+v", ua.Update.Items)
	}
}

// TestPlan_Restart_DemotedRowOffTarget: a row demoted for losing every
// pod keeps the revision it ran. Off the target with no pod left it is
// the Create pass's, which materializes it at the target; one that holds
// survivors again is still rebuilt by the repair at the revision it
// records, because no update trigger reads a Pending row.
//
// Cells: instance/Pending/spec.revision/before, instance/Pending/spec.unpause/boundary@T-pending-create, instance/Pending/spec.unpause/boundary@T-pending-restart
func TestPlan_Restart_DemotedRowOffTarget(t *testing.T) {
	target := updateTarget()
	build := func(t *testing.T, gang bool) (types.ReconcileInput, types.ComponentPlan) {
		in := minimalInput(t)
		forbidMutations(t, &in)
		podCount := int32(1)
		if gang {
			podCount = 2
		}
		in.ObservedState.InstanceStatuses = []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: podCount, RunningRevision: target.Name},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhasePending, PodCount: podCount, RunningRevision: crashLoopRepairRevision},
		}
		return in, offTargetRepairPlan(gang, types.UpdateStrategyRecreatePod)
	}

	t.Run("no pod left is materialized by Create at the target", func(t *testing.T) {
		in, plan := build(t, false)
		d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {podOnRevision(enginePod("llama-70b", "prod", 0), target.Name)}}))
		if ra := findAction(d, workload.ActionRestart); ra != nil {
			t.Fatalf("a demoted row off the target with no pod is not repaired; restart selection = %+v", ra.Restarts)
		}
		if findAction(d, workload.ActionCreate) == nil {
			t.Fatalf("the Create pass must be planned to materialize the row; actions = %v", actionKinds(d))
		}
	})

	t.Run("a survivor keeps the gang with the repair", func(t *testing.T) {
		in, plan := build(t, true)
		leader := podOnRevision(enginePod("llama-70b", "prod", 0), target.Name)
		leader.Labels[query.LabelRunner] = "leader"
		worker := podOnRevision(enginePod("llama-70b", "prod", 0), target.Name)
		worker.Name += "-worker"
		worker.Labels[query.LabelRunner] = "worker"
		survivor := enginePod("llama-70b", "prod", 1)
		survivor.Labels[query.LabelRunner] = "leader"
		d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {leader, worker}, 1: {survivor}}))
		ra := findAction(d, workload.ActionRestart)
		if ra == nil || len(ra.Restarts) != 1 || ra.Restarts[0].Instance.Index != 1 {
			t.Fatalf("a demoted gang holding a survivor is rebuilt by the repair; actions = %v", actionKinds(d))
		}
	})
}

// A Ready instance qualifies when its pods show that it serves nothing under any strategy.
// A pod that is still starting keeps the group capacity check.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge
func TestPlan_Update_CoordGateExempt_ReadyRowServingNothing(t *testing.T) {
	target := updateTarget()
	notReady := enginePod("llama-70b", "prod", 0)
	notReady.Status.Phase = corev1.PodRunning
	notReady.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	cases := []struct {
		name     string
		strategy types.UpdateStrategyType
		pods     []*corev1.Pod
		exempt   bool
	}{
		{name: "crash loop, recreate", strategy: types.UpdateStrategyRecreatePod, pods: []*corev1.Pod{wedgedEnginePod(0)}, exempt: true},
		{name: "crash loop, in-place", strategy: types.UpdateStrategyInPlaceIfPossible, pods: []*corev1.Pod{wedgedEnginePod(0)}, exempt: true},
		{name: "crash loop, surge", strategy: types.UpdateStrategySurgeThenDrain, pods: []*corev1.Pod{wedgedEnginePod(0)}, exempt: true},
		{name: "serving pod, recreate", strategy: types.UpdateStrategyRecreatePod, pods: []*corev1.Pod{servingEnginePod(0)}, exempt: false},
		{name: "running not ready, recreate", strategy: types.UpdateStrategyRecreatePod, pods: []*corev1.Pod{notReady}, exempt: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: crashLoopRepairRevision},
			}
			plan := minimalPlan()
			plan.UpdateStrategy = types.UpdateStrategy{Type: tc.strategy}
			// The running revision's template differs from the desired one by
			// its image alone, the diff an in-place strategy keeps in place.
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
				map[int32][]*corev1.Pod{0: tc.pods}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the off-target row must be a fresh update start; actions = %v", actionKinds(d))
			}
			if got := ua.Update.Items[0].CoordGateExempt; got != tc.exempt {
				t.Fatalf("CoordGateExempt = %v, want %v", got, tc.exempt)
			}
		})
	}
}

// TestPlan_Update_DarkInstancesListedFirst: the update selection lists
// the fresh starts that replace an Instance serving nothing — a Ready
// row whose pod set is provably out of service, a Failed row with no
// serving pod — ahead of the starts that take a serving Instance
// offline, each group in plan order, under a surge and a drain-first
// strategy alike; a continuation keeps its place among the rest. The
// budget the executor spends in that order restores the dark Instances
// before it touches a serving one.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate
func TestPlan_Update_DarkInstancesListedFirst(t *testing.T) {
	target := updateTarget()
	for _, strategy := range []types.UpdateStrategyType{types.UpdateStrategySurgeThenDrain, types.UpdateStrategyRecreatePod} {
		t.Run(string(strategy), func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, PodCount: 1, RunningRevision: crashLoopRepairRevision},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
				{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: crashLoopRepairRevision},
				{Index: 4, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       5,
				UpdateStrategy: types.UpdateStrategy{Type: strategy},
			}
			for idx := int32(0); idx < 5; idx++ {
				plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
			}
			pods := map[int32][]*corev1.Pod{
				0: {servingEnginePod(0)}, 1: {servingEnginePod(1)}, 2: {servingEnginePod(2)}, 3: {wedgedEnginePod(3)},
			}
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("expected an Update action, got %v", actionKinds(d))
			}
			want := []int32{3, 4, 0, 1, 2}
			var got []int32
			for _, item := range ua.Update.Items {
				got = append(got, item.Instance.Index)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("update items = %v, want %v: the dark Instances first, then plan order", got, want)
			}
			for _, item := range ua.Update.Items {
				dark := item.Instance.Index == 3 || item.Instance.Index == 4
				if item.ReplacesUnservingPodSet != dark {
					t.Errorf("instance %d: ReplacesUnservingPodSet = %v, want %v", item.Instance.Index, item.ReplacesUnservingPodSet, dark)
				}
			}
		})
	}
}

// TestPlan_Update_DarkGangIsReadOnItsLeader: a gang serves through its
// leader, so the preference for an Instance that serves nothing reads the
// gang's routed member. Two leader+worker gangs on the running revision
// under RecreatePod: a gang whose leader is parked in CrashLoopBackOff
// beside a Ready worker is dark and listed first; a gang whose worker is
// parked beside a serving leader still serves and keeps its place in plan
// order. Either gang is already out of the coordination gate's serving
// count, so both starts skip the gate consult.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate
func TestPlan_Update_DarkGangIsReadOnItsLeader(t *testing.T) {
	target := updateTarget()
	gangPod := func(idx int32, runner string, parked bool) *corev1.Pod {
		pod := servingEnginePod(idx)
		if parked {
			pod = wedgedEnginePod(idx)
		}
		pod.Name += "-" + runner
		pod.Labels[query.LabelRunner] = runner
		return pod
	}
	for _, tc := range []struct {
		name   string
		parked string
		dark   bool
	}{
		{name: "leader parked beside a Ready worker", parked: "leader", dark: true},
		{name: "worker parked beside a serving leader", parked: "worker", dark: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 2, ServingPodCount: 2, RunningRevision: crashLoopRepairRevision},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 2, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       2,
				UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod},
			}
			for idx := int32(0); idx < 2; idx++ {
				plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1,
					Runners: []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}})
			}
			pods := map[int32][]*corev1.Pod{
				0: {gangPod(0, "leader", false), gangPod(0, "worker", false)},
				1: {gangPod(1, "leader", tc.parked == "leader"), gangPod(1, "worker", tc.parked == "worker")},
			}
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 2 {
				t.Fatalf("expected both gangs selected for the update, got %v", actionKinds(d))
			}
			want := []int32{0, 1}
			if tc.dark {
				want = []int32{1, 0}
			}
			var got []int32
			for _, item := range ua.Update.Items {
				got = append(got, item.Instance.Index)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("update items = %v, want %v", got, want)
			}
			for _, item := range ua.Update.Items {
				dark := tc.dark && item.Instance.Index == 1
				exempt := item.Instance.Index == 1
				if item.ReplacesUnservingPodSet != dark || item.CoordGateExempt != exempt {
					t.Errorf("instance %d: ReplacesUnservingPodSet = %v, CoordGateExempt = %v, want %v and %v",
						item.Instance.Index, item.ReplacesUnservingPodSet, item.CoordGateExempt, dark, exempt)
				}
			}
		})
	}
}

// TestPlan_Update_CoordGateExempt_GangWithParkedMember: the coordination
// gate counts a gang as serving only when every member is, so a gang with
// a member parked in a terminal waiting reason is already inside the
// gate's unavailability whichever member it is. A fresh drain-first start
// on such a gang takes nothing further out of the gate's count and skips
// the consult, and so does a surge start, whose replacement serves in
// place of a gang that serves nothing; the start keeps its place in plan
// order when the leader still serves, because the per-Component budget
// still pays for the leader leaving rotation. A gang whose member is
// merely not yet Ready and a gang fully in rotation keep the consult.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge
func TestPlan_Update_CoordGateExempt_GangWithParkedMember(t *testing.T) {
	target := updateTarget()
	member := func(pod *corev1.Pod, runner string) *corev1.Pod {
		pod.Name += "-" + runner
		pod.Labels[query.LabelRunner] = runner
		return pod
	}
	bootingWorker := func() *corev1.Pod {
		pod := enginePod("llama-70b", "prod", 0)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: constants.MainContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		return member(pod, "worker")
	}
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
		pods     []*corev1.Pod
		serving  int32
		exempt   bool
		dark     bool
	}{
		{name: "worker parked beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(wedgedEnginePod(0), "worker")}, serving: 1, exempt: true},
		{name: "worker parked beside a serving leader, in-place", strategy: types.UpdateStrategyInPlaceIfPossible,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(wedgedEnginePod(0), "worker")}, serving: 1, exempt: true},
		{name: "worker parked beside a serving leader, surge", strategy: types.UpdateStrategySurgeThenDrain,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(wedgedEnginePod(0), "worker")}, serving: 1, exempt: true},
		{name: "leader parked beside a serving worker, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(wedgedEnginePod(0), "leader"), member(servingEnginePod(0), "worker")}, serving: 1, exempt: true, dark: true},
		{name: "worker booting beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), bootingWorker()}, serving: 1, exempt: false},
		{name: "both members serving, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(servingEnginePod(0), "worker")}, serving: 2, exempt: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 2, ServingPodCount: tc.serving, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
				Instances: []types.InstancePlan{{Index: 0, Incarnation: 1,
					Runners: []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}},
			}
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: tc.pods}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the off-target gang must be a fresh update start; actions = %v", actionKinds(d))
			}
			item := ua.Update.Items[0]
			if item.CoordGateExempt != tc.exempt || item.ReplacesUnservingPodSet != tc.dark {
				t.Fatalf("CoordGateExempt = %v, ReplacesUnservingPodSet = %v, want %v and %v", item.CoordGateExempt, item.ReplacesUnservingPodSet, tc.exempt, tc.dark)
			}
		})
	}
}

// TestPlan_Update_CoordGateExempt_GangShortOfMember: the coordination
// gate counts a gang as serving only when every member is, so a gang
// whose member is gone, being deleted or in a terminal phase is already
// inside the gate's unavailability whichever member it is, and a fresh
// start on it takes nothing further out of the count: it skips the
// consult under every strategy and pays no unavailability budget for
// itself; a surge replaces a gang that serves nothing until its set is
// whole again, and a gate that holds its side for a peer would otherwise
// leave it short for the whole hold. A gang whose member is merely
// booting keeps the consult. A gang whose leader is gone serves nothing
// and is dark as well.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/pod.deleted[source]/boundary@T-ready-inplace, instance/Ready/pod.deleted[source]/boundary@T-ready-surge
func TestPlan_Update_CoordGateExempt_GangShortOfMember(t *testing.T) {
	target := updateTarget()
	member := func(pod *corev1.Pod, runner string) *corev1.Pod {
		pod.Name += "-" + runner
		pod.Labels[query.LabelRunner] = runner
		return pod
	}
	terminating := func(pod *corev1.Pod) *corev1.Pod {
		ts := metav1.NewTime(time.Now())
		pod.DeletionTimestamp = &ts
		pod.Finalizers = []string{"test.example.com/kubelet"}
		return pod
	}
	bootingWorker := func() *corev1.Pod {
		pod := enginePod("llama-70b", "prod", 0)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: constants.MainContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		return member(pod, "worker")
	}
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
		pods     []*corev1.Pod
		serving  int32
		exempt   bool
		dark     bool
	}{
		{name: "only a worker from another revision remains", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{
				podOnRevision(member(servingEnginePod(0), "leader"), crashLoopRepairRevision),
				podOnRevision(bootingWorker(), target.Name),
			}, serving: 1, exempt: true},
		{name: "one new leader without its worker", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{podOnRevision(member(servingEnginePod(0), "leader"), target.Name)}, serving: 1, exempt: true},
		{name: "a full gang serves on the new version", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{podOnRevision(member(servingEnginePod(0), "leader"), target.Name),
				podOnRevision(member(servingEnginePod(0), "worker"), target.Name)}, serving: 2},
		{name: "worker gone beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader")}, serving: 1, exempt: true},
		{name: "worker gone beside a serving leader, in-place", strategy: types.UpdateStrategyInPlaceIfPossible,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader")}, serving: 1, exempt: true},
		{name: "worker gone beside a serving leader, surge", strategy: types.UpdateStrategySurgeThenDrain,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader")}, serving: 1, exempt: true},
		{name: "worker being deleted beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), terminating(member(servingEnginePod(0), "worker"))}, serving: 1, exempt: true},
		{name: "leader gone beside a serving worker, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "worker")}, serving: 1, exempt: true, dark: true},
		{name: "worker booting beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), bootingWorker()}, serving: 1, exempt: false},
		{name: "both members serving, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(servingEnginePod(0), "worker")}, serving: 2, exempt: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: int32(len(tc.pods)), ServingPodCount: tc.serving, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
				Instances: []types.InstancePlan{{Index: 0, Incarnation: 1,
					Runners: []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}},
			}
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: tc.pods}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the off-target gang must be a fresh update start; actions = %v", actionKinds(d))
			}
			item := ua.Update.Items[0]
			if item.CoordGateExempt != tc.exempt || item.ReplacesUnservingPodSet != tc.dark {
				t.Fatalf("CoordGateExempt = %v, ReplacesUnservingPodSet = %v, want %v and %v", item.CoordGateExempt, item.ReplacesUnservingPodSet, tc.exempt, tc.dark)
			}
		})
	}
}

// TestPlan_Update_CoordGateExempt_ReadyRowWithNoPodLeft: a fresh update
// start on a Ready single-pod row with no pod left that could serve, the
// pod gone, on its way out or in a terminal phase, replaces an Instance
// the serving count already leaves out, so under a drain-first strategy
// it skips the coordination gate consult and is listed out of rotation,
// ahead of the starts on Instances that still serve, as a gang short of
// a member is. A row whose only pod serves keeps the consult, and so does
// a surge start on a row with no pod left: the status publication writes
// such a row Pending and the Create pass rebuilds it with no gate asked,
// so the surge has no source to keep beside its replacement.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/pod.deleted[source]/boundary@T-ready-surge
func TestPlan_Update_CoordGateExempt_ReadyRowWithNoPodLeft(t *testing.T) {
	target := updateTarget()
	terminating := func(pod *corev1.Pod) *corev1.Pod {
		ts := metav1.NewTime(time.Now())
		pod.DeletionTimestamp = &ts
		pod.Finalizers = []string{"test.example.com/kubelet"}
		return pod
	}
	terminal := func(pod *corev1.Pod) *corev1.Pod {
		pod.Status.Phase = corev1.PodFailed
		return pod
	}
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
		pods     []*corev1.Pod
		exempt   bool
		rank     workload.StartRank
	}{
		{name: "no pod left, recreate", strategy: types.UpdateStrategyRecreatePod, pods: nil, exempt: true, rank: workload.StartRankServesNothing},
		{name: "no pod left, surge", strategy: types.UpdateStrategySurgeThenDrain, pods: nil, exempt: false, rank: workload.StartRankServesNothing},
		{name: "the only pod on its way out, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{terminating(servingEnginePod(0))}, exempt: true, rank: workload.StartRankServesNothing},
		{name: "the only pod in a terminal phase, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{terminal(servingEnginePod(0))}, exempt: true, rank: workload.StartRankServesNothing},
		{name: "the only pod serving, recreate", strategy: types.UpdateStrategyRecreatePod,
			pods: []*corev1.Pod{servingEnginePod(0)}, exempt: false, rank: workload.StartRankServing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: int32(len(tc.pods)), RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}}},
			}
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: tc.pods}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the off-target row must be a fresh update start; actions = %v", actionKinds(d))
			}
			item := ua.Update.Items[0]
			if item.CoordGateExempt != tc.exempt || item.Rank != tc.rank {
				t.Fatalf("CoordGateExempt = %v, Rank = %v, want %v and %v", item.CoordGateExempt, item.Rank, tc.exempt, tc.rank)
			}
		})
	}
}

// TestPlan_Update_CoordGateExempt_ReadyRowUnreadyPastTheWindow: a fresh
// update start on a Ready row whose promoted pod has failed readiness for
// longer than the stuck-pod grace replaces an Instance that serves
// nothing: it skips the coordination gate consult under every strategy,
// as a parked pod does, and is listed as a dark start under every
// strategy. Inside the grace, with no grace configured, or on a pod
// that never served, the start is consulted and charged like any other.
// A gang reads the same way through its routed leader, and a worker
// unready past the grace skips the consult as a parked worker does.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-inplace, instance/Ready/pod.runningNotReady[source]/boundary@T-ready-surge, instance/Ready/pod.containersNotReady[source]/boundary@T-ready-recreate
func TestPlan_Update_CoordGateExempt_ReadyRowUnreadyPastTheWindow(t *testing.T) {
	target := updateTarget()
	member := func(pod *corev1.Pod, runner string) *corev1.Pod {
		pod.Name += "-" + runner
		pod.Labels[query.LabelRunner] = runner
		return pod
	}
	gang := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	single := []types.RunnerPlan{{Name: "default", Size: 1}}
	never := enginePod("llama-70b", "prod", 0)
	never.Status.Phase = corev1.PodRunning
	never.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
		grace    time.Duration
		runners  []types.RunnerPlan
		pods     []*corev1.Pod
		serving  int32
		exempt   bool
		dark     bool
	}{
		{name: "past the window, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: single,
			pods: []*corev1.Pod{unreadyEnginePod(0, 2*time.Minute)}, exempt: true, dark: true},
		{name: "past the window, in-place", strategy: types.UpdateStrategyInPlaceIfPossible, grace: time.Minute, runners: single,
			pods: []*corev1.Pod{unreadyEnginePod(0, 2*time.Minute)}, exempt: true, dark: true},
		{name: "past the window, surge", strategy: types.UpdateStrategySurgeThenDrain, grace: time.Minute, runners: single,
			pods: []*corev1.Pod{unreadyEnginePod(0, 2*time.Minute)}, exempt: true, dark: true},
		{name: "inside the window, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: single,
			pods: []*corev1.Pod{unreadyEnginePod(0, 10*time.Second)}},
		{name: "no window configured, recreate", strategy: types.UpdateStrategyRecreatePod, runners: single,
			pods: []*corev1.Pod{unreadyEnginePod(0, 2*time.Hour)}},
		{name: "never promoted, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: single,
			pods: []*corev1.Pod{never}},
		{name: "leader past the window beside a serving worker, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: gang,
			pods: []*corev1.Pod{member(unreadyEnginePod(0, 2*time.Minute), "leader"), member(servingEnginePod(0), "worker")}, serving: 1, exempt: true, dark: true},
		{name: "worker past the window beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: gang,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(unreadyEnginePod(0, 2*time.Minute), "worker")}, serving: 1, exempt: true},
		{name: "worker inside the window beside a serving leader, recreate", strategy: types.UpdateStrategyRecreatePod, grace: time.Minute, runners: gang,
			pods: []*corev1.Pod{member(servingEnginePod(0), "leader"), member(unreadyEnginePod(0, 10*time.Second), "worker")}, serving: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.StuckPodGrace = tc.grace
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: int32(len(tc.runners)), ServingPodCount: tc.serving, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: tc.runners}},
			}
			// The running revision's template differs from the desired one by
			// its image alone, the diff an in-place strategy keeps in place.
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
				map[int32][]*corev1.Pod{0: tc.pods}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the off-target row must be a fresh update start; actions = %v", actionKinds(d))
			}
			item := ua.Update.Items[0]
			if item.CoordGateExempt != tc.exempt || item.ReplacesUnservingPodSet != tc.dark {
				t.Fatalf("CoordGateExempt = %v, ReplacesUnservingPodSet = %v, want %v and %v", item.CoordGateExempt, item.ReplacesUnservingPodSet, tc.exempt, tc.dark)
			}
		})
	}
}

// TestPlan_Update_InstancesOutOfRotationListedFirst: among the fresh
// starts a pass may admit, those whose pod set has no routed pod in
// rotation are listed first, in plan order among themselves, and the
// rest keep plan order, under a surge, a recreate and an in-place
// strategy alike. An Instance whose promoted pod stopped passing
// readiness is listed first from the moment it left rotation: inside its
// grace the start is still charged and consulted like any other, neither
// dark nor gate-exempt; past it the start is dark as well. Two such
// Instances keep their index order ahead of every serving peer, a serving
// fleet keeps plain index order, and a gang is read on its routed leader:
// a worker out of rotation beside a serving leader keeps the gang's place.
//
// Cells: instance/Ready/pod.containersNotReady[source]/before, instance/Ready/pod.runningNotReady[source]/before, instance/Ready/spec.revision/before, instance/Ready/spec.revision/boundary@T-ready-surge, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestPlan_Update_InstancesOutOfRotationListedFirst(t *testing.T) {
	target := updateTarget()
	member := func(pod *corev1.Pod, runner string) *corev1.Pod {
		pod.Name += "-" + runner
		pod.Labels[query.LabelRunner] = runner
		return pod
	}
	gang := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	single := []types.RunnerPlan{{Name: "default", Size: 1}}
	shapes := []struct {
		name    string
		runners []types.RunnerPlan
		pods    map[int32][]*corev1.Pod
		want    []int32
		dark    map[int32]bool
	}{
		{name: "one Instance unready inside the grace", runners: single,
			pods: map[int32][]*corev1.Pod{3: {unreadyEnginePod(3, 10*time.Second)}}, want: []int32{3, 0, 1, 2}},
		{name: "one Instance unready past the grace", runners: single,
			pods: map[int32][]*corev1.Pod{3: {unreadyEnginePod(3, 2*time.Minute)}}, want: []int32{3, 0, 1, 2}, dark: map[int32]bool{3: true}},
		{name: "two Instances out of rotation", runners: single,
			pods: map[int32][]*corev1.Pod{1: {unreadyEnginePod(1, 10*time.Second)}, 3: {unreadyEnginePod(3, 2*time.Minute)}}, want: []int32{1, 3, 0, 2}, dark: map[int32]bool{3: true}},
		{name: "every Instance serving", runners: single, want: []int32{0, 1, 2, 3}},
		{name: "gang leader out of rotation", runners: gang,
			pods: map[int32][]*corev1.Pod{3: {member(unreadyEnginePod(3, 10*time.Second), "leader"), member(servingEnginePod(3), "worker")}}, want: []int32{3, 0, 1, 2}},
		{name: "gang worker out of rotation beside a serving leader", runners: gang,
			pods: map[int32][]*corev1.Pod{3: {member(servingEnginePod(3), "leader"), member(unreadyEnginePod(3, 10*time.Second), "worker")}}, want: []int32{0, 1, 2, 3}},
	}
	for _, sc := range []struct {
		strategy       types.UpdateStrategyType
		surge, unavail int32
	}{
		{types.UpdateStrategySurgeThenDrain, 1, 0},
		{types.UpdateStrategyRecreatePod, 0, 1},
		{types.UpdateStrategyInPlaceIfPossible, 0, 1},
	} {
		for _, shape := range shapes {
			t.Run(string(sc.strategy)+"/"+shape.name, func(t *testing.T) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.StuckPodGrace = time.Minute
				maxSurge, maxUnavailable := intstr.FromInt32(sc.surge), intstr.FromInt32(sc.unavail)
				plan := types.ComponentPlan{
					Component: types.ComponentEngine,
					Replicas:  4,
					UpdateStrategy: types.UpdateStrategy{Type: sc.strategy,
						RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable}},
				}
				pods := map[int32][]*corev1.Pod{}
				for idx := int32(0); idx < 4; idx++ {
					plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: shape.runners})
					if set, ok := shape.pods[idx]; ok {
						pods[idx] = set
					} else if len(shape.runners) > 1 {
						pods[idx] = []*corev1.Pod{member(servingEnginePod(idx), "leader"), member(servingEnginePod(idx), "worker")}
					} else {
						pods[idx] = []*corev1.Pod{servingEnginePod(idx)}
					}
					serving := int32(0)
					for _, pod := range pods[idx] {
						if podreadiness.ReadyAndServing(pod) {
							serving++
						}
					}
					in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, types.InstanceStatus{
						Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: int32(len(shape.runners)), ServingPodCount: serving, RunningRevision: crashLoopRepairRevision,
					})
				}
				// The running revision's template differs from the desired one
				// by its image alone, the diff an in-place strategy keeps in place.
				running := in.DesiredSpec.PodSpec.DeepCopy()
				running.Containers[0].Image = "test:v0"
				d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in, pods, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
				ua := findAction(d, workload.ActionUpdate)
				if ua == nil {
					t.Fatalf("expected an Update action, got %v", actionKinds(d))
				}
				var got []int32
				for _, item := range ua.Update.Items {
					got = append(got, item.Instance.Index)
					if !item.StartingFresh {
						t.Errorf("instance %d: every off-target Ready row is a fresh start", item.Instance.Index)
					}
					if dark := shape.dark[item.Instance.Index]; item.ReplacesUnservingPodSet != dark {
						t.Errorf("instance %d: ReplacesUnservingPodSet = %v, want %v: the order is read on rotation, the budget on the grace", item.Instance.Index, item.ReplacesUnservingPodSet, dark)
					}
					if exempt := shape.dark[item.Instance.Index]; item.CoordGateExempt != exempt {
						t.Errorf("instance %d: CoordGateExempt = %v, want %v: a start inside the grace is consulted like any other", item.Instance.Index, item.CoordGateExempt, exempt)
					}
				}
				if !reflect.DeepEqual(got, shape.want) {
					t.Fatalf("update items = %v, want %v: the Instances out of rotation first, then plan order", got, shape.want)
				}
			})
		}
	}
}

// startRankPicture builds the rows and the gangs of a start-rank case:
// every row entered Ready ten minutes ago on the crash-loop repair
// revision, and a remembered crash of a promoted set is dated a minute
// ago.
type startRankPicture struct {
	readySince metav1.Time
	crash      *types.InstanceTermination
}

func newStartRankPicture() startRankPicture {
	return startRankPicture{
		readySince: metav1.NewTime(time.Now().Add(-10 * time.Minute)),
		crash:      &types.InstanceTermination{PodName: "engine-crashed", ContainerName: constants.MainContainerName, Reason: "Error", Time: metav1.NewTime(time.Now().Add(-time.Minute))},
	}
}

// ready is a Ready gang row publishing serving pods in rotation.
func (p startRankPicture) ready(idx, serving int32) types.InstanceStatus {
	return types.InstanceStatus{Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 2, ServingPodCount: serving, RunningRevision: crashLoopRepairRevision, ReadySince: &p.readySince}
}

// failed is a gang row written Failed with no serving pod for its crash.
func (p startRankPicture) failed(idx int32) types.InstanceStatus {
	return types.InstanceStatus{Index: idx, Incarnation: 1, Phase: types.InstancePhaseFailed, PodCount: 2, RunningRevision: crashLoopRepairRevision, ReadySince: &p.readySince, LastFailure: p.crash}
}

// remembering is a Ready gang row that remembers a crash of its set.
func (p startRankPicture) remembering(idx, serving int32) types.InstanceStatus {
	row := p.ready(idx, serving)
	row.LastFailure = p.crash
	return row
}

// leaderDown is a gang whose leader waits in CrashLoopBackOff beside a
// serving worker.
func (startRankPicture) leaderDown(idx int32) []*corev1.Pod {
	return []*corev1.Pod{gangMember(crashLoopingEnginePod(idx, time.Now().Add(-30*time.Second)), "leader"), gangMember(servingEnginePod(idx), "worker")}
}

// leaderUp is a gang with both members serving.
func (startRankPicture) leaderUp(idx int32) []*corev1.Pod {
	return []*corev1.Pod{gangMember(servingEnginePod(idx), "leader"), gangMember(servingEnginePod(idx), "worker")}
}

// gangMember names an engine pod as one runner of its gang.
func gangMember(pod *corev1.Pod, runner string) *corev1.Pod {
	pod.Name += "-" + runner
	pod.Labels[query.LabelRunner] = runner
	return pod
}

// startRankGang is one gang of a start-rank case: its row and its pods.
type startRankGang struct {
	row  types.InstanceStatus
	pods []*corev1.Pod
}

// plannedStartOrder plans a corrected push over gangs whose revision's
// record holds, under RecreatePod at maxUnavailable 1, and returns the
// fresh starts in the order the pass lists them with each start's rank.
func plannedStartOrder(t *testing.T, gangs []startRankGang) ([]int32, map[int32]workload.StartRank) {
	t.Helper()
	in := minimalInput(t)
	forbidMutations(t, &in)
	maxSurge, maxUnavailable := intstr.FromInt32(0), intstr.FromInt32(1)
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  int32(len(gangs)),
		UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable}},
		RestartPolicy: types.RestartPolicyRecreateInstance,
	}
	pods := map[int32][]*corev1.Pod{}
	runners := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	for _, gang := range gangs {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: gang.row.Index, Incarnation: 1, Runners: runners})
		pods[gang.row.Index] = gang.pods
		in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, gang.row)
	}
	in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: crashLoopRepairRevision, State: types.RetryBlockHeld, AttemptsStarted: 1}}
	d := planTargetOrFail(t, in, plan, updateTarget(), planSnapshot(in, pods))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("expected an Update action, got %v", actionKinds(d))
	}
	var order []int32
	ranks := map[int32]workload.StartRank{}
	for _, item := range ua.Update.Items {
		if !item.StartingFresh {
			t.Errorf("instance %d: every off-target row is a fresh start", item.Instance.Index)
		}
		order = append(order, item.Instance.Index)
		ranks[item.Instance.Index] = item.Rank
	}
	return order, ranks
}

// TestPlan_Update_StartsRankServesNothingThenNotSteadyThenServing: the
// fresh starts of a pass are listed by what each Instance serves, read
// from the row and its pods together since each lags the other by a
// pass. A Failed row with no serving pod whose set is out of rotation
// now serves nothing and goes first; a row out of rotation on this pass,
// or Failed with no serving pod while its set is back up, or one that
// remembers a crash of its promoted set while it serves between crashes,
// is not steady and goes next; the serving rows follow in plan order.
// So a corrected push over a gang nobody can reach and a gang in a crash
// loop takes the unreachable gang first on the pass the other gang's
// leader is down as well, and takes a crash loop that serves at this
// pass before a steady peer.
//
// Cells: instance/Failed/spec.revision/before, instance/Ready/spec.revision/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestPlan_Update_StartsRankServesNothingThenNotSteadyThenServing(t *testing.T) {
	p := newStartRankPicture()
	for _, tc := range []struct {
		name  string
		gangs []startRankGang
		want  []int32
		ranks map[int32]workload.StartRank
	}{
		{
			// The corrected push lands as the crash loop's leader dies again:
			// both gangs are out of rotation, and the one whose row already
			// reads Failed with no serving pod goes first.
			name: "the gang nobody can reach before a crash loop down on this pass",
			gangs: []startRankGang{
				{row: p.remembering(0, 2), pods: p.leaderDown(0)},
				{row: p.failed(1), pods: p.leaderDown(1)},
				{row: p.ready(2, 2), pods: p.leaderUp(2)},
			},
			want:  []int32{1, 0, 2},
			ranks: map[int32]workload.StartRank{0: workload.StartRankNotSteady, 1: workload.StartRankServesNothing, 2: workload.StartRankServing},
		},
		{
			// The push lands as the crash loop's leader comes back: its row
			// still reads Failed with no serving pod, but its set is in
			// rotation, so it is not the one that serves nothing.
			name: "the gang nobody can reach before a crash loop back up on this pass",
			gangs: []startRankGang{
				{row: p.failed(0), pods: p.leaderUp(0)},
				{row: p.failed(1), pods: p.leaderDown(1)},
				{row: p.ready(2, 2), pods: p.leaderUp(2)},
			},
			want:  []int32{1, 0, 2},
			ranks: map[int32]workload.StartRank{0: workload.StartRankNotSteady, 1: workload.StartRankServesNothing, 2: workload.StartRankServing},
		},
		{
			// A set that serves between crashes is taken before a steady peer
			// whatever it reads on this pass.
			name: "a crash loop that serves on this pass before its steady peers",
			gangs: []startRankGang{
				{row: p.ready(0, 2), pods: p.leaderUp(0)},
				{row: p.ready(1, 2), pods: p.leaderUp(1)},
				{row: p.remembering(2, 2), pods: p.leaderUp(2)},
			},
			want:  []int32{2, 0, 1},
			ranks: map[int32]workload.StartRank{0: workload.StartRankServing, 1: workload.StartRankServing, 2: workload.StartRankNotSteady},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ranks := plannedStartOrder(t, tc.gangs)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("update items = %v, want %v: the Instance that serves nothing, then the ones not serving steadily, then plan order", got, tc.want)
			}
			if !reflect.DeepEqual(ranks, tc.ranks) {
				t.Errorf("ranks = %v, want %v", ranks, tc.ranks)
			}
		})
	}
}

// TestPlan_Update_InstanceOutOfRotationKeepsThePartition: the preference
// for an Instance out of rotation orders the starts the partition admits
// and never pulls in one it holds. Four Instances under a partition of
// two, from the user's rollingUpdate and from a canary step's pacing
// alike: an Instance out of rotation among the two held is not listed,
// and one among the two released is listed ahead of its released peer.
//
// Cells: instance/Ready/spec.partition/before, instance/Ready/pod.containersNotReady[source]/before, instance/Ready/spec.revision/before
func TestPlan_Update_InstanceOutOfRotationKeepsThePartition(t *testing.T) {
	target := updateTarget()
	for _, src := range []struct {
		name   string
		pacing bool
	}{{"rollingUpdate partition", false}, {"canary step partition", true}} {
		for _, tc := range []struct {
			name    string
			unready int32
			want    []int32
		}{
			{name: "held Instance out of rotation stays held", unready: 1, want: []int32{2, 3}},
			{name: "released Instance out of rotation goes first", unready: 3, want: []int32{3, 2}},
		} {
			t.Run(src.name+"/"+tc.name, func(t *testing.T) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.StuckPodGrace = time.Minute
				partition := int32(2)
				maxSurge := intstr.FromInt32(1)
				plan := types.ComponentPlan{
					Component: types.ComponentEngine,
					Replicas:  4,
					UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain,
						RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge}},
				}
				if src.pacing {
					in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}
				} else {
					plan.UpdateStrategy.RollingUpdate.Partition = &partition
				}
				pods := map[int32][]*corev1.Pod{}
				for idx := int32(0); idx < 4; idx++ {
					plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
					serving := int32(1)
					if idx == tc.unready {
						pods[idx] = []*corev1.Pod{unreadyEnginePod(idx, 10*time.Second)}
						serving = 0
					} else {
						pods[idx] = []*corev1.Pod{servingEnginePod(idx)}
					}
					in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, types.InstanceStatus{
						Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: serving, RunningRevision: crashLoopRepairRevision,
					})
				}
				d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
				ua := findAction(d, workload.ActionUpdate)
				if ua == nil {
					t.Fatalf("expected an Update action, got %v", actionKinds(d))
				}
				var got []int32
				for _, item := range ua.Update.Items {
					got = append(got, item.Instance.Index)
				}
				if !reflect.DeepEqual(got, tc.want) {
					t.Fatalf("update items = %v, want %v: the partition chooses who is listed, the rotation reading orders them", got, tc.want)
				}
			})
		}
	}
}

// TestPlan_Update_DarkInstanceOnTheTargetHoldsNoSlot: an Instance the roll
// already moved onto the target whose promoted pod served and then failed
// readiness for the stuck-pod grace is not among the rolled Instances the
// roll waits on: it holds no slot in either arm's budget and no floor
// stands on its account, so the roll's next fresh start is selected with
// nothing named against it, under a drain-first and a surge strategy
// alike. Inside the grace the Instance is listed, and the pass wakes for
// the grace left rather than for the next tick.
//
// Cells: instance/Ready/pod.runningNotReady[source]/after@T-ready-surge, instance/Ready/pod.runningNotReady[source]/after@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/after@T-ready-inplace, instance/Ready/gate.deny[Budget]/before
func TestPlan_Update_DarkInstanceOnTheTargetHoldsNoSlot(t *testing.T) {
	target := updateTarget()
	const grace = time.Minute
	strategies := []struct {
		name           string
		strategy       types.UpdateStrategyType
		surge, unavail int
	}{
		{"recreate", types.UpdateStrategyRecreatePod, 0, 1},
		{"in-place", types.UpdateStrategyInPlaceIfPossible, 0, 1},
		{"surge", types.UpdateStrategySurgeThenDrain, 1, 0},
	}
	windows := []struct {
		name       string
		unreadyFor time.Duration
		listed     bool
	}{
		{"past the grace", 2 * grace, false},
		{"inside the grace", grace / 4, true},
	}
	for _, sc := range strategies {
		for _, tc := range windows {
			t.Run(sc.name+"/"+tc.name, func(t *testing.T) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.StuckPodGrace = grace
				wake := &types.PassWake{}
				in.PassWake = wake
				in.DesiredSpec.Replicas = 2
				readySince := metav1.NewTime(time.Now().Add(-time.Hour))
				in.ObservedState.InstanceStatuses = []types.InstanceStatus{
					{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: target.Name, ReadySince: &readySince},
					{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
				}
				plan := types.ComponentPlan{
					Component: types.ComponentEngine,
					Replicas:  2,
					UpdateStrategy: types.UpdateStrategy{
						Type:          sc.strategy,
						RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(sc.surge), MaxUnavailable: intOrStringInt(sc.unavail)},
					},
					Instances: []types.InstancePlan{
						{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
						{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					},
				}
				dark := unreadyEnginePod(0, tc.unreadyFor)
				dark.Labels[query.LabelRevisionHash] = query.RevisionFromName(target.Name).Hash()
				// The running revision's template differs from the desired one
				// by its image alone, the diff an in-place strategy keeps in place.
				running := in.DesiredSpec.PodSpec.DeepCopy()
				running.Containers[0].Image = "test:v0"
				d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
					map[int32][]*corev1.Pod{0: {dark}, 1: {servingEnginePod(1)}}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
				ua := findAction(d, workload.ActionUpdate)
				if ua == nil {
					t.Fatalf("the roll must select the fresh start on Instance 1; actions = %v", actionKinds(d))
				}
				if len(ua.Update.Items) != 1 || ua.Update.Items[0].Instance.Index != 1 || !ua.Update.Items[0].StartingFresh {
					t.Fatalf("items = %+v, want the one fresh start on Instance 1", ua.Update.Items)
				}
				if tc.listed {
					if len(ua.Update.RolledNotServing) != 1 || ua.Update.RolledNotServing[0] != 0 {
						t.Fatalf("rolledNotServing = %v, want Instance 0 while its pod is inside the grace", ua.Update.RolledNotServing)
					}
					if left := wake.Pending(); left <= 0 || left > grace-tc.unreadyFor {
						t.Fatalf("wake = %s, want the grace left (at most %s)", left, grace-tc.unreadyFor)
					}
					return
				}
				if len(ua.Update.RolledNotServing) != 0 {
					t.Fatalf("rolledNotServing = %v, want none: a dark Instance on the target holds no slot", ua.Update.RolledNotServing)
				}
				if d.StandingHold != nil {
					t.Fatalf("no hold stands on a dark Instance, got %+v", d.StandingHold)
				}
				if left := wake.Pending(); left != 0 {
					t.Fatalf("no wake is owed for a dark Instance; got %s", left)
				}
			})
		}
	}
}

// crashLoopingEnginePod is an engine pod that was promoted and whose
// runner keeps exiting: parked in CrashLoopBackOff with one restart on its
// record, the last run exited non-zero at lastCrash, ContainersReady and
// Ready False from then, the serving gate True.
func crashLoopingEnginePod(idx int32, lastCrash time.Time) *corev1.Pod {
	pod := unreadyEnginePod(idx, time.Since(lastCrash))
	pod.Status.ContainerStatuses[0].RestartCount = 1
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: evidence.ReasonCrashLoop}}
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		StartedAt:  metav1.NewTime(lastCrash.Add(-10 * time.Second)),
		FinishedAt: metav1.NewTime(lastCrash),
	}}
	return pod
}

// TestPlan_Update_CrashLoopingInstanceOnTheTargetHoldsItsSlot: an Instance
// the roll already moved onto the target whose promoted pod is parked in
// CrashLoopBackOff keeps its slot under a drain-first and a surge strategy
// alike, even when its last crash predates the row's Ready anchor, the
// shape a promotion that observed a brief Ready between two crashes
// leaves. The pod has been unready for the stuck-pod grace, but a
// container the kubelet parked is never a dark pod: the Instance is
// listed among the rolled Instances the roll waits on, so the admission
// charges the next fresh start against it.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/gate.deny[Budget]/before
func TestPlan_Update_CrashLoopingInstanceOnTheTargetHoldsItsSlot(t *testing.T) {
	target := updateTarget()
	const grace = time.Minute
	strategies := []struct {
		name           string
		strategy       types.UpdateStrategyType
		surge, unavail int
	}{
		{"recreate", types.UpdateStrategyRecreatePod, 0, 1},
		{"in-place", types.UpdateStrategyInPlaceIfPossible, 0, 1},
		{"surge", types.UpdateStrategySurgeThenDrain, 1, 0},
	}
	for _, sc := range strategies {
		t.Run(sc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.StuckPodGrace = grace
			in.PassWake = &types.PassWake{}
			in.DesiredSpec.Replicas = 2
			readySince := metav1.NewTime(time.Now().Add(-2 * grace))
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: target.Name, ReadySince: &readySince},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component: types.ComponentEngine,
				Replicas:  2,
				UpdateStrategy: types.UpdateStrategy{
					Type:          sc.strategy,
					RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(sc.surge), MaxUnavailable: intOrStringInt(sc.unavail)},
				},
				Instances: []types.InstancePlan{
					{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
					{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
				},
			}
			looping := crashLoopingEnginePod(0, readySince.Add(-time.Second))
			looping.Labels[query.LabelRevisionHash] = query.RevisionFromName(target.Name).Hash()
			// The running revision's template differs from the desired one
			// by its image alone, the diff an in-place strategy keeps in place.
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
				map[int32][]*corev1.Pod{0: {looping}, 1: {servingEnginePod(1)}}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("the roll must list the fresh start on Instance 1 for the admission to charge; actions = %v", actionKinds(d))
			}
			if len(ua.Update.RolledNotServing) != 1 || ua.Update.RolledNotServing[0] != 0 {
				t.Fatalf("rolledNotServing = %v, want Instance 0: a pod parked in CrashLoopBackOff on the target is never dark", ua.Update.RolledNotServing)
			}
		})
	}
}

// TestPlan_Update_InPlaceStartOverADarkPodIsAFallbackRecreate: a fresh
// InPlaceIfPossible start whose diff against the running revision replaces
// no container, over an Instance whose pod has failed readiness for the
// stuck-pod grace, is selected as a fallback recreate: the mechanism the
// admission consults, since the patch would leave the pod as dark as it
// found it. A diff that changes the image keeps the in-place mechanism,
// because the kubelet's restart is what the step waits on, and so does a
// pod still inside its grace.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestPlan_Update_InPlaceStartOverADarkPodIsAFallbackRecreate(t *testing.T) {
	target := updateTarget()
	const grace = time.Minute
	cases := []struct {
		name         string
		runningImage string
		unreadyFor   time.Duration
		recreate     bool
	}{
		{"metadata diff over a dark pod", "test:v1", 2 * grace, true},
		{"image diff over a dark pod", "test:v0", 2 * grace, false},
		{"metadata diff inside the grace", "test:v1", grace / 4, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.StuckPodGrace = grace
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: crashLoopRepairRevision},
			}
			plan := types.ComponentPlan{
				Component: types.ComponentEngine,
				Replicas:  1,
				UpdateStrategy: types.UpdateStrategy{
					Type:          types.UpdateStrategyInPlaceIfPossible,
					RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
				},
				Instances: []types.InstancePlan{
					{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
				},
			}
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = tc.runningImage
			dark := unreadyEnginePod(0, tc.unreadyFor)
			dark.Spec.Containers[0].Image = tc.runningImage
			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
				map[int32][]*corev1.Pod{0: {dark}}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("want the one fresh start on Instance 0; actions = %v", actionKinds(d))
			}
			if got := ua.Update.Items[0].RecreateFallback; got != tc.recreate {
				t.Fatalf("RecreateFallback = %v, want %v", got, tc.recreate)
			}
		})
	}
}

var updateFleetAllocations = flag.Bool("update", false, "re-record testdata/fleet_allocations.json from this run")

// fleetPlanCase is one plan at fleet size: the name the benchmark and the
// allocation golden share, and the plan.
type fleetPlanCase struct {
	name string
	run  func(testing.TB)
}

// fleetMoment is one moment of a replica's life the fleet cases plan at:
// how many of the Instances have a row, the revision those rows run, the
// revision the roll targets, and whether every pod is gone.
type fleetMoment struct {
	name            string
	rows            func(instances int) int
	running, target string
	podless         bool
}

// fleetMoments: "idle" is a fleet whose every Instance is Ready on the
// target; "mid-roll" is one whose every Instance still runs the old
// revision; "fresh" is the first pass of a new replica, with no row yet;
// "scale-up" has rows for three quarters of the count and plans the rest;
// "mid-roll-podless" is the mid-roll fleet with every pod gone under
// RecreateInstanceOnPodRestart, so every row is a repair candidate the
// roll takes.
var fleetMoments = []fleetMoment{
	{name: "idle", rows: func(n int) int { return n }, running: "svc-engine-rev-a", target: "svc-engine-rev-a"},
	{name: "mid-roll", rows: func(n int) int { return n }, running: "svc-engine-rev-a", target: "svc-engine-rev-b"},
	{name: "fresh", rows: func(int) int { return 0 }, running: "svc-engine-rev-a", target: "svc-engine-rev-a"},
	{name: "scale-up", rows: func(n int) int { return n * 3 / 4 }, running: "svc-engine-rev-a", target: "svc-engine-rev-a"},
	{name: "mid-roll-podless", rows: func(n int) int { return n }, running: "svc-engine-rev-a", target: "svc-engine-rev-b", podless: true},
}

// fleetPlanCases runs the pure decision layer over the benchmark's largest
// shapes: 4,000 single-pod Instances and 160 gangs of one leader and seven
// workers, under RecreatePod at 10 percent, at each of fleetMoments.
// BuildPlan is the plan over the rows alone, so a podless moment measures
// Plan only; Plan also builds the pod snapshot the decision reads, as one
// pass does.
func fleetPlanCases(tb testing.TB) []fleetPlanCase {
	tb.Helper()
	shapes := []struct {
		name            string
		instances, pods int
	}{
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
	}
	// The context carries a logger, as a pass's does: the root logger's own
	// bookkeeping before the manager sets it is not part of the plan's cost.
	ctx := logr.NewContext(context.Background(), logr.Discard())
	var cases []fleetPlanCase
	for _, s := range shapes {
		for _, moment := range fleetMoments {
			rows := moment.rows(s.instances)
			input := fleetInput(s.instances, rows, s.pods, moment.running)
			byIdx := fleetPods(rows, s.pods)
			if moment.podless {
				recreate := types.RestartPolicyRecreateInstance
				input.DesiredSpec.Lifecycle.RestartPolicy = &recreate
				byIdx = nil
			}
			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: moment.target, Namespace: "ns"}}
			plan, err := workload.BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState)
			if err != nil {
				tb.Fatal(err)
			}
			prefix := s.name + "/" + moment.name + "/"
			if !moment.podless {
				cases = append(cases, fleetPlanCase{name: prefix + "BuildPlan", run: func(tb testing.TB) {
					if _, err := workload.BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState); err != nil {
						tb.Fatal(err)
					}
				}})
			}
			cases = append(cases, fleetPlanCase{name: prefix + "Plan", run: func(tb testing.TB) {
				snapshot := workload.SnapshotWithPodsForTest(input, byIdx)
				if _, err := workload.Plan(ctx, input, plan, target, snapshot); err != nil {
					tb.Fatal(err)
				}
			}})
		}
	}
	return cases
}

// BenchmarkPlanFleet is the cost of one plan per shape and moment.
func BenchmarkPlanFleet(b *testing.B) {
	for _, c := range fleetPlanCases(b) {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				c.run(b)
			}
		})
	}
}

// TestFleetAllocationsStayWithinBudget holds the allocations of one plan per
// shape and moment, and the allocations and the bytes of one publication per
// shape and row set, to the recorded golden, so a change in a pass's cost is
// made on purpose and carries its reason.
func TestFleetAllocationsStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "fleet_allocations.json"), *updateFleetAllocations)
	defer golden.Close()
	for _, c := range fleetPlanCases(t) {
		golden.Check(c.name, func() { c.run(t) })
	}
	for _, c := range fleetPublicationCases() {
		golden.Check(c.name, func() { c.run(t) })
		golden.CheckBytes(c.name+"/bytes", func() { c.run(t) })
	}
}

// TestBuildPlanCostGrowsWithTheInstanceCount: a plan over 4,000 Instances
// costs about four times one over 1,000 at every moment, not sixteen: the
// rows are read through an index built once, and the slots a scale-up adds
// are found in one pass over the used indexes. The ratio of one path at two
// sizes does not depend on the machine, so the test gates everywhere. Each
// size is read as the fastest of its interleaved samples: another process
// on the machine can only slow a sample down, so the fastest sample is the
// one it disturbed least. A sample never carries a garbage collection: the
// heap is collected between samples and may grow tenfold within one, so
// the 3 MB a 4,000-Instance plan allocates is read under the same
// conditions as the 1,000-Instance plan whatever else the machine runs.
func TestBuildPlanCostGrowsWithTheInstanceCount(t *testing.T) {
	if testing.Short() {
		t.Skip("timing-backed gate; skipped under -short")
	}
	const small, large = 1000, 4000
	// A cost that grows with the count gives a ratio near 4 between the two
	// sizes and one that grows with its square gives 16; the ceiling sits
	// between them, with room for a loaded machine.
	const ceiling = 10.0
	const samples = 15
	previousGCPercent := debug.SetGCPercent(1000)
	defer debug.SetGCPercent(previousGCPercent)
	for _, moment := range fleetMoments {
		t.Run(moment.name, func(t *testing.T) {
			inputs := map[int]types.ReconcileInput{}
			for _, n := range []int{small, large} {
				inputs[n] = fleetInput(n, moment.rows(n), 1, moment.running)
			}
			fastest := map[int]time.Duration{}
			for i := 0; i < samples; i++ {
				for _, n := range []int{small, large} {
					input := inputs[n]
					runtime.GC()
					start := time.Now()
					if _, err := workload.BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState); err != nil {
						t.Fatal(err)
					}
					if elapsed := time.Since(start); i == 0 || elapsed < fastest[n] {
						fastest[n] = elapsed
					}
				}
			}
			ratio := float64(fastest[large]) / float64(fastest[small])
			t.Logf("%s: BuildPlan %v at %d Instances, %v at %d, %.1fx (ceiling %.0fx)", moment.name, fastest[small], small, fastest[large], large, ratio, ceiling)
			if ratio > ceiling {
				t.Errorf("%s: BuildPlan over %d Instances costs %.1fx the plan over %d, above the ceiling of %.0fx: the cost grows faster than the count", moment.name, large, ratio, small, ceiling)
			}
		})
	}
}

// The plan names instances that stopped serving during a failure or repair.
// Cells: instance/Ready/gate.deny[Budget]/before
func TestPlan_Update_ListsTheInstancesDownOutsideTheRoll(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.DesiredSpec.Replicas = 6
	partition := int32(1)
	in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: crashLoopRepairRevision, PodCount: 1, ServingPodCount: 0},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: crashLoopRepairRevision, PodCount: 1, ServingPodCount: 1},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: crashLoopRepairRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: target.Name}},
		{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: target.Name, PodCount: 1, ServingPodCount: 0},
		{Index: 4, Incarnation: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods", TargetRevision: target.Name}},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  6,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
		},
	}
	for idx := int32(0); idx < 6; idx++ {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	starting := enginePod("llama-70b", "prod", 4)
	starting.Status.Phase = corev1.PodPending
	pods := map[int32][]*corev1.Pod{
		0: {crashLoopingEnginePod(0, time.Now().Add(-time.Minute))},
		1: {servingEnginePod(1)},
		2: {servingEnginePod(2)},
		3: {podOnRevision(unreadyEnginePod(3, 0), target.Name)},
		4: {starting},
	}
	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("want an update action; actions = %v", actionKinds(d))
	}
	if got, want := ua.Update.NotServingOutsideRoll, []int32{0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NotServingOutsideRoll = %v, want %v", got, want)
	}
	for _, idx := range ua.Update.NotServingOutsideRoll {
		if ua.Update.NotServingOutsideRollReasons[idx] == "" {
			t.Fatalf("Instance %d is listed down outside the roll with no reason for the hold to carry; reasons = %v", idx, ua.Update.NotServingOutsideRollReasons)
		}
	}
	if got, want := ua.Update.RolledNotServing, []int32{3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RolledNotServing = %v, want %v", got, want)
	}
}

// TestPlan_Update_StoppedRebuildThatNeverServedHoldsNoSlot: 3 engines under
// RecreatePod with 1 Instance allowed down are scaled to 4, and the fourth
// lost its second attempt before it served: Failed with its update stopped
// and no pods. The fourth takes no outage slot, so the roll lists no
// Instance down outside it while the fourth waits for its rebuild.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestPlan_Update_StoppedRebuildThatNeverServedHoldsNoSlot(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.DesiredSpec.Replicas = 4
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: crashLoopRepairRevision, PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: crashLoopRepairRevision, PodCount: 1, ServingPodCount: 1},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: crashLoopRepairRevision, PodCount: 1, ServingPodCount: 1},
		{Index: 3, Incarnation: 2, Phase: types.InstancePhaseFailed,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: target.Name}},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  4,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
		},
	}
	for idx := int32(0); idx < 4; idx++ {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	pods := map[int32][]*corev1.Pod{
		0: {servingEnginePod(0)},
		1: {servingEnginePod(1)},
		2: {servingEnginePod(2)},
	}
	d := planTargetOrFail(t, in, plan, target, planSnapshot(in, pods))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("want an update action; actions = %v", actionKinds(d))
	}
	if len(ua.Update.NotServingOutsideRoll) != 0 {
		t.Fatalf("NotServingOutsideRoll = %v, want none: the fourth Instance never served, so it holds no outage slot", ua.Update.NotServingOutsideRoll)
	}
}

// TestPlan_Update_ASecondPushTakesTheInstanceStillOnTheOldestRevisionFirst:
// a push that lands while an earlier push is still rolling lists the
// Instances still on the oldest revision ahead of the ones the earlier
// push already moved, on the prefill side and on the decode side alike,
// with plan order inside each group, under a recreate, a surge and an
// in-place strategy. 3 prefill and 3 decode, one Instance at a time:
// version 2 has rolled on every Instance but one when version 3 is
// pushed, so the first start on each side is the one Instance still on
// version 1, and version 1 stands with one side only for no longer than
// that side's first batch. Two Instances still on version 1 keep plan
// order between them; an Instance out of rotation still comes before
// every serving one; an Instance whose revision is gone ranks with the
// newest. The ages are the ControllerRevision numbers, read through the
// plan's client as a pass reads them.
//
// Cells: instance/Ready/spec.revision/before, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-surge, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestPlan_Update_ASecondPushTakesTheInstanceStillOnTheOldestRevisionFirst(t *testing.T) {
	const versionOne, versionTwo, versionThree = "svc-engine-rev-1", "svc-engine-rev-2", "svc-engine-rev-3"
	shapes := []struct {
		name         string
		component    types.ComponentType
		onVersionOne []int32
		// unready lists the Instances whose pod stopped passing readiness:
		// out of rotation, and still charged like any other.
		unready []int32
		// revisionGone drops version 1's ControllerRevision, so its age is unknown.
		revisionGone bool
		want         []int32
	}{
		{name: "prefill side, engine 2 still on version 1", component: types.ComponentEngine, onVersionOne: []int32{2}, want: []int32{2, 0, 1}},
		{name: "decode side, decoder 1 still on version 1", component: types.ComponentDecoder, onVersionOne: []int32{1}, want: []int32{1, 0, 2}},
		{name: "two Instances still on version 1 keep plan order", component: types.ComponentEngine, onVersionOne: []int32{1, 2}, want: []int32{1, 2, 0}},
		{name: "an Instance out of rotation comes before the oldest revision", component: types.ComponentEngine, onVersionOne: []int32{2}, unready: []int32{0}, want: []int32{0, 2, 1}},
		{name: "a revision that is gone ranks with the newest", component: types.ComponentEngine, onVersionOne: []int32{2}, revisionGone: true, want: []int32{0, 1, 2}},
	}
	for _, sc := range []struct {
		strategy       types.UpdateStrategyType
		surge, unavail int32
	}{
		{types.UpdateStrategyRecreatePod, 0, 1},
		{types.UpdateStrategySurgeThenDrain, 1, 0},
		{types.UpdateStrategyInPlaceIfPossible, 0, 1},
	} {
		for _, shape := range shapes {
			t.Run(string(sc.strategy)+"/"+shape.name, func(t *testing.T) {
				in := minimalInput(t)
				forbidMutations(t, &in)
				in.Key.Component = shape.component
				maxSurge, maxUnavailable := intstr.FromInt32(sc.surge), intstr.FromInt32(sc.unavail)
				plan := types.ComponentPlan{
					Component: shape.component,
					Replicas:  3,
					UpdateStrategy: types.UpdateStrategy{Type: sc.strategy,
						RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable}},
				}
				// The running revisions' templates differ from the desired one
				// by their image alone, the diff an in-place strategy keeps in place.
				running := in.DesiredSpec.PodSpec.DeepCopy()
				running.Containers[0].Image = "test:v0"
				var objects []client.Object
				for number, name := range []string{versionOne, versionTwo, versionThree} {
					if name == versionOne && shape.revisionGone {
						continue
					}
					cr := revisionWithPodSpec(t, name, "prod", running)
					cr.Revision = int64(number + 1)
					objects = append(objects, cr)
				}
				onVersionOne := map[int32]bool{}
				for _, idx := range shape.onVersionOne {
					onVersionOne[idx] = true
				}
				unready := map[int32]bool{}
				for _, idx := range shape.unready {
					unready[idx] = true
				}
				for idx := int32(0); idx < 3; idx++ {
					plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
					pod, serving := servingEnginePod(idx), int32(1)
					if unready[idx] {
						pod, serving = unreadyEnginePod(idx, 10*time.Second), 0
					}
					pod.Name = query.PodName(in.Key.OwnerName, shape.component, idx, "default", 0)
					pod.Labels[constants.OMEComponentLabel] = string(shape.component)
					objects = append(objects, pod)
					revision := versionTwo
					if onVersionOne[idx] {
						revision = versionOne
					}
					in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, types.InstanceStatus{
						Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: serving, RunningRevision: revision,
					})
				}
				c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).Build()
				target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: versionThree, Namespace: "prod"}}
				snapshot := workload.NewObservedSnapshot(types.Deps{Client: c, APIReader: c}, in, shape.component, in.ObservedState.InstanceStatuses)
				d := planTargetOrFail(t, in, plan, target, snapshot)
				ua := findAction(d, workload.ActionUpdate)
				if ua == nil {
					t.Fatalf("expected an Update action, got %v", actionKinds(d))
				}
				var got []int32
				for _, item := range ua.Update.Items {
					got = append(got, item.Instance.Index)
					if !item.StartingFresh {
						t.Errorf("instance %d: every Ready row off the target is a fresh start", item.Instance.Index)
					}
				}
				if !reflect.DeepEqual(got, shape.want) {
					t.Fatalf("update items = %v, want %v: the Instances out of rotation first, then the Instances on the oldest revision, then plan order", got, shape.want)
				}
			})
		}
	}
}

// Every rank has a name, and a value outside the three ranks reads Unknown
// on the log path instead of stopping the pass.
func TestStartRank_StringNamesEveryRankAndAnUnknownValue(t *testing.T) {
	for rank, want := range map[workload.StartRank]string{
		workload.StartRankServesNothing: "ServesNothing",
		workload.StartRankNotSteady:     "NotSteady",
		workload.StartRankServing:       "Serving",
		workload.StartRank(3):           "Unknown",
		workload.StartRank(-1):          "Unknown",
	} {
		if got := rank.String(); got != want {
			t.Errorf("StartRank(%d).String() = %q, want %q", int(rank), got, want)
		}
	}
}

// TestPlan_Update_CoordGateExempt_ReadyRowUpOnlyInsideTheWindow: a fresh
// drain-first start on a Ready row whose routed pod restarted since Ready
// and is Ready again for less than the window takes over the slot its own
// outage holds: the group's unavailability gate counts such an Instance as
// down already, so the start skips the consult as a start on a row whose
// set serves nothing does. Once the pod has held Ready for the window the
// start keeps the consult, and a surge start keeps it either way.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-surge
func TestPlan_Update_CoordGateExempt_ReadyRowUpOnlyInsideTheWindow(t *testing.T) {
	target := updateTarget()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name          string
		strategy      types.UpdateStrategyType
		readyAgainFor time.Duration
		exempt        bool
	}{
		{name: "Ready again for 5 s of a 30 s window, recreate", strategy: types.UpdateStrategyRecreatePod, readyAgainFor: 5 * time.Second, exempt: true},
		{name: "Ready again for the whole window, recreate", strategy: types.UpdateStrategyRecreatePod, readyAgainFor: 40 * time.Second},
		{name: "Ready again for 5 s of a 30 s window, surge", strategy: types.UpdateStrategySurgeThenDrain, readyAgainFor: 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.Clock = clocktesting.NewFakeClock(now)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1,
				RunningRevision: crashLoopRepairRevision, ReadySince: &metav1.Time{Time: now.Add(-10 * time.Minute)},
			}}
			plan := minimalPlan()
			plan.UpdateStrategy = types.UpdateStrategy{Type: tc.strategy}
			plan.MinReadySeconds = 30
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			pods := []*corev1.Pod{restartedEnginePod(0, now, tc.readyAgainFor, "")}
			d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
				map[int32][]*corev1.Pod{0: pods}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil || len(ua.Update.Items) != 1 || !ua.Update.Items[0].StartingFresh {
				t.Fatalf("the row must be a fresh update start; actions = %v", actionKinds(d))
			}
			if got := ua.Update.Items[0].CoordGateExempt; got != tc.exempt {
				t.Fatalf("CoordGateExempt = %v, want %v", got, tc.exempt)
			}
		})
	}
}

// A version change can resize a gang. Two live pods may complete the new gang
// or leave it one worker short, while the replica still reports the old version.
func TestPlanCountsTheMembersOnTheirOwnVersion(t *testing.T) {
	const running = "svc-engine-first"
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-second", Namespace: "ns"}}
	for _, tc := range []struct {
		name                   string
		oldWorkers, newWorkers int32
		liveVersion            string
		wantExempt             bool
	}{
		{"complete smaller replacement", 2, 1, target.Name, false},
		{"larger replacement missing a worker", 1, 2, target.Name, true},
		{"old gang missing a worker", 2, 1, running, true},
		{"complete old gang", 1, 2, running, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := fleetInput(1, 1, int(tc.oldWorkers)+1, running)
			input.DesiredSpec.Runners[1].Size = tc.newWorkers
			input.ObservedState.WorkerSizeByRevision = map[string]int32{running: tc.oldWorkers, target.Name: tc.newWorkers}
			plan, err := workload.BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState)
			if err != nil {
				t.Fatal(err)
			}
			pods := fleetPods(1, 2)
			for i, runner := range []string{types.RunnerLeader, types.RunnerWorker} {
				pod := pods[0][i]
				pod.Status.Phase = corev1.PodRunning
				pod.Labels = map[string]string{query.LabelRunner: runner}
				podOnRevision(pod, tc.liveVersion)
			}
			d := planTargetOrFail(t, input, plan, target, planSnapshot(input, pods))
			update := findAction(d, workload.ActionUpdate)
			if update == nil || len(update.Update.Items) != 1 || !update.Update.Items[0].StartingFresh {
				t.Fatalf("expected one new update, got actions %v", actionKinds(d))
			}
			if got := update.Update.Items[0].CoordGateExempt; got != tc.wantExempt {
				t.Errorf("two live pods, old gang size %d, new gang size %d: skips group admission = %t, want %t",
					tc.oldWorkers+1, tc.newWorkers+1, got, tc.wantExempt)
			}
		})
	}
}

// Reporting the update decision for each instance.

// recordingSink is a logr sink that keeps every line at or under its
// verbosity and takes none above it, as the manager's sink does at the
// info level.
type recordingSink struct {
	verbosity int
	lines     []recordedLine
}

// recordedLine is one line a sink took: its message and its key-value
// pairs in order.
type recordedLine struct {
	message string
	values  []any
}

func (s *recordingSink) Init(logr.RuntimeInfo) {}

func (s *recordingSink) Enabled(level int) bool { return level <= s.verbosity }

func (s *recordingSink) Info(_ int, message string, values ...any) {
	s.lines = append(s.lines, recordedLine{message: message, values: values})
}

func (s *recordingSink) Error(error, string, ...any) {}

func (s *recordingSink) WithValues(...any) logr.LogSink { return s }

func (s *recordingSink) WithName(string) logr.LogSink { return s }

// linesWithMessage is the lines the sink took with the message given, in
// order.
func (s *recordingSink) linesWithMessage(message string) []recordedLine {
	var lines []recordedLine
	for _, line := range s.lines {
		if line.message == message {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestPlan_Update_ExplainsEveryInstanceAtVerbosityOneAndNoneBelowIt: the
// update selection writes one debug line per planned Instance saying what
// it did with it, in the same words whether the sink takes the line or
// not, and writes no such line to a sink that takes nothing above the info
// level, which is the manager's.
func TestPlan_Update_ExplainsEveryInstanceAtVerbosityOneAndNoneBelowIt(t *testing.T) {
	const instances = 8
	const running, pushed = "svc-engine-rev-a", "svc-engine-rev-b"
	moments := []struct {
		name, target, message string
		values                func(index int32) []any
	}{
		{name: "at rest", target: running, message: "update not triggered", values: func(index int32) []any {
			return []any{
				"component", types.ComponentEngine, "instance", index,
				"phase", types.InstancePhaseReady, "runningRevision", running,
				"target", running, "hasOperation", false,
				"retryAfter", time.Duration(0), "cleanupOnly", false,
			}
		}},
		{name: "under a push", target: pushed, message: "update selected", values: func(index int32) []any {
			return []any{
				"component", types.ComponentEngine, "instance", index, "target", pushed,
				"startingFresh", true, "coordGateExempt", false, "servingUnproven", false, "recreateFallback", false,
				workload.ReplacesUnservingPodSetLogKeyForTest, false, "rank", workload.StartRankServing,
			}
		}},
	}
	for _, moment := range moments {
		for _, verbosity := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/verbosity %d", moment.name, verbosity), func(t *testing.T) {
				sink := &recordingSink{verbosity: verbosity}
				ctx := logr.NewContext(context.Background(), logr.New(sink))
				input := fleetInput(instances, instances, 1, running)
				plan, err := workload.BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState)
				if err != nil {
					t.Fatal(err)
				}
				target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: moment.target, Namespace: "ns"}}
				if _, err := workload.Plan(ctx, input, plan, target, workload.SnapshotWithPodsForTest(input, fleetPods(instances, 1))); err != nil {
					t.Fatal(err)
				}
				var want []recordedLine
				if verbosity >= 1 {
					for index := int32(0); index < instances; index++ {
						want = append(want, recordedLine{message: moment.message, values: moment.values(index)})
					}
				}
				if diff := cmp.Diff(want, sink.linesWithMessage(moment.message), cmp.AllowUnexported(recordedLine{})); diff != "" {
					t.Errorf("lines %q (-want +got):\n%s", moment.message, diff)
				}
			})
		}
	}
}

// Reporting the pod of a moved instance on a node that stopped reporting.

// Three Instances roll one at a time. The hold carries the moved pod's own reason and message.
func TestPlan_Update_NamesThePodOfAMovedInstanceOnAStoppedNode(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.StuckPodGrace = time.Minute
	in.DesiredSpec.Replicas = 3
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: target.Name, ReadySince: &readySince},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  3,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
		},
	}
	for idx := int32(0); idx < 3; idx++ {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	// The stopped kubelet's last report stands on the pod: its containers
	// ready and the serving gate on. Ready alone is False.
	stopped := podOnRevision(servingEnginePod(0), target.Name)
	for i := range stopped.Status.Conditions {
		if cond := &stopped.Status.Conditions[i]; cond.Type == corev1.PodReady {
			cond.Reason, cond.Message = "HeartbeatMissed", "The node missed its last report"
			cond.Status, cond.LastTransitionTime = corev1.ConditionFalse, metav1.NewTime(time.Now().Add(-10*time.Minute))
		}
	}
	running := in.DesiredSpec.PodSpec.DeepCopy()
	running.Containers[0].Image = "test:v0"
	d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
		map[int32][]*corev1.Pod{0: {stopped}, 1: {servingEnginePod(1)}, 2: {servingEnginePod(2)}}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("want an update action; actions = %v", actionKinds(d))
	}
	if got, want := ua.Update.RolledNotServing, []int32{0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RolledNotServing = %v, want %v: Ready is False on the moved Instance's pod", got, want)
	}
	if got, want := ua.Update.RolledPodReports, []string{"Pod " + stopped.Name + " reports Ready=False (HeartbeatMissed) The node missed its last report"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RolledPodReports = %v, want %v", got, want)
	}
}

// Memory use when checking instances already updated.

var updateRolledSetGolden = flag.Bool("update-rolled-set", false, "re-record testdata/rolled_set_allocations.json from this run")

// rolledSetShape is one shape of a Component at rest: how many Instances it
// has and how many pods each runs.
type rolledSetShape struct {
	name            string
	instances, pods int
}

// rolledSetShapes are the budget's shapes: the largest reference replica of
// single-pod Instances and a quarter of it, 160 gangs of a leader and seven
// workers, and the largest reference gang service, 1,725 gangs of a
// leader and one worker.
func rolledSetShapes() []rolledSetShape {
	return []rolledSetShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// rolledSetFixture is one Component at rest as the update selection's
// rolled-set reading sees it: every row Ready on the spec revision since an
// hour, the rows indexed as a pass indexes them on entry, every pod serving
// on that revision, the plan over the rows and the revision the rows run
// as the roll's target.
type rolledSetFixture struct {
	ctx      context.Context
	input    types.ReconcileInput
	plan     types.ComponentPlan
	target   *appsv1.ControllerRevision
	snapshot *workload.ObservedSnapshot
}

func newRolledSetFixture(tb testing.TB, shape rolledSetShape) *rolledSetFixture {
	tb.Helper()
	const running = "svc-engine-rev-a"
	readySince := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	f := &rolledSetFixture{input: fleetInput(shape.instances, shape.instances, shape.pods, running)}
	f.input.PassWake = &types.PassWake{}
	for i := range f.input.ObservedState.InstanceStatuses {
		f.input.ObservedState.InstanceStatuses[i].ReadySince = &readySince
	}
	f.input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(types.ComponentEngine, f.input.DesiredSpec, f.input.ObservedState)
	if err != nil {
		tb.Fatal(err)
	}
	f.plan = plan
	f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: running, Namespace: f.input.Key.Namespace}}
	f.snapshot = workload.SnapshotWithPodsForTest(f.input, servingComponentPods(f.input, plan, running))
	f.ctx = logr.NewContext(context.Background(), logr.Discard())
	return f
}

// servingComponentPods is every pod of the Component at rest, by Instance:
// each Instance's pods named and labelled as the renderer writes them,
// serving on the revision the Instance's row names.
func servingComponentPods(input types.ReconcileInput, plan types.ComponentPlan, running string) map[int32][]*corev1.Pod {
	byIdx := make(map[int32][]*corev1.Pod, len(plan.Instances))
	for _, inst := range plan.Instances {
		for _, runner := range inst.Runners {
			for ordinal := int32(0); ordinal < runner.Size; ordinal++ {
				name := query.PodName(input.Key.OwnerName, input.Key.Component, inst.Index, runner.Name, ordinal)
				pod := observationPod(name, "node-0", true, true, false)
				pod.Labels = map[string]string{
					query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(running),
					query.LabelInstanceIdx:  strconv.FormatInt(int64(inst.Index), 10),
					query.LabelRunner:       runner.Name,
				}
				byIdx[inst.Index] = append(byIdx[inst.Index], pod)
			}
		}
	}
	return byIdx
}

// read reads every planned Instance for the roll's open work, as the
// update selection does on every pass.
func (f *rolledSetFixture) read(tb testing.TB) workload.UpdateSelection {
	tb.Helper()
	selection, err := workload.RolledSetReadingForTest(f.ctx, f.input, f.plan, f.target, f.snapshot)
	if err != nil {
		tb.Fatalf("rolled-set reading: %v", err)
	}
	return selection
}

// checkAtRest holds what the reading records over a Component at rest:
// no Instance holds a slot, none is crashed, and no next pass is asked
// for.
func (f *rolledSetFixture) checkAtRest(t *testing.T, shape rolledSetShape) {
	t.Helper()
	selection := f.read(t)
	recorded := len(selection.RolledNotServing) + len(selection.CrashedNotServing) + len(selection.CrashedOutOfRotation)
	if recorded != 0 || f.input.PassWake.Pending() != 0 {
		t.Errorf("%s: the reading recorded %d Instances and asks for the next pass in %s; a Component at rest is the roll's open work nowhere", shape.name, recorded, f.input.PassWake.Pending())
	}
}

// BenchmarkRolledSetReadingAtRest is the cost of reading every Instance of a
// Component at rest for the roll's open work, per shape.
func BenchmarkRolledSetReadingAtRest(b *testing.B) {
	for _, shape := range rolledSetShapes() {
		f := newRolledSetFixture(b, shape)
		b.Run(shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				f.read(b)
			}
		})
	}
}

// TestRolledSetReadingAtRestStaysWithinBudget holds the allocations and the
// bytes of the update selection's rolled-set reading over a Component at
// rest, every planned Instance read once, to the recorded golden, at 1,000
// and 4,000 single-pod Instances, 160 gangs of eight and 1,725 gangs of
// two. Beside the golden: the reading records no Instance and asks for
// no next pass.
func TestRolledSetReadingAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "rolled_set_allocations.json"), *updateRolledSetGolden)
	defer golden.Close()
	for _, shape := range rolledSetShapes() {
		f := newRolledSetFixture(t, shape)
		f.checkAtRest(t, shape)
		golden.Check(shape.name+"/rolled-set/allocations", func() { f.read(t) })
		golden.CheckBytes(shape.name+"/rolled-set/bytes", func() { f.read(t) })
	}
}

// Choosing which instances can update as the rollout partition changes.

// This file drives the production engine of a prefill/decode service while
// the operator sets, raises, lowers or clears a rollout partition at every
// moment of a roll. The shared scaleWorld supplies
// one workload.Reconcile loop per
// Component on the recovery harness, the coordination gates wired between
// the Components, the follower count of a scaling policy, and the
// partition a canary step projects over the operator's. The partition is
// the move under test: on the prefill side, the decode side or both, to
// zero, one, one step, half the count, all but one, the count and one
// above it, at every moment of the roll, once or twice in one roll; the
// world's losses, the scales, the canary's promotion, a roll back and a
// pause ride beside it. Seeded random runs mix up to three moves.
//
// The held set is read as the engine reads it (query.PartitionHeldIndices
// over workloadops.EffectivePartition): the lowest-indexed Instances still
// off the target, as many as the partition names. Beside the shared
// world's readings (the budgets, the version mix, a settled end that is
// complete, paused, held on a spent retry schedule or on the partition's
// own hold, no two gates waiting on each other) four are this model's:
//   - held-instance-moved: while the partition, the target, the count and
//     the rows stand, the held set never shrinks; the roll never takes a
//     held Instance.
//   - held-count-off-the-partition: while the partition stands above
//     zero, the held set has as many members as the partition names, or
//     every Instance off the target with no update attempt open when
//     those are fewer.
//   - rolled-back-under-the-partition: an Instance once Ready on the
//     target never runs an older revision again while the target stands.
//   - staged-shape-disagrees: at a complete end the status reader's rule
//     (status.ReachedDesiredShape) reads the member staged under a
//     partition that holds Instances and complete under one that holds
//     none.
//
// OME_PARTITION_HUNT=full widens the configurations, the moves and the
// bounds; OME_PARTITION_HUNT_ONLY=<text> keeps the configurations whose
// name carries the text.

const (
	partitionFullEnv = "OME_PARTITION_HUNT"
	partitionOnlyEnv = "OME_PARTITION_HUNT_ONLY"
	// partitionFullSample is how many sampled configurations the full run
	// adds to the reference ones; partitionFullTickBudget is the most ticks
	// one configuration may spend in full mode, three times the scaling
	// hunt's, so the moves beside the partition are reached on the large
	// shapes.
	partitionFullSample     = 36
	partitionFullTickBudget = 24000
)

// partitionHunt is the model's reading of one world: each side's
// partition standing and the Instances seen Ready on the target.
type partitionHunt struct {
	w *scaleWorld
	// clk is the world's clock the readings were taken on; a restore
	// replaces the clock, and the readings start over.
	clk *clocktesting.FakeClock
	// stand is, per side, the partition's standing as last read; held is
	// the held set under it and unset the Instances that had run no
	// revision, both as last read.
	stand map[*scaleSide]partitionStand
	held  map[*scaleSide]map[int32]bool
	unset map[*scaleSide]map[int32]bool
	// shape is, per side, the target, count and row set the onTarget
	// records were taken under; onTarget is the Instances seen Ready on
	// the target under it.
	shape    map[*scaleSide]partitionStand
	onTarget map[*scaleSide]map[int32]bool
}

// partitionStand is what the held set is read under: the effective
// partition, the target, the count and the row count, with the held count
// read under them. While the first four stand, the held count may not
// fall: the roll never takes a held Instance.
type partitionStand struct {
	partition int32
	target    string
	replicas  int32
	rows      int
	held      int
}

// sameStanding reports two readings taken under one partition, target,
// count and row set.
func (p partitionStand) sameStanding(q partitionStand) bool {
	return p.partition == q.partition && p.target == q.target && p.replicas == q.replicas && p.rows == q.rows
}

// installPartitionHunt puts the model's moves and checks on a world.
func installPartitionHunt(w *scaleWorld) {
	h := &partitionHunt{w: w}
	h.reset()
	w.moves = h.moves
	w.moreChecks = h.check
	w.endChecks = h.endCheck
}

// reset starts the readings over on the world's current clock.
func (h *partitionHunt) reset() {
	h.clk = h.w.clk
	h.stand = map[*scaleSide]partitionStand{}
	h.held = map[*scaleSide]map[int32]bool{}
	h.unset = map[*scaleSide]map[int32]bool{}
	h.shape = map[*scaleSide]partitionStand{}
	h.onTarget = map[*scaleSide]map[int32]bool{}
}

// moves lists the moves tried from a moment: the partition on each side
// to every value of the mode, the partition changed twice, then the moves
// that ride beside a partition change, each listed once.
func (h *partitionHunt) moves(m scaleMoment, full bool) []scaleMove {
	var out []scaleMove
	for side, s := range h.w.pair() {
		for _, v := range h.values(s, m, full) {
			out = append(out, scaleMove{kind: movePartition, side: side, delta: v})
		}
		for _, change := range h.twice(s, m, full) {
			out = append(out, scaleMove{kind: movePartitionTwice, side: side, delta: change[0], delta2: change[1]})
		}
	}
	seen := map[string]bool{}
	var kept []scaleMove
	for _, mv := range append(out, h.beside(m, full)...) {
		if text := mv.String(); !seen[text] {
			seen[text] = true
			kept = append(kept, mv)
		}
	}
	return kept
}

// values lists the partition values a move tries on a side at a moment:
// in full mode cleared, one, one step, half the count, all but one, the
// count, one above it and one off the standing value; in bounded mode the
// values an operator reaches for at that moment. The standing value is
// left out: setting it again moves nothing.
func (h *partitionHunt) values(s *scaleSide, m scaleMoment, full bool) []int32 {
	n, p := s.h.replicas, s.partition
	var candidates []int32
	switch {
	case full:
		candidates = []int32{0, 1, h.w.stepOf(n), n / 2, n - 1, n, n + 1, p - 1, p + 1}
	case s == h.w.prefill():
		candidates = partitionBoundedPrefillValues(m, n, p)
	default:
		candidates = partitionBoundedDecodeValues(m, n)
	}
	seen := map[int32]bool{p: true}
	var out []int32
	for _, v := range candidates {
		if v < 0 || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// partitionBoundedPrefillValues are the bounded run's values on the
// prefill side per moment: the standing partition cleared, half the
// count, the whole count, one, and one above the standing value.
func partitionBoundedPrefillValues(m scaleMoment, n, p int32) []int32 {
	switch m {
	case scaleAtIdle:
		return []int32{n / 2, 1}
	case scaleAtSettling, scaleAtDraining:
		return []int32{0, n}
	case scaleAtRotating:
		return []int32{0, 1, n / 2, n, p + 1}
	case scaleAtLast:
		return []int32{n, 0}
	case scaleAtHeld:
		return []int32{n / 2}
	}
	return []int32{n / 2, 0}
}

// partitionBoundedDecodeValues are the bounded run's values on the decode
// side per moment: half the count while settling, half and cleared while
// rotating, one at the last Instance, and the whole count, one and
// cleared while the decoder is held.
func partitionBoundedDecodeValues(m scaleMoment, n int32) []int32 {
	switch m {
	case scaleAtSettling:
		return []int32{n / 2}
	case scaleAtRotating:
		return []int32{n / 2, 0}
	case scaleAtLast:
		return []int32{1}
	case scaleAtHeld:
		return []int32{n, 1, 0}
	}
	return nil
}

// twice lists the partition changed twice in one roll: set, then once the
// roll settles raised, lowered or cleared. The bounded run tries half the
// count then cleared and the whole count then one, on the prefill side
// while rotating.
func (h *partitionHunt) twice(s *scaleSide, m scaleMoment, full bool) [][2]int32 {
	n := s.h.replicas
	if !full {
		if s != h.w.prefill() || m != scaleAtRotating {
			return nil
		}
		return [][2]int32{{n / 2, 0}, {n, 1}}
	}
	var out [][2]int32
	for _, first := range []int32{1, n / 2, n} {
		for _, second := range []int32{0, 1, n} {
			if first != second {
				out = append(out, [2]int32{first, second})
			}
		}
	}
	return out
}

// beside lists the moves that ride beside a partition change at a moment:
// the scaling hunt's whole list in full mode; in bounded mode a pod or a
// gang member lost on each side's lowest old Instance (the lowest held
// one under a partition) and a pod lost on the prefill side's newest
// promoted one, a scale of the prefill side by a step and of both sides
// by one, a roll back, the canary promoted and the policy edited while
// rotating, a scale of the decoder at idle and while held, a pod lost on
// the prefill side while draining and at the last Instance, and the
// canary promoted at its step.
func (h *partitionHunt) beside(m scaleMoment, full bool) []scaleMove {
	w := h.w
	if full {
		return w.allMoves(m)
	}
	var out []scaleMove
	switch m {
	case scaleAtRotating:
		for side, s := range h.w.pair() {
			for i, idx := range w.lossIndices(s) {
				if i > 0 && side > 0 {
					break
				}
				out = append(out, scaleMove{kind: moveLosePod, side: side, index: idx})
				if i == 0 && w.cfg.shape.pods > 1 {
					out = append(out, scaleMove{kind: moveLoseMember, side: side, index: idx})
				}
			}
		}
		out = append(out, scaleMove{kind: moveScale, side: 0, delta: w.stepOf(w.prefill().h.replicas)}, scaleMove{kind: moveRollBack})
		if w.decode() != nil {
			out = append(out, scaleMove{kind: moveScaleBoth, delta: -1})
		}
		if w.cfg.settings.canary {
			out = append(out, scaleMove{kind: moveCanaryPromote})
		}
		if w.cfg.settings.policy {
			out = append(out, scaleMove{kind: movePolicyEdit})
		}
	case scaleAtIdle:
		if w.decode() != nil {
			out = append(out, scaleMove{kind: moveScale, side: 1, delta: -1})
		}
	case scaleAtHeld:
		if w.decode() != nil {
			out = append(out, scaleMove{kind: moveScale, side: 1, delta: 1})
		}
	case scaleAtDraining, scaleAtLast:
		if idx := w.lossIndices(w.prefill()); len(idx) > 0 {
			out = append(out, scaleMove{kind: moveLosePod, side: 0, index: idx[0]})
		}
	case scaleAtCanaryStep:
		out = append(out, scaleMove{kind: moveCanaryPromote})
	}
	return out
}

// check runs the model's per-tick readings on every side.
func (h *partitionHunt) check() {
	w := h.w
	if h.clk != w.clk {
		h.reset()
	}
	for _, s := range w.sides {
		rows := w.rows(s)
		held := w.heldIndices(s)
		stand := partitionStand{partition: partitionValue(w.effectivePartition(s)), target: s.h.target.Name, replicas: s.h.replicas, rows: len(rows), held: len(held)}
		h.checkHeldSetKept(s, stand, held, rows)
		h.checkHeldCount(s, stand, held, rows)
		h.checkNothingRolledBack(s, rows, stand)
	}
}

// unsetRevisionIndices is the set of rows that have run no revision yet.
func unsetRevisionIndices(rows []workloadtypes.InstanceStatus) map[int32]bool {
	out := map[int32]bool{}
	for _, r := range rows {
		if r.RunningRevision == "" {
			out[r.Index] = true
		}
	}
	return out
}

// checkHeldSetKept holds the held set to its size while the partition,
// the target, the count and the rows stand: the roll never takes a held
// Instance, so the set only shrinks when one of those changes. An
// Instance that leaves the set having run no revision a tick ago is the
// create pass building a new Instance of a scale-up on the target while
// the held set counted it; one that ran a revision is a held Instance the
// roll took.
func (h *partitionHunt) checkHeldSetKept(s *scaleSide, stand partitionStand, held map[int32]bool, rows []workloadtypes.InstanceStatus) {
	prev, ok := h.stand[s]
	prevHeld, prevUnset := h.held[s], h.unset[s]
	h.stand[s], h.held[s], h.unset[s] = stand, held, unsetRevisionIndices(rows)
	if !ok || !prev.sameStanding(stand) || stand.held >= prev.held {
		return
	}
	for idx := range prevHeld {
		switch {
		case held[idx]:
		case prevUnset[idx]:
			h.w.note("new-instance-under-the-partition-built-on-the-new-version", "%s Instance %d had run no revision and counted among the %d Instances the partition of %d holds; the create pass built it on the target: %s",
				s.comp, idx, prev.held, stand.partition, h.w.picture())
		default:
			h.w.note("held-instance-moved", "%s Instance %d was among the %d Instances the partition of %d holds and left the set, with the partition, the target, the count and the rows unchanged: %s",
				s.comp, idx, prev.held, stand.partition, h.w.picture())
		}
	}
}

// checkHeldCount ties the held count to the partition's value with a count
// of its own: the Instances off the target (one that has run no revision
// included) with no update attempt open or continuing and no migration in
// flight are the ones a partition can hold, and the held set has as many
// of them as the partition names, or all of them when they are fewer. An
// engine that holds one fewer or one more than asked is read here.
func (h *partitionHunt) checkHeldCount(s *scaleSide, stand partitionStand, held map[int32]bool, rows []workloadtypes.InstanceStatus) {
	if stand.partition <= 0 {
		return
	}
	candidates := 0
	for i := range rows {
		r := &rows[i]
		if r.RunningRevision == stand.target || workloadtypes.Owner(r) == workloadtypes.OwnerUpdate || workloadtypes.UpdateContinuation(r) {
			continue
		}
		if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationMigrate && r.Phase != workloadtypes.InstancePhaseMigrating {
			continue
		}
		candidates++
	}
	if want := min(int(stand.partition), candidates); len(held) != want {
		h.w.note("held-count-off-the-partition", "%s holds %d Instances under a partition of %d with %d Instances off the target it could hold; the partition names %d: %s",
			s.comp, len(held), stand.partition, candidates, want, h.w.picture())
	}
}

// checkNothingRolledBack holds every Instance seen Ready on the target to
// the target while the target, the count and the rows stand: a partition
// set or raised over it, a repair of it or a move beside it never puts it
// back on an older revision.
func (h *partitionHunt) checkNothingRolledBack(s *scaleSide, rows []workloadtypes.InstanceStatus, stand partitionStand) {
	key := partitionStand{target: stand.target, replicas: stand.replicas, rows: stand.rows}
	if h.shape[s] != key {
		h.shape[s] = key
		h.onTarget[s] = map[int32]bool{}
	}
	seen := h.onTarget[s]
	for _, r := range rows {
		if replacementOrLeaving(r) {
			continue
		}
		switch {
		case r.RunningRevision == stand.target && r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil:
			seen[r.Index] = true
		case seen[r.Index] && r.RunningRevision != "" && r.RunningRevision != stand.target:
			delete(seen, r.Index)
			h.w.note("rolled-back-under-the-partition", "%s Instance %d served the target and runs %s again with the target unchanged: %s",
				s.comp, r.Index, h.w.short(s, r.RunningRevision), h.w.picture())
		}
	}
}

// endCheck reads a complete settled end with the status reader's rule
// (status.ReachedDesiredShape): staged under a partition that holds
// Instances, complete under one that holds none. The staged ends are
// recorded with their shape, and a partition with no Instance left to
// hold as its own end: the operator set it when every Instance had moved
// or was already moving.
func (h *partitionHunt) endCheck() {
	w := h.w
	for _, s := range w.sides {
		rows := w.rows(s)
		p := partitionValue(w.effectivePartition(s))
		old := status.HeldInstanceCount(rows, s.h.target.Name)
		switch {
		case p > 0 && old == 0:
			w.note("partition-holds-nothing", "%s rests complete under a partition of %d with no Instance left on the old version: %s", s.comp, p, w.picture())
		case !status.ReachedDesiredShape(rows, s.h.target.Name, p, s.h.replicas):
			w.note("staged-shape-disagrees", "%s rests at the shape its partition of %d allows (%d Instances on the old version) and the status reader does not read it so: %s", s.comp, p, old, w.picture())
		case p > 0:
			w.note("ends-staged", "%s rests with %d of %d Instances on the old version under a partition of %d: %s", s.comp, old, s.h.replicas, p, w.picture())
		}
	}
}

// partitionReferenceConfigs are the configurations every run explores: the
// reference shapes under their reference settings, each with a
// partition standing at the push on the prefill side, the decode side or
// both, and one with none, so every value is also set mid-roll.
func partitionReferenceConfigs() []scaleConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []scaleConfig{
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, partition: 2}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, decodePartition: 4}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true, partition: 2, decodePartition: 1}},
		{shape: scaleShape{15, 15, 1}, settings: scaleSettings{prefill: surge, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent, partition: 5}},
		{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true, partition: 2}},
		{shape: scaleShape{24, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, policy: true, partition: 2}},
		{shape: scaleShape{30, 10, 1}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true, decodePartition: 5}},
		{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: recreate, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent, partition: 1}},
		{shape: scaleShape{12, 4, 4}, settings: scaleSettings{prefill: surge, decode: surge, partition: 2}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, router: true, partition: 2, decodePartition: 2}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}},
	}
}

// partitionConfigs lists the configurations of a run: the reference ones,
// and in full mode a seeded sample of the product of shapes, gang sizes,
// strategy pairs, settings and partition placements (prefill at two,
// decode at half, both, none).
func partitionConfigs(full bool) []scaleConfig {
	configs := partitionReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	shapes := [][2]int32{{12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}
	pods := []int32{1, 2, 4, 8}
	strategies := [][2]workloadtypes.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}}
	variants := []scaleSettings{
		{},
		{maintainRatio: true},
		{keepRatio: true},
		{keepRatio: true, firstSide: v1beta1.DecoderComponent},
		{keepRatio: true, firstSide: v1beta1.EngineComponent},
		{canary: true},
		{policy: true},
		{router: true},
		{maintainRatio: true, policy: true},
	}
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	var all []scaleConfig
	for _, shape := range shapes {
		for _, p := range pods {
			if (shape[0]+shape[1])*p > scaleFullPodCeiling {
				continue
			}
			for _, pair := range strategies {
				for _, variant := range variants {
					for _, placement := range [][2]int32{{2, 0}, {0, shape[1] / 2}, {2, 1}, {0, 0}} {
						settings := variant
						settings.prefill, settings.decode = pair[0], pair[1]
						settings.partition, settings.decodePartition = placement[0], placement[1]
						cfg := scaleConfig{shape: scaleShape{shape[0], shape[1], p}, settings: settings}
						if !seen[cfg.String()] {
							seen[cfg.String()] = true
							all = append(all, cfg)
						}
					}
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if len(all) > partitionFullSample {
		all = all[:partitionFullSample]
	}
	return append(configs, all...)
}

// partitionExpectedEnds are the ends a run may reach that are not
// findings: a spent retry schedule, a pause, the partition's own hold on
// a failed attempt, a roll that rests at the shape its partition allows,
// and a partition that found nothing left to hold.
var partitionExpectedEnds = map[string]bool{"held": true, "ends-paused": true, "held-by-the-partition": true, "partition-holds-nothing": true, "ends-staged": true}

// knownPartitionFindingClasses are the finding classes the model shows:
// the shared world's pictures of the version mix after a move
// that re-plans the batches, which a partition change is one of, and the
// new Instance of a scale-up under a partition built on the new version.
// A finding in a known class is reported and does not fail the run; a change
// of behaviour removes its entry and the lock test that holds the picture.
var knownPartitionFindingClasses = partitionKnownClasses()

func partitionKnownClasses() map[string]string {
	out := map[string]string{
		"new-instance-under-the-partition-built-on-the-new-version": "a scale-up or a follower write adds an Instance while a partition holds the Component; the held set counts it among the held until it runs a revision, and the create pass builds it on the target, so the Component rests with one more Instance on the new version than the partition allows (a new Instance of a roll in flight joins the revision the roll leaves)",
	}
	for class, picture := range knownScaleFindingClasses {
		out[class] = picture
	}
	return out
}

// TestPartition_EveryChangeLeavesTheRollAWayOut explores every
// configuration: a partition set, raised, lowered or cleared on either
// side at any moment of a roll, once or twice, beside the world's losses
// and the operator's other moves, leaves a roll that finishes at the shape
// the partition allows, holds on a spent retry schedule or on the
// partition's own hold, or waits paused; within its budgets, with the
// held set never shrinking, its count the partition's, and no Instance
// put back on an older revision.
func TestPartition_EveryChangeLeavesTheRollAWayOut(t *testing.T) {
	full, only := scaleHuntMode(partitionFullEnv, partitionOnlyEnv)
	runScaleHunt(t, scaleHunt{
		full:    full,
		runs:    scaleHuntRuns(full),
		configs: keepScaleConfigs(partitionConfigs(full), func(scaleConfig) bool { return true }, only),
		setup: func(w *scaleWorld) {
			installPartitionHunt(w)
			if full {
				w.tickBudget = partitionFullTickBudget
			}
		},
		expectedEnds: partitionExpectedEnds,
		known:        knownPartitionFindingClasses,
	})
}

// TestPartition_AScaleUpUnderAPartitionAboveTheCountComesUpOnTheNewVersion
// holds the picture the model found: 12 prefill and 8 decode under
// RecreatePod at ten percent, version 2 pushed with a partition of 9 on
// the decoder, above its count, so every decoder stays on version 1 while
// the prefill side rolls. The operator scales the decoder to 9. The held
// set counts the ninth decoder among the nine the partition holds while
// it is built, and the create pass builds it on version 2: the decoder
// rests with 8 on version 1 and 1 on version 2 under a partition that
// says all nine stay on version 1. When the new Instance joins version 1
// and stays held, this test fails, and the known class and this lock go
// with it.
func TestPartition_AScaleUpUnderAPartitionAboveTheCountComesUpOnTheNewVersion(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, decodePartition: 9}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.push(fixedImage)
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the roll did not rest with every decoder held: %s", w.picture())
	}
	decode := w.decode()
	if old := status.HeldInstanceCount(w.rows(decode), decode.h.target.Name); old != 8 {
		t.Fatalf("the partition of 9 left %d of 8 decoders on version 1 before the scale: %s", old, w.picture())
	}
	w.apply(scaleMove{kind: moveScale, side: 1, delta: 1})
	w.tick()
	if held := len(w.heldIndices(decode)); held != 9 {
		t.Fatalf("the held set reads %d decoders held a tick after the scale, not all nine: %s", held, w.picture())
	}
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the world did not rest after the scale: %s", w.picture())
	}
	rows := w.rows(decode)
	old := status.HeldInstanceCount(rows, decode.h.target.Name)
	if len(rows) != 9 || old != 8 {
		t.Fatalf("the picture moved: %d of %d decoders run version 1 after the scale under a partition of 9; if the ninth now joins version 1 and stays held, remove the known class and this lock: %s", old, len(rows), w.picture())
	}
	t.Logf("the ninth decoder comes up on version 2 beside 8 held on version 1 under a partition of 9: %s", w.picture())
}

// TestPartition_ARollBackUnderACanaryReturnsEveryInstanceToVersionOne holds
// the engine's picture of a push the operator takes back while a canary
// step stands: 20 prefill and 10 decode, RecreatePod and SurgeThenDrain
// at ten percent, a prefill partition of 2, a canary whose first step
// moves a quarter. Version 2 pushed rests at the step with 5 prefill and
// 3 decoders on version 2 under the step's partitions of 15 and 7. The
// operator pushes version 1 back: the canary's record ends, the unit
// reads RollingBack, the canary projects partition 0 over the operator's
// 2, all 20 and 10 return to version 1, and the unit then reads Stable.
func TestPartition_ARollBackUnderACanaryReturnsEveryInstanceToVersionOne(t *testing.T) {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true, partition: 2}}
	w := newScaleWorld(t, cfg)
	w.reachIdle()
	w.push(fixedImage)
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the canary's first step did not rest: %s", w.picture())
	}
	prefill, decode := w.prefill(), w.decode()
	for _, want := range []struct {
		s   *scaleSide
		old int32
	}{{prefill, 15}, {decode, 7}} {
		if old := status.HeldInstanceCount(w.rows(want.s), want.s.h.target.Name); old != want.old {
			t.Fatalf("%s rests with %d Instances on version 1 at the first step, not %d: %s", want.s.comp, old, want.old, w.picture())
		}
	}
	w.apply(scaleMove{kind: moveRollBack})
	unit := w.isvc.Status.Components[v1beta1.EngineComponent]
	if unit.Canary != nil || unit.RolloutPhase != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the push back left the canary's record standing: phase %s, record %+v", unit.RolloutPhase, unit.Canary)
	}
	for _, s := range []*scaleSide{prefill, decode} {
		if p := partitionValue(w.effectivePartition(s)); p != 0 {
			t.Fatalf("%s rolls back under a partition of %d; the canary projects 0 over the operator's %d while the record is ended", s.comp, p, s.partition)
		}
	}
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the roll back did not rest: %s", w.picture())
	}
	for _, s := range []*scaleSide{prefill, decode} {
		if old := status.HeldInstanceCount(w.rows(s), s.h.target.Name); old != 0 {
			t.Fatalf("%s rests with %d Instances still on version 2 after the push back: %s", s.comp, old, w.picture())
		}
	}
	if phase := w.isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase; phase != v1beta1.RolloutPhaseStable {
		t.Fatalf("the unit reads %s with every Instance back on version 1, not Stable", phase)
	}
	t.Logf("all 20 and 10 back on version 1, the operator's partition of %d not in force during the roll back: %s", prefill.partition, w.picture())
}

// Choosing updates after the operator changes rollout settings.

// This file drives the production engine of a prefill/decode service, and
// in full mode of an engine of hundreds of single-pod Instances, while the
// operator edits the rollout's strategy and budgets at every moment of a
// roll. The tests use the shared scaling model. Its scaleWorld supplies
// a workload.Reconcile loop for each Component on the recovery harness.
// The model also supplies the coordination gates between the Components,
// the follower count of a scaling policy, and the partition that a
// canary step projects. The edits
// are the moves under test, on the prefill side, the decode side or the
// group, at idle, settling, rotating, draining, the last Instance, held
// and a canary step, once or twice in one roll:
//   - the update strategy flipped between SurgeThenDrain, RecreatePod and
//     InPlaceIfPossible, with the budget rewritten onto the field the new
//     strategy uses, with the type alone changed and the old field left
//     standing, or with both fields written;
//   - the side's own maxSurge or maxUnavailable raised or lowered, as a
//     percentage and as a count;
//   - the rolling group's maxSurge and maxUnavailable raised or lowered.
//
// A partition set or cleared, a pause, a roll back, a second push and a
// pod lost ride beside them; seeded random runs mix up to three moves.
// The pairing protocol and the scales are left to the models that drive
// them (the pairing gate model and the scaling model).
//
// Beside the shared world's readings (the attempts in flight against the
// budgets, the version mix, a settled end that is complete, paused or
// held on a spent retry schedule, no two gates waiting on each other)
// three are this model's, read in pods that serve:
//   - serving-below-the-promised-minimum: a side keeps at least its count
//     less the unavailability budget the spec names now serving, the
//     budget being the tighter of the side's own maxUnavailable and the
//     group's; the attempts open when a budget is lowered finish first,
//     and the Instances the world's faults took down are not the roll's.
//   - pods-above-the-surge-ceiling: a side never has more pods than its
//     count plus the surge budget the spec names now, the tighter of the
//     side's own maxSurge and the group's; the replacements open when a
//     budget is lowered finish first.
//   - pods-left-beside-the-roll: at a complete end no pod stands under an
//     index with no row or on a revision the spec does not name for it.
//
// OME_STRATEGY_EDIT_HUNT=full widens the configurations, the moves and
// the bounds; OME_STRATEGY_EDIT_HUNT_ONLY=<text> keeps the configurations
// whose name carries the text.

const (
	strategyEditFullEnv = "OME_STRATEGY_EDIT_HUNT"
	strategyEditOnlyEnv = "OME_STRATEGY_EDIT_HUNT_ONLY"
	// strategyEditFullSample is how many sampled configurations the full
	// run adds to the reference ones; strategyEditFullTickBudget is the
	// most ticks one configuration may spend in full mode, three times the
	// scaling hunt's, so the moves on the large shapes are reached.
	strategyEditFullSample     = 36
	strategyEditFullTickBudget = 24000
	// strategyEditFleetTickBudget is the most ticks an engine of hundreds
	// of single-pod Instances may spend: a tick there costs seconds, since
	// the fake apiserver serialises every pod on every read.
	strategyEditFleetTickBudget = 900
)

func (r scaleRolling) String() string {
	if !r.written {
		return "budgets=configured"
	}
	return fmt.Sprintf("surge=%s unavailable=%s", budgetFieldText(r.surge), budgetFieldText(r.unavailable))
}

// budgetFieldText names a budget field as written: the value, or "unset".
func budgetFieldText(v string) string {
	if v == "" {
		return "unset"
	}
	return v
}

// rollingAsWritten reads a side's rollingUpdate block as written fields:
// what an operator who changes the type alone leaves standing.
func (w *scaleWorld) rollingAsWritten(s *scaleSide) scaleRolling {
	rolling := w.rollingUpdateOf(s)
	out := scaleRolling{written: true}
	if rolling.MaxSurge != nil {
		out.surge = rolling.MaxSurge.String()
	}
	if rolling.MaxUnavailable != nil {
		out.unavailable = rolling.MaxUnavailable.String()
	}
	return out
}

// strategyEditHunt is the model's reading of one world: per side, the
// attempts open at the last edit that the budgets let finish, and the
// clock the readings were taken on.
type strategyEditHunt struct {
	w *scaleWorld
	// clk is the world's clock the readings were taken on; a restore
	// replaces the clock, and the readings start over.
	clk *clocktesting.FakeClock
	// drainsOpen and surgesOpen are, per side, the Instances out of
	// rotation and the replacements in flight when the last edit landed,
	// read in pods; drainRows and surgeRows the same read in rows, the
	// way the engine charges its budgets. A lowered budget lets them
	// finish before it binds.
	drainsOpen map[*scaleSide]int32
	surgesOpen map[*scaleSide]int32
	drainRows  map[*scaleSide]int32
	surgeRows  map[*scaleSide]int32
}

// installStrategyEditHunt puts the model's moves and checks on a world.
func installStrategyEditHunt(w *scaleWorld) {
	h := &strategyEditHunt{w: w}
	h.reset()
	w.moves = h.moves
	w.moreChecks = h.check
	w.endChecks = h.endCheck
	w.openAttempts = h.noteOpen
	w.pastBudget = h.pastBudget
	w.endClass = h.endClass
}

// reset starts the readings over on the world's current clock.
func (h *strategyEditHunt) reset() {
	h.clk = h.w.clk
	h.drainsOpen = map[*scaleSide]int32{}
	h.surgesOpen = map[*scaleSide]int32{}
	h.drainRows = map[*scaleSide]int32{}
	h.surgeRows = map[*scaleSide]int32{}
}

// noteOpen records what a side has in flight as an edit lands: the
// Instances out of rotation and the replacements coming up, which a
// lowered budget lets finish.
func (h *strategyEditHunt) noteOpen(s *scaleSide) {
	if h.clk != h.w.clk {
		h.reset()
	}
	rows := h.w.rows(s)
	h.drainsOpen[s] = max(h.drainsOpen[s], s.h.replicas-h.servingInstances(s))
	h.surgesOpen[s] = max(h.surgesOpen[s], h.extraPods(s)/max(h.w.podsPerInstance(s), 1), escalation.CurrentSurgeInFlight(rows))
	h.drainRows[s] = max(h.drainRows[s], escalation.CurrentUnavailableInFlight(rows))
	h.surgeRows[s] = max(h.surgeRows[s], escalation.CurrentSurgeInFlight(rows))
}

// pastBudget is how many attempts beyond budget the shared budget reading
// allows a side in flight: the attempts open in rows when the last edit
// landed, until the attempts in flight are back inside the budget.
func (h *strategyEditHunt) pastBudget(s *scaleSide, surge bool, budget int32) int32 {
	if h.clk != h.w.clk {
		h.reset()
	}
	rows := h.w.rows(s)
	open, recorded := escalation.CurrentUnavailableInFlight(rows), h.drainRows
	if surge {
		open, recorded = escalation.CurrentSurgeInFlight(rows), h.surgeRows
	}
	if open <= budget {
		recorded[s] = 0
	}
	return max(recorded[s]-budget, 0)
}

// strategyEditFleet reports a configuration of one engine of hundreds of
// single-pod Instances, the shape the budget flips are driven on.
func strategyEditFleet(cfg scaleConfig) bool {
	return cfg.shape.decode == 0 && cfg.shape.prefill >= 100
}

// moves lists the moves tried from a moment: the strategy flips, the
// budget edits and the group budget edits on each side, then the moves
// that ride beside an edit, each listed once. An engine of hundreds
// tries its own shorter list.
func (h *strategyEditHunt) moves(m scaleMoment, full bool) []scaleMove {
	w := h.w
	if strategyEditFleet(w.cfg) {
		return h.fleetMoves(m)
	}
	var out []scaleMove
	for side, s := range w.pair() {
		if !full && side > 0 && m != scaleAtRotating {
			continue
		}
		out = append(out, h.flips(side, s, m, full)...)
		out = append(out, h.budgets(side, s, m, full)...)
	}
	out = append(out, h.groupBudgets(m, full)...)
	out = append(out, h.beside(m, full)...)
	seen := map[string]bool{}
	var kept []scaleMove
	for _, mv := range out {
		if text := mv.String(); !seen[text] {
			seen[text] = true
			kept = append(kept, mv)
		}
	}
	return kept
}

// fleetMoves lists the moves an engine of hundreds tries, while settling
// and rotating: the strategy flipped to each other strategy with the
// budget rewritten and with the type alone changed, and while rotating
// its budget lowered to five percent and raised to a quarter. A budget
// of one Instance on three hundred outruns the tick bound and is left
// to the reference shapes.
func (h *strategyEditHunt) fleetMoves(m scaleMoment) []scaleMove {
	if m != scaleAtSettling && m != scaleAtRotating {
		return nil
	}
	s := h.w.prefill()
	var out []scaleMove
	for _, target := range h.flipTargets(s, m, true) {
		out = append(out, scaleMove{kind: moveStrategy, side: 0, strategy: target},
			scaleMove{kind: moveStrategy, side: 0, strategy: target, budgets: h.w.rollingAsWritten(s)})
	}
	if m != scaleAtRotating {
		return out
	}
	written := h.w.rollingAsWritten(s)
	for _, value := range []string{"5%", "25%"} {
		edited := written
		if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			edited.surge = value
		} else {
			edited.unavailable = value
		}
		out = append(out, scaleMove{kind: moveBudget, side: 0, budgets: edited})
	}
	return out
}

// flipTargets lists the strategies a side may be flipped to: the other
// drain-first or surge strategy always, and InPlaceIfPossible in full
// mode or on a single-pod side while rotating.
func (h *strategyEditHunt) flipTargets(s *scaleSide, m scaleMoment, full bool) []workloadtypes.UpdateStrategyType {
	recreate, surge, inPlace := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyInPlaceIfPossible
	withInPlace := full || (h.w.cfg.shape.pods == 1 && m == scaleAtRotating)
	switch s.strategy {
	case surge:
		if withInPlace {
			return []workloadtypes.UpdateStrategyType{recreate, inPlace}
		}
		return []workloadtypes.UpdateStrategyType{recreate}
	case recreate:
		if withInPlace {
			return []workloadtypes.UpdateStrategyType{surge, inPlace}
		}
		return []workloadtypes.UpdateStrategyType{surge}
	}
	return []workloadtypes.UpdateStrategyType{recreate, surge}
}

// flips lists the strategy flips of a side at a moment: to each target
// with the budget rewritten onto the new strategy's field; with the type
// alone changed, the old field left standing, while settling and rotating
// in bounded mode and always in full mode; with both fields written, and
// the flip taken back once the roll settles, on the prefill side while
// rotating in bounded mode and everywhere in full mode. In bounded mode
// the flip to InPlaceIfPossible comes in its plain form alone.
func (h *strategyEditHunt) flips(side int, s *scaleSide, m scaleMoment, full bool) []scaleMove {
	w := h.w
	both := scaleRolling{written: true, surge: w.cfg.settings.budgetText(), unavailable: w.cfg.settings.budgetText()}
	var out []scaleMove
	for _, target := range h.flipTargets(s, m, full) {
		out = append(out, scaleMove{kind: moveStrategy, side: side, strategy: target})
		if !full && target == workloadtypes.UpdateStrategyInPlaceIfPossible {
			continue
		}
		if full || m == scaleAtSettling || m == scaleAtRotating {
			out = append(out, scaleMove{kind: moveStrategy, side: side, strategy: target, budgets: w.rollingAsWritten(s)})
		}
		if full || (m == scaleAtRotating && side == 0) {
			out = append(out, scaleMove{kind: moveStrategy, side: side, strategy: target, budgets: both},
				scaleMove{kind: moveStrategyTwice, side: side, strategy: target, strategy2: s.strategy})
		}
	}
	return out
}

// budgetValues lists the values a budget edit writes on the field a
// side's strategy uses at a moment: lowered to one Instance and raised
// to a quarter in bounded mode, the raise alone at idle and at a canary
// step and the lowering alone at the last Instance and held; in full
// mode one and two Instances, five, twenty-five, fifty and a hundred
// percent, and half the count as a count.
func (h *strategyEditHunt) budgetValues(s *scaleSide, m scaleMoment, full bool) []string {
	if full {
		return []string{"1", "2", "5%", "25%", "50%", "100%", fmt.Sprint(max(s.h.replicas/2, 1))}
	}
	switch m {
	case scaleAtSettling, scaleAtRotating, scaleAtDraining:
		return []string{"1", "25%"}
	case scaleAtIdle, scaleAtCanaryStep:
		return []string{"25%"}
	}
	return []string{"1"}
}

// budgets lists the budget edits of a side at a moment: each value on
// the field the strategy uses, the other field left as written (the
// decode side's lowering alone in bounded mode); and the other field
// written at one Instance beside it, on the prefill side while rotating
// in bounded mode and always in full mode, since under SurgeThenDrain
// the unavailability budget caps the drains and under a drain-first
// strategy the surge budget caps nothing until the strategy flips.
func (h *strategyEditHunt) budgets(side int, s *scaleSide, m scaleMoment, full bool) []scaleMove {
	written := h.w.rollingAsWritten(s)
	surges := s.strategy == workloadtypes.UpdateStrategySurgeThenDrain
	values := h.budgetValues(s, m, full)
	if !full && side > 0 {
		values = values[:1]
	}
	var out []scaleMove
	for _, value := range values {
		edited := written
		if surges {
			edited.surge = value
		} else {
			edited.unavailable = value
		}
		out = append(out, scaleMove{kind: moveBudget, side: side, budgets: edited})
	}
	if full || (m == scaleAtRotating && side == 0) {
		other := written
		if surges {
			other.unavailable = "1"
		} else {
			other.surge = "1"
		}
		out = append(out, scaleMove{kind: moveBudget, side: side, budgets: other})
	}
	return out
}

// groupBudgets lists the rolling group's budget edits at a moment, when
// the configuration has a rolling group: one Instance and half in bounded
// mode while rotating; one Instance, five, twenty-five, fifty and a
// hundred percent everywhere in full mode.
func (h *strategyEditHunt) groupBudgets(m scaleMoment, full bool) []scaleMove {
	groups := h.w.isvc.Spec.Rollout.Groups
	if len(groups) == 0 || groups[0].RollingUpdate == nil {
		return nil
	}
	values := []string{"1", "50%"}
	switch {
	case full:
		values = []string{"1", "5%", "25%", "50%", "100%"}
	case m != scaleAtRotating:
		return nil
	}
	var out []scaleMove
	for _, value := range values {
		out = append(out, scaleMove{kind: moveGroupBudget, text: value})
	}
	return out
}

// beside lists the moves that ride beside an edit at a moment, for the
// random runs to mix with the edits: in bounded mode a partition of half
// the prefill count, a pause, a roll back, a second push and a pod lost
// on the prefill side's oldest Instance while rotating, a roll back
// while settling and a second push at the last Instance; in full mode
// the partition set and cleared, the pause, the roll back, the second
// push and the world's losses on both sides at every moment.
func (h *strategyEditHunt) beside(m scaleMoment, full bool) []scaleMove {
	w := h.w
	prefill := w.prefill()
	half := scaleMove{kind: movePartition, side: 0, delta: prefill.h.replicas / 2}
	pause := scaleMove{kind: movePause, side: 0, delta: 0}
	var out []scaleMove
	if !full {
		switch m {
		case scaleAtRotating:
			out = append(out, half, pause, scaleMove{kind: moveRollBack}, scaleMove{kind: movePush})
			if idx := w.lossIndices(prefill); len(idx) > 0 {
				out = append(out, scaleMove{kind: moveLosePod, side: 0, index: idx[0]})
			}
		case scaleAtSettling:
			out = append(out, scaleMove{kind: moveRollBack})
		case scaleAtLast:
			out = append(out, scaleMove{kind: movePush})
		}
		return out
	}
	out = append(out, half, scaleMove{kind: movePartition, side: 0, delta: 0}, pause)
	if m != scaleAtIdle {
		out = append(out, scaleMove{kind: moveRollBack}, scaleMove{kind: movePush})
	}
	for side, s := range w.pair() {
		for _, idx := range w.lossIndices(s) {
			out = append(out, scaleMove{kind: moveLosePod, side: side, index: idx}, scaleMove{kind: moveLoseNode, side: side, index: idx})
			if w.cfg.shape.pods > 1 {
				out = append(out, scaleMove{kind: moveLoseMember, side: side, index: idx})
			}
		}
	}
	return out
}

// check runs the model's per-tick readings on every side.
func (h *strategyEditHunt) check() {
	if h.clk != h.w.clk {
		h.reset()
	}
	for _, s := range h.w.sides {
		h.checkServingMinimum(s)
		h.checkSurgeCeiling(s)
	}
}

// groupPacing is the rolling group's pacing a side rolls under, as the
// gates read it now; false when the side rolls in no rolling group.
func (h *strategyEditHunt) groupPacing(s *scaleSide) (v1beta1.CoordinationPacing, bool) {
	groups := coordination.ResolveGroups(rollout.EffectiveCoordination(h.w.isvc, rollout.Policies{}), h.w.defaults)
	group, ok := coordination.MembershipFor(groups, s.component())
	if !ok || group.Policy != v1beta1.CoordinationPolicyRollingUpdate {
		return v1beta1.CoordinationPacing{}, false
	}
	return group.Pacing, true
}

// tighter is the tighter of two budgets, where a negative one is no
// budget at all.
func tighter(a, b int32) int32 {
	switch {
	case a < 0:
		return b
	case b < 0:
		return a
	}
	return min(a, b)
}

// budgetOf resolves one budget field against a count the way the API
// documents it: a count as written, a percentage rounded up; negative
// when the field is unset. The model does its own arithmetic here so
// the engine's budget helpers stay the thing under test.
func budgetOf(field *intstr.IntOrString, n int32) int32 {
	if field == nil {
		return -1
	}
	return utils.ScaledCountFromIntOrString(field, n, true)
}

// promisedUnavailable is the most Instances of a side the spec lets the
// roll keep out of rotation now: the tighter of the side's own
// maxUnavailable and the rolling group's, or negative when neither names
// one.
func (h *strategyEditHunt) promisedUnavailable(s *scaleSide) int32 {
	n := s.h.replicas
	own := budgetOf(s.h.lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable, n)
	pacing, ok := h.groupPacing(s)
	if !ok {
		return own
	}
	return tighter(own, budgetOf(pacing.MaxUnavailable, n))
}

// promisedSurge is the most extra Instances' worth of pods the spec lets
// a side carry now: the tighter of the side's own maxSurge and the
// rolling group's, or negative when neither names one.
func (h *strategyEditHunt) promisedSurge(s *scaleSide) int32 {
	n := s.h.replicas
	own := budgetOf(s.h.lifecycle.UpdateStrategy.RollingUpdate.MaxSurge, n)
	pacing, ok := h.groupPacing(s)
	if !ok {
		return own
	}
	return tighter(own, budgetOf(pacing.MaxSurge, n))
}

// servesAFullSet reports an Instance served by the pods under one index:
// one full pod set, all Ready and in the serving gate, on one image.
func (h *strategyEditHunt) servesAFullSet(s *scaleSide, pods []*corev1.Pod) bool {
	byImage := map[string][]*corev1.Pod{}
	for _, pod := range pods {
		image := podImage(pod)
		byImage[image] = append(byImage[image], pod)
	}
	for _, set := range byImage {
		if h.w.servingSet(s, set) {
			return true
		}
	}
	return false
}

// podImage is the image a pod's first container runs.
func podImage(pod *corev1.Pod) string {
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	return pod.Spec.Containers[0].Image
}

// servingInstances counts the Instances of a side in rotation: a row
// that is not leaving and not a replacement gang's slot, served by its
// own pods or by the replacement gang its surge builds.
func (h *strategyEditHunt) servingInstances(s *scaleSide) int32 {
	w := h.w
	byIndex := w.livePodsByIndex(s)
	var n int32
	for _, r := range w.rows(s) {
		if replacementOrLeaving(r) {
			continue
		}
		if h.servesAFullSet(s, byIndex[r.Index]) {
			n++
			continue
		}
		if r.Operation != nil && r.Operation.SurgeIndex != nil && h.servesAFullSet(s, byIndex[*r.Operation.SurgeIndex]) {
			n++
		}
	}
	return n
}

// faultedDown counts the Instances a fault of this run took pods from
// that are not in rotation now: their outage is the world's, not the
// roll's.
func (h *strategyEditHunt) faultedDown(s *scaleSide) int32 {
	byIndex := h.w.livePodsByIndex(s)
	var n int32
	for idx := range h.w.faulted[s] {
		if !h.servesAFullSet(s, byIndex[idx]) {
			n++
		}
	}
	return n
}

// extraPods counts a side's live pods beyond one full set per Instance
// of its count.
func (h *strategyEditHunt) extraPods(s *scaleSide) int32 {
	return max(int32(len(s.h.livePods()))-s.h.replicas*h.w.podsPerInstance(s), 0)
}

// checkServingMinimum holds a side to the serving minimum the spec
// promises: its count less the unavailability budget named now, less the
// Instances the world's faults took down. The attempts open when the
// budget was lowered finish first: until the Instances out of rotation
// are back inside the new budget, the count open at the edit is allowed.
func (h *strategyEditHunt) checkServingMinimum(s *scaleSide) {
	promised := h.promisedUnavailable(s)
	if promised < 0 || h.w.scaled {
		return
	}
	n := s.h.replicas
	down := n - h.servingInstances(s) - h.faultedDown(s)
	if h.drainsOpen[s] > promised && down <= promised {
		h.drainsOpen[s] = 0
	}
	if allowed := max(promised, h.drainsOpen[s]); down > allowed {
		h.w.note("serving-below-the-promised-minimum", "%s has %d of %d Instances out of rotation; the spec promises at most %d (own %s, group %s): %s",
			s.comp, down, n, allowed, h.w.rollingAsWritten(s), h.groupBudgetText(s), h.w.picture())
	}
}

// checkSurgeCeiling holds a side's live pods under its count plus the
// surge budget named now. The replacements open when the budget was
// lowered finish first.
func (h *strategyEditHunt) checkSurgeCeiling(s *scaleSide) {
	promised := h.promisedSurge(s)
	if promised < 0 || h.w.scaled {
		return
	}
	per := max(h.w.podsPerInstance(s), 1)
	extra := (h.extraPods(s) + per - 1) / per
	if h.surgesOpen[s] > promised && extra <= promised {
		h.surgesOpen[s] = 0
	}
	if allowed := max(promised, h.surgesOpen[s]); extra > allowed {
		h.w.note("pods-above-the-surge-ceiling", "%s has %d extra Instances' worth of pods beside its %d; the spec allows at most %d (own %s, group %s): %s",
			s.comp, extra, s.h.replicas, allowed, h.w.rollingAsWritten(s), h.groupBudgetText(s), h.w.picture())
	}
}

// groupBudgetText names the rolling group's budgets as the gates read
// them now, or says the side rolls in no rolling group.
func (h *strategyEditHunt) groupBudgetText(s *scaleSide) string {
	pacing, ok := h.groupPacing(s)
	if !ok {
		return "none"
	}
	return fmt.Sprintf("surge=%s unavailable=%s", pacing.MaxSurge.String(), pacing.MaxUnavailable.String())
}

// endClass names the two ends the model knows by their exact picture, so
// every other hold with no way out keeps its own class: a side held by
// the lockstep beside a peer resting at its partition, and in-place
// attempts standing on pods whose node stopped reporting.
func (h *strategyEditHunt) endClass(class string) string {
	switch {
	case class == "holds-for-good" && h.heldByTheLockstepAtThePeersPartition():
		return "held-by-the-lockstep-at-the-peers-partition"
	case class == "stands-still-without-a-hold" && h.inPlaceAttemptsStandOnLostNodes():
		return "in-place-attempt-stands-on-a-lost-node"
	}
	return class
}

// heldByTheLockstepAtThePeersPartition reports a side holding on the
// lockstep ("would outpace") while every other side of the pair rests
// complete with a partition holding Instances on the old version.
func (h *strategyEditHunt) heldByTheLockstepAtThePeersPartition() bool {
	w := h.w
	onLockstep, peerAtPartition := false, false
	for _, s := range w.pair() {
		if w.sideComplete(s) {
			if partitionValue(w.effectivePartition(s)) > 0 && status.HeldInstanceCount(w.rows(s), s.h.target.Name) > 0 {
				peerAtPartition = true
			}
			continue
		}
		hold := s.h.hold
		if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRatio || !strings.Contains(hold.Reason, "outpace") {
			return false
		}
		onLockstep = true
	}
	return onLockstep && peerAtPartition
}

// inPlaceAttemptsStandOnLostNodes reports that every side still rolling
// names no hold and stands only on in-place attempts whose pods sit on a
// node that stopped reporting.
func (h *strategyEditHunt) inPlaceAttemptsStandOnLostNodes() bool {
	w := h.w
	found := false
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		if s.h.hold != nil {
			return false
		}
		byIndex := w.livePodsByIndex(s)
		for _, r := range w.rows(s) {
			if r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil {
				continue
			}
			if r.Operation == nil || r.Operation.Type != workloadtypes.InstanceOperationUpdate || r.Operation.Step != workloadtypes.UpdateStepInPlace {
				return false
			}
			for _, pod := range byIndex[r.Index] {
				if !s.h.deadNodes[pod.Spec.NodeName] {
					return false
				}
			}
			found = true
		}
	}
	return found
}

// endCheck reads a complete settled end: every live pod stands under an
// index with a row and runs the image the spec names for it, unless the
// partition holds its Instance.
func (h *strategyEditHunt) endCheck() {
	w := h.w
	for _, s := range w.sides {
		indices := map[int32]bool{}
		for _, r := range w.rows(s) {
			indices[r.Index] = true
		}
		held := w.heldIndices(s)
		for _, pod := range s.h.livePods() {
			idx, ok := query.InstanceIdxFromLabels(pod)
			switch {
			case !ok || !indices[idx]:
				w.note("pods-left-beside-the-roll", "%s pod %s stands under an index with no row at a complete end: %s", s.comp, pod.Name, w.picture())
			case podImage(pod) != s.image && !held[idx]:
				w.note("pods-left-beside-the-roll", "%s pod %s runs %s at a complete end while the spec names %s: %s", s.comp, pod.Name, scaleImageShort(podImage(pod)), scaleImageShort(s.image), w.picture())
			}
		}
	}
}

// strategyEditReferenceConfigs are the configurations every run explores:
// the reference shapes under their reference settings, each side
// on SurgeThenDrain, RecreatePod or InPlaceIfPossible.
func strategyEditReferenceConfigs() []scaleConfig {
	recreate, surge, inPlace := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyInPlaceIfPossible
	return []scaleConfig{
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: recreate, maintainRatio: true}},
		{shape: scaleShape{15, 15, 1}, settings: scaleSettings{prefill: recreate, decode: surge, keepRatio: true, firstSide: v1beta1.DecoderComponent}},
		{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: surge, decode: surge, canary: true}},
		{shape: scaleShape{24, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, partition: 2}},
		{shape: scaleShape{30, 10, 1}, settings: scaleSettings{prefill: surge, decode: surge, policy: true}},
		{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}},
		{shape: scaleShape{12, 4, 4}, settings: scaleSettings{prefill: recreate, decode: recreate}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, router: true}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: inPlace, decode: inPlace}},
	}
}

// strategyEditConfigs lists the configurations of a run: the reference
// ones, and in full mode an engine of five hundred single-pod Instances
// under SurgeThenDrain and engines of three hundred under RecreatePod and
// InPlaceIfPossible for the budget flips, and a seeded sample of the
// product of shapes, gang sizes, strategy pairs and settings.
func strategyEditConfigs(full bool) []scaleConfig {
	configs := strategyEditReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge, inPlace := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyInPlaceIfPossible
	configs = append(configs,
		scaleConfig{shape: scaleShape{500, 0, 1}, settings: scaleSettings{prefill: surge, decode: surge}},
		scaleConfig{shape: scaleShape{300, 0, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}},
		scaleConfig{shape: scaleShape{300, 0, 1}, settings: scaleSettings{prefill: inPlace, decode: inPlace}},
	)
	shapes := [][2]int32{{12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}
	pods := []int32{1, 2, 4, 8}
	strategies := [][2]workloadtypes.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}, {inPlace, inPlace}, {surge, inPlace}}
	variants := []scaleSettings{
		{},
		{maintainRatio: true},
		{keepRatio: true},
		{keepRatio: true, firstSide: v1beta1.DecoderComponent},
		{keepRatio: true, firstSide: v1beta1.EngineComponent},
		{partition: 2},
		{canary: true},
		{policy: true},
		{router: true},
		{sequential: true},
		{blueGreen: true},
		{maintainRatio: true, policy: true},
	}
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	var all []scaleConfig
	for _, shape := range shapes {
		for _, p := range pods {
			if (shape[0]+shape[1])*p > scaleFullPodCeiling {
				continue
			}
			for _, pair := range strategies {
				for _, variant := range variants {
					settings := variant
					settings.prefill, settings.decode = pair[0], pair[1]
					cfg := scaleConfig{shape: scaleShape{shape[0], shape[1], p}, settings: settings}
					if !seen[cfg.String()] {
						seen[cfg.String()] = true
						all = append(all, cfg)
					}
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if len(all) > strategyEditFullSample {
		all = all[:strategyEditFullSample]
	}
	return append(configs, all...)
}

// knownStrategyEditFindingClasses are the finding classes the model shows
// at present: the end endClass names after the lockstep, and the
// shared world's pictures of the version mix after a move that re-plans
// the batches, which a strategy or budget edit is one of. A finding in a
// known class is reported and does not fail the run; a change of
// behaviour removes its entry and the lock test that holds the picture.
var knownStrategyEditFindingClasses = strategyEditKnownClasses()

func strategyEditKnownClasses() map[string]string {
	out := map[string]string{
		"held-by-the-lockstep-at-the-peers-partition": "under the ratio rule the lockstep reads a peer's share over all its Instances, not over the ones its partition lets the roll move, so a side patched in place beside a peer resting at its partition holds on the lockstep's outpace reason for as long as the partition stands; the batch step plans over the movable Instances and the lockstep does not (held by TestStrategyEdit_APartitionOnThePeerHoldsAnInPlaceSideUnderTheRatioRule)",
	}
	for class, picture := range knownScaleFindingClasses {
		out[class] = strings.Replace(picture, "(a resize, a partition, a roll back)", "(a resize, a partition, a roll back, a strategy or budget edit)", 1)
	}
	return out
}

// TestStrategyEdit_EveryEditLeavesTheRollAWayOut explores every
// configuration: the strategy flipped, the side's budgets or the group's
// raised or lowered at any moment of a roll, once or twice, beside a
// partition, a pause, a roll back, a second push or a pod lost, leaves a
// roll that finishes on the version the spec names, holds on a spent
// retry schedule, or waits paused; with every side inside the serving
// minimum and under the surge ceiling the spec names now, and no pod
// left beside the roll.
func TestStrategyEdit_EveryEditLeavesTheRollAWayOut(t *testing.T) {
	full, only := scaleHuntMode(strategyEditFullEnv, strategyEditOnlyEnv)
	runScaleHunt(t, scaleHunt{
		full:    full,
		runs:    scaleHuntRuns(full),
		configs: keepScaleConfigs(strategyEditConfigs(full), func(scaleConfig) bool { return true }, only),
		setup: func(w *scaleWorld) {
			installStrategyEditHunt(w)
			switch {
			case strategyEditFleet(w.cfg):
				w.tickBudget = strategyEditFleetTickBudget
			case full:
				w.tickBudget = strategyEditFullTickBudget
			}
		},
		expectedEnds: scaleExpectedEnds,
		known:        knownStrategyEditFindingClasses,
	})
}

// Keeping ten of twenty engines on the old version prevents the eighth decoder update.
// The ratio wait names the engine partition so the operator knows how to allow more updates.
func TestStrategyEdit_APartitionOnThePeerHoldsAnInPlaceSideUnderTheRatioRule(t *testing.T) {
	inPlace := workloadtypes.UpdateStrategyInPlaceIfPossible
	cfg := scaleConfig{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: inPlace, decode: inPlace, maintainRatio: true, policy: true}}
	w := newScaleWorld(t, cfg)
	installStrategyEditHunt(w)
	w.reachIdle()
	w.apply(scaleMove{kind: movePartition, side: 0, delta: 10})
	w.push(fixedImage)
	settled := w.playOut(scaleTickBound(false))
	prefill, decode := w.prefill(), w.decode()
	if !settled || !w.sideComplete(prefill) {
		t.Fatalf("the prefill side did not rest at its partition: settled=%t %s", settled, w.picture())
	}
	if w.sideComplete(decode) {
		t.Fatalf("the picture moved: the decoder finished beside a prefill side resting at its partition; remove the known class and this lock: %s", w.picture())
	}
	hold := decode.h.hold
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRatio || !strings.Contains(hold.Reason, "outpace") {
		t.Fatalf("the picture moved: the decoder stands on %v, not on the lockstep: %s", hold, w.picture())
	}
	for _, want := range []string{
		"The engine partition of 10 keeps 10 of 20 instances on the old version.",
		"Lower that partition to let more engine instances update.",
	} {
		if !strings.Contains(hold.Reason, want) {
			t.Fatalf("the hold must name the partition that rests the peer (want %q): %s", want, hold.Reason)
		}
	}
	checkVersions := func(s *scaleSide, wantNew, wantOld int32) {
		t.Helper()
		open, updated, old, _ := w.rollCounts(s)
		if open != 0 || updated != wantNew || old != wantOld {
			t.Fatalf("%s has %d updating, %d on version 2 and %d on version 1. Want 0, %d and %d.", s.comp, open, updated, old, wantNew, wantOld)
		}
		t.Logf("%s has %d instances on version 2 and %d on version 1.", s.comp, updated, old)
	}
	checkVersions(prefill, 10, 10)
	checkVersions(decode, 7, 3)
	for _, step := range []struct{ partition, engines, decoders int32 }{{9, 11, 7}, {8, 12, 8}, {0, 20, 10}} {
		w.apply(scaleMove{kind: movePartition, side: 0, delta: step.partition})
		if !w.playOut(scaleTickBound(false)) {
			t.Fatalf("the roll did not settle after lowering the engine partition to %d: %s", step.partition, w.picture())
		}
		checkVersions(prefill, step.engines, 20-step.engines)
		checkVersions(decode, step.decoders, 10-step.decoders)
	}
}

// TestStrategyEdit_AnInPlaceAttemptOnAPodWhoseNodeStoppedReportingIsRebuilt
// holds the rule: 12 prefill and 8 decode patched in place at ten
// percent, with a force-delete policy that clears a pod whose node
// stopped reporting after five minutes. The node under the prefill
// side's last Instance stops reporting, and the operator pushes version
// 2. Every Instance on a live node moves; the Instances on the lost node
// open their in-place attempt, which removes their pods once the node
// has been unreachable for the policy's threshold and rebuilds them on
// a live node. The roll finishes on version 2 with every pod on a node
// that reports.
func TestStrategyEdit_AnInPlaceAttemptOnAPodWhoseNodeStoppedReportingIsRebuilt(t *testing.T) {
	inPlace := workloadtypes.UpdateStrategyInPlaceIfPossible
	cfg := scaleConfig{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: inPlace, decode: inPlace}}
	w := newScaleWorld(t, cfg)
	installStrategyEditHunt(w)
	w.reachIdle()
	prefill := w.prefill()
	w.apply(scaleMove{kind: moveLoseNode, side: 0, index: prefill.h.replicas - 1})
	w.push(fixedImage)
	if !w.playOut(scaleTickBound(false)) || !w.complete() {
		t.Fatalf("the roll did not finish past the lost node: %s", w.picture())
	}
	for _, s := range w.sides {
		for _, pod := range s.h.livePods() {
			if s.h.deadNodes[pod.Spec.NodeName] {
				t.Fatalf("%s pod %s still stands on node %s, which stopped reporting: %s", s.comp, pod.Name, pod.Spec.NodeName, w.picture())
			}
		}
	}
	t.Logf("the roll finished on version 2 with every pod on a node that reports: %s", w.picture())
}

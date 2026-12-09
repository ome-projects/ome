package workload

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// Building the desired set of instances.

func intPtr(v int) *int    { return &v }
func boolPtr(v bool) *bool { return &v }
func restartPolicyPtr(v types.RestartPolicy) *types.RestartPolicy {
	return &v
}
func readyPolicyPtr(v types.InstanceReadyPolicy) *types.InstanceReadyPolicy {
	return &v
}

func TestExplicitZeroReplicas(t *testing.T) {
	for _, tt := range []struct {
		name      string
		replicas  int32
		allowZero bool
		want      int32
	}{
		{name: "unresolved zero retains fallback", want: 1},
		{name: "explicit zero", allowZero: true},
		{name: "positive count", replicas: 2, want: 2},
		{name: "positive count with zero floor", replicas: 2, allowZero: true, want: 2},
		{name: "negative retains fallback", replicas: -1, want: 1},
		{name: "negative is not zero", replicas: -1, allowZero: true, want: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			desired := types.WorkloadDesiredSpec{Replicas: tt.replicas, AllowZeroReplicas: tt.allowZero}
			got, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got.Replicas); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(int(tt.want), len(got.Instances)); diff != "" {
				t.Fatalf("initial instances: %s", diff)
			}
		})
	}
}

// TestBuildPlan_MultiPodEmitsLeaderWorkerRunners pins the multi-pod
// layout: one leader runner of size 1 plus one worker runner of size
// WorkerSize.
func TestBuildPlan_MultiPodEmitsLeaderWorkerRunners(t *testing.T) {
	desired := multiPodDesired(2, 3, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got, want := plan.Replicas, int32(2); got != want {
		t.Errorf("Replicas: got %d want %d", got, want)
	}
	if got, want := len(plan.Instances), 2; got != want {
		t.Fatalf("len(Instances): got %d want %d", got, want)
	}
	for i, inst := range plan.Instances {
		if int(inst.Index) != i {
			t.Errorf("Instances[%d].Index: got %d want %d", i, inst.Index, i)
		}
		want := []types.RunnerPlan{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: 3},
		}
		if diff := cmp.Diff(want, inst.Runners); diff != "" {
			t.Errorf("Instances[%d].Runners mismatch (-want +got):\n%s", i, diff)
		}
	}
}

// TestBuildPlan_MultiPodDefaults pins the defaults for multi-pod
// Instances: RestartPolicy=RecreateInstance, ReadyPolicy=AllPodReady.
// Single-pod defaults stay None for both.
func TestBuildPlan_MultiPodDefaults(t *testing.T) {
	desired := multiPodDesired(1, 1, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.RestartPolicy != types.RestartPolicyRecreateInstance {
		t.Errorf("RestartPolicy: got %q want RecreateInstanceOnPodRestart", plan.RestartPolicy)
	}
	if plan.ReadyPolicy != types.InstanceReadyPolicyAllPodReady {
		t.Errorf("ReadyPolicy: got %q want AllPodReady", plan.ReadyPolicy)
	}
}

func TestBuildPlan_ProjectsPausedCircuitBreaker(t *testing.T) {
	desired := multiPodDesired(1, 1, types.Lifecycle{})
	desired.Paused = true

	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !plan.Paused {
		t.Fatal("Paused: got false want true")
	}
}

// TestBuildPlan_MultiPodWithZeroWorkerSize confirms WorkerSize=0 still
// produces leader+worker entries; the webhook validator rejects orphan
// leader without worker.size>0, but BuildPlan stays defensive.
func TestBuildPlan_MultiPodWithZeroWorkerSize(t *testing.T) {
	desired := multiPodDesired(1, 0, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got, want := len(plan.Instances[0].Runners), 2; got != want {
		t.Fatalf("Runners length: got %d want %d (leader + worker even if size=0)", got, want)
	}
	if plan.Instances[0].Runners[0].Size != 1 || plan.Instances[0].Runners[0].Name != "leader" {
		t.Errorf("leader runner shape: got %+v", plan.Instances[0].Runners[0])
	}
	if plan.Instances[0].Runners[1].Size != 0 || plan.Instances[0].Runners[1].Name != "worker" {
		t.Errorf("worker runner shape: got %+v", plan.Instances[0].Runners[1])
	}
}

func TestBuildPlan_SinglePod_DefaultsFromDefaulter(t *testing.T) {
	// Simulates a WorkloadDesiredSpec produced by an adapter whose source
	// went through the mutating webhook defaulter — lifecycle is fully
	// populated.
	desired := singlePodDesired(2, types.Lifecycle{
		RestartPolicy: restartPolicyPtr(types.RestartPolicyNone),
		ReadyPolicy:   readyPolicyPtr(types.InstanceReadyPolicyNone),
		UpdateStrategy: &types.UpdateStrategy{
			Type: types.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &types.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: boolPtr(true),
			},
		},
		InstanceReadyTimeout: &metav1.Duration{Duration: 30 * time.Minute},
		MigrationPolicy:      &types.MigrationPolicy{Mode: types.MigrationModeAuto},
	})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		RestartPolicy: types.RestartPolicyNone,
		UpdateStrategy: types.UpdateStrategy{
			Type: types.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &types.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: boolPtr(true),
			},
		},
		ReadyPolicy:          types.InstanceReadyPolicyNone,
		InstanceReadyTimeout: 30 * time.Minute,
		MigrationMode:        types.MigrationModeAuto,
		Runners:              []types.RunnerPlan{{Name: "default", Size: 1}},
	}
	if diff := cmp.Diff(want, plan); diff != "" {
		t.Fatalf("plan mismatch (-want +got):\n%s", diff)
	}
}

func TestBuildPlan_SinglePod_InlineDefaultsWhenWebhookSkipped(t *testing.T) {
	// Simulates a pre-defaulter object — adapter projected an empty
	// lifecycle. BuildPlan applies the same defaults inline, except for the
	// readiness window, which is operator configuration the adapter overlays.
	desired := singlePodDesired(1, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.Replicas != 1 {
		t.Errorf("Replicas: got %d want 1", plan.Replicas)
	}
	if plan.RestartPolicy != types.RestartPolicyNone {
		t.Errorf("RestartPolicy: got %q want None", plan.RestartPolicy)
	}
	if plan.ReadyPolicy != types.InstanceReadyPolicyNone {
		t.Errorf("ReadyPolicy: got %q want None", plan.ReadyPolicy)
	}
	if plan.UpdateStrategy.Type != types.UpdateStrategySurgeThenDrain {
		t.Errorf("UpdateStrategy.Type: got %q want SurgeThenDrain (default)", plan.UpdateStrategy.Type)
	}
	if plan.UpdateStrategy.InPlaceUpdateStrategy == nil ||
		plan.UpdateStrategy.InPlaceUpdateStrategy.MarkNotReadyDuringLifecycle == nil ||
		!*plan.UpdateStrategy.InPlaceUpdateStrategy.MarkNotReadyDuringLifecycle {
		t.Errorf("gracePeriodSeconds: got %+v want 30", plan.UpdateStrategy.InPlaceUpdateStrategy)
	}
	if plan.InstanceReadyTimeout != 0 {
		t.Errorf("InstanceReadyTimeout: got %v want 0 (no per-resource window; the adapter overlays the operator's)", plan.InstanceReadyTimeout)
	}
	if plan.MigrationMode != types.MigrationModeAuto {
		t.Errorf("MigrationMode: got %q want auto", plan.MigrationMode)
	}
}

func TestBuildPlan_ReplicaCount(t *testing.T) {
	tests := []struct {
		name   string
		minRep *int
		want   int32
	}{
		{name: "nil MinReplicas defaults to 1", minRep: nil, want: 1},
		{name: "zero MinReplicas defaults to 1", minRep: intPtr(0), want: 1},
		{name: "explicit 1", minRep: intPtr(1), want: 1},
		{name: "explicit 4", minRep: intPtr(4), want: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rep int32
			if tt.minRep != nil {
				rep = int32(*tt.minRep)
			}
			desired := singlePodDesired(rep, types.Lifecycle{})
			plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if plan.Replicas != tt.want {
				t.Errorf("Replicas: got %d want %d", plan.Replicas, tt.want)
			}
			if int32(len(plan.Instances)) != tt.want {
				t.Errorf("len(Instances): got %d want %d", len(plan.Instances), tt.want)
			}
			for i, inst := range plan.Instances {
				if inst.Index != int32(i) {
					t.Errorf("Instances[%d].Index: got %d", i, inst.Index)
				}
				if len(inst.Runners) != 1 ||
					inst.Runners[0].Name != "default" ||
					inst.Runners[0].Size != 1 {
					t.Errorf("Instances[%d].Runners: got %+v want [{default 1}]", i, inst.Runners)
				}
			}
		})
	}
}

func TestBuildPlan_IncarnationDefaultsToOneOnFirstReconcile(t *testing.T) {
	// Observed state has no InstanceStatuses — every Instance gets
	// Incarnation=1.
	desired := singlePodDesired(3, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, inst := range plan.Instances {
		if inst.Incarnation != 1 {
			t.Errorf("Instances[%d].Incarnation: got %d want 1", inst.Index, inst.Incarnation)
		}
	}
}

func TestBuildPlan_IncarnationPreservedFromStatus(t *testing.T) {
	// Observed state carries InstanceStatuses with explicit Incarnations —
	// BuildPlan reads them back instead of resetting to 1.
	desired := singlePodDesired(2, types.Lifecycle{})
	observed := types.WorkloadObservedState{
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 4},
			{Index: 1, Incarnation: 2},
		},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[int32]int64{0: 4, 1: 2}
	for _, inst := range plan.Instances {
		if got := inst.Incarnation; got != want[inst.Index] {
			t.Errorf("Instances[%d].Incarnation: got %d want %d", inst.Index, got, want[inst.Index])
		}
	}
}

func TestBuildPlan_IncarnationScopedToWorkload(t *testing.T) {
	// The observed state is per-workload now (Source.ObservedState
	// returns only this Component's statuses), so cross-Component leakage
	// is impossible at the call site. The test pins the BuildPlan contract:
	// no InstanceStatuses → default to 1 for every Instance.
	desired := singlePodDesired(1, types.Lifecycle{})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.Instances[0].Incarnation != 1 {
		t.Errorf("Engine[0].Incarnation: got %d want 1", plan.Instances[0].Incarnation)
	}
}

func TestBuildPlan_RestartPolicyExplicitWinsOverDefault(t *testing.T) {
	desired := singlePodDesired(0, types.Lifecycle{
		RestartPolicy: restartPolicyPtr(types.RestartPolicyRecreateInstance),
	})
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Single-pod defaults to None; an explicit RecreateInstance must win.
	if plan.RestartPolicy != types.RestartPolicyRecreateInstance {
		t.Errorf("RestartPolicy: got %q want RecreateInstanceOnPodRestart", plan.RestartPolicy)
	}
}

func TestLowestUnusedIndex(t *testing.T) {
	used := map[int32]struct{}{0: {}, 1: {}, 3: {}}
	for _, tc := range []struct {
		from, want int32
	}{
		{from: 0, want: 2},
		{from: 2, want: 2},
		{from: 3, want: 4},
		{from: 5, want: 5},
	} {
		if got := lowestUnusedIndex(used, tc.from); got != tc.want {
			t.Errorf("from %d: got %d want %d", tc.from, got, tc.want)
		}
	}
	if got := lowestUnusedIndex(map[int32]struct{}{}, 0); got != 0 {
		t.Errorf("empty set: got %d want 0", got)
	}
}

// TestInstancePlanIndices_ScaleUpTakesTheLowestUnusedIndexesInOrder: the
// slots a scale-up adds take the lowest unused indexes, lowest first,
// whatever holes the recorded rows leave. Rows 0, 1, 3 and 7 serve; each
// step of the count from 5 to 10 adds the next index of 2, 4, 5, 6, 8, 9.
// The index is in the pod's name, so the sequence is part of what an
// operator sees.
func TestInstancePlanIndices_ScaleUpTakesTheLowestUnusedIndexesInOrder(t *testing.T) {
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 3, Phase: types.InstancePhaseReady},
		{Index: 7, Phase: types.InstancePhaseReady},
	}
	for _, tc := range []struct {
		replicas int32
		want     []int32
	}{
		{replicas: 4, want: []int32{0, 1, 3, 7}},
		{replicas: 5, want: []int32{0, 1, 2, 3, 7}},
		{replicas: 6, want: []int32{0, 1, 2, 3, 4, 7}},
		{replicas: 7, want: []int32{0, 1, 2, 3, 4, 5, 7}},
		{replicas: 8, want: []int32{0, 1, 2, 3, 4, 5, 6, 7}},
		{replicas: 9, want: []int32{0, 1, 2, 3, 4, 5, 6, 7, 8}},
		{replicas: 10, want: []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
	} {
		if diff := cmp.Diff(tc.want, instancePlanIndices(instances, tc.replicas, nil, nil, "")); diff != "" {
			t.Errorf("replicas=%d (-want +got):\n%s", tc.replicas, diff)
		}
	}
}

func TestInstancePlanIndices_MultiReplicaMigrationPreservesUnrelatedInstance(t *testing.T) {
	// Regression: with replicas=2 and statuses {0 Ready, 1 Ready},
	// migrating instance 0 (surge at 2) must yield plan {0, 1, 2}.
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 2, Phase: types.InstancePhaseCreating, Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
	}
	got := instancePlanIndices(instances, 2, nil, nil, "")
	hit := map[int32]bool{}
	for _, idx := range got {
		hit[idx] = true
	}
	if !hit[0] || !hit[1] || !hit[2] {
		t.Errorf("plan must include {0,1,2}; got %v", got)
	}
}

func TestInstancePlanIndices_PreservesSparseMigrationLayout(t *testing.T) {
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating},
		{Index: 2, Phase: types.InstancePhaseCreating, Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
	}
	got := instancePlanIndices(instances, 1, nil, nil, "")
	// Both migration-in-flight indices must be in the plan even though
	// replicas=1.
	hit := map[int32]bool{}
	for _, idx := range got {
		hit[idx] = true
	}
	if !hit[0] || !hit[2] {
		t.Errorf("plan must include both migration indices; got %v", got)
	}
}

func TestInstancePlanIndices_MigrationReadyTargetReplacesSource(t *testing.T) {
	const revision = "comp-rev-current"
	targetIndex := int32(1)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &targetIndex}},
		{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: revision},
	}
	indices := instancePlanIndices(instances, 1, nil, nil, "")
	if diff := cmp.Diff([]int32{targetIndex}, indices); diff != "" {
		t.Fatalf("promoted migration target must replace its source (-want +got):\n%s", diff)
	}
	plan := types.ComponentPlan{Instances: []types.InstancePlan{{Index: targetIndex}}}
	if extras := ScaleDownExtras(instances, plan); len(extras) != 0 {
		t.Fatalf("normal scale-down selected migration source as extra: %v", extras)
	}
}

func TestInstancePlanIndices_MigrationRetiringSourceDoesNotDisplaceSteadyInstance(t *testing.T) {
	const revision = "comp-rev-current"
	targetIndex := int32(8)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &targetIndex}},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 2, Phase: types.InstancePhaseReady},
		{Index: 3, Phase: types.InstancePhaseReady},
		{Index: 4, Phase: types.InstancePhaseReady},
		{Index: 5, Phase: types.InstancePhaseReady},
		{Index: 6, Phase: types.InstancePhaseReady},
		{Index: 7, Phase: types.InstancePhaseCreating},
		{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: revision},
	}
	want := []int32{1, 2, 3, 4, 5, 6, 7, 8}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 8, nil, nil, "")); diff != "" {
		t.Fatalf("retiring migration source displaced a steady instance (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_MigrationSourceRequiresPromotedTargetProof(t *testing.T) {
	const revision = "comp-rev-current"
	targetIndex := int32(2)
	source := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &targetIndex}}
	tests := []struct {
		name   string
		target types.InstanceStatus
	}{
		{
			name:   "wrong revision",
			target: types.InstanceStatus{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-other"},
		},
		{
			name: "operation still active",
			target: types.InstanceStatus{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: revision,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
		},
		{
			name: "target revision still set",
			target: types.InstanceStatus{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: revision, TargetRevision: revision},
		},
		{
			name:   "incarnation does not match a fresh surge",
			target: types.InstanceStatus{Index: targetIndex, Incarnation: 2, Phase: types.InstancePhaseReady, RunningRevision: revision},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			instances := []types.InstanceStatus{
				source,
				{Index: 1, Phase: types.InstancePhaseCreating, RunningRevision: revision},
				test.target,
			}
			want := []int32{0, 1, 2}
			if diff := cmp.Diff(want, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
				t.Fatalf("unproven migration target released its source (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_SharedMigrationTargetKeepsAllParticipants(t *testing.T) {
	const revision = "comp-rev-current"
	sharedTarget := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &sharedTarget}},
		{Index: 1, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-b", SurgeIndex: &sharedTarget}},
		{Index: 2, Phase: types.InstancePhaseCreating, RunningRevision: revision},
		{Index: sharedTarget, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: revision},
	}
	want := []int32{0, 1, 2, 3}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 3, nil, nil, "")); diff != "" {
		t.Fatalf("shared migration target released a source or sibling (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_WrongPhaseMigrationReferenceBlocksRetirement(t *testing.T) {
	const revision = "comp-rev-current"
	sharedTarget := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &sharedTarget}},
		{Index: 1, Phase: types.InstancePhaseFailed, RunningRevision: revision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-stale", SurgeIndex: &sharedTarget}},
		{Index: 2, Phase: types.InstancePhaseCreating, RunningRevision: revision},
		{Index: sharedTarget, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: revision},
	}
	want := []int32{0, 1, 2, 3}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
		t.Fatalf("wrong-phase migration reference released a valid source (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_MixedHandoffsSharingTargetKeepAllParticipants(t *testing.T) {
	const (
		oldRevision = "comp-rev-oldbbbb"
		newRevision = "comp-rev-newaaaa"
	)
	sharedTarget := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating, RunningRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &sharedTarget}},
		{Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &sharedTarget, TargetRevision: newRevision}},
		{Index: 2, Phase: types.InstancePhaseCreating, RunningRevision: oldRevision},
		{Index: sharedTarget, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision},
	}
	want := []int32{0, 1, 2, 3}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 3, nil, nil, "")); diff != "" {
		t.Fatalf("mixed handoffs sharing one target released a participant (-want +got):\n%s", diff)
	}
}

// Cells: instance/Update/GangSurgeTarget/spec.replicasDown/before
func TestInstancePlanIndices_GangSurgePinsPair(t *testing.T) {
	// replicas=2 with a gang surge in flight: source 0 (Updating, surge→3),
	// unrelated sibling 1 (Ready), replacement 3 (GangSurgeTarget). The
	// plan must include all three — the source counts toward the steady
	// budget (so sibling 1 isn't dropped into scale-down) and the surge
	// target is pinned as the transient +1.
	k := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &k}},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 3, Phase: types.InstancePhaseCreating, Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget}},
	}
	got := instancePlanIndices(instances, 2, nil, nil, "")
	hit := map[int32]bool{}
	for _, idx := range got {
		hit[idx] = true
	}
	if !hit[0] || !hit[1] || !hit[3] {
		t.Errorf("plan must include source 0, sibling 1, surge target 3; got %v", got)
	}
}

// A replacement gang's marker is pinned by the same rule as a live one
// while its source is still rolling: the marker stays in the plan for as
// long as an in-flight source references the index, so the scale-down
// wave cannot take the retirement away from it mid-teardown. A source
// that has failed keeps no pin: the pair competes for the steady budget
// behind the Ready rows, and when it loses, the source and its marker
// leave the plan together, as one scale-down unit. A failed pair with
// nothing better to keep stays. An UNREFERENCED cleanup marker is a
// different shape and is left for the scale-down pipeline to reap.
//
// Cells: instance/Update/GangSurgeTargetCleanup/spec.replicasDown/before, instance/Failed/spec.replicasDown/before
func TestInstancePlanIndices_GangCleanupMarkerPinnedWhileReferenced(t *testing.T) {
	k := int32(1)
	referenced := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "comp-rev-v1aaaaaa",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &k}},
		{Index: 1, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTargetCleanup}},
	}
	hit := map[int32]bool{}
	for _, idx := range instancePlanIndices(referenced, 1, nil, nil, "") {
		hit[idx] = true
	}
	if !hit[0] || !hit[1] {
		t.Errorf("a referenced cleanup marker must stay pinned at replicas=1; got %v", instancePlanIndices(referenced, 1, nil, nil, ""))
	}

	two := int32(2)
	failedBehindReady := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: "comp-rev-v1aaaaaa", TargetRevision: "comp-rev-v2bbbbbb",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &two, TargetRevision: "comp-rev-v2bbbbbb"}},
		{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-v1aaaaaa"},
		{Index: 2, Phase: types.InstancePhaseFailed,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTargetCleanup, TargetRevision: "comp-rev-v2bbbbbb"}},
	}
	if diff := cmp.Diff([]int32{1}, instancePlanIndices(failedBehindReady, 1, nil, nil, "")); diff != "" {
		t.Errorf("a failed pair loses the one slot to the Ready sibling and leaves together (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int32{0, 2}, ScaleDownExtras(failedBehindReady, types.ComponentPlan{Instances: []types.InstancePlan{{Index: 1}}})); diff != "" {
		t.Errorf("the failed source and its marker are the scale-down's extras (-want +got):\n%s", diff)
	}

	failedAlone := failedBehindReady[:1:1]
	failedAlone = append(failedAlone, failedBehindReady[2])
	if diff := cmp.Diff([]int32{0, 2}, instancePlanIndices(failedAlone, 1, nil, nil, "")); diff != "" {
		t.Errorf("a failed pair with no Ready row to prefer is kept whole (-want +got):\n%s", diff)
	}

	orphan := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-v1aaaaaa"},
		{Index: 1, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTargetCleanup}},
	}
	if got := instancePlanIndices(orphan, 1, nil, nil, ""); len(got) != 1 || got[0] != 0 {
		t.Errorf("an unreferenced cleanup marker must fall out for the scale-down pipeline; got %v", got)
	}
}

// A failed gang surge pair moves as one through the steady budget: the
// source competes behind the Ready rows and is charged like any steady
// row, its marker is never picked on its own and follows the source in
// or out, whichever side of the source its index falls on. With budget
// to spare the pair stays and the abandon finishes the retirement; the
// budget past the pair is still filled with new indices.
//
// Cells: instance/Failed/spec.replicasDown/before, instance/Update/GangSurgeTarget/spec.replicasDown/before
func TestInstancePlanIndices_FailedGangSurgePairFollowsItsSource(t *testing.T) {
	const running, target = "comp-rev-v1aaaaaa", "comp-rev-v2bbbbbb"
	source := func(index, surge int32) types.InstanceStatus {
		return types.InstanceStatus{Index: index, Phase: types.InstancePhaseFailed, RunningRevision: running, TargetRevision: target,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &surge, TargetRevision: target}}
	}
	marker := func(index int32) types.InstanceStatus {
		return types.InstanceStatus{Index: index, Phase: types.InstancePhaseFailed,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget, TargetRevision: target}}
	}
	ready := func(index int32) types.InstanceStatus {
		return types.InstanceStatus{Index: index, Phase: types.InstancePhaseReady, RunningRevision: running}
	}
	markerAbove := []types.InstanceStatus{source(0, 2), ready(1), marker(2)}
	markerBelow := []types.InstanceStatus{ready(0), marker(1), ready(2), source(3, 1)}
	cases := []struct {
		name      string
		instances []types.InstanceStatus
		replicas  int32
		want      []int32
	}{
		{name: "one slot goes to the Ready sibling", instances: markerAbove, replicas: 1, want: []int32{1}},
		{name: "two slots keep the pair whole behind the sibling", instances: markerAbove, replicas: 2, want: []int32{0, 1, 2}},
		{name: "the slot past the pair is a new index", instances: markerAbove, replicas: 3, want: []int32{0, 1, 2, 3}},
		{name: "a marker below its source is never picked on its own", instances: markerBelow, replicas: 2, want: []int32{0, 2}},
		{name: "a marker below its source follows it in", instances: markerBelow, replicas: 3, want: []int32{0, 1, 2, 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, instancePlanIndices(tc.instances, tc.replicas, nil, nil, "")); diff != "" {
				t.Errorf("instancePlanIndices (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_OrphanGangSurgeMarkerUnpinned(t *testing.T) {
	// Marker-liveness invariant: a GangSurgeTarget marker whose
	// source no longer carries a SurgeIndex operation referencing it is
	// an orphan — it must FALL OUT of the plan so the scale-down pass
	// reaps the dead replacement gang, instead of leaking it forever.
	// Shape: the corrective roll-back re-adopted the source back to
	// Ready (operation cleared) while the crashed surge gang's marker
	// is still present.
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-v1aaaaaa"},
		{Index: 1, Phase: types.InstancePhaseFailed,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget}},
	}
	got := instancePlanIndices(instances, 1, nil, nil, "")
	if len(got) != 1 || got[0] != 0 {
		t.Errorf("orphan marker must be unpinned (plan {0}, marker 1 becomes a scale-down extra); got %v", got)
	}

	// Liveness counter-case: the SAME marker stays pinned while its
	// source op references it — a mid-flight healthy surge is untouched.
	k := int32(1)
	instances[0] = types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "comp-rev-v1aaaaaa",
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &k}}
	got = instancePlanIndices(instances, 1, nil, nil, "")
	hit := map[int32]bool{}
	for _, idx := range got {
		hit[idx] = true
	}
	if !hit[0] || !hit[1] {
		t.Errorf("live surge pair must stay pinned; got %v", got)
	}
}

func TestInstancePlanIndices_GangSurgeReadyTargetRequiresDrainProof(t *testing.T) {
	newRev, oldRev := "comp-rev-newaaaa", "comp-rev-oldbbbb"
	zero := int32(0)
	statuses := func(step string) []types.InstanceStatus {
		return []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRev},
			{Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: oldRev, TargetRevision: newRev,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, SurgeIndex: &zero, TargetRevision: newRev}},
			{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: newRev},
		}
	}

	// A Ready occupant does not prove that a fresh claim owns the target.
	if diff := cmp.Diff([]int32{0, 1, 2}, instancePlanIndices(statuses("Surge"), 2, nil, nil, "")); diff != "" {
		t.Fatalf("unconfirmed claim must stay pinned (-want +got):\n%s", diff)
	}

	// SurgeDrain follows target validation and is safe to release after the
	// replacement is promoted.
	if diff := cmp.Diff([]int32{0, 2}, instancePlanIndices(statuses(types.UpdateStepSurgeDrain), 2, nil, nil, "")); diff != "" {
		t.Fatalf("validated source should leave the steady plan (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_GangSurgeSourceRequiresPromotedTargetProof(t *testing.T) {
	const (
		oldRevision = "comp-rev-oldbbbb"
		newRevision = "comp-rev-newaaaa"
	)
	targetIndex := int32(2)
	validSource := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating,
		RunningRevision: oldRevision, TargetRevision: newRevision,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
			SurgeIndex: &targetIndex, TargetRevision: newRevision}}
	validTarget := types.InstanceStatus{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision}

	wrongIncarnation := validTarget
	wrongIncarnation.Incarnation = 2
	wrongOrdinal := validTarget
	wrongOrdinal.ActiveOrdinal = 1
	wrongTargetRevision := validTarget
	wrongTargetRevision.RunningRevision = oldRevision
	activeTarget := validTarget
	activeTarget.Operation = &types.InstanceOperation{Type: types.InstanceOperationUpdate}
	pinnedTarget := validTarget
	pinnedTarget.TargetRevision = newRevision
	wrongPhase := validSource
	wrongPhase.Phase = types.InstancePhaseFailed
	missingRunningRevision := validSource
	missingRunningRevision.RunningRevision = ""
	missingTargetRevision := validSource
	missingTargetRevision.TargetRevision = ""
	mismatchedTargetRevision := validSource
	mismatchedTargetRevision.TargetRevision = "comp-rev-other"

	tests := []struct {
		name   string
		source types.InstanceStatus
		target types.InstanceStatus
	}{
		{name: "target incarnation", source: validSource, target: wrongIncarnation},
		{name: "target active ordinal", source: validSource, target: wrongOrdinal},
		{name: "target running revision", source: validSource, target: wrongTargetRevision},
		{name: "target operation", source: validSource, target: activeTarget},
		{name: "target revision pin", source: validSource, target: pinnedTarget},
		{name: "source phase", source: wrongPhase, target: validTarget},
		{name: "source running revision", source: missingRunningRevision, target: validTarget},
		{name: "source target revision", source: missingTargetRevision, target: validTarget},
		{name: "source revision pin", source: mismatchedTargetRevision, target: validTarget},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			instances := []types.InstanceStatus{
				test.source,
				{Index: 1, Phase: types.InstancePhaseCreating, RunningRevision: oldRevision},
				test.target,
			}
			want := []int32{0, 1, 2}
			if diff := cmp.Diff(want, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
				t.Fatalf("unproven gang-surge target released its source (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_GangSurgeRetiringSourceDoesNotDisplaceSteadyInstance(t *testing.T) {
	const (
		oldRevision = "comp-rev-oldbbbb"
		newRevision = "comp-rev-newaaaa"
	)
	targetIndex := int32(8)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &targetIndex, TargetRevision: newRevision}},
		{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 3, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 4, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 5, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 6, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 7, Phase: types.InstancePhaseCreating, TargetRevision: oldRevision},
		{Index: targetIndex, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision},
	}
	want := []int32{1, 2, 3, 4, 5, 6, 7, 8}
	indices := instancePlanIndices(instances, 8, nil, nil, "")
	if diff := cmp.Diff(want, indices); diff != "" {
		t.Fatalf("retiring gang-surge source displaced a steady instance (-want +got):\n%s", diff)
	}
	planned := make([]types.InstancePlan, 0, len(indices))
	for _, index := range indices {
		planned = append(planned, types.InstancePlan{Index: index})
	}
	if diff := cmp.Diff([]int32{0}, ScaleDownExtras(instances, types.ComponentPlan{Instances: planned})); diff != "" {
		t.Fatalf("normal scale-down ownership crossed the retiring update source (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_ConcurrentRetiringSourcesDoNotDisplaceSteadyInstances(t *testing.T) {
	const (
		oldRevision = "comp-rev-oldbbbb"
		newRevision = "comp-rev-newaaaa"
	)
	targetEight, targetNine := int32(8), int32(9)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &targetEight, TargetRevision: newRevision}},
		{Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &targetNine, TargetRevision: newRevision}},
		{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 3, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 4, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 5, Phase: types.InstancePhaseReady, RunningRevision: oldRevision},
		{Index: 6, Phase: types.InstancePhaseCreating, TargetRevision: oldRevision},
		{Index: 7, Phase: types.InstancePhaseCreating, TargetRevision: oldRevision},
		{Index: targetEight, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision},
		{Index: targetNine, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision},
	}
	want := []int32{2, 3, 4, 5, 6, 7, 8, 9}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 8, nil, nil, "")); diff != "" {
		t.Fatalf("retiring gang-surge sources displaced steady instances (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_SharedUpdateTargetKeepsAllParticipants(t *testing.T) {
	const (
		oldRevision = "comp-rev-oldbbbb"
		newRevision = "comp-rev-newaaaa"
	)
	sharedTarget := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &sharedTarget, TargetRevision: newRevision}},
		{Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: oldRevision, TargetRevision: newRevision,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &sharedTarget, TargetRevision: newRevision}},
		{Index: 2, Phase: types.InstancePhaseCreating, TargetRevision: oldRevision},
		{Index: sharedTarget, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: newRevision},
	}
	want := []int32{0, 1, 2, 3}
	if diff := cmp.Diff(want, instancePlanIndices(instances, 3, nil, nil, "")); diff != "" {
		t.Fatalf("shared update target released a source or sibling (-want +got):\n%s", diff)
	}
}

// Cells: instance/Ready/spec.replicasDown/before
func TestInstancePlanIndices_ReadyRowOutOfRotationLeavesBeforeAHealthyOne(t *testing.T) {
	healthy := func(idx, pods int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, PodCount: pods, ServingPodCount: pods}
	}
	singlePodOut := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0}
	gangMemberOut := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, PodCount: 2, ServingPodCount: 1}
	tests := []struct {
		name      string
		instances []types.InstanceStatus
		replicas  int32
		want      []int32
	}{
		{
			name:      "single pod out of rotation, down by one",
			instances: []types.InstanceStatus{singlePodOut, healthy(1, 1), healthy(2, 1), healthy(3, 1)},
			replicas:  3,
			want:      []int32{1, 2, 3},
		},
		{
			name:      "single pod out of rotation, down by two",
			instances: []types.InstanceStatus{singlePodOut, healthy(1, 1), healthy(2, 1), healthy(3, 1)},
			replicas:  2,
			want:      []int32{1, 2},
		},
		{
			name:      "gang with a member out of rotation, down by one",
			instances: []types.InstanceStatus{gangMemberOut, healthy(1, 2), healthy(2, 2), healthy(3, 2)},
			replicas:  3,
			want:      []int32{1, 2, 3},
		},
		{
			name:      "gang with a member out of rotation, down by two",
			instances: []types.InstanceStatus{gangMemberOut, healthy(1, 2), healthy(2, 2), healthy(3, 2)},
			replicas:  2,
			want:      []int32{1, 2},
		},
		{
			name: "the healthy rows keep the lowest indices among themselves",
			instances: []types.InstanceStatus{
				healthy(0, 1),
				{Index: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0},
				healthy(2, 1), healthy(3, 1),
			},
			replicas: 2,
			want:     []int32{0, 2},
		},
		{
			name:      "a row out of rotation is kept when no healthy row fills the budget",
			instances: []types.InstanceStatus{singlePodOut, healthy(1, 1)},
			replicas:  2,
			want:      []int32{0, 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, instancePlanIndices(test.instances, test.replicas, nil, nil, "")); diff != "" {
				t.Fatalf("a Ready row with a pod out of rotation must leave before a healthy one (-want +got):\n%s", diff)
			}
		})
	}
}

// A row with a pod on a cordoned node leaves before every row without
// one, whatever its health; within each group the health ranks and the
// lowest index decide as before.
//
// Cells: instance/Ready/spec.replicasDown/before
func TestInstancePlanIndices_CordonedRowsLeaveFirst(t *testing.T) {
	healthy := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: "rev-a"}
	}
	outOfRotation := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: "rev-a"}
	}
	pending := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhasePending, PodCount: 1, RunningRevision: "rev-a"}
	}
	servingOnHeld := types.InstanceStatus{Index: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: "rev-held"}
	held := []types.RetryBlock{{TargetRevision: "rev-held", State: types.RetryBlockHeld}}
	cordoned := func(indices ...int32) map[int32]struct{} {
		out := map[int32]struct{}{}
		for _, idx := range indices {
			out[idx] = struct{}{}
		}
		return out
	}
	tests := []struct {
		name      string
		instances []types.InstanceStatus
		blocks    []types.RetryBlock
		cordoned  map[int32]struct{}
		replicas  int32
		want      []int32
	}{
		{
			name:      "a healthy cordoned row leaves before a row with a pod out of rotation",
			instances: []types.InstanceStatus{healthy(0), outOfRotation(1), healthy(2), healthy(3)},
			cordoned:  cordoned(0),
			replicas:  3,
			want:      []int32{1, 2, 3},
		},
		{
			name:      "a healthy cordoned row leaves before a Pending row",
			instances: []types.InstanceStatus{healthy(0), pending(1)},
			cordoned:  cordoned(0),
			replicas:  1,
			want:      []int32{1},
		},
		{
			name:      "a healthy cordoned row leaves before a serving row on a failing revision",
			instances: []types.InstanceStatus{healthy(0), servingOnHeld},
			blocks:    held,
			cordoned:  cordoned(0),
			replicas:  1,
			want:      []int32{1},
		},
		{
			name:      "the rows without a cordoned node keep their order",
			instances: []types.InstanceStatus{healthy(0), pending(1), healthy(2), healthy(3)},
			cordoned:  cordoned(0),
			replicas:  2,
			want:      []int32{2, 3},
		},
		{
			name:      "the cordoned rows keep their order among themselves",
			instances: []types.InstanceStatus{healthy(0), pending(1), healthy(2), healthy(3)},
			cordoned:  cordoned(0, 1, 2),
			replicas:  2,
			want:      []int32{0, 3},
		},
		{
			name:      "a cordoned row is kept when the other rows do not fill the budget",
			instances: []types.InstanceStatus{healthy(0), healthy(1)},
			cordoned:  cordoned(0),
			replicas:  2,
			want:      []int32{0, 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, instancePlanIndices(test.instances, test.replicas, test.blocks, test.cordoned, "")); diff != "" {
				t.Fatalf("a row on a cordoned node must leave before every other row (-want +got):\n%s", diff)
			}
		})
	}
}

// An in-flight migration pair stays pinned when its source sits on a
// cordoned node: the move is already taking the Instance off that node,
// and dropping either half would abandon a half-built replacement. The
// replica drop takes an unpinned row instead, a cordoned one first.
//
// Cells: instance/Migrate/CreateSurge/spec.replicasDown/before, instance/Migrate/SurgeTarget/spec.replicasDown/before
func TestInstancePlanIndices_CordonDoesNotUnpinAMigrationPair(t *testing.T) {
	surge := int32(3)
	back := int32(0)
	pair := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, SurgeIndex: &surge}},
		{Index: 3, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, SurgeIndex: &back}},
	}
	ready := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady}
	}

	sourceCordoned := append([]types.InstanceStatus{ready(1)}, pair...)
	if diff := cmp.Diff([]int32{0, 3}, instancePlanIndices(sourceCordoned, 1, nil, map[int32]struct{}{0: {}}, "")); diff != "" {
		t.Errorf("the pair must stay pinned and the Ready sibling leave (-want +got):\n%s", diff)
	}
	siblingCordoned := append([]types.InstanceStatus{ready(1), ready(2)}, pair...)
	if diff := cmp.Diff([]int32{0, 2, 3}, instancePlanIndices(siblingCordoned, 2, nil, map[int32]struct{}{1: {}}, "")); diff != "" {
		t.Errorf("the cordoned sibling must leave before the uncordoned one (-want +got):\n%s", diff)
	}
}

// A failed gang surge pair counts as cordoned when either half has a pod
// on a cordoned node, and then leaves before a cordoned Ready row; with
// neither half cordoned it is kept ahead of that row.
//
// Cells: instance/Failed/GangSurge/spec.replicasDown/before
func TestInstancePlanIndices_FailedGangSurgePairCordonedByEitherHalf(t *testing.T) {
	const running, target = "comp-rev-v1aaaaaa", "comp-rev-v2bbbbbb"
	two := int32(2)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: running, TargetRevision: target,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge", SurgeIndex: &two, TargetRevision: target}},
		{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: running},
		{Index: 2, Phase: types.InstancePhaseFailed,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget, TargetRevision: target}},
		{Index: 3, Phase: types.InstancePhaseReady, RunningRevision: running},
	}
	tests := []struct {
		name     string
		cordoned map[int32]struct{}
		want     []int32
	}{
		{name: "neither half cordoned: the pair is kept over the cordoned Ready row", cordoned: map[int32]struct{}{3: {}}, want: []int32{0, 1, 2}},
		{name: "the marker cordoned: the pair leaves", cordoned: map[int32]struct{}{2: {}, 3: {}}, want: []int32{1, 3}},
		{name: "the source cordoned: the pair leaves", cordoned: map[int32]struct{}{0: {}, 3: {}}, want: []int32{1, 3}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, instancePlanIndices(instances, 2, nil, test.cordoned, "")); diff != "" {
				t.Fatalf("instancePlanIndices (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_NonRetiringSelectionControls(t *testing.T) {
	tests := []struct {
		name      string
		instances []types.InstanceStatus
	}{
		{
			name: "Ready Instance keeps priority",
			instances: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady},
				{Index: 1, Phase: types.InstancePhaseCreating},
				{Index: 2, Phase: types.InstancePhaseReady},
			},
		},
		{
			name: "oldest non-Ready Instance remains the fallback",
			instances: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseCreating},
				{Index: 1, Phase: types.InstancePhaseCreating},
				{Index: 2, Phase: types.InstancePhaseReady},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := []int32{0, 2}
			if diff := cmp.Diff(want, instancePlanIndices(test.instances, 2, nil, nil, "")); diff != "" {
				t.Fatalf("non-retiring selection changed (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_SinglePodSurgeNotPinnedAsPair(t *testing.T) {
	// A single-pod surge carries Op.Step=Surge but NO SurgeIndex (it
	// toggles ActiveOrdinal in place). It must NOT be treated as a gang
	// surge pair — replicas=1, one Updating instance → plan stays {0}, no
	// phantom surge index.
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge"}},
	}
	got := instancePlanIndices(instances, 1, nil, nil, "")
	if len(got) != 1 || got[0] != 0 {
		t.Errorf("single-pod surge must plan exactly {0}; got %v", got)
	}
}

func TestAllocateSurgeIndex(t *testing.T) {
	// Smoke: with statuses {0, 1, 3}, surge should land at 2.
	instances := []types.InstanceStatus{
		{Index: 0}, {Index: 1}, {Index: 3},
	}
	if got := types.AllocateSurgeIndex(instances); got != 2 {
		t.Errorf("got %d want 2", got)
	}
	// Empty status returns 0.
	if got := types.AllocateSurgeIndex(nil); got != 0 {
		t.Errorf("empty: got %d want 0", got)
	}
	// Shared-surgeIndex regression: an in-flight surge slot
	// recorded in Operation.SurgeIndex must be excluded even though no Instance
	// with that Index exists yet. Without this, every Instance surging in one
	// reconcile pass collides on the same lowest-free index, and when that single
	// shared surge becomes Ready the drain-on-ready logic releases ALL sharing
	// sources at once — the full-fleet wipe. With instances {0(surge→2), 1},
	// indices {0,1,2} are taken, so the next surge must land at 3, not 2.
	surgeAt2 := int32(2)
	withInflightSurge := []types.InstanceStatus{
		{Index: 0, Operation: &types.InstanceOperation{SurgeIndex: &surgeAt2}},
		{Index: 1},
	}
	if got := types.AllocateSurgeIndex(withInflightSurge); got != 3 {
		t.Errorf("in-flight surge slot at 2 must be excluded: got %d want 3", got)
	}
}

// TestPartitionHeldIndices pins the canary hold-membership rule: the
// lowest-indexed `Partition` Instances observed OFF the target revision
// are held; Instances converging to target (an Update attempt in flight,
// gang-surge target markers included, or the Failed continuation of
// one), transient migration surges, and unobserved Instances are never
// hold candidates. Holding a mid-surge Instance would strand its surge
// pod (never promoted to serving) and permanently consume the maxSurge
// budget, deadlocking the roll — the hold falls to the next-lowest
// old-revision Instance instead. A parked attempt claims nothing and is
// held like the Failed row it stands for.
//
// Cells: instance/Failed/spec.partition/before, instance/Update/Parked/spec.partition/before
func TestPartitionHeldIndices(t *testing.T) {
	p := func(v int32) *int32 { return &v }
	planFor := func(indices ...int32) []types.InstancePlan {
		out := make([]types.InstancePlan, 0, len(indices))
		for _, idx := range indices {
			out = append(out, types.InstancePlan{Index: idx})
		}
		return out
	}
	const target = "owner-engine-target"
	cases := []struct {
		name      string
		partition *int32
		observed  []types.InstanceStatus
		planned   []types.InstancePlan
		want      map[int32]bool
	}{
		{
			name:      "nil partition holds nothing",
			partition: nil,
			planned:   planFor(0, 1),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "old"},
				{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{},
		},
		{
			name:      "lowest old-revision Instances held, count = Partition",
			partition: p(2),
			planned:   planFor(0, 1, 2),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: "old"},
				{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "old"},
				{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{0: true, 1: true},
		},
		{
			name:      "on-target Instance is past holding; hold keys to revision, not position",
			partition: p(1),
			planned:   planFor(0, 1),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: target},
				{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{1: true},
		},
		{
			name:      "mid-update Instance must finish — hold falls to next old-revision Instance",
			partition: p(1),
			planned:   planFor(0, 1),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "old",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge"}},
				{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{1: true},
		},
		{
			name:      "Failed Update continuation and gang-surge target marker are never held",
			partition: p(2),
			planned:   planFor(0, 1, 2),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseCreating, RunningRevision: "",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget}},
				{Index: 1, Phase: types.InstancePhaseFailed, RunningRevision: "old",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Drain"}},
				{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{2: true},
		},
		{
			name:      "a parked attempt in either phase is held like the Failed row it stands for",
			partition: p(2),
			planned:   planFor(0, 1, 2),
			observed: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: "old",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: target}},
				{Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "old",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: target}},
				{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: "old"},
			},
			want: map[int32]bool{0: true, 1: true},
		},
		{
			name:      "migration surge target excluded; Migrating source stays a candidate",
			partition: p(1),
			planned:   planFor(1, 5),
			observed: []types.InstanceStatus{
				{Index: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "old",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
				{Index: 5, Phase: types.InstancePhaseCreating, RunningRevision: "",
					Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
			},
			want: map[int32]bool{1: true},
		},
		{
			name:      "unobserved planned Instances are not candidates",
			partition: p(2),
			planned:   planFor(0, 1),
			observed:  []types.InstanceStatus{{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "old"}},
			want:      map[int32]bool{1: true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := workloadops.PartitionHeldIndices(tc.partition, types.ReconcileInput{ObservedState: types.WorkloadObservedState{InstanceStatuses: tc.observed}}, tc.planned, target)
			if len(got) != len(tc.want) {
				t.Fatalf("held = %v, want %v", got, tc.want)
			}
			for idx := range tc.want {
				if !got[idx] {
					t.Errorf("held = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// Surge-pair pinning vs replica drops: a replica count lowered while a
// surge pair (migration or gang update) is in flight must keep BOTH
// pair members in the plan — the pair is released only through its own
// state machine, never by scale-down — and shed the budget overflow
// from the unpinned siblings instead.

func TestInstancePlanIndices_ReplicaDropKeepsMigrationPair(t *testing.T) {
	surge := int32(3)
	back := int32(0)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, SurgeIndex: &surge}},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 3, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, SurgeIndex: &back}},
	}
	if diff := cmp.Diff([]int32{0, 3}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("replica drop must keep the in-flight migration pair and shed the Ready sibling (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_ReplicaDropKeepsGangSurgePair(t *testing.T) {
	surge := int32(3)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, TargetRevision: "comp-rev-v2bbbbbb",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge",
				SurgeIndex: &surge, TargetRevision: "comp-rev-v2bbbbbb"}},
		{Index: 1, Phase: types.InstancePhaseReady},
		{Index: 3, Phase: types.InstancePhaseCreating, TargetRevision: "comp-rev-v2bbbbbb",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget,
				TargetRevision: "comp-rev-v2bbbbbb"}},
	}
	if diff := cmp.Diff([]int32{0, 3}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("replica drop must keep the in-flight gang surge pair and shed the Ready sibling (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_MigrationTargetNotReadyKeepsSourcePinned(t *testing.T) {
	// The migration-side release branch demands a Ready target before
	// the source leaves the plan; a target still Creating keeps both
	// pinned even though the source references it.
	surge := int32(1)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseMigrating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, SurgeIndex: &surge}},
		{Index: 1, Phase: types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}},
	}
	if diff := cmp.Diff([]int32{0, 1}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("a not-yet-Ready migration target must keep the source pinned (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_GangSurgeDrainReleaseDemandsExactTargetProof(t *testing.T) {
	// A gang source in the durable drain step is released only when the
	// referenced target is a settled Ready instance promoted on the
	// operation's EXACT pinned revision. Any weaker target state keeps
	// the pair pinned.
	newRev, oldRev := "comp-rev-newaaaa", "comp-rev-oldbbbb"
	zero := int32(0)
	source := types.InstanceStatus{Index: 1, Phase: types.InstancePhaseUpdating,
		RunningRevision: oldRev, TargetRevision: newRev,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
			SurgeIndex: &zero, TargetRevision: newRev}}
	sibling := types.InstanceStatus{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: newRev}

	tests := []struct {
		name   string
		target types.InstanceStatus
	}{
		{
			name: "target promoted on a different revision",
			target: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady,
				RunningRevision: "comp-rev-otherccc"},
		},
		{
			name: "target still carrying an operation",
			target: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: newRev,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget,
					TargetRevision: newRev}},
		},
		{
			name: "target with a pending TargetRevision",
			target: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady,
				RunningRevision: newRev, TargetRevision: newRev},
		},
		{
			name: "target not yet Ready",
			target: types.InstanceStatus{Index: 0, Phase: types.InstancePhaseCreating,
				RunningRevision: newRev},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			instances := []types.InstanceStatus{test.target, source, sibling}
			if diff := cmp.Diff([]int32{0, 1, 2}, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
				t.Fatalf("unproven target must keep the drain-step source pinned (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInstancePlanIndices_GangSurgeDrainMissingTargetKeepsSourcePinned(t *testing.T) {
	// A drain-step source whose referenced target status vanished has no
	// promotion proof: the source must stay in the plan so the update
	// state machine can recover, and the dangling reference must not
	// materialize a phantom index.
	missing := int32(5)
	instances := []types.InstanceStatus{
		{Index: 1, Phase: types.InstancePhaseUpdating,
			RunningRevision: "comp-rev-oldbbbb", TargetRevision: "comp-rev-newaaaa",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain,
				SurgeIndex: &missing, TargetRevision: "comp-rev-newaaaa"}},
	}
	if diff := cmp.Diff([]int32{1}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("missing target must keep the source pinned without inventing its index (-want +got):\n%s", diff)
	}
}

func TestInstancePlanIndices_OccupiedReferencedTargetStaysPinned(t *testing.T) {
	// Conflict recovery: a fresh gang-surge claim can reference an index
	// occupied by an unrelated settled instance. Both the source and the
	// occupant stay in the plan until the update state machine resets the
	// claim — neither may fall into scale-down while the pair is ambiguous.
	occupied := int32(1)
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, TargetRevision: "comp-rev-newaaaa",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: "Surge",
				SurgeIndex: &occupied, TargetRevision: "comp-rev-newaaaa"}},
		{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-otherccc"},
		{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: "comp-rev-newaaaa"},
	}
	if diff := cmp.Diff([]int32{0, 1, 2}, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
		t.Fatalf("occupied referenced target must stay pinned at replicas=2 (-want +got):\n%s", diff)
	}
	// Under a replica drop the pinned pair still wins; the unreferenced
	// sibling is the scale-down extra.
	if diff := cmp.Diff([]int32{0, 1}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("occupied referenced target must stay pinned at replicas=1 (-want +got):\n%s", diff)
	}
}
func TestBuildPlan_CarriesMinReadySeconds(t *testing.T) {
	desired := singlePodDesired(1, types.Lifecycle{})
	desired.MinReadySeconds = 20
	plan, err := BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.MinReadySeconds != 20 {
		t.Fatalf("MinReadySeconds: got %d want 20", plan.MinReadySeconds)
	}

	// Unset projects to 0 (Available as soon as Ready); a negative value
	// from a hand-edited source cannot widen the window below zero.
	desired.MinReadySeconds = -7
	plan, err = BuildPlan(types.ComponentEngine, desired, types.WorkloadObservedState{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.MinReadySeconds != 0 {
		t.Fatalf("MinReadySeconds: got %d want 0", plan.MinReadySeconds)
	}
}

// TestResolveInstanceReadyTimeout pins the precedence of the readiness
// backstop: the per-resource lifecycle value wins over the operator's
// configured window, the configured window covers a resource that sets
// none, and zero — neither level supplying one — is the honest
// "unconfigured" answer rather than a number baked into the binary.
func TestResolveInstanceReadyTimeout(t *testing.T) {
	tests := []struct {
		name       string
		spec       *metav1.Duration
		configured time.Duration
		want       time.Duration
	}{
		{"spec wins over config", &metav1.Duration{Duration: 5 * time.Minute}, 30 * time.Minute, 5 * time.Minute},
		{"spec alone", &metav1.Duration{Duration: 5 * time.Minute}, 0, 5 * time.Minute},
		{"config covers an unset spec", nil, 30 * time.Minute, 30 * time.Minute},
		{"neither is set", nil, 0, 0},
		{"non-positive spec falls through to config", &metav1.Duration{}, 30 * time.Minute, 30 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ResolveInstanceReadyTimeout(tt.spec, tt.configured); got != tt.want {
				t.Errorf("ResolveInstanceReadyTimeout: got %v want %v", got, tt.want)
			}
		})
	}
}

// A shrinking count keeps the row a recreate is rebuilding ahead of every
// Ready row, at every count below the fleet: the Ready rows the count no
// longer covers are the scale-down's, lowest index kept first among them,
// and the wave keeps each of them serving until the rebuild serves
// (ops.DeleteBatch), so the Component gives up no serving Instance for a
// rebuild it would owe anyway.
func TestInstancePlanIndices_ShrinkingBudgetKeepsTheOpenRecreate(t *testing.T) {
	instances := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, RunningRevision: "v1",
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "v2"}},
		{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: "v1", PodCount: 1, ServingPodCount: 1},
		{Index: 2, Phase: types.InstancePhaseReady, RunningRevision: "v1", PodCount: 1, ServingPodCount: 1},
	}
	if diff := cmp.Diff([]int32{0, 1}, instancePlanIndices(instances, 2, nil, nil, "")); diff != "" {
		t.Fatalf("plan at two replicas (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int32{0}, instancePlanIndices(instances, 1, nil, nil, "")); diff != "" {
		t.Fatalf("plan at one replica (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int32{0, 1, 2}, instancePlanIndices(instances, 3, nil, nil, "")); diff != "" {
		t.Fatalf("plan at the full count (-want +got):\n%s", diff)
	}
}

// A settled gang keeps its width. A rebuild and a new instance each use
// the width of the revision chosen for their pods.
//
// Cells: instance/Ready/spec.gangWidth[grow]/before, instance/Ready/spec.gangWidth[shrink]/before
func TestBuildPlan_InstanceKeepsTheWidthOfItsOwnRevision(t *testing.T) {
	desired := multiPodDesired(3, 2, types.Lifecycle{})
	observed := types.WorkloadObservedState{
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "svc-engine-old00000"},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "svc-engine-old00000", TargetRevision: "svc-engine-new00000",
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "svc-engine-new00000"}},
		},
		WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 4},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	widths := map[int32]int32{}
	for _, inst := range plan.Instances {
		widths[inst.Index] = inst.TotalPods()
	}
	if widths[0] != 5 {
		t.Errorf("a Ready gang on the old revision keeps that revision's width: got %d pods want 5", widths[0])
	}
	if widths[1] != 3 {
		t.Errorf("a recreating gang renders the width of the revision its recreate rebuilds it at: got %d pods want 3", widths[1])
	}
	if widths[2] != 3 {
		t.Errorf("an index with no row renders the desired width when no step holds the Component: got %d pods want 3", widths[2])
	}
	if got := (types.InstancePlan{Runners: plan.Runners}).TotalPods(); got != 3 {
		t.Errorf("the plan's target layout is the desired width: got %d pods want 3", got)
	}
	if got := (types.InstancePlan{Runners: plan.RunnersFor(plan.Instances[1], "svc-engine-new00000")}).TotalPods(); got != 3 {
		t.Errorf("the recreate's rebuild renders the target's width: got %d pods want 3", got)
	}
}

// A revision's topology is authoritative for the Instances rendering it.
// In particular, an empty value is an explicit topology-free contract, not
// an unknown revision that should fall back to the new desired key.
func TestBuildPlan_InstanceKeepsTopologyOfItsOwnRevision(t *testing.T) {
	desired := multiPodDesired(3, 1, types.Lifecycle{})
	desired.TopologyKey = "topology.example.com/new"
	observed := types.WorkloadObservedState{
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "svc-engine-unkeyed", PodCount: 2, ServingPodCount: 2},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "svc-engine-keyed", PodCount: 2, ServingPodCount: 2},
		},
		TopologyKeyByRevision: map[string]string{
			"svc-engine-unkeyed": "",
			"svc-engine-keyed":   "topology.example.com/old",
		},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if key, found := plan.InstanceTopologyKeys[0]; !found || key != "" {
		t.Errorf("unkeyed revision override: got %q found=%t, want an explicit empty key", key, found)
	}
	if got := plan.TopologyKeyForInstance(0); got != "" {
		t.Errorf("unkeyed revision topology: got %q want empty", got)
	}
	if got := plan.TopologyKeyForInstance(1); got != "topology.example.com/old" {
		t.Errorf("keyed revision topology: got %q want the old key", got)
	}
	if _, found := plan.InstanceTopologyKeys[2]; found {
		t.Error("a fresh Instance must not inherit another revision's override")
	}
	if got := plan.TopologyKeyForInstance(2); got != desired.TopologyKey {
		t.Errorf("fresh Instance topology: got %q want %q", got, desired.TopologyKey)
	}
}

// A Create or recreate uses its named revision even if the rollout target changes again.
//
// Cells: instance/Ready/spec.gangWidth[shrink]/before, instance/Ready/spec.gangWidth[grow]/before, instance/Pending/spec.gangWidth[shrink]/before, instance/Update/Drain/spec.gangWidth[shrink]/before
func TestBuildPlan_RebuildingAttemptRendersTheRevisionItNames(t *testing.T) {
	const running, named = "svc-engine-old00000", "svc-engine-new00000"
	cases := []struct {
		name  string
		phase types.InstancePhase
		op    *types.InstanceOperation
		want  int32
	}{
		{name: "a recreate renders the revision it rebuilds at", phase: types.InstancePhaseUpdating,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: named}, want: 3},
		{name: "a Create attempt on a promoted Instance that lost its pods renders the revision it names", phase: types.InstancePhaseCreating,
			op: &types.InstanceOperation{Type: types.InstanceOperationCreate, TargetRevision: named}, want: 3},
		{name: "a failed instance keeps the width of its retained recreate", phase: types.InstancePhaseFailed,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: named}, want: 3},
		{name: "a recreate with no named revision keeps the running revision", phase: types.InstancePhaseUpdating,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain}, want: 5},
		{name: "a stopped update renders the width of its own pods", phase: types.InstancePhaseUpdating,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: named}, want: 3},
		{name: "a stopped recreate keeps its replacement pods", phase: types.InstancePhaseFailed,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: named}, want: 3},
		{name: "an in-place attempt keeps the running revision", phase: types.InstancePhaseUpdating,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, TargetRevision: named}, want: 5},
		{name: "a surge source keeps the running revision", phase: types.InstancePhaseUpdating,
			op: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: named, SurgeIndex: intPtr32(1)}, want: 5},
		{name: "a restart keeps the running revision", phase: types.InstancePhaseRestarting,
			op: &types.InstanceOperation{Type: types.InstanceOperationRestart, Step: types.RestartStepDrain}, want: 5},
		{name: "a row with no attempt keeps the running revision", phase: types.InstancePhaseReady, want: 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := types.WorkloadObservedState{
				InstanceStatuses: []types.InstanceStatus{
					{Index: 0, Incarnation: 2, Phase: tc.phase, RunningRevision: running, Operation: tc.op},
				},
				WorkerSizeByRevision: map[string]int32{running: 4, named: 2},
			}
			plan, err := BuildPlan(types.ComponentEngine, multiPodDesired(1, 6, types.Lifecycle{}), observed)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			if got := plan.Instances[0].TotalPods(); got != tc.want {
				t.Errorf("the entry renders %d pods, want %d", got, tc.want)
			}
		})
	}
}

// TestBuildPlan_MigrationSurgeRendersTheSourceWidth pins that a migration's
// surge marker, which records no revision of its own, renders its source's:
// the surge is the source gang moved, at the width the source runs.
//
// Cells: instance/Migrate/CreateSurge/spec.gangWidth[grow]/before, instance/Migrate/SurgeTarget/spec.gangWidth[grow]/before
func TestBuildPlan_MigrationSurgeRendersTheSourceWidth(t *testing.T) {
	desired := multiPodDesired(1, 2, types.Lifecycle{})
	surgeIdx, sourceIdx := int32(1), int32(0)
	observed := types.WorkloadObservedState{
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "svc-engine-old00000",
				Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "u", SurgeIndex: &surgeIdx}},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "u", SurgeIndex: &sourceIdx}},
		},
		WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 4},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	for _, inst := range plan.Instances {
		if got := inst.TotalPods(); got != 5 {
			t.Errorf("Instance %d renders %d pods, want the source revision's 5", inst.Index, got)
		}
	}
}

// TestBuildPlan_MigrationSurgeRendersTheRevisionItsOperationNames holds that a
// migration's surge row whose operation names a revision renders that one: a
// move admitted while a roll could take the source builds the replacement
// on the roll's target, at the target's width, whatever the source runs.
func TestBuildPlan_MigrationSurgeRendersTheRevisionItsOperationNames(t *testing.T) {
	desired := multiPodDesired(1, 2, types.Lifecycle{})
	surgeIdx, sourceIdx := int32(1), int32(0)
	observed := types.WorkloadObservedState{
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "svc-engine-old00000",
				Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "u", SurgeIndex: &surgeIdx, TargetRevision: "svc-engine-new00000"}},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseCreating,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "u", SurgeIndex: &sourceIdx, TargetRevision: "svc-engine-new00000"}},
		},
		WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 4, "svc-engine-new00000": 2},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	want := map[int32]int32{sourceIdx: 5, surgeIdx: 3}
	for _, inst := range plan.Instances {
		if got := inst.TotalPods(); got != want[inst.Index] {
			t.Errorf("Instance %d renders %d pods, want %d (the source at its own width, the surge at the recorded revision's)", inst.Index, got, want[inst.Index])
		}
	}
}

// A scale-down mid-roll keeps the Instances the roll has moved ahead of
// the ones it has yet to move: a serving row on the roll's target first,
// then an Instance whose rebuild is coming up on a sound revision, then a
// Ready row on the target whose counts trail its pods, then the serving
// rows on the old revision, whatever the indices. Retiring the Instance
// being rebuilt would throw the rebuild away and leave a kept Instance
// that still owes the same rebuild; the wave keeps the serving Instance
// the scale retires in rotation until the rebuild serves
// (ops.DeleteBatch). A rebuild toward a revision the retry schedule
// holds, and a stopped attempt, rank behind the serving rows as before.
//
// Cells: instance/Update/Drain/spec.replicasDown/before, instance/Update/InPlace/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
func TestInstancePlanIndices_RebuildComingUpIsKeptAheadOfAServingRow(t *testing.T) {
	const v1, v2 = "comp-rev-v1aaaaaa", "comp-rev-v2bbbbbb"
	attempt := func(idx int32, step string) types.InstanceStatus {
		return types.InstanceStatus{
			Index: idx, Phase: types.InstancePhaseUpdating, RunningRevision: v1, TargetRevision: v2,
			PodCount: 2, ServingPodCount: 0,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, TargetRevision: v2, Strategy: types.UpdateStrategyRecreatePod},
		}
	}
	rebuilding := func(idx int32) types.InstanceStatus { return attempt(idx, types.UpdateStepDrain) }
	serving := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: v1, PodCount: 2, ServingPodCount: 2}
	}
	held := []types.RetryBlock{{TargetRevision: v2, State: types.RetryBlockHeld, AttemptsStarted: 3}}
	done := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: v2, PodCount: 2, ServingPodCount: 2}
	}
	// The counts of a row promoted on the previous pass still read the
	// pods of the pass before it.
	justPromoted := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: v2, PodCount: 2, ServingPodCount: 0}
	}
	tests := []struct {
		name       string
		instances  []types.InstanceStatus
		replicas   int32
		blocks     []types.RetryBlock
		rollTarget string
		want       []int32
	}{
		{
			name:       "an Instance done on the roll's target stays ahead of one being rebuilt",
			instances:  []types.InstanceStatus{done(0), rebuilding(1)},
			replicas:   1,
			rollTarget: v2,
			want:       []int32{0},
		},
		{
			name:       "an Instance promoted on the previous pass, its counts a pass behind, stays ahead of a serving row the roll has yet to move",
			instances:  []types.InstanceStatus{serving(0), justPromoted(1)},
			replicas:   1,
			rollTarget: v2,
			want:       []int32{1},
		},
		{
			name:       "the serving Instances on the roll's target stay ahead of the ones on the old revision, whatever the indices",
			instances:  []types.InstanceStatus{serving(0), serving(1), done(2), done(3)},
			replicas:   3,
			rollTarget: v2,
			want:       []int32{0, 2, 3},
		},
		{
			name:       "in a settled fleet a Ready row whose counts fall short of its pods leaves before a serving one",
			instances:  []types.InstanceStatus{justPromoted(0), done(1)},
			replicas:   1,
			rollTarget: v2,
			want:       []int32{1},
		},
		{
			name:      "the lower index is being rebuilt: it stays and the serving row is the scale-down's",
			instances: []types.InstanceStatus{rebuilding(0), serving(1)},
			replicas:  1,
			want:      []int32{0},
		},
		{
			name:      "the higher index is being rebuilt: it stays, whatever its index",
			instances: []types.InstanceStatus{serving(0), rebuilding(1)},
			replicas:  1,
			want:      []int32{1},
		},
		{
			name:      "one of four is being rebuilt and the count drops by one: the rebuild and the two lowest serving rows stay",
			instances: []types.InstanceStatus{rebuilding(0), serving(1), serving(2), serving(3)},
			replicas:  3,
			want:      []int32{0, 1, 2},
		},
		{
			name:      "two rebuilds and the count drops to one: the lower rebuild stays",
			instances: []types.InstanceStatus{rebuilding(0), rebuilding(1), serving(2)},
			replicas:  1,
			want:      []int32{0},
		},
		{
			name:      "an in-place patch coming up is kept like a recreate",
			instances: []types.InstanceStatus{serving(0), attempt(1, types.UpdateStepInPlace)},
			replicas:  1,
			want:      []int32{1},
		},
		{
			name:      "a rebuild toward a held revision leaves before the serving row",
			instances: []types.InstanceStatus{rebuilding(0), serving(1)},
			replicas:  1,
			blocks:    held,
			want:      []int32{1},
		},
		{
			name:      "a stopped attempt builds nothing and leaves before the serving row",
			instances: []types.InstanceStatus{attempt(0, types.UpdateStepParked), serving(1)},
			replicas:  1,
			want:      []int32{1},
		},
		{
			name:      "at the full count every row stays",
			instances: []types.InstanceStatus{rebuilding(0), serving(1)},
			replicas:  2,
			want:      []int32{0, 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, instancePlanIndices(test.instances, test.replicas, test.blocks, nil, test.rollTarget)); diff != "" {
				t.Fatalf("the Instance being rebuilt must stay ahead of a serving one (-want +got):\n%s", diff)
			}
		})
	}
}

// A row left Creating with no operation is a slot nothing drives: it never
// served and no pass owns it, so it holds nothing a scale-down should keep.
// It leaves ahead of every row whose pod still runs, a Failed attempt on a
// revision in backoff and a serving row on a cordoned node included, and
// fills the count only when no other row can.
//
// Cells: instance/Failed/timer.migrationDeadline/before, instance/Creating/ctrl.resync/before
func TestInstancePlanIndices_CreatingRowWithNoOperationLeavesFirst(t *testing.T) {
	const running, pushed = "comp-rev-v1aaaaaa", "comp-rev-v2bbbbbb"
	serving := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1}
	}
	failedAttempt := types.InstanceStatus{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: running, TargetRevision: pushed, PodCount: 1}
	releasedReplacement := types.InstanceStatus{Index: 3, Phase: types.InstancePhaseCreating, PodCount: 1}
	backoff := []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockBackoff}}
	tests := []struct {
		name      string
		instances []types.InstanceStatus
		blocks    []types.RetryBlock
		cordoned  map[int32]struct{}
		replicas  int32
		want      []int32
	}{
		{
			name:      "beside a Failed attempt on a revision in backoff, the row nothing drives leaves and the attempt keeps its pod",
			instances: []types.InstanceStatus{failedAttempt, serving(1), serving(2), releasedReplacement},
			blocks:    backoff,
			replicas:  3,
			want:      []int32{0, 1, 2},
		},
		{
			name:      "beside a serving row on a cordoned node, the row nothing drives leaves first",
			instances: []types.InstanceStatus{serving(0), serving(1), serving(2), releasedReplacement},
			cordoned:  map[int32]struct{}{0: {}},
			replicas:  3,
			want:      []int32{0, 1, 2},
		},
		{
			name:      "a lower index does not save it",
			instances: []types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseCreating, PodCount: 1}, failedAttemptAt(1, running, pushed), serving(2), serving(3)},
			blocks:    backoff,
			replicas:  3,
			want:      []int32{1, 2, 3},
		},
		{
			name:      "the row nothing drives fills the count only when no other row can",
			instances: []types.InstanceStatus{failedAttempt, serving(1), serving(2), releasedReplacement},
			blocks:    backoff,
			replicas:  4,
			want:      []int32{0, 1, 2, 3},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, instancePlanIndices(test.instances, test.replicas, test.blocks, test.cordoned, "")); diff != "" {
				t.Fatalf("a Creating row with no operation must leave before any row whose pod runs (-want +got):\n%s", diff)
			}
		})
	}
}

// failedAttemptAt is a Failed row at idx whose attempt toward pushed ended
// with its pod on running still standing.
func failedAttemptAt(idx int32, running, pushed string) types.InstanceStatus {
	return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseFailed, RunningRevision: running, TargetRevision: pushed, PodCount: 1}
}

const (
	narrowRevisionName = "svc-engine-00000old"
	wideRevisionName   = "svc-engine-00000new"
)

// twoWidthObserved is a Component rolling from a gang of a leader and one
// worker (the current revision) to a gang of a leader and three workers:
// Instances 0 and 1 still run the narrow revision, 2 and 3 the wide one.
// The width table holds the revisions the rows reference, as the adapter
// reads it, with rollTarget as the roll target.
func twoWidthObserved(rollTarget string) types.WorkloadObservedState {
	return types.WorkloadObservedState{
		CurrentRevision: narrowRevisionName,
		UpdateRevision:  wideRevisionName,
		RollTarget:      rollTarget,
		InstanceStatuses: []types.InstanceStatus{
			{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: narrowRevisionName},
			{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: narrowRevisionName},
			{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: wideRevisionName},
			{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: wideRevisionName},
		},
		WorkerSizeByRevision: map[string]int32{narrowRevisionName: 1, wideRevisionName: 3},
	}
}

// plannedPods maps each planned index to the pods its entry renders.
func plannedPods(plan types.ComponentPlan) map[int32]int32 {
	pods := map[int32]int32{}
	for _, inst := range plan.Instances {
		pods[inst.Index] = inst.TotalPods()
	}
	return pods
}

// requireNewIndexRendersTheRevisionANewInstanceJoins holds the entry of an
// index with no row to the revision the Create pass builds a new Instance
// on, read from the function both share, and to the pod count given.
func requireNewIndexRendersTheRevisionANewInstanceJoins(t *testing.T, desired types.WorkloadDesiredSpec, observed types.WorkloadObservedState, idx, wantPods int32) {
	t.Helper()
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	var added *types.InstancePlan
	for i := range plan.Instances {
		if plan.Instances[i].Index == idx {
			added = &plan.Instances[i]
		}
	}
	if added == nil {
		t.Fatalf("index %d is not planned: %v", idx, plan.Instances)
	}
	joins := query.NewInstanceRevision(desired, &observed, observed.RollTarget)
	if got := (types.InstancePlan{Runners: plan.RunnersFor(*added, joins)}).TotalPods(); got != added.TotalPods() {
		t.Errorf("the new index renders %d pods, but the revision a new Instance is built on (%q) renders %d: the PodGroup and the pods would disagree", added.TotalPods(), joins, got)
	}
	if got := added.TotalPods(); got != wantPods {
		t.Errorf("the new index renders %d pods, want %d", got, wantPods)
	}
}

// A new index planned while a canary step holds the Component renders the
// width of the step's stable revision, the revision the Create pass builds
// the new Instance on, so the PodGroup pass sizes the new gang's group for
// the pods that will exist. A step between a gang of two and a gang of
// four, scaled up at the step, plans a gang of two.
//
// Cells: instance/Empty/spec.gangWidth[grow]/before, instance/Empty/spec.replicasUp/before, instance/Empty/spec.partition/before
func TestBuildPlan_NewIndexUnderACanaryStepRendersTheStableWidth(t *testing.T) {
	desired := multiPodDesired(5, 3, types.Lifecycle{})
	desired.Pacing = &types.WorkloadPacing{Partition: intPtr32(3)}
	observed := twoWidthObserved(wideRevisionName)

	requireNewIndexRendersTheRevisionANewInstanceJoins(t, desired, observed, 4, 2)
}

// A new index planned under a plain roll renders the width of whichever
// revision the Create pass builds a new Instance on; the plan reads that
// revision from the function the Create pass reads, so the two agree
// whichever side a plain roll's new Instance joins.
//
// Cells: instance/Empty/spec.gangWidth[grow]/before, instance/Empty/spec.replicasUp/before
func TestBuildPlan_NewIndexUnderAPlainRollRendersTheRevisionANewInstanceJoins(t *testing.T) {
	for _, tc := range []struct {
		name string
		user *int32
	}{
		{name: "no partition"},
		{name: "the user's own partition, which is no step", user: intPtr32(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desired := multiPodDesired(5, 3, types.Lifecycle{})
			if tc.user != nil {
				desired.Lifecycle.UpdateStrategy = &types.UpdateStrategy{
					Type:          types.UpdateStrategyRecreatePod,
					RollingUpdate: &types.RollingUpdate{Partition: tc.user},
				}
			}
			observed := twoWidthObserved(wideRevisionName)
			joins := query.NewInstanceRevision(desired, &observed, observed.RollTarget)
			want := (types.InstancePlan{Runners: types.ComponentPlan{
				Runners:              runnersForInstance(true, 3),
				WorkerSizeByRevision: observed.WorkerSizeByRevision,
			}.RunnersFor(types.InstancePlan{}, joins)}).TotalPods()

			requireNewIndexRendersTheRevisionANewInstanceJoins(t, desired, observed, 4, want)
		})
	}
}

// With no roll open a new index renders the target's width, which is the
// desired one: every Instance runs the current revision, whether or not a
// step's partition is still projected.
//
// Cells: instance/Empty/spec.replicasUp/before, instance/Empty/spec.partition/before
func TestBuildPlan_NewIndexWithNoRollOpenRendersTheTargetWidth(t *testing.T) {
	for _, tc := range []struct {
		name string
		step *int32
	}{
		{name: "no partition"},
		{name: "a step's partition still projected", step: intPtr32(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desired := multiPodDesired(3, 3, types.Lifecycle{})
			if tc.step != nil {
				desired.Pacing = &types.WorkloadPacing{Partition: tc.step}
			}
			observed := types.WorkloadObservedState{
				CurrentRevision: wideRevisionName,
				UpdateRevision:  wideRevisionName,
				RollTarget:      wideRevisionName,
				InstanceStatuses: []types.InstanceStatus{
					{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: wideRevisionName},
					{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: wideRevisionName},
				},
				WorkerSizeByRevision: map[string]int32{narrowRevisionName: 1},
			}

			requireNewIndexRendersTheRevisionANewInstanceJoins(t, desired, observed, 2, 4)
		})
	}
}

// Under a roll back to the current revision a new index renders that
// revision's width: the roll target is the revision rolled back to, whose
// width the adapter renders as the desired one, and a step's partition
// names no other side.
//
// Cells: instance/Empty/spec.replicasUp/before, instance/Empty/spec.rollbackTarget[set]/before
func TestBuildPlan_NewIndexUnderARollBackRendersTheRevisionRolledBackTo(t *testing.T) {
	desired := multiPodDesired(5, 1, types.Lifecycle{})
	desired.Pacing = &types.WorkloadPacing{Partition: intPtr32(2)}
	observed := twoWidthObserved(narrowRevisionName)
	// The adapter reads no width for the roll target itself.
	observed.WorkerSizeByRevision = map[string]int32{wideRevisionName: 3}

	requireNewIndexRendersTheRevisionANewInstanceJoins(t, desired, observed, 4, 2)
}

// A gang that already runs a revision keeps its own width under a canary
// step, on whichever side of the step it stands: the step's partition holds
// the narrow gangs at two pods and the wide gangs render four, while the
// plan's target layout is the desired width.
//
// Cells: instance/Ready/spec.gangWidth[grow]/before, instance/Ready/spec.partition/before
func TestBuildPlan_SettledGangsUnderACanaryStepKeepTheirOwnWidth(t *testing.T) {
	desired := multiPodDesired(4, 3, types.Lifecycle{})
	desired.Pacing = &types.WorkloadPacing{Partition: intPtr32(2)}
	plan, err := BuildPlan(types.ComponentEngine, desired, twoWidthObserved(wideRevisionName))
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	pods := plannedPods(plan)
	for _, idx := range []int32{0, 1} {
		if pods[idx] != 2 {
			t.Errorf("Instance %d on the stable side keeps its gang of two: got %d pods", idx, pods[idx])
		}
	}
	for _, idx := range []int32{2, 3} {
		if pods[idx] != 4 {
			t.Errorf("Instance %d on the canary revision renders its gang of four: got %d pods", idx, pods[idx])
		}
	}
	if got := (types.InstancePlan{Runners: plan.Runners}).TotalPods(); got != 4 {
		t.Errorf("the plan's target layout is the desired width: got %d pods want 4", got)
	}
}

func intPtr32(v int32) *int32 { return &v }

func TestBuildPlan_DisablingMovesReleasesTheRequestedNode(t *testing.T) {
	desired := singlePodDesired(1, types.Lifecycle{
		MigrationPolicy: &types.MigrationPolicy{Mode: types.MigrationModeNever},
	})
	recorded := types.NodeExclusion{Node: "node-b", Revision: "example-engine-11111111"}
	observed := types.WorkloadObservedState{
		ExcludedNodesByInstance: map[int32][]types.NodeExclusion{0: {recorded}},
		Migrations: []types.MigrationRecord{{
			RequestUUID: "move-a", Trigger: types.MigrationTriggerManual,
			Phase: types.MigrationPhaseAccepted, SourceInstance: 0, FromNode: "node-a",
		}},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff([]types.NodeExclusion{recorded}, plan.Instances[0].ExcludedNodes); diff != "" {
		t.Fatalf("disabling moves should leave only the recorded relocation (-want +got):\n%s", diff)
	}
}

func TestBuildPlan_ARebuildFollowsTheFirstMoveForItsInstance(t *testing.T) {
	older := types.MigrationRecord{
		RequestUUID: "first", Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseAccepted,
		SourceInstance: 0, FromNode: "node-a", StartedAt: metav1.NewTime(time.Unix(1, 0)),
	}
	newer := older
	newer.RequestUUID, newer.FromNode, newer.StartedAt = "second", "node-b", metav1.NewTime(time.Unix(2, 0))
	check := func(want []types.NodeExclusion) {
		t.Helper()
		observed := types.WorkloadObservedState{Migrations: []types.MigrationRecord{newer, older}}
		plan, err := BuildPlan(types.ComponentEngine, singlePodDesired(1, types.Lifecycle{}), observed)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(want, plan.Instances[0].ExcludedNodes); diff != "" {
			t.Errorf("rebuild placement while the first request is %s (-want +got):\n%s", older.Phase, diff)
		}
	}
	check([]types.NodeExclusion{{Node: "node-a", EveryRevision: true}})
	older.Phase, older.SurgeInstance = types.MigrationPhaseSurgePending, intPtr32(1)
	check(nil)
	older.Phase = types.MigrationPhaseCompleted
	check([]types.NodeExclusion{{Node: "node-b", EveryRevision: true}})
}

func TestBuildPlan_AnOpenMoveRequestKeepsTheRebuildOffItsNode(t *testing.T) {
	desired := singlePodDesired(3, types.Lifecycle{})
	observed := types.WorkloadObservedState{
		InstanceStatuses:        []types.InstanceStatus{{Index: 0}, {Index: 1}, {Index: 2}},
		ExcludedNodesByInstance: map[int32][]types.NodeExclusion{1: {{Node: "node-x", Revision: "svc-engine-11111111"}}},
		Migrations: []types.MigrationRecord{
			{RequestUUID: "open", Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseAccepted, SourceInstance: 1, FromNode: "node-b"},
			{RequestUUID: "closed", Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseCompleted, SourceInstance: 0, FromNode: "node-a"},
			{RequestUUID: "driving", Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseSurgePending, SourceInstance: 2, FromNode: "node-c", SurgeInstance: intPtr32(3)},
			{RequestUUID: "no-node", Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseAccepted, SourceInstance: 0},
		},
	}
	plan, err := BuildPlan(types.ComponentEngine, desired, observed)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int32][]types.NodeExclusion{
		0: nil,
		1: {{Node: "node-x", Revision: "svc-engine-11111111"}, {Node: "node-b", EveryRevision: true}},
		2: nil,
	}
	got := make(map[int32][]types.NodeExclusion)
	for _, inst := range plan.Instances {
		got[inst.Index] = inst.ExcludedNodes
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("excluded nodes by Instance (-want +got):\n%s", diff)
	}
}

// TestPlanExcludingRestartSelections_KeepsThePlansOrder: the plan the create
// pass gets beside a restart lists the Instances that are not restarting in
// the plan's own order, ascending by index. ComponentPlan.InstanceAt looks
// an entry up by that order.
func TestPlanExcludingRestartSelections_KeepsThePlansOrder(t *testing.T) {
	plan := types.ComponentPlan{}
	for index := int32(0); index < 6; index++ {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: index})
	}
	restarts := []RestartSelection{{Instance: plan.Instances[4]}, {Instance: plan.Instances[1]}}

	var kept []int32
	for _, instance := range planExcludingRestartSelections(plan, restarts).Instances {
		kept = append(kept, instance.Index)
	}
	if diff := cmp.Diff([]int32{0, 2, 3, 5}, kept); diff != "" {
		t.Fatalf("the Instances the filtered plan lists (-want +got):\n%s", diff)
	}
}

func TestScaleDownKeepsTheServingGangsTopologyKey(t *testing.T) {
	const owner, first, second = "model", "model-engine-first", "model-engine-second"
	input := types.ReconcileInput{
		Key: types.Key{OwnerName: owner}, DesiredSpec: multiPodDesired(1, 1, types.Lifecycle{}),
		ObservedState: types.WorkloadObservedState{
			InstanceStatuses: []types.InstanceStatus{
				{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: first, PodCount: 2, ServingPodCount: 2},
				{Index: 1, Phase: types.InstancePhaseReady, RunningRevision: second, PodCount: 2, ServingPodCount: 2},
			},
			TopologyKeyByRevision: map[string]string{first: "topology.example.com/rack", second: "topology.example.com/row"},
		},
	}
	plan, err := BuildPlan(types.ComponentEngine, input.DesiredSpec, input.ObservedState)
	if err != nil || plan.InstanceAt(0) == nil || plan.InstanceAt(1) != nil {
		t.Fatalf("published counts should select gang 0, got %v, error %v", plan.Instances, err)
	}
	var pods []*corev1.Pod
	for _, runner := range []string{types.RunnerLeader, types.RunnerWorker} {
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:   query.PodName(owner, types.ComponentEngine, 1, runner, 0),
				Labels: map[string]string{query.LabelRunner: runner, query.LabelRevisionHash: "second", query.LabelInstanceIdx: "1"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
			}},
		})
	}
	input.AuthoritativePods = &types.ComponentPodSnapshot{Pods: pods, ByInstance: map[int32][]*corev1.Pod{1: pods}}
	if err := RankScaleDownInstances(t.Context(), types.Deps{}, input, &plan); err != nil {
		t.Fatal(err)
	}
	if plan.InstanceAt(1) == nil || plan.InstanceAt(0) != nil {
		t.Fatalf("only gang 1 still serves, got %v", plan.Instances)
	}
	if diff := cmp.Diff(map[int32]string{1: input.ObservedState.TopologyKeyByRevision[second]}, plan.InstanceTopologyKeys); diff != "" {
		t.Fatalf("the remaining gang needs its own key (-want +got): %s", diff)
	}
}

// Memory use when selecting instance indexes.

// indexSelectionShape is one shape of a Component: how many Instances it
// has and how many pods each runs.
type indexSelectionShape struct {
	name            string
	instances, pods int
}

// indexSelectionShapes are the budget's shapes: the largest reference
// replica of single-pod Instances and a quarter of it, 160 gangs of a
// leader and seven workers, and the largest reference gang service,
// 1,725 gangs of a leader and one worker.
func indexSelectionShapes() []indexSelectionShape {
	return []indexSelectionShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// indexSelectionMoment is one moment of a Component's life the selection
// is read at: the rows it records then and the indexes the plan keeps.
type indexSelectionMoment struct {
	name    string
	picture func(shape indexSelectionShape) indexPicture
	want    func(shape indexSelectionShape) []int32
}

// pairedEvery is how many Instances share one surge pair at the moments
// that have pairs: one Instance in ten is a source.
const pairedEvery = 10

// indexSelectionMoments are the moments: at rest, every row Ready; a
// scale-up with a quarter of the count still to add; one Instance in ten
// mid gang surge with its replacement row claimed; the same pairs after
// the attempt failed; and the same pairs with the replacement promoted
// and the source retiring.
func indexSelectionMoments() []indexSelectionMoment {
	return []indexSelectionMoment{
		{name: "at-rest",
			picture: func(s indexSelectionShape) indexPicture {
				return indexPicture{rows: restingRows(s.instances, s.pods), replicas: int32(s.instances)}
			},
			want: func(s indexSelectionShape) []int32 { return ascendingIndexes(0, s.instances) }},
		{name: "scale-up",
			picture: func(s indexSelectionShape) indexPicture {
				return indexPicture{rows: restingRows(s.instances*3/4, s.pods), replicas: int32(s.instances)}
			},
			want: func(s indexSelectionShape) []int32 { return ascendingIndexes(0, s.instances) }},
		{name: "surge-pairs",
			picture: func(s indexSelectionShape) indexPicture {
				return indexPicture{rows: pairedRows(s, types.InstancePhaseUpdating, types.UpdateStepSurge), replicas: int32(s.instances)}
			},
			want: func(s indexSelectionShape) []int32 { return ascendingIndexes(0, s.instances+pairsOf(s)) }},
		{name: "failed-pairs",
			picture: func(s indexSelectionShape) indexPicture {
				return indexPicture{rows: pairedRows(s, types.InstancePhaseFailed, types.UpdateStepSurge), replicas: int32(s.instances)}
			},
			want: func(s indexSelectionShape) []int32 { return ascendingIndexes(0, s.instances+pairsOf(s)) }},
		{name: "retiring",
			picture: func(s indexSelectionShape) indexPicture {
				return indexPicture{rows: pairedRows(s, types.InstancePhaseUpdating, types.UpdateStepSurgeDrain), replicas: int32(s.instances)}
			},
			want: func(s indexSelectionShape) []int32 {
				var kept []int32
				for _, idx := range ascendingIndexes(0, s.instances+pairsOf(s)) {
					if idx >= int32(s.instances) || idx%pairedEvery != 0 {
						kept = append(kept, idx)
					}
				}
				return kept
			}},
	}
}

func pairsOf(s indexSelectionShape) int { return (s.instances + pairedEvery - 1) / pairedEvery }

func ascendingIndexes(from, to int) []int32 {
	out := make([]int32, 0, to-from)
	for idx := from; idx < to; idx++ {
		out = append(out, int32(idx))
	}
	return out
}

// restingRows are count rows at rest: every Instance Ready on the spec
// revision with all its pods serving.
func restingRows(count, pods int) []types.InstanceStatus {
	rows := make([]types.InstanceStatus, count)
	for i := range rows {
		rows[i] = types.InstanceStatus{
			Index: int32(i), Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: pictureRevisionA,
			PodCount: int32(pods), ServingPodCount: int32(pods), AvailablePodCount: int32(pods), Admitted: true,
		}
	}
	return rows
}

// pairedRows are the shape's rows with every tenth Instance the source of
// a gang surge, at the phase and step given, and its replacement row
// claimed above the count: a Creating surge-target row while the source
// is at the Surge step, a Failed one once the source has failed, and a
// promoted Ready row on the target revision once the source drains.
func pairedRows(s indexSelectionShape, phase types.InstancePhase, step string) []types.InstanceStatus {
	rows := restingRows(s.instances, s.pods)
	for source := 0; source < s.instances; source += pairedEvery {
		surge := int32(s.instances + source/pairedEvery)
		rows[source].Phase = phase
		rows[source].TargetRevision = pictureRevisionB
		rows[source].Operation = &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, SurgeIndex: &surge, TargetRevision: pictureRevisionB}
		switch {
		case step == types.UpdateStepSurgeDrain:
			rows = append(rows, promotedReplacement(surge, pictureRevisionB))
		case phase == types.InstancePhaseFailed:
			rows = append(rows, gangSurgeReplacementRow(surge, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget))
		default:
			rows = append(rows, gangSurgeReplacementRow(surge, types.InstancePhaseCreating, types.UpdateStepGangSurgeTarget))
		}
	}
	return rows
}

// restingPlanInput is the desired spec and the observed state BuildPlan
// reads for a Component at rest of the shape.
func restingPlanInput(s indexSelectionShape) (types.WorkloadDesiredSpec, types.WorkloadObservedState) {
	desired := types.WorkloadDesiredSpec{Replicas: int32(s.instances), Runners: []types.Runner{{Name: types.RunnerDefault, Size: 1}}}
	if s.pods > 1 {
		desired.MultiPod = true
		desired.Runners = []types.Runner{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: int32(s.pods - 1)}}
	}
	return desired, types.WorkloadObservedState{InstanceStatuses: restingRows(s.instances, s.pods)}
}

// TestIndexSelectionStaysWithinBudget holds the allocations and the bytes
// of the plan's index selection at each shape and moment, and of the whole
// plan at rest, to the recorded golden, so a change in the plan's cost is
// made on purpose and carries its reason. Beside the golden, the indexes
// the selection keeps at each moment are the ones the moment names.
func TestIndexSelectionStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "index_selection_allocations.json"), *updateIndexSelection)
	defer golden.Close()
	for _, shape := range indexSelectionShapes() {
		for _, moment := range indexSelectionMoments() {
			pic := moment.picture(shape)
			if diff := cmp.Diff(moment.want(shape), pic.chosen()); diff != "" {
				t.Errorf("%s/%s: the indexes kept (-want +got):\n%s", shape.name, moment.name, diff)
			}
			prefix := shape.name + "/" + moment.name + "/selection"
			golden.Check(prefix+"/allocations", func() { pic.chosen() })
			golden.CheckBytes(prefix+"/bytes", func() { pic.chosen() })
		}
		desired, observed := restingPlanInput(shape)
		prefix := shape.name + "/at-rest/BuildPlan"
		golden.Check(prefix+"/allocations", func() { mustBuildPlan(t, desired, observed) })
		golden.CheckBytes(prefix+"/bytes", func() { mustBuildPlan(t, desired, observed) })
	}
}

func mustBuildPlan(tb testing.TB, desired types.WorkloadDesiredSpec, observed types.WorkloadObservedState) {
	if _, err := BuildPlan(types.ComponentEngine, desired, observed); err != nil {
		tb.Fatal(err)
	}
}

// BenchmarkIndexSelectionAtRest is the cost of the plan's index selection
// at each shape and moment, and of the whole plan at rest.
func BenchmarkIndexSelectionAtRest(b *testing.B) {
	for _, shape := range indexSelectionShapes() {
		for _, moment := range indexSelectionMoments() {
			pic := moment.picture(shape)
			b.Run(shape.name+"/"+moment.name+"/selection", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					pic.chosen()
				}
			})
		}
		desired, observed := restingPlanInput(shape)
		b.Run(shape.name+"/at-rest/BuildPlan", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				mustBuildPlan(b, desired, observed)
			}
		})
	}
}

// Selecting the instance indexes to keep or create.

// pictureRow builders, each one row as a pass records it.
func readyRow(index int32) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: pictureRevisionA, PodCount: 1, ServingPodCount: 1}
}

// readyOutOfRotation is a Ready row whose published counts say one of its
// pods left rotation, which ranks it behind every Ready row in rotation.
func readyOutOfRotation(index int32) types.InstanceStatus {
	row := readyRow(index)
	row.PodCount, row.ServingPodCount = 2, 1
	return row
}

// gangSurgeSource is the source of a gang surge whose replacement is built
// at surge: Updating at the Surge step, or Failed once the attempt ended.
func gangSurgeSource(index, surge int32, phase types.InstancePhase) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Incarnation: 1, Phase: phase, RunningRevision: pictureRevisionA, TargetRevision: pictureRevisionB,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, SurgeIndex: &surge, TargetRevision: pictureRevisionB}}
}

// migrationSource is a source mid-move whose replacement is built at surge.
func migrationSource(index, surge int32) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: pictureRevisionA,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "request-a", SurgeIndex: &surge}}
}

// drainingSurgeSource is the source of a single-pod or gang surge at the
// SurgeDrain step: its replacement is up and the old pod set drains.
func drainingSurgeSource(index, surge int32) types.InstanceStatus {
	row := gangSurgeSource(index, surge, types.InstancePhaseUpdating)
	row.Operation.Step = types.UpdateStepSurgeDrain
	return row
}

func indexSet(indexes ...int32) map[int32]struct{} {
	set := make(map[int32]struct{}, len(indexes))
	for _, idx := range indexes {
		set[idx] = struct{}{}
	}
	return set
}

// indexPictureCase is one picture of the selection's inputs and the
// indexes the plan keeps on it.
type indexPictureCase struct {
	name    string
	picture indexPicture
	want    []int32
}

// indexPicturesInWords are the pictures where the rows are read by their
// index: rows in any order, a repeated index, a replacement row found
// whatever its position, a failed gang surge pair read against the row at
// its replacement's index, a scale-up filling the gaps, a count already
// filled, a held revision and a roll target.
var indexPicturesInWords = []indexPictureCase{
	{name: "rows in index order at rest",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), readyRow(1), readyRow(2), readyRow(3)}, replicas: 4},
		want:    []int32{0, 1, 2, 3}},
	{name: "rows out of index order answer in index order",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(3), readyRow(1), readyRow(0), readyRow(2)}, replicas: 4},
		want:    []int32{0, 1, 2, 3}},
	{name: "a scale-down ranks the rows wherever they sit",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(3), readyOutOfRotation(1), readyRow(0), readyRow(2)}, replicas: 3},
		want:    []int32{0, 2, 3}},
	{name: "two rows with one index: the later row's reading counts",
		picture: indexPicture{rows: []types.InstanceStatus{readyOutOfRotation(0), readyOutOfRotation(1), readyRow(1)}, replicas: 1},
		want:    []int32{1}},
	{name: "two rows with one index: the index is kept once",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), readyRow(1), readyRow(1)}, replicas: 3},
		want:    []int32{0, 1, 2}},
	{name: "a promoted move retires its source, the replacement listed first",
		picture: indexPicture{rows: []types.InstanceStatus{promotedReplacement(0, pictureRevisionA), readyRow(1), migrationSource(2, 0)}, replicas: 2},
		want:    []int32{0, 1}},
	{name: "a promoted move retires its source, the replacement listed last",
		picture: indexPicture{rows: []types.InstanceStatus{migrationSource(2, 0), readyRow(1), promotedReplacement(0, pictureRevisionA)}, replicas: 2},
		want:    []int32{0, 1}},
	{name: "a move whose replacement is not yet Ready keeps both halves whatever the count",
		picture: indexPicture{rows: []types.InstanceStatus{migrationSource(0, 2), readyRow(1),
			{Index: 2, Phase: types.InstancePhaseCreating, Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate}}}, replicas: 1},
		want: []int32{0, 2}},
	{name: "a promoted gang surge retires its source and keeps the replacement",
		picture: indexPicture{rows: []types.InstanceStatus{drainingSurgeSource(0, 3), readyRow(1), readyRow(2), promotedReplacement(3, pictureRevisionB)}, replicas: 3},
		want:    []int32{1, 2, 3}},
	{name: "a replacement index with two rows: the later row is the one read",
		picture: indexPicture{rows: []types.InstanceStatus{drainingSurgeSource(0, 2), readyRow(1), promotedReplacement(2, pictureRevisionB),
			{Index: 2, Phase: types.InstancePhaseCreating}}, replicas: 2},
		want: []int32{0, 1, 2}},
	{name: "a gang surge in flight keeps both halves whatever the count",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), gangSurgeSource(1, 2, types.InstancePhaseUpdating),
			gangSurgeReplacementRow(2, types.InstancePhaseCreating, types.UpdateStepGangSurgeTarget)}, replicas: 1},
		want: []int32{1, 2}},
	{name: "a failed gang surge source whose replacement index another row holds keeps both",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 2, types.InstancePhaseFailed), readyRow(1), readyRow(2)}, replicas: 1},
		want:    []int32{0, 2}},
	{name: "a failed gang surge source whose replacement index is empty waits behind the Ready rows",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 5, types.InstancePhaseFailed), readyRow(1)}, replicas: 1},
		want:    []int32{1}},
	{name: "a failed gang surge source whose replacement index is empty fills the next slot",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 5, types.InstancePhaseFailed), readyRow(1)}, replicas: 2},
		want:    []int32{0, 1}},
	{name: "a failed gang surge pair waits whole behind the Ready rows",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 2, types.InstancePhaseFailed), readyRow(1),
			gangSurgeReplacementRow(2, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget)}, replicas: 1},
		want: []int32{1}},
	{name: "a failed gang surge pair follows its source in behind the Ready rows",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 2, types.InstancePhaseFailed), readyRow(1),
			gangSurgeReplacementRow(2, types.InstancePhaseFailed, types.UpdateStepGangSurgeTargetCleanup)}, replicas: 2},
		want: []int32{0, 1, 2}},
	{name: "a failed gang surge pair listed replacement first follows the same way",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeReplacementRow(2, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget),
			readyRow(1), gangSurgeSource(0, 2, types.InstancePhaseFailed)}, replicas: 2},
		want: []int32{0, 1, 2}},
	{name: "two failed sources naming one replacement: the lower index fills a slot alone",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(1, 3, types.InstancePhaseFailed), gangSurgeSource(0, 3, types.InstancePhaseFailed),
			readyRow(2), gangSurgeReplacementRow(3, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget)}, replicas: 2},
		want: []int32{0, 2}},
	{name: "two failed sources naming one replacement: the first listed brings it in",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(1, 3, types.InstancePhaseFailed), gangSurgeSource(0, 3, types.InstancePhaseFailed),
			readyRow(2), gangSurgeReplacementRow(3, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget)}, replicas: 3},
		want: []int32{0, 1, 2, 3}},
	{name: "a failed gang surge pair counts as cordoned when its replacement is",
		picture: indexPicture{rows: []types.InstanceStatus{gangSurgeSource(0, 3, types.InstancePhaseFailed), readyOutOfRotation(1), readyOutOfRotation(2),
			gangSurgeReplacementRow(3, types.InstancePhaseFailed, types.UpdateStepGangSurgeTarget)}, replicas: 2, cordoned: indexSet(3)},
		want: []int32{1, 2}},
	{name: "a scale-up fills the gaps lowest first",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), readyRow(2), readyRow(5)}, replicas: 5},
		want:    []int32{0, 1, 2, 3, 5}},
	{name: "no rows: the count is new indexes",
		picture: indexPicture{replicas: 3},
		want:    []int32{0, 1, 2}},
	{name: "a count already filled adds nothing",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), readyRow(1), readyRow(2), readyRow(3)}, replicas: 2},
		want:    []int32{0, 1}},
	{name: "a row on a held revision leaves before a row on a sound one",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), {Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: pictureRevisionB, PodCount: 1, ServingPodCount: 1}},
			replicas: 1, blocks: []types.RetryBlock{{TargetRevision: pictureRevisionA, State: types.RetryBlockHeld}}},
		want: []int32{1}},
	{name: "a serving row on the roll's target is kept ahead of one off it",
		picture: indexPicture{rows: []types.InstanceStatus{readyRow(0), {Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: pictureRevisionB, PodCount: 1, ServingPodCount: 1}},
			replicas: 1, rollTarget: pictureRevisionB},
		want: []int32{1}},
}

// TestInstancePlanIndices_OnEveryPicture holds the selection's answer on
// each of indexPicturesInWords.
func TestInstancePlanIndices_OnEveryPicture(t *testing.T) {
	for _, tc := range indexPicturesInWords {
		t.Run(tc.name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, tc.picture.chosen()); diff != "" {
				t.Errorf("instancePlanIndices (-want +got):\n%s", diff)
			}
		})
	}
}

// recordedPictures is the file the random pictures' answers are kept in:
// each picture spelled in words, and beside it the indexes the selection
// keeps, spelled in ascending order ("0 1 5"; "" when it keeps none).
type recordedPictures struct {
	Reason   string            `json:"reason"`
	Seed     int64             `json:"seed"`
	Pictures int               `json:"pictures"`
	Answers  map[string]string `json:"answers"`
}

const (
	indexSelectionSeed     = 2026
	indexSelectionPictures = 600
)

// TestInstancePlanIndices_RandomPicturesAsRecorded holds the selection's
// answer on random pictures of rows, counts, cordons, blocks and roll
// targets to the answers recorded in testdata/index_selection_pictures.json,
// each picture spelled in words beside its answer. The pictures come from
// one seed, so the file names every picture the check reads.
func TestInstancePlanIndices_RandomPicturesAsRecorded(t *testing.T) {
	path := filepath.Join("testdata", "index_selection_pictures.json")
	painter := &picturePainter{random: rand.New(rand.NewSource(indexSelectionSeed))}
	answers := map[string]string{}
	for i := 0; i < indexSelectionPictures; i++ {
		pic := painter.picture()
		answers[spellPicture(pic)] = spellIndexes(pic.chosen())
	}
	if *updateIndexSelection {
		writeRecordedPictures(t, path, answers)
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the recorded pictures: %v", err)
	}
	var recorded recordedPictures
	if err := json.Unmarshal(data, &recorded); err != nil {
		t.Fatalf("decoding the recorded pictures: %v", err)
	}
	if recorded.Seed != indexSelectionSeed || recorded.Pictures != indexSelectionPictures || len(recorded.Answers) != len(answers) {
		t.Fatalf("%s records %d answers of %d pictures from seed %d; this run painted %d distinct pictures of %d from seed %d: rerun with -update-index-selection",
			path, len(recorded.Answers), recorded.Pictures, recorded.Seed, len(answers), indexSelectionPictures, indexSelectionSeed)
	}
	moved := 0
	for _, picture := range slices.Sorted(mapKeys(answers)) {
		want, found := recorded.Answers[picture]
		if !found {
			moved++
			t.Errorf("picture not recorded: %s", picture)
			continue
		}
		if got := answers[picture]; got != want {
			moved++
			t.Errorf("the selection's answer moved on %s: recorded [%s], got [%s]", picture, want, got)
		}
	}
	if moved > 0 {
		t.Errorf("%d of %d pictures moved; a change made on purpose re-records them with -update-index-selection and names its reason in the file", moved, len(answers))
	}
}

func mapKeys(answers map[string]string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range answers {
			if !yield(key) {
				return
			}
		}
	}
}

func writeRecordedPictures(t *testing.T, path string, answers map[string]string) {
	t.Helper()
	recorded := recordedPictures{
		Reason:   "The plan's index selection, read on random pictures of up to eight rows over the indexes 0 to 7: every phase, both generations and slots, revisions, pod counts in and out of rotation, update, migrate, restart and create operations at every step with or without a replacement index and a request, a crash remembered after Ready; counts 0 to 6, cordoned Instances, a held, backing-off or retrying revision, and a roll target. Each picture is spelled beside the indexes the selection keeps, in ascending order. Re-record with -update-index-selection and write here what changed the answers and why that is intended.",
		Seed:     indexSelectionSeed,
		Pictures: indexSelectionPictures,
		Answers:  answers,
	}
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(recorded); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// picturePainter paints random pictures from one seed.
type picturePainter struct {
	random *rand.Rand
}

func (p *picturePainter) pick(n int) int          { return p.random.Intn(n) }
func (p *picturePainter) chance(percent int) bool { return p.random.Intn(100) < percent }

var (
	pictureRevisions = []string{"", pictureRevisionA, pictureRevisionB}
	picturePhases    = []types.InstancePhase{types.InstancePhaseReady, types.InstancePhaseReady, types.InstancePhaseReady,
		types.InstancePhaseUpdating, types.InstancePhaseMigrating, types.InstancePhaseFailed, types.InstancePhaseCreating,
		types.InstancePhasePending, types.InstancePhaseRestarting}
	pictureOperationTypes = []types.InstanceOperationType{types.InstanceOperationUpdate, types.InstanceOperationUpdate, types.InstanceOperationUpdate,
		types.InstanceOperationMigrate, types.InstanceOperationMigrate, types.InstanceOperationRestart, types.InstanceOperationCreate}
	pictureSteps = []string{"", types.UpdateStepSurge, types.UpdateStepSurgeDrain, types.UpdateStepSurgeDrainSettle,
		types.UpdateStepGangSurgeTarget, types.UpdateStepGangSurgeTargetCleanup, types.UpdateStepDrain, types.UpdateStepInPlace}
	pictureBlockStates = []types.RetryBlockState{types.RetryBlockHeld, types.RetryBlockBackoff, types.RetryBlockRetryInProgress}
	pictureReadyAt     = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

// picture paints up to eight rows over the indexes 0 to 7, each index at
// most once and the rows in any order, with a count, cordons, blocks and a
// roll target. Two rows with one index are the explicit pictures' alone: a
// Component records each Instance once.
func (p *picturePainter) picture() indexPicture {
	count := p.pick(9)
	order := p.random.Perm(8)
	rows := make([]types.InstanceStatus, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, p.row(int32(order[i])))
	}
	pic := indexPicture{rows: rows, replicas: int32(p.pick(7)), rollTarget: pictureRevisions[p.pick(len(pictureRevisions))]}
	for idx := int32(0); idx < 8; idx++ {
		if p.chance(12) {
			if pic.cordoned == nil {
				pic.cordoned = map[int32]struct{}{}
			}
			pic.cordoned[idx] = struct{}{}
		}
	}
	if p.chance(60) {
		pic.blocks = []types.RetryBlock{{TargetRevision: pictureRevisions[1+p.pick(2)], State: pictureBlockStates[p.pick(len(pictureBlockStates))]}}
	}
	return pic
}

func (p *picturePainter) row(index int32) types.InstanceStatus {
	row := types.InstanceStatus{
		Index:           index,
		Phase:           picturePhases[p.pick(len(picturePhases))],
		Incarnation:     int64(1 + p.pick(2)),
		ActiveOrdinal:   int32(p.pick(2)),
		RunningRevision: pictureRevisions[p.pick(len(pictureRevisions))],
		TargetRevision:  pictureRevisions[p.pick(len(pictureRevisions))],
		PodCount:        []int32{0, 1, 8}[p.pick(3)],
	}
	if row.PodCount > 0 {
		row.ServingPodCount = row.PodCount - int32(p.pick(2))
	}
	if p.chance(55) {
		row.Operation = p.operation()
	}
	if p.chance(15) {
		row.ReadySince = &metav1.Time{Time: pictureReadyAt}
		row.LastFailure = &types.InstanceTermination{Time: metav1.Time{Time: pictureReadyAt.Add(time.Minute)}}
	}
	return row
}

func (p *picturePainter) operation() *types.InstanceOperation {
	op := &types.InstanceOperation{
		Type:           pictureOperationTypes[p.pick(len(pictureOperationTypes))],
		Step:           pictureSteps[p.pick(len(pictureSteps))],
		TargetRevision: pictureRevisions[p.pick(len(pictureRevisions))],
	}
	if p.chance(60) {
		surge := int32(p.pick(8))
		op.SurgeIndex = &surge
	}
	if p.chance(50) {
		op.RequestUUID = "request-a"
	}
	return op
}

// spellPicture writes a picture in words, one row after another, then the
// count, the cordoned Instances, the roll target and the blocks.
func spellPicture(pic indexPicture) string {
	var text strings.Builder
	text.WriteString("rows[")
	for i := range pic.rows {
		if i > 0 {
			text.WriteString(" | ")
		}
		text.WriteString(spellRow(&pic.rows[i]))
	}
	fmt.Fprintf(&text, "] replicas=%d", pic.replicas)
	cordoned := slices.Sorted(mapIndexes(pic.cordoned))
	if len(cordoned) > 0 {
		fmt.Fprintf(&text, " cordoned=%v", cordoned)
	}
	if pic.rollTarget != "" {
		text.WriteString(" target=" + shortRevision(pic.rollTarget))
	}
	for _, block := range pic.blocks {
		fmt.Fprintf(&text, " block=%s:%s", shortRevision(block.TargetRevision), block.State)
	}
	return text.String()
}

func mapIndexes(set map[int32]struct{}) func(func(int32) bool) {
	return func(yield func(int32) bool) {
		for idx := range set {
			if !yield(idx) {
				return
			}
		}
	}
}

// spellIndexes writes the kept indexes in order, separated by spaces.
func spellIndexes(indexes []int32) string {
	words := make([]string, len(indexes))
	for i, idx := range indexes {
		words[i] = fmt.Sprint(idx)
	}
	return strings.Join(words, " ")
}

// shortRevision is the revision's last letter run: "a" for rev-aaaaaaaa.
func shortRevision(rev string) string {
	return strings.TrimPrefix(rev, "comp-rev-")[:1]
}

func spellRow(row *types.InstanceStatus) string {
	phase := string(row.Phase)
	if phase == "" {
		phase = "none"
	}
	parts := []string{fmt.Sprintf("%d:%s", row.Index, phase)}
	if row.Incarnation != 1 {
		parts = append(parts, fmt.Sprintf("generation=%d", row.Incarnation))
	}
	if row.ActiveOrdinal != 0 {
		parts = append(parts, fmt.Sprintf("slot=%d", row.ActiveOrdinal))
	}
	if row.RunningRevision != "" {
		parts = append(parts, "runs="+shortRevision(row.RunningRevision))
	}
	if row.TargetRevision != "" {
		parts = append(parts, "to="+shortRevision(row.TargetRevision))
	}
	if row.PodCount != 0 {
		parts = append(parts, fmt.Sprintf("serving=%d/%d", row.ServingPodCount, row.PodCount))
	}
	if row.Operation != nil {
		parts = append(parts, spellOperation(row.Operation))
	}
	if row.LastFailure != nil {
		parts = append(parts, "crashed-after-ready")
	}
	return strings.Join(parts, " ")
}

func spellOperation(op *types.InstanceOperation) string {
	text := "op=" + string(op.Type)
	if op.Step != "" {
		text += ":" + op.Step
	}
	if op.SurgeIndex != nil {
		text += fmt.Sprintf("->%d", *op.SurgeIndex)
	}
	if op.TargetRevision != "" {
		text += "=" + shortRevision(op.TargetRevision)
	}
	if op.RequestUUID != "" {
		text += "+request"
	}
	return text
}

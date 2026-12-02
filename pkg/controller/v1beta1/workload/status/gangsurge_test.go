package status

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"

	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRestoreGangSurgeTargetMarker_StrongOwnershipGuard(t *testing.T) {
	source := fixture.UpdatingRowAtSurge(3)
	surgeIndex := *source.Operation.SurgeIndex
	targetRevision := source.Operation.TargetRevision
	tests := []struct {
		name           string
		prepare        func(*terminalMutationStore)
		wantResolution GangSurgeTargetMarker
		wantWrites     int
	}{
		{
			name:           "exact source restores marker",
			wantResolution: GangSurgeTargetMarkerRestored,
			wantWrites:     1,
		},
		{
			name: "wire-normalized source restores marker",
			prepare: func(store *terminalMutationStore) {
				current := store.statuses[source.Index]
				current.Operation.StartedAt = metav1.NewTime(current.Operation.StartedAt.Truncate(time.Second))
				current.Operation.LastProgressAt = metav1.NewTime(current.Operation.LastProgressAt.Truncate(time.Second))
				store.statuses[source.Index] = current
			},
			wantResolution: GangSurgeTargetMarkerRestored,
			wantWrites:     1,
		},
		{
			name: "existing matching marker is confirmed",
			prepare: func(store *terminalMutationStore) {
				store.statuses[surgeIndex] = types.InstanceStatus{
					Index:          surgeIndex,
					Incarnation:    1,
					Phase:          types.InstancePhaseCreating,
					TargetRevision: targetRevision,
					Operation: &types.InstanceOperation{
						ID:             "existing-target",
						Type:           types.InstanceOperationUpdate,
						Step:           types.UpdateStepGangSurgeTarget,
						TargetRevision: targetRevision,
					},
				}
			},
			wantResolution: GangSurgeTargetMarkerActive,
		},
		{
			name: "existing cleanup marker is reported",
			prepare: func(store *terminalMutationStore) {
				marker := types.InstanceStatus{
					Index:          surgeIndex,
					Incarnation:    1,
					Phase:          types.InstancePhaseCreating,
					TargetRevision: targetRevision,
					Operation: &types.InstanceOperation{
						ID:             "existing-target",
						Type:           types.InstanceOperationUpdate,
						Step:           types.UpdateStepGangSurgeTargetCleanup,
						TargetRevision: targetRevision,
					},
				}
				store.statuses[surgeIndex] = marker
			},
			wantResolution: GangSurgeTargetMarkerCleanup,
		},
		{
			name: "source ownership drift rejects marker",
			prepare: func(store *terminalMutationStore) {
				current := store.statuses[source.Index]
				current.Operation.ID = "replacement-source"
				store.statuses[source.Index] = current
			},
		},
		{
			name: "owner recreation rejects marker",
			prepare: func(store *terminalMutationStore) {
				store.ownerUID = "owner-b"
			},
		},
		{
			name: "occupied target rejects marker",
			prepare: func(store *terminalMutationStore) {
				store.statuses[surgeIndex] = types.InstanceStatus{
					Index: surgeIndex, Incarnation: 4, Phase: types.InstancePhaseReady,
					RunningRevision: "unrelated",
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &terminalMutationStore{
				ownerUID: "owner-a",
				statuses: map[int32]types.InstanceStatus{source.Index: cloneTerminalStatus(source)},
			}
			if test.prepare != nil {
				test.prepare(store)
			}
			input := types.ReconcileInput{
				OwnerObject:                          &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
				FinalizeInstanceResources:            func(context.Context, int32) (bool, error) { return true, nil },
				ApplyInstanceMutationsWithRetryBlock: store.apply,
			}

			resolution, err := RestoreGangSurgeTarget(
				context.Background(), input, &source, surgeIndex, targetRevision, time.Minute,
			)
			if err != nil || resolution != test.wantResolution {
				t.Fatalf("result: resolution=%v err=%v", resolution, err)
			}
			if store.writes != test.wantWrites {
				t.Fatalf("row writes=%d want %d", store.writes, test.wantWrites)
			}
			if test.wantResolution == GangSurgeTargetMarkerRestored || test.wantResolution == GangSurgeTargetMarkerActive {
				marker := store.statuses[surgeIndex]
				if !gangSurgeTargetMatches(&marker, targetRevision) {
					t.Fatalf("target marker=%+v", marker)
				}
			}
		})
	}
}

func TestClaimGangSurgeDrain_RejectsAuthoritativePairDrift(t *testing.T) {
	const targetRevision = "pair-guard-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	target := gangSurgeActiveTarget(surgeIndex, targetRevision)
	tests := []struct {
		name   string
		mutate func(map[int32]types.InstanceStatus)
	}{
		{
			name: "source lifecycle",
			mutate: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[source.Index]
				changed.Operation.ID = "replacement-source"
				statuses[source.Index] = changed
			},
		},
		{
			name: "target lifecycle",
			mutate: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[target.Index]
				changed.Operation.ID = "replacement-target"
				statuses[target.Index] = changed
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statuses := map[int32]types.InstanceStatus{
				source.Index: cloneTerminalStatus(source),
				target.Index: cloneTerminalStatus(target),
			}
			test.mutate(statuses)
			store := &terminalMutationStore{ownerUID: "owner-a", statuses: statuses}
			input := gangSurgeRecoveryInput("owner-a", "pair-guard", "test-ns", store,
				cloneTerminalStatus(source), cloneTerminalStatus(target))

			claimed, err := StampGangSurgeDrainStep(context.Background(), input, &source, &target)
			if err != nil || claimed || store.writes != 0 {
				t.Fatalf("claim with drift: claimed=%v writes=%d err=%v", claimed, store.writes, err)
			}
		})
	}
}

func TestPromoteGangSurgeTarget_RejectsAuthoritativePairDrift(t *testing.T) {
	const targetRevision = "promotion-guard-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	source.Operation.Step = types.UpdateStepSurgeDrain
	target := gangSurgeActiveTarget(surgeIndex, targetRevision)
	tests := []struct {
		name   string
		mutate func(map[int32]types.InstanceStatus)
	}{
		{
			name: "source lifecycle",
			mutate: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[source.Index]
				changed.Operation.ID = "replacement-source"
				statuses[source.Index] = changed
			},
		},
		{
			name: "target lifecycle",
			mutate: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[target.Index]
				changed.Operation.ID = "replacement-target"
				statuses[target.Index] = changed
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statuses := map[int32]types.InstanceStatus{
				source.Index: cloneTerminalStatus(source),
				target.Index: cloneTerminalStatus(target),
			}
			test.mutate(statuses)
			store := &terminalMutationStore{ownerUID: "owner-a", statuses: statuses}
			input := gangSurgeRecoveryInput("owner-a", "promotion-guard", "test-ns", store,
				cloneTerminalStatus(source), cloneTerminalStatus(target))

			promoted, err := StampGangSurgeTargetReady(context.Background(), input, &source, &target, targetRevision)
			if err != nil || promoted || store.writes != 0 {
				t.Fatalf("promotion with drift: promoted=%v writes=%d err=%v", promoted, store.writes, err)
			}
			if current := store.statuses[target.Index]; current.Operation == nil || current.Operation.ID != "replacement-target" && test.name == "target lifecycle" {
				t.Fatalf("promotion changed authoritative target: %+v", current)
			}
		})
	}
}

func TestGangSurge_TargetConflictRollbackGuardsAuthoritativePair(t *testing.T) {
	surgeIndex := int32(2)
	const targetRevision = "gang-pair-guard-engine-newrev"
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	occupied := types.InstanceStatus{
		Index:           surgeIndex,
		Incarnation:     8,
		Phase:           types.InstancePhaseReady,
		RunningRevision: "unrelated-revision",
	}
	tests := []struct {
		name       string
		ownerUID   k8stypes.UID
		storeUID   k8stypes.UID
		mutateLive func(map[int32]types.InstanceStatus)
	}{
		{
			name:     "owner changed",
			ownerUID: "owner-a",
			storeUID: "owner-b",
		},
		{
			name:     "source lifecycle changed",
			ownerUID: "owner-a",
			storeUID: "owner-a",
			mutateLive: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[source.Index]
				changed.Operation.Step = types.UpdateStepSurgeDrain
				statuses[source.Index] = changed
			},
		},
		{
			name:     "target lifecycle changed",
			ownerUID: "owner-a",
			storeUID: "owner-a",
			mutateLive: func(statuses map[int32]types.InstanceStatus) {
				changed := statuses[occupied.Index]
				changed.Incarnation++
				statuses[occupied.Index] = changed
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statuses := map[int32]types.InstanceStatus{
				source.Index:   cloneTerminalStatus(source),
				occupied.Index: cloneTerminalStatus(occupied),
			}
			if test.mutateLive != nil {
				test.mutateLive(statuses)
			}
			store := &terminalMutationStore{ownerUID: test.storeUID, statuses: statuses}
			input := gangSurgeRecoveryInput(test.ownerUID, "gang-pair-guard", "test-ns", store,
				cloneTerminalStatus(source), cloneTerminalStatus(occupied))

			reset, err := ResetGangSurgeSource(context.Background(), input, &source, &occupied)
			if err != nil || reset {
				t.Fatalf("guarded rollback: reset=%v err=%v", reset, err)
			}
			if store.writes != 0 {
				t.Fatalf("guarded rollback status writes=%d want 0", store.writes)
			}
		})
	}
}

// The cleanup step lands on the marker only while both rows are still the
// pair the pass read; a marker re-pinned since is left alone, and one
// already on the cleanup step is confirmed without a write.
func TestStampGangSurgeTargetCleanupStep_RejectsPairDriftAndConfirmsItsOwnWrite(t *testing.T) {
	const targetRevision = "cleanup-guard-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	marker := gangSurgeActiveTarget(surgeIndex, targetRevision)

	drifted := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), marker.Index: cloneTerminalStatus(marker),
	}}
	changed := drifted.statuses[marker.Index]
	changed.Operation.ID = "replacement-target"
	drifted.statuses[marker.Index] = changed
	input := gangSurgeRecoveryInput("owner-a", "cleanup-guard", "test-ns", drifted, cloneTerminalStatus(source), cloneTerminalStatus(marker))
	stepped, err := StampGangSurgeTargetCleanupStep(context.Background(), input, &source, &marker)
	if err != nil || stepped || drifted.writes != 0 {
		t.Fatalf("cleanup step with drift: stepped=%v writes=%d err=%v", stepped, drifted.writes, err)
	}

	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), marker.Index: cloneTerminalStatus(marker),
	}}
	input = gangSurgeRecoveryInput("owner-a", "cleanup-guard", "test-ns", store, cloneTerminalStatus(source), cloneTerminalStatus(marker))
	stepped, err = StampGangSurgeTargetCleanupStep(context.Background(), input, &source, &marker)
	if err != nil || !stepped || store.writes != 1 {
		t.Fatalf("cleanup step: stepped=%v writes=%d err=%v", stepped, store.writes, err)
	}
	if !GangSurgeCleanupTargetClaimMatches(ptr(store.statuses[marker.Index]), targetRevision) {
		t.Fatalf("marker = %+v, want the cleanup step", store.statuses[marker.Index])
	}
	stepped, err = StampGangSurgeTargetCleanupStep(context.Background(), input, &source, &marker)
	if err != nil || !stepped || store.writes != 1 {
		t.Fatalf("repeated cleanup step: stepped=%v writes=%d err=%v, want confirmed without a write", stepped, store.writes, err)
	}
}

// The cleanup marker is restored only against the source the pass read:
// an absent slot gets it, a live marker is moved onto it, and a source
// whose lifecycle drifted writes nothing.
func TestRestoreGangSurgeTargetCleanup_FencesOnTheSource(t *testing.T) {
	const targetRevision = "restore-cleanup-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)

	drifted := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{source.Index: cloneTerminalStatus(source)}}
	changed := drifted.statuses[source.Index]
	changed.Operation.ID = "replacement-source"
	drifted.statuses[source.Index] = changed
	input := gangSurgeRecoveryInput("owner-a", "restore-cleanup", "test-ns", drifted, cloneTerminalStatus(source))
	restored, err := RestoreGangSurgeTargetCleanup(context.Background(), input, &source, surgeIndex, targetRevision, time.Minute)
	if err != nil || restored || drifted.writes != 0 {
		t.Fatalf("restore with drift: restored=%v writes=%d err=%v", restored, drifted.writes, err)
	}

	absent := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{source.Index: cloneTerminalStatus(source)}}
	input = gangSurgeRecoveryInput("owner-a", "restore-cleanup", "test-ns", absent, cloneTerminalStatus(source))
	restored, err = RestoreGangSurgeTargetCleanup(context.Background(), input, &source, surgeIndex, targetRevision, time.Minute)
	if err != nil || !restored || absent.writes != 1 || !GangSurgeCleanupTargetClaimMatches(ptr(absent.statuses[surgeIndex]), targetRevision) {
		t.Fatalf("restore into an absent slot: restored=%v writes=%d err=%v marker=%+v", restored, absent.writes, err, absent.statuses[surgeIndex])
	}

	live := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), surgeIndex: gangSurgeActiveTarget(surgeIndex, targetRevision),
	}}
	input = gangSurgeRecoveryInput("owner-a", "restore-cleanup", "test-ns", live, cloneTerminalStatus(source))
	restored, err = RestoreGangSurgeTargetCleanup(context.Background(), input, &source, surgeIndex, targetRevision, time.Minute)
	if err != nil || !restored || live.writes != 1 || !GangSurgeCleanupTargetClaimMatches(ptr(live.statuses[surgeIndex]), targetRevision) {
		t.Fatalf("restore over a live marker: restored=%v writes=%d err=%v marker=%+v", restored, live.writes, err, live.statuses[surgeIndex])
	}
}

// The reset-and-remove commits the source reset and the marker removal
// together, only while both rows are the pair the pass read; a marker
// that drifted since writes nothing and finalizes nothing.
func TestResetGangSurgeSourceAndRemoveMarker_CommitsBothOrNeither(t *testing.T) {
	const targetRevision = "abandon-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	marker := gangSurgeActiveTarget(surgeIndex, targetRevision)
	marker.Operation.Step = types.UpdateStepGangSurgeTargetCleanup
	deps := types.Deps{Expectations: types.NewExpectations()}

	drifted := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), marker.Index: cloneTerminalStatus(marker),
	}}
	changed := drifted.statuses[marker.Index]
	changed.Incarnation++
	drifted.statuses[marker.Index] = changed
	finalizes := 0
	input := gangSurgeRecoveryInput("owner-a", "abandon", "test-ns", drifted, cloneTerminalStatus(source), cloneTerminalStatus(marker))
	input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) { finalizes++; return true, nil }
	reset, err := ResetGangSurgeSourceAndRemoveMarker(context.Background(), deps, input, &source, &marker, surgeIndex, source.RunningRevision, targetRevision, "Stuck", types.CauseWorkload)
	if err != nil || reset || drifted.writes != 0 || finalizes != 0 {
		t.Fatalf("reset with drift: reset=%v writes=%d finalizes=%d err=%v", reset, drifted.writes, finalizes, err)
	}

	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), marker.Index: cloneTerminalStatus(marker),
	}}
	input = gangSurgeRecoveryInput("owner-a", "abandon", "test-ns", store, cloneTerminalStatus(source), cloneTerminalStatus(marker))
	input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) { finalizes++; return true, nil }
	reset, err = ResetGangSurgeSourceAndRemoveMarker(context.Background(), deps, input, &source, &marker, surgeIndex, source.RunningRevision, targetRevision, "Stuck", types.CauseWorkload)
	if err != nil || !reset || store.writes != 1 || finalizes != 1 {
		t.Fatalf("reset: reset=%v writes=%d finalizes=%d err=%v", reset, store.writes, finalizes, err)
	}
	if _, present := store.statuses[marker.Index]; present {
		t.Fatal("the marker must be removed in the same write")
	}
	if got := store.statuses[source.Index]; got.Phase != types.InstancePhaseReady || got.Operation != nil || got.RunningRevision != source.RunningRevision {
		t.Fatalf("source = %+v, want Ready on its running revision", got)
	}
}

// A source that never ran a revision has nothing to be Ready on: the
// reset leaves it in the fresh-start Failed shape with its failure record
// kept, and removes the marker in the same write. The write's own
// postcondition must accept that shape, or the adapter refuses it.
func TestResetGangSurgeSourceAndRemoveMarker_NeverPromotedSourceEndsFailed(t *testing.T) {
	const targetRevision = "abandon-engine-newrev"
	surgeIndex := int32(2)
	source := gangSurgeRecoverySource(surgeIndex, targetRevision)
	source.RunningRevision = ""
	source.LastFailure = &types.InstanceTermination{Reason: types.PodGroupOwnershipConflictReason}
	marker := gangSurgeActiveTarget(surgeIndex, targetRevision)
	marker.Operation.Step = types.UpdateStepGangSurgeTargetCleanup
	deps := types.Deps{Expectations: types.NewExpectations()}
	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{
		source.Index: cloneTerminalStatus(source), marker.Index: cloneTerminalStatus(marker),
	}}
	input := gangSurgeRecoveryInput("owner-a", "abandon", "test-ns", store, cloneTerminalStatus(source), cloneTerminalStatus(marker))
	input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) { return true, nil }

	reset, err := ResetGangSurgeSourceAndRemoveMarker(context.Background(), deps, input, &source, &marker, surgeIndex, "", "", "", types.CauseUnattributed)
	if err != nil || !reset || store.writes != 1 {
		t.Fatalf("reset: reset=%v writes=%d err=%v", reset, store.writes, err)
	}
	if _, present := store.statuses[marker.Index]; present {
		t.Fatal("the marker must be removed in the same write")
	}
	got := store.statuses[source.Index]
	if got.Phase != types.InstancePhaseFailed || got.Operation != nil || got.RunningRevision != "" || got.TargetRevision != "" {
		t.Fatalf("source = %+v, want the fresh-start Failed shape", got)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != types.PodGroupOwnershipConflictReason {
		t.Fatalf("LastFailure = %+v, want kept", got.LastFailure)
	}
}

// A gang surge source whose replacement gang lost members after it took
// over serving is written Failed with its surge kept and no deadline on it,
// as every Failed row with an operation; the step, the surge index and the
// retry count stay and the loss is recorded. The next attempt runs under a
// deadline of its own from its start.
func TestReplacementLost_CarriesNoDeadline(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC))
	surgeIndex := int32(2)
	waitSince := metav1.NewTime(now.Add(-time.Minute))
	row := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "rev-a", TargetRevision: "rev-b", Operation: &types.InstanceOperation{
		ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain, TargetRevision: "rev-b", SurgeIndex: &surgeIndex, RetryCount: 1,
		StartedAt: now, LastProgressAt: now, Deadline: metav1.NewTime(now.Add(30 * time.Minute)), PlacementWaitSince: &waitSince}}
	before := *row.Operation
	termination := &types.InstanceTermination{Reason: "ReplacementLost", Message: "replacement gang (surge-index=2) lost 1 of 2 member(s) after it took over serving", Time: now}
	if !StampReplacementLost(termination)(&row) || row.Phase != types.InstancePhaseFailed || row.Operation == nil {
		t.Fatalf("row = %+v, want Failed with the surge kept", row)
	}
	if !row.Operation.Deadline.IsZero() {
		t.Errorf("deadline = %v, want none on a Failed row", row.Operation.Deadline)
	}
	if row.Operation.PlacementWaitSince != nil {
		t.Errorf("placement wait = %v, want none left on the ended attempt", row.Operation.PlacementWaitSince)
	}
	if row.Operation.ID != before.ID || row.Operation.Step != before.Step || row.Operation.RetryCount != before.RetryCount ||
		row.Operation.SurgeIndex == nil || *row.Operation.SurgeIndex != surgeIndex || row.LastFailure == nil || row.LastFailure.Reason != termination.Reason {
		t.Errorf("operation = %+v, want %+v with the loss recorded", *row.Operation, before)
	}

	later := now.Add(5 * time.Minute)
	input := types.ReconcileInput{
		Clock: clocktesting.NewFakeClock(later),
		MutateInstance: func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
			mutate(&row)
			return nil
		},
	}
	started, err := RearmGangSurgeRebuild(context.Background(), input, &row, nil, 30*time.Minute)
	if err != nil || !started || row.Phase != types.InstancePhaseUpdating || row.Operation == nil {
		t.Fatalf("next attempt: started=%t err=%v row=%+v, want Updating at the drain step", started, err, row)
	}
	if want := metav1.NewTime(later.Add(30 * time.Minute)); !row.Operation.Deadline.Equal(&want) || !row.Operation.StartedAt.Equal(&metav1.Time{Time: later}) {
		t.Errorf("next attempt: started %v deadline %v, want started %v with a full timeout from then %v", row.Operation.StartedAt, row.Operation.Deadline, later, want)
	}
	if row.Operation.RetryCount != before.RetryCount+1 {
		t.Errorf("next attempt: retry count = %d, want %d", row.Operation.RetryCount, before.RetryCount+1)
	}
	checkNextMemberLoss(t, &row, termination.Reason, metav1.NewTime(later))
}

func TestGangSurgeRebuild_ReadsSourceAfterTheWaitWrite(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	source, replacement := lostGangSource(now), waitingGangReplacement(now)
	source.Index, replacement.Index = 4, 7
	source.Operation.SurgeIndex = &replacement.Index
	store := newRowWriter(source, replacement)
	input := store.input(now)
	rows := []types.InstanceStatus{replacement, source}
	input.ObservedState.InstanceStatuses = rows
	input.ObservedState.IndexRows()
	var writes []int32
	writeRow := input.MutateInstance
	input.MutateInstance = func(call context.Context, index int32, change func(*types.InstanceStatus) bool) error {
		writes = append(writes, index)
		if err := writeRow(call, index, change); err != nil {
			return err
		}
		// A writer can refresh its mirror in the order returned by the API.
		copy(rows, []types.InstanceStatus{store.rows[4], store.rows[7]})
		return nil
	}
	opened, err := RearmGangSurgeRebuild(context.Background(), input,
		input.ObservedState.Instance(4), input.ObservedState.Instance(7), time.Minute)
	if opened || err != nil || store.writes != 1 || !slices.Equal(writes, []int32{7, 7}) {
		t.Fatalf("opened=%t error=%v calls=%v writes=%d, want false, nil, [7 7], 1", opened, err, writes, store.writes)
	}
	if store.rows[4].Phase != types.InstancePhaseFailed || store.rows[7].Operation.PlacementWaitSince != nil {
		t.Fatalf("source phase=%s replacement wait=%v", store.rows[4].Phase, store.rows[7].Operation.PlacementWaitSince)
	}
}

func checkNextMemberLoss(t *testing.T, row *types.InstanceStatus, reason string, at metav1.Time) {
	t.Helper()
	loss := &types.InstanceTermination{Reason: reason, Message: "two members missing", Time: at}
	if !StampReplacementLost(loss)(row) || row.LastFailure == nil ||
		row.LastFailure.Message != loss.Message || !row.LastFailure.Time.Equal(&at) {
		t.Fatalf("next attempt recorded %+v, want %+v", row.LastFailure, loss)
	}
	if StampReplacementLost(loss)(row) {
		t.Fatal("observing the same loss twice changed the record")
	}
}

func TestGangSurgeRebuild_NamesTheRebuild(t *testing.T) {
	runGangRebuildRules(t, []gangRebuildRule{
		{name: "missing source writes nothing", noSource: true,
			wantWrites: 0, wantOrder: []int32{}, wantSource: "unchanged", wantWait: "kept",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "source without an operation writes nothing", noOperation: true,
			wantWrites: 0, wantOrder: []int32{}, wantSource: "unchanged", wantWait: "kept",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "source without a target revision writes nothing", noTarget: true,
			wantWrites: 0, wantOrder: []int32{}, wantSource: "unchanged", wantWait: "kept",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "nil replacement names no row", noReplacement: true, wantStarted: true,
			wantWrites: 1, wantOrder: []int32{0}, wantSource: "opened", wantWait: "kept",
			wantRetryCalls: 1, wantRetryAbsent: true},
		{name: "replacement without an operation names no row", replacementNoOperation: true, wantStarted: true,
			wantWrites: 1, wantOrder: []int32{0}, wantSource: "opened", wantWait: "kept",
			wantRetryCalls: 1, wantRetryAbsent: true},
		{name: "replacement without a wait names no row", replacementNoWait: true, wantStarted: true,
			wantWrites: 1, wantOrder: []int32{0}, wantSource: "opened", wantWait: "kept",
			wantRetryCalls: 1, wantRetryAbsent: true},
	})
}

func TestGangSurgeRebuild_SingleRowWrites(t *testing.T) {
	runGangRebuildRules(t, []gangRebuildRule{
		{name: "matching source opens the next attempt", backoffRetry: true, wantStarted: true,
			wantWrites: 2, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "cleared",
			wantRetryCalls: 1, wantRetryState: types.RetryBlockRetryInProgress},
		{name: "changed source is left alone", driftSource: true,
			wantWrites: 1, wantOrder: []int32{2, 0}, wantSource: "unchanged", wantWait: "cleared",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "source write error fails the call", failSource: true, wantErr: "source write refused", wantCause: errSourceWrite,
			wantWrites: 1, wantOrder: []int32{2, 0}, wantSource: "unchanged", wantWait: "cleared",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "wait clear error stops before the source", failClear: true, wantErr: "wait clear refused", wantCause: errClearWrite,
			wantWrites: 0, wantOrder: []int32{2}, wantSource: "unchanged", wantWait: "kept",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "wait on a moved claim stays", moveClaim: true, wantStarted: true,
			wantWrites: 1, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "kept",
			wantRetryCalls: 1, wantRetryAbsent: true},
		{name: "no retry writer still opens the attempt", noRetryWriter: true, wantStarted: true,
			wantWrites: 2, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "cleared",
			wantRetryCalls: 0, wantRetryAbsent: true},
		{name: "retry write error keeps the opened attempt", backoffRetry: true, failRetry: true, wantStarted: true,
			wantErr: "mark retry in progress (rev=rev-b): retry write refused", wantCause: errRetryWrite,
			wantWrites: 2, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "cleared",
			wantRetryCalls: 1, wantRetryState: types.RetryBlockBackoff},
		{name: "retry record already in progress is left alone", busyRetry: true, wantStarted: true,
			wantWrites: 2, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "cleared",
			wantRetryCalls: 1, wantRetrySame: true},
		{name: "no timeout leaves no deadline", zeroTimeout: true, wantStarted: true,
			wantWrites: 2, wantOrder: []int32{2, 0}, wantSource: "opened", wantWait: "cleared",
			wantRetryCalls: 1, wantRetryAbsent: true},
	})
}

func TestGangSurgeRebuild_BatchedWrite(t *testing.T) {
	runGangRebuildRules(t, []gangRebuildRule{
		{name: "batched write opens the attempt with the wait in one write", batch: true, backoffRetry: true, wantStarted: true,
			wantWrites: 1, wantApplies: 1, wantSource: "opened", wantWait: "cleared",
			wantRetryState: types.RetryBlockRetryInProgress},
		{name: "batched write without a replacement moves the source alone", batch: true, noReplacement: true, dropReplacementRow: true, wantStarted: true,
			wantWrites: 1, wantApplies: 1, wantSource: "opened",
			wantReplacementAbsent: true, wantRetryAbsent: true},
		{name: "moved source loses the race", batch: true, driftSource: true,
			wantWrites: 0, wantApplies: 1, wantSource: "unchanged", wantWait: "kept",
			wantRetryAbsent: true},
		{name: "changed owner loses the race", batch: true, driftOwner: true,
			wantWrites: 0, wantApplies: 1, wantSource: "unchanged", wantWait: "kept",
			wantRetryAbsent: true},
		{name: "missing owner fails the write", batch: true, noOwner: true,
			wantErr:    "has:non-empty status owner UID",
			wantWrites: 0, wantApplies: 0, wantSource: "unchanged", wantWait: "kept",
			wantRetryAbsent: true},
		{name: "failed batch write fails the call", batch: true, failBatch: true, wantErr: "batch write refused", wantCause: errBatchWrite,
			wantWrites: 0, wantApplies: 1, wantSource: "unchanged", wantWait: "kept",
			wantRetryAbsent: true},
		{name: "batched wait on a moved claim stays", batch: true, moveClaim: true, wantStarted: true,
			wantWrites: 1, wantApplies: 1, wantSource: "opened", wantWait: "kept",
			wantRetryAbsent: true},
		{name: "batched retry record already in progress is left alone", batch: true, busyRetry: true, wantStarted: true,
			wantWrites: 1, wantApplies: 1, wantSource: "opened", wantWait: "cleared",
			wantRetrySame: true},
	})
}

// Each rule describes the rows read, the writes that fail and the expected result.
type gangRebuildRule struct {
	name                   string
	batch                  bool
	noSource               bool
	noOperation            bool
	noTarget               bool
	noReplacement          bool
	replacementNoOperation bool
	replacementNoWait      bool
	noRetryWriter          bool
	noOwner                bool
	zeroTimeout            bool
	backoffRetry           bool
	busyRetry              bool
	driftSource            bool
	driftOwner             bool
	moveClaim              bool
	failSource             bool
	failClear              bool
	failRetry              bool
	failBatch              bool
	dropReplacementRow     bool
	wantStarted            bool
	wantErr                string
	wantCause              error
	wantSource             string
	wantWait               string
	wantWrites             int
	wantOrder              []int32
	wantApplies            int
	wantRetryState         types.RetryBlockState
	wantRetryCalls         int
	wantRetrySame          bool
	wantRetryAbsent        bool
	wantReplacementAbsent  bool
}

var (
	errSourceWrite = errors.New("source write refused")
	errClearWrite  = errors.New("wait clear refused")
	errRetryWrite  = errors.New("retry write refused")
	errBatchWrite  = errors.New("batch write refused")
)

func runGangRebuildRules(t *testing.T, rules []gangRebuildRule) {
	t.Helper()
	now := time.Unix(0, 0).UTC()
	timeout := 30 * time.Minute
	for _, rule := range rules {
		t.Run(rule.name, func(t *testing.T) {
			passedSource, passedReplacement := rule.readRows(now)
			stores := &gangRebuildStores{
				singleRow: newGangRebuildSingleRowStore(lostGangSource(now), waitingGangReplacement(now)),
				batched:   &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{0: lostGangSource(now), 2: waitingGangReplacement(now)}},
			}
			rule.prepareStores(stores)
			seen := gangRebuildSeen{now: now, timeout: timeout}
			if rule.zeroTimeout {
				seen.timeout = 0
			}
			if rule.batch {
				seen.snapshot(stores.batched.statuses)
				input := gangSurgeRecoveryInput("owner-a", "rebuild", "test-ns", stores.batched, lostGangSource(now), waitingGangReplacement(now))
				input.Clock = clocktesting.NewFakeClock(now)
				if rule.noOwner {
					input.OwnerObject = nil
				}
				seen.started, seen.err = RearmGangSurgeRebuild(context.Background(), input, passedSource, passedReplacement, seen.timeout)
				seen.readBatch(stores.batched)
			} else {
				seen.snapshot(stores.singleRow.rows)
				input := stores.singleRow.input(now, !rule.noRetryWriter)
				seen.started, seen.err = RearmGangSurgeRebuild(context.Background(), input, passedSource, passedReplacement, seen.timeout)
				seen.readSingleRowWrites(stores.singleRow)
			}
			rule.check(t, seen)
		})
	}
}

func (rule gangRebuildRule) readRows(now time.Time) (source, replacement *types.InstanceStatus) {
	readSource := lostGangSource(now)
	readReplacement := waitingGangReplacement(now)
	source, replacement = &readSource, &readReplacement
	if rule.noSource {
		source = nil
	} else if rule.noOperation {
		readSource.Operation = nil
	} else if rule.noTarget {
		readSource.Operation.TargetRevision = ""
	}
	if rule.noReplacement {
		replacement = nil
	} else if rule.replacementNoOperation {
		readReplacement.Operation = nil
	} else if rule.replacementNoWait {
		readReplacement.Operation.PlacementWaitSince = nil
	}
	return source, replacement
}

func (rule gangRebuildRule) prepareStores(stores *gangRebuildStores) {
	rows := stores.singleRow.rows
	if rule.batch {
		rows = stores.batched.statuses
	}
	if rule.driftSource {
		rows[0].Operation.ID = "another-source"
	}
	if rule.moveClaim {
		rows[2].Operation.Step = types.UpdateStepGangSurgeTargetCleanup
	}
	if rule.driftOwner {
		stores.batched.ownerUID = "owner-b"
	}
	rule.presetRetry(stores)
	if rule.failSource {
		stores.singleRow.failWrites = map[int32]error{0: errSourceWrite}
	}
	if rule.failClear {
		stores.singleRow.failWrites = map[int32]error{2: errClearWrite}
	}
	if rule.failRetry {
		stores.singleRow.retryErr = errRetryWrite
	}
	if rule.failBatch {
		stores.batched.applyErr = errBatchWrite
	}
	if rule.dropReplacementRow {
		delete(stores.batched.statuses, 2)
	}
}

func (rule gangRebuildRule) presetRetry(stores *gangRebuildStores) {
	if !rule.backoffRetry && !rule.busyRetry {
		return
	}
	block := backoffRetryBlock()
	if rule.busyRetry {
		block = busyRetryBlock()
	}
	rule.storeRetry(stores, block)
}

func (rule gangRebuildRule) storeRetry(stores *gangRebuildStores, block types.RetryBlock) {
	if !rule.batch {
		stores.singleRow.retry["rev-b"] = block
		return
	}
	if stores.batched.retryBlock == nil {
		stores.batched.retryBlock = map[string]types.RetryBlock{}
	}
	stores.batched.retryBlock["rev-b"] = block
}

func (rule gangRebuildRule) check(t *testing.T, seen gangRebuildSeen) {
	t.Helper()
	if seen.started != rule.wantStarted {
		t.Fatalf("started = %v, want %v (err = %v)", seen.started, rule.wantStarted, seen.err)
	}
	rule.checkErr(t, seen.err)
	rule.checkWrites(t, seen)
	rule.checkRows(t, seen)
	rule.checkRetry(t, seen)
}

func (rule gangRebuildRule) checkErr(t *testing.T, err error) {
	t.Helper()
	if rule.wantErr == "" {
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		return
	}
	if rule.wantCause != nil && !errors.Is(err, rule.wantCause) {
		t.Fatalf("error %v must retain the write error %v", err, rule.wantCause)
	}
	if rest, found := strings.CutPrefix(rule.wantErr, "has:"); found {
		if err == nil || !strings.Contains(err.Error(), rest) {
			t.Fatalf("err = %v, want it to contain %q", err, rest)
		}
		return
	}
	if err == nil || err.Error() != rule.wantErr {
		t.Fatalf("err = %v, want %q", err, rule.wantErr)
	}
}

func (rule gangRebuildRule) checkWrites(t *testing.T, seen gangRebuildSeen) {
	t.Helper()
	if seen.writes != rule.wantWrites {
		t.Fatalf("writes = %d, want %d", seen.writes, rule.wantWrites)
	}
	if rule.batch {
		if seen.applies != rule.wantApplies {
			t.Fatalf("batch writes = %d, want %d", seen.applies, rule.wantApplies)
		}
		return
	}
	if rule.wantOrder != nil && !slices.Equal(seen.order, rule.wantOrder) {
		t.Fatalf("write order = %v, want %v", seen.order, rule.wantOrder)
	}
	if seen.retryCalls != rule.wantRetryCalls {
		t.Fatalf("retry writes = %d, want %d", seen.retryCalls, rule.wantRetryCalls)
	}
}

func (rule gangRebuildRule) checkRows(t *testing.T, seen gangRebuildSeen) {
	t.Helper()
	switch rule.wantSource {
	case "opened":
		checkOpenedNextAttempt(t, seen.source, lostGangSource(seen.now), seen.now, seen.timeout)
	case "unchanged":
		if !reflect.DeepEqual(seen.source, seen.beforeSource) {
			t.Fatalf("source = %+v, want %+v", seen.source, seen.beforeSource)
		}
	}
	switch rule.wantWait {
	case "cleared":
		if seen.replacement.Operation == nil || seen.replacement.Operation.PlacementWaitSince != nil {
			t.Fatalf("replacement wait = %+v, want none left", seen.replacement.Operation)
		}
	case "kept":
		want := waitingGangReplacement(seen.now).Operation.PlacementWaitSince
		if seen.replacement.Operation == nil || seen.replacement.Operation.PlacementWaitSince == nil ||
			!seen.replacement.Operation.PlacementWaitSince.Time.Equal(want.Time) {
			t.Fatalf("replacement wait = %+v, want %v", seen.replacement.Operation, want)
		}
	}
	if rule.wantReplacementAbsent && seen.replacementFound {
		t.Fatalf("replacement row = %+v, want the batch to name no row for it", seen.replacement)
	}
}

func (rule gangRebuildRule) checkRetry(t *testing.T, seen gangRebuildSeen) {
	t.Helper()
	if rule.wantRetryState != "" {
		if !seen.retryFound || seen.retry.State != rule.wantRetryState {
			t.Fatalf("retry record = %+v, want state %q", seen.retry, rule.wantRetryState)
		}
	}
	if rule.wantRetrySame && !reflect.DeepEqual(seen.retry, busyRetryBlock()) {
		t.Fatalf("retry record = %+v, want %+v", seen.retry, busyRetryBlock())
	}
	if rule.wantRetryAbsent && seen.retryFound {
		t.Fatalf("retry record = %+v, want none written", seen.retry)
	}
}

type gangRebuildSeen struct {
	now              time.Time
	timeout          time.Duration
	started          bool
	err              error
	source           types.InstanceStatus
	beforeSource     types.InstanceStatus
	replacement      types.InstanceStatus
	replacementFound bool
	writes           int
	order            []int32
	applies          int
	retry            types.RetryBlock
	retryFound       bool
	retryCalls       int
}

func (seen *gangRebuildSeen) snapshot(rows map[int32]types.InstanceStatus) {
	seen.beforeSource = rows[0]
}

func (seen *gangRebuildSeen) readBatch(store *terminalMutationStore) {
	seen.source = store.statuses[0]
	seen.replacement, seen.replacementFound = store.statuses[2]
	seen.writes = store.writes
	seen.applies = store.applyCall
	seen.retry, seen.retryFound = store.retryBlock["rev-b"]
}

func (seen *gangRebuildSeen) readSingleRowWrites(store *gangRebuildSingleRowStore) {
	seen.source = store.rows[0]
	seen.replacement, seen.replacementFound = store.rows[2]
	seen.writes = store.writes
	seen.order = store.order
	seen.retry, seen.retryFound = store.retry["rev-b"]
	seen.retryCalls = store.retryCalls
}

type gangRebuildStores struct {
	singleRow *gangRebuildSingleRowStore
	batched   *terminalMutationStore
}

// The single-row store records each attempted write, including writes it refuses.
type gangRebuildSingleRowStore struct {
	rows       map[int32]types.InstanceStatus
	order      []int32
	writes     int
	failWrites map[int32]error
	retry      map[string]types.RetryBlock
	retryCalls int
	retryErr   error
}

func newGangRebuildSingleRowStore(rows ...types.InstanceStatus) *gangRebuildSingleRowStore {
	store := &gangRebuildSingleRowStore{rows: map[int32]types.InstanceStatus{}, retry: map[string]types.RetryBlock{}}
	for _, row := range rows {
		store.rows[row.Index] = row
	}
	return store
}

func (store *gangRebuildSingleRowStore) input(now time.Time, withRetryWriter bool) types.ReconcileInput {
	built := types.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateInstance: func(_ context.Context, index int32, mutate func(*types.InstanceStatus) bool) error {
			store.order = append(store.order, index)
			if err, fail := store.failWrites[index]; fail {
				return err
			}
			row, found := store.rows[index]
			if !found {
				row = types.InstanceStatus{Index: index}
			}
			if mutate(&row) {
				store.rows[index] = row
				store.writes++
			}
			return nil
		},
	}
	if withRetryWriter {
		built.MutateRetryBlock = func(_ context.Context, revision string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
			store.retryCalls++
			if store.retryErr != nil {
				return store.retryErr
			}
			block := store.retry[revision]
			if mutate(&block) == types.RetryBlockPersist {
				block.TargetRevision = revision
				store.retry[revision] = block
			}
			return nil
		}
	}
	return built
}

// lostGangSource is a source whose replacement gang lost members: Failed
// with the surge kept and no deadline on it.
func lostGangSource(now time.Time) types.InstanceStatus {
	surgeIndex := int32(2)
	past := metav1.NewTime(now.Add(-time.Hour))
	return types.InstanceStatus{
		Index:           0,
		Incarnation:     3,
		Phase:           types.InstancePhaseFailed,
		RunningRevision: "rev-a",
		TargetRevision:  "rev-b",
		Operation: &types.InstanceOperation{
			ID:             "gang-update-0",
			Type:           types.InstanceOperationUpdate,
			Step:           types.UpdateStepSurgeDrain,
			TargetRevision: "rev-b",
			SurgeIndex:     &surgeIndex,
			RetryCount:     1,
			StartedAt:      past,
			LastProgressAt: past,
		},
		LastFailure: &types.InstanceTermination{Reason: "ReplacementLost", Message: "replacement gang lost a member", Time: past},
	}
}

// waitingGangReplacement is the live replacement claim with the ended
// attempt's wait still on it.
func waitingGangReplacement(now time.Time) types.InstanceStatus {
	row := gangSurgeActiveTarget(2, "rev-b")
	wait := metav1.NewTime(now.Add(-time.Minute))
	row.Operation.PlacementWaitSince = &wait
	return row
}

func backoffRetryBlock() types.RetryBlock {
	return types.RetryBlock{TargetRevision: "rev-b", State: types.RetryBlockBackoff}
}

func busyRetryBlock() types.RetryBlock {
	return types.RetryBlock{TargetRevision: "rev-b", State: types.RetryBlockRetryInProgress, AttemptsStarted: 3}
}

// checkOpenedNextAttempt requires the opened shape: Updating with the
// retry counted and the deadline a full timeout from the start, every
// other field the one before read.
func checkOpenedNextAttempt(t *testing.T, after, before types.InstanceStatus, now time.Time, timeout time.Duration) {
	t.Helper()
	if after.Phase != types.InstancePhaseUpdating {
		t.Fatalf("phase = %q, want Updating", after.Phase)
	}
	if after.Operation == nil || before.Operation == nil {
		t.Fatalf("operation = %+v, want the attempt %+v opened", after.Operation, before.Operation)
	}
	opened := *after.Operation
	if opened.RetryCount != before.Operation.RetryCount+1 {
		t.Fatalf("retry count = %d, want %d", opened.RetryCount, before.Operation.RetryCount+1)
	}
	if !opened.StartedAt.Time.Equal(now) || !opened.LastProgressAt.Time.Equal(now) {
		t.Fatalf("start = %v progress = %v, want %v", opened.StartedAt, opened.LastProgressAt, now)
	}
	if timeout <= 0 {
		if !opened.Deadline.IsZero() {
			t.Fatalf("deadline = %v, want none", opened.Deadline)
		}
	} else if !opened.Deadline.Time.Equal(now.Add(timeout)) {
		t.Fatalf("deadline = %v, want %v", opened.Deadline, now.Add(timeout))
	}
	opened.RetryCount = before.Operation.RetryCount
	opened.StartedAt = before.Operation.StartedAt
	opened.LastProgressAt = before.Operation.LastProgressAt
	opened.Deadline = before.Operation.Deadline
	if !reflect.DeepEqual(opened, *before.Operation) {
		t.Fatalf("operation = %+v, want %+v apart from the count and the times", opened, *before.Operation)
	}
	row := after
	row.Phase = before.Phase
	row.Operation = before.Operation
	if !reflect.DeepEqual(row, before) {
		t.Fatalf("row = %+v, want %+v apart from the phase and the operation", row, before)
	}
}

// The adapter checks the stored row when it cannot tell whether the update succeeded.
func TestGangSurgeRebuild_BatchAcceptsTheOpenedRow(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	source := lostGangSource(now)
	var seen []types.InstanceMutation
	var seenRevision string
	input := types.ReconcileInput{
		Clock:       clocktesting.NewFakeClock(now),
		OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
		ApplyInstanceMutationsWithRetryBlock: func(_ context.Context, mutations []types.InstanceMutation, revision string, _ func(*types.RetryBlock) types.RetryBlockDisposition) error {
			seen, seenRevision = mutations, revision
			return nil
		},
	}
	if _, err := RearmGangSurgeRebuild(context.Background(), input, &source, nil, 30*time.Minute); err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if len(seen) != 1 || seen[0].Index != source.Index {
		t.Fatalf("mutations = %+v, want the source row alone", seen)
	}
	if seenRevision != "rev-b" {
		t.Fatalf("revision = %q, want the target revision", seenRevision)
	}
	opened := lostGangSource(now)
	opened.Phase = types.InstancePhaseUpdating
	opened.Operation.RetryCount = 2
	opened.Operation.StartedAt = metav1.NewTime(now)
	opened.Operation.LastProgressAt = metav1.NewTime(now)
	opened.Operation.Deadline = metav1.NewTime(now.Add(30 * time.Minute))
	unopened := lostGangSource(now)
	unopened.Operation = nil
	uncounted := Clone(opened)
	uncounted.Operation.RetryCount--
	later := Clone(opened)
	later.Operation.RetryCount++
	wrongPhase := opened
	wrongPhase.Phase = types.InstancePhaseFailed
	rows := []struct {
		name string
		row  *types.InstanceStatus
		want bool
	}{
		{name: "opened attempt", row: &opened, want: true},
		{name: "no row", row: nil, want: false},
		{name: "wrong phase", row: &wrongPhase, want: false},
		{name: "no operation", row: &unopened, want: false},
		{name: "retry not counted", row: &uncounted, want: false},
		{name: "later retry", row: &later, want: false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if got := seen[0].Postcondition(row.row); got != row.want {
				t.Fatalf("accepts = %v, want %v", got, row.want)
			}
		})
	}
	fresh := func() types.InstanceMutationSnapshot {
		return types.InstanceMutationSnapshot{OwnerUID: "owner-a", Instances: map[int32]types.InstanceStatus{0: lostGangSource(now)}}
	}
	if !seen[0].BatchPrecondition(fresh()) {
		t.Fatal("fence rejects the rows the pass read")
	}
	moved := fresh()
	drifted := moved.Instances[0]
	drifted.Operation.ID = "another-source"
	moved.Instances[0] = drifted
	if seen[0].BatchPrecondition(moved) {
		t.Fatal("fence accepts a source another pass moved")
	}
	regenerated := fresh()
	regenerated.OwnerUID = "owner-b"
	if seen[0].BatchPrecondition(regenerated) {
		t.Fatal("fence accepts the rows of another owner")
	}
}

func TestGangSurgeRebuild_SelectsTheSourceAndItsOperationRevision(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	source, replacement := lostGangSource(now), waitingGangReplacement(now)
	source.Index, replacement.Index = 4, 7
	source.Operation.SurgeIndex = &replacement.Index
	source.TargetRevision = "rev-c"
	revision := source.Operation.TargetRevision

	t.Run("separate writes", func(t *testing.T) {
		store := newRowWriter(source, replacement)
		input := store.input(now)
		var indices []int32
		writeRow := input.MutateInstance
		input.MutateInstance = func(call context.Context, index int32, change func(*types.InstanceStatus) bool) error {
			indices = append(indices, index)
			return writeRow(call, index, change)
		}
		var retryRevision string
		input.MutateRetryBlock = func(_ context.Context, target string, _ func(*types.RetryBlock) types.RetryBlockDisposition) error {
			retryRevision = target
			return nil
		}
		opened, err := RearmGangSurgeRebuild(context.Background(), input, &source, &replacement, time.Minute)
		if err != nil || !opened || retryRevision != revision || !slices.Equal(indices, []int32{7, 4}) {
			t.Fatalf("opened=%t error=%v revision=%q rows=%v, want true, nil, %q, [7 4]", opened, err, retryRevision, indices, revision)
		}
		if operation := store.rows[replacement.Index].Operation; operation == nil || operation.PlacementWaitSince != nil {
			t.Fatalf("replacement %d needs an operation with its wait cleared, got %+v", replacement.Index, operation)
		}
	})

	t.Run("one batch", func(t *testing.T) {
		store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{4: source, 7: replacement}}
		input := gangSurgeRecoveryInput("owner-a", "rebuild", "test-ns", store, source, replacement)
		input.Clock = clocktesting.NewFakeClock(now)
		var indices []int32
		var retryRevision string
		input.ApplyInstanceMutationsWithRetryBlock = func(call context.Context, mutations []types.InstanceMutation, target string, update func(*types.RetryBlock) types.RetryBlockDisposition) error {
			for _, mutation := range mutations {
				indices = append(indices, mutation.Index)
			}
			retryRevision = target
			return store.apply(call, mutations, target, update)
		}
		opened, err := RearmGangSurgeRebuild(context.Background(), input, &source, &replacement, time.Minute)
		if err != nil || !opened || retryRevision != revision || !slices.Equal(indices, []int32{4, 7}) {
			t.Fatalf("opened=%t error=%v revision=%q rows=%v, want true, nil, %q, [4 7]", opened, err, retryRevision, indices, revision)
		}
		if operation := store.statuses[replacement.Index].Operation; operation == nil || operation.PlacementWaitSince != nil {
			t.Fatalf("replacement %d needs an operation with its wait cleared, got %+v", replacement.Index, operation)
		}
	})
}

// A restore reads the old gang before it decides what to do with the new gang's row.
func TestRestoreGangSurgeSlotOccupants(t *testing.T) {
	oldGang := gangSurgeRecoverySource(2, "v2")
	live := gangSurgeActiveTarget(2, "v2")
	cleanup := Clone(live)
	cleanup.Operation.Step = types.UpdateStepGangSurgeTargetCleanup
	other := gangSurgeActiveTarget(2, "v3")
	empty := types.InstanceStatus{Index: 2}
	created := expectedNewGangRecord(live.Operation.Step)
	createdForCleanup := expectedNewGangRecord(cleanup.Operation.Step)
	liveResult, cleanupResult := GangSurgeTargetMarkerActive, GangSurgeTargetMarkerCleanup
	restored := GangSurgeTargetMarkerRestored
	tests := []gangSlotCase{
		{name: "absent creates the live record", row: &empty, allowed: true, written: &created, result: restored},
		{name: "absent creates the cleanup record", cleanup: true, row: &empty, allowed: true, written: &createdForCleanup, result: restored},
		{name: "an existing empty row stops the write", seen: &empty},
		{name: "another revision stops the write", seen: &other},
		{name: "a different old gang stops the write", changedOldGang: true, seen: &live},
		{name: "a nonempty unrelated row refuses the mutation", row: &other, allowed: true},
		{name: "the live record is confirmed on read", seen: &live, allowed: true, result: liveResult},
		{name: "a live request keeps cleanup on read", seen: &cleanup, allowed: true, result: cleanupResult},
		{name: "cleanup at the requested step is confirmed on read", cleanup: true, seen: &cleanup, allowed: true, result: cleanupResult},
		{name: "the live record is confirmed by the mutation", row: &live, allowed: true, result: liveResult},
		{name: "a live request keeps cleanup during mutation", row: &cleanup, allowed: true, result: cleanupResult},
		{name: "cleanup already in place keeps its record", cleanup: true, row: &cleanup, allowed: true, result: cleanupResult},
		{name: "cleanup needs a write before it can report the move", cleanup: true, seen: &live, allowed: true},
		{name: "cleanup changes only the live record's step", cleanup: true, seen: &live, row: &live, allowed: true, written: &cleanup, result: restored},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { test.check(t, oldGang) })
	}
}

// The new gang starts at the requested step and gets the deadline for this attempt.
func expectedNewGangRecord(step string) types.InstanceStatus {
	at := metav1.NewTime(time.Unix(0, 0).UTC())
	return types.InstanceStatus{
		Index: 2, Incarnation: 1, Phase: types.InstancePhaseCreating, TargetRevision: "v2",
		Operation: &types.InstanceOperation{
			ID: "gangsurgetarget-2-0", Type: types.InstanceOperationUpdate, Step: step, TargetRevision: "v2",
			StartedAt: at, LastProgressAt: at, Deadline: metav1.NewTime(at.Add(time.Minute)),
		},
	}
}

type gangSlotCase struct {
	name           string
	cleanup        bool
	changedOldGang bool
	seen           *types.InstanceStatus
	row            *types.InstanceStatus
	allowed        bool
	written        *types.InstanceStatus
	result         GangSurgeTargetMarker
}

// The adapter can confirm a record in its snapshot or when it applies the row mutation.
func (test gangSlotCase) check(t *testing.T, oldGang types.InstanceStatus) {
	t.Helper()
	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{oldGang.Index: Clone(oldGang)}}
	if test.changedOldGang {
		store.statuses[oldGang.Index].Operation.ID = "next-attempt"
	}
	if test.seen != nil {
		store.statuses[2] = Clone(*test.seen)
	}
	input := gangSurgeRecoveryInput("owner-a", "service", "test-ns", store, oldGang)
	input.Clock = clocktesting.NewFakeClock(time.Unix(0, 0).UTC())
	input.ApplyInstanceMutationsWithRetryBlock = func(_ context.Context, mutations []types.InstanceMutation, revision string, retry func(*types.RetryBlock) types.RetryBlockDisposition) error {
		require.Len(t, mutations, 1)
		require.Empty(t, revision)
		require.Nil(t, retry)
		return test.apply(t, mutations[0], types.InstanceMutationSnapshot{OwnerUID: store.ownerUID, Instances: store.statuses})
	}
	request := gangSurgeSlotRestore{source: &oldGang, surgeIdx: 2, revision: "v2", step: types.UpdateStepGangSurgeTarget, timeout: time.Minute}
	if test.cleanup {
		request.step = types.UpdateStepGangSurgeTargetCleanup
		request.moveClaim = func(row *types.InstanceStatus) { row.Operation.Step = types.UpdateStepGangSurgeTargetCleanup }
	}
	write, err := newGuardedWrite(input)
	require.NoError(t, err)
	result, err := write.restoreGangSurgeSlot(t.Context(), input, request)
	require.NoError(t, err)
	require.Equal(t, test.result, result)
}

// A refused read ends the attempt. Only a row that the mutation changes earns a commit.
func (test gangSlotCase) apply(t *testing.T, mutation types.InstanceMutation, rows types.InstanceMutationSnapshot) error {
	t.Helper()
	require.Equal(t, int32(2), mutation.Index)
	allowed := mutation.BatchPrecondition(rows)
	require.Equal(t, test.allowed, allowed)
	if !allowed {
		return types.ErrStatusMutationPrecondition
	}
	if test.row == nil {
		return nil
	}
	row := Clone(*test.row)
	changed := mutation.Mutate(&row)
	require.Equal(t, test.written != nil, changed)
	if changed {
		require.Equal(t, *test.written, row)
		mutation.OnCommit(test.row, &row)
	} else {
		require.Equal(t, *test.row, row)
	}
	return nil
}

// A retry reads the owner's rows again. An error after confirmation still reaches the caller.
func TestRestoreGangSurgeSlotWriteResults(t *testing.T) {
	oldGang := gangSurgeRecoverySource(2, "v2")
	live := gangSurgeActiveTarget(2, "v2")
	for _, test := range []struct {
		name       string
		retry      bool
		writeError error
		wantError  error
	}{
		{name: "a new owner clears the earlier confirmation", retry: true},
		{name: "an ordinary write error takes precedence", writeError: errBatchWrite, wantError: errBatchWrite},
		{name: "a missing owner reports no claim", writeError: types.ErrStatusOwnerGone},
		{name: "a failed condition reports no claim", writeError: types.ErrStatusMutationPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{0: oldGang, 2: live}}
			input := gangSurgeRecoveryInput("owner-a", "service", "test-ns", store)
			input.ApplyInstanceMutationsWithRetryBlock = func(_ context.Context, mutations []types.InstanceMutation, _ string, _ func(*types.RetryBlock) types.RetryBlockDisposition) error {
				check := mutations[0].BatchPrecondition
				require.True(t, check(types.InstanceMutationSnapshot{OwnerUID: store.ownerUID, Instances: store.statuses}))
				if test.retry {
					require.False(t, check(types.InstanceMutationSnapshot{OwnerUID: "next-owner", Instances: store.statuses}))
				}
				return test.writeError
			}
			got, err := RestoreGangSurgeTarget(t.Context(), input, &oldGang, 2, "v2", time.Minute)
			require.Equal(t, GangSurgeTargetMarkerUnclaimed, got)
			require.Equal(t, test.wantError, err)
		})
	}
}

// A restored record uses the readiness timeout for this attempt.
func TestRestoreGangSurgeSlotUsesRequestedTimeout(t *testing.T) {
	start := time.Unix(120, 0).UTC()
	oldGang := gangSurgeRecoverySource(2, "v2")
	tests := []struct {
		name     string
		timeout  time.Duration
		deadline time.Time
	}{
		{name: "the record expires after 17 seconds", timeout: 17 * time.Second, deadline: start.Add(17 * time.Second)},
		{name: "an unbounded attempt has no deadline"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{oldGang.Index: Clone(oldGang)}}
			input := gangSurgeRecoveryInput("owner-a", "service", "test-ns", store, oldGang)
			input.Clock = clocktesting.NewFakeClock(start)
			got, err := RestoreGangSurgeTarget(t.Context(), input, &oldGang, 2, "v2", test.timeout)
			require.NoError(t, err)
			require.Equal(t, GangSurgeTargetMarkerRestored, got)
			operation := store.statuses[2].Operation
			require.NotNil(t, operation)
			require.Equal(t, start, operation.StartedAt.Time)
			require.Equal(t, test.deadline, operation.Deadline.Time)
		})
	}
}

// The adapter may read back a possible write or retry it with a fresh copy of the desired row.
func TestRestoreGangSurgeSlotChecksWrittenRecord(t *testing.T) {
	oldGang := gangSurgeRecoverySource(2, "v2")
	for _, step := range []string{types.UpdateStepGangSurgeTarget, types.UpdateStepGangSurgeTargetCleanup} {
		t.Run(step, func(t *testing.T) {
			store := &terminalMutationStore{ownerUID: "owner-a"}
			input := gangSurgeRecoveryInput("owner-a", "service", "test-ns", store)
			input.Clock = clocktesting.NewFakeClock(time.Unix(0, 0).UTC())
			input.ApplyInstanceMutationsWithRetryBlock = func(_ context.Context, mutations []types.InstanceMutation, _ string, _ func(*types.RetryBlock) types.RetryBlockDisposition) error {
				mutation := mutations[0]
				desired := expectedNewGangRecord(step)
				require.False(t, mutation.Postcondition(nil))
				require.True(t, mutation.Postcondition(&desired))
				other := Clone(desired)
				other.Operation.ID = "different-attempt"
				require.Equal(t, step == types.UpdateStepGangSurgeTargetCleanup, mutation.Postcondition(&other))
				other.Index++
				require.False(t, mutation.Postcondition(&other))
				copy := types.InstanceStatus{Index: 2}
				require.True(t, mutation.Mutate(&copy))
				copy.Operation.Step = types.UpdateStepSurge
				require.False(t, mutation.Postcondition(&copy))
				again := types.InstanceStatus{Index: 2}
				require.True(t, mutation.Mutate(&again))
				require.Equal(t, desired, again)
				return errBatchWrite
			}
			if step == types.UpdateStepGangSurgeTargetCleanup {
				done, err := RestoreGangSurgeTargetCleanup(t.Context(), input, &oldGang, 2, "v2", time.Minute)
				require.False(t, done)
				require.ErrorIs(t, err, errBatchWrite)
				return
			}
			result, err := RestoreGangSurgeTarget(t.Context(), input, &oldGang, 2, "v2", time.Minute)
			require.Equal(t, GangSurgeTargetMarkerUnclaimed, result)
			require.ErrorIs(t, err, errBatchWrite)
		})
	}
}

// Both rows must still describe the same pair when OME asks to end it.
func TestEndGangSurgePairChecksRows(t *testing.T) {
	ownerError := RequireOwner(types.ReconcileInput{}).Error()
	adapterError := RequireOwner(types.ReconcileInput{OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}}}).Error()
	tests := []gangPairEndCase{
		{name: "the owner is checked before an absent record", prepare: func(p *gangPairEndTest) { p.input.OwnerObject, p.record = nil, nil }, message: ownerError},
		{name: "the writer is checked before an absent record", prepare: func(p *gangPairEndTest) { p.input.ApplyInstanceMutationsWithRetryBlock, p.record = nil, nil }, message: adapterError},
		{name: "an absent record needs no read", prepare: func(p *gangPairEndTest) { p.record = nil }},
		{name: "another owner keeps both gangs", prepare: func(p *gangPairEndTest) { p.store.ownerUID = "next-owner" }, calls: "read"},
		{name: "a new old-gang attempt keeps both rows", prepare: func(p *gangPairEndTest) { p.store.statuses[p.oldGang.Index].Operation.ID = "next-attempt" }, calls: "read"},
		{name: "a missing old gang keeps the new gang", prepare: func(p *gangPairEndTest) { delete(p.store.statuses, p.oldGang.Index) }, calls: "read"},
		{name: "the record must be at the requested index", prepare: func(p *gangPairEndTest) { p.index++ }, calls: "read"},
		{name: "a new gang on another version keeps both rows", prepare: func(p *gangPairEndTest) { p.store.statuses[p.index].Operation.TargetRevision = "v3" }, calls: "read"},
		{name: "a read error stops cleanup", prepare: func(p *gangPairEndTest) { p.store.readErr = errBatchWrite }, calls: "read", message: errBatchWrite.Error(), cause: errBatchWrite},
		{name: "a missing owner during the read stops cleanup", prepare: func(p *gangPairEndTest) { p.store.readErr = types.ErrStatusOwnerGone }, calls: "read"},
	}
	for _, test := range tests {
		t.Run(test.name, test.check)
	}
}

// Each failed step stops the next one, including the final write and its pod bookkeeping.
func TestEndGangSurgePairWritesInOrder(t *testing.T) {
	tests := []gangPairEndCase{
		{name: "both rows and the retry change commit together", calls: "read prune cleanup write", pruned: true, ended: true},
		{name: "an unobserved retry block stays", prepare: func(p *gangPairEndTest) { p.input.ObservedState.RetryBlocks = nil }, calls: "read cleanup write", ended: true},
		{name: "only the new revision has an observed retry record", prepare: func(p *gangPairEndTest) {
			p.input.ObservedState.RetryBlocks = []types.RetryBlock{p.store.retryBlock["v2"]}
		}, calls: "read cleanup write", ended: true},
		{name: "an empty revision leaves the old retry block", prepare: func(p *gangPairEndTest) { p.pruneRevision = "" }, calls: "read cleanup write", ended: true},
		{name: "the pair can end without a retry change", prepare: func(p *gangPairEndTest) { p.retryRevision, p.retry = "", nil }, calls: "read prune cleanup write", pruned: true, ended: true},
		{name: "the pair can end without a finalizer", prepare: func(p *gangPairEndTest) { p.input.FinalizeInstanceResources = nil }, calls: "read prune write", pruned: true, ended: true},
		{name: "a refused retry change stops cleanup", prepare: func(p *gangPairEndTest) { p.pruneError = errRetryWrite }, calls: "read prune", message: "prune retry block (rev=v1): retry write refused", cause: errRetryWrite},
		{name: "incomplete cleanup keeps the pair", prepare: func(p *gangPairEndTest) { p.complete = false }, calls: "read prune cleanup", pruned: true},
		{name: "incomplete cleanup returns the resource error", prepare: func(p *gangPairEndTest) {
			p.complete, p.cleanupError = false, errClearWrite
		}, calls: "read prune cleanup", pruned: true, message: errClearWrite.Error(), cause: errClearWrite},
		{name: "a cleanup error takes precedence over completion", prepare: func(p *gangPairEndTest) { p.cleanupError = errClearWrite }, calls: "read prune cleanup", pruned: true, message: errClearWrite.Error(), cause: errClearWrite},
		{name: "another new gang after cleanup keeps both rows", prepare: func(p *gangPairEndTest) { p.changedDuringCleanup = p.record }, calls: "read prune cleanup write", pruned: true},
		{name: "another old gang after cleanup keeps both rows", prepare: func(p *gangPairEndTest) { p.changedDuringCleanup = &p.oldGang }, calls: "read prune cleanup write", pruned: true},
		{name: "another owner after cleanup keeps both rows", prepare: func(p *gangPairEndTest) { p.changeOwnerDuringCleanup = true }, calls: "read prune cleanup write", pruned: true},
		{name: "a refused final write keeps both rows and the retry count", prepare: func(p *gangPairEndTest) { p.store.applyErr = errBatchWrite }, calls: "read prune cleanup write", pruned: true, message: errBatchWrite.Error(), cause: errBatchWrite},
		{name: "an owner gone at the final write keeps the expectations", prepare: func(p *gangPairEndTest) { p.store.applyErr = types.ErrStatusOwnerGone }, calls: "read prune cleanup write", pruned: true},
	}
	for _, test := range tests {
		t.Run(test.name, test.check)
	}
}

type gangPairEndCase struct {
	name    string
	prepare func(*gangPairEndTest)
	calls   string
	pruned  bool
	ended   bool
	message string
	cause   error
}

type gangPairEndTest struct {
	t                        *testing.T
	oldGang                  types.InstanceStatus
	record                   *types.InstanceStatus
	index                    int32
	store                    *terminalMutationStore
	input                    types.ReconcileInput
	dependencies             types.Deps
	pruneRevision            string
	retryRevision            string
	retry                    func(*types.RetryBlock) types.RetryBlockDisposition
	calls                    []string
	pruneError               error
	cleanupError             error
	complete                 bool
	changedDuringCleanup     *types.InstanceStatus
	changeOwnerDuringCleanup bool
}

// The two revisions have separate retry records and both gangs expect a pod event.
func newGangPairEndTest(t *testing.T) *gangPairEndTest {
	oldGang := gangSurgeRecoverySource(7, "v2")
	oldGang.Index, oldGang.RunningRevision = 4, "v1"
	record := gangSurgeActiveTarget(7, "v2")
	record.Operation.Step = types.UpdateStepGangSurgeTargetCleanup
	p := &gangPairEndTest{
		t: t, oldGang: oldGang, record: &record, index: record.Index, complete: true,
		pruneRevision: "v1", retryRevision: "v2", retry: RetryBlockStartAttempt,
		store: &terminalMutationStore{ownerUID: "owner-a",
			statuses: map[int32]types.InstanceStatus{oldGang.Index: Clone(oldGang), record.Index: Clone(record)},
			retryBlock: map[string]types.RetryBlock{
				"v1": {TargetRevision: "v1", State: types.RetryBlockBackoff},
				"v2": {TargetRevision: "v2", State: types.RetryBlockBackoff, AttemptsStarted: 3},
			}},
		dependencies: types.Deps{Expectations: types.NewExpectationsWithClock(clocktesting.NewFakeClock(time.Unix(0, 0)))},
	}
	p.input = gangSurgeRecoveryInput("owner-a", "service", "test-ns", p.store, oldGang, record)
	p.input.ObservedState.RetryBlocks = []types.RetryBlock{p.store.retryBlock["v1"]}
	p.input.MutateRetryBlock = p.prune
	p.input.FinalizeInstanceResources = p.finalize
	p.input.ApplyInstanceMutationsWithRetryBlock = p.apply
	return p
}

// A separate retry write may remove the old revision's block before cleanup.
func (p *gangPairEndTest) prune(_ context.Context, revision string, mutate func(*types.RetryBlock) types.RetryBlockDisposition) error {
	p.calls = append(p.calls, "prune")
	require.Equal(p.t, "v1", revision)
	block := p.store.retryBlock[revision]
	require.Equal(p.t, types.RetryBlockRemove, mutate(&block))
	if p.pruneError == nil {
		delete(p.store.retryBlock, revision)
	}
	return p.pruneError
}

// A different operation can take the new gang's row while its resources are being cleaned up.
func (p *gangPairEndTest) finalize(_ context.Context, index int32) (bool, error) {
	p.calls = append(p.calls, "cleanup")
	require.Equal(p.t, p.index, index)
	if p.changedDuringCleanup != nil {
		p.store.statuses[p.changedDuringCleanup.Index].Operation.ID = "next-attempt"
	}
	if p.changeOwnerDuringCleanup {
		p.store.ownerUID = "next-owner"
	}
	return p.complete, p.cleanupError
}

// The first call only reads. The final call carries both rows and any requested retry change.
func (p *gangPairEndTest) apply(requestContext context.Context, mutations []types.InstanceMutation, revision string, retry func(*types.RetryBlock) types.RetryBlockDisposition) error {
	require.NotEmpty(p.t, mutations)
	require.Equal(p.t, p.oldGang.Index, mutations[0].Index)
	if len(mutations) == 1 {
		p.calls = append(p.calls, "read")
		require.Empty(p.t, revision)
		require.Nil(p.t, retry)
	} else {
		p.calls = append(p.calls, "write")
		require.Len(p.t, mutations, 2)
		require.Equal(p.t, p.index, mutations[1].Index)
		require.True(p.t, mutations[1].Remove)
		require.Equal(p.t, p.retryRevision, revision)
		require.Equal(p.t, p.retry == nil, retry == nil)
	}
	key := p.input.Key
	require.False(p.t, p.dependencies.Expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, p.index))
	err := p.store.apply(requestContext, mutations, revision, retry)
	require.Equal(p.t, p.store.writes == 1, p.dependencies.Expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, p.index))
	return err
}

// Check the returned result and every stored row, retry record, call and pending expectation.
func (test gangPairEndCase) check(t *testing.T) {
	t.Helper()
	p := newGangPairEndTest(t)
	if test.prepare != nil {
		test.prepare(p)
	}
	key := p.input.Key
	for _, index := range []int32{p.oldGang.Index, p.index} {
		p.dependencies.Expectations.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, index, 1)
	}
	rows := cloneTerminalStatuses(p.store.statuses)
	blocks := cloneTerminalRetryBlocks(p.store.retryBlock)
	end := FailedWithoutOperationMutation(p.oldGang.Index, nil)
	done, err := endGangSurgePair(t.Context(), p.dependencies, p.input, &p.oldGang, p.record, p.index, p.pruneRevision, end, p.retryRevision, p.retry)
	if test.message != "" {
		require.EqualError(t, err, test.message)
	} else {
		require.NoError(t, err)
	}
	if test.cause != nil {
		require.ErrorIs(t, err, test.cause)
	}
	require.Equal(t, test.ended, done)
	require.Equal(t, test.calls, strings.Join(p.calls, " "))
	require.False(t, p.dependencies.Expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, p.oldGang.Index))
	require.Equal(t, test.ended, p.dependencies.Expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, p.index))
	test.checkStatus(t, p, rows, blocks)
}

// A completed prune survives a later refusal. Only the final commit changes the pair.
func (test gangPairEndCase) checkStatus(t *testing.T, p *gangPairEndTest, rows map[int32]types.InstanceStatus, blocks map[string]types.RetryBlock) {
	t.Helper()
	writes := 0
	if test.pruned {
		delete(blocks, "v1")
	}
	if p.changedDuringCleanup != nil {
		rows[p.changedDuringCleanup.Index].Operation.ID = "next-attempt"
	}
	if test.ended {
		writes = 1
		row := rows[p.oldGang.Index]
		row.Phase, row.Operation = types.InstancePhaseFailed, nil
		rows[p.oldGang.Index] = row
		delete(rows, p.index)
		if p.retry != nil {
			block := blocks["v2"]
			block.State = types.RetryBlockRetryInProgress
			blocks["v2"] = block
		}
	}
	require.Equal(t, writes, p.store.writes)
	require.Equal(t, rows, p.store.statuses)
	require.Equal(t, blocks, p.store.retryBlock)
}

// Removing only the pair record does not count as a change to the old gang.
func TestEndGangSurgePairWithOldGangAlreadyFailed(t *testing.T) {
	p := newGangPairEndTest(t)
	p.oldGang.Phase, p.oldGang.Operation = types.InstancePhaseFailed, nil
	p.store.statuses[p.oldGang.Index] = Clone(p.oldGang)
	p.input.ApplyInstanceMutationsWithRetryBlock = p.store.apply
	key := p.input.Key
	p.dependencies.Expectations.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, p.index, 1)
	done, err := HoldGangSurgeSourceAndRemoveMarker(t.Context(), p.dependencies, p.input, &p.oldGang, p.record, p.index, nil)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, 1, p.store.writes)
	require.Equal(t, map[int32]types.InstanceStatus{p.oldGang.Index: p.oldGang}, p.store.statuses)
	require.False(t, p.dependencies.Expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, p.index))
}

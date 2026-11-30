package status

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestFinalizeAndRemoveInstance_StrongOrderingAndGuards(t *testing.T) {
	const namespace, owner = "prod", "model"
	index := int32(3)
	expected := fixture.UpdatingRowAtSurge(index)
	readFailure := errors.New("read failed")
	writeFailure := errors.New("row write failed")
	finalizeFailure := errors.New("podgroup delete failed")
	tests := []struct {
		name              string
		prepare           func(*terminalMutationStore, *types.InstanceStatus)
		afterFinalize     func(*terminalMutationStore, metav1.Object)
		finalizeErr       error
		finalizePending   bool
		wantComplete      bool
		wantErr           error
		wantStatusPresent bool
		wantFinalizes     int
		wantWrites        int
		wantForgotten     bool
	}{
		{
			name:              "exact owner finalizes before committed removal",
			wantComplete:      true,
			wantStatusPresent: false,
			wantFinalizes:     1,
			wantWrites:        1,
			wantForgotten:     true,
		},
		{
			name:              "resource finalization failure retains row",
			finalizePending:   true,
			finalizeErr:       finalizeFailure,
			wantErr:           finalizeFailure,
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name:              "a finalizer reporting completion with an error retains the row",
			finalizeErr:       finalizeFailure,
			wantErr:           finalizeFailure,
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "a status read error stops resource cleanup",
			prepare: func(store *terminalMutationStore, _ *types.InstanceStatus) {
				store.readErr = readFailure
			},
			wantErr:           readFailure,
			wantStatusPresent: true,
		},
		{
			name:              "resource deletion in progress retains row",
			finalizePending:   true,
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "lifecycle drift during finalization aborts removal",
			afterFinalize: func(store *terminalMutationStore, _ metav1.Object) {
				row := store.statuses[index]
				row.Operation.ID = "new-owner"
				store.statuses[index] = row
			},
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "owner replacement during finalization aborts removal",
			afterFinalize: func(store *terminalMutationStore, _ metav1.Object) {
				store.ownerUID = "owner-b"
			},
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "a finalizer that sees the new owner cannot remove its row",
			afterFinalize: func(store *terminalMutationStore, owner metav1.Object) {
				store.ownerUID = "owner-b"
				owner.SetUID(store.ownerUID)
			},
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "concurrent row removal is idempotent",
			afterFinalize: func(store *terminalMutationStore, _ metav1.Object) {
				delete(store.statuses, index)
			},
			wantComplete:      true,
			wantStatusPresent: false,
			wantFinalizes:     1,
			wantForgotten:     true,
		},
		{
			name: "changed operation aborts guarded removal",
			prepare: func(store *terminalMutationStore, _ *types.InstanceStatus) {
				row := store.statuses[index]
				row.Operation.ID = "new-owner"
				store.statuses[index] = row
			},
			wantStatusPresent: true,
		},
		{
			name: "row write failure retains row and expectations",
			prepare: func(store *terminalMutationStore, _ *types.InstanceStatus) {
				store.applyErr = writeFailure
			},
			wantErr:           writeFailure,
			wantStatusPresent: true,
			wantFinalizes:     1,
		},
		{
			name: "owner recreation aborts guarded removal",
			prepare: func(store *terminalMutationStore, _ *types.InstanceStatus) {
				store.ownerUID = "owner-b"
			},
			wantStatusPresent: true,
		},
		{
			name: "owner disappearance stops lifecycle tail",
			prepare: func(store *terminalMutationStore, _ *types.InstanceStatus) {
				store.readErr = types.ErrStatusOwnerGone
			},
			wantStatusPresent: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := []string{}
			store := &terminalMutationStore{
				ownerUID: "owner-a",
				statuses: map[int32]types.InstanceStatus{index: cloneTerminalStatus(expected)},
				log:      &log,
			}
			expectations := types.NewExpectations()
			expectations.ExpectDeletes(namespace, owner, types.ComponentEngine, index, 1)
			finalizes := 0
			ownerObject := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}}
			input := types.ReconcileInput{
				OwnerObject: ownerObject,
				Key:         types.Key{Namespace: namespace, OwnerName: owner, Component: types.ComponentEngine},
				FinalizeInstanceResources: func(callContext context.Context, selected int32) (bool, error) {
					if callContext != t.Context() || selected != index {
						t.Fatal("finalizer received a different context or Instance index")
					}
					finalizes++
					log = append(log, "finalize")
					if test.afterFinalize != nil {
						test.afterFinalize(store, ownerObject)
					}
					return !test.finalizePending, test.finalizeErr
				},
				ApplyInstanceMutationsWithRetryBlock: store.apply,
			}
			if test.prepare != nil {
				test.prepare(store, &expected)
			}

			complete, err := FinalizeAndRemove(t.Context(), types.Deps{Expectations: expectations}, input, index, &expected)
			if err != test.wantErr || complete != test.wantComplete {
				t.Fatalf("result: complete=%v err=%v", complete, err)
			}
			_, present := store.statuses[index]
			if present != test.wantStatusPresent || finalizes != test.wantFinalizes || store.writes != test.wantWrites {
				t.Fatalf("state: present=%v finalizes=%d writes=%d log=%v", present, finalizes, store.writes, log)
			}
			forgotten := expectations.Satisfied(namespace, owner, types.ComponentEngine, index)
			if forgotten != test.wantForgotten {
				t.Fatalf("expectations forgotten=%v want %v", forgotten, test.wantForgotten)
			}
			if finalizes > 0 && (len(log) < 2 || log[0] != "status" || log[1] != "finalize") {
				t.Fatalf("effect order=%v want status preflight before finalizer", log)
			}
			if store.applyCall > 1 && (len(log) < 3 || log[2] != "status") {
				t.Fatalf("effect order=%v want status removal after finalizer", log)
			}
		})
	}
}

func TestFinalizeAndRemoveInstance_RetriesAfterStatusFailure(t *testing.T) {
	expected := fixture.UpdatingRowAtSurge(3)
	store := &terminalMutationStore{
		ownerUID: "owner-a",
		statuses: map[int32]types.InstanceStatus{3: cloneTerminalStatus(expected)},
		applyErr: errors.New("transient row failure"),
	}
	finalizes := 0
	input := types.ReconcileInput{
		OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
		Key:         types.Key{Namespace: "prod", OwnerName: "model", Component: types.ComponentEngine},
		FinalizeInstanceResources: func(context.Context, int32) (bool, error) {
			finalizes++
			return true, nil
		},
		ApplyInstanceMutationsWithRetryBlock: store.apply,
	}

	complete, err := FinalizeAndRemove(context.Background(), types.Deps{}, input, 3, &expected)
	if err == nil || complete {
		t.Fatalf("first attempt: complete=%v err=%v", complete, err)
	}
	store.applyErr = nil
	complete, err = FinalizeAndRemove(context.Background(), types.Deps{}, input, 3, &expected)
	if err != nil || !complete {
		t.Fatalf("retry: complete=%v err=%v", complete, err)
	}
	if finalizes != 2 || store.writes != 1 {
		t.Fatalf("retry state: finalizes=%d writes=%d", finalizes, store.writes)
	}
}

func TestFinalizeAndRemoveInstance_ConfirmedAbsenceIsIdempotent(t *testing.T) {
	const namespace, owner = "prod", "model"
	index := int32(3)
	expected := fixture.UpdatingRowAtSurge(index)
	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{}}
	expectations := types.NewExpectations()
	expectations.ExpectDeletes(namespace, owner, types.ComponentEngine, index, 1)
	finalizes := 0
	input := types.ReconcileInput{
		OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
		Key:         types.Key{Namespace: namespace, OwnerName: owner, Component: types.ComponentEngine},
		FinalizeInstanceResources: func(context.Context, int32) (bool, error) {
			finalizes++
			return true, nil
		},
		ApplyInstanceMutationsWithRetryBlock: store.apply,
	}

	complete, err := FinalizeAndRemove(context.Background(), types.Deps{Expectations: expectations}, input, index, &expected)
	if err != nil || !complete {
		t.Fatalf("confirmed absence: complete=%v err=%v", complete, err)
	}
	if finalizes != 0 || store.writes != 0 || store.applyCall != 1 {
		t.Fatalf("idempotent absence: finalizes=%d writes=%d applyCalls=%d", finalizes, store.writes, store.applyCall)
	}
	if !expectations.Satisfied(namespace, owner, types.ComponentEngine, index) {
		t.Fatal("authoritatively absent row did not forget expectations")
	}
}

func TestFinalizeAndRemoveInstance_AbsentIdentityGuardsResidualFinalization(t *testing.T) {
	const namespace, owner = "prod", "model"
	index := int32(3)
	tests := []struct {
		name          string
		prepare       func(*terminalMutationStore)
		duringCleanup func(*terminalMutationStore)
		finalizeErr   error
		wantComplete  bool
		wantErr       bool
		wantFinalizes int
		wantApply     int
		wantForgotten bool
		wantRow       bool
	}{
		{
			name:          "authoritative absence finalizes residual resources",
			wantComplete:  true,
			wantFinalizes: 1,
			wantApply:     2,
			wantForgotten: true,
		},
		{
			name: "live row blocks finalization",
			prepare: func(store *terminalMutationStore) {
				store.statuses[index] = fixture.UpdatingRowAtSurge(index)
			},
			wantApply: 1,
			wantRow:   true,
		},
		{
			name: "a new Instance created during cleanup keeps its row",
			duringCleanup: func(store *terminalMutationStore) {
				store.statuses[index] = fixture.UpdatingRowAtSurge(index)
			},
			wantFinalizes: 1,
			wantApply:     2,
			wantRow:       true,
		},
		{
			name: "owner recreation blocks finalization",
			prepare: func(store *terminalMutationStore) {
				store.ownerUID = "owner-b"
			},
			wantApply: 1,
		},
		{
			name:          "finalization failure remains retryable",
			finalizeErr:   errors.New("podgroup delete failed"),
			wantErr:       true,
			wantFinalizes: 1,
			wantApply:     1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := []string{}
			store := &terminalMutationStore{
				ownerUID: "owner-a",
				statuses: map[int32]types.InstanceStatus{},
				log:      &log,
			}
			if test.prepare != nil {
				test.prepare(store)
			}
			expectations := types.NewExpectations()
			expectations.ExpectDeletes(namespace, owner, types.ComponentEngine, index, 1)
			finalizes := 0
			input := types.ReconcileInput{
				OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
				Key:         types.Key{Namespace: namespace, OwnerName: owner, Component: types.ComponentEngine},
				FinalizeInstanceResources: func(context.Context, int32) (bool, error) {
					finalizes++
					log = append(log, "finalize")
					if test.duringCleanup != nil {
						test.duringCleanup(store)
					}
					return test.finalizeErr == nil, test.finalizeErr
				},
				ApplyInstanceMutationsWithRetryBlock: store.apply,
			}

			complete, err := FinalizeAndRemove(
				context.Background(),
				types.Deps{Expectations: expectations},
				input,
				index,
				nil,
			)
			if complete != test.wantComplete || (err != nil) != test.wantErr {
				t.Fatalf("result: complete=%v err=%v", complete, err)
			}
			if finalizes != test.wantFinalizes || store.applyCall != test.wantApply || store.writes != 0 {
				t.Fatalf("effects: finalizes=%d applyCalls=%d writes=%d log=%v", finalizes, store.applyCall, store.writes, log)
			}
			if _, present := store.statuses[index]; present != test.wantRow {
				t.Fatalf("row present=%v want %v", present, test.wantRow)
			}
			forgotten := expectations.Satisfied(namespace, owner, types.ComponentEngine, index)
			if forgotten != test.wantForgotten {
				t.Fatalf("expectations forgotten=%v want %v", forgotten, test.wantForgotten)
			}
			if finalizes > 0 && (len(log) < 2 || log[0] != "status" || log[1] != "finalize") {
				t.Fatalf("effect order=%v want authoritative status read before finalization", log)
			}
		})
	}
}

func TestFinalizeAndRemoveInstance_LegacyRemovalWithoutPerInstanceResources(t *testing.T) {
	const namespace, owner = "prod", "model"
	index := int32(3)
	expected := fixture.UpdatingRowAtSurge(index)
	tests := []struct {
		name          string
		removed       bool
		removeErr     error
		configure     bool
		wantComplete  bool
		wantErr       bool
		wantForgotten bool
		wantCalls     int
	}{
		{
			name:          "committed removal completes",
			removed:       true,
			configure:     true,
			wantComplete:  true,
			wantForgotten: true,
			wantCalls:     1,
		},
		{
			name:          "already absent completes",
			configure:     true,
			wantComplete:  true,
			wantForgotten: true,
			wantCalls:     1,
		},
		{
			name:      "removal failure retries",
			removeErr: errors.New("row update failed"),
			configure: true,
			wantErr:   true,
			wantCalls: 1,
		},
		{
			name:      "a direct removal reporting success with an error keeps expectations",
			removed:   true,
			removeErr: errors.New("removal failed"),
			configure: true,
			wantErr:   true,
			wantCalls: 1,
		},
		{
			name:    "missing removal adapter fails",
			wantErr: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expectations := types.NewExpectations()
			expectations.ExpectDeletes(namespace, owner, types.ComponentEngine, index, 1)
			expectations.ExpectDeletes(namespace, owner, types.ComponentEngine, index+1, 1)
			calls := 0
			input := types.ReconcileInput{
				Key: types.Key{Namespace: namespace, OwnerName: owner, Component: types.ComponentEngine},
			}
			if test.configure {
				input.RemoveInstance = func(callContext context.Context, selected int32) (bool, error) {
					if callContext != t.Context() || selected != index || expectations.Satisfied(namespace, owner, types.ComponentEngine, index) {
						t.Fatal("direct removal needs the selected Instance and its outstanding expectations")
					}
					calls++
					return test.removed, test.removeErr
				}
			}

			complete, err := FinalizeAndRemove(
				t.Context(),
				types.Deps{Expectations: expectations},
				input,
				index,
				&expected,
			)
			if complete != test.wantComplete || (err != nil) != test.wantErr {
				t.Fatalf("result: complete=%v err=%v", complete, err)
			}
			if test.configure && err != test.removeErr {
				t.Fatalf("direct removal returned %v, want %v", err, test.removeErr)
			}
			if !test.configure && err.Error() != "terminal lifecycle requires a status removal adapter" {
				t.Fatalf("missing removal adapter returned %v", err)
			}
			if expectations.Satisfied(namespace, owner, types.ComponentEngine, index+1) {
				t.Fatal("direct removal cleared the next Instance's expectations")
			}
			if calls != test.wantCalls {
				t.Fatalf("RemoveInstance calls=%d want %d", calls, test.wantCalls)
			}
			forgotten := expectations.Satisfied(namespace, owner, types.ComponentEngine, index)
			if forgotten != test.wantForgotten {
				t.Fatalf("expectations forgotten=%v want %v", forgotten, test.wantForgotten)
			}
		})
	}
}

// A wrong index takes precedence over both ways of removing an Instance.
func TestFinalizeAndRemoveRejectsAnotherIndex(t *testing.T) {
	for _, test := range []struct {
		name         string
		selected     int32
		hasFinalizer bool
	}{
		{name: "index mismatch precedes direct removal", selected: 4},
		{name: "a smaller index is refused before direct removal", selected: 2},
		{name: "index mismatch precedes owner validation", selected: 4, hasFinalizer: true},
		{name: "a smaller index is refused before owner validation", selected: 2, hasFinalizer: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			expected := types.InstanceStatus{Index: test.selected}
			unexpected := func(context.Context, int32) (bool, error) {
				t.Fatal("called an adapter for another index")
				return false, nil
			}
			input := types.ReconcileInput{RemoveInstance: unexpected}
			if test.hasFinalizer {
				input.FinalizeInstanceResources = unexpected
			}
			expectations := types.NewExpectations()
			expectations.ExpectDeletes("", "", "", 3, 1)
			complete, err := FinalizeAndRemove(t.Context(), types.Deps{Expectations: expectations}, input, 3, &expected)
			wantError := fmt.Sprintf("terminal finalization identity index %d does not match target 3", test.selected)
			if complete || err == nil || err.Error() != wantError {
				t.Fatalf("wrong index returned complete=%v error=%v", complete, err)
			}
			if expectations.Satisfied("", "", "", 3) {
				t.Fatal("index mismatch cleared expectations")
			}
		})
	}
}

type removalWriteCase struct {
	name              string
	uncheckedRead     bool
	present           bool
	retryAfterAbsence bool
	commit            bool
	expectMorePods    bool
	writeError        error
	wantComplete      bool
}

// The writer can confirm absence or commit a removal. Either decision belongs to its latest read.
func TestFinalizeAndRemoveWaitsForTheWriterToConfirmRemoval(t *testing.T) {
	for _, test := range []removalWriteCase{
		{name: "an unchecked read cannot authorize resource cleanup", uncheckedRead: true},
		{name: "an uncommitted matching row stays incomplete", present: true},
		{name: "a returning row cancels an earlier confirmation of absence", retryAfterAbsence: true, present: true},
		{name: "committing a matching row clears expectations inside the write", present: true, commit: true, wantComplete: true},
		{name: "pod expectations registered after commit survive the return", present: true, commit: true, expectMorePods: true, wantComplete: true},
		{name: "confirming absence clears expectations after the write", wantComplete: true},
		{name: "a write error after confirming absence keeps expectations", writeError: errors.New("read interrupted")},
	} {
		t.Run(test.name, test.check)
	}
}

// Each outcome needs one writer call, and only a completed removal may clear the selected expectations.
func (test removalWriteCase) check(t *testing.T) {
	expected := fixture.UpdatingRowAtSurge(3)
	store := &terminalMutationStore{ownerUID: "owner-a"}
	input := gangSurgeRecoveryInput(store.ownerUID, "model", "team-a", store)
	expectations := types.NewExpectations()
	key := input.Key
	expectations.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, expected.Index, 1)
	expectations.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, expected.Index+1, 1)
	forgotten := func() bool {
		return expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, expected.Index)
	}
	calls := 0
	input.ApplyInstanceMutationsWithRetryBlock = func(callContext context.Context, mutations []types.InstanceMutation, revision string, change func(*types.RetryBlock) types.RetryBlockDisposition) error {
		calls++
		if callContext != t.Context() || len(mutations) != 1 || mutations[0].Index != expected.Index || revision != "" || change != nil {
			t.Fatal("expected one status mutation for the selected Instance and no revision change")
		}
		err := test.apply(t, mutations[0], types.InstanceMutationSnapshot{OwnerUID: store.ownerUID}, expected, forgotten)
		if test.expectMorePods {
			expectations.ExpectCreates(key.Namespace, key.OwnerName, key.Component, expected.Index, 1)
		}
		return err
	}
	if test.uncheckedRead {
		input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) {
			t.Fatal("an unchecked row reached the finalizer")
			return false, nil
		}
	}
	complete, err := FinalizeAndRemove(t.Context(), types.Deps{Expectations: expectations}, input, expected.Index, &expected)
	wantForgotten := test.wantComplete && !test.expectMorePods
	if calls != 1 || complete != test.wantComplete || err != test.writeError || forgotten() != wantForgotten {
		t.Fatalf("writer calls=%d complete=%v error=%v forgotten=%v", calls, complete, err, forgotten())
	}
	if expectations.Satisfied(key.Namespace, key.OwnerName, key.Component, expected.Index+1) {
		t.Fatal("cleared the next Instance's expectations")
	}
}

// A confirmed absence takes effect on return. A committed removal takes effect inside the callback.
func (test removalWriteCase) apply(t *testing.T, mutation types.InstanceMutation, rows types.InstanceMutationSnapshot, expected types.InstanceStatus, forgotten func() bool) error {
	t.Helper()
	if test.uncheckedRead {
		if mutation.Remove {
			t.Fatal("unchecked read tried to remove the row")
		}
		return nil
	}
	if !mutation.Remove || mutation.BatchPrecondition == nil || mutation.OnCommit == nil {
		t.Fatal("expected a guarded removal with a commit callback")
	}
	if mutation.UnchangedOnCopy || mutation.Mutate != nil || mutation.Precondition != nil || mutation.Postcondition != nil {
		t.Fatal("the removal must carry only its guard and its commit callback")
	}
	if test.retryAfterAbsence && !mutation.BatchPrecondition(rows) {
		t.Fatal("the first read rejected an absent row")
	}
	if test.present {
		rows.Instances = map[int32]types.InstanceStatus{expected.Index: expected}
	}
	if !mutation.BatchPrecondition(rows) || forgotten() {
		t.Fatal("the last read must accept the row and keep expectations until the write finishes")
	}
	if test.commit {
		mutation.OnCommit(&expected, nil)
	}
	if forgotten() != test.commit {
		t.Fatalf("expectations cleared before writer return=%v, committed=%v", forgotten(), test.commit)
	}
	return test.writeError
}

type componentRemovalCase struct {
	name       string
	live       bool
	hasCleanup bool
	direct     bool
}

// The engine and the decoder of one model can each have an Instance 3. Removing the decoder's
// Instance clears the decoder's expectations on every path and leaves the engine's alone.
func TestFinalizeAndRemoveClearsOnlyTheSelectedComponent(t *testing.T) {
	for _, test := range []componentRemovalCase{
		{name: "direct removal", direct: true},
		{name: "a selected row already gone before cleanup", hasCleanup: true},
		{name: "a committed removal", live: true},
		{name: "a row found gone at the removal"},
	} {
		t.Run(test.name, test.check)
	}
}

func (test componentRemovalCase) check(t *testing.T) {
	row := fixture.UpdatingRowAtSurge(3)
	store := &terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{}}
	if test.live {
		store.statuses[row.Index] = cloneTerminalStatus(row)
	}
	input := gangSurgeRecoveryInput(store.ownerUID, "model", "team-a", store)
	input.Key.Component = types.ComponentDecoder
	if test.hasCleanup {
		input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) { return true, nil }
	}
	if test.direct {
		input.ApplyInstanceMutationsWithRetryBlock = nil
		input.RemoveInstance = func(context.Context, int32) (bool, error) { return true, nil }
	}
	expectations := types.NewExpectations()
	expectations.ExpectDeletes("team-a", "model", types.ComponentDecoder, row.Index, 2)
	expectations.ExpectDeletes("team-a", "model", types.ComponentEngine, row.Index, 1)

	complete, err := FinalizeAndRemove(t.Context(), types.Deps{Expectations: expectations}, input, row.Index, &row)
	if !complete || err != nil {
		t.Fatalf("removal returned complete=%v error=%v", complete, err)
	}
	if !expectations.Satisfied("team-a", "model", types.ComponentDecoder, row.Index) {
		t.Error("the decoder still waits for pods of its removed Instance")
	}
	if expectations.Satisfied("team-a", "model", types.ComponentEngine, row.Index) {
		t.Error("removing the decoder's Instance cleared the engine's expectations at the same index")
	}
}

func TestTerminalLifecycle_FailsClosedWithoutStrongOwnerIdentity(t *testing.T) {
	expected := fixture.UpdatingRowAtSurge(3)
	tests := []struct {
		name  string
		input types.ReconcileInput
	}{
		{
			name: "missing owner",
			input: types.ReconcileInput{
				ApplyInstanceMutationsWithRetryBlock: (&terminalMutationStore{ownerUID: "owner-a", statuses: map[int32]types.InstanceStatus{3: expected}}).apply,
			},
		},
		{
			name: "empty owner UID",
			input: types.ReconcileInput{
				OwnerObject:                          &corev1.ConfigMap{},
				ApplyInstanceMutationsWithRetryBlock: (&terminalMutationStore{statuses: map[int32]types.InstanceStatus{3: expected}}).apply,
			},
		},
		{
			name: "missing strong adapter",
			input: types.ReconcileInput{
				OwnerObject:               &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
				ApplyInstanceMutations:    func(context.Context, []types.InstanceMutation) error { return nil },
				FinalizeInstanceResources: func(context.Context, int32) (bool, error) { return true, nil },
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := StampStep(context.Background(), test.input, &expected, types.UpdateStepSurgeDrain, true); err == nil {
				t.Fatal("terminal marker accepted an unverifiable owner or adapter")
			}
			if test.input.FinalizeInstanceResources == nil {
				test.input.FinalizeInstanceResources = func(context.Context, int32) (bool, error) { return true, nil }
			}
			complete, err := FinalizeAndRemove(context.Background(), types.Deps{}, test.input, 3, &expected)
			if complete || err == nil || err.Error() != RequireOwner(test.input).Error() {
				t.Fatalf("terminal finalization returned complete=%v error=%v for an unverifiable owner or adapter", complete, err)
			}
		})
	}
}

// A recycle of the same dead pod bumps the ladder's bookkeeping and keeps
// the failure it already recorded, time included; a same-name replacement
// that fails the same way, or a different failure, replaces the record.
func TestRecordRecycleAttempt_KeepsTheRecordedFailureAcrossRecyclesOfTheSamePod(t *testing.T) {
	born := time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)
	first := born.Add(time.Second)
	capture := func(at time.Time) *types.InstanceTermination {
		return &types.InstanceTermination{PodName: "engine-0", Reason: "UnexpectedAdmissionError", Message: "Pod was rejected", Time: metav1.NewTime(at)}
	}
	recycle := func(at, podBorn time.Time, termination *types.InstanceTermination, w *rowWriter) int32 {
		t.Helper()
		n, err := RecordRecycleAttempt(context.Background(), w.input(at), 0, types.InstanceOperationCreate, metav1.NewTime(at), termination, metav1.NewTime(podBorn))
		if err != nil {
			t.Fatalf("recycle at %s: %v", at, err)
		}
		return n
	}
	w := newRowWriter(types.InstanceStatus{
		Index: 0, Phase: types.InstancePhaseCreating,
		Operation: &types.InstanceOperation{ID: "create-0-1", Type: types.InstanceOperationCreate},
	})

	if n := recycle(first, born, capture(first), w); n != 1 {
		t.Fatalf("first recycle: got %d want 1", n)
	}
	recorded := *w.rows[0].LastFailure

	later := first.Add(2 * time.Second)
	if n := recycle(later, born, capture(later), w); n != 2 {
		t.Fatalf("second recycle: got %d want 2", n)
	}
	got := w.rows[0]
	if got.Operation.RetryCount != 2 || !got.Operation.LastProgressAt.Time.Equal(later) {
		t.Fatalf("Operation = %+v, want RetryCount 2 anchored at the second recycle", got.Operation)
	}
	if got.LastFailure == nil || *got.LastFailure != recorded {
		t.Fatalf("LastFailure = %+v, want the first record kept unchanged at %+v", got.LastFailure, recorded)
	}

	reborn := later.Add(time.Second)
	again := reborn.Add(time.Second)
	recycle(again, reborn, capture(again), w)
	if got := w.rows[0].LastFailure; got == nil || *got != *capture(again) {
		t.Fatalf("LastFailure = %+v, want the replacement's failure recorded at %s", got, again)
	}

	other := &types.InstanceTermination{PodName: "engine-0", Reason: "Evicted", Message: "The node was low on resource: memory", Time: metav1.NewTime(again)}
	recycle(again, reborn, other, w)
	if got := w.rows[0].LastFailure; got == nil || *got != *other {
		t.Fatalf("LastFailure = %+v, want the new failure %+v recorded", got, other)
	}
}

// A repair opened for a runner's exit keeps that exit on the row while it
// rebuilds the set: a member the kubelet refuses before any container
// runs is deleted for its replacement, and its pod-level record must not
// replace the exit the rebuilt set's next death is read against. A later
// record that names a container replaces the exit, as the newest exit
// always has.
func TestRecordOfAMemberThatNeverRan_KeepsTheRunnerExit(t *testing.T) {
	exitAt := time.Date(2026, time.November, 2, 0, 0, 0, 0, time.UTC)
	exitCode := int32(1)
	exit := types.InstanceTermination{PodName: "engine-0-leader-0", ContainerName: "ome-container", Reason: "Error", ExitCode: &exitCode, Time: metav1.NewTime(exitAt)}
	w := newRowWriter(types.InstanceStatus{
		Index: 0, Phase: types.InstancePhaseRestarting, LastFailure: &exit,
		Operation: &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart},
	})
	record := func(at time.Time, termination *types.InstanceTermination) {
		t.Helper()
		if _, err := RecordRecycleAttempt(context.Background(), w.input(at), 0, types.InstanceOperationRestart, metav1.NewTime(at), termination, metav1.NewTime(at.Add(-time.Second))); err != nil {
			t.Fatalf("record at %s: %v", at, err)
		}
	}

	refusedAt := exitAt.Add(10 * time.Second)
	record(refusedAt, &types.InstanceTermination{PodName: "engine-0-worker-0", Reason: "UnexpectedAdmissionError", Time: metav1.NewTime(refusedAt)})
	got := w.rows[0]
	if got.Operation.RetryCount != 1 || !got.Operation.LastProgressAt.Time.Equal(refusedAt) {
		t.Fatalf("Operation = %+v, want the retry count raised and anchored at %s", got.Operation, refusedAt)
	}
	if got.LastFailure == nil || *got.LastFailure != exit {
		t.Fatalf("LastFailure = %+v, want the leader's exit kept over the refused worker", got.LastFailure)
	}

	crashedAt := refusedAt.Add(10 * time.Second)
	crashCode := int32(137)
	crash := types.InstanceTermination{PodName: "engine-0-worker-0", ContainerName: "ome-container", Reason: "OOMKilled", ExitCode: &crashCode, Time: metav1.NewTime(crashedAt)}
	record(crashedAt, &crash)
	if got := w.rows[0].LastFailure; got == nil || *got != crash {
		t.Fatalf("LastFailure = %+v, want the worker's own exit %+v recorded", got, crash)
	}
}

// A pod-level record replaces a pod-level record: a set whose members
// never ran keeps the newest refusal, since neither names an exit the
// rebuilt set's death could be read against.
func TestRecordOfAMemberThatNeverRan_ANewerRefusalReplacesARefusal(t *testing.T) {
	first := time.Date(2026, time.November, 2, 0, 0, 0, 0, time.UTC)
	w := newRowWriter(types.InstanceStatus{
		Index: 0, Phase: types.InstancePhaseRestarting,
		LastFailure: &types.InstanceTermination{PodName: "engine-0-worker-0", Reason: "UnexpectedAdmissionError", Time: metav1.NewTime(first)},
		Operation:   &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart},
	})
	later := first.Add(10 * time.Second)
	fresh := types.InstanceTermination{PodName: "engine-0-worker-0", Reason: "OutOfcpu", Time: metav1.NewTime(later)}
	if _, err := RecordRecycleAttempt(context.Background(), w.input(later), 0, types.InstanceOperationRestart, metav1.NewTime(later), &fresh, metav1.NewTime(later.Add(-time.Second))); err != nil {
		t.Fatalf("record at %s: %v", later, err)
	}
	if got := w.rows[0].LastFailure; got == nil || *got != fresh {
		t.Fatalf("LastFailure = %+v, want the newer refusal %+v recorded", got, fresh)
	}
}

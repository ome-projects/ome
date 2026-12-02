package holds

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// windowPairRows are the two rows of a gang surge inside its window: the
// source at its Surge step, pointing at its replacement, and the
// replacement at its target step, each carrying waiting.
func windowPairRows(waiting string) []types.InstanceStatus {
	return []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &types.InstanceOperation{
			Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, SurgeIndex: ptr.To(int32(1)), Waiting: waiting}},
		{Index: 1, Phase: types.InstancePhaseCreating, Operation: &types.InstanceOperation{
			Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget, Waiting: waiting}},
	}
}

// recordWindowTwice runs the record site over the row on two passes, the
// second observing what the first left, and returns the store.
func recordWindowTwice(t *testing.T, row types.InstanceStatus) *rowStore {
	t.Helper()
	store, in := newStore(row)
	for pass := 1; pass <= 2; pass++ {
		if err := RecordReadinessWindow(context.Background(), in, types.ComponentPlan{}, row.Index); err != nil {
			t.Fatalf("record, pass %d: %v", pass, err)
		}
		in = store.input()
	}
	return store
}

// Each record reports the wait once and keeps its phase and failure.
func TestRecordReadinessWindow_NamesTheWaitOnEveryRowOfTheSurge(t *testing.T) {
	pair := windowPairRows("")
	single := types.InstanceStatus{Index: 2, Phase: types.InstancePhaseUpdating,
		LastFailure: &types.InstanceTermination{Reason: "ContainersNotReady", Message: "an earlier replacement never became ready"},
		Operation:   &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge}}
	rows := map[string]types.InstanceStatus{
		"the gang source at its Surge step":      pair[0],
		"the replacement at its target step":     pair[1],
		"a single-pod surge with an old failure": single,
	}
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			store := recordWindowTwice(t, row)
			if got := store.waiting(row.Index); got != types.WaitingReasonReadinessWindow {
				t.Fatalf("waiting=%q, want %s", got, types.WaitingReasonReadinessWindow)
			}
			if store.rows[0].Phase != row.Phase {
				t.Fatalf("phase %s, want %s untouched", store.rows[0].Phase, row.Phase)
			}
			failure := store.lastFailure(row.Index)
			if (failure == nil) != (row.LastFailure == nil) || failure != nil && failure.Reason != row.LastFailure.Reason {
				t.Fatalf("the failure record moved: %+v, want %+v", failure, row.LastFailure)
			}
			if store.writes != 1 {
				t.Fatalf("writes=%d, want 1: re-observing the wait writes nothing", store.writes)
			}
		})
	}
}

// A pause or another wait takes priority over the readiness window.
func TestRecordReadinessWindow_YieldsToEveryOtherToken(t *testing.T) {
	for _, a := range table {
		if a.token == types.WaitingReasonReadinessWindow {
			continue
		}
		if takesRowFrom(types.WaitingReasonReadinessWindow, a.token) {
			t.Errorf("the window report must not take a row reporting %s", a.token)
		}
		if !takesRowFrom(a.token, types.WaitingReasonReadinessWindow) {
			t.Errorf("%s must take a row reporting the window", a.token)
		}
		store := recordWindowTwice(t, types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating,
			Operation: operation("op", types.InstanceOperationUpdate, types.UpdateStepSurge, a.token)})
		if got := store.waiting(0); got != a.token || store.writes != 0 {
			t.Errorf("under %s: waiting=%q writes=%d, want the incumbent kept and no write", a.token, got, store.writes)
		}
	}
	refused := map[string]types.InstanceStatus{
		"a teardown":   {Index: 0, Phase: types.InstancePhaseDeleting, Operation: operation("op", types.InstanceOperationDelete, "", "")},
		"a create":     {Index: 0, Phase: types.InstancePhaseCreating, Operation: operation("op", types.InstanceOperationCreate, "", "")},
		"no operation": {Index: 0, Phase: types.InstancePhaseReady},
	}
	for name, row := range refused {
		store := recordWindowTwice(t, row)
		if got := store.waiting(0); got != "" || store.writes != 0 {
			t.Errorf("%s: waiting=%q writes=%d, want none", name, got, store.writes)
		}
	}
}

// Only records for a source awaiting drain or its replacement can report the window.
func TestReadinessWindowHold_ThePassReleasesItPastTheSurgeStep(t *testing.T) {
	plan := types.ComponentPlan{UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain}}
	t.Run("at the Surge step the rows keep the token", func(t *testing.T) {
		store, in := newStore(windowPairRows(types.WaitingReasonReadinessWindow)...)
		apply(t, in, plan, nil)
		for _, idx := range []int32{0, 1} {
			if got := store.waiting(idx); got != types.WaitingReasonReadinessWindow {
				t.Errorf("row %d waiting=%q, want the window kept", idx, got)
			}
		}
		if store.writes != 0 {
			t.Errorf("writes=%d, want 0: keeping the wait costs nothing", store.writes)
		}
	})
	t.Run("past the Surge step the pass releases the token", func(t *testing.T) {
		rows := windowPairRows(types.WaitingReasonReadinessWindow)
		rows[0].Operation.Step = types.UpdateStepSurgeDrain
		store, in := newStore(rows...)
		apply(t, in, plan, nil)
		if got := store.waiting(0); got != "" {
			t.Errorf("row 0 waiting=%q, want released past the drain claim", got)
		}
		if got := store.waiting(1); got != types.WaitingReasonReadinessWindow {
			t.Errorf("row 1 waiting=%q, want the window kept at its target step", got)
		}
		if store.writes != 1 {
			t.Errorf("writes=%d, want 1: the release lands once", store.writes)
		}
	})
}

// Both records show the operator's pause on the first paused pass.
func TestReadinessWindowHold_ThePauseTakesBothRowsOnItsFirstPausedPass(t *testing.T) {
	cases := map[string]struct {
		paused bool
		want   string
		writes int
	}{
		"paused":     {paused: true, want: types.WaitingReasonPaused, writes: 2},
		"not paused": {want: types.WaitingReasonReadinessWindow},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store, in := newStore(windowPairRows(types.WaitingReasonReadinessWindow)...)
			plan := types.ComponentPlan{Paused: tc.paused, UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain}}
			apply(t, in, plan, nil)
			for _, idx := range []int32{0, 1} {
				if got := store.waiting(idx); got != tc.want {
					t.Errorf("row %d waiting=%q, want %q", idx, got, tc.want)
				}
			}
			if store.writes != tc.writes {
				t.Errorf("writes=%d, want %d: one write per row takes it, and keeping it costs none", store.writes, tc.writes)
			}
		})
	}
}

// Ending the window clears only that reason and writes each record once.
func TestReleaseReadinessWindow_RetiresTheTokenOnce(t *testing.T) {
	t.Run("the recorded wait retires", func(t *testing.T) {
		store, in := newStore(windowPairRows(types.WaitingReasonReadinessWindow)...)
		for pass := 1; pass <= 2; pass++ {
			if err := ReleaseReadinessWindow(context.Background(), in, 0); err != nil {
				t.Fatalf("release, pass %d: %v", pass, err)
			}
			in = store.input()
		}
		if got := store.waiting(0); got != "" {
			t.Fatalf("waiting=%q, want released", got)
		}
		if got := store.waiting(1); got != types.WaitingReasonReadinessWindow {
			t.Fatalf("row 1 waiting=%q, want the other row untouched", got)
		}
		if store.writes != 1 {
			t.Fatalf("writes=%d, want 1: the release lands once", store.writes)
		}
	})
	t.Run("another authority's token stays", func(t *testing.T) {
		store, in := newStore(windowPairRows(types.WaitingReasonUnschedulable)...)
		if err := ReleaseReadinessWindow(context.Background(), in, 0); err != nil {
			t.Fatalf("release: %v", err)
		}
		if got := store.waiting(0); got != types.WaitingReasonUnschedulable {
			t.Fatalf("waiting=%q, want the incumbent kept", got)
		}
		if store.writes != 0 {
			t.Fatalf("writes=%d, want 0", store.writes)
		}
	})
}

func TestReadinessWindowOnlyChangesTheObservedAttempt(t *testing.T) {
	for _, record := range []bool{true, false} {
		for _, change := range []string{"attempt", "step", "revision", "legacy start"} {
			row := windowPairRows("")[0]
			if !record {
				row.Operation.Waiting = types.WaitingReasonReadinessWindow
			}
			store, in := newStore(row)
			fresh := store.rows[0].Operation
			switch change {
			case "attempt":
				fresh.ID = "second"
			case "step":
				fresh.Step = types.UpdateStepSurgeDrain
			case "revision":
				fresh.TargetRevision = "revision-two"
			case "legacy start":
				fresh.StartedAt = metav1.NewTime(time.Unix(20, 0))
			}
			var err error
			if record {
				err = RecordReadinessWindow(context.Background(), in, types.ComponentPlan{}, row.Index)
			} else {
				err = ReleaseReadinessWindow(context.Background(), in, row.Index)
			}
			if err != nil || store.writes != 0 {
				t.Errorf("change %s, record=%t: wrote %d times, error %v", change, record, store.writes, err)
			}
		}
	}
}

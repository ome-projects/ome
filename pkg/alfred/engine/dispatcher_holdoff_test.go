package engine

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
)

// journalMove is a terminal entry for the workload's engine instance 0, moved
// from source for reason.
func journalMove(t *testing.T, workload, source, reason string, success bool, completed time.Time) dispatchEntry {
	t.Helper()
	c := cand(workload, source, "elsewhere")
	c.Reason = reason
	if reason == policy.ReasonTPUFragmentation {
		c.HintTargetNodes = nil
	}
	e, err := newDispatchEntry(c, types.UID(workload+"-uid"), "engine", "ir-uid", "fingerprint", completed.Add(-30*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase, e.CompletedAt, e.Reason = dispatchFailed, &completed, "TerminalStatusObserved"
	if success {
		e.Phase = dispatchCompleted
	}
	return e
}

func saveJournalEntries(t *testing.T, cl client.Client, entries ...dispatchEntry) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.Entries = append(j.Entries, entries...)
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

func TestDispatcherDoesNotRetryAFailedTPUDefragmentationMove(t *testing.T) {
	// The replacement could not pull its image and the move failed. 50
	// minutes later the per-workload cooldown has passed and the drain
	// offers the same instance from the same node again.
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	c.Policy, c.Reason = tpudefrag.PolicyName, policy.ReasonTPUFragmentation
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	failed := testNow.Add(-50 * time.Minute)
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, failed))

	// A new leader admits before it reads the journal, so its first pass
	// withholds the move at preflight; later passes reject it outright.
	for pass, held := range []func(Decision) bool{
		func(got Decision) bool {
			return got.DispatchStatus == "withheld" && got.DispatchReason == RejectRecentMoveFailed
		},
		func(got Decision) bool { return !got.Admitted && got.Reason == RejectRecentMoveFailed },
	} {
		snap, err := d.freshObservation(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
		if got := decisionFor(t, decisions, "prod/a"); cl.patches != 0 || !held(got) {
			t.Fatalf("pass %d retried the failed move: %+v patches=%d", pass+1, got, cl.patches)
		}
	}

	// A day after the failure the move may be tried again.
	d.Now = func() time.Time { return failed.Add(failedMoveHoldoff) }
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("move not submitted after the holdoff: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherStillEvacuatesAfterAFailedMove(t *testing.T) {
	// The fixture's candidate is a maintenance evacuation of the same source.
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, testNow.Add(-50*time.Minute)))
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("evacuation held off by a failed defragmentation move: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherKeepsFailedDefragmentationMovesForTheHoldoff(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	twoHours := testNow.Add(-2 * time.Hour)
	held := journalMove(t, "prod/held", "n1", policy.ReasonTPUFragmentation, false, twoHours)
	gpu := journalMove(t, "prod/gpu", "n2", policy.ReasonFragmentation, false, twoHours)
	evacuated := journalMove(t, "prod/evacuated", "n3", policy.ReasonNodeMaintenance, false, twoHours)
	superseded := journalMove(t, "prod/recovered", "n4", policy.ReasonTPUFragmentation, false, twoHours.Add(-time.Hour))
	recovered := journalMove(t, "prod/recovered", "n5", policy.ReasonNodeUnhealthy, true, twoHours)
	expired := journalMove(t, "prod/expired", "n6", policy.ReasonTPUFragmentation, false, testNow.Add(-failedMoveHoldoff))
	saveJournalEntries(t, cl.Client, held, gpu, evacuated, superseded, recovered, expired)
	// Ten moves inside the horizon, so the older entries above stay only for
	// the holdoff.
	for i := range 10 {
		saveJournalEntries(t, cl.Client, journalMove(t, "prod/recent", "n7", policy.ReasonTPUFragmentation, true, testNow.Add(-time.Duration(50-i)*time.Minute)))
	}

	// A new dispatch prunes history older than the one-hour horizon.
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	kept := map[string]bool{}
	for _, e := range j.Entries {
		kept[e.UUID] = true
	}
	for name, want := range map[string]struct {
		e    dispatchEntry
		kept bool
	}{
		"failed TPU defragmentation move": {held, true},
		"failed GPU defragmentation move": {gpu, true},
		"failed evacuation":               {evacuated, false},
		"failure followed by a success":   {superseded, false},
		"newer success":                   {recovered, false},
		"failure older than the holdoff":  {expired, false},
	} {
		if kept[want.e.UUID] != want.kept {
			t.Errorf("%s kept = %t, want %t", name, kept[want.e.UUID], want.kept)
		}
	}
	// A new leader reads the holdoff back from the journal.
	next := NewLedger()
	next.failedMoves = journalFailedMoves(j)
	if !next.RecentMoveFailed(types.NamespacedName{Namespace: "prod", Name: "held"}, testNow) {
		t.Fatal("the holdoff did not survive pruning")
	}
}

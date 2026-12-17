package engine

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// targetZone is the required target of the pinned fixture's move.
var targetZone = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}

// journalSubmittedMove journals a submitted move of prod/a off node source at
// created. For domain moves with a required target, pass target.
func journalSubmittedMove(t *testing.T, cl client.Client, reason string, target *snapshot.MigrationTarget, created time.Time) dispatchEntry {
	t.Helper()
	c := cand("prod/a", "source", "target")
	c.Reason = reason
	if reason == policy.ReasonDomainFragmentation {
		c.Policy, c.RequiredTarget, c.PlacementTimeout = domaindefrag.PolicyName, target, 5*time.Minute
	}
	e, err := newDispatchEntry(c, "isvc-uid", "a-engine", "ir-uid", "fingerprint", created)
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	appendJournal(t, cl, e)
	return e
}

// publishMigrationStatus writes rows to prod/a-engine's status.
func publishMigrationStatus(t *testing.T, cl client.Client, rows ...v1beta1.MigrationStatus) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.Migrations = rows
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
}

// failedDomainStatus builds an allocated failed domain migration status row
// for entry e ending at `at` with failureReason.
func failedDomainStatus(e dispatchEntry, target *snapshot.MigrationTarget, failureReason string, at time.Time) v1beta1.MigrationStatus {
	started, done := metav1.NewTime(at.Add(-9*time.Minute)), metav1.NewTime(at)
	row := v1beta1.MigrationStatus{
		RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: v1beta1.MigrationPhaseFailed, Reason: policy.ReasonDomainFragmentation, FailureReason: failureReason,
		PlacementTimeoutSeconds: 300, StartedAt: started, AllocatedAt: &started,
		Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done,
	}
	if target != nil {
		row.RequiredTarget = &v1beta1.MigrationRequiredTarget{TopologyKey: target.TopologyKey, Values: target.Values}
	}
	return row
}

// journalViewProbe records the snapshot it evaluates and plans nothing.
type journalViewProbe struct{ seen *snapshot.ClusterSnapshot }

func (p *journalViewProbe) Name() string { return "journal-view-probe" }
func (p *journalViewProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	p.seen = s
	return nil
}

// newLeaderView runs a new leader's decision pass at now and returns the
// snapshot its policies evaluated: what it read from the journal.
func newLeaderView(t *testing.T, d *Dispatcher, cfg *config.Config, now time.Time) *snapshot.ClusterSnapshot {
	t.Helper()
	probe := &journalViewProbe{}
	leader, _, _ := newTestLoop(t, nil, probe)
	leader.Dispatcher, leader.Now = d, func() time.Time { return now }
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	leader.Snapshots.(*stubSource).snap = observed
	leader.RunOnce(context.Background())
	return probe.seen
}

// TestAPlacementTimeoutHoldsNoWorkloadOff: a domain move fails because its
// replacement was not placed in time. The journal records the reason, and
// neither the dispatcher nor a new leader's policies hold the workload off for
// it; both hold its required target off for an hour instead. Any other failure
// holds the workload off and no target. Every failure feeds the domain breaker
// and backoff.
func TestAPlacementTimeoutHoldsNoWorkloadOff(t *testing.T) {
	for _, tc := range []struct {
		failureReason, journalReason string
		heldOff                      bool
	}{
		{reasonPlacementTimeout, reasonPlacementTimeout, false},
		{"ImagePullBackOff", "TerminalStatusObserved", true},
		{"", "TerminalStatusObserved", true},
	} {
		t.Run(fmt.Sprintf("reason=%q", tc.failureReason), func(t *testing.T) {
			d, cl, _, _, cfg, a := pinnedFixture(t, false)
			at := testNow.Add(time.Hour)
			d.Now = func() time.Time { return at }
			e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, targetZone, at.Add(-10*time.Minute))
			publishMigrationStatus(t, cl.Client, failedDomainStatus(e, targetZone, tc.failureReason, at))
			snap, err := d.freshObservation(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			d.Execute(context.Background(), snap, nil, cfg, a)
			if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != tc.journalReason {
				t.Fatalf("journal entry = %+v, want failed %s", got, tc.journalReason)
			}
			if held := a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, at); held != tc.heldOff {
				t.Fatalf("dispatcher holds the workload off = %t, want %t", held, tc.heldOff)
			}
			assertBreakerOutcomes(t, a.Ledger, []bool{false}, nil)
			_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if until := domainBackoffUntil(j, d.Options.FailureBackoff); !until.Equal(at.Add(d.Options.FailureBackoff)) {
				t.Fatalf("domain backoff until %s, want %s", until, at.Add(d.Options.FailureBackoff))
			}
			view := newLeaderView(t, d, cfg, at)
			if held := view.MoveHeldOff(e.Workload, e.WorkloadUID, at); held != tc.heldOff {
				t.Fatalf("a new leader's policies see the workload held off = %t, want %t", held, tc.heldOff)
			}
			want := map[string]time.Time{}
			if !tc.heldOff {
				want["topology.kubernetes.io/zone=target-zone"] = at.Add(time.Hour)
			}
			if got := a.Ledger.TargetHoldoffs(at); !maps.EqualFunc(got, want, time.Time.Equal) {
				t.Fatalf("dispatcher target holdoffs %v, want %v", got, want)
			}
			if !maps.EqualFunc(view.TargetHoldoffs, want, time.Time.Equal) {
				t.Fatalf("a new leader's policies see target holdoffs %v, want %v", view.TargetHoldoffs, want)
			}
		})
	}
}

// TestAPlacementTimeoutKeepsTheWorkloadCooldown: after a placement timeout,
// a new domain move of the same workload waits out the workload cooldown, and
// is then requested. After another failure it is held off.
func TestAPlacementTimeoutKeepsTheWorkloadCooldown(t *testing.T) {
	for _, tc := range []struct {
		failureReason string
		submitted     bool
	}{{reasonPlacementTimeout, true}, {"", false}} {
		t.Run(fmt.Sprintf("reason=%q", tc.failureReason), func(t *testing.T) {
			f := newDomainCase(t)
			e := journalSubmittedMove(t, f.cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
			publishMigrationStatus(t, f.cl.Client, failedDomainStatus(e, targetZone, tc.failureReason, testNow))
			f.runPlanAt(t, 0)

			got := decisionFor(t, f.runPlanAt(t, 10*time.Minute, f.moves[0]), "prod/a")
			if got.Admitted || got.Reason != RejectCooldown {
				t.Fatalf("10 minutes after the failure: %+v, want rejected %s", got, RejectCooldown)
			}
			got = decisionFor(t, f.runPlanAt(t, 31*time.Minute, f.moves[0]), "prod/a")
			if tc.submitted && (got.DispatchStatus != "submitted" || f.cl.patches != 1) {
				t.Fatalf("after the workload cooldown: %+v patches=%d, want submitted", got, f.cl.patches)
			}
			if !tc.submitted && (got.Admitted || got.Reason != RejectRecentMoveFailed) {
				t.Fatalf("after the workload cooldown: %+v, want rejected %s", got, RejectRecentMoveFailed)
			}
		})
	}
}

// terminalDomainEntry is a journal entry of a domain move of workload pinned to
// values of example.com/rack (none when values is empty), ended at completed
// with the journal phase and reason given.
func terminalDomainEntry(t *testing.T, workload string, values []string, phase, reason string, completed time.Time) dispatchEntry {
	t.Helper()
	c := cand(workload, "source", "target")
	c.Reason, c.PlacementTimeout = policy.ReasonDomainFragmentation, 5*time.Minute
	if len(values) > 0 {
		c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "example.com/rack", Values: values}
	}
	e, err := newDispatchEntry(c, types.UID(workload+"-uid"), "engine", "ir-uid", "fingerprint", completed.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase, e.Reason, e.CompletedAt = phase, reason, &completed
	return e
}

// TestATargetHoldoffLastsAnHourAndComesFromTheJournal reads the journal into a
// new leader's Ledger: each value of the required target of a move that failed
// for a placement timeout is held off for an hour after the failure, the
// latest failure's when several moves into it failed. Other outcomes, and a
// move without a required target, hold no target off.
func TestATargetHoldoffLastsAnHourAndComesFromTheJournal(t *testing.T) {
	d, cl, _, _, _, _ := pinnedFixture(t, false)
	saveJournalEntries(t, cl.Client,
		terminalDomainEntry(t, "prod/w1", []string{"r7", "r8"}, dispatchFailed, reasonPlacementTimeout, testNow),
		terminalDomainEntry(t, "prod/w2", []string{"r7"}, dispatchFailed, reasonPlacementTimeout, testNow.Add(20*time.Minute)),
		terminalDomainEntry(t, "prod/w3", []string{"r9"}, dispatchFailed, "TerminalStatusObserved", testNow),
		terminalDomainEntry(t, "prod/w4", nil, dispatchFailed, reasonPlacementTimeout, testNow),
		terminalDomainEntry(t, "prod/w5", []string{"r10"}, dispatchCompleted, "TerminalStatusObserved", testNow))
	l := NewLedger()
	if _, err := d.LoadLedger(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	r7, r8 := "example.com/rack=r7", "example.com/rack=r8"
	for _, tc := range []struct {
		at   time.Duration
		want map[string]time.Time
	}{
		{30 * time.Minute, map[string]time.Time{r7: testNow.Add(80 * time.Minute), r8: testNow.Add(time.Hour)}},
		{time.Hour, map[string]time.Time{r7: testNow.Add(80 * time.Minute)}},
		{80 * time.Minute, map[string]time.Time{}},
	} {
		if got := l.TargetHoldoffs(testNow.Add(tc.at)); !maps.EqualFunc(got, tc.want, time.Time.Equal) {
			t.Errorf("target holdoffs at +%s = %v, want %v", tc.at, got, tc.want)
		}
	}
}

// TestAFailedMoveWithoutARequiredTargetHoldsNoTargetOff: a request with only a
// placement timeout fails for it; no target is held off, nor its workload.
func TestAFailedMoveWithoutARequiredTargetHoldsNoTargetOff(t *testing.T) {
	d, cl, _, _, cfg, a := pinnedFixture(t, false)
	d.Now = func() time.Time { return testNow }
	e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, nil, testNow.Add(-10*time.Minute))
	publishMigrationStatus(t, cl.Client, failedDomainStatus(e, nil, reasonPlacementTimeout, testNow))
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, a)
	if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != reasonPlacementTimeout {
		t.Fatalf("journal entry = %+v, want failed %s", got, reasonPlacementTimeout)
	}
	if got := a.Ledger.TargetHoldoffs(testNow); len(got) != 0 || a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow) {
		t.Fatalf("target holdoffs %v, workload held off %t; want neither", got, a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow))
	}
}

// TestTheJournalKeepsAPlacementTimeoutForItsTargetHoldoff: a submission an
// hour minus a minute after the failure prunes the journal; the failure stays,
// so a new leader still holds the target off. Past the hour it may go.
func TestTheJournalKeepsAPlacementTimeoutForItsTargetHoldoff(t *testing.T) {
	f := newDispatchCase(t)
	e := journalSubmittedMove(t, f.cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
	publishMigrationStatus(t, f.cl.Client, failedDomainStatus(e, targetZone, reasonPlacementTimeout, testNow))
	f.runPlanAt(t, 0)
	if got := decisionFor(t, f.runPlanAt(t, 59*time.Minute, f.moves[0]), "prod/a"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want submitted, which prunes the journal", got)
	}
	l := NewLedger()
	if _, err := f.d.LoadLedger(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	want := map[string]time.Time{"topology.kubernetes.io/zone=target-zone": testNow.Add(time.Hour)}
	if got := l.TargetHoldoffs(f.now); !maps.EqualFunc(got, want, time.Time.Equal) {
		t.Fatalf("a new leader's target holdoffs after the prune = %v, want %v", got, want)
	}
	_, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, dispatchHistoryTTL, testNow.Add(61*time.Minute))
	j.syncRecords(testNow.Add(61 * time.Minute))
	if held := journalTargetHoldoffs(j); len(held) != 0 {
		t.Fatalf("past the hour the journal still holds %v", held)
	}
}

// targetHoldoffProbe emits its candidate, executable unless the snapshot holds
// off its required target, as the domain policy plans no move into it.
type targetHoldoffProbe struct{ c policy.Candidate }

func (p targetHoldoffProbe) Name() string { return "probe" }
func (p targetHoldoffProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	c := p.c
	key := c.RequiredTarget.TopologyKey + "=" + c.RequiredTarget.Values[0]
	c.Executable = !s.Timestamp.Before(s.TargetHoldoffs[key])
	return []policy.Candidate{c}
}

// TestThePreflightReplaySeesTheTargetHoldoffs: prod/a's move into the target
// zone timed out. Another workload's move into the same zone, still in the
// pass's plan, is withheld by the replay before submission; after another
// kind of failure it is submitted.
func TestThePreflightReplaySeesTheTargetHoldoffs(t *testing.T) {
	for _, tc := range []struct {
		failureReason string
		submitted     bool
	}{{reasonPlacementTimeout, false}, {"ImagePullBackOff", true}} {
		t.Run(fmt.Sprintf("reason=%q", tc.failureReason), func(t *testing.T) {
			f := newDomainCase(t, "b")
			e := journalSubmittedMove(t, f.cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
			publishMigrationStatus(t, f.cl.Client, failedDomainStatus(e, targetZone, tc.failureReason, testNow))
			f.runPlanAt(t, 0)
			f.now = testNow.Add(6 * time.Minute)
			f.d.Policies = []policy.Policy{targetHoldoffProbe{c: f.moves[1]}}
			_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves[1:], f.cfg, f.leader)
			got := decisionFor(t, decisions, "prod/b")
			if tc.submitted && (got.DispatchStatus != "submitted" || f.cl.patches != 1) {
				t.Fatalf("move into the zone: %+v patches=%d, want submitted", got, f.cl.patches)
			}
			if !tc.submitted && (got.DispatchReason != "PolicyNoLongerEligible" || f.cl.patches != 0) {
				t.Fatalf("move into the held-off zone: %+v patches=%d, want withheld PolicyNoLongerEligible", got, f.cl.patches)
			}
		})
	}
}

// TestAPausedMoveStaysAcknowledged: the consumer clears an open migration's
// deadline while its Component is paused. A deadline before the start is
// still invalid status.
func TestAPausedMoveStaysAcknowledged(t *testing.T) {
	for _, tc := range []struct {
		name          string
		deadline      metav1.Time
		phase, reason string
	}{
		{"cleared by a pause", metav1.Time{}, dispatchAcknowledged, reasonUUIDStatusObserved},
		{"before the start", metav1.NewTime(testNow.Add(-time.Hour)), dispatchStalled, reasonMigrationStatusInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, _, cfg, a := pinnedFixture(t, false)
			e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
			started := metav1.NewTime(testNow.Add(-9 * time.Minute))
			publishMigrationStatus(t, cl.Client, v1beta1.MigrationStatus{
				RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
				Phase: v1beta1.MigrationPhaseSurgePending, Reason: policy.ReasonDomainFragmentation,
				PlacementTimeoutSeconds: 300, StartedAt: started, AllocatedAt: &started, Deadline: tc.deadline,
				RequiredTarget: &v1beta1.MigrationRequiredTarget{TopologyKey: targetZone.TopologyKey, Values: targetZone.Values},
			})
			d.Execute(context.Background(), snap, nil, cfg, a)
			if got := onlyJournalEntry(t, cl.Client); got.Phase != tc.phase || got.Reason != tc.reason {
				t.Fatalf("entry %+v: want %s, %s", got, tc.phase, tc.reason)
			}
		})
	}
}

// TestAnEarlierMigrationsRowIsNotTheRequestsOutcome: the replica keeps the
// row of an earlier migration of the same Instance beside the request's own.
func TestAnEarlierMigrationsRowIsNotTheRequestsOutcome(t *testing.T) {
	d, cl, snap, _, cfg, a := pinnedFixture(t, false)
	e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
	current := failedDomainStatus(e, targetZone, reasonPlacementTimeout, testNow)
	earlier := current
	started, done := metav1.NewTime(testNow.Add(-3*time.Hour)), metav1.NewTime(testNow.Add(-2*time.Hour))
	earlier.RequestUUID, earlier.Phase, earlier.FailureReason = "0e0e0e0e-0000-4000-8000-000000000000", v1beta1.MigrationPhaseCompleted, ""
	earlier.StartedAt, earlier.AllocatedAt, earlier.CompletedAt = started, &started, &done
	publishMigrationStatus(t, cl.Client, earlier, current)
	d.Execute(context.Background(), snap, nil, cfg, a)
	if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != reasonPlacementTimeout {
		t.Fatalf("entry %+v: want the request's own placement timeout", got)
	}
}

// TestOnlyFailureReasonMarksAPlacementTimeout: the consumer keeps the
// requester's reason in the status row's reason field, which may read
// PlacementTimeout by chance. That field marks no placement timeout.
func TestOnlyFailureReasonMarksAPlacementTimeout(t *testing.T) {
	d, cl, snap, _, cfg, a := pinnedFixture(t, false)
	e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
	row := failedDomainStatus(e, targetZone, "", testNow)
	row.Reason = reasonPlacementTimeout
	publishMigrationStatus(t, cl.Client, row)
	d.Execute(context.Background(), snap, nil, cfg, a)
	if got := onlyJournalEntry(t, cl.Client); got.Reason != "TerminalStatusObserved" || !a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow) || len(a.Ledger.TargetHoldoffs(testNow)) != 0 {
		t.Fatalf("entry %+v, target holdoffs %v: want an ordinary failed move", got, a.Ledger.TargetHoldoffs(testNow))
	}
}

// TestAPlacementTimeoutBeforeAnyReplacementIsAPlainFailedMove: the consumer
// also fails a request for its placement timeout when it never allocated a
// replacement, as while its Component is paused: the row has no allocatedAt.
// No room in the target was asked for, so the move fails as any other: its
// workload is held off, and its target is not.
func TestAPlacementTimeoutBeforeAnyReplacementIsAPlainFailedMove(t *testing.T) {
	d, cl, snap, _, cfg, a := pinnedFixture(t, false)
	e := journalSubmittedMove(t, cl.Client, policy.ReasonDomainFragmentation, targetZone, testNow.Add(-10*time.Minute))
	row := failedDomainStatus(e, targetZone, reasonPlacementTimeout, testNow)
	row.AllocatedAt = nil
	publishMigrationStatus(t, cl.Client, row)
	d.Execute(context.Background(), snap, nil, cfg, a)
	if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != "TerminalStatusObserved" || !a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow) || len(a.Ledger.TargetHoldoffs(testNow)) != 0 {
		t.Fatalf("entry %+v, target holdoffs %v: want an ordinary failed move", got, a.Ledger.TargetHoldoffs(testNow))
	}
}

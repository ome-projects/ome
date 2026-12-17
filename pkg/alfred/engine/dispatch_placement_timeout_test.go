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

// endDomainMove journals a submitted domain move of prod/a off node source,
// pinned to target (none when nil), and has OME allocate its replacement and
// end it at `at` as failed with the status reason given. The next pass
// reconciles it.
func endDomainMove(t *testing.T, cl client.Client, target *snapshot.MigrationTarget, failureReason string, at time.Time, edit ...func(*v1beta1.MigrationStatus)) dispatchEntry {
	t.Helper()
	c := cand("prod/a", "source", "target")
	c.Policy, c.Reason = domaindefrag.PolicyName, policy.ReasonDomainFragmentation
	c.RequiredTarget, c.PlacementTimeout = target, 5*time.Minute
	e, err := newDispatchEntry(c, "isvc-uid", "a-engine", "ir-uid", "fingerprint", at.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	appendJournal(t, cl, e)
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	started, done := metav1.NewTime(at.Add(-9*time.Minute)), metav1.NewTime(at)
	row := v1beta1.MigrationStatus{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: v1beta1.MigrationPhaseFailed, Reason: policy.ReasonDomainFragmentation, FailureReason: failureReason, PlacementTimeoutSeconds: 300,
		StartedAt: started, AllocatedAt: &started, Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done}
	if target != nil {
		row.RequiredTarget = &v1beta1.MigrationRequiredTarget{TopologyKey: target.TopologyKey, Values: target.Values}
	}
	for _, change := range edit {
		change(&row)
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{row}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	return e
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
			e := endDomainMove(t, cl.Client, targetZone, tc.failureReason, at)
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
			if domain, other := fmt.Sprint(a.Ledger.domainBreaker.outcomes), fmt.Sprint(a.Ledger.outcomes); domain != "[false]" || other != "[]" {
				t.Fatalf("breaker outcomes: domain %s, other %s; want one domain failure", domain, other)
			}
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
			d, cl, _, c, cfg, a := pinnedFixture(t, false)
			now := testNow
			d.Now = func() time.Time { return now }
			endDomainMove(t, cl.Client, targetZone, tc.failureReason, testNow)
			clockedPass(t, d, cfg, a, &now, 0)

			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 10*time.Minute, c), "prod/a")
			if got.Admitted || got.Reason != RejectCooldown {
				t.Fatalf("10 minutes after the failure: %+v, want rejected %s", got, RejectCooldown)
			}
			got = decisionFor(t, clockedPass(t, d, cfg, a, &now, 31*time.Minute, c), "prod/a")
			if tc.submitted && (got.DispatchStatus != "submitted" || cl.patches != 1) {
				t.Fatalf("after the workload cooldown: %+v patches=%d, want submitted", got, cl.patches)
			}
			if !tc.submitted && (got.Admitted || got.Reason != RejectRecentMoveFailed) {
				t.Fatalf("after the workload cooldown: %+v, want rejected %s", got, RejectRecentMoveFailed)
			}
		})
	}
}

// timedOut is a journal entry of a domain move of workload pinned to values of
// example.com/rack (none when values is empty), ended at completed with the
// journal reason given.
func timedOut(t *testing.T, workload string, values []string, phase, reason string, completed time.Time) dispatchEntry {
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
		timedOut(t, "prod/w1", []string{"r7", "r8"}, dispatchFailed, reasonPlacementTimeout, testNow),
		timedOut(t, "prod/w2", []string{"r7"}, dispatchFailed, reasonPlacementTimeout, testNow.Add(20*time.Minute)),
		timedOut(t, "prod/w3", []string{"r9"}, dispatchFailed, "TerminalStatusObserved", testNow),
		timedOut(t, "prod/w4", nil, dispatchFailed, reasonPlacementTimeout, testNow),
		timedOut(t, "prod/w5", []string{"r10"}, dispatchCompleted, "TerminalStatusObserved", testNow))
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
	e := endDomainMove(t, cl.Client, nil, reasonPlacementTimeout, testNow)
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
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	now := testNow
	d.Now = func() time.Time { return now }
	endDomainMove(t, cl.Client, targetZone, reasonPlacementTimeout, testNow)
	clockedPass(t, d, cfg, a, &now, 0)
	if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 59*time.Minute, c), "prod/a"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want submitted, which prunes the journal", got)
	}
	l := NewLedger()
	if _, err := d.LoadLedger(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	want := map[string]time.Time{"topology.kubernetes.io/zone=target-zone": testNow.Add(time.Hour)}
	if got := l.TargetHoldoffs(now); !maps.EqualFunc(got, want, time.Time.Equal) {
		t.Fatalf("a new leader's target holdoffs after the prune = %v, want %v", got, want)
	}
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, dispatchHistoryTTL, testNow.Add(61*time.Minute))
	j.settle(testNow.Add(61 * time.Minute))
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			now := testNow
			d.Now = func() time.Time { return now }
			endDomainMove(t, cl.Client, targetZone, tc.failureReason, testNow)
			clockedPass(t, d, cfg, a, &now, 0)
			now = testNow.Add(6 * time.Minute)
			d.Policies = []policy.Policy{targetHoldoffProbe{c: moves[1]}}
			observed, err := d.freshObservation(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, decisions := d.Execute(context.Background(), observed, moves[1:], cfg, a)
			got := decisionFor(t, decisions, "prod/b")
			if tc.submitted && (got.DispatchStatus != "submitted" || cl.patches != 1) {
				t.Fatalf("move into the zone: %+v patches=%d, want submitted", got, cl.patches)
			}
			if !tc.submitted && (got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0) {
				t.Fatalf("move into the held-off zone: %+v patches=%d, want withheld PolicyNoLongerEligible", got, cl.patches)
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
			endDomainMove(t, cl.Client, targetZone, "", testNow, func(m *v1beta1.MigrationStatus) {
				m.Phase, m.CompletedAt, m.Deadline = v1beta1.MigrationPhaseSurgePending, nil, tc.deadline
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
	endDomainMove(t, cl.Client, targetZone, reasonPlacementTimeout, testNow)
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	earlier := ir.Status.Migrations[0]
	started, done := metav1.NewTime(testNow.Add(-3*time.Hour)), metav1.NewTime(testNow.Add(-2*time.Hour))
	earlier.RequestUUID, earlier.Phase, earlier.FailureReason = "0e0e0e0e-0000-4000-8000-000000000000", v1beta1.MigrationPhaseCompleted, ""
	earlier.StartedAt, earlier.AllocatedAt, earlier.CompletedAt = started, &started, &done
	ir.Status.Migrations = append([]v1beta1.MigrationStatus{earlier}, ir.Status.Migrations...)
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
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
	e := endDomainMove(t, cl.Client, targetZone, "", testNow, func(m *v1beta1.MigrationStatus) { m.Reason = reasonPlacementTimeout })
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
	e := endDomainMove(t, cl.Client, targetZone, reasonPlacementTimeout, testNow, func(m *v1beta1.MigrationStatus) { m.AllocatedAt = nil })
	d.Execute(context.Background(), snap, nil, cfg, a)
	if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != "TerminalStatusObserved" || !a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow) || len(a.Ledger.TargetHoldoffs(testNow)) != 0 {
		t.Fatalf("entry %+v, target holdoffs %v: want an ordinary failed move", got, a.Ledger.TargetHoldoffs(testNow))
	}
}

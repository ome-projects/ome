package engine

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/input"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestADelayedRetryGetsItsOwnClocks: a domain move's first write never
// applies, and its retry five minutes later does. The acknowledgement
// timeout and the day its beneficiary counts it run from that write, not
// from when the move was prepared.
func TestADelayedRetryGetsItsOwnClocks(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	now := testNow
	d.Now = func() time.Time { return now }
	cl.failBeforeApply = true
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	cl.failBeforeApply = false
	a = &Arbiter{Ledger: NewLedger()}
	clockedPass(t, d, cfg, a, &now, 5*time.Minute, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	if e.Phase != dispatchSubmitted || !e.LastAttempt.Equal(now) {
		t.Fatalf("retry: %+v, want the request submitted now", e)
	}
	clockedPass(t, d, cfg, a, &now, 6*time.Minute)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchSubmitted {
		t.Fatalf("a minute after the write: %+v, want it still waiting for its acknowledgement", e)
	}
	acceptRequest(t, cl.Client, "a", e.UUID, "source", testNow.Add(6*time.Minute))
	clockedPass(t, d, cfg, a, &now, 7*time.Minute)
	l := NewLedger()
	if _, err := d.LoadLedger(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if got := l.BeneficiaryMoves(testNow.Add(24*time.Hour + time.Minute))[moves[0].Beneficiary]; got != 1 {
		t.Fatalf("a day and a minute after the move was prepared, its beneficiary counts %d moves, want 1", got)
	}
}

// TestAPreparedRetryIsSentAtTheHourlyCap: with maxMovesPerHour 1, a move is
// prepared and the leader stops before writing it. A new leader retries it:
// its own reservation does not use up the hour it needs.
func TestAPreparedRetryIsSentAtTheHourlyCap(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1
	now := testNow
	d.Now = func() time.Time { return now }
	cl.failJournalAt = 2
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	cl.failJournalAt = 0
	first := onlyJournalEntry(t, cl.Client)
	if first.LastAttempt != nil || cl.patches != 0 {
		t.Fatalf("entry %+v patches=%d, want a prepared move never written", first, cl.patches)
	}
	got := decisionFor(t, clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, time.Minute, moves[0]), "prod/a")
	if got.DispatchStatus != "submitted" || got.RequestUUID != first.UUID {
		t.Fatalf("retry: %+v, want the prepared request submitted", got)
	}
}

// TestARetryKeepsItsBeneficiary: a move prepared for one gang is planned
// again for another. Its retry is withheld rather than charged to the gang
// it no longer serves; planned for its own gang it is submitted.
func TestARetryKeepsItsBeneficiary(t *testing.T) {
	for _, gang := range []string{"waiting/gang-b/engine/0@source", "waiting/gang-a/engine/0@source"} {
		t.Run(gang, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t)
			moves[0].Beneficiary = "waiting/gang-a/engine/0@source"
			addBeneficiaryGang(t, cl.Client, "waiting", "gang-a")
			addBeneficiaryGang(t, cl.Client, "waiting", "gang-b")
			now := testNow
			d.Now = func() time.Time { return now }
			cl.failJournalAt = 2
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			cl.failJournalAt = 0
			first := onlyJournalEntry(t, cl.Client)
			moves[0].Beneficiary = gang
			got := decisionFor(t, clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, time.Minute, moves[0]), "prod/a")
			if rec := loadedJournal(t, cl.Client).records.Requests[first.UUID]; rec.Beneficiary != "waiting/gang-a/engine/0@source" {
				t.Fatalf("record %+v, want the request still for gang-a", rec)
			}
			if gang == "waiting/gang-a/engine/0@source" && got.DispatchStatus != "submitted" {
				t.Fatalf("retry for its own gang: %+v, want submitted", got)
			}
			if gang != "waiting/gang-a/engine/0@source" && (got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0) {
				t.Fatalf("retry planned for another gang: %+v patches=%d, want withheld PolicyNoLongerEligible", got, cl.patches)
			}
		})
	}
}

// replanPolicy plans what eval returns for each snapshot.
type replanPolicy struct {
	eval func(*snapshot.ClusterSnapshot) []policy.Candidate
}

func (p replanPolicy) Name() string { return "replan" }
func (p replanPolicy) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	return p.eval(s)
}

// TestTheNextReplaySeesThisPassesRequests: a policy allows one domain per
// gang. Two moves are planned for two gangs in two domains; once the first is
// requested, the fresh plan gives the second to the first gang. Its replay
// sees the first request, so the first gang does not get a second domain.
func TestTheNextReplaySeesThisPassesRequests(t *testing.T) {
	ctx := context.Background()
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	var node corev1.Node
	if err := cl.Client.Get(ctx, client.ObjectKey{Name: moves[1].FromNode}, &node); err != nil {
		t.Fatal(err)
	}
	node.Labels["topology.kubernetes.io/zone"] = "source-b"
	if err := cl.Client.Update(ctx, &node); err != nil {
		t.Fatal(err)
	}
	moves[0].Beneficiary, moves[1].Beneficiary = "waiting/g1/engine/0@source-zone", "waiting/g2/engine/0@source-b"
	addBeneficiaryGang(t, cl.Client, "waiting", "g1")
	addBeneficiaryGang(t, cl.Client, "waiting", "g2")
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		second := moves[1]
		if len(s.Workloads[moves[0].Workload].ActiveMigrations) > 0 {
			if s.BeneficiaryMoves[moves[0].Beneficiary] >= 1 {
				return nil
			}
			second.Beneficiary = "waiting/g1/engine/0@source-b"
		}
		return []policy.Candidate{moves[0], second}
	}}
	d.Policies = []policy.Policy{p}
	observed, err := d.freshObservation(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.Execute(ctx, observed, p.Evaluate(observed, cfg), cfg, a)
	l := NewLedger()
	if _, err := d.LoadLedger(ctx, l); err != nil {
		t.Fatal(err)
	}
	if got := l.BeneficiaryMoves(testNow); got["waiting/g1/engine/0@source-b"] != 0 || got["waiting/g1/engine/0@source-zone"] != 1 || cl.patches != 1 {
		t.Fatalf("moves per beneficiary %v, patches=%d; want only the first gang's first domain", got, cl.patches)
	}
}

// TestAPrunedSuccessStillEndsAFailuresHoldoff: a domain move of prod/a failed
// four hours ago, and an evacuation of prod/a succeeded two hours ago, which
// ends the holdoff. Pruning the journal does not bring the holdoff back.
func TestAPrunedSuccessStillEndsAFailuresHoldoff(t *testing.T) {
	d, cl, _, _, _, _ := domainMovesFixture(t)
	failed := journalMove(t, "prod/a", "source", policy.ReasonDomainFragmentation, false, testNow.Add(-4*time.Hour))
	succeeded := journalMove(t, "prod/a", "source", policy.ReasonNodeUnhealthy, true, testNow.Add(-2*time.Hour))
	saveEntryFor(t, cl.Client, failed, "gang@domain")
	saveJournalEntries(t, cl.Client, succeeded)
	held := func() bool {
		l := NewLedger()
		if _, err := d.LoadLedger(context.Background(), l); err != nil {
			t.Fatal(err)
		}
		return l.RecentMoveFailed(failed.Workload, failed.WorkloadUID, testNow)
	}
	if held() {
		t.Fatal("the later success did not end the holdoff")
	}
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, dispatchHistoryTTL, testNow)
	j.settle(testNow)
	if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	if held() {
		t.Fatalf("after pruning to %+v, a new leader holds prod/a off again", j.Entries)
	}
	if got := beneficiaryRequests(j)["gang@domain"]; len(got) != 1 {
		t.Fatalf("the failed move's charge %v, want it kept past pruning", got)
	}
}

// TestALiveDomainRequestKeepsItsLaneForADay: no consumer answers a domain
// move whose annotation stays for more than a day, while other moves are
// journaled and the journal is pruned. A new leader still counts it as a
// domain move: it holds no health evacuation of another workload.
func TestALiveDomainRequestKeepsItsLaneForADay(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b", "c")
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	id := onlyJournalEntry(t, cl.Client).UUID
	clockedPass(t, d, cfg, a, &now, 3*time.Minute)
	if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 25*time.Hour, moves[1]), "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("domain move of prod/b: %+v, want submitted, which prunes the journal", got)
	}
	evacuation := evacuations(d, moves)[2]
	evacuation.Reason = policy.ReasonNodeUnhealthy
	got := decisionFor(t, clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, 25*time.Hour+time.Minute, evacuation), "prod/c")
	if got.DispatchStatus != "submitted" {
		t.Fatalf("health evacuation of prod/c: %+v, want submitted", got)
	}
	if _, ok := requestsOn(t, cl.Client, "a")[id]; !ok {
		t.Fatal("the domain request is no longer on prod/a")
	}
	if rec := loadedJournal(t, cl.Client).records.Requests[id]; !rec.Domain {
		t.Fatalf("record %+v, want the request kept as a domain move", rec)
	}
}

// TestTheNextReplaySeesTheCountsOfThisPass: a policy allows its gang one
// move. Two moves are planned for that gang; once the first is requested, the
// second's replay counts it and no longer plans the second.
func TestTheNextReplaySeesTheCountsOfThisPass(t *testing.T) {
	ctx := context.Background()
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	if moves[0].Beneficiary == "" || moves[1].Beneficiary != moves[0].Beneficiary {
		t.Fatalf("beneficiaries %q and %q, want one gang", moves[0].Beneficiary, moves[1].Beneficiary)
	}
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		if s.BeneficiaryMoves[moves[0].Beneficiary] >= 1 {
			return nil
		}
		return moves
	}}
	d.Policies = []policy.Policy{p}
	observed, err := d.freshObservation(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, ds := d.Execute(ctx, observed, moves, cfg, a)
	if got := decisionFor(t, ds, "prod/b"); got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 1 {
		t.Fatalf("second move: %+v patches=%d, want withheld PolicyNoLongerEligible after the first request", got, cl.patches)
	}
}

// TestTheHourCountsFromARequestsWrite: a domain move prepared seventy
// minutes ago was written fifty minutes ago. It counts toward the hourly cap
// of domain moves, in the arbiter and in the budget.
func TestTheHourCountsFromARequestsWrite(t *testing.T) {
	e := journalMove(t, "prod/x", "n1", policy.ReasonDomainFragmentation, true, testNow.Add(-40*time.Minute))
	e.CreatedAt = testNow.Add(-70 * time.Minute)
	written := testNow.Add(-50 * time.Minute)
	e.LastAttempt = &written
	j := &dispatchJournal{Version: "v1", Entries: []dispatchEntry{e}}
	l := NewLedger()
	l.requests = journalRequests(j)
	if hourly := migrationLoad(scenario().Build(), l, testNow, "").domainHourly; hourly != 1 {
		t.Fatalf("arbiter counts %d domain moves this hour, want 1", hourly)
	}
	cfg := config.Default()
	cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1
	if got := dispatchBudget(&input.Snapshot{}, j, pinnedCandidate("prod/a", "source", "target"), cfg, testNow, nil); got != "HourlyCap" {
		t.Fatalf("budget: %q, want HourlyCap", got)
	}
}

// TestAMovePlannedAgainIsRequestedOnThePassThatAbandonsItsRequest: a domain
// move was journaled and never written. The pass that abandons it plans the
// move again and requests it under a new UUID, beside another move.
func TestAMovePlannedAgainIsRequestedOnThePassThatAbandonsItsRequest(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	now := testNow
	d.Now = func() time.Time { return now }
	cl.failJournalAt = 2
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	cl.failJournalAt = 0
	first := onlyJournalEntry(t, cl.Client)
	ds := clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, dispatchAbandonTimeout, moves...)
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("other move: %+v, want submitted", got)
	}
	got := decisionFor(t, ds, "prod/a")
	if got.DispatchStatus != "submitted" || got.RequestUUID == first.UUID || len(requestsOn(t, cl.Client, "a")) != 1 {
		t.Fatalf("move planned again: %+v, requests %v; want it requested under a new UUID", got, requestsOn(t, cl.Client, "a"))
	}
}

// TestEveryEvaluationOfAPassSeesTheMovesPerBeneficiary: a gang was served by
// a domain move an hour ago. The decision pass and both policy replays of the
// next move's preflight see that move.
func TestEveryEvaluationOfAPassSeesTheMovesPerBeneficiary(t *testing.T) {
	d, cl, raw, moves, _, _ := domainMovesFixture(t, "b")
	now := testNow
	d.Now = func() time.Time { return now }
	served := journalMove(t, "prod/x", "n1", policy.ReasonDomainFragmentation, true, testNow.Add(-time.Hour))
	saveEntryFor(t, cl.Client, served, moves[0].Beneficiary)
	var seen []int
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		seen = append(seen, s.BeneficiaryMoves[moves[0].Beneficiary])
		return moves[1:]
	}}
	loop, _, _ := newTestLoop(t, raw, p)
	if _, err := loop.Store.Update([]byte(schedulingProfilesYAML + "mode: execute\n")); err != nil {
		t.Fatal(err)
	}
	loop.Dispatcher, loop.Now = d, d.Now
	d.Policies = []policy.Policy{p}
	loop.RunOnce(context.Background())
	if want := []int{1, 1, 1}; !slices.Equal(seen, want) || cl.patches != 1 {
		t.Fatalf("decision, first and final replay saw %v moves, patches=%d; want %v and the move requested", seen, cl.patches, want)
	}
}

// TestALostSubmissionCheckpointStillChargesTheGang: a policy allows one move
// per gang, and plans two moves for one gang. The first request is written,
// but the journal update that records it fails. The second is not written in
// that pass: the batch stops, and the first's recorded attempt charges the
// gang.
func TestALostSubmissionCheckpointStillChargesTheGang(t *testing.T) {
	d, cl, snap, moves, cfg, a := domainMovesFixture(t, "b")
	gang := moves[0].Beneficiary
	cl.failJournalAt = 3
	d.Policies = []policy.Policy{replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		if s.BeneficiaryMoves[gang] >= 1 {
			return nil
		}
		return moves
	}}}
	_, decisions := d.Execute(context.Background(), snap, moves, cfg, a)
	j := loadedJournal(t, cl.Client)
	if second := decisionFor(t, decisions, "prod/b"); cl.patches != 1 || second.DispatchStatus == "submitted" || len(beneficiaryRequests(j)[gang]) != 1 {
		t.Fatalf("%d writes, second move %+v, charges %v; want one write, charged to the gang", cl.patches, second, beneficiaryRequests(j))
	}
}

// TestAWriteTheJournalDoesNotHoldStopsTheBatch: two domain moves for two
// gangs. The first request is written, but the journal update that records
// it fails. The second waits for the next pass, which settles the first.
func TestAWriteTheJournalDoesNotHoldStopsTheBatch(t *testing.T) {
	d, cl, snap, moves, cfg, a := domainMovesFixture(t, "b")
	moves[1].Beneficiary = "waiting/other-gang/engine/0@source-zone"
	addBeneficiaryGang(t, cl.Client, "waiting", "other-gang")
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	cl.failJournalAt = 3
	_, decisions := d.Execute(context.Background(), snap, moves, cfg, a)
	if second := decisionFor(t, decisions, "prod/b"); cl.patches != 1 || second.DispatchReason != "SubmissionJournalUncertain" {
		t.Fatalf("%d writes, second move %+v; want one write and the second withheld SubmissionJournalUncertain", cl.patches, second)
	}
}

// TestAnUncertainRetryIsChargedAtItsLatestWrite: a domain request's first
// write fails before it applies; its retry five minutes later is stored, and
// the journal update after it fails, or (the control) succeeds. OME
// completes the move and its objects go. With one domain move an hour, a
// second move 61 minutes after the first write, 56 after the stored one,
// waits for the hour; the gang's count lasts a day from the stored write.
func TestAnUncertainRetryIsChargedAtItsLatestWrite(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint lost=%t", lost), func(t *testing.T) {
			ctx := context.Background()
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1
			moves[1].Beneficiary = "waiting/other/engine/0@source-zone"
			addBeneficiaryGang(t, cl.Client, "waiting", "other")
			now := testNow
			d.Now = func() time.Time { return now }
			cl.failBeforeApply = true
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			cl.failBeforeApply = false
			if lost {
				cl.failJournalAt = cl.journalWrites + 2
			}
			clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, 5*time.Minute, moves[0])
			cl.failJournalAt = 0
			e := onlyJournalEntry(t, cl.Client)
			if requestsOn(t, cl.Client, "a")[e.UUID] != e.Payload || !e.LastAttempt.Equal(now) || (e.Phase == dispatchPrepared) != lost {
				t.Fatalf("fixture: entry %+v, want the retry stored", e)
			}
			var ir v1beta1.InferenceReplica
			getObject(t, cl.Client, "prod", "a-engine", &ir)
			done := metav1.NewTime(testNow.Add(6 * time.Minute))
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, SourceInstance: e.Instance, FromNode: e.FromNode, Trigger: v1beta1.MigrationTriggerManual,
				Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow.Add(5*time.Minute + time.Second)), CompletedAt: &done}}
			updateObject(t, cl.Client, &ir)
			removeRequest(t, cl.Client, "a", e.UUID)
			var owner v1beta1.InferenceService
			getObject(t, cl.Client, "prod", "a", &owner)
			getObject(t, cl.Client, "prod", "a-engine", &ir)
			for _, obj := range []client.Object{&owner, &ir} {
				if err := cl.Client.Delete(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			a = &Arbiter{Ledger: NewLedger()}
			clockedPass(t, d, cfg, a, &now, 16*time.Minute)
			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 61*time.Minute, moves[1]), "prod/b")
			fresh := NewLedger()
			if _, err := d.LoadLedger(ctx, fresh); err != nil {
				t.Fatal(err)
			}
			n := fresh.BeneficiaryMoves(testNow.Add(24*time.Hour + time.Minute))[moves[0].Beneficiary]
			if reason := got.Reason + got.DispatchReason; got.DispatchStatus == "submitted" || reason != RejectHourlyCap || n != 1 {
				t.Fatalf("second move %+v, gang count a day after the first write %d; want the hourly cap and the gang still counted", got, n)
			}
		})
	}
}

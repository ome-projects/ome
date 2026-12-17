package engine

import (
	"context"
	"fmt"
	"maps"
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
	f := newDomainCase(t)
	f.cl.failBeforeApply = true
	f.runPlanAt(t, 0, f.moves[0])
	f.cl.failBeforeApply = false
	f.leader = &Arbiter{Ledger: NewLedger()}
	f.runPlanAt(t, 5*time.Minute, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	if e.Phase != dispatchSubmitted || !e.LastAttempt.Equal(f.now) {
		t.Fatalf("retry: %+v, want the request submitted now", e)
	}
	f.runPlanAt(t, 6*time.Minute)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchSubmitted {
		t.Fatalf("a minute after the write: %+v, want it still waiting for its acknowledgement", e)
	}
	acceptRequest(t, f.cl.Client, "a", e.UUID, "source", testNow.Add(6*time.Minute))
	f.runPlanAt(t, 7*time.Minute)
	l := NewLedger()
	if _, err := f.d.LoadLedger(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if got := l.BeneficiaryMoves(testNow.Add(24*time.Hour + time.Minute))[f.moves[0].Beneficiary]; got != 1 {
		t.Fatalf("a day and a minute after the move was prepared, its beneficiary counts %d moves, want 1", got)
	}
}

// TestAPreparedRetryIsSentAtTheHourlyCap: with maxMovesPerHour 1, a move is
// prepared and the leader stops before writing it. A new leader retries it:
// its own reservation does not use up the hour it needs.
func TestAPreparedRetryIsSentAtTheHourlyCap(t *testing.T) {
	f := newDomainCase(t)
	f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1
	f.cl.failAttemptWrite()
	f.runPlanAt(t, 0, f.moves[0])
	f.cl.clearFaults()
	first := onlyJournalEntry(t, f.cl.Client)
	if first.Phase != dispatchPrepared || first.LastAttempt != nil || f.cl.patches != 0 {
		t.Fatalf("entry %+v patches=%d, want a prepared move never written", first, f.cl.patches)
	}
	f.leader = &Arbiter{Ledger: NewLedger()}
	got := decisionFor(t, f.runPlanAt(t, time.Minute, f.moves[0]), "prod/a")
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
			f := newDomainCase(t)
			f.moves[0].Beneficiary = "waiting/gang-a/engine/0@source"
			addBeneficiaryGang(t, f.cl.Client, "waiting", "gang-a")
			addBeneficiaryGang(t, f.cl.Client, "waiting", "gang-b")
			f.cl.failAttemptWrite()
			f.runPlanAt(t, 0, f.moves[0])
			f.cl.clearFaults()
			first := onlyJournalEntry(t, f.cl.Client)
			if first.Phase != dispatchPrepared || first.LastAttempt != nil || f.cl.patches != 0 {
				t.Fatalf("fixture: entry %+v patches=%d, want prepared and unwritten", first, f.cl.patches)
			}
			f.moves[0].Beneficiary = gang
			f.leader = &Arbiter{Ledger: NewLedger()}
			got := decisionFor(t, f.runPlanAt(t, time.Minute, f.moves[0]), "prod/a")
			if rec := loadedJournal(t, f.cl.Client).records.Requests[first.UUID]; rec.Beneficiary != "waiting/gang-a/engine/0@source" {
				t.Fatalf("record %+v, want the request still for gang-a", rec)
			}
			if gang == "waiting/gang-a/engine/0@source" && got.DispatchStatus != "submitted" {
				t.Fatalf("retry for its own gang: %+v, want submitted", got)
			}
			if gang != "waiting/gang-a/engine/0@source" && (got.DispatchReason != "PolicyNoLongerEligible" || f.cl.patches != 0) {
				t.Fatalf("retry planned for another gang: %+v patches=%d, want withheld PolicyNoLongerEligible", got, f.cl.patches)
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

// TestTheNextReplaySeesThisPassesRequests: once the first planned move is
// written, the second move's replay observes the active migration and counts
// that request under the first beneficiary.
func TestTheNextReplaySeesThisPassesRequests(t *testing.T) {
	ctx := context.Background()
	f := newDomainCase(t, "b")
	var node corev1.Node
	if err := f.cl.Client.Get(ctx, client.ObjectKey{Name: f.moves[1].FromNode}, &node); err != nil {
		t.Fatal(err)
	}
	node.Labels["topology.kubernetes.io/zone"] = "source-b"
	if err := f.cl.Client.Update(ctx, &node); err != nil {
		t.Fatal(err)
	}
	f.moves[0].Beneficiary, f.moves[1].Beneficiary = "waiting/g1/engine/0@source-zone", "waiting/g2/engine/0@source-b"
	addBeneficiaryGang(t, f.cl.Client, "waiting", "g1")
	addBeneficiaryGang(t, f.cl.Client, "waiting", "g2")
	var afterFirst []int
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		second := f.moves[1]
		if len(s.Workloads[f.moves[0].Workload].ActiveMigrations) > 0 {
			n := s.BeneficiaryMoves[f.moves[0].Beneficiary]
			afterFirst = append(afterFirst, n)
			if n >= 1 {
				return nil
			}
			second.Beneficiary = "waiting/g1/engine/0@source-b"
		}
		return []policy.Candidate{f.moves[0], second}
	}}
	f.d.Policies = []policy.Policy{p}
	observed := f.observe(t)
	_, ds := f.d.Execute(ctx, observed, p.Evaluate(observed, f.cfg), f.cfg, f.leader)
	if len(afterFirst) == 0 {
		t.Fatal("no replay after first write")
	}
	for _, n := range afterFirst {
		if n != 1 {
			t.Fatalf("replay counts after first write = %v, want all 1", afterFirst)
		}
	}
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "withheld" || got.DispatchReason != "PolicyNoLongerEligible" {
		t.Fatalf("second move = %+v, want withheld PolicyNoLongerEligible", got)
	}
	l := NewLedger()
	if _, err := f.d.LoadLedger(ctx, l); err != nil {
		t.Fatal(err)
	}
	if got := l.BeneficiaryMoves(testNow); got["waiting/g1/engine/0@source-b"] != 0 || got["waiting/g1/engine/0@source-zone"] != 1 || f.cl.patches != 1 {
		t.Fatalf("moves per beneficiary %v, patches=%d; want only the first gang's first domain", got, f.cl.patches)
	}
}

// TestAPrunedSuccessStillEndsAFailuresHoldoff: a domain move of prod/a failed
// four hours ago, and an evacuation of prod/a succeeded two hours ago, which
// ends the holdoff. Pruning the journal does not bring the holdoff back.
func TestAPrunedSuccessStillEndsAFailuresHoldoff(t *testing.T) {
	f := newDomainCase(t)
	failed := journalMove(t, "prod/a", "source", policy.ReasonDomainFragmentation, false, testNow.Add(-4*time.Hour))
	succeeded := journalMove(t, "prod/a", "source", policy.ReasonNodeUnhealthy, true, testNow.Add(-2*time.Hour))
	held := func() bool {
		l := NewLedger()
		if _, err := f.d.LoadLedger(context.Background(), l); err != nil {
			t.Fatal(err)
		}
		return l.RecentMoveFailed(failed.Workload, failed.WorkloadUID, testNow)
	}
	saveEntryFor(t, f.cl.Client, failed, "gang@domain")
	if !held() {
		t.Fatal("failed move did not hold workload off before success")
	}
	saveJournalEntries(t, f.cl.Client, succeeded)
	if held() {
		t.Fatal("the later success did not end the holdoff")
	}
	cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, dispatchHistoryTTL, testNow)
	j.syncRecords(testNow)
	if slices.ContainsFunc(j.Entries, func(e dispatchEntry) bool { return e.UUID == succeeded.UUID }) {
		t.Fatalf("succeeded entry %s was not pruned from %+v", succeeded.UUID, j.Entries)
	}
	if err := saveDispatchJournal(context.Background(), f.cl.Client, cm, j); err != nil {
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
	f := newDomainCase(t, "b", "c")
	f.runPlanAt(t, 0, f.moves[0])
	id := onlyJournalEntry(t, f.cl.Client).UUID
	f.runPlanAt(t, 3*time.Minute)
	if got := decisionFor(t, f.runPlanAt(t, 25*time.Hour, f.moves[1]), "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("domain move of prod/b: %+v, want submitted, which prunes the journal", got)
	}
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[2], policy.ReasonNodeUnhealthy)
	f.leader = &Arbiter{Ledger: NewLedger()}
	got := decisionFor(t, f.runPlanAt(t, 25*time.Hour+time.Minute, evacuation), "prod/c")
	if got.DispatchStatus != "submitted" {
		t.Fatalf("health evacuation of prod/c: %+v, want submitted", got)
	}
	if _, ok := requestsOn(t, f.cl.Client, "a")[id]; !ok {
		t.Fatal("the domain request is no longer on prod/a")
	}
	if rec := loadedJournal(t, f.cl.Client).records.Requests[id]; !rec.Domain {
		t.Fatalf("record %+v, want the request kept as a domain move", rec)
	}
}

// TestTheNextReplaySeesTheCountsOfThisPass: with two moves planned for one
// beneficiary, the second move's replay sees the first move's count and drops
// the second move.
func TestTheNextReplaySeesTheCountsOfThisPass(t *testing.T) {
	f := newDomainCase(t, "b")
	if f.moves[0].Beneficiary == "" || f.moves[1].Beneficiary != f.moves[0].Beneficiary {
		t.Fatalf("beneficiaries %q and %q, want one gang", f.moves[0].Beneficiary, f.moves[1].Beneficiary)
	}
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		if s.BeneficiaryMoves[f.moves[0].Beneficiary] >= 1 {
			return nil
		}
		return f.moves
	}}
	f.d.Policies = []policy.Policy{p}
	_, ds := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	if got := decisionFor(t, ds, "prod/b"); got.DispatchReason != "PolicyNoLongerEligible" || f.cl.patches != 1 {
		t.Fatalf("second move: %+v patches=%d, want withheld PolicyNoLongerEligible after the first request", got, f.cl.patches)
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
	f := newDomainCase(t, "b")
	f.cl.failAttemptWrite()
	f.runPlanAt(t, 0, f.moves[0])
	f.cl.clearFaults()
	first := onlyJournalEntry(t, f.cl.Client)
	if first.Phase != dispatchPrepared || first.LastAttempt != nil || f.cl.patches != 0 {
		t.Fatalf("fixture: entry %+v patches=%d, want prepared and unwritten", first, f.cl.patches)
	}
	f.leader = &Arbiter{Ledger: NewLedger()}
	ds := f.runPlanAt(t, dispatchAbandonTimeout, f.moves...)
	gotB := decisionFor(t, ds, "prod/b")
	if gotB.DispatchStatus != dispatchSubmitted || gotB.RequestUUID == "" {
		t.Fatalf("other move: %+v, want submitted with UUID", gotB)
	}
	gotA := decisionFor(t, ds, "prod/a")
	if gotA.DispatchStatus != dispatchSubmitted || gotA.RequestUUID == "" || gotA.RequestUUID == first.UUID {
		t.Fatalf("move planned again: %+v, want submitted under a new UUID (not %s)", gotA, first.UUID)
	}
	entries := loadedJournal(t, f.cl.Client).Entries
	byUUID := map[string]dispatchEntry{}
	for _, e := range entries {
		byUUID[e.UUID] = e
	}
	if len(entries) != 2 || byUUID[gotA.RequestUUID].Phase != dispatchSubmitted || byUUID[gotB.RequestUUID].Phase != dispatchSubmitted {
		t.Fatalf("journal = %+v, want submitted %s and %s", entries, gotA.RequestUUID, gotB.RequestUUID)
	}
	if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, map[string]string{gotA.RequestUUID: byUUID[gotA.RequestUUID].Payload}) {
		t.Fatalf("prod/a requests = %v, want only %s", reqs, gotA.RequestUUID)
	}
	if reqs := requestsOn(t, f.cl.Client, "b"); !maps.Equal(reqs, map[string]string{gotB.RequestUUID: byUUID[gotB.RequestUUID].Payload}) {
		t.Fatalf("prod/b requests = %v, want only %s", reqs, gotB.RequestUUID)
	}
}

// TestEveryEvaluationOfAPassSeesTheMovesPerBeneficiary: a gang was served by
// a domain move an hour ago. The decision pass and both policy replays of the
// next move's preflight see that move.
func TestEveryEvaluationOfAPassSeesTheMovesPerBeneficiary(t *testing.T) {
	f := newDomainCase(t, "b")
	served := journalMove(t, "prod/x", "n1", policy.ReasonDomainFragmentation, true, testNow.Add(-time.Hour))
	saveEntryFor(t, f.cl.Client, served, f.moves[0].Beneficiary)
	var seen []int
	p := replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		seen = append(seen, s.BeneficiaryMoves[f.moves[0].Beneficiary])
		return f.moves[1:]
	}}
	loop, _, _ := newTestLoop(t, f.observe(t), p)
	if _, err := loop.Store.Update([]byte(schedulingProfilesYAML + "mode: execute\n")); err != nil {
		t.Fatal(err)
	}
	loop.Dispatcher, loop.Now = f.d, f.d.Now
	f.d.Policies = []policy.Policy{p}
	loop.RunOnce(context.Background())
	if want := []int{1, 1, 1}; !slices.Equal(seen, want) || f.cl.patches != 1 {
		t.Fatalf("decision, first and final replay saw %v moves, patches=%d; want %v and the move requested", seen, f.cl.patches, want)
	}
}

// TestALostSubmissionCheckpointStillChargesTheGang: when the first request is
// written but its post-write journal update fails, the batch stops with
// SubmissionJournalUncertain and the prepared attempt still charges the gang.
func TestALostSubmissionCheckpointStillChargesTheGang(t *testing.T) {
	f := newDomainCase(t, "b")
	gang := f.moves[0].Beneficiary
	f.cl.failSubmissionCheckpoint()
	f.d.Policies = []policy.Policy{replanPolicy{eval: func(s *snapshot.ClusterSnapshot) []policy.Candidate {
		if s.BeneficiaryMoves[gang] >= 1 {
			return nil
		}
		return f.moves
	}}}
	_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	first := onlyJournalEntry(t, f.cl.Client)
	if first.Phase != dispatchPrepared || first.LastAttempt == nil {
		t.Fatalf("first entry = %+v, want prepared with an attempt", first)
	}
	if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, map[string]string{first.UUID: first.Payload}) {
		t.Fatalf("requests on prod/a = %v, want stored %s", reqs, first.UUID)
	}
	j := loadedJournal(t, f.cl.Client)
	requireWithheld(t, decisionFor(t, decisions, "prod/b"), "SubmissionJournalUncertain")
	if f.cl.patches != 1 || len(beneficiaryRequests(j)[gang]) != 1 {
		t.Fatalf("%d writes, charges %v; want one write, charged to the gang", f.cl.patches, beneficiaryRequests(j))
	}
}

// TestAWriteTheJournalDoesNotHoldStopsTheBatch: with two moves for separate
// gangs, a failed post-write journal update on the first leaves it prepared and
// withholds the second SubmissionJournalUncertain.
func TestAWriteTheJournalDoesNotHoldStopsTheBatch(t *testing.T) {
	f := newDomainCase(t, "b")
	f.moves[1].Beneficiary = "waiting/other-gang/engine/0@source-zone"
	addBeneficiaryGang(t, f.cl.Client, "waiting", "other-gang")
	f.d.Policies = []policy.Policy{&stubPolicy{out: f.moves}}
	f.cl.failSubmissionCheckpoint()
	_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	first := onlyJournalEntry(t, f.cl.Client)
	if first.Phase != dispatchPrepared || first.LastAttempt == nil {
		t.Fatalf("first entry = %+v, want prepared with an attempt", first)
	}
	if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, map[string]string{first.UUID: first.Payload}) {
		t.Fatalf("requests on prod/a = %v, want stored %s", reqs, first.UUID)
	}
	if second := decisionFor(t, decisions, "prod/b"); f.cl.patches != 1 || second.DispatchReason != "SubmissionJournalUncertain" {
		t.Fatalf("%d writes, second move %+v; want one write and the second withheld SubmissionJournalUncertain", f.cl.patches, second)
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
			f := newDomainCase(t, "b")
			f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1
			f.moves[1].Beneficiary = "waiting/other/engine/0@source-zone"
			addBeneficiaryGang(t, f.cl.Client, "waiting", "other")
			f.cl.failBeforeApply = true
			f.runPlanAt(t, 0, f.moves[0])
			f.cl.failBeforeApply = false
			prepared := onlyJournalEntry(t, f.cl.Client)
			if prepared.Phase != dispatchPrepared || prepared.LastAttempt == nil || len(requestsOn(t, f.cl.Client, "a")) != 0 {
				t.Fatalf("fixture: entry %+v, requests %v, want prepared with an attempt and no request", prepared, requestsOn(t, f.cl.Client, "a"))
			}
			if lost {
				f.cl.failRetryCheckpoint()
			}
			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 5*time.Minute, f.moves[0])
			f.cl.clearFaults()
			e := onlyJournalEntry(t, f.cl.Client)
			if e.UUID != prepared.UUID || !maps.Equal(requestsOn(t, f.cl.Client, "a"), map[string]string{e.UUID: e.Payload}) || !e.LastAttempt.Equal(f.now) || (e.Phase == dispatchPrepared) != lost {
				t.Fatalf("fixture: entry %+v, want retry %s stored (lost=%t)", e, prepared.UUID, lost)
			}
			var ir v1beta1.InferenceReplica
			getObject(t, f.cl.Client, "prod", "a-engine", &ir)
			done := metav1.NewTime(testNow.Add(6 * time.Minute))
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, SourceInstance: e.Instance, FromNode: e.FromNode, Trigger: v1beta1.MigrationTriggerManual,
				Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow.Add(5*time.Minute + time.Second)), CompletedAt: &done}}
			updateObject(t, f.cl.Client, &ir)
			removeRequest(t, f.cl.Client, "a", e.UUID)
			var owner v1beta1.InferenceService
			getObject(t, f.cl.Client, "prod", "a", &owner)
			getObject(t, f.cl.Client, "prod", "a-engine", &ir)
			for _, obj := range []client.Object{&owner, &ir} {
				if err := f.cl.Client.Delete(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 16*time.Minute)
			got := decisionFor(t, f.runPlanAt(t, 61*time.Minute, f.moves[1]), "prod/b")
			fresh := NewLedger()
			if _, err := f.d.LoadLedger(ctx, fresh); err != nil {
				t.Fatal(err)
			}
			n := fresh.BeneficiaryMoves(testNow.Add(24*time.Hour + time.Minute))[f.moves[0].Beneficiary]
			requireRejectedOrWithheld(t, got, RejectHourlyCap)
			if f.cl.patches != 2 || n != 1 {
				t.Fatalf("patches=%d, gang count a day after the first write %d; want no new write and the gang still counted", f.cl.patches, n)
			}
		})
	}
}

package engine

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// beneficiaryRequest is a request for beneficiary, made age before now and
// in phase.
type beneficiaryRequest struct {
	beneficiary, phase string
	age                time.Duration
}

// beneficiaryJournal is a journal of the requests, settled at now. An
// abandoned request has left the journal and kept only its record.
func beneficiaryJournal(now time.Time, requests ...beneficiaryRequest) *dispatchJournal {
	j := &dispatchJournal{Version: "v1", records: newDispatchRecords()}
	for _, r := range requests {
		e := validDispatchEntry()
		e.UUID, e.Phase, e.CreatedAt = uuid.NewString(), r.phase, now.Add(-r.age)
		if r.phase == dispatchCompleted || r.phase == dispatchFailed {
			done := e.CreatedAt.Add(time.Minute)
			e.CompletedAt = &done
		}
		j.records.Requests[e.UUID] = requestRecord{Domain: true, Beneficiary: r.beneficiary}
		if r.phase != dispatchAbandoned {
			j.Entries = append(j.Entries, e)
		}
	}
	j.syncRecords(now)
	return j
}

// saveEntryFor journals e as a request for beneficiary.
func saveEntryFor(t *testing.T, cl client.Client, e dispatchEntry, beneficiary string) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.Entries = append(j.Entries, e)
	j.records.Requests[e.UUID] = requestRecord{Domain: payloadIsDomain(e), Beneficiary: beneficiary}
	j.syncRecords(testNow)
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

func TestBeneficiaryMovesCountTheStoredRequestsOfTheLastDay(t *testing.T) {
	gang, otherDomain := "prod/svc/engine/3@rack-7", "prod/svc/engine/3@rack-8"
	j := beneficiaryJournal(testNow,
		beneficiaryRequest{gang, dispatchSubmitted, time.Minute},
		beneficiaryRequest{gang, dispatchAcknowledged, time.Hour},
		beneficiaryRequest{gang, dispatchStalled, 3 * time.Hour},
		beneficiaryRequest{gang, dispatchFailed, 2 * time.Hour},
		beneficiaryRequest{gang, dispatchCompleted, 23 * time.Hour},
		beneficiaryRequest{gang, dispatchCompleted, beneficiaryMoveWindow},
		beneficiaryRequest{gang, dispatchPrepared, time.Minute},
		beneficiaryRequest{gang, dispatchAbandoned, 20 * time.Minute},
		beneficiaryRequest{otherDomain, dispatchCompleted, time.Hour},
		beneficiaryRequest{"", dispatchCompleted, time.Hour},
	)
	l := NewLedger()
	l.load(j, testNow)
	for _, tc := range []struct {
		at   time.Time
		want map[string]int
	}{
		{testNow, map[string]int{gang: 5, otherDomain: 1}},
		{testNow.Add(time.Hour), map[string]int{gang: 4, otherDomain: 1}},
		{testNow.Add(beneficiaryMoveWindow), map[string]int{}},
	} {
		if got := l.BeneficiaryMoves(tc.at); !maps.Equal(got, tc.want) {
			t.Errorf("BeneficiaryMoves(now%+v) = %v, want %v", tc.at.Sub(testNow), got, tc.want)
		}
	}
}

// beneficiaryProbe records the BeneficiaryMoves of the snapshot it evaluates.
type beneficiaryProbe struct{ seen map[string]int }

func (p *beneficiaryProbe) Name() string { return "beneficiary-probe" }
func (p *beneficiaryProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	p.seen = s.BeneficiaryMoves
	return nil
}

// TestBeneficiaryMovesSurviveALeaderChangeAndExpireAfterADay requests a
// domain move for a gang, then runs a new leader's decision passes. Its
// policies see the move counted from the journal, after the move completed
// and outlived the journal's history, until a day after the request.
func TestBeneficiaryMovesSurviveALeaderChangeAndExpireAfterADay(t *testing.T) {
	r := newAbandonRig(t)
	r.move.Beneficiary = "prod/gang/engine/0@source-zone"
	r.pass(r.move)
	requested := r.only()
	if requested.Phase != dispatchSubmitted || r.journal().records.Requests[requested.UUID].Beneficiary != r.move.Beneficiary {
		t.Fatalf("entry = %+v, want the submitted request of the beneficiary", requested)
	}

	probe := &beneficiaryProbe{}
	leader, _, _ := newTestLoop(t, nil, probe)
	leader.Dispatcher, leader.Now = r.d, func() time.Time { return r.now }
	seen := func() map[string]int {
		t.Helper()
		observed, err := r.d.freshObservation(context.Background(), r.cfg)
		if err != nil {
			t.Fatal(err)
		}
		leader.Snapshots.(*stubSource).snap = observed
		leader.RunOnce(context.Background())
		return probe.seen
	}
	want := map[string]int{r.move.Beneficiary: 1}
	if got := seen(); !maps.Equal(got, want) {
		t.Fatalf("a new leader's policies saw %v, want %v", got, want)
	}

	r.now = testNow.Add(time.Minute)
	r.consume(requested.UUID)
	r.record(requested.UUID, v1beta1.MigrationPhaseCompleted)
	r.pass()
	r.now = testNow.Add(2 * time.Hour)
	if ds := r.pass(r.evacuation); decisionOf(t, ds, "nodehealth").DispatchStatus != "submitted" {
		t.Fatalf("decisions = %+v, want the evacuation submitted, which prunes the journal", ds)
	}
	if got := seen(); !maps.Equal(got, want) {
		t.Fatalf("after the journal's history passed, policies saw %v, want %v", got, want)
	}

	r.now = testNow.Add(beneficiaryMoveWindow)
	if got := seen(); len(got) != 0 {
		t.Fatalf("a day after the request, policies saw %v, want no moves", got)
	}
}

// TestPruningKeepsTheMovesPerBeneficiary prunes a journal of 66 domain moves
// of the last seven hours, all completed and past the journal's history. The
// counts a new leader reads stay the same.
func TestPruningKeepsTheMovesPerBeneficiary(t *testing.T) {
	var requests []beneficiaryRequest
	for i := range 66 {
		requests = append(requests, beneficiaryRequest{fmt.Sprintf("prod/g%d/engine/0@d", i%3), dispatchCompleted, 7*time.Hour - time.Duration(i)*4*time.Minute})
	}
	j := beneficiaryJournal(testNow, requests...)
	pruneDispatchHistory(j, dispatchHistoryTTL, testNow)
	j.syncRecords(testNow)
	if len(j.Entries) != 0 {
		t.Fatalf("kept %d entries, want 0", len(j.Entries))
	}
	l := NewLedger()
	l.load(j, testNow)
	want := map[string]int{
		"prod/g0/engine/0@d": 22,
		"prod/g1/engine/0@d": 22,
		"prod/g2/engine/0@d": 22,
	}
	if got := l.BeneficiaryMoves(testNow); !maps.Equal(got, want) {
		t.Fatalf("after pruning: %v, want %v", got, want)
	}
}

// TestExecuteCountsARequestFirstSeenWrittenInItsPass leaves a written request
// whose journal update was lost. Its recorded attempt counts it already,
// and the pass that sees its annotation keeps that one count.
func TestExecuteCountsARequestFirstSeenWrittenInItsPass(t *testing.T) {
	r := newAbandonRig(t)
	r.move.Beneficiary = "prod/gang/engine/0@source-zone"
	r.cl.failSubmissionCheckpoint()
	r.pass(r.move)
	r.cl.clearFaults()
	first := r.only()
	if first.Phase != dispatchPrepared || first.LastAttempt == nil || len(r.requests()) != 1 {
		t.Fatalf("entry = %+v, requests %v: want a prepared attempted entry whose request was written", first, r.requests())
	}
	ledger := NewLedger()
	want := map[string]int{r.move.Beneficiary: 1}
	if _, err := r.d.LoadLedger(context.Background(), ledger); err != nil || !maps.Equal(ledger.BeneficiaryMoves(r.now), want) {
		t.Fatalf("before the pass: moves %v, err %v; want the attempt counted", ledger.BeneficiaryMoves(r.now), err)
	}
	r.arbiter = &Arbiter{Ledger: ledger}
	r.now = testNow.Add(time.Minute)
	r.pass()
	if after := r.only(); after.UUID != first.UUID || after.Phase != dispatchSubmitted {
		t.Fatalf("after the pass: entry = %+v, want submitted %s", after, first.UUID)
	}
	if got := ledger.BeneficiaryMoves(r.now); !maps.Equal(got, want) {
		t.Fatalf("after the pass: moves %v, want %v", got, want)
	}
}

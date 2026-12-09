package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// journalOutcome is a terminal entry an earlier leader journaled for an
// unrelated workload.
func journalOutcome(t *testing.T, success bool, completed time.Time) dispatchEntry {
	t.Helper()
	e, err := newDispatchEntry(cand("prod/earlier", "earlier-source", "earlier-target"), "earlier-owner", "earlier-engine", "earlier-ir", "fingerprint", completed.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase, e.CompletedAt = dispatchFailed, &completed
	if success {
		e.Phase = dispatchCompleted
	}
	return e
}

func appendJournal(t *testing.T, cl client.Client, entries ...dispatchEntry) {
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

// finishLiveMove journals a submitted request for the fixture's source and
// publishes its terminal status at `at`, so the next pass reconciles exactly
// one new outcome.
func finishLiveMove(t *testing.T, d *Dispatcher, cl client.Client, success bool, at time.Time) {
	t.Helper()
	e, err := newDispatchEntry(cand("prod/a", "source", "target"), "isvc-uid", "a-engine", "ir-uid", "fingerprint", at.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	appendJournal(t, cl, e)
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	phase := v1beta1.MigrationPhaseFailed
	if success {
		phase = v1beta1.MigrationPhaseCompleted
	}
	done := metav1.NewTime(at)
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(at.Add(-9 * time.Minute)), Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	d.Now = func() time.Time { return at }
}

func TestDispatcherNewLeaderKeepsJournaledSuccessesInBreakerWindow(t *testing.T) {
	// Failed, failed, failed, completed trips an empty window. A new leader
	// used to start with one; the successes journaled before it keep the
	// breaker closed.
	for _, journaled := range []int{0, 7} {
		t.Run(fmt.Sprintf("%d-journaled-successes", journaled), func(t *testing.T) {
			d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
			for i := range journaled {
				appendJournal(t, cl.Client, journalOutcome(t, true, testNow.Add(-4*time.Hour+time.Duration(i)*10*time.Minute)))
			}
			leader := &Arbiter{Ledger: NewLedger()}
			for i, success := range []bool{false, false, false, true} {
				finishLiveMove(t, d, cl.Client, success, testNow.Add(time.Duration(i+1)*20*time.Minute))
				d.Execute(context.Background(), snap, nil, cfg, leader)
			}
			if got, want := leader.Ledger.BreakerOpen(d.now()), journaled == 0; got != want {
				t.Fatalf("breaker open = %t, want %t with %d journaled successes", got, want, journaled)
			}
		})
	}
}

func TestDispatcherNewLeaderCountsJournaledFailures(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	for i, success := range []bool{true, true, true, true, true, true, true, false, false, false} {
		appendJournal(t, cl.Client, journalOutcome(t, success, testNow.Add(-3*time.Hour+time.Duration(i)*10*time.Minute)))
	}
	leader := &Arbiter{Ledger: NewLedger()}
	// Seven successes and three failures hold the breaker closed; it trips
	// once failures are the majority of the last ten, not of a fresh window.
	for i, wantOpen := range []bool{false, false, true} {
		finishLiveMove(t, d, cl.Client, false, testNow.Add(time.Duration(i+1)*20*time.Minute))
		d.Execute(context.Background(), snap, nil, cfg, leader)
		if got := leader.Ledger.BreakerOpen(d.now()); got != wantOpen {
			t.Fatalf("after live failure %d: breaker open = %t, want %t", i+1, got, wantOpen)
		}
	}
}

func TestDispatcherNewLeaderRestoresJournaledTrip(t *testing.T) {
	for _, mode := range []string{config.ModeExecute, config.ModeRecommendOnly} {
		t.Run(mode, func(t *testing.T) {
			d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
			cfg.Mode = mode
			for i, success := range []bool{true, false, false, false} {
				appendJournal(t, cl.Client, journalOutcome(t, success, testNow.Add(-50*time.Minute+time.Duration(i)*5*time.Minute)))
			}
			leader := &Arbiter{Ledger: NewLedger()}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus == "submitted" || cl.patches != 0 {
				t.Fatalf("new leader dispatched through a journaled trip: %+v patches=%d", got, cl.patches)
			}
			// The trip ends a pause after the outcome that caused it, not a
			// full pause after the restart.
			resume := testNow.Add(-35*time.Minute + breakerPause)
			if until := leader.Ledger.BreakerOpenUntil(); !until.Equal(resume) {
				t.Fatalf("breaker open until %s, want %s", until, resume)
			}
			if !leader.Ledger.BreakerOpen(resume.Add(-time.Nanosecond)) || leader.Ledger.BreakerOpen(resume) {
				t.Fatal("restored breaker must hold until exactly the original resume time")
			}
		})
	}
}

func TestDispatcherNewLeaderLetsStaleJournaledTripExpire(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	for i, success := range []bool{true, false, false, false} {
		appendJournal(t, cl.Client, journalOutcome(t, success, testNow.Add(-3*time.Hour+time.Duration(i)*5*time.Minute)))
	}
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if leader.Ledger.BreakerOpen(testNow) {
		t.Fatalf("a trip older than the pause must not reopen the breaker: open until %s", leader.Ledger.BreakerOpenUntil())
	}
	// The replayed trip cleared the window, as the original did, so the
	// failures that caused it cannot re-trip the breaker.
	if len(leader.Ledger.outcomes) != 0 {
		t.Fatalf("window after a replayed trip = %v, want empty", leader.Ledger.outcomes)
	}
}

func TestDispatcherReplaysJournalInCompletionOrder(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	stalled, err := newDispatchEntry(cand("prod/other", "other-source", "other-target"), "other-owner", "other-engine", "other-ir", "fingerprint", testNow.Add(-2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	stalled.Phase, stalled.Reason = dispatchStalled, "AcknowledgementTimeout"
	// Journal order is not completion order: replayed in journal order the
	// trip would end 30 minutes from now; in completion order it ends at the
	// success's completion plus the pause.
	appendJournal(t, cl.Client,
		journalOutcome(t, true, testNow.Add(-10*time.Minute)),
		stalled,
		journalOutcome(t, false, testNow.Add(-40*time.Minute)),
		journalOutcome(t, false, testNow.Add(-35*time.Minute)),
		journalOutcome(t, false, testNow.Add(-30*time.Minute)),
	)
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if until, want := leader.Ledger.BreakerOpenUntil(), testNow.Add(-10*time.Minute+breakerPause); !until.Equal(want) {
		t.Fatalf("breaker open until %s, want %s", until, want)
	}
	if len(leader.Ledger.outcomes) != 0 {
		t.Fatalf("unresolved entry entered the window: %v", leader.Ledger.outcomes)
	}
}

func TestDispatcherCountsEachJournaledOutcomeOnce(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	for i := range 3 {
		appendJournal(t, cl.Client, journalOutcome(t, true, testNow.Add(-time.Duration(30-i)*time.Minute)))
	}
	finishLiveMove(t, d, cl.Client, true, testNow.Add(time.Minute))
	leader := &Arbiter{Ledger: NewLedger()}
	window := func(pass string, want int) {
		t.Helper()
		if got := len(leader.Ledger.outcomes); got != want {
			t.Fatalf("%s: window holds %d outcomes, want %d", pass, got, want)
		}
	}
	// The write that would make the live outcome terminal fails: only the
	// journal's three earlier outcomes count.
	cl.failJournalAt = cl.journalWrites + 1
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window("failed reconciliation write", 3)
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window("reconciled live outcome", 4)
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window("unchanged journal", 4)
	// The replay runs once per leader: a terminal entry another writer adds
	// later is not replayed again.
	appendJournal(t, cl.Client, journalOutcome(t, false, testNow.Add(time.Minute)))
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window("journal changed behind the leader", 4)
}

func TestDispatcherReplaysJournalOnFirstLoadablePass(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	appendJournal(t, cl.Client, journalOutcome(t, true, testNow.Add(-20*time.Minute)), journalOutcome(t, true, testNow.Add(-10*time.Minute)))
	var cm corev1.ConfigMap
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "ome", Name: dispatchStateName}, &cm); err != nil {
		t.Fatal(err)
	}
	valid := cm.Data[dispatchStateKey]
	cm.Data[dispatchStateKey] = "{}"
	if err := cl.Client.Update(context.Background(), &cm); err != nil {
		t.Fatal(err)
	}
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 0 {
		t.Fatalf("outcomes recorded without a loadable journal: %v", leader.Ledger.outcomes)
	}
	cm.Data[dispatchStateKey] = valid
	if err := cl.Client.Update(context.Background(), &cm); err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 2 {
		t.Fatalf("journal not replayed once it loaded: %v", leader.Ledger.outcomes)
	}
}

func TestDispatcherKeepsBreakerHistoryForTheNextLeader(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	for i := range 7 {
		appendJournal(t, cl.Client, journalOutcome(t, true, testNow.Add(-4*time.Hour+time.Duration(i)*10*time.Minute)))
	}
	// A new dispatch prunes the journal; outcomes beyond the horizon that
	// the breaker window still holds must survive it.
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	if len(next.Ledger.outcomes) != 7 {
		t.Fatalf("next leader replayed %d outcomes, want 7", len(next.Ledger.outcomes))
	}
}

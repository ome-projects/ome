package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// lostJournalReply applies the first journal update it sees and loses its
// reply.
type lostJournalReply struct {
	client.Client
	lost bool
}

func (c *lostJournalReply) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	if cm, ok := o.(*corev1.ConfigMap); !ok || cm.Name != dispatchStateName || c.lost {
		return c.Client.Update(ctx, o, opts...)
	}
	c.lost = true
	if err := c.Client.Update(ctx, o, opts...); err != nil {
		return err
	}
	return errors.New("reply lost")
}

// TestALostReplyStillOpensTheCommittedBreaker: the write that records a
// fourth failed domain move commits the domain breaker's trip, and its reply
// is lost. The same leader does not submit another domain move through the
// breaker the journal holds open.
func TestALostReplyStillOpensTheCommittedBreaker(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	now := testNow
	d.Now = func() time.Time { return now }
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if err := saveDispatchJournalWithBreakers(context.Background(), cl.Client, cm, j, breakerState{}, breakerState{outcomes: []bool{false, false, false}}); err != nil {
		t.Fatal(err)
	}
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	removeRequest(t, cl.Client, "a", onlyJournalEntry(t, cl.Client).UUID)
	d.Client = &lostJournalReply{Client: cl}
	clockedPass(t, d, cfg, a, &now, 2*time.Minute)
	d.Client = cl
	if checkpoint, valid := checkpointedBreaker(journalConfigMap(t, cl.Client), domainBreakerAnnotation); !valid || !checkpoint.til.Equal(now.Add(breakerPause)) {
		t.Fatalf("checkpoint %+v, want the committed trip", checkpoint)
	}
	got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 9*time.Minute, moves[1]), "prod/b")
	if got.Reason != RejectCircuitBreakerOpen || cl.patches != 1 {
		t.Fatalf("second domain move: %+v patches=%d, want it rejected %s", got, cl.patches, RejectCircuitBreakerOpen)
	}
}

// patchThen runs then after each owner patch that applies, before its reply.
// With lost set the patch does not apply and its reply is an error.
type patchThen struct {
	client.Client
	then func()
	lost bool
}

func (c patchThen) Patch(ctx context.Context, o client.Object, p client.Patch, opts ...client.PatchOption) error {
	if c.lost {
		c.then()
		return errors.New("reply lost")
	}
	err := c.Client.Patch(ctx, o, p, opts...)
	if err == nil {
		c.then()
	}
	return err
}

// TestALatePatchReplyKeepsAnotherLeadersOutcome: while one leader waits for
// its owner patch's reply, another leader records the request failed. The
// late reply does not move the entry back, and the failure counts once.
func TestALatePatchReplyKeepsAnotherLeadersOutcome(t *testing.T) {
	d, cl, snap, moves, cfg, a := domainMovesFixture(t)
	other := *d
	other.Client = cl
	other.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	next := &Arbiter{Ledger: NewLedger()}
	ctx := context.Background()
	d.Client = patchThen{Client: cl, then: func() {
		id := onlyJournalEntry(t, cl.Client).UUID
		recordStatus(t, cl.Client, id, v1beta1.MigrationPhaseFailed, other.now())
		removeRequest(t, cl.Client, "a", id)
		other.Execute(ctx, snap, nil, cfg, next)
	}}
	d.Execute(ctx, snap, moves, cfg, a)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchFailed {
		t.Fatalf("entry after the late reply = %+v, want the other leader's failure kept", e)
	}
	other.Execute(ctx, snap, nil, cfg, next)
	if e, outcomes := onlyJournalEntry(t, cl.Client), fmt.Sprint(next.Ledger.domainBreaker.outcomes); e.Phase != dispatchFailed || outcomes != "[false]" || cl.patches != 1 {
		t.Fatalf("entry %+v, outcomes %s, patches=%d; want one failure, counted once", e, outcomes, cl.patches)
	}
}

// TestALatePatchReplyKeepsANewerAttempt: while one leader waits for its owner
// patch's reply, which is lost, another leader journals a newer attempt of
// the same request. The late reply does not move the attempt back, which
// would bring the entry's abandonment forward.
func TestALatePatchReplyKeepsANewerAttempt(t *testing.T) {
	d, cl, snap, moves, cfg, a := domainMovesFixture(t)
	ctx := context.Background()
	newer := testNow.Add(time.Minute)
	d.Client = patchThen{Client: cl, lost: true, then: func() {
		cm, j, err := loadDispatchJournal(ctx, cl.Client, "ome")
		if err != nil {
			t.Fatal(err)
		}
		j.Entries[0].LastAttempt = &newer
		if err := saveDispatchJournal(ctx, cl.Client, cm, j); err != nil {
			t.Fatal(err)
		}
	}}
	d.Execute(ctx, snap, moves, cfg, a)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchPrepared || e.LastAttempt == nil || !e.LastAttempt.Equal(newer) {
		t.Fatalf("entry after the late reply = %+v, want the newer attempt kept", e)
	}
}

// afterJournalWrite runs after, once, when its first write of the journal
// ConfigMap succeeds.
type afterJournalWrite struct {
	client.Client
	after func()
	done  bool
}

func (c *afterJournalWrite) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	err := c.Client.Update(ctx, o, opts...)
	if cm, ok := o.(*corev1.ConfigMap); ok && err == nil && !c.done && cm.Name == dispatchStateName {
		c.done = true
		c.after()
	}
	return err
}

// TestAStaleLeaderSendsNoRequestAnotherLeaderEnded: leader A journals a
// request and pauses before it reloads the journal. Leader B takes the
// request over, and the API server's admission refuses it for good. When A
// resumes it finds the request ended and sends nothing.
func TestAStaleLeaderSendsNoRequestAnotherLeaderEnded(t *testing.T) {
	ctx := context.Background()
	d, cl, snap, moves, cfg, a := domainMovesFixture(t)
	stale := testNow
	d.Now = func() time.Time { return stale }
	winner := *d
	winner.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	refusal := &refusingAdmission{Client: cl}
	winner.Client = refusal
	d.Client = &afterJournalWrite{Client: cl, after: func() {
		if e := onlyJournalEntry(t, cl.Client); e.LastAttempt != nil {
			t.Fatalf("fixture: %+v, want an intent never attempted", e)
		}
		winner.Execute(ctx, snap, moves, cfg, &Arbiter{Ledger: NewLedger()})
		if e := onlyJournalEntry(t, cl.Client); refusal.refusals != 1 || e.Phase != dispatchFailed || e.Reason != reasonRequestRefused {
			t.Fatalf("fixture: %+v after %d refusals, want leader B's refusal recorded", e, refusal.refusals)
		}
		stale = testNow.Add(17 * time.Second)
	}}
	d.Execute(ctx, snap, moves, cfg, a)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchFailed || e.Reason != reasonRequestRefused || cl.patches != 0 || len(requestsOn(t, cl.Client, "a")) != 0 {
		t.Fatalf("entry %+v after leader A resumed, %d writes of A; want the refusal kept and no request sent", e, cl.patches)
	}
}

// TestAStaleLeaderLeavesAnotherLeadersAttemptAlone: as above, but leader B's
// write of the request fails before it applies, so the request stays prepared
// with B's attempt. Leader A, resuming, does not write it again on its own
// older checks; the next pass settles it.
func TestAStaleLeaderLeavesAnotherLeadersAttemptAlone(t *testing.T) {
	ctx := context.Background()
	d, cl, snap, moves, cfg, a := domainMovesFixture(t)
	stale := testNow
	d.Now = func() time.Time { return stale }
	winner := *d
	winner.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	winner.Client = cl
	d.Client = &afterJournalWrite{Client: cl, after: func() {
		cl.failBeforeApply = true
		winner.Execute(ctx, snap, moves, cfg, &Arbiter{Ledger: NewLedger()})
		cl.failBeforeApply = false
		if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchPrepared || e.LastAttempt == nil {
			t.Fatalf("fixture: %+v, want leader B's uncertain attempt", e)
		}
		stale = testNow.Add(17 * time.Second)
	}}
	d.Execute(ctx, snap, moves, cfg, a)
	e := onlyJournalEntry(t, cl.Client)
	if !e.LastAttempt.Equal(testNow.Add(16*time.Second)) || len(requestsOn(t, cl.Client, "a")) != 0 {
		t.Fatalf("entry %+v, requests %v after leader A resumed; want leader B's attempt kept and nothing written", e, requestsOn(t, cl.Client, "a"))
	}
}

// TestAnEntryAnotherLeaderRemovedIsReportedAsItsMove: after this leader
// journals its request, another leader removes the entry before the write.
// Nothing is sent, and the move is reported EntryChanged under its own
// workload, with no row for an unnamed candidate.
func TestAnEntryAnotherLeaderRemovedIsReportedAsItsMove(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	removed := false
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName && !removed {
			cm, j, err := loadDispatchJournal(ctx, c, "ome")
			if err == nil && len(j.Entries) == 1 && j.Entries[0].LastAttempt == nil {
				removed, j.Entries = true, []dispatchEntry{}
				if err := saveDispatchJournal(ctx, c, cm, j); err != nil {
					return err
				}
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	now := testNow
	d.Now = func() time.Time { return now }
	decisions := clockedPass(t, d, cfg, a, &now, 0, moves[0])
	if got := decisionFor(t, decisions, "prod/a"); !removed || got.DispatchReason != "EntryChanged" || cl.patches != 0 {
		t.Fatalf("removed=%t, move %+v, %d writes; want it reported EntryChanged and nothing sent", removed, got, cl.patches)
	}
	for _, dec := range decisions {
		if dec.Candidate.Workload.Name == "" {
			t.Fatalf("row for an unnamed candidate: %+v", dec)
		}
	}
}

package engine

import (
	"context"
	"errors"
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
	f := newDomainCase(t, "b")
	cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if err := saveDispatchJournalWithBreakers(context.Background(), f.cl.Client, cm, j, breakerState{}, breakerState{outcomes: []bool{false, false, false}}); err != nil {
		t.Fatal(err)
	}
	f.runPlanAt(t, 0, f.moves[0])
	removeRequest(t, f.cl.Client, "a", onlyJournalEntry(t, f.cl.Client).UUID)
	lost := &lostJournalReply{Client: f.cl}
	f.d.Client = lost
	f.runPlanAt(t, 2*time.Minute)
	f.d.Client = f.cl
	if !lost.lost {
		t.Fatal("journal reply was not lost")
	}
	if checkpoint, valid := checkpointedBreaker(journalConfigMap(t, f.cl.Client), domainBreakerAnnotation); !valid || !checkpoint.til.Equal(f.now.Add(breakerPause)) {
		t.Fatalf("checkpoint %+v, want the committed trip", checkpoint)
	}
	got := decisionFor(t, f.runPlanAt(t, 9*time.Minute, f.moves[1]), "prod/b")
	if got.Reason != RejectCircuitBreakerOpen || f.cl.patches != 1 {
		t.Fatalf("second domain move: %+v patches=%d, want it rejected %s", got, f.cl.patches, RejectCircuitBreakerOpen)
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
	f := newDomainCase(t)
	snap := f.observe(t)
	other := *f.d
	other.Client = f.cl
	other.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	next := &Arbiter{Ledger: NewLedger()}
	ctx := context.Background()
	f.d.Client = patchThen{Client: f.cl, then: func() {
		id := onlyJournalEntry(t, f.cl.Client).UUID
		recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseFailed, other.now())
		removeRequest(t, f.cl.Client, "a", id)
		other.Execute(ctx, snap, nil, f.cfg, next)
	}}
	f.d.Execute(ctx, snap, f.moves, f.cfg, f.leader)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed {
		t.Fatalf("entry after the late reply = %+v, want the other leader's failure kept", e)
	}
	other.Execute(ctx, snap, nil, f.cfg, next)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed {
		t.Fatalf("entry = %+v, want failed", e)
	}
	assertBreakerOutcomes(t, next.Ledger, []bool{false}, nil)
	if f.cl.patches != 1 {
		t.Fatalf("patches = %d, want 1", f.cl.patches)
	}
}

// TestALatePatchReplyKeepsANewerAttempt: while one leader waits for its owner
// patch's reply, which is lost, another leader journals a newer attempt of
// the same request. The late reply does not move the attempt back, which
// would bring the entry's abandonment forward.
func TestALatePatchReplyKeepsANewerAttempt(t *testing.T) {
	f := newDomainCase(t)
	ctx := context.Background()
	newer := testNow.Add(time.Minute)
	f.d.Client = patchThen{Client: f.cl, lost: true, then: func() {
		cm, j, err := loadDispatchJournal(ctx, f.cl.Client, "ome")
		if err != nil {
			t.Fatal(err)
		}
		j.Entries[0].LastAttempt = &newer
		if err := saveDispatchJournal(ctx, f.cl.Client, cm, j); err != nil {
			t.Fatal(err)
		}
	}}
	f.d.Execute(ctx, f.observe(t), f.moves, f.cfg, f.leader)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared || e.LastAttempt == nil || !e.LastAttempt.Equal(newer) {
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
	f := newDomainCase(t)
	snap := f.observe(t)
	winner := *f.d
	winner.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	refusal := &refusingAdmission{Client: f.cl}
	winner.Client = refusal
	f.d.Client = &afterJournalWrite{Client: f.cl, after: func() {
		if e := onlyJournalEntry(t, f.cl.Client); e.LastAttempt != nil {
			t.Fatalf("fixture: %+v, want an intent never attempted", e)
		}
		winner.Execute(ctx, snap, f.moves, f.cfg, &Arbiter{Ledger: NewLedger()})
		if e := onlyJournalEntry(t, f.cl.Client); refusal.refusals != 1 || e.Phase != dispatchFailed || e.Reason != reasonRequestRefused {
			t.Fatalf("fixture: %+v after %d refusals, want leader B's refusal recorded", e, refusal.refusals)
		}
		f.now = testNow.Add(17 * time.Second)
	}}
	f.d.Execute(ctx, snap, f.moves, f.cfg, f.leader)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed || e.Reason != reasonRequestRefused || f.cl.patches != 0 || len(requestsOn(t, f.cl.Client, "a")) != 0 {
		t.Fatalf("entry %+v after leader A resumed, %d writes of A; want the refusal kept and no request sent", e, f.cl.patches)
	}
}

// TestAStaleLeaderLeavesAnotherLeadersAttemptAlone: as above, but leader B's
// write of the request fails before it applies, so the request stays prepared
// with B's attempt. Leader A, resuming, does not write it again on its own
// older checks; the next pass settles it.
func TestAStaleLeaderLeavesAnotherLeadersAttemptAlone(t *testing.T) {
	ctx := context.Background()
	f := newDomainCase(t)
	snap := f.observe(t)
	winner := *f.d
	winner.Now = func() time.Time { return testNow.Add(16 * time.Second) }
	winner.Client = f.cl
	f.d.Client = &afterJournalWrite{Client: f.cl, after: func() {
		f.cl.failBeforeApply = true
		winner.Execute(ctx, snap, f.moves, f.cfg, &Arbiter{Ledger: NewLedger()})
		f.cl.failBeforeApply = false
		if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared || e.LastAttempt == nil {
			t.Fatalf("fixture: %+v, want leader B's uncertain attempt", e)
		}
		f.now = testNow.Add(17 * time.Second)
	}}
	f.d.Execute(ctx, snap, f.moves, f.cfg, f.leader)
	e := onlyJournalEntry(t, f.cl.Client)
	if !e.LastAttempt.Equal(testNow.Add(16*time.Second)) || len(requestsOn(t, f.cl.Client, "a")) != 0 {
		t.Fatalf("entry %+v, requests %v after leader A resumed; want leader B's attempt kept and nothing written", e, requestsOn(t, f.cl.Client, "a"))
	}
}

// TestAnEntryAnotherLeaderRemovedIsReportedAsItsMove: after this leader
// journals its request, another leader removes the entry before the write.
// Nothing is sent, and the move is reported EntryChanged under its own
// workload, with no row for an unnamed candidate.
func TestAnEntryAnotherLeaderRemovedIsReportedAsItsMove(t *testing.T) {
	f := newDomainCase(t)
	removed := false
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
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
	decisions := f.runPlanAt(t, 0, f.moves[0])
	if got := decisionFor(t, decisions, "prod/a"); !removed || got.DispatchReason != "EntryChanged" || f.cl.patches != 0 {
		t.Fatalf("removed=%t, move %+v, %d writes; want it reported EntryChanged and nothing sent", removed, got, f.cl.patches)
	}
	for _, dec := range decisions {
		if dec.Candidate.Workload.Name == "" {
			t.Fatalf("row for an unnamed candidate: %+v", dec)
		}
	}
}

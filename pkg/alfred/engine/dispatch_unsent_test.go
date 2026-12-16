package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/alfred/policy"
)

// TestARequestNeverSentAndNoLongerPlannedIsDropped: a domain move of prod/a
// was journaled and never written, and the policy no longer plans it. The
// next pass drops it and requests the move of prod/b. A request whose write
// was attempted may still land: it holds the lane until it is abandoned.
func TestARequestNeverSentAndNoLongerPlannedIsDropped(t *testing.T) {
	for _, attempted := range []bool{false, true} {
		t.Run(fmt.Sprintf("attempted=%t", attempted), func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			now := testNow
			d.Now = func() time.Time { return now }
			if attempted {
				cl.failBeforeApply = true
			} else {
				cl.failJournalAt = cl.journalWrites + 2
			}
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			cl.failBeforeApply, cl.failJournalAt = false, 0
			prepared := onlyJournalEntry(t, cl.Client)
			if prepared.Phase != dispatchPrepared || (prepared.LastAttempt != nil) != attempted {
				t.Fatalf("fixture: %+v", prepared)
			}
			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, time.Minute, moves[1]), "prod/b")
			j := loadedJournal(t, cl.Client)
			if attempted {
				if got.DispatchStatus == "submitted" || len(j.Entries) != 1 {
					t.Fatalf("move of prod/b beside an attempted request: %+v, journal %+v; want it withheld", got, j.Entries)
				}
				return
			}
			if got.DispatchStatus != "submitted" || len(j.Entries) != 1 || j.Entries[0].UUID == prepared.UUID {
				t.Fatalf("move of prod/b: %+v, journal %+v; want the unsent request dropped and prod/b submitted", got, j.Entries)
			}
			if rec := j.records.Requests[prepared.UUID]; rec.Left == nil || rec.Stored != nil {
				t.Fatalf("record %+v, want the dropped request kept as never stored", rec)
			}
		})
	}
}

// TestAVersion2RequestIsNeverWrittenUnderAPIV1: a version 2 request with only
// a placement timeout was journaled, and Alfred restarts with migration API
// v1 while the policy plans the same move without the timeout. The request is
// never written: dropped when it was never attempted, withheld otherwise.
func TestAVersion2RequestIsNeverWrittenUnderAPIV1(t *testing.T) {
	for _, attempted := range []bool{false, true} {
		t.Run(fmt.Sprintf("attempted=%t", attempted), func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, false)
			c.RequiredTarget = nil
			d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
			d.Simulator = feasibleSimulator(nil)
			if attempted {
				cl.failBeforeApply = true
			} else {
				cl.failJournalAt = cl.journalWrites + 2
			}
			d.Execute(t.Context(), snap, []policy.Candidate{c}, cfg, a)
			cl.failBeforeApply, cl.failJournalAt = false, 0
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchPrepared || !strings.Contains(e.Payload, `"schemaVersion":"v2"`) {
				t.Fatalf("fixture: %+v, want a prepared version 2 request", e)
			}
			patches := cl.patches
			plain := c
			plain.PlacementTimeout = 0
			d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{plain}}}
			d.Options.APIVersion = "v1"
			snap.OMENativeExecutor.WireVersion = "v1"
			_, ds := d.Execute(t.Context(), snap, nil, cfg, &Arbiter{Ledger: NewLedger()})
			if cl.patches != patches || len(requestsOn(t, cl.Client, "a")) != 0 {
				t.Fatalf("patches %d -> %d, requests %v; want no version 2 request written", patches, cl.patches, requestsOn(t, cl.Client, "a"))
			}
			got := decisionFor(t, ds, "prod/a")
			if got.DispatchReason != RejectMigrationAPIVersion {
				t.Fatalf("request: %+v, want reported %s", got, RejectMigrationAPIVersion)
			}
			if entries := loadedJournal(t, cl.Client).Entries; (len(entries) == 0) == attempted {
				t.Fatalf("journal %+v: want the request dropped only when it was never attempted", entries)
			}
		})
	}
}

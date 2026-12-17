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
			f := newDomainCase(t, "b")
			if attempted {
				f.cl.failBeforeApply = true
			} else {
				f.cl.failAttemptWrite()
			}
			f.runPlanAt(t, 0, f.moves[0])
			f.cl.clearFaults()
			prepared := onlyJournalEntry(t, f.cl.Client)
			if prepared.Phase != dispatchPrepared || (prepared.LastAttempt != nil) != attempted {
				t.Fatalf("fixture: %+v", prepared)
			}
			ds := f.runPlanAt(t, time.Minute, f.moves[1])
			got := decisionFor(t, ds, "prod/b")
			j := loadedJournal(t, f.cl.Client)
			if attempted {
				retry := decisionFor(t, ds, "prod/a")
				if retry.RequestUUID != prepared.UUID {
					t.Fatalf("retry UUID = %q, want %q", retry.RequestUUID, prepared.UUID)
				}
				requireWithheld(t, retry, "PolicyNoLongerEligible")
				requireWithheld(t, got, "PolicyNoLongerEligible")
				if len(j.Entries) != 1 || j.Entries[0].UUID != prepared.UUID || f.cl.patches != 1 {
					t.Fatalf("journal %+v, patches=%d; want only %s retained and no new write", j.Entries, f.cl.patches, prepared.UUID)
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
				cl.failAttemptWrite()
			}
			d.Execute(t.Context(), snap, []policy.Candidate{c}, cfg, a)
			cl.clearFaults()
			prepared := onlyJournalEntry(t, cl.Client)
			if prepared.Phase != dispatchPrepared || (prepared.LastAttempt != nil) != attempted || !strings.Contains(prepared.Payload, `"schemaVersion":"v2"`) {
				t.Fatalf("fixture: %+v, want a prepared version 2 request (attempted=%t)", prepared, attempted)
			}
			if reqs := requestsOn(t, cl.Client, "a"); len(reqs) != 0 {
				t.Fatalf("fixture: requests %v, want none", reqs)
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
			if got.RequestUUID != prepared.UUID || got.DispatchReason != RejectMigrationAPIVersion {
				t.Fatalf("request: %+v, want UUID %s and reason %s", got, prepared.UUID, RejectMigrationAPIVersion)
			}
			entries := loadedJournal(t, cl.Client).Entries
			if attempted {
				if len(entries) != 1 || entries[0].UUID != prepared.UUID {
					t.Fatalf("journal %+v, want %s retained", entries, prepared.UUID)
				}
			} else if len(entries) != 0 {
				t.Fatalf("journal %+v, want unsent request dropped", entries)
			}
		})
	}
}

package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// requestsOn lists the migration request UUIDs on prod/<name>.
func requestsOn(t *testing.T, cl client.Client, name string) map[string]string {
	t.Helper()
	var owner v1beta1.InferenceService
	getObject(t, cl, "prod", name, &owner)
	out := map[string]string{}
	for k, v := range owner.Annotations {
		if id, ok := strings.CutPrefix(k, migrationRequestPrefix); ok {
			out[id] = v
		}
	}
	return out
}

// TestAReplacedReplicaKeepsALiveRequestCharged: OME accepts a domain move on
// a replacement of the replica it was written for, with the journal's record
// of the write saved or lost. The request still counts under a cap of one,
// and is tracked on the replacement.
func TestAReplacedReplicaKeepsALiveRequestCharged(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("write record lost=%t", lost), func(t *testing.T) {
			f := newDomainCase(t, "b")
			f.cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			if lost {
				f.cl.failSubmissionCheckpoint()
			}
			f.runPlanAt(t, 0, f.moves[0])
			f.cl.clearFaults()
			first := onlyJournalEntry(t, f.cl.Client)
			wantPhase := dispatchSubmitted
			if lost {
				wantPhase = dispatchPrepared
			}
			if first.Phase != wantPhase || first.LastAttempt == nil {
				t.Fatalf("fixture: entry = %+v, want phase %s with LastAttempt", first, wantPhase)
			}
			if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, map[string]string{first.UUID: first.Payload}) {
				t.Fatalf("fixture: requests = %v, want %s stored", reqs, first.UUID)
			}
			id := first.UUID
			replaceReplica(t, f.cl.Client, "replacement-replica", true)
			recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseAccepted, f.now)
			removeRequest(t, f.cl.Client, "a", id)

			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 10*time.Minute)
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchAcknowledged {
				t.Fatalf("entry = %+v, want it acknowledged on the replacement", e)
			}
			got := decisionFor(t, f.runPlanAt(t, 16*time.Minute, f.moves[1]), "prod/b")
			requireRejectedOrWithheld(t, got, RejectInFlightCap)
			if f.cl.patches != 1 {
				t.Fatalf("patches = %d, want 1", f.cl.patches)
			}
		})
	}
}

// TestAPendingRequestHoldsItsWorkloadOnALaggingCache: an evacuation's request
// is still on prod/a, unanswered past the acknowledgement timeout, and the
// cache has not seen it. A domain move of the same Instance is not requested:
// the lossless read before the write sees the pending request.
func TestAPendingRequestHoldsItsWorkloadOnALaggingCache(t *testing.T) {
	ctx := context.Background()
	f := newDomainCase(t)
	f.d.CacheReader = frozenCache(t, f.cl.Client)
	f.cfg.PerNodeCooldownMinutes, f.cfg.PerWorkloadCooldownMinutes = 1, 1
	f.d.Simulator = feasibleSimulator(nil)
	f.runPlanAt(t, 0, evacuationOf(f.moves[0], policy.ReasonNodeMaintenance))
	first := onlyJournalEntry(t, f.cl.Client)
	f.runPlanAt(t, 2*time.Minute)
	f.now = testNow.Add(3*time.Minute + time.Second)
	cached, err := f.d.unsimulatedObservation(ctx, f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(cached.Workloads[first.Workload].ActiveMigrations) != 0 {
		t.Fatal("the cache sees the pending request")
	}
	f.d.Policies = []policy.Policy{&stubPolicy{out: f.moves}}
	_, ds := f.d.Execute(ctx, cached, f.moves, f.cfg, &Arbiter{Ledger: NewLedger()})
	if got := decisionFor(t, ds, "prod/a"); got.DispatchStatus == "submitted" || got.DispatchReason != "WorkloadBusy" || len(requestsOn(t, f.cl.Client, "a")) != 1 {
		t.Fatalf("domain move: %+v, requests %v; want it withheld WorkloadBusy beside the pending one", got, requestsOn(t, f.cl.Client, "a"))
	}
}

// deferredPatch loses the response of an owner patch and keeps the patch, for
// the test to deliver later.
type deferredPatch struct {
	client.Client
	obj   client.Object
	patch client.Patch
}

func (c *deferredPatch) Patch(_ context.Context, o client.Object, p client.Patch, _ ...client.PatchOption) error {
	c.obj, c.patch = o.DeepCopyObject().(client.Object), p
	return errors.New("connection lost")
}

// TestALateWriteOfAnAbandonedRequestHoldsItsWorkload: a write whose response
// was lost lands after its entry was abandoned. Its request holds its
// workload, so a move planned again is not requested beside it.
func TestALateWriteOfAnAbandonedRequestHoldsItsWorkload(t *testing.T) {
	ctx := context.Background()
	f := newDomainCase(t)
	f.d.CacheReader = frozenCache(t, f.cl.Client)
	pending := &deferredPatch{Client: f.cl}
	f.d.Client = pending
	f.runPlanAt(t, 0, f.moves[0])
	abandoned := onlyJournalEntry(t, f.cl.Client)
	f.d.Client = f.cl
	f.leader = &Arbiter{Ledger: NewLedger()}
	f.runPlanAt(t, 10*time.Minute)
	if j := loadedJournal(t, f.cl.Client); len(j.Entries) != 0 {
		t.Fatalf("journal %+v, want the entry abandoned", j.Entries)
	}
	if err := f.cl.Client.Patch(ctx, pending.obj, pending.patch); err != nil {
		t.Fatalf("late write: %v", err)
	}
	f.now = f.now.Add(time.Second)
	cached, err := f.d.unsimulatedObservation(ctx, f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.d.Policies = []policy.Policy{&stubPolicy{out: f.moves}}
	_, ds := f.d.Execute(ctx, cached, f.moves, f.cfg, &Arbiter{Ledger: NewLedger()})
	requireWithheld(t, decisionFor(t, ds, "prod/a"), RejectWorkloadBusy)
	want := map[string]string{abandoned.UUID: abandoned.Payload}
	if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, want) {
		t.Fatalf("requests = %v, want %v", reqs, want)
	}
	if j := loadedJournal(t, f.cl.Client); len(j.Entries) != 0 {
		t.Fatalf("journal = %+v, want no new entry", j.Entries)
	}
}

func loadedJournal(t *testing.T, cl client.Client) *dispatchJournal {
	t.Helper()
	_, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	return j
}

package engine

import (
	"context"
	"errors"
	"fmt"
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
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: name}, &owner); err != nil {
		t.Fatal(err)
	}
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			now := testNow
			d.Now = func() time.Time { return now }
			if lost {
				cl.failJournalAt = 3
			}
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			cl.failJournalAt = 0
			id := onlyJournalEntry(t, cl.Client).UUID
			ctx := context.Background()
			var ir v1beta1.InferenceReplica
			if err := cl.Client.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			if err := cl.Client.Delete(ctx, &ir); err != nil {
				t.Fatal(err)
			}
			ir.UID, ir.ResourceVersion = "replacement-replica", ""
			if err := cl.Client.Create(ctx, &ir); err != nil {
				t.Fatal(err)
			}
			recordStatus(t, cl.Client, id, v1beta1.MigrationPhaseAccepted, now)
			removeRequest(t, cl.Client, "a", id)

			a = &Arbiter{Ledger: NewLedger()}
			clockedPass(t, d, cfg, a, &now, 10*time.Minute)
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchAcknowledged {
				t.Fatalf("entry = %+v, want it acknowledged on the replacement", e)
			}
			if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 16*time.Minute, moves[1]), "prod/b"); got.DispatchStatus == "submitted" || cl.patches != 1 {
				t.Fatalf("other workload: %+v patches=%d, want it withheld under a cap of one", got, cl.patches)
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
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	d.CacheReader = frozenCache(t, cl.Client)
	cfg.PerNodeCooldownMinutes, cfg.PerWorkloadCooldownMinutes = 1, 1
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, evacuations(d, moves)[0])
	first := onlyJournalEntry(t, cl.Client)
	clockedPass(t, d, cfg, a, &now, 2*time.Minute)
	now = testNow.Add(3*time.Minute + time.Second)
	cached, err := d.unsimulatedObservation(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(cached.Workloads[first.Workload].ActiveMigrations) != 0 {
		t.Fatal("the cache sees the pending request")
	}
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	_, ds := d.Execute(ctx, cached, moves, cfg, &Arbiter{Ledger: NewLedger()})
	if got := decisionFor(t, ds, "prod/a"); got.DispatchStatus == "submitted" || got.DispatchReason != "WorkloadBusy" || len(requestsOn(t, cl.Client, "a")) != 1 {
		t.Fatalf("domain move: %+v, requests %v; want it withheld WorkloadBusy beside the pending one", got, requestsOn(t, cl.Client, "a"))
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
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	d.CacheReader = frozenCache(t, cl.Client)
	now := testNow
	d.Now = func() time.Time { return now }
	pending := &deferredPatch{Client: cl}
	d.Client = pending
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	d.Client = cl
	clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, 10*time.Minute)
	if j := loadedJournal(t, cl.Client); len(j.Entries) != 0 {
		t.Fatalf("journal %+v, want the entry abandoned", j.Entries)
	}
	if err := cl.Client.Patch(ctx, pending.obj, pending.patch); err != nil {
		t.Fatalf("late write: %v", err)
	}
	now = now.Add(time.Second)
	cached, err := d.unsimulatedObservation(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	_, ds := d.Execute(ctx, cached, moves, cfg, &Arbiter{Ledger: NewLedger()})
	if got := decisionFor(t, ds, "prod/a"); got.DispatchStatus == "submitted" || len(requestsOn(t, cl.Client, "a")) != 1 {
		t.Fatalf("move planned again: %+v, requests %v; want no second request", got, requestsOn(t, cl.Client, "a"))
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

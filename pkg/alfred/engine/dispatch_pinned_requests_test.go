package engine

import (
	"context"
	"reflect"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestAPinnedRequestClaimsItsRoomUntilItEnds: a domain move for a two-node
// Instance claims two nodes on its required target in both the live ledger and
// a fresh ledger loaded from the journal, and releases the claim once the
// completed settle window elapses. An unwritten entry claims nothing.
func TestAPinnedRequestClaimsItsRoomUntilItEnds(t *testing.T) {
	f := newDomainCase(t)
	f.moves[0].Nodes = 2
	want := map[string]snapshot.PinnedRequest{}
	claims := func() map[string]snapshot.PinnedRequest {
		fresh := NewLedger()
		if _, err := f.d.LoadLedger(context.Background(), fresh); err != nil {
			t.Fatal(err)
		}
		return fresh.PinnedRequests()
	}

	f.cl.failAttemptWrite()
	f.runPlanAt(t, 0, f.moves[0])
	f.cl.clearFaults()
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared || e.LastAttempt != nil || len(claims()) != 0 {
		t.Fatalf("entry %+v never written claims %v, want prepared and no claims", e, claims())
	}
	f.runPlanAt(t, time.Minute, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	want[e.UUID] = snapshot.PinnedRequest{Workload: e.Workload, Component: v1beta1.EngineComponent, Instance: 0,
		Target: snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}, Nodes: 2}
	if got := claims(); e.Phase != dispatchSubmitted || !reflect.DeepEqual(got, want) {
		t.Fatalf("written request %+v claims %v, want %v", e, got, want)
	}
	recordStatus(t, f.cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	removeRequest(t, f.cl.Client, "a", e.UUID)
	f.runPlanAt(t, 2*time.Minute)
	if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchAcknowledged {
		t.Fatalf("entry = %+v, want acknowledged", got)
	}
	reloaded, leader := claims(), f.leader.Ledger.PinnedRequests()
	if !reflect.DeepEqual(reloaded, want) || !reflect.DeepEqual(leader, want) {
		t.Fatalf("acknowledged request claims %v (leader %v), want %v", reloaded, leader, want)
	}
	recordStatus(t, f.cl.Client, e.UUID, v1beta1.MigrationPhaseCompleted, testNow.Add(3*time.Minute))
	f.runPlanAt(t, 4*time.Minute)
	if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchCompleted {
		t.Fatalf("entry = %+v, want completed", got)
	}
	reloaded, leader = claims(), f.leader.Ledger.PinnedRequests()
	if !reflect.DeepEqual(reloaded, want) || !reflect.DeepEqual(leader, want) {
		t.Fatalf("request just read completed claims %v (leader %v), want %v", reloaded, leader, want)
	}
	f.runPlanAt(t, 5*time.Minute)
	if got, leader := claims(), f.leader.Ledger.PinnedRequests(); len(got) != 0 || len(leader) != 0 {
		t.Fatalf("request completed a minute ago claims %v (leader %v), want nothing", got, leader)
	}
}

// TestAFailedPinnedRequestLeavesAtOnce: a written domain move fails; its
// replacement is gone, so the pass that reads the failure drops its claim.
func TestAFailedPinnedRequestLeavesAtOnce(t *testing.T) {
	f := newDomainCase(t)
	f.runPlanAt(t, 0, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	recordStatus(t, f.cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	removeRequest(t, f.cl.Client, "a", e.UUID)
	f.runPlanAt(t, time.Minute)
	if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchAcknowledged {
		t.Fatalf("before failure: entry = %+v, want acknowledged", got)
	}
	if _, pinned := f.leader.Ledger.PinnedRequests()[e.UUID]; !pinned {
		t.Fatalf("before failure: pins = %v, want %s pinned", f.leader.Ledger.PinnedRequests(), e.UUID)
	}
	recordStatus(t, f.cl.Client, e.UUID, v1beta1.MigrationPhaseFailed, testNow.Add(2*time.Minute))
	f.runPlanAt(t, 2*time.Minute+time.Second)
	if pins := f.leader.Ledger.PinnedRequests(); onlyJournalEntry(t, f.cl.Client).Phase != dispatchFailed || len(pins) != 0 {
		t.Fatalf("entry %+v, pins %v; want the failed request unpinned at once", onlyJournalEntry(t, f.cl.Client), pins)
	}
}

// TestAFourNodeMoveAsksWithThreeHintsAndClaimsFour: a domain move whose
// replacement takes four nodes carries the three hints the request allows,
// and claims four nodes of its required target.
func TestAFourNodeMoveAsksWithThreeHintsAndClaimsFour(t *testing.T) {
	f := newDomainCase(t)
	f.moves[0].Nodes, f.moves[0].HintTargetNodes = 4, []string{"target", "target-2", "target-3"}
	f.runPlanAt(t, 0, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	req, err := requestForEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	if pin := f.leader.Ledger.PinnedRequests()[e.UUID]; len(req.HintTargetNodes) != 3 || pin.Nodes != 4 {
		t.Fatalf("request hints %v, claim %+v; want three hints and four nodes", req.HintTargetNodes, pin)
	}
}

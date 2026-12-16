package engine

import (
	"context"
	"maps"
	"reflect"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestAPinnedRequestClaimsItsRoomUntilItEnds: a domain move whose
// replacement takes two nodes is requested with one hint. Once written, it
// claims two nodes of its required target in the snapshots of the decision
// pass and of the replays, also for a new leader that reads only the
// journal; the count survives in the records. A request journaled and never
// written claims nothing, nor does one a minute after it completed.
func TestAPinnedRequestClaimsItsRoomUntilItEnds(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	moves[0].Nodes = 2
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	now := testNow
	d.Now = func() time.Time { return now }
	want := map[string]snapshot.PinnedRequest{}
	claims := func() map[string]snapshot.PinnedRequest {
		fresh := NewLedger()
		if _, err := d.LoadLedger(context.Background(), fresh); err != nil {
			t.Fatal(err)
		}
		return fresh.PinnedRequests()
	}

	cl.failJournalAt = cl.journalWrites + 2
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	cl.failJournalAt = 0
	if e := onlyJournalEntry(t, cl.Client); e.LastAttempt != nil || len(claims()) != 0 {
		t.Fatalf("entry %+v never written claims %v, want nothing", e, claims())
	}
	clockedPass(t, d, cfg, a, &now, time.Minute, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	want[e.UUID] = snapshot.PinnedRequest{Workload: e.Workload, Component: v1beta1.EngineComponent, Instance: 0,
		Target: snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}, Nodes: 2}
	if got := claims(); e.Phase != dispatchSubmitted || !reflect.DeepEqual(got, want) {
		t.Fatalf("written request %+v claims %v, want %v", e, got, want)
	}
	recordStatus(t, cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, now)
	removeRequest(t, cl.Client, "a", e.UUID)
	clockedPass(t, d, cfg, a, &now, 2*time.Minute)
	if !reflect.DeepEqual(claims(), want) || !maps.EqualFunc(a.Ledger.PinnedRequests(), want, func(x, y snapshot.PinnedRequest) bool { return reflect.DeepEqual(x, y) }) {
		t.Fatalf("acknowledged request claims %v (leader %v), want %v", claims(), a.Ledger.PinnedRequests(), want)
	}
	recordStatus(t, cl.Client, e.UUID, v1beta1.MigrationPhaseCompleted, testNow.Add(3*time.Minute))
	if clockedPass(t, d, cfg, a, &now, 4*time.Minute); !reflect.DeepEqual(claims(), want) {
		t.Fatalf("request just read completed claims %v, want %v until its replacement's pods are seen", claims(), want)
	}
	if clockedPass(t, d, cfg, a, &now, 5*time.Minute); len(claims()) != 0 || len(a.Ledger.PinnedRequests()) != 0 {
		t.Fatalf("request completed a minute ago claims %v, want nothing", claims())
	}
}

// TestAFailedPinnedRequestLeavesAtOnce: a written domain move fails; its
// replacement is gone, so the pass that reads the failure drops its claim.
func TestAFailedPinnedRequestLeavesAtOnce(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	recordStatus(t, cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, now)
	removeRequest(t, cl.Client, "a", e.UUID)
	clockedPass(t, d, cfg, a, &now, time.Minute)
	recordStatus(t, cl.Client, e.UUID, v1beta1.MigrationPhaseFailed, testNow.Add(2*time.Minute))
	clockedPass(t, d, cfg, a, &now, 2*time.Minute+time.Second)
	if pins := a.Ledger.PinnedRequests(); onlyJournalEntry(t, cl.Client).Phase != dispatchFailed || len(pins) != 0 {
		t.Fatalf("entry %+v, pins %v; want the failed request unpinned at once", onlyJournalEntry(t, cl.Client), pins)
	}
}

// TestAFourNodeMoveAsksWithThreeHintsAndClaimsFour: a domain move whose
// replacement takes four nodes carries the three hints the request allows,
// and claims four nodes of its required target.
func TestAFourNodeMoveAsksWithThreeHintsAndClaimsFour(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	moves[0].Nodes, moves[0].HintTargetNodes = 4, []string{"target", "target-2", "target-3"}
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	req, err := requestForEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	if pin := a.Ledger.PinnedRequests()[e.UUID]; len(req.HintTargetNodes) != 3 || pin.Nodes != 4 {
		t.Fatalf("request hints %v, claim %+v; want three hints and four nodes", req.HintTargetNodes, pin)
	}
}

package placement

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// choose asks for a domain for a group that names no owner, topology key or
// nodes, and answers with the domain alone.
func choose(p *DomainAssignments, group string, free topology.FreeByDomain, size int) (string, bool) {
	domain, _, ok := p.Choose(Gang{Group: group}, free, nil, size)
	return domain, ok
}

// assignedDomain is the domain the group holds, or "" and false.
func assignedDomain(p *DomainAssignments, group string) (string, bool) {
	domain, _, _, ok := p.GetOwned(group)
	return domain.Name, ok
}

// place drains one reservation of the group's current commitment.
func place(p *DomainAssignments, group string) {
	if _, id, _, ok := p.GetOwned(group); ok {
		p.Place(group, id)
	}
}

// release drops the group's current commitment and reports whether it held one.
func release(p *DomainAssignments, group string) bool {
	_, id, _, ok := p.GetOwned(group)
	return ok && p.Release(group, id, nil)
}

// TestChooseAssignsThenFollows is the core assignment contract: the first pod of a
// placement group chooses a domain via best-fit; every later call for the same
// group returns that assigned domain regardless of current free counts — the
// group is committed. This is what makes per-pod scheduling a group decision.
func TestChooseAssignsThenFollows(t *testing.T) {
	p := New()
	d, ok := choose(p, "svc", topology.FreeByDomain{"a": 18, "b": 6, "c": 4}, 4)
	if !ok || d != "c" { // fullest that fits
		t.Fatalf("first Choose = %q,%v want c,true", d, ok)
	}
	// A later member follows the assignment even though c isn't even offered now.
	d2, ok := choose(p, "svc", topology.FreeByDomain{"a": 18}, 4)
	if !ok || d2 != "c" {
		t.Fatalf("follow Choose = %q,%v want c,true (assigned)", d2, ok)
	}
}

// TestChooseNoFitLeavesNoAssignment: when nothing fits and the group isn't assigned yet, no
// domain is returned and no assignment is recorded (the gang waits, unassigned).
func TestChooseNoFitLeavesNoAssignment(t *testing.T) {
	p := New()
	if d, ok := choose(p, "svc", topology.FreeByDomain{"a": 2}, 4); ok || d != "" {
		t.Fatalf("no-fit Choose = %q,%v want \"\",false", d, ok)
	}
	if _, assigned := assignedDomain(p, "svc"); assigned {
		t.Fatal("group must not be assigned when nothing fit")
	}
}

// TestSetRebuildsAssignmentOnFailover: Set seeds an assignment without best-fit — used on leader
// failover to rebuild "group -> domain" from where bound pods already sit.
func TestSetRebuildsAssignmentOnFailover(t *testing.T) {
	p := New()
	p.Set(Gang{Group: "svc"}, "b", 0, nil)
	// Would best-fit to "a", but the rebuilt assignment wins.
	if d, ok := choose(p, "svc", topology.FreeByDomain{"a": 18}, 4); !ok || d != "b" {
		t.Fatalf("Choose after Set = %q,%v want b,true", d, ok)
	}
}

// TestReleaseAllowsRechoose: Release drops the assignment (gang completed, or timed out
// and unwound), so the next Choose re-runs best-fit and may pick differently.
func TestReleaseAllowsRechoose(t *testing.T) {
	p := New()
	if d, _ := choose(p, "svc", topology.FreeByDomain{"a": 8, "b": 4}, 4); d != "b" {
		t.Fatalf("initial Choose = %q want b", d)
	}
	release(p, "svc")
	if _, assigned := assignedDomain(p, "svc"); assigned {
		t.Fatal("Release must forget the assignment")
	}
	if d, ok := choose(p, "svc", topology.FreeByDomain{"a": 8}, 4); !ok || d != "a" {
		t.Fatalf("re-Choose after Release = %q,%v want a,true", d, ok)
	}
}

// TestChooseReservesAgainstOtherGangs: a gang's assignment reserves its whole-node
// capacity, so a second gang best-fits over what's LEFT — it won't pile into a
// domain the first gang has already committed to but not yet filled. Without the
// reservation both gangs would pick the same fullest domain and over-commit it.
func TestChooseReservesAgainstOtherGangs(t *testing.T) {
	p := New()
	raw := topology.FreeByDomain{"d": 3, "e": 3}

	// Gang A takes d (tie d/e -> "d") and reserves 3 there.
	if d, ok := choose(p, "A", raw, 3); !ok || d != "d" {
		t.Fatalf("A Choose = %q,%v want d,true", d, ok)
	}
	// Gang B sees d as full (3 raw - 3 reserved = 0) and must pick e instead —
	// not d again, which would over-commit the domain.
	if d, ok := choose(p, "B", raw, 3); !ok || d != "e" {
		t.Fatalf("B Choose = %q,%v want e,true (d reserved by A)", d, ok)
	}
}

// TestReservationBlocksWhenNoRoomLeft: if the only fitting domain is fully
// reserved by another gang, the newcomer gets no fit and stays unassigned — it
// waits rather than over-committing.
func TestReservationBlocksWhenNoRoomLeft(t *testing.T) {
	p := New()
	raw := topology.FreeByDomain{"d": 3}
	if d, ok := choose(p, "A", raw, 3); !ok || d != "d" {
		t.Fatalf("A Choose = %q,%v want d,true", d, ok)
	}
	if d, ok := choose(p, "B", raw, 1); ok || d != "" {
		t.Fatalf("B Choose = %q,%v want \"\",false (d fully reserved)", d, ok)
	}
}

// TestPlaceDrainsReservationNoDoubleCount: as a gang's members land, Place drains
// its reservation so a later gang isn't charged twice — once by the shrinking
// reservation and once by the members now real in the (smaller) raw free.
func TestPlaceDrainsReservationNoDoubleCount(t *testing.T) {
	p := New()
	// A domain of 5, gang A of 3 takes it (reserves 3). Room for a gang of 2 too.
	if d, _ := choose(p, "A", topology.FreeByDomain{"d": 5}, 3); d != "d" {
		t.Fatalf("A Choose = %q want d", d)
	}
	// A's three members land: raw free drops to 2, reservation drains to 0.
	place(p, "A")
	place(p, "A")
	place(p, "A")
	// A new gang of 2 sees the real 2 free (2 raw - 0 reserved), not 2 - 3 = -1.
	if d, ok := choose(p, "C", topology.FreeByDomain{"d": 2}, 2); !ok || d != "d" {
		t.Fatalf("C Choose = %q,%v want d,true (reservation drained, no double count)", d, ok)
	}
}

// TestPlaceNeverGoesBelowZero: Place never drives a reservation negative, and is a
// no-op on an unassigned group.
func TestPlaceNeverGoesBelowZero(t *testing.T) {
	p := New()
	place(p, "ghost") // unassigned: no panic, no effect
	choose(p, "A", topology.FreeByDomain{"d": 1}, 1)
	place(p, "A")
	place(p, "A") // already drained; must not go negative
	// A gang of 1 sees the full 1 free (no negative reservation inflating it).
	if d, ok := choose(p, "B", topology.FreeByDomain{"d": 1}, 1); !ok || d != "d" {
		t.Fatalf("B Choose = %q,%v want d,true", d, ok)
	}
}

// TestReleaseFreesReservation: releasing a gang returns its reserved capacity, so
// a later gang can best-fit into the domain again.
func TestReleaseFreesReservation(t *testing.T) {
	p := New()
	raw := topology.FreeByDomain{"d": 3}
	choose(p, "A", raw, 3) // reserves all of d
	release(p, "A")
	if d, ok := choose(p, "B", raw, 3); !ok || d != "d" {
		t.Fatalf("B Choose after release = %q,%v want d,true", d, ok)
	}
}

// TestSetHoldsNoReservation: a failover-rebuilt assignment reflects already-bound pods
// (real occupancy in the snapshot), so it holds no reservation and doesn't shrink
// what another gang sees.
func TestSetHoldsNoReservation(t *testing.T) {
	p := New()
	p.Set(Gang{Group: "A"}, "d", 0, nil) // rebuilt: A's pods already bound in d
	// B best-fits over raw free unmodified by any A reservation.
	if d, ok := choose(p, "B", topology.FreeByDomain{"d": 3}, 3); !ok || d != "d" {
		t.Fatalf("B Choose = %q,%v want d,true (Set holds no reservation)", d, ok)
	}
}

// TestAssignedGroupFollows verifies repeat decisions for one gang. Partner gang
// identities are rejected by the plugin until a multi-gang reservation contract
// is implemented.
func TestAssignedGroupFollows(t *testing.T) {
	p := New()
	free := topology.FreeByDomain{"x": 20, "y": 8}
	d1, _ := choose(p, "svc-a", free, 8)  // prefill gang -> y (fullest that fits 8)
	d2, ok := choose(p, "svc-a", free, 4) // decode gang, same group, smaller
	if !ok || d2 != d1 {
		t.Fatalf("partner Choose = %q,%v want %q (co-located via shared group)", d2, ok, d1)
	}
}

func TestReservationsConflictOnOverlappingPhysicalNodes(t *testing.T) {
	p := New()
	if d, _, ok := p.Choose(Gang{Group: "A", TopologyKey: "fabric-a"}, topology.FreeByDomain{"a": 2}, map[string][]string{"a": {"n1", "n2"}}, 2); !ok || d != "a" {
		t.Fatalf("A Choose = %q,%v want shared,true", d, ok)
	}
	if d, _, ok := p.Choose(Gang{Group: "B", TopologyKey: "fabric-b"}, topology.FreeByDomain{"b": 2}, map[string][]string{"b": {"n1", "n2"}}, 1); ok || d != "" {
		t.Fatalf("B Choose = %q,%v want no fit; topology keys overlap the same physical nodes", d, ok)
	}
	if d, _, ok := p.Choose(Gang{Group: "C", TopologyKey: "fabric-b"}, topology.FreeByDomain{"c": 2}, map[string][]string{"c": {"n3", "n4"}}, 1); !ok || d != "c" {
		t.Fatalf("C Choose = %q,%v want c,true for disjoint physical nodes", d, ok)
	}
}

func TestReleaseRejectsStaleCommitmentOwner(t *testing.T) {
	p := New()
	_, first, ok := p.Choose(Gang{Group: "gang", TopologyKey: "fabric"}, topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"n1"}}, 1)
	if !ok {
		t.Fatal("first assignment failed")
	}
	if !p.Release("gang", first, nil) {
		t.Fatal("first owner should release its commitment")
	}
	_, second, ok := p.Choose(Gang{Group: "gang", TopologyKey: "fabric"}, topology.FreeByDomain{"b": 1}, map[string][]string{"b": {"n2"}}, 1)
	if !ok || second == first {
		t.Fatal("retry must receive a distinct ownership token")
	}
	if p.Release("gang", first, nil) {
		t.Fatal("stale owner released the retry commitment")
	}
	if domain, _, _, assigned := p.GetOwned("gang"); !assigned || domain.Name != "b" {
		t.Fatalf("retry assignment = %+v,%v, want b,true", domain, assigned)
	}
}

func TestCommitmentDoesNotMatchRecreatedOwner(t *testing.T) {
	p := New()
	_, oldToken, ok := p.Choose(Gang{Group: "team/pf", Owner: "old-uid", TopologyKey: "fabric"},
		topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"n1"}}, 1)
	if !ok {
		t.Fatal("old owner failed to take a domain")
	}
	_, _, found, ownerMatch := p.GetOwnedBy("team/pf", "new-uid")
	if !found || ownerMatch {
		t.Fatalf("GetOwnedBy recreated owner = found %v match %v, want true,false", found, ownerMatch)
	}
	if _, _, ok := p.Choose(Gang{Group: "team/pf", Owner: "new-uid", TopologyKey: "fabric"},
		topology.FreeByDomain{"b": 1}, map[string][]string{"b": {"n2"}}, 1); ok {
		t.Fatal("new owner inherited old same-name commitment")
	}
	if !p.Release("team/pf", oldToken, nil) {
		t.Fatal("old owned commitment should be releasable")
	}
}

func TestReleaseSerializesSiblingRejectionBeforeReassignment(t *testing.T) {
	p := New()
	_, token, ok := p.Choose(Gang{Group: "gang", TopologyKey: "fabric"}, topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"n1"}}, 1)
	if !ok {
		t.Fatal("initial assignment failed")
	}
	callbackStarted := make(chan struct{})
	allowCallbackReturn := make(chan struct{})
	releaseDone := make(chan struct{})
	go func() {
		p.Release("gang", token, func() {
			close(callbackStarted)
			<-allowCallbackReturn
		})
		close(releaseDone)
	}()
	<-callbackStarted

	reassignDone := make(chan struct{})
	reassignStarted := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(reassignStarted)
		p.Choose(Gang{Group: "gang", TopologyKey: "fabric"}, topology.FreeByDomain{"b": 1}, map[string][]string{"b": {"n2"}}, 1)
		close(reassignDone)
	}()
	<-reassignStarted
	select {
	case <-reassignDone:
		t.Fatal("retry assigned before old-attempt sibling rejection completed")
	case <-time.After(25 * time.Millisecond):
	}
	close(allowCallbackReturn)
	<-releaseDone
	wg.Wait()
	if domain, _, _, assigned := p.GetOwned("gang"); !assigned || domain.Name != "b" {
		t.Fatalf("retry assignment = %+v,%v, want b,true", domain, assigned)
	}
}

// TestChooseRecordsSoleFit: a commitment remembers whether the planner had a
// choice. Two free domains leave one; a single fitting domain, a second domain
// held by another forming gang, or an assignment rebuilt from bound members do not. A
// stale id reads no commitment at all.
func TestChooseRecordsSoleFit(t *testing.T) {
	nodes := map[string][]string{"a": {"a1", "a2"}, "b": {"b1", "b2"}}

	p := New()
	_, id, ok := p.Choose(Gang{Group: "team/pf", TopologyKey: "k"}, topology.FreeByDomain{"a": 2, "b": 2}, nodes, 2)
	if !ok || p.SoleFit("team/pf", id) {
		t.Fatalf("two fitting domains: ok=%v soleFit=%v, want assigned with a choice", ok, p.SoleFit("team/pf", id))
	}
	if p.SoleFit("team/pf", id+1) {
		t.Fatal("a stale id must not read the commitment's sole fit")
	}

	p = New()
	_, id, ok = p.Choose(Gang{Group: "team/pf", TopologyKey: "k"}, topology.FreeByDomain{"a": 2, "b": 1}, nodes, 2)
	if !ok || !p.SoleFit("team/pf", id) {
		t.Fatalf("one fitting domain: ok=%v soleFit=%v, want assigned without a choice", ok, p.SoleFit("team/pf", id))
	}

	p = New()
	if _, _, ok := p.Choose(Gang{Group: "team/other", TopologyKey: "k"}, topology.FreeByDomain{"b": 2}, nodes, 2); !ok {
		t.Fatal("failed to reserve b for another gang")
	}
	_, id, ok = p.Choose(Gang{Group: "team/pf", TopologyKey: "k"}, topology.FreeByDomain{"a": 2, "b": 2}, nodes, 2)
	if !ok || !p.SoleFit("team/pf", id) {
		t.Fatalf("other domain reserved: ok=%v soleFit=%v, want assigned without a choice", ok, p.SoleFit("team/pf", id))
	}

	p = New()
	id = p.Set(Gang{Group: "team/pf", TopologyKey: "k"}, "a", 1, nodes["a"])
	if !p.SoleFit("team/pf", id) {
		t.Fatal("an assignment rebuilt from bound members must report no alternative")
	}
}

func TestNodesWithLabelOnlyReservations(t *testing.T) {
	p := New()
	first := p.Set(Gang{Group: "first", TopologyKey: "rack"}, "a", 2, nil)
	second := p.Set(Gang{Group: "second", TopologyKey: "rack"}, "a", 1, nil)
	p.Set(Gang{Group: "third", TopologyKey: "rack"}, "a", 1, []string{"node-a"})
	labels := map[string]string{"rack": "a"}
	if !p.BlocksNode("new-node", labels) {
		t.Fatal("two gangs reserve nodes with this label")
	}
	p.Place("second", second)
	if !p.BlocksNode("new-node", labels) {
		t.Fatal("the first gang still reserves nodes with this label")
	}
	p.Release("first", first, nil)
	if p.BlocksNode("new-node", labels) || !p.BlocksNode("node-a", nil) {
		t.Fatal("only the named node belongs to the third gang's reservation")
	}
}

// This benchmark measures the cost of choosing a domain.

// BenchmarkChoose measures a fresh (unassigned-group) Choose while N other groups
// are already assigned. Choose subtracts every other group's reservation before
// best-fit, so cost grows with the number of assigned groups — and since this runs
// once per new gang, the whole-fleet cost is quadratic in the number of gangs.
// The sub-benchmarks exist to SEE that scaling, not to hide it.
func BenchmarkChoose(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("assigned=%d", n), func(b *testing.B) {
			p := New()
			// Spread N assigned groups across a realistic domain count.
			raw := topology.FreeByDomain{}
			const domains = 64
			for d := 0; d < domains; d++ {
				raw[fmt.Sprintf("dom-%d", d)] = 32
			}
			for i := 0; i < n; i++ {
				p.byGroup[fmt.Sprintf("bg-%d", i)] = &commitment{domain: Domain{Name: fmt.Sprintf("dom-%d", i%domains)}, remaining: 1}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// New group each iter (so it takes the O(N) scan + assignment path), then
				// Release to keep the store at N.
				g := "new"
				_, id, _ := p.Choose(Gang{Group: g}, raw, nil, 4)
				p.Release(g, id, nil)
			}
		})
	}
}

// A hold keeps room for a gang while other pods leave its domain.

func TestStandalonePodLeavesNewNodesInTheEvictionDomain(t *testing.T) {
	p := New()
	gang := Gang{Group: "team-a/group", TopologyKey: "rack"}
	id, ok := p.Hold(gang, "a", 1, []string{"original"}, time.Unix(1, 0))
	if !ok {
		t.Fatal("the gang could not reserve its domain")
	}
	labels := map[string]string{"rack": "a"}
	if !p.BlocksNode("added", labels) || p.BlocksNode("other", map[string]string{"rack": "b"}) {
		t.Fatal("only the new node in the reserved rack must wait")
	}
	if !p.Release(gang.Group, id, nil) || p.BlocksNode("added", labels) {
		t.Fatal("the new node must accept pods after the gang gives up its reservation")
	}
}

// A domain held by preemption is closed to every other gang and to its nodes
// under any topology key, exactly as a forming gang's domain is, while the
// evicted pods shut down and the domain shows no room.
func TestHoldClosesTheDomainToOtherGangs(t *testing.T) {
	p := New()
	until := time.Unix(1000, 0)
	h := Gang{Group: "ns/h", Owner: "uid-h", TopologyKey: "rack"}
	id, ok := p.Hold(h, "a", 4, []string{"n1", "n2", "n3", "n4"}, until)
	if !ok || id == 0 {
		t.Fatalf("Hold = %d,%v want a commitment", id, ok)
	}
	if !p.Blocked("rack", "a", nil) || !p.Blocked("other-key", "x", []string{"n3"}) {
		t.Fatal("held domain or one of its nodes reads as free")
	}
	if p.Blocked("rack", "b", []string{"n5"}) {
		t.Fatal("a domain outside the hold reads as blocked")
	}
	if d, _, ok := p.Choose(Gang{Group: "ns/x", TopologyKey: "rack"}, topology.FreeByDomain{"a": 4}, map[string][]string{"a": {"n1", "n2", "n3", "n4"}}, 2); ok {
		t.Fatalf("another gang chose %q inside a held domain", d)
	}
	if !p.BlocksNode("n1", nil) {
		t.Fatal("a standalone pod may take a held node")
	}
	// The held gang follows its commitment through Choose like any assigned gang.
	if d, got, ok := p.Choose(h, topology.FreeByDomain{}, nil, 4); !ok || d != "a" || got != id {
		t.Fatalf("held gang Choose = %q,%d,%v want a,%d,true", d, got, ok, id)
	}
	if gotUntil, gotID, ok := p.HeldUntil("ns/h"); !ok || !gotUntil.Equal(until) || gotID != id {
		t.Fatalf("HeldUntil = %v,%d,%v want %v,%d,true", gotUntil, gotID, ok, until, id)
	}
	if !p.Reserving("ns/h") || p.Holding() != 1 {
		t.Fatalf("Reserving=%v Holding=%d, want true and 1", p.Reserving("ns/h"), p.Holding())
	}
}

func TestHoldRefusesAReservedDomainOrAnAssignedGang(t *testing.T) {
	p := New()
	if _, _, ok := p.Choose(Gang{Group: "ns/f", TopologyKey: "rack"}, topology.FreeByDomain{"a": 4}, map[string][]string{"a": {"n1", "n2"}}, 2); !ok {
		t.Fatal("setup: forming gang found no domain")
	}
	if _, ok := p.Hold(Gang{Group: "ns/h", TopologyKey: "rack"}, "a", 2, []string{"n1", "n2"}, time.Unix(1, 0)); ok {
		t.Fatal("held a domain a forming gang has reserved")
	}
	if _, ok := p.Hold(Gang{Group: "ns/h", TopologyKey: "other"}, "x", 2, []string{"n2"}, time.Unix(1, 0)); ok {
		t.Fatal("held a node a forming gang has reserved under another topology key")
	}
	if _, ok := p.Hold(Gang{Group: "ns/f", TopologyKey: "rack"}, "b", 2, []string{"n9"}, time.Unix(1, 0)); ok {
		t.Fatal("held a domain for a gang that already holds a commitment")
	}
	if _, ok := p.Hold(Gang{Group: "ns/z", TopologyKey: "rack"}, "b", 0, []string{"n9"}, time.Unix(1, 0)); ok {
		t.Fatal("held a domain for an empty gang")
	}
}

// The preemption is in flight until the gang has placed every member; a
// commitment made by Choose is never a hold.
func TestHoldingCountsHoldsUntilTheGangPlacesEveryMember(t *testing.T) {
	p := New()
	heldID, ok := p.Hold(Gang{Group: "ns/h", TopologyKey: "rack"}, "a", 2, []string{"n1", "n2"}, time.Unix(1, 0))
	if !ok {
		t.Fatal("setup: Hold refused")
	}
	_, chosenID, ok := p.Choose(Gang{Group: "ns/f", TopologyKey: "rack"}, topology.FreeByDomain{"b": 2}, map[string][]string{"b": {"n3", "n4"}}, 2)
	if !ok {
		t.Fatal("setup: Choose refused")
	}
	if _, _, ok := p.HeldUntil("ns/f"); ok {
		t.Fatal("a commitment made by Choose reads as a hold")
	}
	if !p.HoldsEviction(heldID) || p.HoldsEviction(chosenID) {
		t.Fatal("only the gang waiting for lower-priority pods to leave holds an eviction reservation")
	}
	if p.Holding() != 1 {
		t.Fatalf("Holding = %d, want 1", p.Holding())
	}
	place(p, "ns/h")
	place(p, "ns/h")
	if p.Holding() != 0 || p.Reserving("ns/h") {
		t.Fatalf("Holding=%d Reserving=%v after every member placed, want 0 and false", p.Holding(), p.Reserving("ns/h"))
	}
	if p.HoldsEviction(heldID) {
		t.Fatal("placing the last member must end this gang's eviction reservation")
	}
	if !release(p, "ns/h") {
		t.Fatal("the hold could not be released")
	}
	if p.Blocked("rack", "a", []string{"n1"}) {
		t.Fatal("a released hold still blocks its domain")
	}
}

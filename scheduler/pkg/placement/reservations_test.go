package placement

import (
	"fmt"
	"maps"
	"testing"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

const requestingGang uint64 = 1

type candidateOwners struct {
	domain, unnamed, eviction, node uint64
}

// TestOtherClaimsOwnerOrder checks each source when it is absent, owned by the requester, or owned by another gang.
func TestOtherClaimsOwnerOrder(t *testing.T) {
	for _, domain := range []uint64{0, requestingGang, 2} {
		for _, unnamed := range []uint64{0, requestingGang, 3} {
			checkCandidateOwners(t, domain, unnamed)
		}
	}
}

// checkCandidateOwners lists the sources in priority order for a requester with and without an eviction.
func checkCandidateOwners(t *testing.T, domain, unnamed uint64) {
	t.Helper()
	for _, eviction := range []uint64{0, requestingGang, 4} {
		for _, node := range []uint64{0, requestingGang, 5} {
			owners := candidateOwners{domain, unnamed, eviction, node}
			if eviction != requestingGang {
				owners.check(t, false, unnamed, eviction, domain, node)
			}
			owners.check(t, true, unnamed, domain, node, eviction)
		}
	}
}

// check expects the node to belong to the first other gang in the supplied order.
func (owners candidateOwners) check(t *testing.T, holding bool, order ...uint64) {
	t.Helper()
	labels := [...]string{"none", "self", "domain", "unnamed", "eviction", "node"}
	var want NodeClaims
	for _, owner := range order {
		if owner != 0 && owner != requestingGang {
			want = NodeClaims{"candidate": owner}
			break
		}
	}
	name := fmt.Sprintf("domain=%s/unnamed=%s/eviction=%s/node=%s/holding=%t/want=%s",
		labels[owners.domain], labels[owners.unnamed], labels[owners.eviction], labels[owners.node], holding, labels[want["candidate"]])
	t.Run(name, func(t *testing.T) {
		domain := Domain{TopologyKey: "rack", Name: "a"}
		p := New()
		p.domainOwner[domain] = owners.domain
		p.nodeOwner["candidate"] = owners.node
		if owners.unnamed != 0 {
			p.unnamedOwners[domain] = []uint64{owners.unnamed}
		}
		if holding {
			p.evictions[requestingGang] = evictionHold{}
		}
		if owners.eviction != 0 {
			p.evictions[owners.eviction] = evictionHold{currentNodes: nodeSet([]string{"candidate"})}
		}
		requireOtherClaims(t, p.OtherClaims(requestingGang, domain, []string{"candidate"}), want)
	})
}

// requireOtherClaims checks every key and requires a nil map when no candidate has an owner.
func requireOtherClaims(t *testing.T, got, want NodeClaims) {
	t.Helper()
	if (got == nil) != (want == nil) || !maps.Equal(got, want) {
		t.Fatalf("OtherClaims() = %#v, want %#v", got, want)
	}
}

// TestOtherClaimsAcrossCandidates checks which nodes share an eviction owner when two holds reach the same domain.
func TestOtherClaimsAcrossCandidates(t *testing.T) {
	domain := Domain{TopologyKey: "rack", Name: "a"}
	otherDomain := Domain{TopologyKey: "zone", Name: "a"}
	p := New()
	p.domainOwner[otherDomain] = 6
	p.unnamedOwners[Domain{TopologyKey: "rack", Name: "b"}] = []uint64{7}
	p.evictions[requestingGang] = evictionHold{currentNodes: nodeSet([]string{"private"})}
	p.evictions[2] = evictionHold{currentNodes: nodeSet([]string{"east"})}
	p.evictions[3] = evictionHold{currentNodes: nodeSet([]string{"west"})}
	p.nodeOwner["original"] = 2
	for _, row := range []struct {
		name   string
		gang   uint64
		domain Domain
		nodes  []string
		want   NodeClaims
	}{
		{"first held candidate covers all candidates", 0, domain, []string{"free", "west", "east"}, NodeClaims{"free": 3, "west": 3, "east": 3}},
		{"reversing candidates changes their owner", 0, domain, []string{"free", "east", "west"}, NodeClaims{"free": 2, "east": 2, "west": 2}},
		{"original node still belongs to its eviction", 0, domain, []string{"free", "original"}, NodeClaims{"free": 2, "original": 2}},
		{"holder keeps private nodes", requestingGang, domain, []string{"east", "private", "west", "east"}, NodeClaims{"east": 2, "west": 3}},
		{"unrelated holds leave a candidate free", 0, domain, []string{"free"}, nil},
		{"unrelated holds preserve the whole-domain owner", 0, otherDomain, []string{"free"}, NodeClaims{"free": 6}},
		{"an unnamed rack reservation leaves the same zone name free", 0, Domain{TopologyKey: "zone", Name: "b"}, []string{"free"}, nil},
		{"empty candidate list has no claims", 0, domain, nil, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			requireOtherClaims(t, p.OtherClaims(row.gang, row.domain, row.nodes), row.want)
		})
	}
}

// TestOtherClaimsUsesFirstUnnamedOwner checks the order of reservations that have no node names.
func TestOtherClaimsUsesFirstUnnamedOwner(t *testing.T) {
	domain := Domain{TopologyKey: "rack", Name: "a"}
	p := New()
	p.domainOwner[domain] = 2
	p.nodeOwner["named"] = 5
	for _, row := range []struct {
		name   string
		owners []uint64
		want   NodeClaims
	}{
		{"skip the requester and keep the first other owner", []uint64{requestingGang, 3, 4}, NodeClaims{"free": 3, "named": 3}},
		{"reversing unnamed reservations changes the owner", []uint64{requestingGang, 4, 3}, NodeClaims{"free": 4, "named": 4}},
		{"own unnamed reservation leaves the domain owner", []uint64{requestingGang}, NodeClaims{"free": 2, "named": 2}},
		{"stored zero leaves only the named claim", []uint64{requestingGang, 0, 3}, NodeClaims{"named": 5}},
	} {
		t.Run(row.name, func(t *testing.T) {
			p.unnamedOwners[domain] = row.owners
			requireOtherClaims(t, p.OtherClaims(requestingGang, domain, []string{"free", "named"}), row.want)
		})
	}
}

// TestOtherClaimsAcceptsEitherEvictionOwner checks a candidate that two other gangs both hold.
func TestOtherClaimsAcceptsEitherEvictionOwner(t *testing.T) {
	p := New()
	hold := evictionHold{currentNodes: nodeSet([]string{"shared"})}
	p.evictions[2], p.evictions[3] = hold, hold
	domain := Domain{TopologyKey: "rack", Name: "a"}
	claims := p.OtherClaims(requestingGang, domain, []string{"free", "shared"})
	owner := claims["shared"]
	if owner != 2 && owner != 3 {
		t.Fatalf("shared node belongs to %d, want either 2 or 3", owner)
	}
	requireOtherClaims(t, claims, NodeClaims{"free": owner, "shared": owner})
}

// TestOtherClaimsAllocatesOnlyForClaimedNodes checks the cost when the requester can use all its candidates.
func TestOtherClaimsAllocatesOnlyForClaimedNodes(t *testing.T) {
	p := New()
	domain := Domain{TopologyKey: "rack", Name: "a"}
	names := []string{"own", "free"}
	p.nodeOwner["own"] = requestingGang
	p.evictions[2] = evictionHold{currentNodes: nodeSet([]string{"outside"})}
	for _, holding := range []bool{false, true} {
		t.Run(fmt.Sprintf("holding=%t", holding), func(t *testing.T) {
			if holding {
				p.evictions[requestingGang] = evictionHold{}
			}
			allocations := testing.AllocsPerRun(100, func() {
				if claims := p.OtherClaims(requestingGang, domain, names); claims != nil {
					t.Fatalf("found claims on free or own nodes: %v", claims)
				}
			})
			if allocations != 0 {
				t.Fatalf("reading free or own nodes took %g allocations, want zero", allocations)
			}
		})
	}
}

func TestUnnamedReservationsLeaveNamedNodesWithTheirOwner(t *testing.T) {
	p := New()
	domain := Domain{TopologyKey: "rack", Name: "a"}
	record := func(group string, nodes []string) uint64 {
		return p.Set(Gang{Group: group, TopologyKey: domain.TopologyKey}, domain.Name, 1, nodes)
	}
	first, second := record("first", nil), record("second", nil)
	named := record("third", []string{"assigned"})
	if first == 0 || second == 0 || named == 0 {
		t.Fatal("the three reservations must keep separate owners")
	}
	wait := func(want uint64) {
		t.Helper()
		if owner := p.OtherClaims(named, domain, []string{"new-node"})["new-node"]; owner != want {
			t.Fatalf("new node belongs to reservation %d, want %d", owner, want)
		}
	}
	wait(first)
	p.Release("first", first, nil)
	wait(second)
	p.Place("second", second)
	wait(0)
	if p.BlocksNode("new-node", map[string]string{"rack": "a"}) || !p.BlocksNode("assigned", nil) {
		t.Fatal("the named owner should protect only its node")
	}
}

func TestNewlyLabelledNodeCanBePromisedOnlyOnce(t *testing.T) {
	p := New()
	gang := Gang{Group: "first", Owner: "first-uid", TopologyKey: "rack"}
	_, id, ok := p.Choose(gang, topology.FreeByDomain{"a": 2}, map[string][]string{"a": {"n1", "n2"}}, 2)
	if !ok {
		t.Fatal("the first gang could not reserve two places")
	}
	if placed, _ := p.PlaceWithNodes(gang.Group, id, "n1", []string{"n3"}); !placed {
		t.Fatal("the first gang could not promise its sibling the newly labelled node")
	}
	other := Gang{Group: "second", Owner: "second-uid", TopologyKey: "zone"}
	names := map[string][]string{"b": {"n3", "n4"}}
	if _, _, ok := p.Choose(other, topology.FreeByDomain{"b": 2}, names, 2); ok || !p.BlocksNode("n3", nil) {
		t.Fatal("a new gang or a standalone pod could take the first gang's promised node")
	}
	if got := p.Set(other, "b", 1, names["b"]); got != 0 {
		t.Fatal("a gang with a bound member could take another gang's promised node")
	}
	previous := p.Set(other, "b", 0, nil)
	if bad, _ := p.ReserveInDomain(other, previous, "b", 1, nil, names, func(NodeClaims) []string {
		return []string{"n3"}
	}); bad != 0 {
		t.Fatal("two attempts promised the same node")
	}
	match := func(claims NodeClaims) []string {
		if claims["n3"] != id || claims["n4"] != 0 {
			t.Fatalf("claims under the other key = %v, want only n3 for the first gang", claims)
		}
		return []string{"n4"}
	}
	next, _ := p.ReserveInDomain(other, previous, "b", 1, nil, names, match)
	if next == 0 || next == previous {
		t.Fatal("the returning gang could not reserve the fourth node")
	}
	if placed, _ := p.PlaceWithNodes(other.Group, next, "n3", nil); placed {
		t.Fatal("the returning gang took the first gang's promised node")
	}
	if p.Release(other.Group, previous, nil) {
		t.Fatal("the completed attempt released the rebuild's node")
	}
	if placed, drained := p.PlaceWithNodes(other.Group, next, "n4", nil); !placed || !drained {
		t.Fatal("the returning gang could not finish on its own node")
	}
	if accepted, _ := p.PlaceWithNodes(other.Group, next, "n3", nil); accepted {
		t.Fatal("a member rejoining its bound siblings took another gang's node")
	}
	if !p.Release(gang.Group, id, nil) || p.BlocksNode("n3", nil) {
		t.Fatal("the newly labelled node stayed reserved after its owner left")
	}
}

func TestRebuildOnlyRenewsTheCompletedAttemptItRead(t *testing.T) {
	p := New()
	gang := Gang{Group: "team-a/pair", Owner: "group-a", TopologyKey: "rack"}
	old := p.Set(gang, "a", 0, nil)
	current := p.Set(gang, "a", 0, nil)
	names := map[string][]string{"a": {"one", "two"}}
	match := func(NodeClaims) []string { return names["a"] }
	other := gang
	other.Owner = "group-b"

	for _, tc := range []struct {
		gang Gang
		id   uint64
	}{{gang, old}, {other, current}} {
		if id, _ := p.ReserveInDomain(tc.gang, tc.id, "a", 2, nil, names, match); id != 0 {
			t.Fatalf("another attempt took the domain with reservation %d", id)
		}
	}
	next, _ := p.ReserveInDomain(gang, current, "a", 2, nil, names, match)
	if next == 0 || next == current {
		t.Fatal("the owner could not reserve both places after its earlier attempt finished")
	}
	if id, _ := p.ReserveInDomain(gang, next, "a", 2, nil, names, match); id != 0 {
		t.Fatal("a gang replaced its own reservation while it still needed both nodes")
	}
	if _, id, remaining, _ := p.GetOwned(gang.Group); id != next || remaining != 2 {
		t.Fatalf("the current attempt owns %d of its two places under reservation %d", remaining, id)
	}
}

func TestRetakingAWholeDomainLeavesAnotherGangsReservationInPlace(t *testing.T) {
	p := New()
	names := map[string][]string{"a": {"one", "two", "three"}}
	first := Gang{Group: "first", Owner: "first-group", TopologyKey: "rack"}
	one := p.Set(first, "a", 3, names["a"])
	if ok, _ := p.PlaceWithNodes(first.Group, one, "one", []string{"two", "three"}); !ok {
		t.Fatal("the first gang could not reserve two nodes for its workers")
	}
	second := Gang{Group: "second", Owner: "second-group", TopologyKey: "rack"}
	names["a"] = append(names["a"], "four")
	two, _ := p.ReserveInDomain(second, 0, "a", 1, nil, names, func(NodeClaims) []string { return []string{"four"} })
	if two == 0 {
		t.Fatal("the second gang could not reserve the fourth node")
	}
	if ok, _ := p.PlaceWithNodes(first.Group, one, "two", nil); ok {
		t.Fatal("the first gang took the whole domain while the fourth node belonged to the second gang")
	}
	p.Release(second.Group, two, nil)
	if ok, _ := p.PlaceWithNodes(first.Group, one, "two", nil); !ok {
		t.Fatal("the first gang could not take the whole domain after the second gang released its node")
	}
	owners := p.OtherClaims(0, Domain{TopologyKey: "rack", Name: "a"}, []string{"four"})
	if owners["four"] != one {
		t.Fatal("the first gang needs to keep the fourth node available for its last worker")
	}
}

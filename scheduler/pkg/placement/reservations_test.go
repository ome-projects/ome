package placement

import (
	"testing"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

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

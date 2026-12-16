package domaindefrag

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// blocked is blockedPool, not yet built: moving prod/small from a to b makes
// room in a for a gang of 4.
func blocked() *cluster {
	return newCluster().domain("a", 4).domain("b", 4).
		instance("prod/small", "a-0").
		instance("prod/big", "b-0", "b-1")
}

// asked returns the moves Alfred asks for, as "workload from>domain for".
func asked(cands []policy.Candidate) []string {
	var out []string
	for _, c := range cands {
		if c.Executable {
			out = append(out, c.Workload.Name+" "+c.FromNode+">"+c.RequiredTarget.Values[0]+" "+c.Beneficiary)
		}
	}
	return out
}

func TestEvaluateAsksForTheMoveAWaitingGangNeeds(t *testing.T) {
	got := (&Policy{}).Evaluate(blocked().v2().waiting("gang", 4).build(), requestConfig())
	if len(got) != 1 {
		t.Fatalf("candidates = %+v, want the one move, listed once", got)
	}
	c := got[0]
	target := snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"b"}}
	if !c.Executable || c.AdvisoryReason != "" || c.RequiredTarget == nil || !slices.Equal(c.RequiredTarget.Values, target.Values) ||
		c.RequiredTarget.TopologyKey != target.TopologyKey || c.PlacementTimeout != 5*time.Minute ||
		c.Beneficiary != "prod/gang/engine/0@a" {
		t.Errorf("candidate = %+v, want an executable move into %+v within 5m for prod/gang/engine/0@a", c, target)
	}
	if c.Workload.Name != "small" || c.FromNode != "a-0" || !slices.Equal(c.HintTargetNodes, []string{"b-2"}) || c.Nodes != 1 {
		t.Errorf("candidate = %+v, want prod/small off a-0 with b-2 as hint, claiming one node", c)
	}
}

func TestEvaluateOnlyReportsWithoutLeaveOrNeed(t *testing.T) {
	// The gang needs a domain, and one move frees one: Alfred asks for it
	// unless one thing is different.
	if got := asked((&Policy{}).Evaluate(blocked().v2().waiting("gang", 4).build(), requestConfig())); len(got) != 1 {
		t.Fatalf("Alfred asks for %v, want one move", got)
	}
	for name, tc := range map[string]struct {
		cluster func() *cluster
		config  func(*config.Config)
		edit    func(*snapshot.ClusterSnapshot)
	}{
		"Alfred only recommends":    {config: func(c *config.Config) { c.Mode = config.ModeRecommendOnly }},
		"the policy is not told to": {config: func(c *config.Config) { *c.Policies.DomainDefragmentation.Execute = false }},
		"the migration API is v1": {edit: func(s *snapshot.ClusterSnapshot) {
			s.OMENativeExecutor = snapshot.OMENativeExecutorState{Available: true, WireVersion: "v1"}
		}},
		"the GPU queues were not read":   {edit: func(s *snapshot.ClusterSnapshot) { s.GPUQueuesRead = false }},
		"no gang waits":                  {cluster: func() *cluster { return blocked().v2() }},
		"another domain has room":        {cluster: func() *cluster { return twoBlocked().domain("d", 4).v2().waiting("gang", 4) }},
		"the gang waits in another pool": {edit: func(s *snapshot.ClusterSnapshot) { s.WaitingGangs[0].GPUPool = "other" }},
		"the gang got its domains today": {edit: func(s *snapshot.ClusterSnapshot) {
			s.BeneficiaryMoves = map[string]int{"prod/gang/engine/0@x": 1, "prod/gang/engine/0@y": 3}
		}},
		"a move in flight makes its room": {cluster: func() *cluster { return twoBlocked().v2().waiting("gang", 4).migrating("prod/s1") }},
	} {
		cfg := requestConfig()
		if tc.config != nil {
			tc.config(cfg)
		}
		c := blocked().v2().waiting("gang", 4)
		if tc.cluster != nil {
			c = tc.cluster()
		}
		snap := c.build()
		if tc.edit != nil {
			tc.edit(snap)
		}
		if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
			t.Errorf("%s: Alfred asks for %v, want nothing", name, got)
		}
	}
}

// twoBlocked is three domains one move away from a gang of 4. The plan
// empties a into b, which costs no gang of 2, and then c into b.
func twoBlocked() *cluster {
	return newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/s1", "a-0").
		instance("prod/s2", "b-0").
		instance("prod/big", "c-0", "c-1")
}

func TestEvaluateAsksForAsManyDomainsAsGangsLack(t *testing.T) {
	for gangs, want := range map[int][]string{
		1: {"s1 a-0>b prod/g0/engine/0@a"},
		2: {"s1 a-0>b prod/g0/engine/0@a", "big c-0>b prod/g1/engine/0@c"},
		3: {"s1 a-0>b prod/g0/engine/0@a", "big c-0>b prod/g1/engine/0@c"},
	} {
		c := twoBlocked().v2()
		for i := 0; i < gangs; i++ {
			c.waiting("g"+string(rune('0'+i)), 4)
		}
		got := (&Policy{}).Evaluate(c.build(), requestConfig())
		if moves := asked(got); !slices.Equal(moves, want) {
			t.Errorf("%d gangs wait: Alfred asks for %v, want %v", gangs, moves, want)
		}
		listed := map[string]int{}
		for _, c := range got {
			listed[c.Workload.Name]++
		}
		for workload, times := range listed {
			if times != 1 {
				t.Errorf("%d gangs wait: prod/%s is listed %d times, want once", gangs, workload, times)
			}
		}
	}
}

func TestTheOldestGangIsServedFirst(t *testing.T) {
	c := twoBlocked().v2().waiting("a-young", 4).waiting("z-old", 4)
	snap := c.build()
	snap.WaitingGangs[1].Since = testutil.ReferenceTime.Add(-time.Hour)
	want := []string{"s1 a-0>b prod/z-old/engine/0@a", "big c-0>b prod/a-young/engine/0@c"}
	if got := asked((&Policy{}).Evaluate(snap, requestConfig())); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAMoveInFlightCountsAsRoomAndItsDomainTakesNoWork(t *testing.T) {
	// s1 is leaving a, so a will fit a gang. Two gangs wait: one more domain.
	c := twoBlocked().v2().waiting("g0", 4).waiting("g1", 4).migrating("prod/s1")
	want := []string{"s2 b-0>c prod/g1/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(c.build(), requestConfig())); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// With no other room, s2 could only move into a, the domain being
	// emptied, which will have a node to spare.
	c = newCluster().domain("a", 5).domain("b", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		v2().waiting("g0", 4).waiting("g1", 4).migrating("prod/s1")
	if got := asked((&Policy{}).Evaluate(c.build(), requestConfig())); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing: no work moves into a domain that is being emptied", got)
	}
}

// halfEmptied is domain m, which needs x and y gone to fit a gang of 4, with
// x leaving, and domain b, which needs only z gone and ranks first by name.
func halfEmptied(free int) *cluster {
	c := newCluster().domain("b", 4).domain("m", 4).domain("r", 4).
		instance("prod/z", "b-0").
		instance("prod/x", "m-0").instance("prod/y", "m-1")
	for i := 0; i < 4-free; i++ {
		c.instance("prod/big", "r-"+string(rune('0'+i)))
	}
	return c.v2().migrating("prod/x")
}

func TestADomainStartedForAGangIsFinishedFirst(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	want := []string{"y m-1>r prod/gang/engine/0@m"}
	if got := asked((&Policy{}).Evaluate(halfEmptied(2).waiting("gang", 4).started("gang", "m").build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// m is being emptied for no gang: it is left alone, and no work moves
	// into it.
	want = []string{"z b-0>r prod/gang/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(halfEmptied(2).waiting("gang", 4).build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("m was started for nobody: Alfred asks for %v, want %v", got, want)
	}
	if got := asked((&Policy{}).Evaluate(halfEmptied(0).waiting("gang", 4).build(), cfg)); len(got) != 0 {
		t.Errorf("m was started for nobody and only m has room: Alfred asks for %v, want nothing", got)
	}
}

func TestEachGangGetsItsOwnStep(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	pool := func(free int) *cluster {
		return halfEmptied(free).waiting("g0", 4).waiting("g1", 4).started("g0", "m")
	}
	want := []string{"y m-1>r prod/g0/engine/0@m", "z b-0>r prod/g1/engine/0@b"}
	got := (&Policy{}).Evaluate(pool(2).build(), cfg)
	if moves := asked(got); !slices.Equal(moves, want) {
		t.Errorf("Alfred asks for %v, want %v", moves, want)
	}
	if len(got) < 2 || got[0].Score <= got[1].Score {
		t.Errorf("candidates = %+v, want the older gang's step ranked first", got)
	}

	// With one free node in r, the first move takes it and z has nowhere to go.
	want = want[:1]
	if moves := asked((&Policy{}).Evaluate(pool(1).build(), cfg)); !slices.Equal(moves, want) {
		t.Errorf("one free node in r: Alfred asks for %v, want %v", moves, want)
	}
}

func TestAGangGetsNoMoreDomainsThanItsLimitADay(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// Two domains were started for the gang: m, which x is leaving, and one
	// that is gone. Finishing m is all the gang may still get.
	want := []string{"y m-1>r prod/gang/engine/0@m"}
	c := halfEmptied(2).waiting("gang", 4).started("gang", "m").started("gang", "gone")
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// Neither started domain can be finished. b would be a third.
	c = halfEmptied(2).waiting("gang", 4).started("gang", "gone").started("gang", "gone-too")
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 0 {
		t.Errorf("at its limit: Alfred asks for %v, want nothing", got)
	}
	// One domain short of its limit, it may start another.
	want = []string{"z b-0>r prod/gang/engine/0@b"}
	c = halfEmptied(2).waiting("gang", 4).started("gang", "gone")
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("one domain short of its limit: Alfred asks for %v, want %v", got, want)
	}

	// Another gang's domains do not count.
	c = halfEmptied(2).waiting("gang", 4).started("other", "gone").started("other", "gone-too")
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("another gang at its limit: Alfred asks for %v, want %v", got, want)
	}
}

func TestRoomIsGivenToOneGangOnly(t *testing.T) {
	// a is empty: room for the gang of 4 or for gangs of 2, not both. b is
	// one move away from room for a gang of 2.
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("b", 3).domain("c", 4).
			instance("prod/p", "b-0").instance("prod/q", "b-1").
			instance("prod/big", "c-0", "c-1", "c-2").
			v2()
	}
	c := pool().waiting("large", 4).waiting("small", 2)
	snap := c.build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	want := []string{"p b-0>c prod/small/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(snap, requestConfig())); !slices.Equal(got, want) {
		t.Errorf("the older gang of 4 takes a: Alfred asks for %v, want %v", got, want)
	}
	if got := asked((&Policy{}).Evaluate(pool().waiting("small", 2).build(), requestConfig())); len(got) != 0 {
		t.Errorf("the gang of 2 alone: Alfred asks for %v, want nothing", got)
	}
}

func TestAGangIsGivenOnlyDomainsItsPodsMayRunOn(t *testing.T) {
	// a and b are each one move away from room for the gang. Its pods may
	// run in zone east only, where b is.
	pool := func() *cluster {
		c := newCluster()
		for _, node := range []string{"a-0", "a-1", "a-2", "a-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
		}
		for _, node := range []string{"b-0", "b-1", "b-2", "b-3", "c-0", "c-1", "c-2", "c-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": "east"}))
		}
		return c.instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			instance("prod/big", "c-0", "c-1").v2().waiting("gang", 4)
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	if got, want := asked((&Policy{}).Evaluate(pool().build(), cfg)), []string{"s1 a-0>c prod/gang/engine/0@a"}; !slices.Equal(got, want) {
		t.Fatalf("a gang that may run anywhere: Alfred asks for %v, want %v", got, want)
	}
	for name, rule := range map[string]snapshot.PodScheduling{
		"node selector": {NodeSelector: map[string]string{"zone": "east"}},
		"node affinity": {RequiredNodeAffinity: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"east"}}},
		}}}},
	} {
		snap := pool().build()
		snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{}, rule}
		if got, want := asked((&Policy{}).Evaluate(snap, cfg)), []string{"s2 b-0>a prod/gang/engine/0@b"}; !slices.Equal(got, want) {
			t.Errorf("%s: Alfred asks for %v, want %v", name, got, want)
		}

		// Room in a domain the gang may not run on is not its room.
		snap = pool().build()
		snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{rule}
		delete(snap.Workloads, types.NamespacedName{Namespace: "prod", Name: "s1"})
		snap.Nodes["a-0"].OMEPods, snap.Nodes["a-0"].AllocatedGPUs = nil, 0
		if got, want := asked((&Policy{}).Evaluate(snap, cfg)), []string{"s2 b-0>c prod/gang/engine/0@b"}; !slices.Equal(got, want) {
			t.Errorf("%s, a is empty: Alfred asks for %v, want %v", name, got, want)
		}
	}
}

func TestAGangHasRoomBesideNodesItMayNotRunOn(t *testing.T) {
	// The gang's pods run in zone east only. Domain a has two free nodes
	// there and one in zone west; b is one move away from room for the gang.
	pool := func() *cluster {
		c := newCluster()
		for node, zone := range map[string]string{"a-0": "east", "a-1": "east", "a-2": "west"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": zone}))
		}
		for _, node := range []string{"b-0", "b-1", "b-2", "b-3", "c-0", "c-1", "c-2", "c-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": "east"}))
		}
		return c.instance("prod/s1", "b-0").instance("prod/s2", "b-1").instance("prod/s3", "b-2").
			instance("prod/big", "c-0", "c-1", "c-2").v2().waiting("gang", 2)
	}
	// east builds the pool with every waiting gang bound to zone east.
	east := func(c *cluster) *snapshot.ClusterSnapshot {
		snap := c.build()
		for i := range snap.WaitingGangs {
			if snap.WaitingGangs[i].Nodes == 2 {
				snap.WaitingGangs[i].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
			}
		}
		return snap
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4, 2}
	const gang, other = "prod/gang/engine/0", "prod/other/engine/0"
	check := func(t *testing.T, snap *snapshot.ClusterSnapshot, want []string, states map[string]string) {
		t.Helper()
		got, gangs := asked((&Policy{}).Evaluate(snap, cfg)), build(snap, cfg)[testPool].gangs
		if !slices.Equal(got, want) {
			t.Errorf("Alfred asks for %v, want %v", got, want)
		}
		for key, state := range states {
			if gangs[key] != state {
				t.Errorf("gang %s is %q, want %q", key, gangs[key], state)
			}
		}
	}

	t.Run("two free nodes suit it", func(t *testing.T) {
		check(t, east(pool()), nil, map[string]string{gang: gangHasRoom})
	})
	t.Run("one free node suits it", func(t *testing.T) {
		snap := east(pool())
		snap.Nodes["a-1"].Cordoned = true
		check(t, snap, []string{"s1 b-0>c prod/gang/engine/0@b"}, map[string]string{gang: gangRequested})
	})
	t.Run("a step of the pass lands there", func(t *testing.T) {
		// The older gang of 4 was started domain b, which one move
		// finishes, and that move can only land in a, on any free node.
		snap := east(pool().waiting("large", 4))
		for _, name := range []string{"s2", "s3"} {
			delete(snap.Workloads, types.NamespacedName{Namespace: "prod", Name: name})
		}
		for _, node := range []string{"b-1", "b-2"} {
			snap.Nodes[node].OMEPods, snap.Nodes[node].AllocatedGPUs = nil, 0
		}
		snap.Nodes["c-3"].Cordoned = true
		snap.WaitingGangs[1].Since = testutil.ReferenceTime.Add(-time.Hour)
		snap.BeneficiaryMoves = map[string]int{"prod/large/engine/0@b": 1}
		check(t, snap, []string{"s1 b-0>a prod/large/engine/0@b"}, map[string]string{gang: gangNoPlan})
	})
	// The room is one gang's. A second gang like it gets a move, which does
	// not land in a, where it could take the first gang's nodes; however
	// many free nodes a has in zone west, and busy ones in zone east.
	for _, more := range [][]string{nil, {"a-3", "a-4"}} {
		t.Run(fmt.Sprintf("two gangs, room for one, %d more nodes", 2*len(more)), func(t *testing.T) {
			c := pool().waiting("other", 2)
			for _, node := range more {
				c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
				c.b.WithNode(node+"-busy", testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "east"}))
				c.instance("prod/busy-"+node, node+"-busy")
			}
			check(t, east(c), []string{"s1 b-0>c prod/other/engine/0@b"}, map[string]string{gang: gangHasRoom, other: gangRequested})
		})
	}
	t.Run("two gangs, room for both", func(t *testing.T) {
		c := pool().waiting("other", 2)
		for _, node := range []string{"a-3", "a-4"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "east"}))
		}
		check(t, east(c), nil, map[string]string{gang: gangHasRoom, other: gangHasRoom})
	})
}

// A domain that a step of the pass frees for one gang is no room for
// another: b was started for the gang of 4, which two moves finish. Its two
// free nodes are in zone east, where the gang of 2 runs.
func TestADomainFreedForOneGangIsNoRoomForAnother(t *testing.T) {
	c := newCluster()
	zones := map[string]string{"b-0": "east", "b-1": "east", "b-2": "west", "b-3": "west", "c-0": "east", "c-1": "east", "c-2": "east", "c-3": "east"}
	for node, zone := range zones {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": zone}))
	}
	snap := c.instance("prod/s1", "b-2").instance("prod/s2", "b-3").instance("prod/big", "c-0", "c-1").
		v2().waiting("gang", 2).waiting("large", 4).build()
	for i := range snap.WaitingGangs {
		switch snap.WaitingGangs[i].Key {
		case "prod/gang/engine/0":
			snap.WaitingGangs[i].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
		case "prod/large/engine/0":
			snap.WaitingGangs[i].Since = testutil.ReferenceTime.Add(-time.Hour)
		}
	}
	snap.BeneficiaryMoves = map[string]int{"prod/large/engine/0@b": 1}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4, 2}
	got, states := asked((&Policy{}).Evaluate(snap, cfg)), build(snap, cfg)[testPool].gangs
	if len(got) != 2 || states["prod/large/engine/0"] != gangRequested {
		t.Fatalf("Alfred asks for %v, states %v; want the two moves that finish b for the gang of 4", got, states)
	}
	if states["prod/gang/engine/0"] == gangHasRoom {
		t.Errorf("the gang of 2 reads room in b, whose free nodes the gang of 4 takes")
	}
}

// The room a gang leaves in a domain every node of which suits it takes
// work: the gang of 4 takes four of a's five free nodes, and the move that
// frees b for the other gang lands on the fifth.
func TestRoomAGangLeavesTakesWork(t *testing.T) {
	snap := newCluster().domain("a", 5).domain("b", 4).instance("prod/s1", "b-0").
		v2().waiting("first", 4).waiting("second", 4).build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	if got, want := asked((&Policy{}).Evaluate(snap, cfg)), []string{"s1 b-0>a prod/second/engine/0@b"}; !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAGangPlacedByAnotherTopologyKeyIsLeftAlone(t *testing.T) {
	// b is one move away from room for the gang.
	pool := func(key string) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 2).domain("b", 4).domain("c", 4).
			instance("prod/s1", "b-0").instance("prod/big", "c-0", "c-1", "c-2").v2().waiting("gang", 4).build()
		snap.WaitingGangs[0].TopologyKey = key
		return snap
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	for _, key := range []string{"", domainLabel} {
		if got, want := asked((&Policy{}).Evaluate(pool(key), cfg)), []string{"s1 b-0>a prod/gang/engine/0@b"}; !slices.Equal(got, want) {
			t.Errorf("gang placed by %q: Alfred asks for %v, want %v", key, got, want)
		}
	}
	// Its component places it by rack: a free domain of this policy's label
	// is not what it waits for.
	snap := pool("example.com/rack")
	if got, state := asked((&Policy{}).Evaluate(snap, cfg)), build(snap, cfg)[testPool].gangs["prod/gang/engine/0"]; len(got) != 0 || state != gangNoPlan {
		t.Errorf("gang placed by another label: Alfred asks for %v, state %q; want nothing, %s", got, state, gangNoPlan)
	}
}

func TestAGangOfASizeThatIsNotConfiguredIsServed(t *testing.T) {
	// A gang of 3 waits, and only gangs of 4 are configured.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/p", "b-0").instance("prod/q", "b-1").
		instance("prod/big", "c-0", "c-1", "c-2").
		v2().waiting("gang", 3)
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	snap := c.build()
	// a has 4 free nodes: room for the gang of 3, so nothing is asked.
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Fatalf("Alfred asks for %v, want nothing while a has room", got)
	}
	for _, node := range []string{"a-0", "a-1"} {
		snap.Nodes[node].Cordoned = true
	}
	// Now no domain has 3 free nodes. One Instance leaves b.
	want := []string{"p b-0>a prod/gang/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

// queued gives every pod of the workload's first Instance the LocalQueue.
func (c *cluster) queued(workload, queue string) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		pods := w.Components["engine"].Instances[0].Pods
		for i := range pods {
			pods[i].KueueQueue = queue
		}
	})
	return c
}

// kueue is one ClusterQueue per LocalQueue of namespace prod, each with the
// given GPUs to admit.
func kueue(headroom map[string]int64) snapshot.KueueQuota {
	q := snapshot.KueueQuota{LocalQueues: map[types.NamespacedName]snapshot.KueueLocalQueue{}, ClusterQueues: map[string]snapshot.KueueClusterQueue{}}
	for queue, gpus := range headroom {
		q.LocalQueues[types.NamespacedName{Namespace: "prod", Name: queue}] = snapshot.KueueLocalQueue{ClusterQueue: "cq-" + queue, Active: true}
		q.ClusterQueues["cq-"+queue] = snapshot.KueueClusterQueue{Active: true, GPUs: map[corev1.ResourceName]map[string]int64{
			constants.NvidiaGPUResourceType: {"flavor": gpus},
		}}
	}
	return q
}

func TestAMoveNeedsQuotaForItsReplacement(t *testing.T) {
	two := func() *cluster {
		return twoBlocked().v2().waiting("g0", 4).waiting("g1", 4).
			queued("prod/s1", "lq").queued("prod/s2", "lq").queued("prod/big", "lq")
	}
	for name, tc := range map[string]struct {
		kueue snapshot.KueueQuota
		want  []string
	}{
		"room for three nodes of replacements": {kueue(map[string]int64{"lq": 12}), []string{"s1 a-0>b prod/g0/engine/0@a", "big c-0>b prod/g1/engine/0@c"}},
		// The second gang's step moves big, whose replacement needs two
		// nodes of quota beside the one of s1's.
		"room for two nodes of replacements": {kueue(map[string]int64{"lq": 8}), []string{"s1 a-0>b prod/g0/engine/0@a"}},
		"room for one replacement":           {kueue(map[string]int64{"lq": 7}), []string{"s1 a-0>c prod/g0/engine/0@a"}},
		"room for none":                      {kueue(map[string]int64{"lq": 3}), nil},
		"the queue is unknown":               {kueue(map[string]int64{"other": 100}), nil},
		"the queues cannot be read":          {snapshot.KueueQuota{Error: "boom"}, nil},
	} {
		snap := two().build()
		snap.Kueue = tc.kueue
		if got := asked((&Policy{}).Evaluate(snap, requestConfig())); !slices.Equal(got, tc.want) {
			t.Errorf("%s: Alfred asks for %v, want %v", name, got, tc.want)
		}
	}

	// s1 cannot be replaced, so the plan frees b instead of a.
	snap := twoBlocked().v2().waiting("g0", 4).queued("prod/s1", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": 3})
	want := []string{"s2 b-0>a prod/g0/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(snap, requestConfig())); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAnInactiveQueueAdmitsNothing(t *testing.T) {
	lq := types.NamespacedName{Namespace: "prod", Name: "lq"}
	for name, deactivate := range map[string]func(*snapshot.KueueQuota){
		"ClusterQueue": func(k *snapshot.KueueQuota) {
			k.ClusterQueues["cq-lq"] = snapshot.KueueClusterQueue{GPUs: k.ClusterQueues["cq-lq"].GPUs}
		},
		"LocalQueue": func(k *snapshot.KueueQuota) { k.LocalQueues[lq] = snapshot.KueueLocalQueue{ClusterQueue: "cq-lq"} },
	} {
		snap := blocked().v2().waiting("gang", 4).queued("prod/small", "lq").queued("prod/big", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": 100})
		if got := asked((&Policy{}).Evaluate(snap, requestConfig())); len(got) != 1 {
			t.Fatalf("active queues: Alfred asks for %v, want the move", got)
		}
		deactivate(&snap.Kueue)
		if got := asked((&Policy{}).Evaluate(snap, requestConfig())); len(got) != 0 {
			t.Errorf("inactive %s: Alfred asks for %v, want nothing", name, got)
		}
	}
}

func TestRoomAReplacementMustStillTakeIsNotFree(t *testing.T) {
	// s1 leaves a for c, which has one free node. s2 could free b for the
	// second gang only by moving into c too.
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			instance("prod/big", "c-0", "c-1", "c-2").
			v2().waiting("g0", 4).waiting("g1", 4)
	}
	if got := asked((&Policy{}).Evaluate(pool().migrating("prod/s1").build(), requestConfig())); len(got) != 1 {
		t.Fatalf("a move in flight to anywhere: Alfred asks for %v, want s2 into c", got)
	}
	if got := asked((&Policy{}).Evaluate(pool().migratingTo("prod/s1", "c").build(), requestConfig())); len(got) != 0 {
		t.Errorf("a move in flight into c: Alfred asks for %v, want nothing: c has no node to spare", got)
	}
	other := pool().migratingTo("prod/s1", "c").build()
	other.Workloads[types.NamespacedName{Namespace: "prod", Name: "s1"}].ActiveMigrations[0].RequiredTarget.TopologyKey = "example.com/zone"
	if got := asked((&Policy{}).Evaluate(other, requestConfig())); len(got) != 1 {
		t.Errorf("a move in flight into zone c of another label: Alfred asks for %v, want s2 into c", got)
	}

	// Another Instance of the workload in c is not the replacement.
	sibling := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
		instance("prod/s1", "a-0").instance("prod/s1", "c-3").
		instance("prod/s2", "b-0").
		instance("prod/big", "c-0", "c-1", "c-2").
		v2().waiting("g0", 4).waiting("g1", 4).migratingTo("prod/s1", "c", 2)
	if got := asked((&Policy{}).Evaluate(sibling.build(), requestConfig())); len(got) != 0 {
		t.Errorf("the replacement has not landed: Alfred asks for %v, want nothing", got)
	}

	// Once the replacement holds its node in c, that node is no longer free
	// and nothing more is kept for it.
	landedPool := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
		instance("prod/s1", "a-0").instance("prod/s1", "c-3").
		instance("prod/s2", "b-0").
		instance("prod/big", "c-0", "c-1", "c-2").
		v2().waiting("g0", 4).waiting("g1", 4).migratingTo("prod/s1", "c", 1)
	want := []string{"s2 b-0>c prod/g1/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(landedPool.build(), requestConfig())); !slices.Equal(got, want) {
		t.Errorf("the replacement has landed: Alfred asks for %v, want %v", got, want)
	}
}

func TestNoMoveIsPlannedIntoATargetThatIsHeldOff(t *testing.T) {
	later, earlier := testutil.ReferenceTime.Add(time.Minute), testutil.ReferenceTime
	for name, tc := range map[string]struct {
		holdoffs map[string]time.Time
		want     int
	}{
		"no holdoff":                     {nil, 1},
		"b is held off":                  {map[string]time.Time{domainLabel + "=b": later}, 0},
		"the holdoff of b has ended":     {map[string]time.Time{domainLabel + "=b": earlier}, 1},
		"another target is held off":     {map[string]time.Time{domainLabel + "=x": later}, 1},
		"b of another label is held off": {map[string]time.Time{"example.com/zone=b": later}, 1},
	} {
		// small can only move into b, and nothing can leave b.
		snap := newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupant("b-0", 0).occupant("b-1", 0).
			v2().waiting("gang", 4).build()
		snap.TargetHoldoffs = tc.holdoffs
		if got := asked((&Policy{}).Evaluate(snap, requestConfig())); len(got) != tc.want {
			t.Errorf("%s: Alfred asks for %v, want %d move", name, got, tc.want)
		}
	}
}

func TestAStepWhoseReplacementsLackQuotaIsPlannedAgainWithoutItsUnits(t *testing.T) {
	// a, b and c are each one move away from room for a gang, and d takes
	// the moves. s1 and s2 share a queue with room for one replacement.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("d", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").instance("prod/s3", "c-0").
		occupant("d-0", 0).
		v2().waiting("g0", 4).waiting("g1", 4).
		queued("prod/s1", "shared").queued("prod/s2", "shared").queued("prod/s3", "own")
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	snap := c.build()
	snap.Kueue = kueue(map[string]int64{"shared": 4, "own": 4})
	// The second gang's cheapest step moves s2. Its replacement does not fit
	// beside that of s1, so the step that moves s3 is taken.
	want := []string{"s1 a-0>d prod/g0/engine/0@a", "s3 c-0>d prod/g1/engine/0@c"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestWhatNeverPreemptsIsLeftAloneWhereFreeNodesMayHoldPods(t *testing.T) {
	small := types.NamespacedName{Namespace: "prod", Name: "small"}
	pool := func(mover, gang bool) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupant("b-0", 0).
			v2().waiting("gang", 4).build()
		snap.Workloads[small].Components[v1beta1.EngineComponent].Instances[0].Pods[0].NeverPreempts = mover
		snap.WaitingGangs[0].NeverPreempts = gang
		return snap
	}
	cfg := requestConfig()
	for name, tc := range map[string]struct {
		mover, gang bool
		reclaim     bool
		want        int
	}{
		"both may preempt":                                {false, false, true, 1},
		"the Instance never preempts":                     {true, false, true, 0},
		"the gang never preempts":                         {false, true, true, 0},
		"neither preempts, and only empty nodes are free": {true, true, false, 1},
	} {
		cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = nil
		if tc.reclaim {
			below := int32(0)
			cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
		}
		if got := asked((&Policy{}).Evaluate(pool(tc.mover, tc.gang), cfg)); len(got) != tc.want {
			t.Errorf("%s: Alfred asks for %v, want %d move", name, got, tc.want)
		}
	}

	// A gang that never preempts is given no room either.
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	snap := newCluster().domain("a", 4).v2().waiting("gang", 4).build()
	snap.WaitingGangs[0].NeverPreempts = true
	if got, want := build(snap, cfg)[testPool].gangs, map[string]string{"prod/gang/engine/0": gangNoPlan}; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestWhatAPassDoesForEachWaitingGang(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	gang := func(name string) string { return "prod/" + name + "/engine/0" }
	states := func(snap *snapshot.ClusterSnapshot) map[string]string {
		return build(snap, cfg)[testPool].gangs
	}

	// a is empty, b is one move away from room, and nothing else can move.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		v2().waiting("first", 4).waiting("second", 4).waiting("third", 4)
	snap := c.build()
	for i, g := range snap.WaitingGangs {
		snap.WaitingGangs[i].Since = g.Since.Add(time.Duration(i) * time.Second)
	}
	want := map[string]string{gang("first"): gangHasRoom, gang("second"): gangRequested, gang("third"): gangNoPlan}
	if got := states(snap); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	limited := newCluster().domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").occupant("c-0", 0).
		v2().waiting("gang", 4).started("gang", "x").started("gang", "y").build()
	if got, want := states(limited), map[string]string{gang("gang"): gangAtLimit}; !maps.Equal(got, want) {
		t.Errorf("a gang that had its domains: states = %v, want %v", got, want)
	}

	broke := newCluster().domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").instance("prod/s3", "b-1").occupant("c-0", 0).
		v2().waiting("gang", 4).queued("prod/s2", "lq").queued("prod/s3", "lq").build()
	broke.Kueue = kueue(map[string]int64{"lq": 4})
	if got, want := states(broke), map[string]string{gang("gang"): gangNoQuota}; !maps.Equal(got, want) {
		t.Errorf("a step whose replacements lack quota: states = %v, want %v", got, want)
	}

	if got := build(c.build(), testConfig())[testPool].gangs; len(got) != 0 {
		t.Errorf("a policy that only reports: states = %v, want none", got)
	}
}

func TestADomainStartedForAGangTakesNoWorkOfALaterStep(t *testing.T) {
	// x and z are each one move away from room for a gang. y has one free
	// node, which the first step takes. The second step could only move
	// into x, which the first step is emptying.
	c := newCluster().domain("x", 4).domain("y", 4).domain("z", 4).
		instance("prod/u1", "x-0").instance("prod/u2", "z-0").
		occupant("y-0", 0).occupant("y-1", 0).occupant("y-2", 0).
		v2().waiting("g0", 4).waiting("g1", 4)
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	want := []string{"u1 x-0>y prod/g0/engine/0@x"}
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestTheReportedPlanReadsMovesInFlight(t *testing.T) {
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// s1 is leaving a. The only room for s2 is in a.
	full := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		migrating("prod/s1")
	if got := (&Policy{}).Evaluate(full.build(), cfg); len(got) != 0 {
		t.Errorf("candidates = %+v, want none: a is being emptied and takes no work", got)
	}

	// With room in c, s2 moves there, and a counts as room for a gang once
	// s1 has left.
	roomy := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		migrating("prod/s1")
	p := build(roomy.build(), cfg)[testPool]
	if len(p.moves) != 1 || p.moves[0].To != "c" || !slices.Equal(p.planned, []int{2}) {
		t.Errorf("plan = %+v with headroom %v, want s2 into c and room for 2 gangs", p.moves, p.planned)
	}
}

func TestAWorkloadMovesNoMoreThanItsLimitInOnePass(t *testing.T) {
	cfg := requestConfig() // one move per workload
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a, b and d are each one move away from room for a gang, and w has an
	// Instance in a and one in b.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("d", 4).
		instance("prod/w", "a-0").instance("prod/w", "b-0").instance("prod/v", "d-0").
		occupant("c-0", 0).
		v2().waiting("g0", 4).waiting("g1", 4).waiting("g2", 4)
	want := []string{"w a-0>c prod/g0/engine/0@a", "v d-0>c prod/g1/engine/0@d"}
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// With two moves per workload, a step that needs two more Instances of
	// w after one of them moved for an earlier gang is not taken.
	cfg.Policies.DomainDefragmentation.MaxMovesPerWorkload = 2
	c = newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/w", "a-0").instance("prod/w", "b-0").instance("prod/w", "b-1").
		occupant("c-0", 0).
		v2().waiting("g0", 4).waiting("g1", 4)
	want = []string{"w a-0>c prod/g0/engine/0@a"}
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("two moves per workload: Alfred asks for %v, want %v", got, want)
	}
}

func TestAStartedDomainIsNotFinishedIntoAnotherDomainBeingEmptied(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// m and n were both started for the gang: x is leaving m and z is
	// leaving n. y must still leave m and q must still leave n, and each
	// has room only in the other domain.
	c := newCluster().domain("m", 4).domain("n", 4).
		instance("prod/x", "m-0").instance("prod/y", "m-1").
		instance("prod/z", "n-0").instance("prod/q", "n-1").
		v2().waiting("gang", 4).started("gang", "m").started("gang", "n").
		migrating("prod/x").migrating("prod/z")
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

func TestAnInstanceMovesOnlyWhereItsNodeSelectorLetsItRun(t *testing.T) {
	// The gang needs a. Its Instance s1 would move into b, the fuller
	// domain, which is in zone west. c is in zone east.
	pool := func(selector map[string]string) *snapshot.ClusterSnapshot {
		c := newCluster()
		for _, node := range []string{"a-0", "a-1", "a-2", "a-3", "c-0", "c-1", "c-2", "c-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": "east"}))
		}
		for _, node := range []string{"b-0", "b-1", "b-2", "b-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "b", "zone": "west"}))
		}
		snap := c.instance("prod/s1", "a-0").occupant("c-0", 0).
			occupant("b-0", 0).occupant("b-1", 0).occupant("b-2", 0).
			v2().waiting("gang", 4).build()
		pods := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "s1"}].Components[v1beta1.EngineComponent].Instances[0].Pods
		pods[0].NodeSelector = selector
		return snap
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	for name, tc := range map[string]struct {
		selector map[string]string
		want     string
	}{
		"no selector":                       {nil, "s1 a-0>b prod/gang/engine/0@a"},
		"a selector only zone east matches": {map[string]string{"zone": "east"}, "s1 a-0>c prod/gang/engine/0@a"},
		"a selector no node matches":        {map[string]string{"zone": "north"}, ""},
	} {
		got := asked((&Policy{}).Evaluate(pool(tc.selector), cfg))
		if tc.want == "" && len(got) != 0 || tc.want != "" && !slices.Equal(got, []string{tc.want}) {
			t.Errorf("%s: Alfred asks for %v, want [%s]", name, got, tc.want)
		}
	}
}

func TestADomainStartedForAGangIsItsRoomFirst(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// m was started for young: x is leaving it, and then it has room for a
	// gang. old waits longer and has no other room.
	c := newCluster().domain("m", 4).domain("r", 4).
		instance("prod/x", "m-0").
		occupant("r-0", 0).occupant("r-1", 0).
		v2().waiting("old", 4).waiting("young", 4).started("young", "m").migrating("prod/x")
	snap := c.build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	want := map[string]string{"prod/old/engine/0": gangNoPlan, "prod/young/engine/0": gangHasRoom}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	// With no gang it was started for, the room is the oldest gang's.
	c = newCluster().domain("m", 4).domain("r", 4).
		instance("prod/x", "m-0").
		occupant("r-0", 0).occupant("r-1", 0).
		v2().waiting("old", 4).waiting("young", 4).migrating("prod/x")
	snap = c.build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	want = map[string]string{"prod/old/engine/0": gangHasRoom, "prod/young/engine/0": gangNoPlan}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("no domain started: states = %v, want %v", got, want)
	}
}

func TestADomainTakesNoMoreMovesForAGangThanAPlanMayHold(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	cfg.Policies.DomainDefragmentation.MaxMoves = 3
	pool := func(moves int) *snapshot.ClusterSnapshot {
		c := newCluster().domain("m", 4).domain("r", 4).
			instance("prod/y", "m-1").occupant("r-0", 0).
			v2().waiting("gang", 4)
		for range moves {
			c.started("gang", "m")
		}
		return c.started("gang", "gone").build()
	}
	// m and a domain that is gone were started for the gang: it is at its
	// limit of two, and may only finish m.
	want := []string{"y m-1>r prod/gang/engine/0@m"}
	if got := asked((&Policy{}).Evaluate(pool(2), cfg)); !slices.Equal(got, want) {
		t.Errorf("two moves so far: Alfred asks for %v, want %v", got, want)
	}
	snap := pool(3)
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("three moves so far: Alfred asks for %v, want nothing", got)
	}
	if got, want := build(snap, cfg)[testPool].gangs, map[string]string{"prod/gang/engine/0": gangAtLimit}; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestNoUnitMovesIntoADomainAnInstanceIsMovingOutOf(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// s1 was asked to leave a an hour ago and has no replacement: it frees
	// nothing soon, and a still takes no work. The only room for s2 is in a.
	c := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		v2().waiting("gang", 4)
	c.b.ConfigureWorkload("prod/s1", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{UUID: "stale", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-time.Hour)}}
	})
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

func TestReplacementsOfOneCohortShareItsQuota(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	pool := func() *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			occupant("c-0", 0).
			v2().waiting("g0", 4).waiting("g1", 4).
			queued("prod/s1", "one").queued("prod/s2", "two").build()
		// Each queue could admit one replacement.
		snap.Kueue = kueue(map[string]int64{"one": 4, "two": 4})
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(), cfg)); len(got) != 2 {
		t.Errorf("two queues in no cohort: Alfred asks for %v, want both moves", got)
	}
	// In one cohort, the four GPUs each queue could admit are the same four.
	shared := pool()
	for name, queue := range shared.Kueue.ClusterQueues {
		queue.Cohort = "tree"
		shared.Kueue.ClusterQueues[name] = queue
	}
	want := []string{"s1 a-0>c prod/g0/engine/0@a"}
	if got := asked((&Policy{}).Evaluate(shared, cfg)); !slices.Equal(got, want) {
		t.Errorf("two queues of one cohort: Alfred asks for %v, want %v", got, want)
	}
	if got := build(shared, cfg)[testPool].gangs["prod/g1/engine/0"]; got != gangNoQuota {
		t.Errorf("the second gang's state = %q, want %q", got, gangNoQuota)
	}
}

func TestAMoveInFlightHoldsItsQuotaUntilItsReplacementIsAdmitted(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	s1 := types.NamespacedName{Namespace: "prod", Name: "s1"}
	// s1 is leaving a for c. The queue could admit one replacement: its.
	pool := func(replacement, admitted bool) *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			occupant("c-0", 0).occupant("c-1", 0)
		if replacement {
			c.instance("prod/s1", "c-2").migratingTo("prod/s1", "c", 1)
		} else {
			c.migratingTo("prod/s1", "c")
		}
		snap := c.v2().waiting("g0", 4).waiting("g1", 4).queued("prod/s1", "lq").queued("prod/s2", "lq").build()
		if replacement {
			snap.Workloads[s1].Components[v1beta1.EngineComponent].Instances[1].Admitted = admitted
		}
		snap.Kueue = kueue(map[string]int64{"lq": 4})
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(false, false), cfg)); len(got) != 0 {
		t.Errorf("no replacement yet: Alfred asks for %v, want nothing", got)
	}
	if got := asked((&Policy{}).Evaluate(pool(true, false), cfg)); len(got) != 0 {
		t.Errorf("a replacement Kueue has not admitted: Alfred asks for %v, want nothing", got)
	}
	// Once Kueue admitted the replacement, what the queue could admit no
	// longer counts it.
	want := []string{"s2 b-0>c prod/g1/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(pool(true, true), cfg)); !slices.Equal(got, want) {
		t.Errorf("the replacement is admitted: Alfred asks for %v, want %v", got, want)
	}
}

func capped() (*config.Config, func(c *cluster, gang, domain string) *cluster) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	cfg.Policies.DomainDefragmentation.MaxMoves = 3
	return cfg, func(c *cluster, gang, domain string) *cluster {
		return c.started(gang, domain).started(gang, domain).started(gang, domain)
	}
}

func TestADomainStartedForTwoGangsIsTheOlderGangsWhileItHelps(t *testing.T) {
	cfg, spent := capped()
	// m was started for both gangs. The older may ask for no more moves
	// there, so the younger finishes it.
	c := spent(newCluster().domain("m", 4).domain("r", 4).
		instance("prod/y", "m-0").occupant("r-0", 0).
		v2().waiting("older", 4).waiting("younger", 4), "older", "m").started("younger", "m")
	snap := c.build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	want := []string{"y m-0>r prod/younger/engine/0@m"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// Below its limit of moves, the older gang finishes m, and the younger
	// starts no step in it.
	c = newCluster().domain("m", 4).domain("r", 4).
		instance("prod/y", "m-0").occupant("r-0", 0).
		v2().waiting("older", 4).waiting("younger", 4).started("older", "m").started("younger", "m")
	snap = c.build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	want = []string{"y m-0>r prod/older/engine/0@m"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("below the limit: Alfred asks for %v, want %v", got, want)
	}
}

func TestADomainIsOnlyStartedForAGangThatMayUseIt(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	gang := func(name string) string { return "prod/" + name + "/engine/0" }
	// a is empty and was started for early, whose pods may run in zone east
	// only. a is in zone west.
	pool := func() *snapshot.ClusterSnapshot {
		c := newCluster()
		for _, node := range []string{"a-0", "a-1", "a-2", "a-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
		}
		snap := c.v2().waiting("early", 4).waiting("late", 4).started("early", "a").build()
		snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
		return snap
	}
	snap := pool()
	snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	want := map[string]string{gang("early"): gangNoPlan, gang("late"): gangHasRoom}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("a gang that may not run in a: states = %v, want %v", got, want)
	}
	want = map[string]string{gang("early"): gangHasRoom, gang("late"): gangNoPlan}
	if got := build(pool(), cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("a gang that may: states = %v, want %v", got, want)
	}

	// A domain of 6 nodes started for a gang of 4 has room for a gang of 2
	// once that gang has its own.
	c := newCluster().domain("a", 6).v2().waiting("four", 4).waiting("two", 2).started("four", "a")
	snap = c.build()
	snap.WaitingGangs[1].Since = testutil.ReferenceTime.Add(-time.Hour)
	want = map[string]string{gang("four"): gangHasRoom, gang("two"): gangHasRoom}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("room left in a started domain: states = %v, want %v", got, want)
	}
}

func TestGangsThatMayRunOnDifferentDomainsArePlannedApart(t *testing.T) {
	// a is in zone west, b and c in zone east. east may run in zone east
	// only, so its domain is b, and any, which waits less long, gets a.
	c := newCluster()
	for _, node := range []string{"a-0", "a-1", "a-2", "a-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
	}
	for _, node := range []string{"b-0", "b-1", "b-2", "b-3", "c-0", "c-1", "c-2", "c-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": "east"}))
	}
	snap := c.instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		v2().waiting("east", 4).waiting("any", 4).build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	want := []string{"s2 b-0>c prod/east/engine/0@b", "s1 a-0>c prod/any/engine/0@a"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestGangsPlannedApartShareTheLimitsOfAPass(t *testing.T) {
	// a and c are in zone east, the others in zone west. east may run in
	// zone east only, so it is planned for apart from any, and first.
	pool := func(b ...string) *snapshot.ClusterSnapshot {
		c := newCluster()
		for _, domain := range []string{"a", "b", "c", "d", "e"} {
			zone := "west"
			if domain == "a" || domain == "c" {
				zone = "east"
			}
			for i := range 4 {
				c.b.WithNode(fmt.Sprintf("%s-%d", domain, i), testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: domain, "zone": zone}))
			}
		}
		c.instance("prod/w", "a-0")
		for _, node := range b {
			c.instance("prod/w", node)
		}
		snap := c.instance("prod/v", "e-0").
			occupant("c-0", 0).occupant("c-1", 0).occupant("c-2", 0).
			occupant("d-0", 0).occupant("d-1", 0).
			v2().waiting("east", 4).waiting("any", 4).build()
		snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
		snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
		return snap
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// w moved for east, so any gets e, which needs v gone, not b, which
	// needs the other Instance of w gone.
	want := []string{"w a-0>c prod/east/engine/0@a", "v e-0>d prod/any/engine/0@e"}
	if got := asked((&Policy{}).Evaluate(pool("b-0"), cfg)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
	cfg.Policies.DomainDefragmentation.MaxMoves = 1
	if got := asked((&Policy{}).Evaluate(pool("b-0"), cfg)); !slices.Equal(got, want[:1]) {
		t.Errorf("one move a pass: Alfred asks for %v, want %v", got, want[:1])
	}

	// With two moves per workload, b, which needs two more Instances of w
	// gone, is still out.
	cfg = requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	cfg.Policies.DomainDefragmentation.MaxMovesPerWorkload = 2
	snap := pool("b-0", "b-1")
	snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "v"}].Movable = false
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want[:1]) {
		t.Errorf("two moves per workload: Alfred asks for %v, want %v", got, want[:1])
	}
}

func TestTheMovesOfOneStepNeedQuotaTogether(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a needs s1 and s2 gone. Their queues could each admit one
	// replacement, out of the same four GPUs of their cohort.
	snap := newCluster().domain("a", 4).domain("c", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "a-1").
		occupant("c-0", 0).
		v2().waiting("gang", 4).
		queued("prod/s1", "one").queued("prod/s2", "two").build()
	snap.Kueue = kueue(map[string]int64{"one": 4, "two": 4})
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 2 {
		t.Fatalf("two queues in no cohort: Alfred asks for %v, want both moves", got)
	}
	for name, queue := range snap.Kueue.ClusterQueues {
		queue.Cohort = "tree"
		snap.Kueue.ClusterQueues[name] = queue
	}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("two queues of one cohort: Alfred asks for %v, want nothing", got)
	}
}

func TestAGangIsGivenOnlyNodesWhoseTaintsItsPodsTolerate(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	gpu := testutil.NodeTainted("gpu=true:NoSchedule")
	tolerant := []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}}
	pool := func(gang []corev1.Toleration) *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 4, gpu).domain("b", 4, gpu).
			instance("prod/s1", "a-0").occupant("b-0", 0).
			v2().waiting("gang", 4)
		c.b.ConfigureWorkload("prod/s1", func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].Tolerations = tolerant
		})
		snap := c.build()
		snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{Tolerations: gang}}
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(tolerant), cfg)); len(got) != 1 {
		t.Errorf("a gang that tolerates the taint: Alfred asks for %v, want the move", got)
	}
	if got := asked((&Policy{}).Evaluate(pool(nil), cfg)); len(got) != 0 {
		t.Errorf("a gang that does not: Alfred asks for %v, want nothing", got)
	}
}

func TestAGangBelowTheReclaimPriorityIsLeftAlone(t *testing.T) {
	cfg := requestConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	pool := func(priority int32) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupant("b-0", 0).
			v2().waiting("gang", 4).build()
		snap.WaitingGangs[0].Priority = priority
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(0), cfg)); len(got) != 1 {
		t.Errorf("a gang at the reclaim priority: Alfred asks for %v, want the move", got)
	}
	// Free nodes may hold pods of its own rank, which it would not preempt.
	if got := asked((&Policy{}).Evaluate(pool(-1), cfg)); len(got) != 0 {
		t.Errorf("a gang below it: Alfred asks for %v, want nothing", got)
	}
}

func TestAnInstanceMovesOnlyWhereItsTemplatesNodeAffinityLetsItRun(t *testing.T) {
	in := func(zone string) *corev1.Affinity {
		return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{zone}}},
			}},
		}}}
	}
	// s1 would move into b, the fuller domain, which is in zone west.
	pool := func(template *corev1.Affinity) *snapshot.ClusterSnapshot {
		c := newCluster()
		for _, node := range []string{"a-0", "a-1", "a-2", "a-3", "c-0", "c-1", "c-2", "c-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "zone": "east"}))
		}
		for _, node := range []string{"b-0", "b-1", "b-2", "b-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "b", "zone": "west"}))
		}
		snap := c.instance("prod/s1", "a-0").occupant("c-0", 0).
			occupant("b-0", 0).occupant("b-1", 0).occupant("b-2", 0).
			v2().waiting("gang", 4).build()
		comp := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "s1"}].Components[v1beta1.EngineComponent]
		comp.IR.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
		comp.IR.Spec.Runners[0].Template.Spec.Affinity = template
		// The pod was placed by an earlier move, into zone east: its own
		// affinity says nothing about where a replacement may run.
		comp.Instances[0].Pods[0].RequiredNodeAffinity = in("east").NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		return snap
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	for name, tc := range map[string]struct {
		template *corev1.Affinity
		want     []string
	}{
		"a template with no affinity":   {nil, []string{"s1 a-0>b prod/gang/engine/0@a"}},
		"a template for zone east":      {in("east"), []string{"s1 a-0>c prod/gang/engine/0@a"}},
		"a template for a zone of none": {in("north"), nil},
	} {
		if got := asked((&Policy{}).Evaluate(pool(tc.template), cfg)); !slices.Equal(got, tc.want) {
			t.Errorf("%s: Alfred asks for %v, want %v", name, got, tc.want)
		}
	}
}

func TestAStartedDomainTakesOnlyTheMovesItHasLeftForItsGang(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	cfg.Policies.DomainDefragmentation.MaxMoves = 3
	cfg.Policies.DomainDefragmentation.MaxDomainsPerGang = 1
	// m still needs x and y gone.
	pool := func(moves int) *snapshot.ClusterSnapshot {
		c := newCluster().domain("m", 4).domain("r", 4).
			instance("prod/x", "m-0").instance("prod/y", "m-1").occupant("r-0", 0).
			v2().waiting("gang", 4)
		for range moves {
			c.started("gang", "m")
		}
		return c.build()
	}
	if got := asked((&Policy{}).Evaluate(pool(1), cfg)); len(got) != 2 {
		t.Errorf("one move so far: Alfred asks for %v, want both moves", got)
	}
	if got := asked((&Policy{}).Evaluate(pool(2), cfg)); len(got) != 0 {
		t.Errorf("two moves so far: Alfred asks for %v, want nothing: one move is left, and the step needs two", got)
	}
}

func TestLackingQuotaIsReportedOnlyWhereItKeptADomainFromAGang(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// s1 could free a, in zone west, but its queue admits nothing. The gang
	// east may run in zone east only, where nothing can move.
	c := newCluster()
	for _, node := range []string{"a-0", "a-1", "a-2", "a-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
	}
	for _, node := range []string{"b-0", "b-1", "b-2", "b-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "b", "zone": "east"}))
	}
	snap := c.instance("prod/s1", "a-0").occupant("b-0", 0).
		v2().waiting("any", 4).waiting("east", 4).queued("prod/s1", "lq").build()
	snap.WaitingGangs[1].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	snap.Kueue = kueue(map[string]int64{"lq": 0})
	want := map[string]string{"prod/any/engine/0": gangNoQuota, "prod/east/engine/0": gangNoPlan}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestAReplacementTakesOnlyNodesThatAreFreeNow(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// The gang needs d, where pair holds two nodes. t has one free node and
	// one whose pod terminates: the gang could count on it, pair's
	// replacement cannot.
	pool := func() *cluster {
		return newCluster().domain("d", 4).domain("t", 2).
			instance("prod/pair", "d-0", "d-1").occupant("t-1", 100).
			v2().waiting("gang", 4)
	}
	if got := asked((&Policy{}).Evaluate(pool().terminating("t-1").build(), cfg)); len(got) != 0 {
		t.Errorf("a node of t still holds a pod: Alfred asks for %v, want nothing", got)
	}
	// A second gang, planned for apart, finds t with no room either.
	snap := pool().terminating("t-1").waiting("later", 4).build()
	snap.WaitingGangs[1].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{domainLabel: "d"}}}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("two gangs: Alfred asks for %v, want nothing", got)
	}
	snap = pool().build()
	snap.Nodes["t-1"].OtherOccupants = nil
	want := []string{"pair d-0>t prod/gang/engine/0@d"}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Errorf("both nodes of t are free: Alfred asks for %v, want %v", got, want)
	}
}

func TestADomainTakesItsDailyMovesForAGangHoweverItIsFreed(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	cfg.Policies.DomainDefragmentation.MaxMoves = 3
	// d still needs x and y gone. Two moves out of d were asked for early.
	pool := func() *cluster {
		return newCluster().domain("d", 4).domain("r", 4).
			instance("prod/x", "d-0").instance("prod/y", "d-1").occupant("r-0", 0).
			v2().waiting("early", 4).started("early", "d").started("early", "d")
	}
	if got := asked((&Policy{}).Evaluate(pool().build(), cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing: one move is left for the gang in d, the step needs two", got)
	}
	// Another gang of the size has all its moves left there.
	want := []string{"x d-0>r prod/late/engine/0@d", "y d-1>r prod/late/engine/0@d"}
	if got := asked((&Policy{}).Evaluate(pool().waiting("late", 4).build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("a second gang: Alfred asks for %v, want %v", got, want)
	}
}

func TestGangsOfDifferentSizesGetDifferentNodesOfOneDomain(t *testing.T) {
	cfg := requestConfig()
	// Every node of d holds a single Instance, and each has a domain of one
	// node to move to. Only d can hold a gang.
	pool := func(nodes int) *snapshot.ClusterSnapshot {
		c := newCluster().domain("d", nodes)
		for i := range nodes {
			c.domain(fmt.Sprintf("t%d", i), 1).instance(fmt.Sprintf("prod/x%d", i), fmt.Sprintf("d-%d", i))
		}
		snap := c.v2().waiting("three", 3).waiting("two", 2).build()
		snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
		return snap
	}
	gangs := func(moves []string) map[string]int {
		count := map[string]int{}
		for _, move := range moves {
			count[move[strings.LastIndex(move, " ")+1:]]++
		}
		return count
	}
	// Four nodes seat the gang of 3 and leave one.
	want := map[string]int{"prod/three/engine/0@d": 3}
	if got := gangs(asked((&Policy{}).Evaluate(pool(4), cfg))); !maps.Equal(got, want) {
		t.Errorf("d of 4 nodes: moves per gang = %v, want %v", got, want)
	}
	// Five would seat both. The plan frees room for one gang of each size,
	// which three nodes are, so the gang of 2 waits for a later pass.
	if got := gangs(asked((&Policy{}).Evaluate(pool(5), cfg))); !maps.Equal(got, want) {
		t.Errorf("d of 5 nodes: moves per gang = %v, want %v", got, want)
	}
}

func TestAGangWithRoomElsewhereFinishesNoDomain(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	gang := func(name string) string { return "prod/" + name + "/engine/0" }
	// m was started for the gang and still needs y gone, which could go to
	// q. r has room for the gang.
	c := newCluster().domain("m", 4).domain("q", 2).domain("r", 4).
		instance("prod/y", "m-0").occupant("q-0", 0).
		v2().waiting("gang", 4).started("gang", "m")
	snap := c.build()
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
	if got, want := build(snap, cfg)[testPool].gangs, map[string]string{gang("gang"): gangHasRoom}; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	// A gang takes the room of a domain started for it before other room:
	// m, though r is tighter. The other gang may run in r's zone only.
	c = newCluster()
	for i := range 5 {
		c.b.WithNode(fmt.Sprintf("m-%d", i), testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "m", "zone": "west"}))
	}
	for i := range 4 {
		c.b.WithNode(fmt.Sprintf("r-%d", i), testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "r", "zone": "east"}))
	}
	snap = c.v2().waiting("gang", 4).waiting("east", 4).started("gang", "m").build()
	snap.WaitingGangs[1].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	want := map[string]string{gang("gang"): gangHasRoom, gang("east"): gangHasRoom}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestRoomGivenToAGangTakesNoReplacement(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// first takes r. b is one move away from room for second, and that move
	// has room only in r.
	snap := newCluster().domain("b", 4).domain("r", 4).
		instance("prod/z", "b-0").
		v2().waiting("first", 4).waiting("second", 4).build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

func TestADomainAReplacementLandsInGivesNoInstance(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// t has three free nodes, and five once y is gone. r has room for y.
	pool := func() *cluster {
		return newCluster().domain("a", 2).domain("t", 6).domain("r", 3).
			instance("prod/x", "a-0").instance("prod/y", "t-0", "t-1").
			occupant("t-5", 100).occupant("r-0", 100).
			v2().waiting("gang", 4)
	}
	if got := asked((&Policy{}).Evaluate(pool().build(), cfg)); !slices.Equal(got, []string{"y t-0>r prod/gang/engine/0@t"}) {
		t.Fatalf("no move in flight: Alfred asks for %v, want y out of t", got)
	}
	// x is on its way into t: four nodes would still be free with y gone,
	// and t gives nothing while it takes x.
	if got := asked((&Policy{}).Evaluate(pool().migratingTo("prod/x", "t").build(), cfg)); len(got) != 0 {
		t.Errorf("x lands in t: Alfred asks for %v, want nothing", got)
	}
}

func TestQuotaThatKeptADomainFromBeingFinishedStaysReported(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// m was started for the gang. x is leaving it, so it takes no new step,
	// and y, which must still go, has no quota for its replacement.
	snap := newCluster().domain("m", 4).domain("r", 4).
		instance("prod/x", "m-0").instance("prod/y", "m-1").
		occupant("r-0", 0).occupant("r-1", 0).
		v2().waiting("gang", 4).started("gang", "m").migrating("prod/x").
		queued("prod/y", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": 0})
	want := map[string]string{"prod/gang/engine/0": gangNoQuota}
	if got := build(snap, cfg)[testPool].gangs; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestRoomAReplacementMustStillTakeIsNoGangsRoom(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// c has four free nodes, and x is on its way into one of them.
	pool := func() *cluster {
		return newCluster().domain("a", 2).domain("c", 4).instance("prod/x", "a-0").v2().waiting("gang", 4)
	}
	gang := "prod/gang/engine/0"
	if got := build(pool().build(), cfg)[testPool].gangs[gang]; got != gangHasRoom {
		t.Fatalf("no move in flight: state = %q, want %q", got, gangHasRoom)
	}
	if got := build(pool().migratingTo("prod/x", "c").build(), cfg)[testPool].gangs[gang]; got != gangNoPlan {
		t.Errorf("x lands in c: state = %q, want %q", got, gangNoPlan)
	}
}

func TestAnInstanceWithAPodLargerThanAWholeNodeStaysWhereItIs(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a-0 has twice the GPUs of the pool's other nodes.
	pool := func(gpus int64) *snapshot.ClusterSnapshot {
		c := newCluster()
		c.b.WithNode("a-0", testPool, 2*nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
		for _, node := range []string{"a-1", "a-2", "a-3", "b-0", "b-1", "b-2", "b-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1]}))
		}
		snap := c.instance("prod/big", "a-0").occupant("b-0", 0).v2().waiting("gang", 4).build()
		pods := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "big"}].Components[v1beta1.EngineComponent].Instances[0].Pods
		pods[0].GPUs = gpus
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(nodeGPUs), cfg)); len(got) != 1 {
		t.Errorf("a pod that fits a whole node: Alfred asks for %v, want the move", got)
	}
	// No free node of b could hold it.
	if got := asked((&Policy{}).Evaluate(pool(2*nodeGPUs), cfg)); len(got) != 0 {
		t.Errorf("a pod larger than a whole node: Alfred asks for %v, want nothing", got)
	}
}

func TestAStepOfInstancesInSeveralQueuesNeedsQuotaInEach(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a needs p and q gone. Each has a pod in queue one and a pod in queue
	// two, so the plan does not know their quota, and each queue could
	// admit the pod of one of them.
	pool := func(headroom int64) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("c", 3).domain("d", 3).
			instance("prod/p", "a-0", "a-1").instance("prod/q", "a-2", "a-3").
			occupant("c-0", 0).occupant("d-0", 0).
			v2().waiting("gang", 4).build()
		for _, name := range []string{"p", "q"} {
			pods := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: name}].Components[v1beta1.EngineComponent].Instances[0].Pods
			pods[0].KueueQueue, pods[1].KueueQueue = "one", "two"
		}
		snap.Kueue = kueue(map[string]int64{"one": headroom, "two": headroom})
		return snap
	}
	if got := asked((&Policy{}).Evaluate(pool(2*nodeGPUs), cfg)); len(got) != 2 {
		t.Errorf("room for both in each queue: Alfred asks for %v, want both moves", got)
	}
	snap := pool(nodeGPUs)
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("room for one in each queue: Alfred asks for %v, want nothing", got)
	}
	if got := build(snap, cfg)[testPool].gangs["prod/gang/engine/0"]; got != gangNoQuota {
		t.Errorf("state = %q, want %q", got, gangNoQuota)
	}
}

func TestADomainNoGangMayTakeAStepOutOfIsLeftToTheNextPlan(t *testing.T) {
	cfg, spent := capped()
	cfg.Policies.DomainDefragmentation.MaxDomainsPerGang = 3
	// d, e and f are each one move away from room for the gang. It may ask
	// for no more moves out of d and e, the first two the plans free.
	c := spent(spent(newCluster().domain("d", 4).domain("e", 4).domain("f", 4).domain("r", 4).
		instance("prod/x", "d-0").instance("prod/y", "e-0").instance("prod/z", "f-0").
		occupant("r-0", 0).
		v2().waiting("gang", 4), "gang", "d"), "gang", "e")
	got := asked((&Policy{}).Evaluate(c.build(), cfg))
	if len(got) != 1 || !strings.HasPrefix(got[0], "z f-0>") || !strings.HasSuffix(got[0], " prod/gang/engine/0@f") {
		t.Errorf("Alfred asks for %v, want prod/z out of f for the gang", got)
	}
}

func TestADomainStartedForAGangThatMayNotRunThereIsNotFinishedForIt(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a, in zone west, was started for the gang and needs y gone. The gang
	// may run in zone east only.
	c := newCluster()
	for _, node := range []string{"a-0", "a-1", "a-2", "a-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a", "zone": "west"}))
	}
	for _, node := range []string{"r-0", "r-1", "r-2", "r-3"} {
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "r", "zone": "east"}))
	}
	snap := c.instance("prod/y", "a-0").occupant("r-0", 0).
		v2().waiting("gang", 4).started("gang", "a").build()
	snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

func (c *cluster) immovable(workloads ...string) *cluster {
	for _, workload := range workloads {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) { w.Movable = false })
	}
	return c
}

// The limit of domains per gang must hold while a node of a domain started
// for the gang empties for a reason of its own.
func TestTheDomainLimitHoldsWhileAStartedDomainHasALeavingNode(t *testing.T) {
	limitReached := map[string]int{"prod/gang/engine/0@m": 1, "prod/gang/engine/0@x": 1}
	for name, pool := range map[string]*cluster{
		// m-1 holds a pod outside OME that terminates. m cannot be finished: prod/fixed may not move.
		"a pod outside OME terminates in m": newCluster().domain("m", 4).domain("b", 4).domain("r", 4).
			instance("prod/fixed", "m-0").immovable("prod/fixed").occupant("m-1", 100).terminating("m-1").
			instance("prod/z", "b-0").instance("prod/big", "r-0", "r-1"),
		// prod/x really leaves m for the gang, but prod/fixed keeps m from ever fitting it.
		"a move for the gang is in flight in m, m cannot be finished": newCluster().domain("m", 4).domain("b", 4).domain("r", 4).
			instance("prod/fixed", "m-0").immovable("prod/fixed").instance("prod/x", "m-1").migrating("prod/x").
			instance("prod/z", "b-0").instance("prod/big", "r-0", "r-1"),
	} {
		cfg := requestConfig()
		cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
		snap := pool.v2().waiting("gang", 4).build()
		snap.BeneficiaryMoves = limitReached
		for _, move := range asked((&Policy{}).Evaluate(snap, cfg)) {
			if !strings.HasSuffix(move, "@m") {
				t.Errorf("%s: Alfred asks for %q: a third domain for a gang that got its %d", name, move, cfg.Policies.DomainDefragmentation.MaxDomainsPerGang)
			}
		}
	}
}

// A step whose replacements exceed a queue's quota must not hide the plan
// that needs no quota.
func TestAStepWithoutQuotaDoesNotStarveTheGang(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "a-1").
		instance("prod/t1", "b-0").instance("prod/t2", "b-1").
		occupant("c-0", 100).
		v2().waiting("gang", 4).queued("prod/s1", "lq").queued("prod/s2", "lq")
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	snap := c.build()
	snap.Kueue = kueue(map[string]int64{"lq": 4})
	// Emptying a needs 8 GPUs of quota and lq has 4. Emptying b needs none.
	got := asked((&Policy{}).Evaluate(snap, cfg))
	if len(got) != 2 || !strings.HasPrefix(got[0], "t1 b-0>") || !strings.HasPrefix(got[1], "t2 b-1>") {
		t.Errorf("Alfred asks for %v, want prod/t1 and prod/t2 out of b", got)
	}
}

// The second plan must work only for the gangs the first plan left unserved.
func TestASmallerGangIsServedBesideADomainBeingFinished(t *testing.T) {
	c := newCluster().domain("m", 4).domain("n", 4).domain("p", 4)
	for i := 1; i <= 7; i++ {
		c.domain("a"+string(rune('0'+i)), 1)
	}
	c.instance("prod/x", "m-0").instance("prod/y1", "m-1").instance("prod/y2", "m-2").instance("prod/y3", "m-3").
		instance("prod/z1", "n-0").instance("prod/z2", "n-1").instance("prod/z3", "n-2").
		instance("prod/w", "p-0").occupant("p-1", 100).occupant("p-2", 100).
		v2().waiting("g4", 4).waiting("g2", 2).migrating("prod/x")
	got := asked((&Policy{}).Evaluate(c.build(), requestConfig()))
	// m is finished for g4 with three moves. One more move (prod/w out of p,
	// or one of prod/z out of n) makes room for g2.
	if !slices.ContainsFunc(got, func(move string) bool { return strings.Contains(move, " prod/g2/engine/0@") }) {
		t.Errorf("Alfred asks for %v, want a move for prod/g2 as well", got)
	}
}

// A node that an Instance in flight is leaving counts once.
func TestANodeBeingLeftCountsOnce(t *testing.T) {
	c := newCluster().domain("a", 4).domain("c", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "a-1").
		occupant("c-0", 100).
		v2().waiting("gang", 4).migrating("prod/s1").terminating("a-0")
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// s1 drains: its replacement serves and its pod terminates. a will have
	// three free nodes, so s2 must still leave.
	l := buildLayouts(c.build(), cfg)[testPool]
	if l.leaving["a"] != 1 {
		t.Errorf("leaving nodes of a = %d, want 1", l.leaving["a"])
	}
	// a is the source of a move that was asked for no gang: it is left
	// alone until that move has ended.
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

// A free node stays free while the reclaimable pod on it terminates: the
// domain still takes work, and is not read as a domain being emptied.
func TestATerminatingReclaimablePodKeepsItsNodeFree(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{8}
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	pool := func() *cluster {
		c := newCluster().domain("b", 8).domain("m", 8).domain("r", 8)
		for i := 0; i < 5; i++ {
			c.instance("prod/m"+string(rune('0'+i)), "m-"+string(rune('0'+i)))
		}
		for i := 0; i < 3; i++ {
			c.instance("prod/r"+string(rune('0'+i)), "r-"+string(rune('0'+i)))
		}
		return c.instance("prod/z", "b-0").occupant("m-7", -1).v2().waiting("gang", 8)
	}
	want := []string{"z b-0>m prod/gang/engine/0@b"}
	if got := asked((&Policy{}).Evaluate(pool().build(), cfg)); !slices.Equal(got, want) {
		t.Fatalf("the reclaimable pod runs: Alfred asks for %v, want %v", got, want)
	}
	if got := asked((&Policy{}).Evaluate(pool().terminating("m-7").build(), cfg)); !slices.Equal(got, want) {
		t.Errorf("the reclaimable pod terminates: Alfred asks for %v, want %v", got, want)
	}
	l := buildLayouts(pool().terminating("m-7").build(), cfg)[testPool]
	if !slices.Contains(l.free["m"], "m-7") || l.leaving["m"] != 0 {
		t.Errorf("free nodes of m = %v, leaving = %d; want m-7 free and nothing leaving", l.free["m"], l.leaving["m"])
	}
}

// Room is taken by the gang it is being made for: a smaller gang that waits
// beside it needs room of its own.
func TestRoomMadeForAGangIsNotRoomForASmallerGangToo(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).domain("c1", 1).domain("c2", 1).
		instance("prod/s1", "a-0").instance("prod/s2", "a-1").instance("prod/s3", "a-2").
		instance("prod/w", "b-0").occupant("b-1", 100).occupant("b-2", 100).
		v2().waiting("g4", 4).waiting("g2", 2)
	for _, workload := range []string{"prod/s1", "prod/s2", "prod/s3"} {
		c.migrating(workload)
	}
	// a is being emptied for g4: its three Instances are in flight and one
	// node is free. No domain has two free nodes for g2. One move, prod/w out
	// of b, would make them; otherwise g2 takes two nodes of a as they free.
	snap := c.build()
	snap.WaitingGangs[0].Since = snap.WaitingGangs[0].Since.Add(-time.Hour)
	got := asked((&Policy{}).Evaluate(snap, requestConfig()))
	if !slices.ContainsFunc(got, func(move string) bool { return strings.Contains(move, " prod/g2/engine/0@") }) {
		t.Errorf("Alfred asks for %v, want a move for prod/g2: the room in a is for prod/g4, which waits longer", got)
	}
}

// A gang that had its domains for the day is not served for ever in them.
func TestAGangAtItsLimitIsNotServedForEver(t *testing.T) {
	c := newCluster().domain("m", 4).domain("n", 4).domain("r", 4).
		instance("prod/late", "m-0").instance("prod/later", "n-0").
		instance("prod/big", "r-0", "r-1").
		v2().waiting("gang", 4)
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	snap := c.build()
	// m and n were emptied for the gang earlier today, with 30 moves in all.
	// No move is in flight. The gang did not start, and other work landed
	// in m and n since.
	snap.BeneficiaryMoves = map[string]int{"prod/gang/engine/0@m": 14, "prod/gang/engine/0@n": 16}
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing: the gang got its %d domains today and waits for an operator", got, cfg.Policies.DomainDefragmentation.MaxDomainsPerGang)
	}
}

// Four plans without quota must not hide the fifth, which needs none.
func TestFourStepsWithoutQuotaDoNotStarveTheGang(t *testing.T) {
	c := newCluster()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		c.domain(name, 4).instance("prod/"+name+"1", name+"-0").instance("prod/"+name+"2", name+"-1")
		if name != "e" {
			c.queued("prod/"+name+"1", "lq").queued("prod/"+name+"2", "lq")
		}
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	snap := c.v2().waiting("gang", 4).build()
	snap.Kueue = kueue(map[string]int64{"lq": 4})
	// lq can admit one replacement. Emptying a, b, c or d needs two. Emptying
	// e needs no quota.
	got := asked((&Policy{}).Evaluate(snap, cfg))
	if len(got) != 2 || !strings.HasPrefix(got[0], "e1 e-0>") || !strings.HasPrefix(got[1], "e2 e-1>") {
		t.Errorf("Alfred asks for %v, want prod/e1 and prod/e2 out of e", got)
	}
}

// The gangs of one pass share the move limit.
func TestTheGangsOfAPassShareTheMoveLimit(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.MaxMoves = 1
	c := twoBlocked().v2().waiting("g0", 4).waiting("g1", 4)
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 1 {
		t.Errorf("Alfred asks for %v, want one move: the limit is one move a pass", got)
	}
}

// Room goes to the gang it fits tightest, so a larger gang keeps its own.
func TestAGangIsGivenTheTightestRoom(t *testing.T) {
	c := newCluster().domain("x", 4).domain("y", 2).domain("z", 4).
		instance("prod/z", "z-0").
		v2().waiting("g2", 2).waiting("g4", 4)
	snap := c.build()
	snap.WaitingGangs[0].Since = snap.WaitingGangs[0].Since.Add(-time.Hour)
	// g2 waits longest and fits y. Given x instead, it would leave g4 none,
	// and prod/z would have to leave z for g4.
	if got := asked((&Policy{}).Evaluate(snap, requestConfig())); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing: g2 fits y and g4 fits x", got)
	}
}

// A migration that makes no progress stops counting as room.
func TestAStuckMigrationLeavesNoNode(t *testing.T) {
	c := newCluster().domain("a", 4).instance("prod/svc", "a-0")
	c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{UUID: "u", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-time.Hour)}}
	})
	l := buildLayouts(c.build(), testConfig())[testPool]
	if len(l.leaving) != 0 {
		t.Errorf("leaving nodes = %v, want none: the request is an hour old and has no replacement", l.leaving)
	}
}

// The replacements of one step need quota together.
func TestTheMovesOfAStepNeedQuotaTogether(t *testing.T) {
	pool := func() *cluster {
		return newCluster().domain("m", 4).domain("c", 4).
			instance("prod/y1", "m-0").instance("prod/y2", "m-1").
			occupant("c-0", 100).
			v2().waiting("gang", 4).queued("prod/y1", "lq").queued("prod/y2", "lq")
	}
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	for gpus, want := range map[int64][]string{
		8: {"y1 m-0>c prod/gang/engine/0@m", "y2 m-1>c prod/gang/engine/0@m"},
		7: nil,
	} {
		snap := pool().build()
		snap.Kueue = kueue(map[string]int64{"lq": gpus})
		if got := asked((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
			t.Errorf("%d GPUs of quota: Alfred asks for %v, want %v", gpus, got, want)
		}
	}
}

// Only the Component that migrates leaves.
func TestOnlyTheMigratingComponentLeaves(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).instance("prod/svc", "a-0")
	c.b.WithMultiPodInstance("prod/svc", v1beta1.DecoderComponent, constants.OMENative, nodeGPUs, "b-0")
	c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{UUID: "u", Component: v1beta1.DecoderComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second)}}
	})
	l := buildLayouts(c.build(), testConfig())[testPool]
	if want := map[string]int{"b": 1}; !maps.Equal(l.leaving, want) {
		t.Errorf("leaving nodes = %v, want %v", l.leaving, want)
	}
}

// Every GPU pod of a mover must tolerate the taints of its target.
func TestEveryPodOfAGangMoverMustTolerateTheTaint(t *testing.T) {
	const blue = "team=blue:NoSchedule"
	c := newCluster().domain("a", 4).domain("b", 4, testutil.NodeTainted(blue)).
		instance("prod/pair", "a-0", "a-1").
		instance("prod/blue1", "b-0").instance("prod/blue2", "b-1")
	c.b.ConfigureWorkload("prod/pair", func(w *snapshot.Workload) {
		w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].Tolerations = []corev1.Toleration{{Key: "team", Operator: corev1.TolerationOpExists}}
	})
	l := buildLayouts(c.build(), testConfig())[testPool]
	i := slices.IndexFunc(l.domains["a"].Units, func(u plan.Unit) bool { return u.Key == "prod/pair/engine/0" })
	if i < 0 {
		t.Fatalf("no unit prod/pair: %v", unitKeys(l))
	}
	if got, want := l.domains["a"].Units[i].Only, map[string]bool{"a": true}; !maps.Equal(got, want) {
		t.Errorf("domains prod/pair may move to = %v, want %v: its worker does not tolerate %s", got, want, blue)
	}
}

// Finishing one domain started for a gang moves no work into another
// that is still being emptied for it.
func TestFinishingADomainMovesNoWorkIntoADomainBeingEmptied(t *testing.T) {
	// m and n were started for the gang. prod/x is leaving n, which
	// prod/fixed keeps from fitting the gang. prod/y, the last Instance of
	// m, could only move into n.
	c := newCluster().domain("m", 4).domain("n", 4).
		instance("prod/y", "m-0").
		instance("prod/x", "n-0").migrating("prod/x").instance("prod/fixed", "n-1").
		v2().waiting("gang", 4).started("gang", "m").started("gang", "n")
	c.b.ConfigureWorkload("prod/fixed", func(w *snapshot.Workload) { w.Movable = false })
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	if got := asked((&Policy{}).Evaluate(c.build(), cfg)); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
}

func TestARequestCarriesTheConfiguredPlacementTimeout(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.PlacementTimeoutSeconds = 90
	got := (&Policy{}).Evaluate(blocked().v2().waiting("gang", 4).build(), cfg)
	if len(got) == 0 || !got[0].Executable || got[0].PlacementTimeout != 90*time.Second {
		t.Fatalf("candidates = %+v, want a request with a placement timeout of 90 s", got)
	}
}

func TestNoRequestWhileTheExecutorIsUnavailable(t *testing.T) {
	snap := blocked().v2().waiting("gang", 4).build()
	snap.OMENativeExecutor.Available = false
	got := (&Policy{}).Evaluate(snap, requestConfig())
	if len(got) == 0 || len(asked(got)) != 0 {
		t.Errorf("candidates = %+v, want the plan reported and nothing asked", got)
	}
}

func TestTwoPoolsDrawOnOneQueue(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// Each pool has a gang one move away from a domain, and the queue of
	// both movers could admit one replacement.
	c := newCluster().domain("a", 4).domain("b", 4).instance("prod/s1", "a-0").occupant("b-0", 0)
	for _, node := range []string{"x-0", "x-1", "x-2", "x-3", "y-0", "y-1", "y-2", "y-3"} {
		c.b.WithNode(node, "other-pool", nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1]}))
	}
	snap := c.instance("prod/s2", "x-0").occupant("y-0", 0).
		v2().waiting("g0", 4).waiting("g1", 4).queued("prod/s1", "lq").queued("prod/s2", "lq").build()
	snap.WaitingGangs[1].GPUPool = "other-pool"
	snap.Kueue = kueue(map[string]int64{"lq": nodeGPUs})
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 1 {
		t.Errorf("Alfred asks for %v, want one move", got)
	}
	snap.Kueue = kueue(map[string]int64{"lq": 2 * nodeGPUs})
	if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 2 {
		t.Errorf("room for two: Alfred asks for %v, want both moves", got)
	}
}

func TestWhatTakesAndGivesWorkInAPlan(t *testing.T) {
	sites := func() []site {
		return []site{
			{Domain: plan.Domain{Name: "a", Free: 3, Units: []plan.Unit{{Key: "x", Owner: "x", Size: 1}}}, now: 3},
			{Domain: plan.Domain{Name: "b", Free: 3, Units: []plan.Unit{{Key: "y", Owner: "y", Size: 1}}}, now: 3},
			{Domain: plan.Domain{Name: "c", Free: 2}, now: 2},
		}
	}
	serve := func(edit func(*serving)) *serving {
		s := &serving{
			cfg:   &config.DomainDefragmentation{MaxMoves: 10, MaxMovesPerWorkload: 1},
			sizes: []int{4}, sites: sites(), owners: map[string]int{}, claims: &claims{held: map[string]int64{}},
		}
		if edit != nil {
			edit(s)
		}
		return s
	}
	any := donor{}
	if got := serve(nil).planSteps(4, 2, any, nil); len(got) != 2 {
		t.Fatalf("plan = %+v, want both domains freed", got)
	}
	for name, tc := range map[string]struct {
		edit   func(*serving)
		donor  donor
		barred map[string]bool
		gangs  int
		want   []string
	}{
		"one gang waits":                   {nil, any, nil, 1, []string{"x"}},
		"a pass that asked for nine moves": {func(s *serving) { s.moves = 9 }, any, nil, 2, []string{"x"}},
		"a takes a replacement":            {func(s *serving) { s.sites[0].spent = true }, any, nil, 2, []string{"y"}},
		"a starts no step":                 {func(s *serving) { s.sites[0].closed = true }, any, nil, 2, []string{"y"}},
		"a is left out":                    {nil, any, map[string]bool{"a": true}, 2, []string{"y"}},
		"the gangs may run in b only":      {nil, donor{allowed: map[string]bool{"b": true}}, nil, 2, []string{"y"}},
		"c has room for one replacement":   {func(s *serving) { s.sites[2].now = 1 }, any, nil, 2, []string{"x"}},
		"gangs took the room of b and c":   {func(s *serving) { s.sites[1].Free, s.sites[2].Free = 0, 0 }, donor{allowed: map[string]bool{"a": true}}, nil, 2, nil},
		"x moved once already":             {func(s *serving) { s.owners["x"] = 1 }, donor{allowed: map[string]bool{"a": true}}, nil, 2, nil},
		"a pass that asked for ten moves":  {func(s *serving) { s.moves = 10 }, any, nil, 2, nil},
		"x lacks quota beside what is held": {func(s *serving) {
			s.claims.held["q"] = 1
			s.sites[0].Units[0].Draws = []plan.Draw{{Quota: "q", Cost: 4, Ceiling: 4}}
		}, any, nil, 2, []string{"y"}},
		// a is closed and has one node that is only about to be free: a
		// plan that finishes it counts that node, and frees nothing else.
		"a is being finished": {func(s *serving) { s.sites[0].closed, s.sites[0].now = true, 2 }, donor{finish: "a"}, nil, 1, []string{"x"}},
	} {
		var got []string
		for _, move := range serve(tc.edit).planSteps(4, tc.gangs, tc.donor, tc.barred) {
			got = append(got, move.Unit)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: the plan moves %v, want %v", name, got, tc.want)
		}
	}
	// A plan that starts a domain does not count the node of a that is
	// only about to be free.
	s := serve(func(s *serving) { s.sites[0].now = 2 })
	if got := s.planSteps(4, 1, donor{allowed: map[string]bool{"a": true}}, nil); len(got) != 0 {
		t.Errorf("a has two nodes free now: plan = %+v, want none", got)
	}
}

func TestWhatAStepLeavesBehind(t *testing.T) {
	s := &serving{
		cfg: &config.DomainDefragmentation{MaxMoves: 10, MaxMovesPerWorkload: 1},
		sites: []site{
			{Domain: plan.Domain{Name: "a", Free: 3, Units: []plan.Unit{
				{Key: "x", Owner: "w", Size: 2, Draws: []plan.Draw{{Quota: "q", Cost: 8, Ceiling: 16}}},
				{Key: "x2", Owner: "w", Size: 1},
			}}, now: 3},
			{Domain: plan.Domain{Name: "b", Free: 3, Units: []plan.Unit{{Key: "y", Owner: "v", Size: 1}}}, now: 3},
		},
		owners: map[string]int{}, claims: &claims{held: map[string]int64{}},
	}
	gang := snapshot.WaitingGang{Workload: types.NamespacedName{Namespace: "prod", Name: "gang"}, Component: v1beta1.EngineComponent, Nodes: 4}
	got := s.commit(gang, []plan.Move{{Unit: "x", Owner: "w", Size: 2, From: "a", To: "b"}})
	if len(got) != 1 || got[0].beneficiary.String() != "prod/gang/engine/0@a" || got[0].Step != 0 || s.steps != 1 || s.moves != 1 {
		t.Fatalf("requests = %+v after %d steps and %d moves; want one for the gang and a in step 0", got, s.steps, s.moves)
	}
	// a had 3 free nodes and gets 2 more: the gang takes 4, and a takes no
	// work. b gives up 2 of its 3 and gives no work. w moved once, so its
	// other Instance stays.
	want := []site{
		{Domain: plan.Domain{Name: "a", Free: 1, Units: []plan.Unit{}}, now: 3, closed: true},
		{Domain: plan.Domain{Name: "b", Free: 1, Units: []plan.Unit{{Key: "y", Owner: "v", Size: 1}}}, now: 1, spent: true},
	}
	if !reflect.DeepEqual(s.sites, want) {
		t.Errorf("sites = %+v, want %+v", s.sites, want)
	}
	if got, want := s.claims.held, map[string]int64{"q": 8}; !maps.Equal(got, want) {
		t.Errorf("claims = %v, want %v", got, want)
	}
	if got := s.commit(gang, []plan.Move{{Unit: "y", Owner: "v", Size: 1, From: "b", To: "a"}}); got[0].Step != 1 {
		t.Errorf("the next step is numbered %d, want 1", got[0].Step)
	}
}

func TestTheQuotaAMoveInFlightHolds(t *testing.T) {
	s1 := types.NamespacedName{Namespace: "prod", Name: "s1"}
	quota := "queue/cq-lq " + constants.NvidiaGPUResourceType
	one := map[string]int64{quota: nodeGPUs}
	pool := func() (*snapshot.ClusterSnapshot, *snapshot.Component) {
		snap := newCluster().domain("a", 4).domain("c", 4).
			instance("prod/s1", "a-0").migratingTo("prod/s1", "c", 1).queued("prod/s1", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": 8})
		return snap, snap.Workloads[s1].Components[v1beta1.EngineComponent]
	}
	check := func(name string, snap *snapshot.ClusterSnapshot, want map[string]int64, unsized bool) {
		t.Helper()
		if got := pending(snap); !maps.Equal(got.held, want) || got.unsized != unsized {
			t.Errorf("%s: pending = %v, unsized %t; want %v, unsized %t", name, got.held, got.unsized, want, unsized)
		}
	}
	snap, _ := pool()
	check("no replacement yet", snap, one, false)
	// The snapshot no longer holds the node of the source: its pod asks for
	// some GPU resource of its queue.
	delete(snap.Nodes, "a-0")
	check("the node of the source is gone", snap, one, false)

	// The replacement exists and Kueue has not admitted it. With pods of the
	// source gone, its own pods say what it needs.
	snap, comp := pool()
	surge := &snapshot.Instance{Index: 1, Pods: []snapshot.PodInfo{{Namespace: "prod", GPUs: nodeGPUs, KueueQueue: "lq"}}}
	comp.Instances = append(comp.Instances, surge)
	check("a replacement that is not admitted", snap, one, false)
	comp.Instances[0].Pods = nil
	check("the pods of the source are gone", snap, one, false)
	// The side that shows more pods says what the replacement needs.
	surge.Pods = append(surge.Pods, surge.Pods[0])
	check("a replacement of two pods", snap, map[string]int64{quota: 2 * nodeGPUs}, false)
	surge.Pods = surge.Pods[:1]
	// Read from one pod of an Instance that asks for three, the claim is
	// for three. Read from two, it rounds up.
	surge.DesiredPods = 3
	check("one pod of three is read", snap, map[string]int64{quota: 3 * nodeGPUs}, false)
	surge.Pods = []snapshot.PodInfo{{Namespace: "prod", GPUs: 1, KueueQueue: "lq"}, {Namespace: "prod", GPUs: 2, KueueQueue: "lq"}}
	check("two pods of three are read", snap, map[string]int64{quota: 5}, false)
	surge.DesiredPods = 0
	// No pod of either is read: what the replacement needs is not known.
	surge.Pods = nil
	check("no pod is read", snap, map[string]int64{}, true)
	surge.Pods = []snapshot.PodInfo{{Namespace: "prod", GPUs: nodeGPUs, KueueQueue: "lq"}}
	comp.Instances = comp.Instances[1:]
	check("the source is gone", snap, one, false)
	surge.Admitted = true
	check("an admitted replacement", snap, map[string]int64{}, false)

	// The engine holds a request that the snapshot does not show yet.
	snap, _ = pool()
	snap.Workloads[s1].ActiveMigrations = nil
	check("no move", snap, map[string]int64{}, false)
	snap.PinnedRequests = map[string]snapshot.PinnedRequest{"held": {Workload: s1, Component: v1beta1.EngineComponent}}
	check("a request the engine holds", snap, one, false)
	snap.PinnedRequests["unsized"] = snapshot.PinnedRequest{Workload: types.NamespacedName{Namespace: "prod", Name: "gone"}}
	check("a request for an Instance the snapshot does not hold", snap, one, true)
	// One the snapshot shows too is counted once.
	snap, _ = pool()
	snap.PinnedRequests = map[string]snapshot.PinnedRequest{"in-flight": {Workload: s1, Component: v1beta1.EngineComponent}}
	check("a request the snapshot shows too", snap, one, false)
}

func TestWhatAReplacementDrawsOn(t *testing.T) {
	s1 := types.NamespacedName{Namespace: "prod", Name: "s1"}
	const gpu = constants.NvidiaGPUResourceType
	pool := func() (*snapshot.ClusterSnapshot, *snapshot.Instance) {
		snap := newCluster().domain("a", 4).instance("prod/s1", "a-0", "a-1").build()
		snap.Kueue = kueue(map[string]int64{"one": 8, "two": 12})
		return snap, snap.Workloads[s1].Components[v1beta1.EngineComponent].Instances[0]
	}
	snap, inst := pool()
	if got, pods, ok := draws(snap, inst); len(got) != 0 || pods != 2 || !ok {
		t.Errorf("pods in no queue: draws = %v from %d pods, ok %t; want none from 2 pods", got, pods, ok)
	}
	inst.Pods[0].KueueQueue, inst.Pods[1].KueueQueue = "one", "one"
	want := []plan.Draw{{Quota: "queue/cq-one " + gpu, Cost: 2 * nodeGPUs, Ceiling: 8}}
	if got, _, ok := draws(snap, inst); !slices.Equal(got, want) || !ok {
		t.Errorf("two pods of one queue: draws = %v, want %v", got, want)
	}
	inst.Pods[1].KueueQueue = "two"
	want = []plan.Draw{{Quota: "queue/cq-one " + gpu, Cost: nodeGPUs, Ceiling: 8}, {Quota: "queue/cq-two " + gpu, Cost: nodeGPUs, Ceiling: 12}}
	if got, _, ok := draws(snap, inst); !slices.Equal(got, want) || !ok {
		t.Errorf("pods of two queues: draws = %v, want %v", got, want)
	}
	// In one cohort, the two queues draw on one quota, each up to what it
	// could admit.
	for name, queue := range snap.Kueue.ClusterQueues {
		queue.Cohort = "tree"
		snap.Kueue.ClusterQueues[name] = queue
	}
	want = []plan.Draw{{Quota: "cohort/tree " + gpu, Cost: nodeGPUs, Ceiling: 8}, {Quota: "cohort/tree " + gpu, Cost: nodeGPUs, Ceiling: 12}}
	if got, _, ok := draws(snap, inst); !slices.Equal(got, want) || !ok {
		t.Errorf("two queues of one cohort: draws = %v, want %v", got, want)
	}
	// A queue that is not active admits nothing.
	snap, inst = pool()
	inst.Pods[0].KueueQueue = "one"
	queue := snap.Kueue.LocalQueues[types.NamespacedName{Namespace: "prod", Name: "one"}]
	queue.Active = false
	snap.Kueue.LocalQueues[types.NamespacedName{Namespace: "prod", Name: "one"}] = queue
	if _, _, ok := draws(snap, inst); ok {
		t.Error("a pod in a queue that is not active: ok, want not")
	}
}

func TestClaimsAdmit(t *testing.T) {
	four := plan.Draw{Quota: "q", Cost: 4, Ceiling: 8}
	for name, tc := range map[string]struct {
		held  claims
		draws []plan.Draw
		want  bool
	}{
		"no draw":                       {claims{}, nil, true},
		"within the ceiling":            {claims{held: map[string]int64{"q": 4}}, []plan.Draw{four}, true},
		"beside what is held":           {claims{held: map[string]int64{"q": 5}}, []plan.Draw{four}, false},
		"beside what another quota has": {claims{held: map[string]int64{"p": 8}}, []plan.Draw{four}, true},
		"two draws on one quota":        {claims{held: map[string]int64{"q": 1}}, []plan.Draw{four, four}, false},
		"two draws within it":           {claims{}, []plan.Draw{four, four}, true},
		"over the lower ceiling":        {claims{}, []plan.Draw{four, {Quota: "q", Cost: 1, Ceiling: 4}}, false},
		"a claim that is not sized":     {claims{unsized: true}, []plan.Draw{four}, false},
		"no draw beside one not sized":  {claims{unsized: true}, nil, true},
	} {
		if got := tc.held.admits(plan.Unit{Draws: tc.draws}); got != tc.want {
			t.Errorf("%s: admits = %t, want %t", name, got, tc.want)
		}
	}
}

func TestGangsOfDifferentSizesArePlannedApart(t *testing.T) {
	// Each domain has two nodes and is one move away from room for the
	// small gang, the older one. No domain can hold the large gang.
	snap := newCluster().domain("a", 2).domain("b", 2).domain("c", 2).domain("d", 2).
		instance("prod/w", "a-0").instance("prod/x", "b-0").instance("prod/y", "c-0").instance("prod/z", "d-0").
		v2().waiting("small", 2).waiting("large", 4).build()
	snap.WaitingGangs[0].Since = testutil.ReferenceTime.Add(-time.Hour)
	cfg := requestConfig()
	got := asked((&Policy{}).Evaluate(snap, cfg))
	if len(got) != 1 || !strings.Contains(got[0], " prod/small/engine/0@") {
		t.Errorf("Alfred asks for %v, want one move, for the small gang", got)
	}
	if got := build(snap, cfg)[testPool].gangs["prod/large/engine/0"]; got != gangNoPlan {
		t.Errorf("the large gang's state = %q, want %q", got, gangNoPlan)
	}
}

func TestTheReportedPlanStaysWithinQuotaBesideMovesInFlight(t *testing.T) {
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a and b are each one move away from room for a gang. The engine holds
	// a request for prod/m, whose replacement needs as much of the queue as
	// each of theirs.
	pool := func(headroom int64) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("e", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").instance("prod/m", "e-0").
			occupant("c-0", 0).occupant("c-1", 0).
			queued("prod/s1", "lq").queued("prod/s2", "lq").queued("prod/m", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": headroom})
		snap.PinnedRequests = map[string]snapshot.PinnedRequest{
			"held": {Workload: types.NamespacedName{Namespace: "prod", Name: "m"}, Component: v1beta1.EngineComponent},
		}
		return snap
	}
	if got := build(pool(3*nodeGPUs), cfg)[testPool].moves; len(got) != 2 {
		t.Fatalf("quota for all three: the plan moves %+v, want both Instances", got)
	}
	if got := build(pool(2*nodeGPUs), cfg)[testPool].moves; len(got) != 1 {
		t.Errorf("quota for two replacements: the plan moves %+v, want one Instance", got)
	}
}

func TestARequestClaimsTheNodesOfItsInstanceAndHintsAtThree(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{8}
	// a needs its four-node Instance gone for the gang, and b has the room.
	snap := newCluster().domain("a", 8).domain("b", 6).
		instance("prod/wide", "a-0", "a-1", "a-2", "a-3").occupant("b-0", 0).
		v2().waiting("gang", 8).build()
	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 1 || !got[0].Executable || got[0].Nodes != 4 || len(got[0].HintTargetNodes) != policy.MaxHintTargets {
		t.Fatalf("candidates = %+v, want one request that claims 4 nodes and hints at %d", got, policy.MaxHintTargets)
	}
}

func TestLackingQuotaIsNotWhyAGangWithNowhereToMoveWorkWaits(t *testing.T) {
	cfg := requestConfig()
	gang := "prod/gang/engine/0"
	// a needs one of its two Instances gone for the gang. Their queue could
	// admit the replacement of one, not of both.
	pool := func(headroom int64, receiver func(*cluster) *cluster) *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 6).domain("b", 2).
			instance("prod/x", "a-0").instance("prod/y", "a-1").occupant("b-0", 0)
		snap := receiver(c).v2().waiting("gang", 5).queued("prod/x", "lq").queued("prod/y", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": headroom})
		return snap
	}
	full := func(c *cluster) *cluster { return c.occupant("b-1", 0) }
	room := func(c *cluster) *cluster { return c }
	for name, tc := range map[string]struct {
		snap  *snapshot.ClusterSnapshot
		asked int
		state string
	}{
		"room in b, quota for one":    {pool(nodeGPUs, room), 1, gangRequested},
		"no room in b, quota for one": {pool(nodeGPUs, full), 0, gangNoPlan},
		"room in b, no quota":         {pool(0, room), 0, gangNoQuota},
	} {
		if got := asked((&Policy{}).Evaluate(tc.snap, cfg)); len(got) != tc.asked {
			t.Errorf("%s: Alfred asks for %v, want %d moves", name, got, tc.asked)
		}
		if got := build(tc.snap, cfg)[testPool].gangs[gang]; got != tc.state {
			t.Errorf("%s: state = %q, want %q", name, got, tc.state)
		}
	}
}

func TestGangsThatMayRunInDifferentDomainsArePlannedApart(t *testing.T) {
	c := newCluster()
	for node, labels := range map[string]map[string]string{
		"e-0": {"zone": "east", "east": "yes"}, "e-1": {"zone": "east", "east": "yes"},
		"e-2": {"zone": "east", "east": "yes"}, "e-3": {"zone": "east", "east": "yes"},
		"w-0": {"zone": "west", "west": "yes"}, "w-1": {"zone": "west", "west": "yes"},
		"w-2": {"zone": "west", "west": "yes"}, "w-3": {"zone": "west", "west": "yes"},
		"r-0": {"zone": "north", "east": "yes", "west": "yes"}, "r-1": {"zone": "north", "east": "yes", "west": "yes"},
		"r-2": {"zone": "north", "east": "yes", "west": "yes"}, "r-3": {"zone": "north", "east": "yes", "west": "yes"},
	} {
		labels[domainLabel] = node[:1]
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(labels))
	}
	// Each gang may run in one zone, whose domain is one move away from room
	// for it. Its Instance may move to r, which takes both replacements.
	c.instance("prod/x", "e-0").instance("prod/y", "w-0").occupant("r-0", 0).occupant("r-1", 0)
	for workload, selector := range map[string]map[string]string{"prod/x": {"east": "yes"}, "prod/y": {"west": "yes"}} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].NodeSelector = selector
		})
	}
	snap := c.v2().waiting("g1", 4).waiting("g2", 4).build()
	snap.WaitingGangs[0].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "east"}}}
	snap.WaitingGangs[1].Scheduling = []snapshot.PodScheduling{{NodeSelector: map[string]string{"zone": "west"}}}
	got := asked((&Policy{}).Evaluate(snap, requestConfig()))
	slices.Sort(got)
	want := []string{"x e-0>r prod/g1/engine/0@e", "y w-0>r prod/g2/engine/0@w"}
	if !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAWorkloadAtItsLimitIsNotWhyQuotaIsLacking(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a and b each need one Instance gone, and a workload moves one Instance
	// a pass. prod/w has one in a, which may only move to r, and one in c
	// that lacks quota. b holds the Instance named by other.
	pool := func(other string) *snapshot.ClusterSnapshot {
		c := newCluster()
		for _, node := range []string{"a-0", "a-1", "a-2", "a-3", "r-0", "r-1", "r-2", "r-3"} {
			c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1], "side": "a"}))
		}
		c.domain("b", 4).domain("c", 4).instance("prod/w", "a-0").instance("prod/w", "c-0").instance(other, "b-0").
			occupant("r-0", 0).occupant("r-1", 0)
		c.b.ConfigureWorkload("prod/w", func(w *snapshot.Workload) {
			instances := w.Components[v1beta1.EngineComponent].Instances
			instances[0].Pods[0].NodeSelector = map[string]string{"side": "a"}
			instances[1].Pods[0].KueueQueue = "lq"
		})
		c.b.ConfigureWorkload(other, func(w *snapshot.Workload) {
			instances := w.Components[v1beta1.EngineComponent].Instances
			instances[len(instances)-1].Pods[0].KueueQueue = "lq"
		})
		snap := c.v2().waiting("g1", 4).waiting("g2", 4).build()
		snap.Kueue = kueue(map[string]int64{"lq": 0})
		return snap
	}
	for name, tc := range map[string]struct {
		other, state string
	}{
		// With quota, prod/w could still not move another Instance.
		"b holds an Instance of prod/w too": {"prod/w", gangNoPlan},
		// With quota, prod/v could move out of b.
		"b holds an Instance of prod/v": {"prod/v", gangNoQuota},
	} {
		snap := pool(tc.other)
		if got, want := asked((&Policy{}).Evaluate(snap, cfg)), []string{"w a-0>r prod/g1/engine/0@a"}; !slices.Equal(got, want) {
			t.Fatalf("%s: Alfred asks for %v, want %v", name, got, want)
		}
		if got := build(snap, cfg)[testPool].gangs["prod/g2/engine/0"]; got != tc.state {
			t.Errorf("%s: the second gang's state = %q, want %q", name, got, tc.state)
		}
	}
}

func TestAMigrationOfAnInstanceWithoutGPUsClaimsNoGPUQuota(t *testing.T) {
	cfg := requestConfig()
	// prod/other runs on TPUs. The gang needs prod/small gone, whose queue
	// could admit its replacement.
	pool := func(migrating bool) *snapshot.ClusterSnapshot {
		c := blocked().domain("z", 1).instance("prod/other", "z-0").
			v2().waiting("gang", 4).queued("prod/small", "lq").queued("prod/big", "lq")
		c.b.ConfigureWorkload("prod/other", func(w *snapshot.Workload) {
			inst := w.Components[v1beta1.EngineComponent].Instances[0]
			for i := range inst.Pods {
				inst.Pods[i].GPUs, inst.Pods[i].TPUs = 0, 4
			}
			inst.TotalGPUs = 0
		})
		if migrating {
			c.migrating("prod/other")
		}
		snap := c.build()
		snap.Kueue = kueue(map[string]int64{"lq": 4 * nodeGPUs})
		return snap
	}
	for _, migrating := range []bool{false, true} {
		snap := pool(migrating)
		if got := pending(snap); got.unsized || len(got.held) != 0 {
			t.Errorf("prod/other migrates: %t: claims = %+v, want none", migrating, got)
		}
		if got := asked((&Policy{}).Evaluate(snap, cfg)); len(got) != 1 {
			t.Errorf("prod/other migrates: %t: Alfred asks for %v, want the move of prod/small", migrating, got)
		}
	}
}

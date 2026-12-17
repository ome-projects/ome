package domaindefrag

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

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
	got := (&Policy{}).Evaluate(blocked().requestable().waiting("gang", 4).build(), requestConfig())
	want := []policy.Candidate{{
		Policy:           PolicyName,
		Workload:         prod("small"),
		Component:        v1beta1.EngineComponent,
		Mode:             constants.OMENative,
		Reason:           policy.ReasonDomainFragmentation,
		FromNode:         "a-0",
		HintTargetNodes:  []string{"b-2"},
		RequiredTarget:   &snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"b"}},
		Nodes:            1,
		PlacementTimeout: 5 * time.Minute,
		Beneficiary:      "prod/gang/engine/0@a",
		Executable:       true,
		SurgeShaped:      true,
		FootprintGPUs:    nodeGPUs,
	}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("Evaluate (-want +got):\n%s", diff)
	}
}

func TestEvaluateOnlyReportsWithoutLeaveOrNeed(t *testing.T) {
	// The gang needs a domain, and one move frees one: Alfred asks for it
	// unless one thing is different.
	want := []string{"small a-0>b prod/gang/engine/0@a"}
	if got := ask(blocked().requestable().waiting("gang", 4).build(), requestConfig()); !slices.Equal(got, want) {
		t.Fatalf("Alfred asks for %v, want %v", got, want)
	}
	for name, tc := range map[string]struct {
		cluster func() *cluster
		config  func(*config.Config)
		edit    func(*snapshot.ClusterSnapshot)
	}{
		"Alfred only recommends":    {config: func(c *config.Config) { c.Mode = config.ModeRecommendOnly }},
		"the policy is not told to": {config: func(c *config.Config) { *c.Policies.DomainDefragmentation.Execute = false }},
		"the executor is unavailable": {edit: func(s *snapshot.ClusterSnapshot) {
			s.OMENativeExecutor.Available = false
		}},
		"the migration API is v1": {edit: func(s *snapshot.ClusterSnapshot) {
			s.OMENativeExecutor = snapshot.OMENativeExecutorState{Available: true, WireVersion: "v1"}
		}},
		"the GPU queues were not read": {edit: func(s *snapshot.ClusterSnapshot) { s.GPUQueuesRead = false }},
		"no gang waits":                {cluster: func() *cluster { return blocked().requestable() }},
		"another domain has room": {
			cluster: func() *cluster { return twoBlocked().domain("d", 4).requestable().waiting("gang", 4) },
		},
		"the gang waits in another pool": {edit: func(s *snapshot.ClusterSnapshot) { s.WaitingGangs[0].GPUPool = "other" }},
		"the gang got its domains today": {edit: func(s *snapshot.ClusterSnapshot) {
			s.BeneficiaryMoves = map[string]int{"prod/gang/engine/0@x": 1, "prod/gang/engine/0@y": 3}
		}},
		"a move in flight makes its room": {
			cluster: func() *cluster { return twoBlocked().requestable().waiting("gang", 4).migrating("prod/s1") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := requestConfig()
			if tc.config != nil {
				tc.config(cfg)
			}
			c := blocked().requestable().waiting("gang", 4)
			if tc.cluster != nil {
				c = tc.cluster()
			}
			snap := c.build()
			if tc.edit != nil {
				tc.edit(snap)
			}
			got := (&Policy{}).Evaluate(snap, cfg)
			if len(got) == 0 {
				t.Errorf("candidates = %+v, want the plan reported", got)
			}
			if reqs := asked(got); len(reqs) != 0 {
				t.Errorf("Alfred asks for %v, want nothing", reqs)
			}
		})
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
		t.Run(fmt.Sprintf("%d gangs wait", gangs), func(t *testing.T) {
			c := twoBlocked().requestable()
			for i := 0; i < gangs; i++ {
				c.waiting(fmt.Sprintf("g%d", i), 4)
			}
			got := (&Policy{}).Evaluate(c.build(), requestConfig())
			if moves := asked(got); !slices.Equal(moves, want) {
				t.Errorf("Alfred asks for %v, want %v", moves, want)
			}
			listed := map[string]int{}
			for _, c := range got {
				listed[c.Workload.Name]++
			}
			for workload, times := range listed {
				if times != 1 {
					t.Errorf("prod/%s is listed %d times, want once", workload, times)
				}
			}
		})
	}
}

func TestTheOldestGangIsServedFirst(t *testing.T) {
	snap := twoBlocked().requestable().waiting("a-young", 4).waiting("z-old", 4, waited(time.Hour)).build()
	want := []string{"s1 a-0>b prod/z-old/engine/0@a", "big c-0>b prod/a-young/engine/0@c"}
	if got := ask(snap, requestConfig()); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAMoveInFlightCountsAsRoom(t *testing.T) {
	// s1 is leaving a, so a will fit a gang. Two gangs wait: one more domain.
	c := twoBlocked().requestable().waiting("g0", 4).waiting("g1", 4).migrating("prod/s1")
	want := []string{"s2 b-0>c prod/g1/engine/0@b"}
	if got := ask(c.build(), requestConfig()); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestADomainBeingEmptiedTakesNoWork(t *testing.T) {
	cfg := requestConfig()
	// With no other room, s2 could only move into a, which will have a fifth
	// node to spare once g0 takes four.
	pool := func() *cluster {
		return newCluster().domain("a", 5).domain("b", 4).
			instance("prod/s2", "b-0").
			requestable().waiting("g0", 4).waiting("g1", 4)
	}
	want := []string{"s2 b-0>a prod/g1/engine/0@b"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("a is empty: Alfred asks for %v, want %v", got, want)
	}
	emptying := pool().instance("prod/s1", "a-0").migrating("prod/s1").build()
	if got := ask(emptying, cfg); len(got) != 0 {
		t.Errorf("s1 is leaving a: Alfred asks for %v, want nothing", got)
	}
	wantStates := map[string]string{gangKey("g0"): gangHasRoom, gangKey("g1"): gangNoPlan}
	if got := states(emptying, cfg); !maps.Equal(got, wantStates) {
		t.Errorf("s1 is leaving a: states = %v, want %v", got, wantStates)
	}
}

func TestEachGangGetsItsOwnStep(t *testing.T) {
	cfg := requestConfig(4)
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
	if moves := ask(pool(1).build(), cfg); !slices.Equal(moves, want) {
		t.Errorf("one free node in r: Alfred asks for %v, want %v", moves, want)
	}
}

func TestRoomIsGivenToOneGangOnly(t *testing.T) {
	// a is empty: room for the gang of 4 or for gangs of 2, not both. b is
	// one move away from room for a gang of 2.
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("b", 3).domain("c", 4).
			instance("prod/p", "b-0").instance("prod/q", "b-1").
			instance("prod/big", "c-0", "c-1", "c-2").
			requestable()
	}
	snap := pool().waiting("large", 4, waited(time.Hour)).waiting("small", 2).build()
	want := []string{"p b-0>c prod/small/engine/0@b"}
	if got := ask(snap, requestConfig()); !slices.Equal(got, want) {
		t.Errorf("the older gang of 4 takes a: Alfred asks for %v, want %v", got, want)
	}
	if got := ask(pool().waiting("small", 2).build(), requestConfig()); len(got) != 0 {
		t.Errorf("the gang of 2 alone: Alfred asks for %v, want nothing", got)
	}
}

// The room a gang leaves in a domain every node of which suits it takes work,
// while the nodes the gang itself takes do not.
func TestRoomAGangLeavesTakesWork(t *testing.T) {
	cfg := requestConfig(4)
	for name, tc := range map[string]struct {
		nodesInA   int
		want       []string
		wantStates map[string]string
	}{
		"five free nodes leave one for a replacement": {
			nodesInA:   5,
			want:       []string{"s1 b-0>a prod/second/engine/0@b"},
			wantStates: map[string]string{gangKey("first"): gangHasRoom, gangKey("second"): gangRequested},
		},
		"four free nodes leave none for a replacement": {
			nodesInA:   4,
			wantStates: map[string]string{gangKey("first"): gangHasRoom, gangKey("second"): gangNoPlan},
		},
	} {
		t.Run(name, func(t *testing.T) {
			snap := newCluster().domain("a", tc.nodesInA).domain("b", 4).instance("prod/s1", "b-0").
				requestable().waiting("first", 4, waited(time.Hour)).waiting("second", 4).build()
			if got := ask(snap, cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
			if got := states(snap, cfg); !maps.Equal(got, tc.wantStates) {
				t.Errorf("states = %v, want %v", got, tc.wantStates)
			}
		})
	}
}

func TestAGangOfASizeThatIsNotConfiguredIsServed(t *testing.T) {
	// A gang of 3 waits, and only gangs of 4 are configured.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/p", "b-0").instance("prod/q", "b-1").
		instance("prod/big", "c-0", "c-1", "c-2").
		requestable().waiting("gang", 3)
	cfg := requestConfig(4)
	snap := c.build()
	// a has 4 free nodes: room for the gang of 3, so nothing is asked.
	if got := ask(snap, cfg); len(got) != 0 {
		t.Fatalf("Alfred asks for %v, want nothing while a has room", got)
	}
	for _, node := range []string{"a-0", "a-1"} {
		snap.Nodes[node].Cordoned = true
	}
	// Now no domain has 3 free nodes. One Instance leaves b.
	want := []string{"p b-0>a prod/gang/engine/0@b"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestRoomAReplacementMustStillTakeIsNotFree(t *testing.T) {
	// s1 leaves a for c, which has one free node. s2 could free b for the
	// second gang only by moving into c too.
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			instance("prod/big", "c-0", "c-1", "c-2").
			requestable().waiting("g0", 4).waiting("g1", 4)
	}
	want := []string{"s2 b-0>c prod/g1/engine/0@b"}
	if got := ask(pool().migrating("prod/s1").build(), requestConfig()); !slices.Equal(got, want) {
		t.Fatalf("a move in flight to anywhere: Alfred asks for %v, want %v", got, want)
	}
	if got := ask(pool().migratingTo("prod/s1", "c").build(), requestConfig()); len(got) != 0 {
		t.Errorf("a move in flight into c: Alfred asks for %v, want nothing: c has no node to spare", got)
	}
	other := pool().migratingTo("prod/s1", "c").build()
	other.Workloads[prod("s1")].ActiveMigrations[0].RequiredTarget.TopologyKey = "example.com/zone"
	if got := ask(other, requestConfig()); !slices.Equal(got, want) {
		t.Errorf("a move in flight into zone c of another label: Alfred asks for %v, want %v", got, want)
	}

	// Another Instance of the workload in c is not the replacement.
	sibling := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
		instance("prod/s1", "a-0").instance("prod/s1", "c-3").
		instance("prod/s2", "b-0").
		instance("prod/big", "c-0", "c-1", "c-2").
		requestable().waiting("g0", 4).waiting("g1", 4).migratingTo("prod/s1", "c", replacement(2))
	if got := ask(sibling.build(), requestConfig()); len(got) != 0 {
		t.Errorf("the replacement has not landed: Alfred asks for %v, want nothing", got)
	}

	// Once the replacement holds its node in c, that node is no longer free
	// and nothing more is kept for it.
	landedPool := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
		instance("prod/s1", "a-0").instance("prod/s1", "c-3").
		instance("prod/s2", "b-0").
		instance("prod/big", "c-0", "c-1", "c-2").
		requestable().waiting("g0", 4).waiting("g1", 4).migratingTo("prod/s1", "c", replacement(1))
	if got := ask(landedPool.build(), requestConfig()); !slices.Equal(got, want) {
		t.Errorf("the replacement has landed: Alfred asks for %v, want %v", got, want)
	}
}

func TestNoMoveIsPlannedIntoATargetThatIsHeldOff(t *testing.T) {
	later, earlier := testutil.ReferenceTime.Add(time.Minute), testutil.ReferenceTime
	move := []string{"small a-0>b prod/gang/engine/0@a"}
	for name, tc := range map[string]struct {
		holdoffs map[string]time.Time
		want     []string
	}{
		"no holdoff":                     {nil, move},
		"b is held off":                  {map[string]time.Time{domainLabel + "=b": later}, nil},
		"the holdoff of b has ended":     {map[string]time.Time{domainLabel + "=b": earlier}, move},
		"another target is held off":     {map[string]time.Time{domainLabel + "=x": later}, move},
		"b of another label is held off": {map[string]time.Time{"example.com/zone=b": later}, move},
	} {
		t.Run(name, func(t *testing.T) {
			// small can only move into b, and nothing can leave b.
			snap := newCluster().domain("a", 4).domain("b", 4).
				instance("prod/small", "a-0").occupant("b-0").occupant("b-1").
				requestable().waiting("gang", 4).build()
			snap.TargetHoldoffs = tc.holdoffs
			if got := ask(snap, requestConfig()); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBuildReportsEachWaitingGangsState(t *testing.T) {
	cfg := requestConfig(4)

	// a is empty, b is one move away from room, and nothing else can move.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").
		occupant("c-0").occupant("c-1").
		requestable().waiting("first", 4, waited(3*time.Minute)).
		waiting("second", 4, waited(2*time.Minute)).
		waiting("third", 4, waited(time.Minute))
	snap := c.build()
	want := map[string]string{gangKey("first"): gangHasRoom, gangKey("second"): gangRequested, gangKey("third"): gangNoPlan}
	if got := states(snap, cfg); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	limited := newCluster().domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").occupant("c-0").
		requestable().waiting("gang", 4).started("gang", "x").started("gang", "y").build()
	if got, want := states(limited, cfg), map[string]string{gangKey("gang"): gangAtLimit}; !maps.Equal(got, want) {
		t.Errorf("a gang that had its domains: states = %v, want %v", got, want)
	}

	broke := newCluster().domain("b", 4).domain("c", 4).
		instance("prod/s2", "b-0").instance("prod/s3", "b-1").occupant("c-0").
		requestable().waiting("gang", 4).queued("prod/s2", "lq").queued("prod/s3", "lq").build()
	broke.Kueue = kueue(map[string]int64{"lq": 4})
	if got, want := states(broke, cfg), map[string]string{gangKey("gang"): gangNoQuota}; !maps.Equal(got, want) {
		t.Errorf("a step whose replacements lack quota: states = %v, want %v", got, want)
	}

	if got := states(snap, testConfig()); len(got) != 0 {
		t.Errorf("a policy that only reports: states = %v, want none", got)
	}
}

func TestTheReportedPlanReadsMovesInFlight(t *testing.T) {
	cfg := testConfig(4)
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
		occupant("c-0").occupant("c-1").
		migrating("prod/s1")
	p := build(roomy.build(), cfg)[testPool]
	wantMoves := []plan.Move{{Unit: "prod/s2/engine/0", Owner: "prod/s2", Size: 1, From: "b", To: "c", Gains: 4}}
	if !slices.Equal(p.moves, wantMoves) {
		t.Errorf("moves = %+v, want %+v", p.moves, wantMoves)
	}
	if !slices.Equal(p.planned, []int{2}) {
		t.Errorf("planned headroom = %v, want [2]", p.planned)
	}
}

func TestAWorkloadMovesNoMoreThanItsLimitInOnePass(t *testing.T) {
	cfg := requestConfig(4) // one move per workload
	// a, b and d are each one move away from room for a gang, and w has an
	// Instance in a and one in b.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("d", 4).
		instance("prod/w", "a-0").instance("prod/w", "b-0").instance("prod/v", "d-0").
		occupant("c-0").
		requestable().waiting("g0", 4).waiting("g1", 4).waiting("g2", 4)
	want := []string{"w a-0>c prod/g0/engine/0@a", "v d-0>c prod/g1/engine/0@d"}
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// With two moves per workload, a step that needs two more Instances of
	// w after one of them moved for an earlier gang is not taken.
	cfg.Policies.DomainDefragmentation.MaxMovesPerWorkload = 2
	c = newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/w", "a-0").instance("prod/w", "b-0").instance("prod/w", "b-1").
		occupant("c-0").
		requestable().waiting("g0", 4).waiting("g1", 4)
	want = []string{"w a-0>c prod/g0/engine/0@a"}
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("two moves per workload: Alfred asks for %v, want %v", got, want)
	}
}

func TestNoUnitMovesIntoADomainAnInstanceIsMovingOutOf(t *testing.T) {
	cfg := requestConfig(4)
	// a and b are each one move away from room for the gang, and each has
	// room only for the other's Instance.
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("b", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			requestable().waiting("gang", 4)
	}
	want := []string{"s1 a-0>b prod/gang/engine/0@a"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("no move in flight: Alfred asks for %v, want %v", got, want)
	}
	// s1 was asked to leave a an hour ago and has no replacement: it frees
	// nothing soon, and a still takes no work.
	snap := pool().migrating("prod/s1", requestedAgo(time.Hour)).build()
	if got := ask(snap, cfg); len(got) != 0 {
		t.Errorf("a stale move out of a: Alfred asks for %v, want nothing", got)
	}
	if got, want := states(snap, cfg), map[string]string{gangKey("gang"): gangNoPlan}; !maps.Equal(got, want) {
		t.Errorf("a stale move out of a: states = %v, want %v", got, want)
	}
}

func TestAReplacementTakesOnlyNodesThatAreFreeNow(t *testing.T) {
	cfg := requestConfig(4)
	// The gang needs d, where pair holds two nodes. t has one free node and
	// one whose pod terminates: the gang could count on it, pair's
	// replacement cannot.
	pool := func() *cluster {
		return newCluster().domain("d", 4).domain("t", 2).
			instance("prod/pair", "d-0", "d-1").occupant("t-1").
			requestable().waiting("gang", 4)
	}
	if got := ask(pool().terminating("t-1").build(), cfg); len(got) != 0 {
		t.Errorf("a node of t still holds a pod: Alfred asks for %v, want nothing", got)
	}
	// A second gang, planned for apart, finds t with no room either.
	onlyD := scheduling(snapshot.PodScheduling{NodeSelector: map[string]string{domainLabel: "d"}})
	snap := pool().terminating("t-1").waiting("later", 4, onlyD).build()
	if got := ask(snap, cfg); len(got) != 0 {
		t.Errorf("two gangs: Alfred asks for %v, want nothing", got)
	}
	snap = pool().build()
	snap.Nodes["t-1"].OtherOccupants = nil
	want := []string{"pair d-0>t prod/gang/engine/0@d"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("both nodes of t are free: Alfred asks for %v, want %v", got, want)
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
		return c.requestable().waiting("three", 3, waited(time.Hour)).waiting("two", 2).build()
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
	if got := gangs(ask(pool(4), cfg)); !maps.Equal(got, want) {
		t.Errorf("d of 4 nodes: moves per gang = %v, want %v", got, want)
	}
	// Five would seat both. The plan frees room for one gang of each size,
	// which three nodes are, so the gang of 2 waits for a later pass.
	if got := gangs(ask(pool(5), cfg)); !maps.Equal(got, want) {
		t.Errorf("d of 5 nodes: moves per gang = %v, want %v", got, want)
	}
}

func TestADomainAReplacementLandsInGivesNoInstance(t *testing.T) {
	cfg := requestConfig(4)
	// t has three free nodes, and five once y is gone. r has room for y.
	pool := func() *cluster {
		return newCluster().domain("a", 2).domain("t", 6).domain("r", 3).
			instance("prod/x", "a-0").instance("prod/y", "t-0", "t-1").
			occupant("t-5").occupant("r-0").
			requestable().waiting("gang", 4)
	}
	if got := ask(pool().build(), cfg); !slices.Equal(got, []string{"y t-0>r prod/gang/engine/0@t"}) {
		t.Fatalf("no move in flight: Alfred asks for %v, want y out of t", got)
	}
	// x is on its way into t: four nodes would still be free with y gone,
	// and t gives nothing while it takes x.
	if got := ask(pool().migratingTo("prod/x", "t").build(), cfg); len(got) != 0 {
		t.Errorf("x lands in t: Alfred asks for %v, want nothing", got)
	}
}

func TestRoomAReplacementMustStillTakeIsNoGangsRoom(t *testing.T) {
	cfg := requestConfig(4)
	// c has four free nodes, and x is on its way into one of them.
	pool := func() *cluster {
		return newCluster().domain("a", 2).domain("c", 4).instance("prod/x", "a-0").requestable().waiting("gang", 4)
	}
	if got := states(pool().build(), cfg)[gangKey("gang")]; got != gangHasRoom {
		t.Fatalf("no move in flight: state = %q, want %q", got, gangHasRoom)
	}
	if got := states(pool().migratingTo("prod/x", "c").build(), cfg)[gangKey("gang")]; got != gangNoPlan {
		t.Errorf("x lands in c: state = %q, want %q", got, gangNoPlan)
	}
}

func TestASmallerGangIsServedBesideADomainBeingFinished(t *testing.T) {
	c := newCluster().domain("m", 4).domain("n", 4).domain("p", 4)
	for i := 1; i <= 7; i++ {
		c.domain(fmt.Sprintf("a%d", i), 1)
	}
	c.instance("prod/x", "m-0").instance("prod/y1", "m-1").instance("prod/y2", "m-2").instance("prod/y3", "m-3").
		instance("prod/z1", "n-0").instance("prod/z2", "n-1").instance("prod/z3", "n-2").
		instance("prod/w", "p-0").occupant("p-1").occupant("p-2").
		requestable().waiting("g4", 4).waiting("g2", 2).started("g4", "m").migrating("prod/x")
	// m is finished for g4 with three moves, and one move out of n serves g2.
	want := []string{
		"y1 m-1>a1 prod/g4/engine/0@m",
		"y2 m-2>a2 prod/g4/engine/0@m",
		"y3 m-3>a3 prod/g4/engine/0@m",
		"z1 n-0>a4 prod/g2/engine/0@n",
	}
	if got := ask(c.build(), requestConfig()); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

// A free node stays free while the reclaimable pod on it terminates: the
// domain still takes work, and is not read as a domain being emptied.
func TestATerminatingReclaimablePodKeepsItsNodeFree(t *testing.T) {
	cfg := requestConfig(8)
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	pool := func() *cluster {
		c := newCluster().domain("b", 8).domain("m", 8).domain("r", 8)
		for i := 0; i < 5; i++ {
			c.instance(fmt.Sprintf("prod/m%d", i), fmt.Sprintf("m-%d", i))
		}
		for i := 0; i < 3; i++ {
			c.instance(fmt.Sprintf("prod/r%d", i), fmt.Sprintf("r-%d", i))
		}
		return c.instance("prod/z", "b-0").occupantAt("m-7", -1).requestable().waiting("gang", 8)
	}
	want := []string{"z b-0>m prod/gang/engine/0@b"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("the reclaimable pod runs: Alfred asks for %v, want %v", got, want)
	}
	if got := ask(pool().terminating("m-7").build(), cfg); !slices.Equal(got, want) {
		t.Errorf("the reclaimable pod terminates: Alfred asks for %v, want %v", got, want)
	}
	l := poolLayout(pool().terminating("m-7").build(), cfg)
	if !slices.Contains(l.free["m"], "m-7") || l.leaving["m"] != 0 {
		t.Errorf("free nodes of m = %v, leaving = %d; want m-7 free and nothing leaving", l.free["m"], l.leaving["m"])
	}
}

// Room is taken by the gang it is being made for: a smaller gang that waits
// beside it needs room of its own.
func TestRoomMadeForAGangIsNotRoomForASmallerGangToo(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).domain("c1", 1).domain("c2", 1).
		instance("prod/s1", "a-0").instance("prod/s2", "a-1").instance("prod/s3", "a-2").
		instance("prod/w", "b-0").occupant("b-1").occupant("b-2").
		requestable().waiting("g4", 4, waited(time.Hour)).waiting("g2", 2)
	for _, workload := range []string{"prod/s1", "prod/s2", "prod/s3"} {
		c.migrating(workload)
	}
	// a is being emptied for g4: its three Instances are in flight and one
	// node is free. No domain has two free nodes for g2. One move, prod/w out
	// of b, would make them; otherwise g2 takes two nodes of a as they free.
	want := []string{"w b-0>c1 prod/g2/engine/0@b"}
	if got := ask(c.build(), requestConfig()); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestTheGangsOfAPassShareTheMoveLimit(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.MaxMoves = 1
	c := twoBlocked().requestable().waiting("g0", 4).waiting("g1", 4)
	want := []string{"s1 a-0>b prod/g0/engine/0@a"}
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

// Room goes to the gang it fits tightest, so a larger gang keeps its own.
func TestAGangIsGivenTheTightestRoom(t *testing.T) {
	// g2 waits longest and fits y. Given x instead, it would leave g4 none.
	snap := newCluster().domain("x", 4).domain("y", 2).
		requestable().waiting("g2", 2, waited(time.Hour)).waiting("g4", 4).build()
	want := map[string]string{gangKey("g2"): gangHasRoom, gangKey("g4"): gangHasRoom}
	if got := states(snap, requestConfig()); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestARequestCarriesTheConfiguredPlacementTimeout(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.PlacementTimeoutSeconds = 90
	got := (&Policy{}).Evaluate(blocked().requestable().waiting("gang", 4).build(), cfg)
	if len(got) != 1 {
		t.Fatalf("candidates = %+v, want one request", got)
	}
	if !got[0].Executable {
		t.Errorf("candidate is advisory, want executable")
	}
	if got[0].PlacementTimeout != 90*time.Second {
		t.Errorf("PlacementTimeout = %v, want 90s", got[0].PlacementTimeout)
	}
}

func TestPlanStepsHonorsDomainRolesLimitsAndQuota(t *testing.T) {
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
	movedUnits := func(moves []plan.Move) []string {
		var out []string
		for _, move := range moves {
			out = append(out, move.Unit)
		}
		return out
	}
	if got, want := movedUnits(serve(nil).planSteps(4, 2, donor{}, nil)), []string{"x", "y"}; !slices.Equal(got, want) {
		t.Fatalf("the plan moves %v, want %v", got, want)
	}
	for name, tc := range map[string]struct {
		edit   func(*serving)
		donor  donor
		barred map[string]bool
		gangs  int
		want   []string
	}{
		"one gang waits":                   {gangs: 1, want: []string{"x"}},
		"a pass that asked for nine moves": {edit: func(s *serving) { s.moves = 9 }, gangs: 2, want: []string{"x"}},
		"a takes a replacement":            {edit: func(s *serving) { s.sites[0].spent = true }, gangs: 2, want: []string{"y"}},
		"a starts no step":                 {edit: func(s *serving) { s.sites[0].closed = true }, gangs: 2, want: []string{"y"}},
		"a is left out":                    {barred: map[string]bool{"a": true}, gangs: 2, want: []string{"y"}},
		"the gangs may run in b only":      {donor: donor{allowed: map[string]bool{"b": true}}, gangs: 2, want: []string{"y"}},
		"c has room for one replacement":   {edit: func(s *serving) { s.sites[2].now = 1 }, gangs: 2, want: []string{"x"}},
		"gangs took the room of b and c": {
			edit:  func(s *serving) { s.sites[1].Free, s.sites[2].Free = 0, 0 },
			donor: donor{allowed: map[string]bool{"a": true}},
			gangs: 2,
		},
		"x moved once already": {
			edit:  func(s *serving) { s.owners["x"] = 1 },
			donor: donor{allowed: map[string]bool{"a": true}},
			gangs: 2,
		},
		"a pass that asked for ten moves": {edit: func(s *serving) { s.moves = 10 }, gangs: 2},
		"x lacks quota beside what is held": {
			edit: func(s *serving) {
				s.claims.held["q"] = 1
				s.sites[0].Units[0].Draws = []plan.Draw{{Quota: "q", Cost: 4, Ceiling: 4}}
			},
			gangs: 2,
			want:  []string{"y"},
		},
		// a is closed and has one node that is only about to be free: a
		// plan that finishes it counts that node, and frees nothing else.
		"a is being finished": {
			edit:  func(s *serving) { s.sites[0].closed, s.sites[0].now = true, 2 },
			donor: donor{finish: "a"},
			gangs: 1,
			want:  []string{"x"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := movedUnits(serve(tc.edit).planSteps(4, tc.gangs, tc.donor, tc.barred))
			if !slices.Equal(got, tc.want) {
				t.Errorf("the plan moves %v, want %v", got, tc.want)
			}
		})
	}
	// A plan that starts a domain does not count the node of a that is
	// only about to be free.
	s := serve(func(s *serving) { s.sites[0].now = 2 })
	if got := s.planSteps(4, 1, donor{allowed: map[string]bool{"a": true}}, nil); len(got) != 0 {
		t.Errorf("a has two nodes free now: plan = %+v, want none", got)
	}
}

func TestCommitUpdatesDomainRoomClaimsAndStepNumbers(t *testing.T) {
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
	gang := snapshot.WaitingGang{Workload: prod("gang"), Component: v1beta1.EngineComponent, Nodes: 4}
	move := plan.Move{Unit: "x", Owner: "w", Size: 2, From: "a", To: "b"}
	got := s.commit(gang, []plan.Move{move})
	wantReq := []request{{Move: move, beneficiary: beneficiary(gang, "a")}}
	if diff := cmp.Diff(wantReq, got, cmp.AllowUnexported(request{})); diff != "" {
		t.Fatalf("commit requests (-want +got):\n%s", diff)
	}
	if s.steps != 1 || s.moves != 1 {
		t.Fatalf("steps = %d, moves = %d; want 1, 1", s.steps, s.moves)
	}
	// a had 3 free nodes and gets 2 more: the gang takes 4, and a takes no
	// work. b gives up 2 of its 3 and gives no work. w moved once, so its
	// other Instance stays.
	want := []site{
		{Domain: plan.Domain{Name: "a", Free: 1, Units: []plan.Unit{}}, now: 3, closed: true},
		{Domain: plan.Domain{Name: "b", Free: 1, Units: []plan.Unit{{Key: "y", Owner: "v", Size: 1}}}, now: 1, spent: true},
	}
	if diff := cmp.Diff(want, s.sites, cmp.AllowUnexported(site{})); diff != "" {
		t.Errorf("sites (-want +got):\n%s", diff)
	}
	if got, want := s.claims.held, map[string]int64{"q": 8}; !maps.Equal(got, want) {
		t.Errorf("claims = %v, want %v", got, want)
	}
	if got := s.commit(gang, []plan.Move{{Unit: "y", Owner: "v", Size: 1, From: "b", To: "a"}}); got[0].Step != 1 {
		t.Errorf("the next step is numbered %d, want 1", got[0].Step)
	}
}

func TestGangsOfDifferentSizesArePlannedApart(t *testing.T) {
	// Each domain has two nodes and is one move away from room for the
	// small gang, the older one. No domain can hold the large gang.
	snap := newCluster().domain("a", 2).domain("b", 2).domain("c", 2).domain("d", 2).
		instance("prod/w", "a-0").instance("prod/x", "b-0").instance("prod/y", "c-0").instance("prod/z", "d-0").
		requestable().waiting("small", 2, waited(time.Hour)).waiting("large", 4).build()
	cfg := requestConfig()
	want := []string{"w a-0>b prod/small/engine/0@a"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
	if got := states(snap, cfg)[gangKey("large")]; got != gangNoPlan {
		t.Errorf("the large gang's state = %q, want %q", got, gangNoPlan)
	}
}

func TestARequestClaimsTheNodesOfItsInstanceAndHintsAtThree(t *testing.T) {
	cfg := requestConfig(8)
	// a needs its four-node Instance gone for the gang, and b has the room.
	snap := newCluster().domain("a", 8).domain("b", 6).
		instance("prod/wide", "a-0", "a-1", "a-2", "a-3").occupant("b-0").
		requestable().waiting("gang", 8).build()
	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 1 {
		t.Fatalf("candidates = %+v, want one request", got)
	}
	if !got[0].Executable {
		t.Errorf("candidate is advisory, want executable")
	}
	if got[0].Nodes != 4 {
		t.Errorf("Nodes = %d, want 4", got[0].Nodes)
	}
	wantHints := []string{"b-1", "b-2", "b-3"}
	if !slices.Equal(got[0].HintTargetNodes, wantHints) || len(got[0].HintTargetNodes) != policy.MaxHintTargets {
		t.Errorf("HintTargetNodes = %v, want %v (len %d)", got[0].HintTargetNodes, wantHints, policy.MaxHintTargets)
	}
}

func TestAMoveInFlightMakesRoomOnlyWhileItProgresses(t *testing.T) {
	cfg := testConfig() // the placement timeout is 5 minutes
	now := testutil.ReferenceTime
	surge := int32(1)
	for name, tc := range map[string]struct {
		move snapshot.InFlight
		want bool
	}{
		"requested a minute ago": {
			move: snapshot.InFlight{RequestedAt: now.Add(-time.Minute)},
			want: true,
		},
		"no replacement after the placement timeout": {
			move: snapshot.InFlight{RequestedAt: now.Add(-5 * time.Minute)},
		},
		"accepted, no replacement after the timeout": {
			move: snapshot.InFlight{RequestedAt: now.Add(-time.Hour), Phase: v1beta1.MigrationPhaseAccepted},
		},
		"a replacement for 29 minutes": {
			move: snapshot.InFlight{
				RequestedAt:   now.Add(-29 * time.Minute),
				SurgeInstance: &surge,
				Phase:         v1beta1.MigrationPhaseSurgePending,
			},
			want: true,
		},
		"a replacement that is not ready after 30 min": {
			move: snapshot.InFlight{
				RequestedAt:   now.Add(-30 * time.Minute),
				SurgeInstance: &surge,
				Phase:         v1beta1.MigrationPhaseSurgePending,
			},
		},
		"the replacement serves, however long it took": {
			move: snapshot.InFlight{
				RequestedAt:   now.Add(-time.Hour),
				SurgeInstance: &surge,
				Phase:         v1beta1.MigrationPhaseSurgeReady,
			},
			want: true,
		},
		"the source drains, however long it took": {
			move: snapshot.InFlight{
				RequestedAt:   now.Add(-time.Hour),
				SurgeInstance: &surge,
				Phase:         v1beta1.MigrationPhaseDraining,
			},
			want: true,
		},
		"a request that does not say when it was made": {},
	} {
		t.Run(name, func(t *testing.T) {
			if got := makesRoom(&tc.move, cfg, now); got != tc.want {
				t.Errorf("makes room = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestNoMoveOfAnInstanceThatCoolsOrMigrates(t *testing.T) {
	recent := testutil.ReferenceTime.Add(-5 * time.Minute)
	for name, mark := range map[string]func(*snapshot.Workload){
		"moved five minutes ago": func(w *snapshot.Workload) { w.LastMigration = &recent },
		"migrates now": func(w *snapshot.Workload) {
			w.ActiveMigrations = []snapshot.InFlight{{
				UUID: "u", Component: v1beta1.EngineComponent, Instance: 7, RequestedAt: recent,
			}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			pool := func() *cluster {
				return newCluster().domain("a", 4).domain("b", 4).
					instance("prod/small", "a-0").occupant("b-0").occupant("b-1").
					requestable().waiting("gang", 4)
			}
			want := []string{"small a-0>b prod/gang/engine/0@a"}
			if got := ask(pool().build(), requestConfig()); !slices.Equal(got, want) {
				t.Fatalf("before, Alfred asks for %v, want %v", got, want)
			}
			c := pool()
			c.b.ConfigureWorkload("prod/small", mark)
			if got := ask(c.build(), requestConfig()); len(got) != 0 {
				t.Errorf("Alfred asks for %v, want nothing", got)
			}
		})
	}
}

func TestADomainThatWorkLeavesAndLandsInIsClosedAndSpent(t *testing.T) {
	cfg := requestConfig()
	// m is moving out of c, and the replacement of x, which runs in a, must
	// still take a node of c.
	snap := newCluster().domain("a", 4).domain("c", 4).
		instance("prod/x", "a-0").instance("prod/m", "c-0").
		migratingTo("prod/x", "c").migrating("prod/m").requestable().build()
	l := poolLayout(snap, cfg)
	for _, got := range l.sites(snap, domainLabel, pending(snap)) {
		if got.Name != "c" {
			continue
		}
		// Three nodes of c are free: with m gone it has four, and x takes
		// one of them. A replacement finds two free now.
		want := site{Domain: plan.Domain{Name: "c", Free: 3}, now: 2, closed: true, spent: true}
		if diff := cmp.Diff(want, got, cmp.AllowUnexported(site{})); diff != "" {
			t.Errorf("c (-want +got):\n%s", diff)
		}
		return
	}
	t.Fatal("the pool has no domain c")
}

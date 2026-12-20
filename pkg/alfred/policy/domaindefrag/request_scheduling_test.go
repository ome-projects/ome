package domaindefrag

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestAGangIsGivenOnlyDomainsItsPodsMayRunOn(t *testing.T) {
	// a (zone west) and b (zone east) are each one move away from room for the
	// gang, unless a is built empty.
	pool := func(withS1 bool, opts ...func(*snapshot.WaitingGang)) *snapshot.ClusterSnapshot {
		c := newCluster().
			domain("a", 4, zone("west")).domain("b", 4, zone("east")).domain("c", 4, zone("east")).
			instance("prod/s2", "b-0").instance("prod/big", "c-0", "c-1").
			requestable().waiting("gang", 4, opts...)
		if withS1 {
			c.instance("prod/s1", "a-0")
		}
		return c.build()
	}
	cfg := requestConfig(4)
	if got, want := ask(pool(true), cfg), []string{"s1 a-0>c prod/gang/engine/0@a"}; !slices.Equal(got, want) {
		t.Fatalf("a gang that may run anywhere: Alfred asks for %v, want %v", got, want)
	}
	for name, rule := range map[string]snapshot.PodScheduling{
		"node selector": {NodeSelector: map[string]string{"zone": "east"}},
		"node affinity": {RequiredNodeAffinity: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"east"},
			}},
		}}}},
	} {
		t.Run(name, func(t *testing.T) {
			both := scheduling(snapshot.PodScheduling{}, rule)
			want := []string{"s2 b-0>a prod/gang/engine/0@b"}
			if got := ask(pool(true, both), cfg); !slices.Equal(got, want) {
				t.Errorf("Alfred asks for %v, want %v", got, want)
			}

			// Room in a domain the gang may not run on is not its room.
			wantEmpty := []string{"s2 b-0>c prod/gang/engine/0@b"}
			if got := ask(pool(false, scheduling(rule)), cfg); !slices.Equal(got, wantEmpty) {
				t.Errorf("a is empty: Alfred asks for %v, want %v", got, wantEmpty)
			}
		})
	}
}

func TestAGangHasRoomBesideNodesItMayNotRunOn(t *testing.T) {
	// The gang's pods run in zone east only. Domain a has two free nodes
	// there and one in zone west; b is one move away from room for the gang.
	base := func() *cluster {
		return newCluster().
			node("a-0", "a", zone("east")).node("a-1", "a", zone("east")).node("a-2", "a", zone("west")).
			domain("b", 4, zone("east")).domain("c", 4, zone("east")).
			instance("prod/s1", "b-0").instance("prod/big", "c-0", "c-1", "c-2").
			requestable().waiting("gang", 2, inZone("east"))
	}
	pool := func() *cluster {
		return base().instance("prod/s2", "b-1").instance("prod/s3", "b-2")
	}
	cfg := requestConfig(4, 2)
	gang, other := gangKey("gang"), gangKey("other")
	check := func(t *testing.T, snap *snapshot.ClusterSnapshot, want []string, wantStates map[string]string) {
		t.Helper()
		got, gangs := ask(snap, cfg), states(snap, cfg)
		if !slices.Equal(got, want) {
			t.Errorf("Alfred asks for %v, want %v", got, want)
		}
		for key, state := range wantStates {
			if gangs[key] != state {
				t.Errorf("gang %s is %q, want %q", key, gangs[key], state)
			}
		}
	}

	t.Run("two free nodes suit it", func(t *testing.T) {
		check(t, pool().build(), nil, map[string]string{gang: gangHasRoom})
	})
	t.Run("one free node suits it", func(t *testing.T) {
		snap := pool().build()
		snap.Nodes["a-1"].Cordoned = true
		check(t, snap, []string{"s1 b-0>c prod/gang/engine/0@b"}, map[string]string{gang: gangRequested})
	})
	t.Run("a step of the pass lands there", func(t *testing.T) {
		// The older gang of 4 was started domain b, which one move
		// finishes, and that move can only land in a, on any free node.
		snap := base().waiting("large", 4, waited(time.Hour)).started("large", "b").build()
		snap.Nodes["c-3"].Cordoned = true
		check(t, snap, []string{"s1 b-0>a prod/large/engine/0@b"}, map[string]string{gang: gangNoPlan})
	})
	// The room is one gang's. A second gang like it gets a move, which does
	// not land in a, where it could take the first gang's nodes; however
	// many free nodes a has in zone west, and busy ones in zone east.
	for _, more := range [][]string{nil, {"a-3", "a-4"}} {
		t.Run(fmt.Sprintf("two gangs, room for one, %d more nodes", 2*len(more)), func(t *testing.T) {
			c := pool().waiting("other", 2, inZone("east"))
			for _, node := range more {
				c.node(node, "a", zone("west")).node(node+"-busy", "a", zone("east")).
					instance("prod/busy-"+node, node+"-busy")
			}
			want := []string{"s1 b-0>c prod/other/engine/0@b"}
			check(t, c.build(), want, map[string]string{gang: gangHasRoom, other: gangRequested})
		})
	}
	t.Run("two gangs, room for both", func(t *testing.T) {
		c := pool().waiting("other", 2, inZone("east")).
			node("a-3", "a", zone("east")).node("a-4", "a", zone("east"))
		check(t, c.build(), nil, map[string]string{gang: gangHasRoom, other: gangHasRoom})
	})
}

// A domain that a step of the pass frees for one gang is no room for
// another: b was started for the gang of 4, which two moves finish. Its two
// free nodes are in zone east, where the gang of 2 runs.
func TestADomainFreedForOneGangIsNoRoomForAnother(t *testing.T) {
	snap := newCluster().
		node("b-0", "b", zone("east")).node("b-1", "b", zone("east")).
		node("b-2", "b", zone("west")).node("b-3", "b", zone("west")).
		domain("c", 4, zone("east")).
		instance("prod/s1", "b-2").instance("prod/s2", "b-3").instance("prod/big", "c-0", "c-1").
		requestable().waiting("gang", 2, inZone("east")).waiting("large", 4, waited(time.Hour)).
		started("large", "b").build()
	cfg := requestConfig(4, 2)
	want := []string{"s1 b-2>c prod/large/engine/0@b", "s2 b-3>c prod/large/engine/0@b"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Fatalf("Alfred asks for %v, want %v", got, want)
	}
	wantStates := map[string]string{gangKey("large"): gangRequested, gangKey("gang"): gangNoPlan}
	if got := states(snap, cfg); !maps.Equal(got, wantStates) {
		t.Errorf("states = %v, want %v", got, wantStates)
	}
}

func TestAGangPlacedByAnotherTopologyKeyIsLeftAlone(t *testing.T) {
	// b is one move away from room for the gang.
	pool := func(key string) *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 2).domain("b", 4).domain("c", 4).
			instance("prod/s1", "b-0").instance("prod/big", "c-0", "c-1", "c-2").
			requestable().waiting("gang", 4, func(g *snapshot.WaitingGang) { g.TopologyKey = key }).build()
	}
	cfg := requestConfig(4)
	for name, key := range map[string]string{
		"no key":                "",
		"policy's topology key": domainLabel,
	} {
		t.Run(name, func(t *testing.T) {
			if got, want := ask(pool(key), cfg), []string{"s1 b-0>a prod/gang/engine/0@b"}; !slices.Equal(got, want) {
				t.Errorf("Alfred asks for %v, want %v", got, want)
			}
		})
	}
	// Its component places it by rack: a free domain of this policy's label
	// is not what it waits for.
	snap := pool("example.com/rack")
	if got, state := ask(snap, cfg), states(snap, cfg)[gangKey("gang")]; len(got) != 0 || state != gangNoPlan {
		t.Errorf("gang placed by another label: Alfred asks for %v, state %q; want nothing, %s", got, state, gangNoPlan)
	}
}

func TestWhatNeverPreemptsIsLeftAloneWhereFreeNodesMayHoldPods(t *testing.T) {
	small := prod("small")
	neverPreempts := func(g *snapshot.WaitingGang) { g.NeverPreempts = true }
	pool := func(mover, gang bool) *snapshot.ClusterSnapshot {
		var opts []func(*snapshot.WaitingGang)
		if gang {
			opts = append(opts, neverPreempts)
		}
		snap := newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupantAt("b-0", 0).
			requestable().waiting("gang", 4, opts...).build()
		snap.Workloads[small].Components[v1beta1.EngineComponent].Instances[0].Pods[0].NeverPreempts = mover
		return snap
	}
	cfg := requestConfig()
	move := []string{"small a-0>b prod/gang/engine/0@a"}
	for name, tc := range map[string]struct {
		moverNeverPreempts bool
		gangNeverPreempts  bool
		reclaim            bool
		want               []string
	}{
		"both may preempt":                                {reclaim: true, want: move},
		"the Instance never preempts":                     {moverNeverPreempts: true, reclaim: true},
		"the gang never preempts":                         {gangNeverPreempts: true, reclaim: true},
		"neither preempts, and only empty nodes are free": {moverNeverPreempts: true, gangNeverPreempts: true, want: move},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := requestConfig()
			if tc.reclaim {
				below := int32(0)
				cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
			}
			if got := ask(pool(tc.moverNeverPreempts, tc.gangNeverPreempts), cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}

	// A gang that never preempts is given no room either.
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	snap := newCluster().domain("a", 4).requestable().waiting("gang", 4, neverPreempts).build()
	if got, want := states(snap, cfg), map[string]string{gangKey("gang"): gangNoPlan}; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestAnInstanceMovesOnlyWhereItsNodeSelectorLetsItRun(t *testing.T) {
	// The gang needs a. Its Instance s1 would move into b, the fuller
	// domain, which is in zone west. c is in zone east.
	pool := func(selector map[string]string) *snapshot.ClusterSnapshot {
		snap := newCluster().
			domain("a", 4, zone("east")).domain("b", 4, zone("west")).domain("c", 4, zone("east")).
			instance("prod/s1", "a-0").occupant("c-0").
			occupant("b-0").occupant("b-1").occupant("b-2").
			requestable().waiting("gang", 4).build()
		pods := snap.Workloads[prod("s1")].Components[v1beta1.EngineComponent].Instances[0].Pods
		pods[0].NodeSelector = selector
		return snap
	}
	cfg := requestConfig(4)
	for name, tc := range map[string]struct {
		selector map[string]string
		want     []string
	}{
		"no selector":                       {nil, []string{"s1 a-0>b prod/gang/engine/0@a"}},
		"a selector only zone east matches": {map[string]string{"zone": "east"}, []string{"s1 a-0>c prod/gang/engine/0@a"}},
		"a selector no node matches":        {map[string]string{"zone": "north"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ask(pool(tc.selector), cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGangsThatMayRunOnDifferentDomainsArePlannedApart(t *testing.T) {
	// east may run in zone east only, so its domain is b, and any, which
	// waits less long, gets a.
	snap := newCluster().
		domain("a", 4, zone("west")).domain("b", 4, zone("east")).domain("c", 4, zone("east")).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").
		occupant("c-0").occupant("c-1").
		requestable().waiting("east", 4, waited(time.Hour), inZone("east")).waiting("any", 4).build()
	want := []string{"s2 b-0>c prod/east/engine/0@b", "s1 a-0>c prod/any/engine/0@a"}
	if got := ask(snap, requestConfig(4)); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestGangsPlannedApartShareTheLimitsOfAPass(t *testing.T) {
	// a and c are in zone east, the others in zone west. east may run in
	// zone east only, so it is planned for apart from any, and first.
	pool := func(b ...string) *snapshot.ClusterSnapshot {
		c := newCluster().
			domain("a", 4, zone("east")).domain("b", 4, zone("west")).domain("c", 4, zone("east")).
			domain("d", 4, zone("west")).domain("e", 4, zone("west")).
			instance("prod/w", "a-0")
		for _, node := range b {
			c.instance("prod/w", node)
		}
		return c.instance("prod/v", "e-0").
			occupant("c-0").occupant("c-1").occupant("c-2").
			occupant("d-0").occupant("d-1").
			requestable().waiting("east", 4, waited(time.Hour), inZone("east")).waiting("any", 4).build()
	}
	cfg := requestConfig(4)
	// w moved for east, so any gets e, which needs v gone, not b, which
	// needs the other Instance of w gone.
	want := []string{"w a-0>c prod/east/engine/0@a", "v e-0>d prod/any/engine/0@e"}
	if got := ask(pool("b-0"), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
	cfg.Policies.DomainDefragmentation.MaxMoves = 1
	if got := ask(pool("b-0"), cfg); !slices.Equal(got, want[:1]) {
		t.Errorf("one move a pass: Alfred asks for %v, want %v", got, want[:1])
	}

	// With two moves per workload, b, which needs two more Instances of w
	// gone, is still out.
	cfg = requestConfig(4)
	cfg.Policies.DomainDefragmentation.MaxMovesPerWorkload = 2
	snap := pool("b-0", "b-1")
	snap.Workloads[prod("v")].Movable = false
	if got := ask(snap, cfg); !slices.Equal(got, want[:1]) {
		t.Errorf("two moves per workload: Alfred asks for %v, want %v", got, want[:1])
	}
}

func TestAGangIsGivenOnlyNodesWhoseTaintsItsPodsTolerate(t *testing.T) {
	cfg := requestConfig(4)
	gpu := testutil.NodeTainted("gpu=true:NoSchedule")
	tolerant := []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}}
	pool := func(gang []corev1.Toleration) *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 4, gpu).domain("b", 4, gpu).
			instance("prod/s1", "a-0").occupant("b-0").
			requestable().waiting("gang", 4, scheduling(snapshot.PodScheduling{Tolerations: gang}))
		c.b.ConfigureWorkload("prod/s1", func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].Tolerations = tolerant
		})
		return c.build()
	}
	want := []string{"s1 a-0>b prod/gang/engine/0@a"}
	if got := ask(pool(tolerant), cfg); !slices.Equal(got, want) {
		t.Errorf("a gang that tolerates the taint: Alfred asks for %v, want %v", got, want)
	}
	if got := ask(pool(nil), cfg); len(got) != 0 {
		t.Errorf("a gang that does not: Alfred asks for %v, want nothing", got)
	}
}

func TestAGangBelowTheReclaimPriorityIsLeftAlone(t *testing.T) {
	cfg := requestConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	pool := func(priority int32) *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupantAt("b-0", 0).
			requestable().waiting("gang", 4, func(g *snapshot.WaitingGang) { g.Priority = priority }).build()
	}
	want := []string{"small a-0>b prod/gang/engine/0@a"}
	if got := ask(pool(0), cfg); !slices.Equal(got, want) {
		t.Errorf("a gang at the reclaim priority: Alfred asks for %v, want %v", got, want)
	}
	// Free nodes may hold pods of its own rank, which it would not preempt.
	if got := ask(pool(-1), cfg); len(got) != 0 {
		t.Errorf("a gang below it: Alfred asks for %v, want nothing", got)
	}
}

func TestAnInstanceMovesOnlyWhereItsTemplatesNodeAffinityLetsItRun(t *testing.T) {
	in := func(zone string) *corev1.Affinity {
		return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{zone},
					}},
				}},
			},
		}}
	}
	// s1 would move into b, the fuller domain, which is in zone west.
	pool := func(template *corev1.Affinity) *snapshot.ClusterSnapshot {
		snap := newCluster().
			domain("a", 4, zone("east")).domain("b", 4, zone("west")).domain("c", 4, zone("east")).
			instance("prod/s1", "a-0").occupant("c-0").
			occupant("b-0").occupant("b-1").occupant("b-2").
			requestable().waiting("gang", 4).build()
		comp := snap.Workloads[prod("s1")].Components[v1beta1.EngineComponent]
		comp.IR.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
		comp.IR.Spec.Runners[0].Template.Spec.Affinity = template
		// The pod was placed by an earlier move, into zone east: its own
		// affinity says nothing about where a replacement may run.
		comp.Instances[0].Pods[0].RequiredNodeAffinity = in("east").NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		return snap
	}
	cfg := requestConfig(4)
	for name, tc := range map[string]struct {
		template *corev1.Affinity
		want     []string
	}{
		"a template with no affinity":   {nil, []string{"s1 a-0>b prod/gang/engine/0@a"}},
		"a template for zone east":      {in("east"), []string{"s1 a-0>c prod/gang/engine/0@a"}},
		"a template for a zone of none": {in("north"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ask(pool(tc.template), cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAnInstanceWithAPodLargerThanAWholeNodeStaysWhereItIs(t *testing.T) {
	cfg := requestConfig(4)
	// a-0 has twice the GPUs of the pool's other nodes.
	pool := func(gpus int64) *snapshot.ClusterSnapshot {
		c := newCluster()
		c.b.WithNode("a-0", testPool, 2*nodeGPUs, nodeLabel(domainLabel, "a"))
		snap := c.node("a-1", "a").node("a-2", "a").node("a-3", "a").domain("b", 4).
			instance("prod/big", "a-0").occupant("b-0").requestable().waiting("gang", 4).build()
		pods := snap.Workloads[prod("big")].Components[v1beta1.EngineComponent].Instances[0].Pods
		pods[0].GPUs = gpus
		return snap
	}
	want := []string{"big a-0>b prod/gang/engine/0@a"}
	if got := ask(pool(nodeGPUs), cfg); !slices.Equal(got, want) {
		t.Errorf("a pod that fits a whole node: Alfred asks for %v, want %v", got, want)
	}
	// No free node of b could hold it.
	if got := ask(pool(2*nodeGPUs), cfg); len(got) != 0 {
		t.Errorf("a pod larger than a whole node: Alfred asks for %v, want nothing", got)
	}
}

func TestGangsInDifferentZonesMoveWorkIntoOneSharedDomain(t *testing.T) {
	// Each gang may run in one zone, whose domain is one move away from room
	// for it. Its Instance may move to r, which takes both replacements.
	c := newCluster().
		domain("e", 4, zone("east"), nodeLabel("east", "yes")).
		domain("w", 4, zone("west"), nodeLabel("west", "yes")).
		domain("r", 4, zone("north"), nodeLabel("east", "yes"), nodeLabel("west", "yes")).
		instance("prod/x", "e-0").instance("prod/y", "w-0").occupant("r-0").occupant("r-1")
	for workload, selector := range map[string]map[string]string{"prod/x": {"east": "yes"}, "prod/y": {"west": "yes"}} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].NodeSelector = selector
		})
	}
	snap := c.requestable().waiting("g1", 4, inZone("east")).waiting("g2", 4, inZone("west")).build()
	got := ask(snap, requestConfig())
	slices.Sort(got)
	want := []string{"x e-0>r prod/g1/engine/0@e", "y w-0>r prod/g2/engine/0@w"}
	if !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

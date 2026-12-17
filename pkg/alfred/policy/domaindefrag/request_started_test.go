package domaindefrag

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// halfEmptied builds domain m (which needs x and y gone to fit a gang of 4,
// with x leaving), domain b (which needs only z gone and ranks first by name),
// and receiver domain r with freeInR free nodes.
func halfEmptied(freeInR int) *cluster {
	c := newCluster().domain("b", 4).domain("m", 4).domain("r", 4).
		instance("prod/z", "b-0").
		instance("prod/x", "m-0").instance("prod/y", "m-1")
	for i := 0; i < 4-freeInR; i++ {
		c.instance("prod/big", fmt.Sprintf("r-%d", i))
	}
	return c.requestable().migrating("prod/x")
}

func TestADomainStartedForAGangIsFinishedFirst(t *testing.T) {
	cfg := requestConfig(4)
	want := []string{"y m-1>r prod/gang/engine/0@m"}
	if got := ask(halfEmptied(2).waiting("gang", 4).started("gang", "m").build(), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// m is being emptied for no gang: it is left alone, and no work moves
	// into it.
	want = []string{"z b-0>r prod/gang/engine/0@b"}
	if got := ask(halfEmptied(2).waiting("gang", 4).build(), cfg); !slices.Equal(got, want) {
		t.Errorf("m was started for nobody: Alfred asks for %v, want %v", got, want)
	}
	if got := ask(halfEmptied(0).waiting("gang", 4).build(), cfg); len(got) != 0 {
		t.Errorf("m was started for nobody and only m has room: Alfred asks for %v, want nothing", got)
	}
}

func TestAGangGetsNoMoreDomainsThanItsLimitADay(t *testing.T) {
	cfg := requestConfig(4)
	// Two domains were started for the gang: m, which x is leaving, and one
	// that is gone. Finishing m is all the gang may still get.
	want := []string{"y m-1>r prod/gang/engine/0@m"}
	c := halfEmptied(2).waiting("gang", 4).started("gang", "m").started("gang", "gone")
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}

	// Neither started domain can be finished. b would be a third.
	c = halfEmptied(2).waiting("gang", 4).started("gang", "gone").started("gang", "gone-too")
	if got := ask(c.build(), cfg); len(got) != 0 {
		t.Errorf("at its limit: Alfred asks for %v, want nothing", got)
	}
	// One domain short of its limit, it may start another.
	want = []string{"z b-0>r prod/gang/engine/0@b"}
	c = halfEmptied(2).waiting("gang", 4).started("gang", "gone")
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("one domain short of its limit: Alfred asks for %v, want %v", got, want)
	}

	// Another gang's domains do not count.
	c = halfEmptied(2).waiting("gang", 4).started("other", "gone").started("other", "gone-too")
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("another gang at its limit: Alfred asks for %v, want %v", got, want)
	}
}

func TestADomainStartedForAGangTakesNoWorkOfALaterStep(t *testing.T) {
	// x and z are each one move away from room for a gang. y has one free
	// node, which the first step takes. The second step could only move
	// into x, which the first step is emptying.
	c := newCluster().domain("x", 4).domain("y", 4).domain("z", 4).
		instance("prod/u1", "x-0").instance("prod/u2", "z-0").
		occupant("y-0").occupant("y-1").occupant("y-2").
		requestable().waiting("g0", 4).waiting("g1", 4)
	cfg := requestConfig(4)
	want := []string{"u1 x-0>y prod/g0/engine/0@x"}
	if got := ask(c.build(), cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAStartedDomainIsNotFinishedIntoAnotherDomainBeingEmptied(t *testing.T) {
	cfg := requestConfig(4)
	// m and n were both started for the gang: x is leaving m, and y must still
	// leave m. With n not being emptied, y has room in n.
	pool := func() *cluster {
		return newCluster().domain("m", 4).domain("n", 4).
			instance("prod/x", "m-0").instance("prod/y", "m-1").
			instance("prod/z", "n-0").instance("prod/q", "n-1").
			requestable().waiting("gang", 4).started("gang", "m").started("gang", "n").
			migrating("prod/x")
	}
	want := []string{"y m-1>n prod/gang/engine/0@m"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("n is not being emptied: Alfred asks for %v, want %v", got, want)
	}
	// With z also leaving n, neither domain can take the other's Instance.
	both := pool().migrating("prod/z").build()
	if got := ask(both, cfg); len(got) != 0 {
		t.Errorf("both m and n are being emptied: Alfred asks for %v, want nothing", got)
	}
	if got, want := states(both, cfg), map[string]string{gangKey("gang"): gangAtLimit}; !maps.Equal(got, want) {
		t.Errorf("both m and n are being emptied: states = %v, want %v", got, want)
	}
}

func TestADomainStartedForAGangIsItsRoomFirst(t *testing.T) {
	cfg := requestConfig(4)
	// m was started for young: x is leaving it, and then it has room for a
	// gang. old waits longer and has no other room.
	base := func() *cluster {
		return newCluster().domain("m", 4).domain("r", 4).
			instance("prod/x", "m-0").
			occupant("r-0").occupant("r-1").
			requestable().waiting("old", 4, waited(time.Hour)).waiting("young", 4).migrating("prod/x")
	}
	want := map[string]string{gangKey("old"): gangNoPlan, gangKey("young"): gangHasRoom}
	if got := states(base().started("young", "m").build(), cfg); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	// With no gang it was started for, the room is the oldest gang's.
	want = map[string]string{gangKey("old"): gangHasRoom, gangKey("young"): gangNoPlan}
	if got := states(base().build(), cfg); !maps.Equal(got, want) {
		t.Errorf("no domain started: states = %v, want %v", got, want)
	}
}

func TestADomainTakesNoMoreMovesForAGangThanAPlanMayHold(t *testing.T) {
	// Each case gives a domain a budget of three moves per gang per day.
	for name, tc := range map[string]struct {
		maxDomains int
		build      func() *snapshot.ClusterSnapshot
		want       []string
		wantStates map[string]string
	}{
		"one move needed, two moves so far": {
			maxDomains: 2,
			build: func() *snapshot.ClusterSnapshot {
				return newCluster().domain("m", 4).domain("r", 4).
					instance("prod/y", "m-1").occupant("r-0").
					requestable().waiting("gang", 4).moved("gang", "m", 2).started("gang", "gone").build()
			},
			want:       []string{"y m-1>r prod/gang/engine/0@m"},
			wantStates: map[string]string{gangKey("gang"): gangRequested},
		},
		"one move needed, three moves so far": {
			maxDomains: 2,
			build: func() *snapshot.ClusterSnapshot {
				return newCluster().domain("m", 4).domain("r", 4).
					instance("prod/y", "m-1").occupant("r-0").
					requestable().waiting("gang", 4).moved("gang", "m", 3).started("gang", "gone").build()
			},
			wantStates: map[string]string{gangKey("gang"): gangAtLimit},
		},
		"two moves needed, one move so far": {
			maxDomains: 1,
			build: func() *snapshot.ClusterSnapshot {
				return newCluster().domain("m", 4).domain("r", 4).
					instance("prod/x", "m-0").instance("prod/y", "m-1").occupant("r-0").
					requestable().waiting("gang", 4).moved("gang", "m", 1).build()
			},
			want:       []string{"x m-0>r prod/gang/engine/0@m", "y m-1>r prod/gang/engine/0@m"},
			wantStates: map[string]string{gangKey("gang"): gangRequested},
		},
		"two moves needed, two moves so far": {
			maxDomains: 1,
			build: func() *snapshot.ClusterSnapshot {
				return newCluster().domain("m", 4).domain("r", 4).
					instance("prod/x", "m-0").instance("prod/y", "m-1").occupant("r-0").
					requestable().waiting("gang", 4).moved("gang", "m", 2).build()
			},
			wantStates: map[string]string{gangKey("gang"): gangAtLimit},
		},
		"two moves needed, two moves so far for early, another gang waits": {
			maxDomains: 2,
			build: func() *snapshot.ClusterSnapshot {
				return newCluster().domain("d", 4).domain("r", 4).
					instance("prod/x", "d-0").instance("prod/y", "d-1").occupant("r-0").
					requestable().waiting("early", 4).waiting("late", 4).moved("early", "d", 2).build()
			},
			want:       []string{"x d-0>r prod/late/engine/0@d", "y d-1>r prod/late/engine/0@d"},
			wantStates: map[string]string{gangKey("early"): gangNoPlan, gangKey("late"): gangRequested},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := requestConfig(4)
			cfg.Policies.DomainDefragmentation.MaxMoves = 3
			cfg.Policies.DomainDefragmentation.MaxDomainsPerGang = tc.maxDomains
			snap := tc.build()
			if got := ask(snap, cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
			if got := states(snap, cfg); !maps.Equal(got, tc.wantStates) {
				t.Errorf("states = %v, want %v", got, tc.wantStates)
			}
		})
	}
}

func TestADomainStartedForTwoGangsIsFinishedByTheOldestWithMovesLeft(t *testing.T) {
	cfg := requestConfig(4)
	cfg.Policies.DomainDefragmentation.MaxMoves = 3
	// m was started for both gangs and still needs y gone.
	pool := func(olderMoves int) *snapshot.ClusterSnapshot {
		return newCluster().domain("m", 4).domain("r", 4).
			instance("prod/y", "m-0").occupant("r-0").
			requestable().waiting("older", 4, waited(time.Hour)).waiting("younger", 4).
			moved("older", "m", olderMoves).started("younger", "m").build()
	}
	for name, tc := range map[string]struct {
		olderMoves int
		want       string
	}{
		"the older gang has moves left in m": {1, "y m-0>r prod/older/engine/0@m"},
		"the older gang had its three moves": {3, "y m-0>r prod/younger/engine/0@m"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ask(pool(tc.olderMoves), cfg); !slices.Equal(got, []string{tc.want}) {
				t.Errorf("Alfred asks for %v, want [%s]", got, tc.want)
			}
		})
	}
}

func TestADomainIsOnlyStartedForAGangThatMayUseIt(t *testing.T) {
	cfg := requestConfig(4)
	// a is empty, in zone west, and was started for early.
	pool := func(early ...func(*snapshot.WaitingGang)) *snapshot.ClusterSnapshot {
		early = append(early, waited(time.Hour))
		return newCluster().domain("a", 4, zone("west")).
			requestable().waiting("early", 4, early...).waiting("late", 4).started("early", "a").build()
	}
	want := map[string]string{gangKey("early"): gangNoPlan, gangKey("late"): gangHasRoom}
	if got := states(pool(inZone("east")), cfg); !maps.Equal(got, want) {
		t.Errorf("a gang that may not run in a: states = %v, want %v", got, want)
	}
	want = map[string]string{gangKey("early"): gangHasRoom, gangKey("late"): gangNoPlan}
	if got := states(pool(), cfg); !maps.Equal(got, want) {
		t.Errorf("a gang that may: states = %v, want %v", got, want)
	}

	// A domain of 6 nodes started for a gang of 4 has room for a gang of 2
	// once that gang has its own.
	snap := newCluster().domain("a", 6).requestable().
		waiting("four", 4).waiting("two", 2, waited(time.Hour)).started("four", "a").build()
	want = map[string]string{gangKey("four"): gangHasRoom, gangKey("two"): gangHasRoom}
	if got := states(snap, cfg); !maps.Equal(got, want) {
		t.Errorf("room left in a started domain: states = %v, want %v", got, want)
	}
}

func TestAGangWithRoomElsewhereFinishesNoDomain(t *testing.T) {
	cfg := requestConfig(4)
	// m was started for the gang and still needs y gone, which could go to
	// q. r has room for the gang.
	snap := newCluster().domain("m", 4).domain("q", 2).domain("r", 4).
		instance("prod/y", "m-0").occupant("q-0").
		requestable().waiting("gang", 4).started("gang", "m").build()
	if got := ask(snap, cfg); len(got) != 0 {
		t.Errorf("Alfred asks for %v, want nothing", got)
	}
	if got, want := states(snap, cfg), map[string]string{gangKey("gang"): gangHasRoom}; !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}

	// A gang takes the room of a domain started for it before other room:
	// m, though r is tighter. The other gang may run in r's zone only.
	snap = newCluster().domain("m", 5, zone("west")).domain("r", 4, zone("east")).
		requestable().waiting("gang", 4).waiting("east", 4, inZone("east")).started("gang", "m").build()
	want := map[string]string{gangKey("gang"): gangHasRoom, gangKey("east"): gangHasRoom}
	if got := states(snap, cfg); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestADomainNoGangMayTakeAStepOutOfIsLeftToTheNextPlan(t *testing.T) {
	cfg := requestConfig(4)
	d := &cfg.Policies.DomainDefragmentation
	d.MaxMoves, d.MaxDomainsPerGang = 3, 3
	// d, e and f are each one move away from room for the gang, which had
	// its three moves out of d and out of e.
	snap := newCluster().domain("d", 4).domain("e", 4).domain("f", 4).domain("r", 4).
		instance("prod/x", "d-0").instance("prod/y", "e-0").instance("prod/z", "f-0").
		occupant("r-0").
		requestable().waiting("gang", 4).moved("gang", "d", 3).moved("gang", "e", 3).build()
	want := []string{"z f-0>d prod/gang/engine/0@f"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestADomainStartedForAGangThatMayNotRunThereIsNotFinishedForIt(t *testing.T) {
	cfg := requestConfig(4)
	// a, in zone west, was started for the gang and needs y gone.
	pool := func(gang ...func(*snapshot.WaitingGang)) *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4, zone("west")).domain("r", 4, zone("east")).
			instance("prod/y", "a-0").occupant("r-0").
			requestable().waiting("gang", 4, gang...).started("gang", "a").build()
	}
	want := []string{"y a-0>r prod/gang/engine/0@a"}
	if got := ask(pool(), cfg); !slices.Equal(got, want) {
		t.Fatalf("a gang that may run anywhere: Alfred asks for %v, want %v", got, want)
	}
	east := pool(inZone("east"))
	if got := ask(east, cfg); len(got) != 0 {
		t.Errorf("a gang that may run in zone east only: Alfred asks for %v, want nothing", got)
	}
	if got, want := states(east, cfg), map[string]string{gangKey("gang"): gangNoPlan}; !maps.Equal(got, want) {
		t.Errorf("a gang that may run in zone east only: states = %v, want %v", got, want)
	}
}

// The limit of domains per gang must hold while a node of a domain started
// for the gang empties for a reason of its own.
func TestTheDomainLimitHoldsWhileAStartedDomainHasALeavingNode(t *testing.T) {
	cfg := requestConfig(4)
	// m was started for the gang, and prod/fixed keeps it from ever fitting
	// the gang. b is one move away from room for it.
	for name, tc := range map[string]struct {
		leaving func(*cluster) *cluster
		want    string
	}{
		"a pod outside OME terminates in m": {
			func(c *cluster) *cluster { return c.occupant("m-1").terminating("m-1") },
			"z b-0>m prod/gang/engine/0@b",
		},
		"a move is in flight out of m": {
			func(c *cluster) *cluster { return c.instance("prod/x", "m-1").migrating("prod/x") },
			"z b-0>r prod/gang/engine/0@b",
		},
	} {
		t.Run(name, func(t *testing.T) {
			pool := func() *cluster {
				return tc.leaving(newCluster().domain("m", 4).domain("b", 4).domain("r", 4).
					instance("prod/fixed", "m-0").immovable("prod/fixed").
					instance("prod/z", "b-0").instance("prod/big", "r-0", "r-1").
					requestable().waiting("gang", 4).started("gang", "m"))
			}
			if got := ask(pool().build(), cfg); !slices.Equal(got, []string{tc.want}) {
				t.Fatalf("one domain so far: Alfred asks for %v, want [%s]", got, tc.want)
			}
			atLimit := pool().started("gang", "gone").build()
			if got := ask(atLimit, cfg); len(got) != 0 {
				t.Errorf("two domains so far: Alfred asks for %v, want nothing", got)
			}
			if got, want := states(atLimit, cfg), map[string]string{gangKey("gang"): gangAtLimit}; !maps.Equal(got, want) {
				t.Errorf("two domains so far: states = %v, want %v", got, want)
			}
		})
	}
}

func TestAGangAtItsLimitGetsNoMoveHoweverManyMovesItHad(t *testing.T) {
	cfg := requestConfig(4)
	pool := func() *cluster {
		return newCluster().domain("m", 4).domain("n", 4).domain("r", 4).
			instance("prod/late", "m-0").instance("prod/later", "n-0").
			instance("prod/big", "r-0", "r-1").
			requestable().waiting("gang", 4)
	}
	want := []string{"late m-0>r prod/gang/engine/0@m"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("no moves today: Alfred asks for %v, want %v", got, want)
	}
	// m and n were emptied for the gang earlier today, with 30 moves in all.
	// No move is in flight. The gang did not start, and other work landed
	// in m and n since.
	snap := pool().moved("gang", "m", 14).moved("gang", "n", 16).build()
	if got := ask(snap, cfg); len(got) != 0 {
		t.Errorf("after 30 moves across m and n: Alfred asks for %v, want nothing", got)
	}
	if got, want := states(snap, cfg), map[string]string{gangKey("gang"): gangAtLimit}; !maps.Equal(got, want) {
		t.Errorf("after 30 moves across m and n: states = %v, want %v", got, want)
	}
}

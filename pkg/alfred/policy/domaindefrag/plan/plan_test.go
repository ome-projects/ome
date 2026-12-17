package plan

import (
	"fmt"
	"iter"
	"maps"
	"math/rand"
	"slices"
	"testing"
)

// single is a unit of one node.
func single(key string) Unit { return Unit{Key: key, Owner: key, Size: 1} }

// gang is a unit of the size, owned by the workload.
func gang(key, owner string, size int) Unit { return Unit{Key: key, Owner: owner, Size: size} }

// inClass names the unit's class.
func inClass(unit Unit, class string) Unit {
	unit.Class = class
	return unit
}

// only limits the domains a unit may move to.
func only(unit Unit, domains ...string) Unit {
	unit.Only = map[string]bool{}
	for _, domain := range domains {
		unit.Only[domain] = true
	}
	return unit
}

// barred lists domains the unit may not move to.
func barred(unit Unit, domains ...string) Unit {
	unit.Only = maps.Clone(unit.Only)
	for _, domain := range domains {
		unit.Only[domain] = false
	}
	return unit
}

// quota makes the unit's replacement draw cost on the quota too, and lets
// the unit move only while no more than ceiling is drawn on it.
func quota(unit Unit, name string, cost, ceiling int64) Unit {
	unit.Draws = append(slices.Clone(unit.Draws), Draw{Quota: name, Cost: cost, Ceiling: ceiling})
	return unit
}

var (
	unlimited    = Limits{Moves: 1000, PerOwner: 1000}
	defaultSizes = []int{16, 8, 4, 2}
)

func TestHeadroomAndPacked(t *testing.T) {
	domains := []Domain{
		{Name: "a", Free: 15, Units: []Unit{single("p")}},
		{Name: "b", Free: 5, Units: []Unit{gang("g", "svc", 4), gang("h", "svc", 4), gang("i", "svc", 4), single("q")}},
		{Name: "c", Free: 18},
	}
	sizes := []int{16, 8, 4}
	if got, want := Headroom(domains, sizes), []int{1, 3, 8}; !slices.Equal(got, want) {
		t.Errorf("Headroom = %v, want %v: each domain counts only whole gangs", got, want)
	}
	if got, want := Packed(domains, sizes), []int{2, 4, 9}; !slices.Equal(got, want) {
		t.Errorf("Packed = %v, want %v: 38 free nodes gathered in as few domains as possible", got, want)
	}
}

func TestPackedIsBoundedByTheRoomADomainCanFree(t *testing.T) {
	domains := []Domain{{Name: "a", Free: 12}, {Name: "b", Free: 4}}
	if got, want := Packed(domains, []int{16, 8}), []int{0, 1}; !slices.Equal(got, want) {
		t.Errorf("Packed = %v, want %v: neither domain can free 16 nodes, and only one can free 8", got, want)
	}
}

func TestPlan(t *testing.T) {
	for name, tc := range map[string]struct {
		domains []Domain
		sizes   []int
		limits  Limits
		want    []Move
		after   []int
	}{
		"a unit alone in a domain moves into room that fits no large gang": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 5, Units: []Unit{gang("g", "svc", 4)}},
			},
			sizes: []int{16, 8}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "b", Gains: 16}},
			after: []int{1, 2},
		},
		"no move takes room that holds a large gang": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 16},
			},
			sizes: []int{16}, limits: unlimited, after: []int{1},
		},
		"the domain that needs the fewest moves is freed": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{single("p"), single("q")}},
				{Name: "b", Free: 15, Units: []Unit{single("r")}},
				{Name: "c", Free: 2},
			},
			sizes: []int{16}, limits: Limits{Moves: 2, PerOwner: 1},
			want:  []Move{{Unit: "r", Owner: "r", Size: 1, From: "b", To: "c", Gains: 16}},
			after: []int{1},
		},
		"one unit that frees the room alone leaves, the smallest such": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{gang("big", "svc", 4), gang("small", "svc", 2), single("p")}},
				{Name: "b", Free: 7},
			},
			sizes: []int{16}, limits: unlimited,
			want:  []Move{{Unit: "small", Owner: "svc", Size: 2, From: "a", To: "b", Gains: 16}},
			after: []int{1},
		},
		"a step stops once its gang fits": {
			domains: []Domain{
				{Name: "a", Free: 2, Units: []Unit{single("p"), single("q"), single("r"), single("s")}},
				{Name: "b", Free: 3},
			},
			sizes: []int{4}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "b", Gains: 4},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "b", Gains: 4},
			},
			after: []int{1},
		},
		"destinations rank by the remainder for the size the step works for": {
			// b has the smallest remainder for gangs of 4, c for gangs of 8.
			domains: []Domain{
				{Name: "a", Free: 3, Units: []Unit{single("p")}},
				{Name: "b", Free: 5},
				{Name: "c", Free: 2},
				{Name: "d", Free: 6},
			},
			sizes: []int{8, 4}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "b", Gains: 4}},
			after: []int{0, 3},
		},
		"several units leave when none frees the room alone": {
			domains: []Domain{
				{Name: "a", Free: 12, Units: []Unit{gang("g", "x", 2), gang("h", "y", 2)}},
				{Name: "b", Free: 2},
				{Name: "c", Free: 3},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "g", Owner: "x", Size: 2, From: "a", To: "b", Gains: 16},
				{Unit: "h", Owner: "y", Size: 2, From: "a", To: "c", Gains: 16},
			},
			after: []int{1},
		},
		"two units of one step may land in one domain": {
			domains: []Domain{
				{Name: "a", Free: 12, Units: []Unit{gang("g", "x", 2), gang("h", "y", 2)}},
				{Name: "b", Free: 4},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "g", Owner: "x", Size: 2, From: "a", To: "b", Gains: 16},
				{Unit: "h", Owner: "y", Size: 2, From: "a", To: "b", Gains: 16},
			},
			after: []int{1},
		},
		"of two destinations with the same remainder, the one with less free room": {
			domains: []Domain{
				{Name: "a", Free: 3, Units: []Unit{single("p")}},
				{Name: "b", Free: 5},
				{Name: "c", Free: 1},
			},
			sizes: []int{4}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 4}},
			after: []int{2},
		},
		"of two destinations alike in remainder and free room, the first by name": {
			// g may go to c only, which leaves c the room d has.
			domains: []Domain{
				{Name: "a", Free: 12, Units: []Unit{only(gang("g", "x", 2), "c"), gang("h", "y", 2)}},
				{Name: "c", Free: 4},
				{Name: "d", Free: 2},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "g", Owner: "x", Size: 2, From: "a", To: "c", Gains: 16},
				{Unit: "h", Owner: "y", Size: 2, From: "a", To: "c", Gains: 16},
			},
			after: []int{1},
		},
		"a later step has the next number": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "c", Free: 4},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "b", To: "c", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a unit moves only to a domain it may move to": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{only(single("p"), "c")}},
				{Name: "b", Free: 1},
				{Name: "c", Free: 2},
			},
			sizes: []int{16}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16}},
			after: []int{1},
		},
		"a unit that may move nowhere stays": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{only(single("p"))}},
				{Name: "b", Free: 5},
			},
			sizes: []int{16}, limits: unlimited, after: []int{0},
		},
		"a larger size gains before a smaller one": {
			domains: []Domain{
				{Name: "a", Free: 7, Units: []Unit{single("p")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "c", Free: 1},
			},
			sizes: []int{16, 8}, limits: Limits{Moves: 1, PerOwner: 1},
			want:  []Move{{Unit: "q", Owner: "q", Size: 1, From: "b", To: "c", Gains: 16}},
			after: []int{1, 2},
		},
		"a smaller size gains once the larger cannot": {
			domains: []Domain{
				{Name: "a", Free: 7, Units: []Unit{single("p")}},
				{Name: "b", Free: 3},
			},
			sizes: []int{16, 8}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "b", Gains: 8}},
			after: []int{0, 1},
		},
		"a gang of a smaller size is not bought with one of a larger size": {
			domains: []Domain{
				{Name: "a", Free: 3, Units: []Unit{single("p")}},
				{Name: "b", Free: 6},
			},
			sizes: []int{6, 4}, limits: unlimited, after: []int{1, 1},
		},
		"no move costs a larger gang, even if another move of its step wins one back": {
			// Emptying a would win a gang of 6 there, but one of its units
			// would have to land in b and cost the gang of 6 that fits there.
			domains: []Domain{
				{Name: "a", Free: 0, Units: []Unit{gang("g", "x", 3), gang("h", "y", 3)}},
				{Name: "b", Free: 7},
				{Name: "c", Free: 3},
			},
			sizes: []int{6, 4}, limits: unlimited, after: []int{1, 1},
		},
		"the plan stops at the move limit": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "c", Free: 4},
			},
			sizes: []int{16}, limits: Limits{Moves: 1, PerOwner: 1},
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16}},
			after: []int{1},
		},
		"one owner moves no more units than its limit": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{gang("g", "svc", 2)}},
				{Name: "b", Free: 14, Units: []Unit{gang("h", "svc", 2)}},
				{Name: "c", Free: 6},
			},
			sizes: []int{16}, limits: Limits{Moves: 10, PerOwner: 1},
			want:  []Move{{Unit: "g", Owner: "svc", Size: 2, From: "a", To: "c", Gains: 16}},
			after: []int{1},
		},
		"a domain that work leaves takes none, though it then has room to spare": {
			domains: []Domain{
				{Name: "a", Free: 7, Units: []Unit{gang("g", "svc", 3)}},
				{Name: "b", Free: 3},
				{Name: "c", Free: 6, Units: []Unit{single("x"), single("y")}},
			},
			sizes: []int{8}, limits: unlimited,
			want:  []Move{{Unit: "g", Owner: "svc", Size: 3, From: "a", To: "b", Gains: 8}},
			after: []int{1},
		},
		"a domain that takes work gives none": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 9, Units: []Unit{single("q")}},
			},
			sizes: []int{16, 8}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "b", Gains: 16}},
			after: []int{1, 3},
		},
		"of two domains one move away, the smaller move wins": {
			domains: []Domain{
				{Name: "a", Free: 12, Units: []Unit{gang("g", "svc", 4)}},
				{Name: "b", Free: 15, Units: []Unit{single("p")}},
				{Name: "c", Free: 5},
			},
			sizes: []int{16}, limits: Limits{Moves: 1, PerOwner: 1},
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "b", To: "c", Gains: 16}},
			after: []int{1},
		},
		"no limit, no move": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 5},
			},
			sizes: []int{16}, limits: Limits{}, after: []int{0},
		},
		"a step leaves a unit in place when a later step needs its owner": {
			// The cheapest way to free a moves g's single, but only g's gang
			// can free b, and g may move one unit.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{gang("a-g", "g", 1), single("a-r"), single("a-z")}},
				{Name: "b", Free: 8, Units: []Unit{gang("b-g", "g", 4), gang("b-x", "x", 4)}},
				{Name: "s1", Free: 4},
				{Name: "s2", Free: 4},
				{Name: "s3", Free: 2},
			},
			sizes: []int{16}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "a-r", Owner: "a-r", Size: 1, From: "a", To: "s3", Gains: 16},
				{Unit: "a-z", Owner: "a-z", Size: 1, From: "a", To: "s3", Gains: 16},
				{Unit: "b-g", Owner: "g", Size: 4, From: "b", To: "s1", Step: 1, Gains: 16},
				{Unit: "b-x", Owner: "x", Size: 4, From: "b", To: "s2", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a plan that moves a larger unit wins when it ends with more headroom": {
			// Moving h, the smallest unit that frees the room, costs c a gang of 2.
			// Moving g instead frees one more node in b.
			domains: []Domain{
				{Name: "a", Free: 5},
				{Name: "b", Free: 7, Units: []Unit{gang("g", "x", 3), gang("h", "y", 2)}},
				{Name: "c", Free: 12},
			},
			sizes: []int{16, 8, 4, 2}, limits: Limits{Moves: 1, PerOwner: 2},
			want:  []Move{{Unit: "g", Owner: "x", Size: 3, From: "b", To: "a", Gains: 8}},
			after: []int{0, 2, 5, 12},
		},
		"a retry may leave the second unit of a step in place": {
			// The cheapest step out of a moves a-a and g's single a-g; only
			// g's gang can free b, and g may move one unit.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{single("a-a"), gang("a-g", "g", 1), single("a-z")}},
				{Name: "b", Free: 8, Units: []Unit{gang("b-g", "g", 4), gang("b-x", "x", 4)}},
				{Name: "s1", Free: 4},
				{Name: "s2", Free: 4},
				{Name: "s3", Free: 2},
			},
			sizes: []int{16}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "a-a", Owner: "a-a", Size: 1, From: "a", To: "s3", Gains: 16},
				{Unit: "a-z", Owner: "a-z", Size: 1, From: "a", To: "s3", Gains: 16},
				{Unit: "b-g", Owner: "g", Size: 4, From: "b", To: "s1", Step: 1, Gains: 16},
				{Unit: "b-x", Owner: "x", Size: 4, From: "b", To: "s2", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a unit with an empty key moves": {
			domains: []Domain{{Name: "a", Free: 15, Units: []Unit{single("")}}, {Name: "b", Free: 3}},
			sizes:   []int{16}, limits: unlimited,
			want:  []Move{{Unit: "", Owner: "", Size: 1, From: "a", To: "b", Gains: 16}},
			after: []int{1},
		},
		"of two retries that beat the first plan, the better wins": {
			// The first step spends g and h. Leaving g in place frees c, a
			// gang of 16; leaving h frees b, a gang of 8 only.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{gang("a-g", "g", 1), gang("a-h", "h", 1), single("a-z")}},
				{Name: "b", Free: 4, Units: []Unit{gang("b-h", "h", 4)}},
				{Name: "c", Free: 11, Units: []Unit{gang("c-g", "g", 4), single("c-y")}},
				{Name: "s", Free: 7},
			},
			sizes: []int{16, 8}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "a-h", Owner: "h", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "a-z", Owner: "a-z", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "c-g", Owner: "g", Size: 4, From: "c", To: "s", Step: 1, Gains: 16},
				{Unit: "c-y", Owner: "c-y", Size: 1, From: "c", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2, 4},
		},
		"the second unit of a step lands where the first did, not in a domain that could still give": {
			// u1 may only use w. Then w takes work and can no longer give,
			// so u2 lands there too, and x can still give its two units.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{only(single("u1"), "w"), single("u2")}},
				{Name: "w", Free: 15, Units: []Unit{only(single("w1"))}},
				{Name: "x", Free: 12, Units: []Unit{gang("x1", "x", 3), single("x2")}},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "u1", Owner: "u1", Size: 1, From: "a", To: "w", Gains: 16},
				{Unit: "u2", Owner: "u2", Size: 1, From: "a", To: "w", Gains: 16},
				{Unit: "x1", Owner: "x", Size: 3, From: "x", To: "w", Step: 1, Gains: 16},
				{Unit: "x2", Owner: "x2", Size: 1, From: "x", To: "w", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a domain whose gang its owners cannot free takes work like any other": {
			// d would gain a gang of 16 if both its units left, but they are
			// one workload's and it may move one. So p lands in d, where the
			// remainder is smallest, and e keeps the room only q may use.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 13, Units: []Unit{only(gang("q", "q", 3), "e")}},
				{Name: "d", Free: 2, Units: []Unit{gang("d1", "w", 7), gang("d2", "w", 7)}},
				{Name: "e", Free: 3},
			},
			sizes: []int{16}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "d", Gains: 16},
				{Unit: "q", Owner: "q", Size: 3, From: "b", To: "e", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"the unit that may move to fewer domains lands first": {
			// p may move to b or c, q only to b, and each has room for one.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{only(single("p"), "b", "c"), only(single("q"), "b")}},
				{Name: "b", Free: 1},
				{Name: "c", Free: 1},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "b", Gains: 16},
			},
			after: []int{1},
		},
		"a step of two moves wins over one of three though its units fit only one way": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{only(single("p"), "x", "y"), only(single("q"), "x")}},
				{Name: "b", Free: 13, Units: []Unit{single("r"), single("s"), single("t")}},
				{Name: "x", Free: 1},
				{Name: "y", Free: 1},
				{Name: "z", Free: 3},
			},
			sizes: []int{16}, limits: Limits{Moves: 3, PerOwner: 1},
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "y", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "x", Gains: 16},
			},
			after: []int{1},
		},
		"of the steps with the fewest moves, the one that moves the fewest nodes": {
			domains: []Domain{
				{Name: "a", Free: 11, Units: []Unit{gang("g", "x", 4), gang("h", "y", 4), gang("i", "z", 2)}},
				{Name: "b", Free: 8},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "g", Owner: "x", Size: 4, From: "a", To: "b", Gains: 16},
				{Unit: "i", Owner: "z", Size: 2, From: "a", To: "b", Gains: 16},
			},
			after: []int{1},
		},
		"a unit lands where no other step could have freed room": {
			// b gains a gang once g leaves, c gains none whatever leaves.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 13, Units: []Unit{gang("g", "svc", 3)}},
				{Name: "c", Free: 15},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16},
				{Unit: "g", Owner: "svc", Size: 3, From: "b", To: "c", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a unit lands where it costs the fewest gangs of a smaller size": {
			// In b the unit would cost a gang of 4, in c none.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 8},
				{Name: "c", Free: 9},
			},
			sizes: []int{16, 4}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16}},
			after: []int{1, 8},
		},
		"a unit tries its next destination when a later unit finds none": {
			// p may move to x or y, q to w or x, but w has no room: p must leave
			// x to q though x ranks first by name.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{only(single("p"), "x", "y"), only(single("q"), "w", "x")}},
				{Name: "w", Free: 0},
				{Name: "x", Free: 1},
				{Name: "y", Free: 1},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "y", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "x", Gains: 16},
			},
			after: []int{1},
		},
		"the unit that may move to fewer domains takes the best destination": {
			// q may move to b or d, p to b, c or e: q lands first and takes b.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{only(single("p"), "b", "c", "e"), only(single("q"), "b", "d")}},
				{Name: "b", Free: 1},
				{Name: "c", Free: 1},
				{Name: "d", Free: 1},
				{Name: "e", Free: 1},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "b", Gains: 16},
			},
			after: []int{1},
		},
		"work lands where work landed before rather than where it could still be freed": {
			// p may only move to x, which then can no longer give its unit. q
			// lands in x too, so w can still give its units.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{only(single("p"), "x")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "w", Free: 12, Units: []Unit{gang("w1", "w", 2), gang("w2", "v", 2)}},
				{Name: "x", Free: 13, Units: []Unit{gang("x1", "x", 3)}},
			},
			sizes: []int{16}, limits: unlimited,
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "x", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "b", To: "x", Step: 1, Gains: 16},
				{Unit: "w1", Owner: "w", Size: 2, From: "w", To: "x", Step: 2, Gains: 16},
				{Unit: "w2", Owner: "v", Size: 2, From: "w", To: "x", Step: 2, Gains: 16},
			},
			after: []int{3},
		},
		"a step moves the units of another owner when one owner may move only one": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{gang("p1", "o", 1), gang("p2", "o", 1), single("r")}},
				{Name: "b", Free: 2},
			},
			sizes: []int{16}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "p1", Owner: "o", Size: 1, From: "a", To: "b", Gains: 16},
				{Unit: "r", Owner: "r", Size: 1, From: "a", To: "b", Gains: 16},
			},
			after: []int{1},
		},
		"a gang many moves away counts for less than one a move away": {
			// b is one move from a gang of 16, c ten moves. Landing in c costs a
			// gang of 2, landing in b the step b could take next.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "c", Free: 6, Units: []Unit{
					single("c0"), single("c1"), single("c2"), single("c3"), single("c4"),
					single("c5"), single("c6"), single("c7"), single("c8"), single("c9"),
				}},
			},
			sizes: []int{16, 2}, limits: Limits{Moves: 10, PerOwner: 1},
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "c", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "b", To: "c", Step: 1, Gains: 16},
			},
			after: []int{2, 18},
		},
		"a restricted unit moves to the best of the domains it may use": {
			domains: []Domain{
				{Name: "a", Free: 3, Units: []Unit{barred(only(single("p"), "a", "c", "d"), "e")}},
				{Name: "c", Free: 3},
				{Name: "d", Free: 2},
				{Name: "e", Free: 1},
			},
			sizes: []int{4}, limits: unlimited,
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "d", Gains: 4}},
			after: []int{1},
		},
		"a restricted unit stays when it may use only its own domain and one listed as barred": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{barred(only(single("p"), "a"), "c")}},
				{Name: "c", Free: 5},
			},
			sizes: []int{16}, limits: unlimited,
			after: []int{0},
		},
		"a restricted unit does not move into a domain that gave work earlier in the plan": {
			domains: []Domain{
				{Name: "w", Free: 16},
				{Name: "x", Free: 6, Units: []Unit{gang("g", "svc", 3)}},
				{Name: "y", Free: 1, Units: []Unit{only(single("q"), "x")}},
				{Name: "z", Free: 3},
			},
			sizes: []int{8, 2}, limits: unlimited,
			want:  []Move{{Unit: "g", Owner: "svc", Size: 3, From: "x", To: "z", Gains: 8}},
			after: []int{3, 12},
		},
		"two restricted units of one step do not both count the same free node": {
			domains: []Domain{
				{Name: "a", Free: 2, Units: []Unit{only(single("p"), "c"), only(single("q"), "c")}},
				{Name: "c", Free: 5},
			},
			sizes: []int{4}, limits: unlimited,
			after: []int{1},
		},
		"a restricted unit does not move where it would cost a gang": {
			domains: []Domain{
				{Name: "a", Free: 3, Units: []Unit{only(single("p"), "c")}},
				{Name: "c", Free: 4},
			},
			sizes: []int{4}, limits: unlimited,
			after: []int{1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			moves, after := Plan(tc.domains, tc.sizes, tc.limits)
			if !slices.Equal(moves, tc.want) || !slices.Equal(after, tc.after) {
				t.Errorf("Plan = %v, headroom %v; want %v, headroom %v", moves, after, tc.want, tc.after)
			}
		})
	}
}

func TestPlanIgnoresTheOrderOfItsInput(t *testing.T) {
	domains := randomDomains(rand.New(rand.NewSource(7)), 40)
	want, _ := Plan(domains, []int{16, 8, 4, 2}, Limits{Moves: 12, PerOwner: 2})
	if len(want) == 0 {
		t.Fatal("the fixture plans no move")
	}
	reversed := slices.Clone(domains)
	slices.Reverse(reversed)
	for i := range reversed {
		reversed[i].Units = slices.Clone(reversed[i].Units)
		slices.Reverse(reversed[i].Units)
	}
	if got, _ := Plan(reversed, []int{16, 8, 4, 2}, Limits{Moves: 12, PerOwner: 2}); !slices.Equal(got, want) {
		t.Errorf("Plan of the reversed input = %v, want %v", got, want)
	}
}

// randomPool is one synthetic pool and move budget produced by randomPools.
type randomPool struct {
	index   int
	rng     *rand.Rand
	domains []Domain
	limits  Limits
}

// randomPools yields count synthetic pools drawn from seed, each with random
// move and per-owner limits. When draw is nil, each pool draws 2 to 61
// randomDomains.
func randomPools(seed int64, count int, draw func(rng *rand.Rand, pool int) []Domain) iter.Seq[randomPool] {
	return func(yield func(randomPool) bool) {
		rng := rand.New(rand.NewSource(seed))
		for i := range count {
			var domains []Domain
			if draw != nil {
				domains = draw(rng, i)
			} else {
				domains = randomDomains(rng, 2+rng.Intn(60))
			}
			limits := Limits{Moves: rng.Intn(20), PerOwner: 1 + rng.Intn(3)}
			if !yield(randomPool{index: i, rng: rng, domains: domains, limits: limits}) {
				return
			}
		}
	}
}

// mixedDomains alternates randomDomains and narrowDomains across pools.
func mixedDomains(rng *rand.Rand, pool int) []Domain {
	count := 2 + rng.Intn(60)
	if pool%2 == 1 {
		return narrowDomains(rng, count)
	}
	return randomDomains(rng, count)
}

// TestPlanHoldsItsRulesOnRandomPools checks every plan against the rules that
// checkPlan lists, over pools drawn from a fixed seed.
func TestPlanHoldsItsRulesOnRandomPools(t *testing.T) {
	planned := 0
	for p := range randomPools(1, 300, nil) {
		before := Headroom(p.domains, defaultSizes)
		moves, after := Plan(p.domains, defaultSizes, p.limits)
		planned += len(moves)
		checkPlan(t, p.index, p.domains, defaultSizes, p.limits, before, moves, after)
	}
	if planned == 0 {
		t.Fatal("no pool planned a move, so the rules were not exercised")
	}
}

// checkPlan verifies every invariant of one plan:
//   - no single move costs a gang of the largest size;
//   - each completed step leaves headroom strictly better than before;
//   - each unit moves at most once and only to a domain it may move to;
//   - moves land in room free at the start, and no domain both gives and takes;
//   - moves stay within Moves and PerOwner limits;
//   - reported headroom matches the carried-out moves, improves iff moves are
//     planned, and never exceeds Packed.
func checkPlan(
	t *testing.T, pool int, domains []Domain, sizes []int, limits Limits, before []int, moves []Move, after []int,
) {
	t.Helper()
	free, units := map[string]int{}, map[string]Unit{}
	for _, domain := range domains {
		free[domain.Name] = domain.Free
		for _, unit := range domain.Units {
			units[unit.Key] = unit
		}
	}
	seen, perOwner := map[string]bool{}, map[string]int{}
	gives, takes := map[string]bool{}, map[string]bool{}
	done := slices.Clone(domains)
	for i, move := range moves {
		largest := Headroom(done, sizes)[0]
		done = carriedOut(done, moves[i:i+1])
		if Headroom(done, sizes)[0] < largest {
			t.Fatalf("pool %d: %v, done after the moves before it, costs a gang of the largest size", pool, move)
		}
		stepEnd := i == len(moves)-1 || moves[i+1].Step != move.Step
		if stepEnd && slices.Compare(Headroom(done, sizes), before) <= 0 {
			t.Fatalf("pool %d: step %d leaves headroom %v, no better than %v", pool, move.Step, Headroom(done, sizes), before)
		}
		if seen[move.Unit] {
			t.Fatalf("pool %d: %v moves a unit twice", pool, move)
		}
		if unit := units[move.Unit]; unit.Only != nil && !unit.Only[move.To] {
			t.Fatalf("pool %d: %v moves a unit to a domain it may not use", pool, move)
		}
		seen[move.Unit] = true
		perOwner[move.Owner]++
		gives[move.From], takes[move.To] = true, true
		if free[move.To] -= move.Size; free[move.To] < 0 {
			t.Fatalf("pool %d: %v lands in room that was not free at the start", pool, move)
		}
	}
	for name := range gives {
		if takes[name] {
			t.Fatalf("pool %d: domain %s both gives and takes work", pool, name)
		}
	}
	for owner, count := range perOwner {
		if count > limits.PerOwner {
			t.Fatalf("pool %d: owner %s moves %d units, limit %d", pool, owner, count, limits.PerOwner)
		}
	}
	if len(moves) > limits.Moves {
		t.Fatalf("pool %d: %d moves, limit %d", pool, len(moves), limits.Moves)
	}
	if got := Headroom(carriedOut(domains, moves), sizes); !slices.Equal(got, after) {
		t.Fatalf("pool %d: headroom after the moves is %v, the plan reports %v", pool, got, after)
	}
	cmpHeadroom := slices.Compare(after, before)
	if cmpHeadroom < 0 {
		t.Fatalf("pool %d: headroom regressed %v -> %v", pool, before, after)
	}
	if cmpHeadroom == 0 && len(moves) > 0 {
		t.Fatalf("pool %d: planned %d moves without gaining headroom (%v)", pool, len(moves), before)
	}
	if cmpHeadroom > 0 && len(moves) == 0 {
		t.Fatalf("pool %d: headroom grew %v -> %v with no moves", pool, before, after)
	}
	bound := Packed(domains, sizes)
	for i := range sizes {
		if after[i] > bound[i] {
			t.Fatalf("pool %d: planned headroom %v exceeds the packing bound %v", pool, after, bound)
		}
	}
}

// TestPlanGainsWhatAReplayFinds replays each step of plans for pools drawn
// from a fixed seed. All moves of a step name the same size, the step gains
// a gang of that size, and no move costs its destination a gang of that size
// or of a more important one.
func TestPlanGainsWhatAReplayFinds(t *testing.T) {
	gained := map[int]int{}
	for p := range randomPools(3, 300, mixedDomains) {
		moves, _ := Plan(p.domains, defaultSizes, p.limits)
		for size, steps := range replaySteps(t, p.index, p.domains, defaultSizes, moves) {
			gained[size] += steps
		}
	}
	if len(gained) < len(defaultSizes) {
		t.Fatalf("steps gained only %v, so not every size was replayed", gained)
	}
}

// replaySteps carries out the moves step by step and checks each step
// against the size its moves name. It returns the number of steps for each
// size.
func replaySteps(t *testing.T, pool int, domains []Domain, sizes []int, moves []Move) map[int]int {
	t.Helper()
	steps := map[int]int{}
	done := domains
	for start, end := 0, 0; start < len(moves); start = end {
		for end = start; end < len(moves) && moves[end].Step == moves[start].Step; end++ {
		}
		gains := moves[start].Gains
		rank := slices.Index(sizes, gains)
		if rank < 0 {
			t.Fatalf("pool %d: step %d gains %d, not one of the sizes", pool, moves[start].Step, gains)
		}
		before := Headroom(done, sizes)
		for _, move := range moves[start:end] {
			free := done[slices.IndexFunc(done, func(d Domain) bool { return d.Name == move.To })].Free
			costsGang := slices.ContainsFunc(sizes[:rank+1], func(size int) bool {
				return (free-move.Size)/size < free/size
			})
			if move.Gains != gains || costsGang {
				t.Fatalf("pool %d: %v in step gaining %d costs a protected gang or names another size",
					pool, move, gains)
			}
			done = carriedOut(done, []Move{move})
		}
		if Headroom(done, sizes)[rank] <= before[rank] {
			t.Fatalf("pool %d: step %d names %d but gains no gang of that size", pool, moves[start].Step, gains)
		}
		steps[gains]++
	}
	return steps
}

// carriedOut returns the domains with the moves done.
func carriedOut(domains []Domain, moves []Move) []Domain {
	out := slices.Clone(domains)
	index := map[string]int{}
	for i, domain := range out {
		index[domain.Name] = i
	}
	for _, move := range moves {
		out[index[move.From]].Free += move.Size
		out[index[move.To]].Free -= move.Size
	}
	return out
}

// drawDomains draws domains of 16 to 18 nodes holding gangs of 2 and 4 and
// single units, applying restrict to set each unit's Only map.
func drawDomains(rng *rand.Rand, count int, restrict func(rng *rand.Rand, domain string) map[string]bool) []Domain {
	domains := make([]Domain, 0, count)
	for d := 0; d < count; d++ {
		domain := Domain{Name: fmt.Sprintf("d%03d", d), Free: 16 + rng.Intn(3)}
		for u := 0; domain.Free > 0 && rng.Intn(4) > 0; u++ {
			unit := Unit{
				Key: fmt.Sprintf("%s-u%d", domain.Name, u), Owner: fmt.Sprintf("svc%d", rng.Intn(8)),
				Size: min([]int{1, 1, 2, 4}[rng.Intn(4)], domain.Free),
			}
			unit.Only = restrict(rng, domain.Name)
			domain.Free -= unit.Size
			domain.Units = append(domain.Units, unit)
		}
		domains = append(domains, domain)
	}
	return domains
}

// randomDomains draws domains where some units may move only to the first half
// of the domains.
func randomDomains(rng *rand.Rand, count int) []Domain {
	firstHalf := map[string]bool{}
	for d := 0; d < count/2; d++ {
		firstHalf[fmt.Sprintf("d%03d", d)] = true
	}
	return drawDomains(rng, count, func(rng *rand.Rand, _ string) map[string]bool {
		if rng.Intn(5) == 0 {
			return firstHalf
		}
		return nil
	})
}

// narrowDomains draws domains where half of the units may move only to one or
// two domains, at times including their own or barring another.
func narrowDomains(rng *rand.Rand, count int) []Domain {
	name := func(d int) string { return fmt.Sprintf("d%03d", d) }
	return drawDomains(rng, count, func(rng *rand.Rand, domain string) map[string]bool {
		if rng.Intn(2) != 0 {
			return nil
		}
		only := map[string]bool{name(rng.Intn(count)): true, name(rng.Intn(count)): true}
		if rng.Intn(2) == 0 {
			only[domain] = true
		}
		if rng.Intn(2) == 0 {
			only[name(rng.Intn(count))] = false
		}
		return only
	})
}

// demandPool has room for one gang of 16, after two moves out of a, and of
// 4, after one move out of b.
func demandPool() []Domain {
	return []Domain{
		{Name: "a", Free: 14, Units: []Unit{single("p1"), single("p2")}},
		{Name: "b", Free: 3, Units: []Unit{single("q")}},
		{Name: "c", Free: 1},
		{Name: "d", Free: 1},
		{Name: "e", Free: 5},
	}
}

func TestPlanForDemand(t *testing.T) {
	sixteen := []Move{
		{Unit: "p1", Owner: "p1", Size: 1, From: "a", To: "c", Gains: 16},
		{Unit: "p2", Owner: "p2", Size: 1, From: "a", To: "d", Gains: 16},
	}
	for name, tc := range map[string]struct {
		domains []Domain
		sizes   []int
		demand  map[int]int
		want    []Move
		after   []int
	}{
		"one step for a gang of 4 that costs no gang of 16, 8 or 4": {
			domains: demandPool(), sizes: []int{16, 8, 4, 2}, demand: map[int]int{4: 1},
			want:  []Move{{Unit: "q", Owner: "q", Size: 1, From: "b", To: "c", Gains: 4}},
			after: []int{0, 1, 5, 11},
		},
		"steps for two sizes, the more important first": {
			domains: demandPool(), sizes: []int{16, 8, 4, 2}, demand: map[int]int{4: 1, 16: 1},
			want:  append(slices.Clone(sixteen), Move{Unit: "q", Owner: "q", Size: 1, From: "b", To: "e", Step: 1, Gains: 4}),
			after: []int{1, 2, 6, 12},
		},
		"demand past what the pool can gain stops when no step is left": {
			domains: demandPool(), sizes: []int{16, 8, 4, 2}, demand: map[int]int{16: 5},
			want: sixteen, after: []int{1, 2, 5, 11},
		},
		"a demand of 2 takes two steps where three are possible": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{single("p")}},
				{Name: "b", Free: 15, Units: []Unit{single("q")}},
				{Name: "c", Free: 15, Units: []Unit{single("r")}},
				{Name: "s", Free: 3},
			},
			sizes: []int{16}, demand: map[int]int{16: 2},
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "b", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"a size not demanded keeps its gangs, so a costlier step is taken": {
			// q could free b's gang of 4 in one move, but only into x, which
			// would lose its gang of 6.
			domains: []Domain{
				{Name: "b", Free: 3, Units: []Unit{only(single("q"), "x")}},
				{Name: "e", Free: 2, Units: []Unit{single("r1"), single("r2")}},
				{Name: "x", Free: 6},
				{Name: "y", Free: 2},
			},
			sizes: []int{6, 4}, demand: map[int]int{4: 1},
			want: []Move{
				{Unit: "r1", Owner: "r1", Size: 1, From: "e", To: "y", Gains: 4},
				{Unit: "r2", Owner: "r2", Size: 1, From: "e", To: "y", Gains: 4},
			},
			after: []int{1, 2},
		},
		"a size not demanded keeps its gangs, so no step is taken": {
			domains: []Domain{
				{Name: "b", Free: 3, Units: []Unit{only(single("q"), "x")}},
				{Name: "x", Free: 6},
			},
			sizes: []int{6, 4}, demand: map[int]int{4: 1},
			after: []int{1, 1},
		},
		"a demand of 2 counts steps, not moves": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{single("a1"), single("a2")}},
				{Name: "b", Free: 14, Units: []Unit{single("b1"), single("b2")}},
				{Name: "s", Free: 5},
			},
			sizes: []int{16}, demand: map[int]int{16: 2},
			want: []Move{
				{Unit: "a1", Owner: "a1", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "a2", Owner: "a2", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "b1", Owner: "b1", Size: 1, From: "b", To: "s", Step: 1, Gains: 16},
				{Unit: "b2", Owner: "b2", Size: 1, From: "b", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"of two one-move steps for the demanded size, the one that moves fewer nodes": {
			// Moving g frees a gang of 6 in a and leaves a gang of 4 in b;
			// moving h frees one in b and leaves none in a.
			domains: []Domain{
				{Name: "a", Free: 4, Units: []Unit{gang("g", "x", 4)}},
				{Name: "b", Free: 4, Units: []Unit{gang("h", "y", 2)}},
			},
			sizes: []int{6, 4}, demand: map[int]int{6: 1},
			want:  []Move{{Unit: "h", Owner: "y", Size: 2, From: "b", To: "a", Gains: 6}},
			after: []int{1, 1},
		},
		"of steps alike in moves and nodes, the one that keeps more of the other sizes": {
			// Freeing a sends p into x, its only domain, and costs x a gang
			// of 4; freeing b sends q into y and costs none.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{only(single("p"), "x")}},
				{Name: "b", Free: 15, Units: []Unit{only(single("q"), "y")}},
				{Name: "x", Free: 4},
				{Name: "y", Free: 5},
			},
			sizes: []int{16, 4}, demand: map[int]int{16: 1},
			want:  []Move{{Unit: "q", Owner: "q", Size: 1, From: "b", To: "y", Gains: 16}},
			after: []int{1, 9},
		},
		"an empty demand plans nothing": {
			domains: demandPool(), sizes: []int{16, 8, 4, 2}, demand: map[int]int{},
			after: []int{0, 1, 4, 10},
		},
		"a demanded size that is not a listed size is ignored": {
			domains: demandPool(), sizes: []int{16, 8, 4, 2}, demand: map[int]int{32: 3, 4: 1},
			want:  []Move{{Unit: "q", Owner: "q", Size: 1, From: "b", To: "c", Gains: 4}},
			after: []int{0, 1, 5, 11},
		},
	} {
		t.Run(name, func(t *testing.T) {
			demand := maps.Clone(tc.demand)
			moves, after := Plan(tc.domains, tc.sizes, Limits{Moves: 10, PerOwner: 1, Demand: demand})
			if !slices.Equal(moves, tc.want) || !slices.Equal(after, tc.after) {
				t.Errorf("Plan = %v, headroom %v; want %v, headroom %v", moves, after, tc.want, tc.after)
			}
			if !maps.Equal(demand, tc.demand) {
				t.Errorf("Plan changed the demand to %v", demand)
			}
		})
	}
}

// TestPlanForDemandOnRandomPools plans pools drawn from a fixed seed. Demand
// for every size as large as the move limit gives the plan without demand.
// Under a random demand each step works for a demanded size, no size gets
// more steps than its demand, and no move costs a gang its step protects.
func TestPlanForDemandOnRandomPools(t *testing.T) {
	stepped := 0
	for p := range randomPools(5, 300, nil) {
		want, wantAfter := Plan(p.domains, defaultSizes, p.limits)
		p.limits.Demand = map[int]int{}
		for _, size := range defaultSizes {
			p.limits.Demand[size] = p.limits.Moves
		}
		got, gotAfter := Plan(p.domains, defaultSizes, p.limits)
		if !slices.Equal(got, want) || !slices.Equal(gotAfter, wantAfter) {
			t.Fatalf("pool %d: with every size demanded Plan = %v, headroom %v; without %v, headroom %v",
				p.index, got, gotAfter, want, wantAfter)
		}
		p.limits.Demand = map[int]int{
			defaultSizes[p.rng.Intn(len(defaultSizes))]: p.rng.Intn(3),
			defaultSizes[p.rng.Intn(len(defaultSizes))]: p.rng.Intn(3),
		}
		moves, _ := Plan(p.domains, defaultSizes, p.limits)
		for size, steps := range replaySteps(t, p.index, p.domains, defaultSizes, moves) {
			if steps > p.limits.Demand[size] {
				t.Fatalf("pool %d: %d steps for %d, demand %v", p.index, steps, size, p.limits.Demand)
			}
			stepped += steps
		}
	}
	if stepped == 0 {
		t.Fatal("no plan under demand took a step, so demand was not exercised")
	}
}

func TestPlanForQuotas(t *testing.T) {
	limits := func(spent map[string]int64) Limits { return Limits{Moves: 10, PerOwner: 1, Spent: spent} }
	twoOfOne := func(name string) Domain {
		return Domain{Name: name, Free: 14, Units: []Unit{
			quota(single(name+"1"), "q", 4, 12),
			quota(single(name+"2"), "q", 4, 12),
		}}
	}
	threeFree := Domain{Name: "e", Free: 13, Units: []Unit{single("e1"), single("e2"), single("e3")}}
	emptyE := []Move{
		{Unit: "e1", Owner: "e1", Size: 1, From: "e", To: "s", Gains: 16},
		{Unit: "e2", Owner: "e2", Size: 1, From: "e", To: "s", Gains: 16},
		{Unit: "e3", Owner: "e3", Size: 1, From: "e", To: "s", Gains: 16},
	}
	for name, tc := range map[string]struct {
		domains []Domain
		sizes   []int
		limits  Limits
		want    []Move
		after   []int
	}{
		"four steps the quota cannot pay give way to a fifth that needs none": {
			// q has room for one more replacement: 8 of 12 is drawn.
			domains: []Domain{twoOfOne("a"), twoOfOne("b"), twoOfOne("c"), twoOfOne("d"), threeFree, {Name: "s", Free: 7}},
			sizes:   []int{16}, limits: limits(map[string]int64{"q": 8}),
			want: emptyE, after: []int{1},
		},
		"a step that needs two units of one quota with room for one is not taken": {
			domains: []Domain{twoOfOne("a"), threeFree, {Name: "s", Free: 7}},
			sizes:   []int{16}, limits: limits(map[string]int64{"q": 8}),
			want: emptyE, after: []int{1},
		},
		"a step the quota cannot pay is not taken under demand either": {
			domains: []Domain{twoOfOne("a"), threeFree, {Name: "s", Free: 7}},
			sizes:   []int{16, 4},
			limits:  Limits{Moves: 10, PerOwner: 1, Spent: map[string]int64{"q": 8}, Demand: map[int]int{16: 1}},
			want:    emptyE, after: []int{1, 8},
		},
		"a unit whose quota is drawn up to its ceiling stays": {
			domains: []Domain{{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q", 1, 3)}}, {Name: "s", Free: 3}},
			sizes:   []int{16}, limits: limits(map[string]int64{"q": 3}),
			after: []int{0},
		},
		"a unit moves when what is drawn reaches its ceiling exactly": {
			domains: []Domain{{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q", 1, 3)}}, {Name: "s", Free: 3}},
			sizes:   []int{16}, limits: limits(map[string]int64{"q": 2}),
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16}},
			after: []int{1},
		},
		"the lowest ceiling of the units of a quota the plan moves caps what they draw": {
			// Moving both would draw 2 on q, more than p's ceiling.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q", 1, 1)}},
				{Name: "b", Free: 15, Units: []Unit{quota(single("r"), "q", 1, 2)}},
				{Name: "s", Free: 4},
			},
			sizes: []int{16}, limits: limits(nil),
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16}},
			after: []int{1},
		},
		"units of one quota with room for both move": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q", 1, 2)}},
				{Name: "b", Free: 15, Units: []Unit{quota(single("r"), "q", 1, 3)}},
				{Name: "s", Free: 4},
			},
			sizes: []int{16}, limits: limits(nil),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "r", Owner: "r", Size: 1, From: "b", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"units of two quotas draw apart": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q1", 1, 1)}},
				{Name: "b", Free: 15, Units: []Unit{quota(single("r"), "q2", 1, 1)}},
				{Name: "s", Free: 4},
			},
			sizes: []int{16}, limits: limits(nil),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "r", Owner: "r", Size: 1, From: "b", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
		"units of two quotas in one step draw apart": {
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{quota(single("p"), "q1", 1, 1), quota(single("r"), "q2", 1, 1)}},
				{Name: "s", Free: 2},
			},
			sizes: []int{16}, limits: limits(nil),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16},
				{Unit: "r", Owner: "r", Size: 1, From: "a", To: "s", Gains: 16},
			},
			after: []int{1},
		},
		"a unit with two draws stays when one of them does not fit": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(quota(single("p"), "queue", 1, 9), "cohort", 1, 4)}},
				{Name: "s", Free: 3},
			},
			sizes: []int{16}, limits: limits(map[string]int64{"cohort": 4}),
			after: []int{0},
		},
		"a unit with two draws moves when both fit": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(quota(single("p"), "queue", 1, 9), "cohort", 1, 4)}},
				{Name: "s", Free: 3},
			},
			sizes: []int{16}, limits: limits(map[string]int64{"cohort": 3}),
			want:  []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "s", Gains: 16}},
			after: []int{1},
		},
		"units in different queues of one cohort draw on the cohort together": {
			// p and r each fit their queue, but the cohort has room for one.
			domains: []Domain{
				{Name: "a", Free: 14, Units: []Unit{
					quota(quota(single("p"), "q1", 1, 1), "cohort", 1, 1),
					quota(quota(single("r"), "q2", 1, 1), "cohort", 1, 1),
				}},
				{Name: "b", Free: 15, Units: []Unit{quota(single("s"), "q3", 1, 1)}},
				{Name: "t", Free: 3},
			},
			sizes: []int{16}, limits: limits(nil),
			want:  []Move{{Unit: "s", Owner: "s", Size: 1, From: "b", To: "t", Gains: 16}},
			after: []int{1},
		},
		"two draws of one unit on one quota count together": {
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(quota(single("p"), "q", 2, 3), "q", 2, 3)}},
				{Name: "s", Free: 3},
			},
			sizes: []int{16}, limits: limits(nil),
			after: []int{0},
		},
		"a step leaves a unit of a quota in place when a later step needs the quota": {
			// The cheapest step out of a moves p, after which r may not move.
			domains: []Domain{
				{Name: "a", Free: 15, Units: []Unit{quota(single("p"), "q", 1, 1), gang("g", "x", 2)}},
				{Name: "b", Free: 15, Units: []Unit{quota(single("r"), "q", 1, 1)}},
				{Name: "s", Free: 5},
			},
			sizes: []int{16}, limits: limits(nil),
			want: []Move{
				{Unit: "r", Owner: "r", Size: 1, From: "b", To: "s", Gains: 16},
				{Unit: "g", Owner: "x", Size: 2, From: "a", To: "s", Step: 1, Gains: 16},
			},
			after: []int{2},
		},
	} {
		t.Run(name, func(t *testing.T) {
			spent := maps.Clone(tc.limits.Spent)
			moves, after := Plan(tc.domains, tc.sizes, tc.limits)
			if !slices.Equal(moves, tc.want) || !slices.Equal(after, tc.after) {
				t.Errorf("Plan = %v, headroom %v; want %v, headroom %v", moves, after, tc.want, tc.after)
			}
			if !maps.Equal(spent, tc.limits.Spent) {
				t.Errorf("Plan changed Spent to %v", tc.limits.Spent)
			}
		})
	}
}

// TestPlanKeepsQuotasOnRandomPools plans pools drawn from a fixed seed whose
// units draw on up to two of three quotas. For each quota, what was spent
// before the plan and what all of its moves draw stays within the Ceiling of
// every draw on it the plan makes, and each step still gains what it names.
func TestPlanKeepsQuotasOnRandomPools(t *testing.T) {
	changed := 0
	for p := range randomPools(13, 300, nil) {
		spent := map[string]int64{"q0": int64(p.rng.Intn(9)), "q1": int64(p.rng.Intn(9))}
		units := map[string]Unit{}
		for i := range p.domains {
			p.domains[i].Units = slices.Clone(p.domains[i].Units)
			for j, unit := range p.domains[i].Units {
				for draws := p.rng.Intn(3); draws > 0; draws-- {
					q := fmt.Sprintf("q%d", p.rng.Intn(3))
					unit = quota(unit, q, int64(4*unit.Size), spent[q]+int64(4*p.rng.Intn(6)))
				}
				p.domains[i].Units[j] = unit
				units[unit.Key] = unit
			}
		}
		p.limits.Spent = spent
		moves, _ := Plan(p.domains, defaultSizes, p.limits)
		p.limits.Spent = nil
		if free, _ := Plan(withoutQuotas(p.domains), defaultSizes, p.limits); !slices.Equal(free, moves) {
			changed++
		}
		replaySteps(t, p.index, p.domains, defaultSizes, moves)
		drawn := maps.Clone(spent)
		for _, move := range moves {
			for _, d := range units[move.Unit].Draws {
				drawn[d.Quota] += d.Cost
			}
		}
		for _, move := range moves {
			for _, d := range units[move.Unit].Draws {
				if drawn[d.Quota] > d.Ceiling {
					t.Fatalf("pool %d: plan draws %d on %s, over ceiling %d of %s",
						p.index, drawn[d.Quota], d.Quota, d.Ceiling, move.Unit)
				}
			}
		}
	}
	if changed < 30 {
		t.Fatalf("quotas changed only %d of 300 plans, so they were hardly exercised", changed)
	}
}

// withoutQuotas returns the domains with no unit drawing on a quota.
func withoutQuotas(domains []Domain) []Domain {
	out := slices.Clone(domains)
	for i := range out {
		out[i].Units = slices.Clone(out[i].Units)
		for j := range out[i].Units {
			out[i].Units[j].Draws = nil
		}
	}
	return out
}

// fullDomains returns count domains with no free node and no unit, and a
// list of them for a unit's Only.
func fullDomains(count int) ([]Domain, []string) {
	var domains []Domain
	var names []string
	for i := 0; i < count; i++ {
		domains = append(domains, Domain{Name: fmt.Sprintf("f%03d", i)})
		names = append(names, domains[i].Name)
	}
	return domains, names
}

// TestPlanForUnitsThatListManyDomains covers units whose lists are longer
// than shortList: the search reads their domains from free room lists of
// their own, each ordered by worth.
func TestPlanForUnitsThatListManyDomains(t *testing.T) {
	full, names := fullDomains(shortList + 2)
	// For the worth-ordering row, give each f domain 2..6 free nodes and put a
	// unit in f000 so f000 could gain a gang by giving it.
	ranked, rankedNames := fullDomains(shortList + 2)
	for i := range ranked {
		ranked[i].Free = 2 + i%5
	}
	ranked[0].Units = []Unit{gang("u", "svc", 14)}

	for name, tc := range map[string]struct {
		domains []Domain
		want    []Move
	}{
		"it skips a domain that could gain a gang by giving its unit": {
			// p may move to every f domain but not to b, where it would fit
			// best. Of the f domains with the least free room, f000 could gain
			// a gang by giving its unit, so f005 ranks first.
			domains: append([]Domain{
				{Name: "a", Free: 15, Units: []Unit{inClass(only(single("p"), rankedNames...), "f")}},
				{Name: "b", Free: 1},
			}, ranked...),
			want: []Move{{Unit: "p", Owner: "p", Size: 1, From: "a", To: "f005", Gains: 16}},
		},
		"it does not land beside a unit of its step in a domain it may not use": {
			// q lands in y first, and y ranks first for p, but p may not use y.
			domains: append([]Domain{
				{Name: "a", Free: 14, Units: []Unit{
					inClass(only(single("p"), append([]string{"x"}, names...)...), "xf"),
					only(single("q"), "y"),
				}},
				{Name: "x", Free: 3},
				{Name: "y", Free: 2},
			}, full...),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "x", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "y", Gains: 16},
			},
		},
		"the unit placed first may take the second domain of a list": {
			// p lists fewer domains than q, so it lands first, but only x
			// leaves room for q.
			domains: append([]Domain{
				{Name: "a", Free: 14, Units: []Unit{
					inClass(only(single("p"), append([]string{"x", "y"}, names[1:]...)...), "xyf"),
					inClass(only(single("q"), append([]string{"x"}, names...)...), "xf"),
				}},
				{Name: "x", Free: 1},
				{Name: "y", Free: 1},
			}, full...),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "y", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "x", Gains: 16},
			},
		},
		"two units with different lists both land": {
			// p may use x or y, q only x, and each has room for one.
			domains: append([]Domain{
				{Name: "a", Free: 14, Units: []Unit{
					inClass(only(single("p"), append([]string{"x", "y"}, names...)...), "xyf"),
					inClass(only(single("q"), append([]string{"x"}, names...)...), "xf"),
				}},
				{Name: "x", Free: 1},
				{Name: "y", Free: 1},
			}, full...),
			want: []Move{
				{Unit: "p", Owner: "p", Size: 1, From: "a", To: "y", Gains: 16},
				{Unit: "q", Owner: "q", Size: 1, From: "a", To: "x", Gains: 16},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			moves, after := Plan(tc.domains, []int{16}, unlimited)
			if !slices.Equal(moves, tc.want) || !slices.Equal(after, []int{1}) {
				t.Errorf("Plan = %v, headroom %v; want %v, headroom [1]", moves, after, tc.want)
			}
		})
	}
}

func TestPlanForClasses(t *testing.T) {
	two := func(p, q Unit) []Domain {
		return []Domain{
			{Name: "a", Free: 14, Units: []Unit{p, q}},
			{Name: "x", Free: 1},
			{Name: "y", Free: 1},
		}
	}
	both := []Move{
		{Unit: "p", Owner: "p", Size: 1, From: "a", To: "x", Gains: 16},
		{Unit: "q", Owner: "q", Size: 1, From: "a", To: "y", Gains: 16},
	}
	for name, tc := range map[string]struct {
		domains []Domain
		want    []Move
	}{
		"units with no class and different lists each use their own": {
			domains: two(only(single("p"), "x"), only(single("q"), "y")),
			want:    both,
		},
		"units of one class use the class's domains": {
			domains: two(inClass(only(single("p"), "x", "y"), "c"), inClass(only(single("q"), "x", "y"), "c")),
			want:    both,
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, order := range []string{"given", "reversed"} {
				t.Run(order, func(t *testing.T) {
					domains := slices.Clone(tc.domains)
					if order == "reversed" {
						domains[0].Units = slices.Clone(domains[0].Units)
						slices.Reverse(domains[0].Units)
					}
					if moves, _ := Plan(domains, []int{16}, unlimited); !slices.Equal(moves, tc.want) {
						t.Errorf("Plan = %v, want %v", moves, tc.want)
					}
				})
			}
		})
	}
}

// TestPlanWhenTheSearchRunsOutOfChoices plans a donor whose seven singles
// may use only six one-node domains, beside one single that may move
// anywhere: the step moves six of the seven and the eighth. Trying the
// seven together runs the search out of choices.
func TestPlanWhenTheSearchRunsOutOfChoices(t *testing.T) {
	slots := []string{"slot0", "slot1", "slot2", "slot3", "slot4", "slot5"}
	domains := []Domain{
		{Name: "donor", Free: 9, Units: []Unit{
			only(single("r0"), slots...),
			only(single("r1"), slots...),
			only(single("r2"), slots...),
			only(single("r3"), slots...),
			only(single("r4"), slots...),
			only(single("r5"), slots...),
			only(single("r6"), slots...),
			single("u"),
		}},
		{Name: "other", Free: 1},
		{Name: "slot0", Free: 1},
		{Name: "slot1", Free: 1},
		{Name: "slot2", Free: 1},
		{Name: "slot3", Free: 1},
		{Name: "slot4", Free: 1},
		{Name: "slot5", Free: 1},
	}
	for name, demand := range map[string]map[int]int{
		"no demand":     nil,
		"demand for 16": {16: 1},
	} {
		t.Run(name, func(t *testing.T) {
			moves, after := Plan(domains, []int{16, 4, 2}, Limits{Moves: 10, PerOwner: 1, Demand: demand})
			if len(moves) != 7 {
				t.Errorf("got %d moves (%v), want 7", len(moves), moves)
			}
			if after[0] != 1 {
				t.Errorf("headroom = %v, want 1 gang of 16", after)
			}
			if !slices.ContainsFunc(moves, func(m Move) bool { return m.Unit == "u" && m.To == "other" }) {
				t.Errorf("Plan = %v, want u moved to other", moves)
			}
		})
	}
	// With room for two in other (the only domain a may use) and eight singles
	// to move out, no step exists: the seven restricted singles cannot fit in
	// six slot nodes and must not land in other beside a.
	domains[0].Free, domains[1].Free = 8, 2
	domains[0].Units[len(domains[0].Units)-1] = only(single("a"), "other")
	if moves, _ := Plan(domains, []int{16}, Limits{Moves: 10, PerOwner: 1, Demand: map[int]int{16: 1}}); len(moves) != 0 {
		t.Errorf("Plan = %v; want no move", moves)
	}
}

// TestPlanForAStepThatTakesManyChoices plans a donor whose units must spread
// over seven small domains they share: a bound of 64 choices loses this step,
// and the search finishes within maxVisits.
func TestPlanForAStepThatTakesManyChoices(t *testing.T) {
	shared := []string{"h0", "h1", "h2", "h3", "h4", "h5", "h6"}
	domains := []Domain{
		{Name: "donor", Free: 7, Units: []Unit{
			only(single("r0"), shared...),
			only(gang("r1", "r1", 2), shared...),
			only(gang("r2", "r2", 2), shared...),
			only(gang("r3", "r3", 2), shared...),
			only(gang("r4", "r4", 2), shared...),
			single("r5"),
			only(single("r6"), shared...),
			only(gang("r7", "r7", 2), shared...),
			gang("r8", "r8", 2),
		}},
		{Name: "h0", Free: 1},
		{Name: "h1", Free: 1},
		{Name: "h2", Free: 1},
		{Name: "h3", Free: 2},
		{Name: "h4", Free: 2},
		{Name: "h5", Free: 1},
		{Name: "h6", Free: 2},
	}
	want := []Move{
		{Unit: "r1", Owner: "r1", Size: 2, From: "donor", To: "h3", Gains: 16},
		{Unit: "r2", Owner: "r2", Size: 2, From: "donor", To: "h4", Gains: 16},
		{Unit: "r3", Owner: "r3", Size: 2, From: "donor", To: "h6", Gains: 16},
		{Unit: "r0", Owner: "r0", Size: 1, From: "donor", To: "h0", Gains: 16},
		{Unit: "r5", Owner: "r5", Size: 1, From: "donor", To: "h2", Gains: 16},
		{Unit: "r6", Owner: "r6", Size: 1, From: "donor", To: "h1", Gains: 16},
	}
	moves, after := Plan(domains, []int{16, 4, 2}, Limits{Moves: 10, PerOwner: 1})
	if !slices.Equal(moves, want) || !slices.Equal(after, []int{1, 4, 8}) {
		t.Errorf("Plan = %v, headroom %v; want %v, headroom [1 4 8]", moves, after, want)
	}
}

// TestPlanTreatsADemandOfZeroAsNoDemand checks, on pools drawn from a fixed
// seed, that a size whose demand is zero plans as a size the demand does not
// hold.
func TestPlanTreatsADemandOfZeroAsNoDemand(t *testing.T) {
	planned := 0
	for p := range randomPools(17, 300, nil) {
		p.limits.Demand = map[int]int{4: 1 + p.rng.Intn(2), 2: 1}
		want, wantAfter := Plan(p.domains, defaultSizes, p.limits)
		p.limits.Demand = map[int]int{4: p.limits.Demand[4], 2: 1, 16: 0, 8: 0}
		got, gotAfter := Plan(p.domains, defaultSizes, p.limits)
		if !slices.Equal(got, want) || !slices.Equal(gotAfter, wantAfter) {
			t.Fatalf("pool %d: with zero entries Plan = %v, headroom %v; without %v, headroom %v",
				p.index, got, gotAfter, want, wantAfter)
		}
		planned += len(want)
	}
	if planned == 0 {
		t.Fatal("no pool planned a move")
	}
}

// padded returns the domains with every restricted unit also allowed to
// move to the full domains listed. A full domain never takes work, so the
// unit may land only where it could before, but its list is long enough for
// the search to read it from free room lists of its own: units with the same
// list get one class.
func padded(domains []Domain, full []string) []Domain {
	out := slices.Clone(domains)
	for i := range out {
		out[i].Units = slices.Clone(out[i].Units)
		for j, unit := range out[i].Units {
			if unit.Only == nil {
				continue
			}
			only := maps.Clone(unit.Only)
			for _, name := range full {
				only[name] = true
			}
			out[i].Units[j].Only = only
			out[i].Units[j].Class = fmt.Sprint(unit.Only)
		}
	}
	return out
}

// TestPlanIsTheSameHoweverManyDomainsAUnitLists checks the search's two
// ways of reading a restricted unit's domains against each other: its own
// short list, and free room lists for a list longer than shortList. The two
// must pick the same destinations, so the plans are equal move for move.
func TestPlanIsTheSameHoweverManyDomainsAUnitLists(t *testing.T) {
	full, names := fullDomains(shortList + 1)
	draw := func(rng *rand.Rand, pool int) []Domain {
		count := 10 + rng.Intn(50)
		if pool%2 == 1 {
			return append(randomDomains(rng, count), full...)
		}
		return append(narrowDomains(rng, count), full...)
	}
	restricted := 0
	for p := range randomPools(11, 400, draw) {
		p.limits.Moves = max(p.limits.Moves, 1)
		want, wantAfter := Plan(p.domains, defaultSizes, p.limits)
		got, gotAfter := Plan(padded(p.domains, names), defaultSizes, p.limits)
		if !slices.Equal(got, want) || !slices.Equal(gotAfter, wantAfter) {
			t.Fatalf("pool %d: long lists Plan = %v, headroom %v; short lists %v, headroom %v",
				p.index, got, gotAfter, want, wantAfter)
		}
		units := map[string]Unit{}
		for _, domain := range p.domains {
			for _, unit := range domain.Units {
				units[unit.Key] = unit
			}
		}
		for _, move := range want {
			if units[move.Unit].Only != nil {
				restricted++
			}
		}
	}
	if restricted < 100 {
		t.Fatalf("%d moves of restricted units, so the two ways were hardly compared", restricted)
	}
}

// Package plan plans moves between topology domains that make room for
// gangs.
package plan

import (
	"cmp"
	"maps"
	"math"
	"slices"
)

// Unit is work that moves as a whole: one Instance.
type Unit struct {
	// Key names the unit and breaks every tie.
	Key string
	// Owner names the workload the unit belongs to. Limits.PerOwner caps
	// the moves of one owner.
	Owner string
	// Size is the room the unit takes in its domain, in nodes: one or more.
	Size int
	// Only, when set, holds the domains the unit may move to.
	Only map[string]bool
	// Class names the units that may move to the same domains: units of one
	// Class must have the same Only, and the planner reads their domains
	// once. A unit with an Only and no Class is a class of its own.
	Class string
	// Draws lists what a replacement of the unit draws on. Empty: it needs
	// no quota.
	Draws []Draw
}

// Draw is what a replacement of a unit needs of one quota.
type Draw struct {
	// Quota names the quota.
	Quota string
	// Cost is what the replacement needs of it.
	Cost int64
	// Ceiling is the most that may be drawn on Quota, this draw included,
	// for the unit to move.
	Ceiling int64
}

// Domain is one topology domain: the number of nodes a plan may count as
// free there, and the units that could move out of it.
type Domain struct {
	Name  string
	Free  int
	Units []Unit
}

// Move is one unit leaving its domain for another.
type Move struct {
	Unit     string
	Owner    string
	Size     int
	From, To string
	// Step numbers the plan's steps from zero. The moves of one step make
	// room for a gang only once all of them are done.
	Step int
	// Gains is the size of the gang the move's step makes room for.
	Gains int
}

// Limits bound one plan. A limit of zero or less allows no move.
type Limits struct {
	// Moves is the most units one plan moves.
	Moves int
	// PerOwner is the most units of one owner one plan moves.
	PerOwner int
	// Demand, when set, holds for each size how many steps may work for it.
	// A size it does not hold is not worked for, but keeps its rank.
	Demand map[int]int
	// Spent holds what is drawn on each quota before the plan.
	Spent map[string]int64
}

// Headroom counts, for each size, how many more gangs of that size the domains
// can take. A gang needs all of its nodes in one domain.
func Headroom(domains []Domain, sizes []int) []int {
	headroom := make([]int, len(sizes))
	for i, size := range sizes {
		for _, domain := range domains {
			headroom[i] += domain.Free / size
		}
	}
	return headroom
}

// Packed counts, for each size, how many more gangs would fit with the free
// nodes gathered in as few domains as possible. No plan can reach more.
func Packed(domains []Domain, sizes []int) []int {
	free := 0
	for _, domain := range domains {
		free += domain.Free
	}
	packed := make([]int, len(sizes))
	for i, size := range sizes {
		holds := 0
		for _, domain := range domains {
			holds += reachable(domain) / size
		}
		packed[i] = min(free/size, holds)
	}
	return packed
}

// reachable is the most room the domain can have free: its free nodes and the
// nodes of the units that could move out.
func reachable(domain Domain) int {
	room := domain.Free
	for _, unit := range domain.Units {
		room += unit.Size
	}
	return room
}

// Plan returns the moves that raise headroom, and the headroom they reach.
// Sizes lists the gang sizes that matter, the most important first.
//
// The plan is a list of steps. A step moves units out of one domain, so that
// the domain has room for one more gang of a size. Each step works for the
// most important size that can still gain a gang and that Limits.Demand, if
// set, still wants, with the fewest moves, then the fewest nodes moved.
//
// A move never costs a gang of the size its step works for, or of a more
// important size. A domain that work leaves takes no work in the same plan, so
// every move lands in room that is free before any move runs. A unit moves
// once. A unit moves only if each of its draws fits: Limits.Spent and every
// draw on that quota the plan makes stay within the Ceiling of each of those
// draws, whatever order the moves run in.
//
// A step can spend a unit, its owner's moves or a move of the plan that a
// later step needs more. So Plan plans again from the step that moves each
// of its first 16 units, with that unit left in place, and returns the best
// of these plans: the most headroom for the most important size, then for
// the next, and so on, then the fewest moves, then the fewest nodes moved.
// Under Limits.Demand the headroom for the sizes it wants counts first.
func Plan(domains []Domain, sizes []int, limits Limits) ([]Move, []int) {
	first := newPlanner(domains, sizes, limits)
	var before []*planner
	for {
		before = append(before, first.clone())
		if !first.step() {
			break
		}
	}
	best := first
	for _, move := range first.moves[:min(len(first.moves), maxRetries)] {
		again := before[move.Step].clone()
		again.held, again.holding = move.Unit, true
		for again.step() {
		}
		if again.better(best) {
			best = again
		}
	}
	return best.moves, best.headroom()
}

// maxRetries is the number of units Plan tries leaving in place.
const maxRetries = 16

// shortList is the most domains a class may hold for the search to read its
// list whole. A named class with a longer list gets free room lists of its
// own; a unit with no Class has its list read whole.
const shortList = 128

type planner struct {
	sizes  []int
	limits Limits
	names  []string
	// worth is, for each domain, the index of the most important size it
	// could gain a gang of by giving work within the per-owner limit, or
	// len(sizes), and away the fewest moves that gain takes.
	worth, away map[string]int
	// held is a unit the plan leaves in place, when holding.
	held    string
	holding bool
	// free is each domain's room once the planned moves are done.
	free map[string]int
	// units holds the units of each domain that could still move, largest
	// first, then by key.
	units map[string][]mover
	// classes holds the sets of domains units may move to. Class 0 is every
	// domain; each other class is one Unit.Class, or one unit with an Only
	// and no Class.
	classes []class
	// open lists, for each class that has such lists, the class's domains
	// that may take work by the room they have left. Class 0 has them, and
	// every named class whose list is longer than shortList. listedIn names,
	// for each domain, the classes other than 0 that list it.
	open         []rooms
	listedIn     map[string][]int
	gives, takes map[string]bool
	perOwner     map[string]int
	// quota holds what the planned moves draw on each quota.
	quota map[string]spend
	// wanted counts the steps Limits.Demand still wants for each size.
	wanted map[int]int
	moves  []Move
	steps  int
	search search
}

// class is a set of domains units may move to: only, when set, says which,
// and allowed lists them in name order.
type class struct {
	only    map[string]bool
	allowed []string
	named   bool
}

// classKey identifies a class: a Unit.Class, or a unit with no Class.
type classKey struct{ class, unit string }

func classOf(unit Unit) classKey {
	if unit.Class == "" {
		return classKey{unit: unit.Key}
	}
	return classKey{class: unit.Class}
}

// rooms lists domains by the room they have left: rooms[free] holds those
// with that much room, ordered by byWorth.
type rooms [][]string

// mover is a unit as the search reads it: its class, and the unit itself
// when it draws on a quota.
type mover struct {
	Key, Owner string
	Size       int
	class      int
	quota      *Unit
}

func newPlanner(domains []Domain, sizes []int, limits Limits) *planner {
	p := &planner{
		sizes: sizes, limits: limits, worth: map[string]int{}, away: map[string]int{},
		free: map[string]int{}, units: map[string][]mover{}, classes: []class{{}}, listedIn: map[string][]int{},
		gives: map[string]bool{}, takes: map[string]bool{}, perOwner: map[string]int{},
		quota: map[string]spend{}, wanted: maps.Clone(limits.Demand),
	}
	for _, domain := range domains {
		p.names = append(p.names, domain.Name)
		p.free[domain.Name] = domain.Free
	}
	slices.Sort(p.names)
	ids := map[classKey]int{}
	for _, domain := range domains {
		units := make([]mover, len(domain.Units))
		for i, unit := range domain.Units {
			units[i] = mover{Key: unit.Key, Owner: unit.Owner, Size: unit.Size}
			if unit.Only != nil {
				id, ok := ids[classOf(unit)]
				if !ok {
					id = len(p.classes)
					ids[classOf(unit)] = id
					p.classes = append(p.classes, class{only: unit.Only, allowed: p.allowed(unit.Only), named: unit.Class != ""})
				}
				units[i].class = id
			}
			if len(unit.Draws) > 0 {
				units[i].quota = &domain.Units[i]
			}
		}
		slices.SortFunc(units, func(a, b mover) int { return cmp.Or(cmp.Compare(b.Size, a.Size), cmp.Compare(a.Key, b.Key)) })
		p.units[domain.Name] = units
		p.worth[domain.Name] = len(sizes)
		left := func(string) int { return limits.PerOwner }
		for i, size := range sizes {
			if k := fewestWithin(units, size-domain.Free%size, left); domain.Free/size < reachable(domain)/size && k <= len(units) {
				p.worth[domain.Name], p.away[domain.Name] = i, k
				break
			}
		}
	}
	p.open = make([]rooms, len(p.classes))
	p.open[0] = p.roomsOf(p.names)
	for c := 1; c < len(p.classes); c++ {
		if allowed := p.classes[c].allowed; p.classes[c].named && len(allowed) > shortList {
			p.open[c] = p.roomsOf(allowed)
			for _, name := range allowed {
				p.listedIn[name] = append(p.listedIn[name], c)
			}
		}
	}
	return p
}

// roomsOf lists the domains by the room they have.
func (p *planner) roomsOf(names []string) rooms {
	var r rooms
	for _, name := range names {
		for len(r) <= p.free[name] {
			r = append(r, nil)
		}
		r[p.free[name]] = append(r[p.free[name]], name)
	}
	for _, names := range r {
		slices.SortFunc(names, p.byWorth)
	}
	return r
}

// allowed lists, in name order, the domains of the pool that only holds.
func (p *planner) allowed(only map[string]bool) []string {
	allowed := []string{}
	if len(only) < len(p.names) {
		for name, ok := range only {
			if _, found := p.free[name]; ok && found {
				allowed = append(allowed, name)
			}
		}
		slices.Sort(allowed)
		return allowed
	}
	for _, name := range p.names {
		if only[name] {
			allowed = append(allowed, name)
		}
	}
	return allowed
}

// mayTake reports whether a unit of the class may move to the domain.
func (p *planner) mayTake(class int, name string) bool {
	return class == 0 || p.classes[class].only[name]
}

// clone returns a copy of the plan that grows apart from it.
func (p *planner) clone() *planner {
	c := *p
	c.free, c.units, c.wanted = maps.Clone(p.free), maps.Clone(p.units), maps.Clone(p.wanted)
	c.gives, c.takes, c.perOwner, c.quota = maps.Clone(p.gives), maps.Clone(p.takes), maps.Clone(p.perOwner), maps.Clone(p.quota)
	c.open = slices.Clone(p.open)
	for i, r := range p.open {
		if r != nil {
			c.open[i] = make(rooms, len(r))
			for j, names := range r {
				c.open[i][j] = slices.Clone(names)
			}
		}
	}
	c.moves = slices.Clone(p.moves)
	c.search = search{}
	return &c
}

// step adds the next step to the plan, and reports whether there was one.
func (p *planner) step() bool {
	moves := p.nextStep()
	if len(moves) == 0 {
		return false
	}
	for i := range moves {
		moves[i].Step = p.steps
	}
	p.apply(moves)
	p.steps++
	return true
}

// spend is what moves draw on one quota, Limits.Spent included, and the
// lowest Ceiling of their draws on it.
type spend struct{ drawn, ceiling int64 }

// add returns the spend once the draws on the quota are made too.
func (s spend) add(draws []Draw, quota string) spend {
	for _, d := range draws {
		if d.Quota == quota {
			s = spend{drawn: s.drawn + d.Cost, ceiling: min(s.ceiling, d.Ceiling)}
		}
	}
	return s
}

// spendOn is what the planned moves draw on the quota.
func (p *planner) spendOn(quota string) spend {
	if s, ok := p.quota[quota]; ok {
		return s
	}
	return spend{drawn: p.limits.Spent[quota], ceiling: math.MaxInt64}
}

// worthOf is the domain's worth and how many moves away its gain is. Once
// the domain takes work it can give none, and its worth is len(sizes).
func (p *planner) worthOf(name string) (worth, away int) {
	if p.takes[name] {
		return len(p.sizes), 0
	}
	return p.worth[name], p.away[name]
}

// byWorth orders a list of domains with the same free room: the domain
// whose own gain is worth least first, then by name.
func (p *planner) byWorth(a, b string) int {
	worthA, awayA := p.worthOf(a)
	worthB, awayB := p.worthOf(b)
	return cmp.Or(cmp.Compare(worthB, worthA), cmp.Compare(awayB, awayA), cmp.Compare(a, b))
}

func (p *planner) headroom() []int {
	headroom := make([]int, len(p.sizes))
	for i, size := range p.sizes {
		for _, name := range p.names {
			headroom[i] += p.free[name] / size
		}
	}
	return headroom
}

// nodes is the number of nodes the plan moves.
func (p *planner) nodes() int {
	nodes := 0
	for _, move := range p.moves {
		nodes += move.Size
	}
	return nodes
}

// better reports whether the plan beats the other: more headroom, the most
// important size first, then fewer moves, then fewer nodes moved. Under
// Limits.Demand the headroom for the sizes it wants counts first, then fewer
// moves and nodes, then the headroom for the other sizes.
func (p *planner) better(other *planner) bool {
	mine, theirs := p.headroom(), other.headroom()
	fewer := cmp.Or(cmp.Compare(len(other.moves), len(p.moves)), cmp.Compare(other.nodes(), p.nodes()))
	if p.limits.Demand != nil {
		demanded := func(headroom []int) []int {
			var out []int
			for i, size := range p.sizes {
				if p.limits.Demand[size] > 0 {
					out = append(out, headroom[i])
				}
			}
			return out
		}
		if c := cmp.Or(slices.Compare(demanded(mine), demanded(theirs)), fewer); c != 0 {
			return c > 0
		}
	}
	return cmp.Or(slices.Compare(mine, theirs), fewer) > 0
}

// nextStep returns the cheapest step for the most important size that can
// gain a gang and is wanted: the fewest moves, then the fewest nodes moved,
// then the domain name.
func (p *planner) nextStep() []Move {
	for i, size := range p.sizes {
		if p.wanted != nil && p.wanted[size] <= 0 {
			continue
		}
		var best []Move
		for _, name := range p.names {
			if step := p.vacate(name, p.sizes[:i+1], best); step != nil {
				best = step
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

// cost orders steps: the fewest moves, then the fewest nodes moved.
type cost struct{ moves, nodes int }

func (c cost) less(d cost) bool {
	return c.moves < d.moves || c.moves == d.moves && c.nodes < d.nodes
}

// vacate plans the moves out of the domain that free room there for one more
// gang of the last of the sizes. The sizes before it are more important. It
// returns the cheapest such step if it is cheaper than the step than, and nil
// otherwise.
func (p *planner) vacate(from string, sizes []int, than []Move) []Move {
	if p.takes[from] {
		return nil
	}
	size := sizes[len(sizes)-1]
	need := size - p.free[from]%size
	limit := cost{moves: p.limits.Moves - len(p.moves) + 1}
	if than != nil {
		limit = cost{moves: len(than)}
		for _, move := range than {
			limit.nodes += move.Size
		}
	}
	if k := fewest(p.units[from], need); k > len(p.units[from]) || !(cost{k, need}).less(limit) {
		return nil
	}
	s := p.newSearch(from, sizes, limit)
	left := func(owner string) int { return p.limits.PerOwner - p.perOwner[owner] }
	if k := fewestWithin(s.units, need, left); k > len(s.units) || !(cost{k, need}).less(limit) || s.roomFor() < need {
		return nil
	}
	s.pick(0, need, 0)
	if s.visits > maxVisits {
		if step := s.largestFirst(need); step != nil && costOf(step).less(s.best) {
			return step
		}
	}
	return s.step
}

// newSearch readies the planner's search for a step out of the domain. The
// search keeps its buffers from one step to the next.
func (p *planner) newSearch(from string, sizes []int, limit cost) *search {
	s := &p.search
	if s.p == nil {
		*s = search{p: p, owners: map[string]int{}, room: map[string]int{}}
	}
	s.from, s.sizes, s.best, s.step, s.visits = from, sizes, limit, nil, 0
	s.units, s.chosen = s.units[:0], s.chosen[:0]
	for _, unit := range p.units[from] {
		if (!p.holding || unit.Key != p.held) && p.perOwner[unit.Owner] < p.limits.PerOwner && s.mayDraw(&unit) {
			s.units = append(s.units, unit)
		}
	}
	s.to = slices.Grow(s.to[:0], len(s.units))[:len(s.units)]
	clear(s.owners)
	clear(s.room)
	return s
}

// fewest is the fewest of the units, largest first, that free need nodes,
// or one more than there are units when all of them free fewer.
func fewest(units []mover, need int) int {
	for i := range units {
		if need -= units[i].Size; need <= 0 {
			return i + 1
		}
	}
	return len(units) + 1
}

// fewestWithin is fewest when an owner moves no more than left of its
// units.
func fewestWithin(units []mover, need int, left func(owner string) int) int {
	counted, n := map[string]int{}, 0
	for i := range units {
		if counted[units[i].Owner] >= left(units[i].Owner) {
			continue
		}
		counted[units[i].Owner]++
		if n++; need-units[i].Size <= 0 {
			return n
		}
		need -= units[i].Size
	}
	return len(units) + 1
}

func costOf(step []Move) cost {
	c := cost{moves: len(step)}
	for _, move := range step {
		c.nodes += move.Size
	}
	return c
}

// maxVisits bounds the choices one search for a step tries.
const maxVisits = 512

// search looks for the cheapest step out of one domain. It decides for each
// unit, largest first, whether the unit leaves, and checks that the units
// that leave can all land somewhere.
type search struct {
	p    *planner
	from string
	// sizes are the sizes the step protects. It works for the last.
	sizes  []int
	units  []mover
	chosen []int
	owners map[string]int
	// room holds the nodes the chosen units take in each domain, and to the
	// domain each chosen unit lands in.
	room   map[string]int
	to     []string
	best   cost
	step   []Move
	visits int
	order  []int
}

// roomFor bounds the room the units could take in the domains they may move
// to, together, without costing a gang of any of the sizes.
func (s *search) roomFor() int {
	total := s.listed(0)
	room := 0
	for i := range s.units {
		c := s.units[i].class
		if c == 0 {
			return total
		}
		if slices.ContainsFunc(s.units[:i], func(other mover) bool { return other.class == c }) {
			continue
		}
		if s.p.open[c] != nil {
			room += s.listed(c)
			continue
		}
		for _, name := range s.p.classes[c].allowed {
			if name != s.from && !s.p.gives[name] {
				room += s.spare(s.p.free[name])
			}
		}
	}
	return min(room, total)
}

// listed is the spare room of the domains the class lists, other than the
// domain the step empties.
func (s *search) listed(class int) int {
	room := 0
	for free, names := range s.p.open[class] {
		room += s.spare(free) * len(names)
	}
	if !s.p.gives[s.from] && s.p.mayTake(class, s.from) {
		room -= s.spare(s.p.free[s.from])
	}
	return room
}

// pick decides whether the i-th unit and those after it leave, until the
// units that leave free need more nodes.
func (s *search) pick(i, need, nodes int) {
	if need <= 0 {
		s.record(nodes)
		return
	}
	k := fewest(s.units[i:], need)
	if s.visits++; s.visits > maxVisits || k > len(s.units)-i || !(cost{len(s.chosen) + k, nodes + need}).less(s.best) {
		return
	}
	unit := &s.units[i]
	if s.p.perOwner[unit.Owner]+s.owners[unit.Owner] < s.p.limits.PerOwner && s.mayDraw(unit) {
		s.chosen = append(s.chosen, i)
		s.owners[unit.Owner]++
		if s.placeable() {
			s.pick(i+1, need-unit.Size, nodes+unit.Size)
		}
		s.owners[unit.Owner]--
		s.chosen = s.chosen[:len(s.chosen)-1]
	}
	s.pick(i+1, need, nodes)
}

// mayDraw reports whether the unit may move with the chosen units: on each
// quota the unit draws on, what it, they and the planned moves draw stays
// within the Ceiling of each of those draws.
func (s *search) mayDraw(unit *mover) bool {
	return unit.quota == nil || s.fits(unit.quota.Draws)
}

func (s *search) fits(draws []Draw) bool {
	for _, d := range draws {
		use := s.p.spendOn(d.Quota).add(draws, d.Quota)
		for _, i := range s.chosen {
			if other := s.units[i].quota; other != nil {
				use = use.add(other.Draws, d.Quota)
			}
		}
		if use.drawn > use.ceiling {
			return false
		}
	}
	return true
}

// record keeps the chosen units as the step, if they cost less than the best
// step so far.
func (s *search) record(nodes int) {
	if !(cost{len(s.chosen), nodes}).less(s.best) {
		return
	}
	s.best = cost{len(s.chosen), nodes}
	s.step = s.moves()
}

// moves returns the chosen units' moves.
func (s *search) moves() []Move {
	step := make([]Move, 0, len(s.chosen))
	for _, i := range s.chosen {
		unit := &s.units[i]
		step = append(step, Move{Unit: unit.Key, Owner: unit.Owner, Size: unit.Size, From: s.from, To: s.to[i], Gains: s.sizes[len(s.sizes)-1]})
	}
	return step
}

// placeable reports whether the chosen units can all land somewhere at once.
// It places the unit that may move to the fewest domains first, and tries the
// next destination of a unit when a unit after it finds none.
func (s *search) placeable() bool {
	s.order = append(s.order[:0], s.chosen...)
	slices.SortStableFunc(s.order, func(a, b int) int { return cmp.Compare(s.choices(a), s.choices(b)) })
	clear(s.room)
	return s.place(s.order)
}

// choices is the number of domains the i-th unit may move to.
func (s *search) choices(i int) int {
	if c := s.units[i].class; c != 0 {
		return len(s.p.classes[c].allowed)
	}
	return len(s.p.names) + 1
}

// place finds a destination for each unit in order, next to the units
// already placed.
func (s *search) place(order []int) bool {
	if len(order) == 0 {
		return true
	}
	i := order[0]
	size := s.units[i].Size
	for _, to := range s.destinations(&s.units[i], order[1:]) {
		if s.visits++; s.visits > maxVisits {
			return false
		}
		s.room[to] += size
		s.to[i] = to
		if s.place(order[1:]) {
			return true
		}
		if s.room[to] -= size; s.room[to] == 0 {
			delete(s.room, to)
		}
	}
	return false
}

// destinations lists where the unit may land, the best first by rank. Of the
// domains of one free room list that hold none of the step's units, it lists
// the first one, or, while a restricted unit is still to place, one more
// than there are units still to place: the others then land in at most that
// many domains, so one of those listed is left for this unit if any is. When
// no restricted unit is still to place, only the room a domain has left
// tells it apart, so only the best domain with each amount of room left is
// listed.
func (s *search) destinations(unit *mover, rest []int) []string {
	var spots []spot
	add := func(name string) {
		if name == s.from || s.p.gives[name] {
			return
		}
		at := spot{name: name, left: s.left(name)}
		if at.worth, at.away = s.p.worthOf(name); s.room[name] > 0 {
			at.worth = len(s.p.sizes)
		}
		if s.spare(at.left) >= unit.Size {
			spots = append(spots, at)
		}
	}
	restricted := slices.ContainsFunc(rest, func(i int) bool { return s.units[i].class != 0 })
	if lists := s.p.open[unit.class]; lists != nil {
		each := 1
		if restricted {
			each = len(rest) + 1
		}
		for _, names := range lists {
			n := 0
			for _, name := range names {
				if n == each {
					break
				}
				if name != s.from && s.room[name] == 0 {
					add(name)
					n++
				}
			}
		}
	} else {
		for _, name := range s.p.classes[unit.class].allowed {
			if s.room[name] == 0 {
				add(name)
			}
		}
	}
	for name := range s.room {
		if s.p.mayTake(unit.class, name) {
			add(name)
		}
	}
	slices.SortFunc(spots, func(a, b spot) int { return s.rank(a, b, unit.Size) })
	listed := make([]bool, len(s.p.open[0]))
	names := make([]string, 0, len(spots))
	for _, at := range spots {
		if spare := s.spare(at.left); restricted || !listed[spare] {
			listed[spare] = true
			names = append(names, at.name)
		}
	}
	return names
}

// spot is a domain a unit may land in: its free room once the chosen units
// land, its worth, and how many moves away the gain its worth counts is.
// Its worth is len(sizes) when it takes work already or in this step.
type spot struct {
	name              string
	left, worth, away int
}

// rank orders two destinations for a unit of the size: the least damage
// first, then the smallest remainder for the size the step works for, then
// the least free room, then the name. The damage counts, for each size from
// the most important on, the gangs the domain loses by taking the unit, and
// the gang it could have gained by giving its own work: a whole gang when
// one move gains it, a k-th of a gang when it takes k moves.
func (s *search) rank(a, b spot, size int) int {
	for j, gang := range s.p.sizes {
		lossA, movesA := a.damage(j, gang, size)
		lossB, movesB := b.damage(j, gang, size)
		if c := cmp.Compare(lossA*movesB, lossB*movesA); c != 0 {
			return c
		}
	}
	goal := s.sizes[len(s.sizes)-1]
	return cmp.Or(cmp.Compare(a.left%goal, b.left%goal), cmp.Compare(a.left, b.left), cmp.Compare(a.name, b.name))
}

// damage is the spot's damage for the j-th size, a gang of the size, as the
// fraction gangs/moves.
func (at spot) damage(j, gang, size int) (gangs, moves int) {
	lost := at.left/gang - (at.left-size)/gang
	if j == at.worth {
		return lost*at.away + 1, at.away
	}
	return lost, 1
}

// left is the free room the domain has once the chosen units land.
func (s *search) left(name string) int {
	return s.p.free[name] - s.room[name]
}

// spare is the most room a step can take in a domain with left free nodes
// without costing a gang of any of the sizes it protects: the smallest
// remainder, the free room left over after whole gangs of a size.
func (s *search) spare(left int) int {
	spare := left
	for _, size := range s.sizes {
		spare = min(spare, left%size)
	}
	return spare
}

// largestFirst is a second step search, for a search that runs out of
// choices. In random pools of up to 5,000 domains no search needs more than
// 44 choices. A donor whose restricted units outnumber the room they may
// use, such as seven singles that may use six one-node domains, uses up 512
// before the search reaches the unit that may move anywhere. Here units
// leave largest first, each landing where tightestFit puts it, until the
// room is free, and vacate takes the cheaper of this step and the search's.
// No unit that frees the room alone is tried: the search finds those before
// it can run out.
func (s *search) largestFirst(need int) []Move {
	s.chosen = s.chosen[:0]
	clear(s.owners)
	clear(s.room)
	try := func(i int) bool {
		unit := &s.units[i]
		if len(s.chosen) >= s.p.limits.Moves-len(s.p.moves) || s.p.perOwner[unit.Owner]+s.owners[unit.Owner] >= s.p.limits.PerOwner || !s.mayDraw(unit) {
			return false
		}
		to, ok := s.tightestFit(unit)
		if !ok {
			return false
		}
		s.room[to] += unit.Size
		s.to[i] = to
		s.owners[unit.Owner]++
		s.chosen = append(s.chosen, i)
		return true
	}
	for i := range s.units {
		if need <= 0 {
			break
		}
		if try(i) {
			need -= s.units[i].Size
		}
	}
	if need > 0 {
		return nil
	}
	return s.moves()
}

// tightestFit is where largestFirst lands a unit: of the domains it may move
// to, the one with the smallest remainder for the size the step works for,
// then the least free room, then the first by name.
func (s *search) tightestFit(unit *mover) (string, bool) {
	goal := s.sizes[len(s.sizes)-1]
	best, bestLeft := "", 0
	consider := func(name string, left int) {
		if name == s.from || s.p.gives[name] || s.spare(left) < unit.Size {
			return
		}
		if best == "" || cmp.Or(cmp.Compare(left%goal, bestLeft%goal), cmp.Compare(left, bestLeft), cmp.Compare(name, best)) < 0 {
			best, bestLeft = name, left
		}
	}
	if lists := s.p.open[unit.class]; lists != nil {
		for free, names := range lists {
			if s.spare(free) < unit.Size || best != "" && cmp.Or(cmp.Compare(free%goal, bestLeft%goal), cmp.Compare(free, bestLeft)) > 0 {
				continue
			}
			for _, name := range names {
				if s.room[name] == 0 {
					consider(name, free)
				}
			}
		}
	} else {
		for _, name := range s.p.classes[unit.class].allowed {
			if s.room[name] == 0 {
				consider(name, s.p.free[name])
			}
		}
	}
	for name := range s.room {
		if s.p.mayTake(unit.class, name) {
			consider(name, s.left(name))
		}
	}
	return best, best != ""
}

func (p *planner) apply(step []Move) {
	for _, move := range step {
		if !p.gives[move.From] {
			p.leave(move.From)
			p.gives[move.From] = true
		}
		p.free[move.From] += move.Size
		p.leave(move.To)
		p.free[move.To] -= move.Size
		p.takes[move.To] = true
		p.enter(move.To)
		p.perOwner[move.Owner]++
		units := p.units[move.From]
		if i := slices.IndexFunc(units, func(u mover) bool { return u.Key == move.Unit }); i >= 0 && units[i].quota != nil {
			for _, d := range units[i].quota.Draws {
				p.quota[d.Quota] = p.spendOn(d.Quota).add([]Draw{d}, d.Quota)
			}
		}
		p.units[move.From] = slices.DeleteFunc(slices.Clone(units), func(u mover) bool { return u.Key == move.Unit })
	}
	if p.wanted != nil {
		p.wanted[step[0].Gains]--
	}
	p.moves = append(p.moves, step...)
}

// leave takes the domain off the free room lists that list it.
func (p *planner) leave(name string) {
	for _, c := range p.listing(name) {
		names := p.open[c][p.free[name]]
		if i, found := slices.BinarySearchFunc(names, name, p.byWorth); found {
			p.open[c][p.free[name]] = slices.Delete(names, i, i+1)
		}
	}
}

// enter puts the domain on the free room lists for the room it has left.
func (p *planner) enter(name string) {
	for _, c := range p.listing(name) {
		names := p.open[c][p.free[name]]
		i, _ := slices.BinarySearchFunc(names, name, p.byWorth)
		p.open[c][p.free[name]] = slices.Insert(names, i, name)
	}
}

// listing names the classes whose free room lists list the domain.
func (p *planner) listing(name string) []int {
	return append([]int{0}, p.listedIn[name]...)
}

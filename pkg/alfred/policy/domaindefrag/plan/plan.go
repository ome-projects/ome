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
		moves := first.nextStep()
		if len(moves) == 0 {
			break
		}
		if len(first.moves) < maxRetries {
			before = append(before, first.clone())
		}
		first.commitStep(moves)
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
	// gain holds, for each domain, the highest-priority size it could gain a
	// gang of by giving work within PerOwner, and how many moves that takes.
	gain map[string]donorGain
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
	open     []rooms
	listedIn map[string][]int
	role     map[string]role
	perOwner map[string]int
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

// mover pairs an input Unit with its planner class index.
type mover struct {
	*Unit
	class int
}

func (p *planner) classID(u Unit, ids map[classKey]int) int {
	if u.Only == nil {
		return 0
	}
	key := classOf(u)
	if id, ok := ids[key]; ok {
		return id
	}
	id := len(p.classes)
	ids[key] = id
	p.classes = append(p.classes, class{
		only: u.Only, allowed: p.allowed(u.Only), named: u.Class != "",
	})
	return id
}

// role marks a domain's direction within one plan; giving and taking are
// mutually exclusive. Zero means untouched.
type role uint8

const (
	donor role = iota + 1
	receiver
)

// donorGain is the highest-priority gang gain a domain could achieve by
// donating work within PerOwner. sizeRank == len(sizes) means no gain;
// otherwise moves is positive.
type donorGain struct {
	sizeRank int
	moves    int
}

func newPlanner(domains []Domain, sizes []int, limits Limits) *planner {
	p := &planner{
		sizes: sizes, limits: limits, gain: map[string]donorGain{},
		free: map[string]int{}, units: map[string][]mover{}, classes: []class{{}}, listedIn: map[string][]int{},
		role: map[string]role{}, perOwner: map[string]int{},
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
		for i := range domain.Units {
			u := &domain.Units[i]
			units[i] = mover{Unit: u, class: p.classID(*u, ids)}
		}
		slices.SortFunc(units, func(a, b mover) int { return cmp.Or(cmp.Compare(b.Size, a.Size), cmp.Compare(a.Key, b.Key)) })
		p.units[domain.Name] = units
		p.gain[domain.Name] = p.initialGain(domain.Free, units)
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

// initialGain returns the highest-priority gang a domain with free nodes and
// units could gain by donating work within PerOwner.
func (p *planner) initialGain(free int, units []mover) donorGain {
	left := func(string) int { return p.limits.PerOwner }
	for rank, size := range p.sizes {
		need := size - free%size
		moves := fewestWithin(units, need, left)
		if moves <= len(units) {
			return donorGain{sizeRank: rank, moves: moves}
		}
	}
	return donorGain{sizeRank: len(p.sizes)}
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
	// units is copy-on-write: only the map is cloned here, and its slices are
	// shared until apply clones a domain's slice before deleting.
	c.free, c.units, c.wanted = maps.Clone(p.free), maps.Clone(p.units), maps.Clone(p.wanted)
	c.role, c.perOwner, c.quota = maps.Clone(p.role), maps.Clone(p.perOwner), maps.Clone(p.quota)
	// open buckets are mutated in place by enter/leave and need a deep copy.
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
	p.commitStep(moves)
	return true
}

func (p *planner) commitStep(moves []Move) {
	for i := range moves {
		moves[i].Step = p.steps
	}
	p.apply(moves)
	p.steps++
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

// gainOf is the domain's donor gain. Once the domain takes work it can give
// none, so its sizeRank is len(sizes).
func (p *planner) gainOf(name string) donorGain {
	if p.role[name] == receiver {
		return donorGain{sizeRank: len(p.sizes)}
	}
	return p.gain[name]
}

// byWorth orders a list of domains with the same free room: the domain
// whose own gain is worth least first, then by name.
func (p *planner) byWorth(a, b string) int {
	gainA, gainB := p.gainOf(a), p.gainOf(b)
	return cmp.Or(cmp.Compare(gainB.sizeRank, gainA.sizeRank), cmp.Compare(gainB.moves, gainA.moves), cmp.Compare(a, b))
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

// better reports whether the plan beats the other: more headroom, the most
// important size first, then fewer moves, then fewer nodes moved. Under
// Limits.Demand the headroom for the sizes it wants counts first, then fewer
// moves and nodes, then the headroom for the other sizes.
func (p *planner) better(other *planner) bool {
	mine, theirs := p.headroom(), other.headroom()
	myCost, theirCost := costOf(p.moves), costOf(other.moves)
	fewer := cmp.Or(cmp.Compare(theirCost.moves, myCost.moves), cmp.Compare(theirCost.nodes, myCost.nodes))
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
		// Exclusive upper bound: a step must beat limit strictly, so earlier
		// domains in p.names win equal-cost ties.
		limit := cost{moves: p.limits.Moves - len(p.moves) + 1}
		for _, name := range p.names {
			if step := p.vacate(name, p.sizes[:i+1], limit); step != nil {
				best = step
				limit = costOf(step)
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
// gang of the last of protected. The sizes before it are more important. It
// returns the cheapest such step costing strictly less than limit, or nil.
func (p *planner) vacate(from string, protected []int, limit cost) []Move {
	if p.role[from] == receiver {
		return nil
	}
	size := protected[len(protected)-1]
	need := size - p.free[from]%size
	units := p.units[from]
	k := fewest(units, need)
	bound := cost{moves: k, nodes: need}
	if k > len(units) || !bound.less(limit) {
		return nil
	}
	s := p.newSearch(from, protected, limit)
	left := func(owner string) int { return p.limits.PerOwner - p.perOwner[owner] }
	k = fewestWithin(s.units, need, left)
	ownerBound := cost{moves: k, nodes: need}
	if k > len(s.units) || !ownerBound.less(limit) || s.roomFor() < need {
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
func (p *planner) newSearch(from string, protected []int, limit cost) *search {
	s := &p.search
	if s.p == nil {
		*s = search{p: p, owners: map[string]int{}, room: map[string]int{}}
	}
	s.from, s.protected, s.best, s.step, s.visits = from, protected, limit, nil, 0
	s.units, s.chosen = s.units[:0], s.chosen[:0]
	for _, unit := range p.units[from] {
		if (!p.holding || unit.Key != p.held) && p.perOwner[unit.Owner] < p.limits.PerOwner && s.fits(unit.Draws) {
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
		need -= units[i].Size
		if need <= 0 {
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
		owner := units[i].Owner
		if counted[owner] >= left(owner) {
			continue
		}
		counted[owner]++
		n++
		need -= units[i].Size
		if need <= 0 {
			return n
		}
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
	// protected is the priority prefix of planner.sizes that this step must not
	// cost a gang of; the last element is goal().
	protected []int
	units     []mover
	chosen    []int
	owners    map[string]int
	// room holds the nodes the chosen units take in each domain, and to the
	// domain each chosen unit lands in.
	room   map[string]int
	to     []string
	best   cost
	step   []Move
	visits int
	order  []int
}

// goal is the gang size this step works to gain.
func (s *search) goal() int { return s.protected[len(s.protected)-1] }

// compareRoom orders two free-room amounts by smallest remainder for goal, then
// least total free room.
func (s *search) compareRoom(a, b int) int {
	goal := s.goal()
	return cmp.Or(cmp.Compare(a%goal, b%goal), cmp.Compare(a, b))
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
			if name != s.from && s.p.role[name] != donor {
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
	if s.p.role[s.from] != donor && s.p.mayTake(class, s.from) {
		room -= s.spare(s.p.free[s.from])
	}
	return room
}

// visit charges one unit of the shared backtracking budget and reports whether
// the search may continue.
func (s *search) visit() bool {
	s.visits++
	return s.visits <= maxVisits
}

// canChoose reports whether u still fits its owner's move limit and quotas
// beside the units already chosen.
func (s *search) canChoose(u *mover) bool {
	used := s.p.perOwner[u.Owner] + s.owners[u.Owner]
	return used < s.p.limits.PerOwner && s.fits(u.Draws)
}

// pick decides whether the i-th unit and those after it leave, until the
// units that leave free need more nodes.
func (s *search) pick(i, need, nodes int) {
	if need <= 0 {
		s.record(nodes)
		return
	}
	if !s.visit() {
		return
	}
	remaining := s.units[i:]
	k := fewest(remaining, need)
	lowerBound := cost{moves: len(s.chosen) + k, nodes: nodes + need}
	if k > len(remaining) || !lowerBound.less(s.best) {
		return
	}

	u := &s.units[i]
	if s.canChoose(u) {
		s.chosen = append(s.chosen, i)
		s.owners[u.Owner]++
		if s.assignDestinations() {
			s.pick(i+1, need-u.Size, nodes+u.Size)
		}
		s.owners[u.Owner]--
		s.chosen = s.chosen[:len(s.chosen)-1]
	}
	s.pick(i+1, need, nodes)
}

// fits reports whether a unit with these draws may move with the chosen units:
// on each quota it draws on, what it, they and the planned moves draw stays
// within the Ceiling of each of those draws.
func (s *search) fits(draws []Draw) bool {
	for _, d := range draws {
		use := s.p.spendOn(d.Quota).add(draws, d.Quota)
		for _, i := range s.chosen {
			use = use.add(s.units[i].Draws, d.Quota)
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
	c := cost{moves: len(s.chosen), nodes: nodes}
	if !c.less(s.best) {
		return
	}
	s.best = c
	s.step = s.moves()
}

// moves returns the chosen units' moves.
func (s *search) moves() []Move {
	step := make([]Move, 0, len(s.chosen))
	for _, i := range s.chosen {
		unit := &s.units[i]
		step = append(step, Move{Unit: unit.Key, Owner: unit.Owner, Size: unit.Size, From: s.from, To: s.to[i], Gains: s.goal()})
	}
	return step
}

// assignDestinations tries to place all chosen units at once, writing their
// destinations into s.to and s.room for record to read. It places the unit
// that may move to the fewest domains first, and tries the next destination of
// a unit when a unit after it finds none.
func (s *search) assignDestinations() bool {
	s.order = append(s.order[:0], s.chosen...)
	slices.SortStableFunc(s.order, func(a, b int) int { return cmp.Compare(s.placementRank(a), s.placementRank(b)) })
	clear(s.room)
	return s.place(s.order)
}

// placementRank orders chosen units for placement: restricted units by their
// allowed-domain count, unrestricted units last.
func (s *search) placementRank(i int) int {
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
		if !s.visit() {
			return false
		}
		s.room[to] += size
		s.to[i] = to
		if s.place(order[1:]) {
			return true
		}
		s.room[to] -= size
		if s.room[to] == 0 {
			delete(s.room, to)
		}
	}
	return false
}

// destinations lists where u may land, best first by rank. When no restricted
// unit remains in rest, domains with the same protected spare capacity are
// interchangeable for the rest of the step, so only the best-ranked domain per
// spare capacity is kept.
func (s *search) destinations(u *mover, rest []int) []string {
	restricted := slices.ContainsFunc(rest, func(i int) bool {
		return s.units[i].class != 0
	})
	// While any restricted unit remains in rest, sample len(rest)+1 untouched
	// domains per free-node bucket: the remaining units land in at most
	// len(rest) of them, leaving at least one for u if any fits.
	perBucket := 1
	if restricted {
		perBucket = len(rest) + 1
	}
	spots := s.candidateSpots(u, perBucket)
	slices.SortFunc(spots, func(a, b spot) int { return s.rank(a, b, u.Size) })

	seenSpare := make([]bool, len(s.p.open[0]))
	names := make([]string, 0, len(spots))
	for _, at := range spots {
		spare := s.spare(at.left)
		if !restricted && seenSpare[spare] {
			continue
		}
		seenSpare[spare] = true
		names = append(names, at.name)
	}
	return names
}

// candidateSpots collects the domains that can take u without costing a
// protected gang: up to perBucket untouched domains per free-node bucket from
// indexed room lists (or every untouched allowed domain for a short list),
// plus any domain already holding a tentatively placed unit of this step.
func (s *search) candidateSpots(u *mover, perBucket int) []spot {
	var spots []spot
	add := func(name string) {
		if name == s.from || s.p.role[name] == donor {
			return
		}
		gain := s.p.gainOf(name)
		if s.room[name] > 0 {
			gain = donorGain{sizeRank: len(s.p.sizes)}
		}
		at := spot{name: name, left: s.left(name), gain: gain}
		if s.spare(at.left) >= u.Size {
			spots = append(spots, at)
		}
	}
	if lists := s.p.open[u.class]; lists != nil {
		for _, names := range lists {
			n := 0
			for _, name := range names {
				if n == perBucket {
					break
				}
				if name != s.from && s.room[name] == 0 {
					add(name)
					n++
				}
			}
		}
	} else {
		for _, name := range s.p.classes[u.class].allowed {
			if s.room[name] == 0 {
				add(name)
			}
		}
	}
	for name := range s.room {
		if s.p.mayTake(u.class, name) {
			add(name)
		}
	}
	return spots
}

// spot is a domain a unit may land in: its free room once the chosen units
// land, and the donor gain it loses by taking work.
type spot struct {
	name string
	left int
	gain donorGain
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
	return cmp.Or(s.compareRoom(a.left, b.left), cmp.Compare(a.name, b.name))
}

// damage is the spot's damage for the rank-th size, a gang of the size, as the
// fraction gangs/moves.
func (at spot) damage(rank, gang, size int) (gangs, moves int) {
	lost := at.left/gang - (at.left-size)/gang
	if rank != at.gain.sizeRank {
		return lost, 1
	}
	moves = at.gain.moves
	return lost*moves + 1, moves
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
	for _, size := range s.protected {
		spare = min(spare, left%size)
	}
	return spare
}

// largestFirst is a fallback step search when the backtracking search exhausts
// maxVisits: placement backtracking can spend the shared budget before a later
// unit is considered, as when a donor holds seven restricted singles sharing
// six one-node domains ahead of an unrestricted single. Here units leave
// largest first, each landing where tightestFit puts it, until the room is
// free, and vacate takes the cheaper of this step and the search's.
func (s *search) largestFirst(need int) []Move {
	s.chosen = s.chosen[:0]
	clear(s.owners)
	clear(s.room)
	maxMoves := s.p.limits.Moves - len(s.p.moves)
	for i := range s.units {
		if need <= 0 || len(s.chosen) >= maxMoves {
			break
		}
		u := &s.units[i]
		if !s.canChoose(u) {
			continue
		}
		to, ok := s.tightestFit(u)
		if !ok {
			continue
		}
		s.room[to] += u.Size
		s.to[i] = to
		s.owners[u.Owner]++
		s.chosen = append(s.chosen, i)
		need -= u.Size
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
	best, bestLeft := "", 0
	consider := func(name string, left int) {
		if name == s.from || s.p.role[name] == donor || s.spare(left) < unit.Size {
			return
		}
		if best == "" || cmp.Or(s.compareRoom(left, bestLeft), cmp.Compare(name, best)) < 0 {
			best, bestLeft = name, left
		}
	}
	if lists := s.p.open[unit.class]; lists != nil {
		for free, names := range lists {
			if s.spare(free) < unit.Size || best != "" && s.compareRoom(free, bestLeft) > 0 {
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
		p.transfer(move)
		p.perOwner[move.Owner]++
		units := p.units[move.From]
		if i := slices.IndexFunc(units, func(u mover) bool { return u.Key == move.Unit }); i >= 0 {
			for _, d := range units[i].Draws {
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

// transfer updates domain roles, free counts, and the sorted room indexes for
// one move. A donor leaves the room indexes on its first departure and stays
// off them; a receiver leaves under its old room and sort key before
// re-entering under its new ones.
func (p *planner) transfer(m Move) {
	if p.role[m.From] != donor {
		p.leave(m.From)
		p.role[m.From] = donor
	}
	p.free[m.From] += m.Size

	// Remove using the old bucket and sort key before updating either.
	p.leave(m.To)
	p.free[m.To] -= m.Size
	p.role[m.To] = receiver
	p.enter(m.To)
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

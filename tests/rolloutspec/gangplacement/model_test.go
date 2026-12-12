package gangplacement

import "slices"

// Domains are in name order. Each node can run one pod.
type room [3]int8

type gang struct {
	name  string
	width int8
	old   int8
}

type policy struct {
	name                     string
	prefer, hold, requireOld bool
	namedNodes               bool // Returning gangs can share a domain when their members fit on disjoint nodes.
}

var (
	baselinePolicy = policy{name: "best-fit"}
	wholeDomain    = policy{name: "prefer", prefer: true}
	memberNodes    = policy{name: "prefer+nodes", prefer: true, namedNodes: true}
)

var policies = []policy{
	baselinePolicy,
	wholeDomain,
	{name: "prefer+hold", prefer: true, hold: true},
	{name: "old-only", requireOld: true},
	{name: "all", prefer: true, hold: true, requireOld: true},
	memberNodes,
}

type roll struct {
	domains  int8
	spare    room
	batches  [][]gang
	policy   policy
	events   disruptions
	newWidth int8
}

type disruptions uint8

const (
	restart disruptions = 1 << iota
	loss
	newcomer
)

// Positive counts are old pods still occupying nodes. Zero lets the replacement
// arrive. A negative status below waiting records the domain chosen at the gate.
const waiting int8 = -1

func placed(domain int8) int8 { return -2 - domain }

type state struct {
	earlier      string // Destinations of the named gangs in completed batches, in batch order.
	free         room   // Unoccupied nodes after setting aside a place for every member of a forming gang.
	batch        int
	members      [6]int8 // The grid rolls at most four narrow and two wide gangs together.
	newGang      int8
	toGate       [7]int8  // Members still to enter. Slot zero belongs to the newcomer.
	waitFor      [7]uint8 // Each bit names a gang whose reservation can requeue this waiter.
	forgotten    uint8    // A refused first plan can release the gang's previous assignment.
	spentHolds   uint8    // Released old-node holds stay spent if a node loss interrupts a plan.
	restartBatch int      // One-based so zero means the scheduler has kept its memory.
	missingPlace int8     // The gang at the gate that lost one unfilled place, one plus its toGate slot.
	lostDomain   int8     // One-based so zero means every node is healthy.
	lostOwner    int8     // One-based index of the gang holding the lost node in this batch.
	lostPod      int8     // One-based index of the gang whose old pod still occupies the lost node.
}

func (r roll) open(s state, batch int) state {
	if batch > 0 {
		var places [6]byte
		previous := r.batches[batch-1]
		for i := range previous {
			places[i] = byte(waiting - s.members[i])
		}
		s.earlier += string(places[:len(previous)])
	}
	s.batch = batch
	s.spentHolds = 0
	s.forgotten = 0
	s.members = [6]int8{}
	for i, g := range r.batches[batch] {
		s.members[i] = g.width
	}
	return s
}

func (s state) held(g gang, id int) int8 {
	remaining := s.members[id]
	if remaining < waiting || s.spentHolds&(1<<(id+1)) != 0 {
		return 0
	}
	n := g.width - max(remaining, 0)
	if int(s.lostOwner) == id+1 {
		n--
	}
	return n
}

func (r roll) holds(s state) bool {
	return r.policy.hold && s.restartBatch != s.batch+1
}

// Only the owner can count the nodes kept for its replacement.
func (r roll) available(s state, owner int) room {
	free := s.free
	if r.holds(s) {
		for i, g := range r.batches[s.batch] {
			if i != owner {
				free[g.old] -= s.held(g, i)
			}
		}
	}
	return free
}

func bestFit(free room, domains, width int8) int8 {
	best := int8(-1)
	for d := range domains {
		if free[d] >= width && (best < 0 || free[d] < free[best]) {
			best = d
		}
	}
	return best
}

func (p policy) choose(free room, domains int8, g gang, remembered bool) int8 {
	if g.old >= 0 && (p.requireOld || p.prefer && remembered) {
		if free[g.old] >= g.width {
			return g.old
		}
		if p.requireOld {
			return -1
		}
	}
	return bestFit(free, domains, g.width)
}

type action uint8

const (
	releasePod action = iota
	arrive
	plan
	nextBatch
	forget
	lose
	loseOccupied
	removeOnLostNode
	enterGate
	waitForNodes
	loseForming
	endWait
	refusePlan
)

type event struct {
	kind   action
	gang   int
	domain int8
}

type visit func(state, event)

func (r roll) gangStep(s state, id int, g gang, status int8, emit visit) {
	e := event{gang: id, domain: g.old}
	switch {
	case status > 0:
		if int(s.lostPod) == id+1 {
			next := s
			next.members[id]--
			next.lostPod = 0
			if r.holds(s) {
				next.lostOwner = int8(id + 1)
			}
			emit(next, event{removeOnLostNode, id, g.old})
			if status == 1 {
				return
			}
		}
		e.kind = releasePod
		s.members[id]--
		s.free[g.old]++
	case status == 0:
		e.kind = arrive
		s.setStatus(id, waiting)
	case status == waiting:
		r.firstMember(s, id, g, emit)
		return
	case s.toGate[id+1] > 0:
		r.admitMember(s, id, emit)
		return
	default:
		return
	}
	emit(s, e)
}

const outside = -1

func (s *state) setStatus(id int, status int8) {
	if id == outside {
		s.newGang = status
	} else {
		s.members[id] = status
	}
}

func (r roll) nodeLoss(s state, emit visit) {
	for d, free := range r.available(s, outside) {
		if free > 0 {
			lostNode(s, int8(d), outside, emit)
		}
	}
	for slot, left := range s.toGate {
		if left != 0 {
			id := slot - 1
			d := s.gateDomain(id)
			next := s
			next.missingPlace = int8(slot + 1)
			next.lostDomain = d + 1
			emit(next, event{loseForming, id, d})
		}
	}
	for i, g := range r.batches[s.batch] {
		if s.members[i] > 0 {
			next := s
			next.lostDomain, next.lostPod = g.old+1, int8(i+1)
			emit(next, event{loseOccupied, i, g.old})
		}
		if r.holds(s) && s.held(g, i) > 0 {
			lostNode(s, g.old, i, emit)
		}
	}
}

func lostNode(s state, domain int8, owner int, emit visit) {
	s.free[domain]--
	s.lostDomain, s.lostOwner = domain+1, int8(owner+1)
	emit(s, event{lose, owner, domain})
}

func (r roll) changes(s state, emit visit) {
	if r.settled(s) && s.batch+1 == len(r.batches) && s.newGang != waiting && s.toGate[0] == 0 {
		return
	}
	if r.events&restart != 0 && s.restartBatch == 0 {
		next := s
		for slot, left := range s.toGate {
			if left != 0 {
				next = r.cancelPlan(next, slot-1)
			}
		}
		next.restartBatch, next.lostOwner, next.spentHolds, next.forgotten = s.batch+1, 0, 0, 0
		emit(next, event{kind: forget})
	}
	if r.events&loss != 0 && s.lostDomain == 0 {
		r.nodeLoss(s, emit)
	}
	if r.events&newcomer != 0 && s.newGang == 0 {
		r.gangStep(s, outside, gang{width: r.newWidth, old: -1}, 0, emit)
	}
}

func (r roll) steps(s state, emit visit) {
	for i, g := range r.batches[s.batch] {
		r.gangStep(s, i, g, s.members[i], emit)
	}
	if s.newGang != 0 {
		r.gangStep(s, outside, gang{width: r.newWidth, old: -1}, s.newGang, emit)
	}
	if r.settled(s) && s.batch+1 < len(r.batches) {
		emit(r.open(s, s.batch+1), event{kind: nextBatch})
	}
}

func (r roll) settled(s state) bool {
	for i := range r.batches[s.batch] {
		if s.members[i] >= waiting || s.toGate[i+1] > 0 {
			return false
		}
	}
	return true
}

func (s state) occurred() disruptions {
	var events disruptions
	if s.restartBatch != 0 {
		events |= restart
	}
	if s.lostDomain != 0 {
		events |= loss
	}
	if s.newGang != 0 {
		events |= newcomer
	}
	return events
}

type endStates struct {
	total, stranded, rollStranded int
	shortest, shortestRoll        []event
}

type pathNode struct {
	state  state
	parent int
	step   event
}

func path(nodes []pathNode, i int) []event {
	var events []event
	for nodes[i].parent >= 0 {
		events = append(events, nodes[i].step)
		i = nodes[i].parent
	}
	slices.Reverse(events)
	return events
}

func (e *endStates) record(nodes []pathNode, i int, rollWaits bool) {
	e.total++
	if !rollWaits && nodes[i].state.newGang != waiting {
		return
	}
	e.stranded++
	if e.shortest == nil {
		e.shortest = path(nodes, i)
	}
	if rollWaits {
		e.rollStranded++
		if e.shortestRoll == nil {
			e.shortestRoll = path(nodes, i)
		}
	}
}

// Refusals take a turn when they change a reservation wait or the remembered
// domain. Breadth-first search reaches each ending by a shortest path.
func (r roll) search(onEnd func(state, []event)) endStates {
	initial := r.open(state{free: r.spare}, 0)
	nodes := []pathNode{{state: initial, parent: -1}}
	seen := map[state]bool{initial: true}
	var result endStates
	for i := 0; i < len(nodes); i++ {
		s := nodes[i].state
		progress := false
		emit := func(next state, e event) {
			progress = true
			if !seen[next] {
				seen[next] = true
				nodes = append(nodes, pathNode{next, i, e})
			}
		}
		r.steps(s, emit)
		if !progress && s.occurred() == r.events {
			if onEnd != nil {
				onEnd(s, path(nodes, i))
			}
			result.record(nodes, i, !r.settled(s))
		}
		r.changes(s, emit)
	}
	return result
}

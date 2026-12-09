package gangplacement

// Between scheduling attempts, old pods can leave and forming gangs can
// finish binding. Only a successful plan changes the final placement.
type arrangement [6]int8 // Zero means waiting. Other values are one plus the chosen domain.

type batchPoint struct {
	where arrangement
	prefix
}

type prefix struct {
	left      room  // Old pods still on nodes.
	forming   uint8 // Domains whose last member can still be delayed.
	forgotten uint8 // Unplaced gangs that have already tried and lost their old assignment.
	refusals  int8  // Extra turns on the path to these placements.
}

type choice struct {
	id     int
	domain int8
	left   room
}

type batchSearch struct {
	r      roll
	batch  []gang
	seen   map[arrangement][]prefix
	ends   map[arrangement]bool
	result endStates
}

// Once every old pod leaves, this is the room left by the placements so far.
// The second count says how much of that room came from gangs still to be placed.
func (b *batchSearch) capacity(where arrangement) (free, unplaced room) {
	free = b.r.spare
	for i, g := range b.batch {
		free[g.old] += g.width
		if where[i] == 0 {
			unplaced[g.old] += g.width
		} else {
			free[where[i]-1] -= g.width
		}
	}
	return free, unplaced
}

// Extra old pods and reservations can be released before the next plan.
// A path covers another only if it also preserves the domain memory and costs no more.
func (b *batchSearch) visited(s batchPoint) bool {
	for _, p := range b.seen[s.where] {
		if p.forgotten == s.forgotten && p.refusals <= s.refusals && p.forming&s.forming == s.forming &&
			p.left[0] >= s.left[0] && p.left[1] >= s.left[1] && p.left[2] >= s.left[2] {
			return true
		}
	}
	b.seen[s.where] = append(b.seen[s.where], s.prefix)
	return false
}

func difference(a, b room) room {
	return room{a[0] - b[0], a[1] - b[1], a[2] - b[2]}
}

// Release the fewest nodes that let this domain win best fit. Another fitting
// domain must have at least as much room, and strictly more if its name comes first.
func roomForBestFit(free room, width, domain int8) room {
	free[domain] = max(width, free[domain])
	for d, available := range free {
		if int8(d) == domain || available < width {
			continue
		}
		minimum := free[domain]
		if int8(d) < domain {
			minimum++
		}
		free[d] = max(available, minimum)
	}
	return free
}

func (b *batchSearch) earliest(left, capacity, unplaced room, g gang, d int8, blocked uint8, remembered bool) (room, bool) {
	p := b.r.policy
	if p.hold {
		free := difference(capacity, unplaced)
		free[g.old] += g.width
		return left, p.choose(withoutForming(free, blocked), b.r.domains, g, remembered) == d
	}
	free := difference(capacity, left)
	blocked = p.excludedDomains(blocked, free, g, remembered)
	free = withoutForming(free, blocked)
	if g.old == d && (p.prefer && remembered || p.requireOld) {
		free[d] = max(g.width, free[d])
	} else {
		free = roomForBestFit(free, g.width, d)
	}
	for i := range left {
		if blocked&(1<<i) == 0 {
			left[i] = capacity[i] - free[i]
		}
	}
	possible := left[0] >= 0 && left[1] >= 0 && left[2] >= 0
	return left, possible && p.choose(free, b.r.domains, g, remembered) == d
}

func (b *batchSearch) walk(s batchPoint, order []choice) {
	if b.visited(s) {
		return
	}
	capacity, unplaced := b.capacity(s.where)
	remaining := unplaced
	for i, g := range b.batch {
		if s.forgotten&(1<<i) != 0 {
			remaining[g.old] -= g.width
		}
	}
	hasTurn := false
	for i, g := range b.batch {
		if s.where[i] != 0 {
			continue
		}
		turn := s
		if s.forgotten&(1<<i) == 0 {
			// Earlier departures may belong to this gang until its first attempt.
			turn.left[g.old] = min(s.left[g.old], remaining[g.old]-g.width)
			if b.tryRefusal(turn, capacity, i, order) {
				hasTurn = true
			}
		}
		if b.tryPlacements(turn, capacity, unplaced, i, order) {
			hasTurn = true
		}
	}
	if !hasTurn {
		b.recordEnd(s.where, order)
	}
}

func (b *batchSearch) tryRefusal(s batchPoint, capacity room, i int, order []choice) bool {
	if !b.r.policy.canForget() {
		return false
	}
	g := b.batch[i]
	free := withoutForming(difference(capacity, s.left), s.forming)
	if bestFit(free, b.r.domains, g.width) >= 0 {
		return false
	}
	s.forgotten |= 1 << i
	s.refusals++
	b.walk(s, append(order, choice{i, -1, s.left}))
	return true
}

func (b *batchSearch) tryPlacements(s batchPoint, capacity, unplaced room, i int, order []choice) bool {
	g := b.batch[i]
	hasPlan := false
	for d := range b.r.domains {
		// Finishing the gang in d opens it for this plan. Finishing any
		// other gang can only add a competitor, and can wait until later.
		blocked := s.forming &^ (1 << d)
		left, ok := b.earliest(s.left, capacity, unplaced, g, d, blocked, s.forgotten&(1<<i) == 0)
		if !ok {
			continue
		}
		hasPlan = true
		next := s
		next.where[i], next.left, next.forming = d+1, left, blocked
		next.forgotten &^= 1 << i
		if g.width > 1 {
			next.forming |= 1 << d
		}
		b.walk(next, append(order, choice{i, d, left}))
	}
	return hasPlan
}

func (b *batchSearch) recordEnd(where arrangement, order []choice) {
	waits := false
	for i := range b.batch {
		waits = waits || where[i] == 0
	}
	if !b.ends[where] {
		b.ends[where] = true
		b.result.total++
		if waits {
			b.result.stranded++
			b.result.rollStranded++
		}
	}
	if !waits {
		return
	}
	// Every old pod leaves and every replacement arrives. Each placed pod
	// takes one more turn at the gate, including the first member's plan.
	length := len(b.batch)
	for _, g := range b.batch {
		length += int(g.width)
	}
	for _, c := range order {
		if c.domain < 0 {
			length++
		} else {
			length += int(b.batch[c.id].width)
		}
	}
	if b.result.shortest == nil || length < len(b.result.shortest) {
		b.result.shortest = b.events(order)
		b.result.shortestRoll = b.result.shortest
	}
}

// Give early departures to the gang that first attempts to plan in that domain.
// Every old member must have left by its first attempt, even if the plan fails.
func (b *batchSearch) events(order []choice) []event {
	var ids []int
	var assigned [6]bool
	for _, c := range order {
		if !assigned[c.id] {
			ids = append(ids, c.id)
		}
		assigned[c.id] = true
	}
	attempted := len(ids)
	for i := range b.batch {
		if !assigned[i] {
			ids = append(ids, i)
		}
	}
	_, left := b.capacity(arrangement{})
	var releases [6]int8
	var events []event
	releaseUntil := func(next room) {
		for _, id := range ids {
			g := b.batch[id]
			n := min(left[g.old]-next[g.old], g.width-releases[id])
			for range n {
				events = append(events, event{releasePod, id, g.old})
			}
			left[g.old] -= n
			releases[id] += n
		}
	}
	active := [3]int{-1, -1, -1}
	var arrived [6]bool
	finish := func(d int8) {
		if id := active[d]; id >= 0 {
			for range b.batch[id].width - 1 {
				events = append(events, event{enterGate, id, d})
			}
			active[d] = -1
		}
	}
	for _, c := range order {
		releaseUntil(c.left)
		old := b.batch[c.id].old
		if !arrived[c.id] {
			events = append(events, event{arrive, c.id, old})
			arrived[c.id] = true
		}
		if c.domain < 0 {
			events = append(events, event{refusePlan, c.id, old})
			continue
		}
		finish(c.domain)
		events = append(events, event{plan, c.id, c.domain})
		active[c.domain] = c.id
	}
	for d := range b.r.domains {
		finish(d)
	}
	releaseUntil(room{})
	for _, id := range ids[attempted:] {
		events = append(events, event{arrive, id, b.batch[id].old})
	}
	return events
}

func (r roll) searchBatch(onEnd func(arrangement)) endStates {
	b := batchSearch{r: r, batch: r.batches[0], seen: make(map[arrangement][]prefix), ends: make(map[arrangement]bool)}
	capacity, left := b.capacity(arrangement{})
	if !b.canChangeDomain(capacity, left) {
		if onEnd != nil {
			var original arrangement
			for i, g := range b.batch {
				original[i] = g.old + 1
			}
			onEnd(original)
		}
		return endStates{total: 1}
	}
	b.walk(batchPoint{prefix: prefix{left: left}}, make([]choice, 0, 2*len(b.batch)))
	if onEnd != nil {
		for end := range b.ends {
			onEnd(end)
		}
	}
	return b.result
}

// Before the first move, each gang can reclaim its own freed nodes. A whole-domain
// reservation can divert it only if another gang could be forming in that domain.
func (b *batchSearch) canChangeDomain(capacity, left room) bool {
	if b.r.policy.requireOld {
		return false
	}
	for i, g := range b.batch {
		afterRelease := left
		afterRelease[g.old] -= g.width
		var forming uint8
		for j, other := range b.batch {
			if i != j && other.width > 1 {
				forming |= 1 << other.old
			}
		}
		for d := range b.r.domains {
			if d == g.old {
				continue
			}
			if _, ok := b.earliest(afterRelease, capacity, left, g, d, forming&^(1<<d), true); ok {
				return true
			}
		}
	}
	return false
}

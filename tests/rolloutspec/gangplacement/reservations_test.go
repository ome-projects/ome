package gangplacement

func (s state) gateDomain(id int) int8 {
	if id == outside {
		return placed(0) - s.newGang
	}
	return placed(0) - s.members[id]
}

// Free room excludes each gang's claimed nodes. The scheduler snapshot still
// sees vacant nodes where the members listed in toGate will enter.
func (s state) reservations() (forming uint8, owners [3]uint8, promised room) {
	for slot, left := range s.toGate {
		if left == 0 {
			continue
		}
		d := s.gateDomain(slot - 1)
		forming |= 1 << d
		if s.missingPlace == int8(slot+1) {
			left--
		}
		if left > 0 {
			owners[d] |= 1 << slot
			promised[d] += left
		}
	}
	return forming, owners, promised
}

func (s *state) requeue(id int) {
	for slot, owners := range s.waitFor {
		if owners&(1<<(id+1)) != 0 {
			s.waitFor[slot] = 0
		}
	}
}

func (r roll) remembers(s state, id int) bool {
	return id != outside && s.restartBatch != s.batch+1 && s.forgotten&(1<<(id+1)) == 0
}

func withoutForming(free room, blocked uint8) room {
	for d := range free {
		if blocked&(1<<d) != 0 {
			free[d] = 0
		}
	}
	return free
}

// A returning gang can look past a reservation in its old domain when its
// whole membership fits beside the claimed nodes.
func (p policy) excludedDomains(blocked uint8, free room, g gang, remembered bool) uint8 {
	if p.namedNodes && remembered && g.old >= 0 && free[g.old] >= g.width {
		return blocked &^ (1 << g.old)
	}
	return blocked
}

func (r roll) destination(s state, id int, g gang) (domain int8, waitFor uint8) {
	free := r.available(s, id)
	forming, owners, promised := s.reservations()
	remembered := r.remembers(s, id)
	if r.policy.namedNodes && remembered && free[g.old] < g.width && free[g.old]+promised[g.old] >= g.width {
		return -1, owners[g.old]
	}
	blocked := r.policy.excludedDomains(forming, free, g, remembered)
	return r.policy.choose(withoutForming(free, blocked), r.domains, g, remembered), 0
}

func (r roll) firstMember(s state, id int, g gang, emit visit) {
	d, owners := r.destination(s, id, g)
	if owners != 0 {
		if owners == s.waitFor[id+1] {
			return
		}
		s.waitFor[id+1] = owners
		emit(s, event{waitForNodes, id, g.old})
		return
	}
	// A sibling or a pod deletion can give the gang a turn before its recorded owners finish.
	s.waitFor[id+1] = 0
	if d < 0 {
		if r.policy.canForget() && r.remembers(s, id) {
			s.forgotten |= 1 << (id + 1)
			emit(s, event{refusePlan, id, g.old})
		}
		return
	}
	s.free[d] -= g.width
	s.setStatus(id, placed(d))
	s.toGate[id+1] = g.width - 1
	s.spentHolds &^= 1 << (id + 1)
	s.forgotten &^= 1 << (id + 1)
	if int(s.lostOwner) == id+1 {
		s.lostOwner = 0
	}
	emit(s, event{plan, id, d})
}

// All members wait together until the last arrives. An interrupted gang
// returns all its places and can send its first member through the queue again.
func (r roll) cancelPlan(s state, id int) state {
	width := r.newWidth
	if id != outside {
		width = r.batches[s.batch][id].width
		if r.policy.canForget() && s.restartBatch != s.batch+1 {
			s.forgotten |= 1 << (id + 1)
		}
		if r.holds(s) {
			s.spentHolds |= 1 << (id + 1)
		}
	}
	if s.missingPlace == int8(id+2) {
		width--
		s.missingPlace = 0
	}
	s.free[s.gateDomain(id)] += width
	s.toGate[id+1] = 0
	s.setStatus(id, waiting)
	s.requeue(id)
	return s
}

func (p policy) canForget() bool {
	return p.prefer && !p.hold && !p.requireOld
}

// A missing node can keep the remaining members outside the gate. Another
// departure can make room before the waiting members reach their timeout.
func (r roll) admitMember(s state, id int, emit visit) {
	d := s.gateDomain(id)
	if s.missingPlace == int8(id+2) {
		emit(r.cancelPlan(s, id), event{endWait, id, d})
		if r.available(s, id)[d] < 1 {
			return
		}
		s.free[d]--
		s.missingPlace = 0
	}
	s.toGate[id+1]--
	if s.toGate[id+1] == 0 {
		s.requeue(id)
	}
	emit(s, event{enterGate, id, d})
}

package gangplacement

import "testing"

func (r roll) offers(s state, want event) bool {
	found := false
	check := func(_ state, got event) { found = found || got == want }
	r.steps(s, check)
	r.changes(s, check)
	return found
}

func TestReleasedNodesBelongToTheGangThatOccupiedThem(t *testing.T) {
	r := roll{domains: 2, policy: policies[4], events: loss,
		batches: [][]gang{{{"N1", 2, 0}, {"N2", 2, 0}}}}
	s := r.open(state{}, 0)
	for id := range 2 {
		if r.offers(s, event{arrive, id, 0}) {
			t.Fatal("a replacement arrived while both old pods still occupied nodes")
		}
		s = r.follow(t, s, event{releasePod, id, 0})
		if r.offers(s, event{arrive, id, 0}) {
			t.Fatal("a replacement arrived with one old pod still present")
		}
		s = r.follow(t, s, event{releasePod, id, 0})
		s = r.follow(t, s, event{arrive, id, 0})
	}
	for owner := range 2 {
		after := r.follow(t, s, event{lose, owner, 0})
		if r.offers(after, event{plan, owner, 0}) || !r.offers(after, event{plan, 1 - owner, 0}) {
			t.Fatalf("losing a node held for gang %d did not leave both nodes for the other gang", owner+1)
		}
		after = r.follow(t, after, event{plan, 1 - owner, 0})
		if after.free != (room{1, 0, 0}) || r.offers(after, event{plan, 1 - owner, 0}) {
			t.Fatalf("one replacement took its nodes twice: %+v", after)
		}
	}
}

func TestRemovingAPodOnALostNodeCreatesNoRoom(t *testing.T) {
	r := roll{domains: 2, policy: policies[4], events: loss | restart, batches: [][]gang{{{"W1", 2, 0}}}}
	s := r.open(state{}, 0)
	s = r.follow(t, s, event{loseOccupied, 0, 0})
	if r.offers(s, event{loseOccupied, 0, 0}) || r.offers(s, event{arrive, 0, 0}) {
		t.Fatal("one node loss allowed a second loss or created the replacement early")
	}
	s = r.follow(t, s, event{releasePod, 0, 0})
	s = r.follow(t, s, event{kind: forget})
	if r.offers(s, event{kind: forget}) || r.offers(s, event{releasePod, 0, 0}) {
		t.Fatal("the scheduler restarted twice or offered the lost node")
	}
	s = r.follow(t, s, event{removeOnLostNode, 0, 0})
	s = r.follow(t, s, event{arrive, 0, 0})
	if s.free != (room{1, 0, 0}) || r.offers(s, event{plan, 0, 0}) {
		t.Fatalf("the last pod occupied an unavailable node: %+v", s)
	}
}

func TestTheNextBatchUsesTheRoomLeftByTheFirst(t *testing.T) {
	r := roll{domains: 2, spare: room{2, 0}, policy: policies[0],
		batches: [][]gang{{{"N1", 2, 1}}, {{"W1", 4, 0}}}}
	s := r.open(state{free: r.spare}, 0)
	for _, e := range []event{{releasePod, 0, 1}, {releasePod, 0, 1}, {arrive, 0, 1}} {
		s = r.follow(t, s, e)
	}
	if r.offers(s, event{kind: nextBatch}) {
		t.Fatal("the next batch opened with a replacement still waiting")
	}
	s = r.follow(t, s, event{plan, 0, 0})
	if r.offers(s, event{kind: nextBatch}) {
		t.Fatal("the next batch opened while one member still had to enter the gate")
	}
	s = r.follow(t, s, event{enterGate, 0, 0})
	s = r.follow(t, s, event{kind: nextBatch})
	if s.free != (room{0, 2, 0}) || s.members[0] != 4 {
		t.Fatalf("the next batch lost the earlier placement or started with the wrong pods: %+v", s)
	}
}

func TestEndingsDistinguishTheGangsPlacedInEarlierBatches(t *testing.T) {
	r := roll{domains: 2, policy: policies[0], batches: [][]gang{
		{{"N1", 1, 0}, {"N2", 1, 1}},
		{{"N3", 1, 0}, {"W1", 2, 1}},
	}}
	grouped, individual := r.searchRoll(), r.search(nil)
	if grouped.total <= 1 || grouped.total != individual.total || grouped.stranded != individual.stranded ||
		len(grouped.shortest) != len(individual.shortest) {
		t.Fatalf("counting completed batches separately gave %+v, keeping each earlier placement gave %+v", grouped, individual)
	}
}

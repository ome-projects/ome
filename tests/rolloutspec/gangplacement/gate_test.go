package gangplacement

import "testing"

func TestReturningPairsCanSplitTheFourFreeNodes(t *testing.T) {
	r := roll{domains: 3, policy: wholeDomain, batches: [][]gang{{
		{"N1", 2, 1}, {"N2", 2, 1}, {"W1", 4, 0},
	}}}
	found := false
	r.search(func(s state, _ []event) {
		if s.members[0] == placed(1) && s.members[1] == placed(0) && s.members[2] == waiting && s.free == (room{2, 2, 0}) {
			found = true
		}
	})
	if !found {
		t.Fatal("no order left the gang of four waiting with two free nodes in A and two in B")
	}
}

func TestOneFormingPairCanLeaveRoomForAnother(t *testing.T) {
	for _, tc := range []struct {
		policy policy
		second int8
	}{{wholeDomain, 0}, {memberNodes, 1}} {
		r := roll{domains: 3, policy: tc.policy, batches: [][]gang{{
			{"N1", 2, 1}, {"N2", 2, 1}, {"W1", 4, 0},
		}}}
		s := r.open(state{}, 0)
		for _, e := range []event{
			{releasePod, 2, 0}, {releasePod, 2, 0},
			{releasePod, 0, 1}, {releasePod, 0, 1}, {arrive, 0, 1},
			{releasePod, 1, 1}, {releasePod, 1, 1}, {arrive, 1, 1},
			{plan, 0, 1}, {plan, 1, tc.second},
		} {
			s = r.follow(t, s, e)
		}
		if s.toGate[1] != 1 || s.toGate[2] != 1 {
			t.Fatalf("%s: both leaders must still be waiting for their workers", tc.policy.name)
		}
		for _, e := range []event{
			{enterGate, 1, tc.second}, {enterGate, 0, 1},
			{releasePod, 2, 0}, {releasePod, 2, 0}, {arrive, 2, 0},
		} {
			s = r.follow(t, s, e)
		}
		if tc.policy == wholeDomain {
			if s.free != (room{2, 2, 0}) || r.offers(s, event{plan, 2, 0}) {
				t.Fatalf("the split pairs of nodes admitted a gang of four: %+v", s)
			}
			continue
		}
		if s.free != (room{4, 0, 0}) {
			t.Fatalf("the shared domain left %v nodes free, want four in A", s.free)
		}
		s = r.follow(t, s, event{plan, 2, 0})
		for range 3 {
			s = r.follow(t, s, event{enterGate, 2, 0})
		}
		if !r.settled(s) || s.free != (room{}) {
			t.Fatal("all eight returning pods must bind on distinct nodes")
		}
	}
}

func TestCompletingAnotherGangKeepsTheWaitForReservedNodes(t *testing.T) {
	r := roll{domains: 3, policy: memberNodes, newWidth: 3, events: newcomer, spare: room{1, 2, 0},
		batches: [][]gang{{{"N1", 2, 0}, {"N2", 2, 2}}}}
	s := r.open(state{free: r.spare}, 0)
	for _, e := range []event{
		{releasePod, 0, 0}, {releasePod, 0, 0}, {arrive, 0, 0},
		{arrive, outside, -1}, {plan, outside, 0}, {waitForNodes, 0, 0},
		{releasePod, 1, 2}, {releasePod, 1, 2}, {arrive, 1, 2}, {plan, 1, 2},
		{enterGate, 1, 2},
	} {
		s = r.follow(t, s, e)
	}
	if s.waitFor[1] != 1 || r.offers(s, event{plan, 0, 1}) || r.offers(s, event{waitForNodes, 0, 0}) {
		t.Fatal("the other domain finished while the pair still needs the newcomer's reserved nodes")
	}
	s = r.follow(t, s, event{enterGate, outside, 0})
	if s.waitFor[1] != 1 || r.offers(s, event{waitForNodes, 0, 0}) {
		t.Fatal("the pair must keep its single retry request while the newcomer still reserves one node")
	}
	s = r.follow(t, s, event{enterGate, outside, 0})
	if s.waitFor[1] != 0 {
		t.Fatal("the last member took its node and left the returning pair registered for a retry")
	}
	s = r.follow(t, s, event{plan, 0, 1})
	if s.waitFor[1] != 0 || r.offers(s, event{plan, 0, 1}) {
		t.Fatal("the pair made a second plan while its first member was at the gate")
	}
}

func TestReturningPairCanRetryBeforeTheLastReservedNodeFills(t *testing.T) {
	r := roll{domains: 2, policy: memberNodes, newWidth: 3, events: newcomer, spare: room{1, 2},
		batches: [][]gang{{{"N1", 2, 0}, {"N2", 2, 1}}}}
	s := r.open(state{free: r.spare}, 0)
	for _, e := range []event{
		{releasePod, 0, 0}, {releasePod, 0, 0}, {arrive, 0, 0},
		{arrive, outside, -1}, {plan, outside, 0}, {waitForNodes, 0, 0},
		{enterGate, outside, 0}, {releasePod, 1, 1}, {plan, 0, 1}, {enterGate, 0, 1},
	} {
		s = r.follow(t, s, e)
	}
	if s.toGate[0] != 1 || s.waitFor[1] != 0 || s.members[0] != placed(1) {
		t.Fatalf("the pair must bind in B while the newcomer still reserves one node in A: %+v", s)
	}
}

func TestARefusedPlanCanLoseTheRememberedDomain(t *testing.T) {
	r := roll{domains: 2, policy: wholeDomain, batches: [][]gang{{
		{"N1", 2, 1}, {"N2", 2, 1}, {"W1", 4, 0},
	}}}
	s := r.open(state{}, 0)
	for _, e := range []event{
		{releasePod, 0, 1}, {releasePod, 0, 1}, {arrive, 0, 1}, {plan, 0, 1},
		{releasePod, 1, 1}, {releasePod, 1, 1}, {arrive, 1, 1},
	} {
		s = r.follow(t, s, e)
	}
	for _, refused := range []bool{false, true} {
		next := s
		want := int8(1)
		if refused {
			next = r.follow(t, next, event{refusePlan, 1, 1})
			want = 0
		}
		for _, e := range []event{{enterGate, 0, 1}, {releasePod, 2, 0}, {releasePod, 2, 0}} {
			next = r.follow(t, next, e)
		}
		if !r.offers(next, event{plan, 1, want}) || r.offers(next, event{plan, 1, 1 - want}) {
			t.Fatalf("with two nodes free in each domain and an earlier refusal of %t, want domain %d", refused, want)
		}
	}
}

func TestInterruptingAFormingGangReturnsItsUnboundNodes(t *testing.T) {
	r := roll{domains: 2, policy: memberNodes, events: restart | loss, batches: [][]gang{{{"W1", 3, 1}}}}
	s := r.open(state{}, 0)
	for _, e := range []event{
		{releasePod, 0, 1}, {releasePod, 0, 1}, {releasePod, 0, 1}, {arrive, 0, 1}, {plan, 0, 1}, {enterGate, 0, 1},
	} {
		s = r.follow(t, s, e)
	}
	afterLoss := r.follow(t, s, event{loseForming, 0, 1})
	if afterLoss.free != (room{}) || afterLoss.toGate[1] != 1 || r.offers(afterLoss, event{enterGate, 0, 1}) {
		t.Fatalf("two members must still wait at the gate after the third loses its place: %+v", afterLoss)
	}
	for _, e := range []event{{endWait, 0, 1}, {kind: forget}} {
		ended := r.follow(t, afterLoss, e)
		if ended.free != (room{0, 2}) || ended.toGate[1] != 0 || r.offers(ended, event{plan, 0, 1}) {
			t.Fatalf("ending the wait after one loss must return two surviving places: %+v", ended)
		}
	}
	afterRestart := r.follow(t, s, event{kind: forget})
	if afterRestart.free != (room{0, 3}) || afterRestart.toGate[1] != 0 || !r.offers(afterRestart, event{plan, 0, 1}) {
		t.Fatalf("a restart must return all three unbound places: %+v", afterRestart)
	}
}

func TestAnotherDepartureCanGiveAWaitingMemberItsMissingPlace(t *testing.T) {
	r := roll{domains: 2, policy: wholeDomain, events: loss,
		batches: [][]gang{{{"W1", 3, 1}, {"N1", 2, 1}}}}
	s := r.open(state{}, 0)
	for _, e := range []event{
		{releasePod, 0, 1}, {releasePod, 0, 1}, {releasePod, 0, 1}, {arrive, 0, 1},
		{plan, 0, 1}, {enterGate, 0, 1}, {loseForming, 0, 1}, {releasePod, 1, 1}, {enterGate, 0, 1},
	} {
		s = r.follow(t, s, e)
	}
	if s.free != (room{}) || s.toGate[1] != 0 || s.members[0] != placed(1) {
		t.Fatalf("all three members must bind in B after the other gang frees one node: %+v", s)
	}
}

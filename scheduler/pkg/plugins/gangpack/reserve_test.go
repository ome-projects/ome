package gangpack

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

func TestReserve_PodWithoutGangState_Succeeds(t *testing.T) {
	g := &GangPack{}
	if s := g.Reserve(context.Background(), nil, &v1.Pod{}, "n1"); !s.IsSuccess() {
		t.Fatalf("Reserve = %v, want Success", s)
	}
}

// TestReserve_EachMemberLands_DrainsOneSlotUntilDomainFrees: reserving a gang member (it just got a real node)
// drains one whole node from its domain reservation, so the capacity another gang
// sees frees up in step — the switch from reserved to placed.
func TestReserve_EachMemberLands_DrainsOneSlotUntilDomainFrees(t *testing.T) {
	g := &GangPack{
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 2, topo: "clique"}},
	}
	// PreFilter would have assigned pf into domain d over 2 free nodes, reserving 2.
	choose(g.assignments, "team/pf", topology.FreeByDomain{"d": 2}, 2)
	_, token, _, _ := g.assignments.GetOwned("team/pf")
	// A second gang can't fit: d is fully reserved (2 raw - 2 reserved = 0).
	if _, ok := choose(g.assignments, "team/other", topology.FreeByDomain{"d": 2}, 1); ok {
		t.Fatal("precondition: d should be fully reserved before Reserve")
	}

	state := newCycleState()
	writeAssignment(state, "d", gangInfo{key: "team/pf", minMember: 2, topologyKey: "clique", timeout: time.Minute}, token)
	// One pf member lands: its heterogeneous claim still owns the domain.
	if s := g.Reserve(context.Background(), state, gangPod("team", "pf"), "node1"); !s.IsSuccess() {
		t.Fatalf("Reserve = %v, want Success", s)
	}
	if _, ok := choose(g.assignments, "team/other", topology.FreeByDomain{"d": 2}, 1); ok {
		t.Fatal("another gang must remain blocked while any reservation is outstanding")
	}
	if s := g.Reserve(context.Background(), state, gangPod("team", "pf"), "node2"); !s.IsSuccess() {
		t.Fatalf("second Reserve = %v, want Success", s)
	}
	if d, ok := choose(g.assignments, "team/other", topology.FreeByDomain{"d": 2}, 1); !ok || d != "d" {
		t.Fatalf("after reservation drains, other Choose = %q,%v want d,true", d, ok)
	}
}

// TestUnreserve_OneMember_ReleasesAssignmentAndRejectsOwnWaitingSiblings: unreserving one member releases the domain assignment and
// rejects the siblings still waiting at the gate (but not pods of other gangs).
func TestUnreserve_OneMember_ReleasesAssignmentAndRejectsOwnWaitingSiblings(t *testing.T) {
	sibling := &fakeWaitingPod{pod: gangPod("team", "pf")}
	other := &fakeWaitingPod{pod: gangPod("team", "decode")}
	h := &fakeHandle{waiting: []framework.WaitingPod{sibling, other}}
	g := &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 3, topo: "clique"}},
	}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "d1", 0, nil)
	_, token, _, _ := g.assignments.GetOwned("team/pf")
	g.rememberAttempt(sibling.pod, token)
	state := newCycleState()
	writeAssignment(state, "d1", gangInfo{key: "team/pf", topologyKey: "clique"}, token)

	g.Unreserve(context.Background(), state, gangPod("team", "pf"), "node1")

	if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
		t.Fatal("assignment should be released so the retry re-plans")
	}
	if !sibling.rejected {
		t.Fatal("waiting sibling of the same gang should be rejected")
	}
	if other.rejected {
		t.Fatal("a pod of a different gang must not be rejected")
	}
}

// TestUnreserve_PodWithoutGangLabel_RejectsNobody: a pod with no pod-group label is not a gang member,
// so Unreserve does nothing.
func TestUnreserve_PodWithoutGangLabel_RejectsNobody(t *testing.T) {
	victim := &fakeWaitingPod{pod: gangPod("team", "pf")}
	h := &fakeHandle{waiting: []framework.WaitingPod{victim}}
	g := &GangPack{handle: h, assignments: placement.New(), pgReader: fakeReader{}}

	g.Unreserve(context.Background(), nil, gangPod("team", ""), "node1") // no label

	if victim.rejected {
		t.Fatal("non-gang Unreserve must not reject anyone")
	}
}

// TestUnreserve_PodGroupDeleted_StillReleasesAssignment: if the PodGroup was deleted mid-flight
// (the reader can no longer resolve it), Unreserve must STILL release the assignment and
// reservation — the key comes from the pod's own label, not a PodGroup lookup —
// so nothing leaks.
func TestUnreserve_PodGroupDeleted_StillReleasesAssignment(t *testing.T) {
	g := &GangPack{
		handle:      &fakeHandle{},
		assignments: placement.New(),
		pgReader:    fakeReader{}, // empty: the PodGroup is gone
	}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "d1", 0, nil) // assigned before the PodGroup vanished
	_, token, _, _ := g.assignments.GetOwned("team/pf")
	state := newCycleState()
	writeAssignment(state, "d1", gangInfo{key: "team/pf", topologyKey: "clique"}, token)

	g.Unreserve(context.Background(), state, gangPod("team", "pf"), "node1")

	if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
		t.Fatal("assignment must be released even though the PodGroup is gone (else it leaks)")
	}
}

func TestUnreserve_FromOlderAttempt_LeavesRetryAssignmentAndWaiter(t *testing.T) {
	assignments := placement.New()
	_, oldToken, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"a1"}}, 1)
	if !ok || !assignments.Release("team/pf", oldToken, nil) {
		t.Fatal("failed to establish and release old attempt")
	}
	_, newToken, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"b": 1}, map[string][]string{"b": {"b1"}}, 1)
	if !ok {
		t.Fatal("failed to establish retry")
	}
	retryWaiter := &fakeWaitingPod{pod: gangPod("team", "pf")}
	h := &fakeHandle{waiting: []framework.WaitingPod{retryWaiter}}
	g := &GangPack{handle: h, assignments: assignments}
	g.rememberAttempt(retryWaiter.pod, newToken)
	oldState := newCycleState()
	writeAssignment(oldState, "a", gangInfo{key: "team/pf", topologyKey: testKey}, oldToken)

	g.Unreserve(context.Background(), oldState, gangPod("team", "pf"), "a1")

	if domain, _, _, assigned := assignments.GetOwned("team/pf"); !assigned || domain.Name != "b" {
		t.Fatalf("retry assignment = %+v,%v, want b,true", domain, assigned)
	}
	if retryWaiter.rejected {
		t.Fatal("stale Unreserve rejected a waiter owned by the retry")
	}
}

func TestReserve_ReservationDrains_ActivatesStandalonePodItBlocked(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"a1"}}, 1)
	if !ok {
		t.Fatal("failed to reserve domain")
	}
	h := &fakeHandle{}
	g := &GangPack{handle: h, assignments: assignments}
	standalone := gpuPod("4")
	standalone.Namespace, standalone.Name = "team", "standalone"
	standalone.UID = "standalone-uid"
	if status := g.Filter(context.Background(), newCycleState(), standalone,
		nodeInfo(gpuNode("a1", "a", "4"))); status.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("Filter = %v, want reservation rejection", status)
	}
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", topologyKey: testKey}, token)
	g.Reserve(context.Background(), state, gangPod("team", "pf"), "a1")
	if h.activated[string(standalone.UID)] != standalone {
		t.Fatalf("activated = %v, want blocked standalone pod", h.activated)
	}
}

func TestPostBind_MemberBound_ClearsAttemptKeepsAssignment(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 2}, map[string][]string{"a": {"a1", "a2"}}, 2)
	if !ok {
		t.Fatal("failed to establish gang assignment")
	}
	pod := gangPod("team", "pf")
	pod.Name, pod.UID = "member-0", "member-0-uid"
	g := &GangPack{assignments: assignments}
	g.rememberAttempt(pod, token)
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", topologyKey: testKey}, token)

	g.PostBind(context.Background(), state, pod, "a1")

	if domain, currentToken, _, assigned := assignments.GetOwned("team/pf"); !assigned || domain.Name != "a" || currentToken != token {
		t.Fatalf("PostBind changed gang assignment: domain=%+v token=%d assigned=%v", domain, currentToken, assigned)
	}
	if got := g.attemptFor(pod); got != 0 {
		t.Fatalf("PostBind left pod attempt token %d", got)
	}
}

func TestBindingPodsFollowTheirCurrentAttempt(t *testing.T) {
	g := &GangPack{}
	first, second := fleetPod(0, 0), fleetPod(0, 1)
	g.rememberAttempt(first, 1)
	g.rememberAttempt(second, 1)
	g.rememberAttempt(first, 1)
	g.rememberAttempt(first, 2)
	g.forgetAttempt(first, 1)
	if g.bindingPods[1] != 1 || g.bindingPods[2] != 1 {
		t.Fatalf("each attempt has one pod still binding, got %v", g.bindingPods)
	}
	g.forgetAttempt(second, 1)
	g.forgetAttempt(first, 2)
	if len(g.bindingPods) != 0 {
		t.Fatalf("both pods finished binding, kept %v", g.bindingPods)
	}
}

func TestSharedNodeReleaseRetriesOnlyTheGangThatStillWaits(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		notify, replace, requestAgain bool
	}{
		{"the gang released its nodes", true, false, false},
		{"a new reservation has the same gang name", true, true, false},
		{"the peer releases before the first gang finishes its release", false, false, false},
		{"the same pod waits again under the new reservation", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, leader, state := leaderWithBusyPorts(t, false)
			enableSharedNodePortFilter(t, f, state, leader)
			f.g.PostFilter(t.Context(), state, leader, nil)
			a := readAssignment(state)
			until, _, _ := f.g.assignments.HeldUntil(a.gang.key)
			if tc.notify {
				releasePortTestGroup(t, f, a.gang.key)
				if _, waiting := f.g.waitingForNodes[podAttemptKey(leader)]; waiting {
					t.Error("the scheduler kept the leader on the shared node's waiting list after its reservation ended")
				}
			} else if !f.g.assignments.Release(a.gang.key, a.commitment, nil) {
				t.Fatal("the leader must still own its reservation while it waits for the shared node")
			}
			if tc.replace {
				nodes := sets.List(a.candidates)
				if _, ok := f.g.assignments.Hold(a.gang.placementGang(), a.domain, a.gang.minMember, nodes, until); !ok {
					t.Fatal("the gang could not reserve its four nodes again")
				}
			}
			if tc.requestAgain {
				registerLeaderForSharedPort(t, f, leader)
				f.g.activateReservationBlocked(a.commitment)
			}
			if f.h.activated[podAttemptKey(leader)] != nil {
				t.Fatal("the scheduler retried the leader while its peer still held the shared node")
			}
			releasePortTestGroup(t, f, "team/second")
			if got := f.h.activated[podAttemptKey(leader)] == leader; got != tc.requestAgain {
				t.Fatalf("the peer's release retried the leader=%t, want %t", got, tc.requestAgain)
			}
		})
	}
}

func registerLeaderForSharedPort(t *testing.T, f *preemptionFixture, leader *v1.Pod) {
	t.Helper()
	state := newCycleState()
	enableSharedNodePortFilter(t, f, state, leader)
	if _, st := f.g.PreFilter(t.Context(), state, leader, f.nodes); !st.IsSuccess() {
		t.Fatalf("the leader must be able to try its original nodes again, got %v", st)
	}
	f.g.PostFilter(t.Context(), state, leader, nil)
	if f.h.activated[podAttemptKey(leader)] != nil {
		t.Fatal("the leader must wait until the peer releases the shared node")
	}
}

// Pods waiting for a reservation can retry when its holder uses or releases it.

// twoGangsOneDomain wires two 2-member gangs against a single domain of two
// nodes, each node roomy enough for one member of each gang. Whichever gang
// plans first holds the whole domain until its reservation drains or unwinds.
func twoGangsOneDomain() (g *GangPack, h *fakeHandle, nodes []framework.NodeInfo, first, second [2]*v1.Pod) {
	first = [2]*v1.Pod{gangMember("first", "first-0", "4"), gangMember("first", "first-1", "4")}
	second = [2]*v1.Pod{gangMember("second", "second-0", "4"), gangMember("second", "second-1", "4")}
	h = &fakeHandle{}
	g = &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader: fakeReader{
			"team/first":  {min: 2, topo: testKey, to: time.Minute},
			"team/second": {min: 2, topo: testKey, to: time.Minute},
		},
		podLister: fakeGangPodLister{pods: []*v1.Pod{first[0], first[1], second[0], second[1]}},
	}
	nodes = []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "8")), nodeInfo(gpuNode("a2", "a", "8"))}
	return g, h, nodes, first, second
}

// rejectForReservedDomain runs PreFilter for every member and requires each to
// be held because the domain that has room for it is reserved.
func rejectForReservedDomain(t *testing.T, g *GangPack, nodes []framework.NodeInfo, members [2]*v1.Pod) {
	t.Helper()
	for _, member := range members {
		_, st := g.PreFilter(context.Background(), newCycleState(), member, nodes)
		if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "no domain has room") {
			t.Fatalf("%s PreFilter = %v, want Unschedulable for lack of room", member.Name, st)
		}
	}
}

// TestReserve_ReservationDrains_ActivatesGangHeldOutOfThatDomain: a gang whose only
// fitting domain is held by another gang's outstanding reservation is left unschedulable by
// PreFilter. No cluster event follows the holder's last member landing, so the
// plugin itself must wake the held members when the reservation drains; their
// retry then plans into the domain.
func TestReserve_ReservationDrains_ActivatesGangHeldOutOfThatDomain(t *testing.T) {
	ctx := context.Background()
	g, h, nodes, first, second := twoGangsOneDomain()

	// The first gang's leader takes the domain and reserves both member slots.
	leaderState := newCycleState()
	if _, st := g.PreFilter(ctx, leaderState, first[0], nodes); !st.IsSuccess() {
		t.Fatalf("first gang leader PreFilter = %v, want Success", st)
	}

	// The second gang finds room in the snapshot, but every domain with room is
	// reserved: both members are held.
	reservedBefore := counterValue(t, gangAssignmentTotal.WithLabelValues("reserved"))
	noFitBefore := counterValue(t, gangAssignmentTotal.WithLabelValues("no_fit"))
	rejectForReservedDomain(t, g, nodes, second)
	if h.activateCalls != 0 {
		t.Fatalf("activate calls while the domain is reserved = %d, want 0", h.activateCalls)
	}

	// The leader lands: one slot stays reserved, so the held gang stays held.
	if st := g.Reserve(ctx, leaderState, first[0], "a1"); !st.IsSuccess() {
		t.Fatalf("first gang leader Reserve = %v, want Success", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls with a slot still reserved = %d, want 0", h.activateCalls)
	}

	// The worker lands and drains the reservation: exactly the held members
	// are woken, in one activation.
	assumed := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "8"), first[0]), nodeInfo(gpuNode("a2", "a", "8"))}
	workerState := newCycleState()
	if _, st := g.PreFilter(ctx, workerState, first[1], assumed); !st.IsSuccess() {
		t.Fatalf("first gang worker PreFilter = %v, want Success", st)
	}
	activationsBefore := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerReservationReleased))
	if st := g.Reserve(ctx, workerState, first[1], "a2"); !st.IsSuccess() {
		t.Fatalf("first gang worker Reserve = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after the reservation drained = %d, want 1", h.activateCalls)
	}
	for _, member := range second {
		if h.activated[string(member.UID)] != member {
			t.Fatalf("activated = %v, want %s included", h.activated, member.Name)
		}
	}
	if len(h.activated) != len(second) {
		t.Fatalf("activated = %v, want only the held members", h.activated)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerReservationReleased)) - activationsBefore; d != 1 {
		t.Fatalf("reservation_released activation counter delta = %v, want 1", d)
	}
	// The rejections were accounted as reserved, not as a capacity no-fit.
	if d := counterValue(t, gangAssignmentTotal.WithLabelValues("reserved")) - reservedBefore; d != 2 {
		t.Fatalf("reserved assignment counter delta = %v, want 2", d)
	}
	if d := counterValue(t, gangAssignmentTotal.WithLabelValues("no_fit")) - noFitBefore; d != 0 {
		t.Fatalf("no_fit assignment counter delta = %v, want 0 for a reserved domain", d)
	}

	// The retry plans into the domain: the first gang's members are ordinary
	// occupancy now, and the nodes still have room for the second gang.
	afterDrain := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "8"), first[0]), nodeInfo(gpuNode("a2", "a", "8"), first[1])}
	state := newCycleState()
	if _, st := g.PreFilter(ctx, state, second[0], afterDrain); !st.IsSuccess() {
		t.Fatalf("second gang PreFilter after the drain = %v, want Success", st)
	}
	if assignment := readAssignment(state); assignment == nil || assignment.domain != "a" {
		t.Fatalf("assignment = %+v, want domain a", assignment)
	}

	// A wake-up is consumed by the activation: a later drain of some other
	// reservation does not activate the same members again.
	if st := g.Reserve(ctx, state, second[0], "a1"); !st.IsSuccess() {
		t.Fatalf("second gang leader Reserve = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after a drain with nobody held = %d, want still 1", h.activateCalls)
	}
}

// TestUnreserve_ReservationReleased_ActivatesGangHeldOutOfThatDomain: the holder never
// completes and its attempt is unwound, so the reservation is released rather
// than drained. The held gang is woken by the release and its retry plans
// into the domain.
func TestUnreserve_ReservationReleased_ActivatesGangHeldOutOfThatDomain(t *testing.T) {
	ctx := context.Background()
	g, h, nodes, first, second := twoGangsOneDomain()

	leaderState := newCycleState()
	if _, st := g.PreFilter(ctx, leaderState, first[0], nodes); !st.IsSuccess() {
		t.Fatalf("first gang leader PreFilter = %v, want Success", st)
	}
	rejectForReservedDomain(t, g, nodes, second)

	g.Unreserve(ctx, leaderState, first[0], "a1")

	if h.activateCalls != 1 {
		t.Fatalf("activate calls after the reservation was released = %d, want 1", h.activateCalls)
	}
	for _, member := range second {
		if h.activated[string(member.UID)] != member {
			t.Fatalf("activated = %v, want %s included", h.activated, member.Name)
		}
	}
	state := newCycleState()
	if _, st := g.PreFilter(ctx, state, second[0], nodes); !st.IsSuccess() {
		t.Fatalf("second gang PreFilter after the release = %v, want Success", st)
	}
	if assignment := readAssignment(state); assignment == nil || assignment.domain != "a" {
		t.Fatalf("assignment = %+v, want domain a", assignment)
	}
}

// TestReserve_UnrelatedReservationDrains_DoesNotActivateCapacityNoFitGang: a gang that fits no domain on
// capacity alone is not waiting on any reservation, so a reservation draining
// elsewhere does not activate it. Capacity changes reach it through the
// registered pod and node events instead.
func TestReserve_UnrelatedReservationDrains_DoesNotActivateCapacityNoFitGang(t *testing.T) {
	ctx := context.Background()
	solo := gangMember("solo", "solo-0", "4")
	pair := [2]*v1.Pod{gangMember("pair", "pair-0", "4"), gangMember("pair", "pair-1", "4")}
	h := &fakeHandle{}
	g := &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader: fakeReader{
			"team/solo": {min: 1, topo: testKey, to: time.Minute},
			"team/pair": {min: 2, topo: testKey, to: time.Minute},
		},
		podLister: fakeGangPodLister{pods: []*v1.Pod{solo, pair[0], pair[1]}},
	}
	// Two single-node domains: the pair can never fit, reservation or not.
	nodes := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "4")), nodeInfo(gpuNode("b1", "b", "4"))}

	soloState := newCycleState()
	if _, st := g.PreFilter(ctx, soloState, solo, nodes); !st.IsSuccess() {
		t.Fatalf("solo PreFilter = %v, want Success", st)
	}
	noFitBefore := counterValue(t, gangAssignmentTotal.WithLabelValues("no_fit"))
	reservedBefore := counterValue(t, gangAssignmentTotal.WithLabelValues("reserved"))
	rejectForReservedDomain(t, g, nodes, pair)
	if d := counterValue(t, gangAssignmentTotal.WithLabelValues("no_fit")) - noFitBefore; d != 2 {
		t.Fatalf("no_fit assignment counter delta = %v, want 2", d)
	}
	if d := counterValue(t, gangAssignmentTotal.WithLabelValues("reserved")) - reservedBefore; d != 0 {
		t.Fatalf("reserved assignment counter delta = %v, want 0 for a capacity no-fit", d)
	}

	if st := g.Reserve(ctx, soloState, solo, "b1"); !st.IsSuccess() {
		t.Fatalf("solo Reserve = %v, want Success", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls after an unrelated reservation drained = %d, want 0", h.activateCalls)
	}
}

package gangpack

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

func TestNominatedNodeLeavesRoomForTheLastMember(t *testing.T) {
	f := newRollFleet(t, []int{3}, []int{3})
	f.replaceGang(fleetGangKey(0), f.removeGang(0))
	only := f.snapshot[1].Node().Name
	f.member(0, 2).Spec.NodeSelector = map[string]string{v1.LabelHostname: only}
	requireMemberCycle(t, f, 0, 0, cycleWaiting)

	pod := f.member(0, 1)
	pod.Status.NominatedNodeName = only
	state := newCycleState()
	result, st := f.plugin.PreFilter(t.Context(), state, pod, f.snapshot)
	if !st.IsSuccess() || result.NodeNames.Len() != 1 || !result.NodeNames.Has(f.snapshot[2].Node().Name) {
		t.Fatalf("the second member needs the third node, got %v, %v", result, st)
	}
	// Kubernetes tries a nominated node through Filter before it tries the candidates from PreFilter.
	if f.plugin.Filter(t.Context(), state, pod, f.entries[only]).IsSuccess() {
		f.infos[only].AddPod(pod)
		f.assumed[pod.UID] = only
		st := f.plugin.Reserve(t.Context(), state, pod, only)
		if st.IsSuccess() {
			t.Fatalf("Filter and Reserve accepted the only node that the last member can use")
		}
		f.plugin.Unreserve(t.Context(), state, pod, only)
		f.unassume(pod)
		t.Fatalf("Filter accepted the last member's only node, Reserve returned %v, leader rejected=%t",
			st, f.handle.waiting[f.member(0, 0).UID].rejected)
	}

	requireMemberCycle(t, f, 0, 1, cycleWaiting)
	requireMemberCycle(t, f, 0, 2, cycleBound)
	f.checkBoundGangs()
}

// A removal and a member's trip to the gate each take one turn. A gang's
// replacements enter the queue as soon as its last old member leaves.
func runRebuiltGangOrder(t *testing.T, small int, seed uint64, trace *strings.Builder) bool {
	t.Helper()
	b := gangBatch{permitFleet: fullGangFleet(t), old: map[string][]*v1.Pod{}}
	ready := b.start(small)
	rng := rand.New(rand.NewPCG(seed, uint64(small)))
	if b.runRemovalAndGateOrder(ready, rng, trace) {
		return true
	}
	requireNoDomain(t, b.permitFleet, 0)
	free := b.freeNodesByDomain()
	slices.Sort(free)
	if len(b.bound) != 50 || len(b.handle.waiting) != 0 || !slices.Equal(free, []int{0, 2, 2}) {
		t.Fatalf("seed %d left %d bound, %d at the gate and %v free nodes, want only the gang of four stranded",
			seed, len(b.bound), len(b.handle.waiting), free)
	}
	return false
}

func (b *gangBatch) runRemovalAndGateOrder(ready []*v1.Pod, rng *rand.Rand, trace *strings.Builder) bool {
	var blocked []*v1.Pod
	for pass := 1; len(ready) > 0; pass++ {
		i := rng.IntN(len(ready))
		pod := ready[i]
		ready = slices.Delete(ready, i, i+1)
		event := "removed"
		if pod.DeletionTimestamp != nil {
			key := pod.Namespace + "/" + pod.Labels[podGroupLabel]
			b.removeMember(pod)
			if len(b.byGang[key]) == 0 {
				b.replaceGang(key, b.old[key])
				ready = append(ready, b.byGang[key]...)
			}
		} else {
			switch b.scheduleOne(pod) {
			case cycleUnschedulable:
				blocked = append(blocked, pod)
				event = "no fit"
			case cycleWaiting:
				event = "waiting at gate"
			case cycleBound:
				event = "bound gang"
			}
		}
		if event != "no fit" {
			ready = append(ready, blocked...)
			blocked = nil
		}
		if trace != nil {
			fmt.Fprintf(trace, "pass %d %s %s node %q, %d bound, free %v\n",
				pass, pod.UID, event, b.assumed[pod.UID], len(b.bound), b.freeNodesByDomain())
		}
	}
	if len(blocked) != 0 {
		return false
	}
	b.checkBoundGangs()
	return true
}

func TestRebuiltGangsShareRoomAcrossRemovalAndGateOrders(t *testing.T) {
	const orders = 2048
	for _, small := range []int{3, 4} {
		t.Run(fmt.Sprintf("one_gang_of_four_with_%d_gangs_of_two", small), func(t *testing.T) {
			stranded := 0
			for seed := range uint64(orders) {
				if runRebuiltGangOrder(t, small, seed, nil) {
					continue
				}
				if stranded == 0 {
					var trace strings.Builder
					runRebuiltGangOrder(t, small, seed, &trace)
					t.Logf("first stranded order, seed %d:\n%s", seed, trace.String())
				}
				stranded++
			}
			t.Logf("%d of %d removal and gate orders stranded a gang", stranded, orders)
			if stranded > 0 {
				t.Fail()
			}
		})
	}
}

func TestRebuiltGangRollShapes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		domains []int
		widths  []int
		batch   []int
		spare   int
	}{
		{"one_and_two_return_to_two_full_domains", []int{4, 4}, []int{2, 2, 1, 1, 1, 1}, []int{0, 2}, 0},
		{"two_and_four_return_to_three_full_domains", []int{6, 6, 6}, []int{4, 2, 4, 2, 2, 2, 2}, []int{0, 4, 5}, 0},
		{"two_and_eight_return_with_one_spare_node", []int{8, 8, 9, 8}, []int{8, 8, 8, 2, 2, 2, 2}, []int{0, 3, 4, 5}, 1},
		{"four_and_eight_return_to_four_full_domains", []int{8, 8, 8, 8}, []int{8, 8, 4, 4, 4, 4}, []int{0, 2, 3, 4, 5}, 0},
		{"one_and_four_return_with_a_whole_gang_to_spare", []int{8, 8}, []int{4, 4, 1, 1, 1, 1}, []int{0, 2, 3, 4, 5}, 4},
		{"three_widths_return_to_three_full_domains", []int{8, 8, 8}, []int{8, 4, 4, 2, 2, 2, 2}, []int{0, 1, 3, 4, 5}, 0},
		{"two_wide_gangs_return_to_their_shared_domain", []int{8, 8, 8}, []int{4, 4, 4, 4, 2, 2, 2, 2}, []int{0, 1}, 0},
		{"two_wide_and_two_narrow_gangs_return_together", []int{8, 8, 8}, []int{4, 4, 4, 4, 2, 2, 2, 2}, []int{0, 1, 4, 5}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(32) {
				f := newRollFleet(t, tc.domains, tc.widths)
				if spare := len(f.snapshot) - len(f.bound); spare != tc.spare {
					t.Fatalf("pool has %d spare nodes, want %d", spare, tc.spare)
				}
				checkBatchReturns(t, f, tc.batch, seed)
			}
		})
	}
}

func checkBatchReturns(t *testing.T, f *permitFleet, batch []int, seed uint64) {
	t.Helper()
	b := gangBatch{permitFleet: f, old: map[string][]*v1.Pod{}}
	var deleting []*v1.Pod
	previous := map[string]string{}
	now := metav1.Now()
	for _, g := range batch {
		key := fleetGangKey(g)
		b.old[key] = slices.Clone(f.byGang[key])
		previous[key] = f.infos[f.assumed[f.member(g, 0).UID]].Node().Labels[testKey]
		for _, pod := range b.old[key] {
			pod.DeletionTimestamp = &now
			deleting = append(deleting, pod)
		}
	}
	if !b.runRemovalAndGateOrder(deleting, rand.New(rand.NewPCG(seed, 1)), nil) {
		t.Fatalf("seed %d stranded a gang with %v nodes free", seed, f.freeNodesByDomain())
	}
	for key, domain := range previous {
		for _, pod := range f.byGang[key] {
			if got := f.infos[f.assumed[pod.UID]].Node().Labels[testKey]; got != domain {
				t.Fatalf("seed %d: %s returned to %s, want %s", seed, pod.UID, got, domain)
			}
		}
	}
}

// The first two pods of the wide gang leave. Its other two pods keep running
// while the event changes which nodes are available for the replacements.
func TestRebuiltGangRollEvents(t *testing.T) {
	for _, tc := range []struct {
		name   string
		widths []int
		event  func(*testing.T, *permitFleet, string)
		free   []int
	}{
		{"restart_forgets_the_small_gangs_domain_and_strands_four", []int{4, 2, 2}, restartAndReturnPair, []int{2, 2}},
		{"lost_node_leaves_only_three_for_four", []int{4, 2, 2}, loseWideGangNode, []int{3, 0}},
		{"new_gang_takes_two_nodes_and_strands_four", []int{4, 2}, addNewPair, []int{2, 2}},
		{"surge_binds_beside_its_source_then_four_use_the_sources_domain", []int{4, 2}, surgePair, []int{2, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollFleet(t, []int{4, 4}, tc.widths)
			key := fleetGangKey(0)
			wide := slices.Clone(f.byGang[key])
			node := f.assumed[wide[0].UID]
			for _, pod := range wide[:2] {
				f.removeMember(pod)
			}
			tc.event(t, f, node)
			for _, pod := range wide[2:] {
				f.removeMember(pod)
			}
			f.replaceGang(key, wide)
			if free := f.freeNodesByDomain(); !slices.Equal(free, tc.free) {
				t.Fatalf("free nodes %v, want %v before the gang of four returns", free, tc.free)
			}
			if slices.Max(tc.free) < len(wide) {
				requireNoDomain(t, f, 0)
				return
			}
			if !f.placeTogether(f.byGang[key]) {
				t.Fatal("the gang of four could not fit on the nodes the surge freed")
			}
			f.checkBoundGangs()
		})
	}
}

func restartAndReturnPair(t *testing.T, f *permitFleet, _ string) {
	key := fleetGangKey(1)
	replacePair(f, 1)
	requireMemberCycle(t, f, 1, 0, cycleWaiting)
	f.restart()
	if !f.placeTogether(f.byGang[key]) {
		t.Fatal("the pair could not return after the restart")
	}
}

func loseWideGangNode(_ *testing.T, f *permitFleet, node string) {
	s := gangStory{permitFleet: f, gone: map[string]bool{}}
	s.leave(node)
}

func addNewPair(t *testing.T, f *permitFleet, _ string) {
	f.addGang(2, 2)
	if !f.placeTogether(f.byGang[fleetGangKey(2)]) {
		t.Fatal("the extra gang could not place both members")
	}
}

func surgePair(t *testing.T, f *permitFleet, node string) {
	source := slices.Clone(f.byGang[fleetGangKey(1)])
	addNewPair(t, f, node)
	for _, pod := range source {
		if !f.bound[pod.UID] {
			t.Fatalf("the source pod %s left before its surge gang bound", pod.UID)
		}
	}
	f.removeGang(1)
	delete(f.plugin.pgReader.(fleetReader), fleetGangKey(1))
	f.plugin.gcAssignments()
}

// Held members retry when enough pods have appeared to place the gang.

// TestPreFilter_MemberSetBecomesComplete_ActivatesHeldMembersOnce: a member held because the
// live set was short of minMember is activated by the first PreFilter that sees
// the set complete, and only by that one. The observing member is in flight and
// is left out of the activation. Later PreFilters of the same complete gang
// activate nobody.
func TestPreFilter_MemberSetBecomesComplete_ActivatesHeldMembersOnce(t *testing.T) {
	ctx := context.Background()
	leader, worker := namedMember("leader"), namedMember("worker")
	g, h, nodes := twoMemberGang(leader)

	// Leader alone: held back on the incomplete set; nothing to wake yet.
	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); st.Code() != framework.Unschedulable {
		t.Fatalf("lone leader PreFilter = %v, want Unschedulable (templates incomplete)", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls after lone leader = %d, want 0", h.activateCalls)
	}

	// Worker arrives; its PreFilter is the first to observe the full set.
	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader, worker}}
	before := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerTemplatesComplete))
	if _, st := g.PreFilter(ctx, newCycleState(), worker, nodes); !st.IsSuccess() {
		t.Fatalf("worker PreFilter = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after set completed = %d, want exactly 1", h.activateCalls)
	}
	if _, ok := h.activated["team/leader"]; !ok {
		t.Fatalf("activated = %v, want the held leader included", h.activated)
	}
	if _, ok := h.activated["team/worker"]; ok {
		t.Fatalf("activated = %v, want the in-flight observing worker left out", h.activated)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerTemplatesComplete)) - before; d != 1 {
		t.Fatalf("templates_complete activation counter delta = %v, want 1", d)
	}

	// The set stays complete: further PreFilters of either member must not
	// re-activate (activation bypasses backoff, so repeats would spin).
	for _, pod := range []*v1.Pod{leader, worker, leader} {
		if _, st := g.PreFilter(ctx, newCycleState(), pod, nodes); !st.IsSuccess() {
			t.Fatalf("PreFilter of %s on complete gang = %v, want Success", pod.Name, st)
		}
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after repeated complete PreFilters = %d, want still 1", h.activateCalls)
	}
}

// TestPreFilter_MemberSetCompletesAgain_ActivatesOnceMore: once the set is complete the
// wake-up is spent; a member leaving (set incomplete again) sets it again, and the
// next completion fires exactly one more activation.
func TestPreFilter_MemberSetCompletesAgain_ActivatesOnceMore(t *testing.T) {
	ctx := context.Background()
	leader, worker := namedMember("leader"), namedMember("worker")
	g, h, nodes := twoMemberGang(leader, worker)

	// Complete from the start: nobody was ever held, so nothing fires.
	if _, st := g.PreFilter(ctx, newCycleState(), worker, nodes); !st.IsSuccess() {
		t.Fatalf("worker PreFilter = %v, want Success", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls on a gang never held = %d, want 0", h.activateCalls)
	}

	// Worker gone: the leader is held again.
	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader}}
	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); st.Code() != framework.Unschedulable {
		t.Fatalf("leader PreFilter after worker left = %v, want Unschedulable", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls while incomplete = %d, want 0", h.activateCalls)
	}

	// Replacement arrives: one activation for this new completion.
	replacement := namedMember("worker-2")
	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader, replacement}}
	if _, st := g.PreFilter(ctx, newCycleState(), replacement, nodes); !st.IsSuccess() {
		t.Fatalf("replacement PreFilter = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after re-completion = %d, want 1", h.activateCalls)
	}
	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); !st.IsSuccess() {
		t.Fatalf("leader PreFilter after re-completion = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after a further complete PreFilter = %d, want still 1", h.activateCalls)
	}
}

// TestActivation_RepeatedCapacityFailures_ActivatesNoSibling: members that keep failing for lack
// of capacity, whether in PreFilter (no domain fits) or after PreFilter (every
// candidate rejected, unwound by PostFilter), never activate each other. The
// wake-up is tied to the set-completion transition alone, so two failing
// members cannot ping-pong through the backoff-bypassing Activate; a veto in
// the only fitting domain leaves the member held without an activation of its own.
func TestActivation_RepeatedCapacityFailures_ActivatesNoSibling(t *testing.T) {
	ctx := context.Background()
	leader, worker := namedMember("leader"), namedMember("worker")

	t.Run("no domain fits", func(t *testing.T) {
		g, h, nodes := twoMemberGang(leader, worker)
		nodes = nodes[:1] // one node cannot hold a 2-member gang
		for range 2 {
			for _, pod := range []*v1.Pod{leader, worker} {
				_, st := g.PreFilter(ctx, newCycleState(), pod, nodes)
				if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "no domain has room") {
					t.Fatalf("PreFilter of %s = %v, want Unschedulable for lack of room", pod.Name, st)
				}
			}
		}
		if h.activateCalls != 0 {
			t.Fatalf("activate calls across repeated no-fit failures = %d, want 0", h.activateCalls)
		}
		if g.clearTemplatesIncomplete(gangInfo{key: "team/pf"}) {
			t.Fatal("a gang that was never short of members must hold no incomplete-set record")
		}
	})

	t.Run("all candidates filtered", func(t *testing.T) {
		g, h, nodes := twoMemberGang(leader, worker)
		for range 2 {
			for _, pod := range []*v1.Pod{leader, worker} {
				state := newCycleState()
				if _, st := g.PreFilter(ctx, state, pod, nodes); !st.IsSuccess() {
					t.Fatalf("PreFilter of %s = %v, want Success", pod.Name, st)
				}
				if _, st := g.PostFilter(ctx, state, pod, nil); st.Code() != framework.Unschedulable {
					t.Fatalf("PostFilter of %s = %v, want Unschedulable", pod.Name, st)
				}
			}
		}
		if h.activateCalls != 0 {
			t.Fatalf("activate calls across repeated post-PreFilter failures = %d, want 0", h.activateCalls)
		}
	})
}

// TestActivation_SetCompletesButNoDomainFits_FiresOnce: the completion wake-up
// fires once even when the completing member's own attempt then finds no room,
// and the members' subsequent no-fit failures do not fire it again.
func TestActivation_SetCompletesButNoDomainFits_FiresOnce(t *testing.T) {
	ctx := context.Background()
	leader, worker := namedMember("leader"), namedMember("worker")
	g, h, nodes := twoMemberGang(leader)

	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); st.Code() != framework.Unschedulable {
		t.Fatalf("lone leader PreFilter = %v, want Unschedulable (templates incomplete)", st)
	}

	// The cluster shrinks to one node; the arriving worker completes the set
	// but the gang no longer fits anywhere.
	nodes = nodes[:1]
	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader, worker}}
	_, st := g.PreFilter(ctx, newCycleState(), worker, nodes)
	if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "no domain has room") {
		t.Fatalf("worker PreFilter = %v, want Unschedulable for lack of room", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after completion under no-fit = %d, want 1", h.activateCalls)
	}

	for range 3 {
		for _, pod := range []*v1.Pod{leader, worker} {
			_, st := g.PreFilter(ctx, newCycleState(), pod, nodes)
			if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "no domain has room") {
				t.Fatalf("PreFilter of %s = %v, want Unschedulable for lack of room", pod.Name, st)
			}
		}
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after repeated no-fit failures = %d, want still 1", h.activateCalls)
	}
	if g.clearTemplatesIncomplete(gangInfo{key: "team/pf"}) {
		t.Fatal("incomplete-set record must be consumed by the completion wake-up")
	}
}

// The scheduler chooses or follows a domain that can fit the members still to place.

// TestAssignGangDomain_TwoDomainsFit_BestFitNarrowsAndOversizedFails is the PreFilter decision core (node slice in, assignment + narrowed
// set out — no fake Handle): best-fit a domain for the gang, record the assignment, and
// narrow candidates to that domain's nodes. A gang that fits nowhere is
// Unschedulable.
func TestAssignGangDomain_TwoDomainsFit_BestFitNarrowsAndOversizedFails(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("n1", "a", "4")), nodeInfo(gpuNode("n2", "a", "4")), // a: 2 free
		nodeInfo(gpuNode("n3", "b", "4")), nodeInfo(gpuNode("n4", "b", "4")), nodeInfo(gpuNode("n5", "b", "4")), // b: 3 free
	}
	pod := gpuPod("4")
	st := newCycleState()

	res, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, pod)
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success", status)
	}
	// Best-fit: a (2 free) is fuller than b (3) and still fits a gang of 2.
	if res == nil || !res.NodeNames.Equal(sets.New("n1", "n2")) {
		t.Fatalf("narrowed to %v, want {n1,n2}", res.NodeNames)
	}
	if assignment := readAssignment(st); assignment == nil || assignment.domain != "a" || assignment.topologyKey != testKey {
		t.Fatalf("assignment = %+v, want domain a", assignment)
	}

	// A gang larger than any domain cannot be placed.
	_, s2 := g.assignGangDomain(newCycleState(), nodes, gangInfo{key: "team/big", minMember: 10, topologyKey: testKey}, pod)
	if s2.IsSuccess() || s2.Code() != framework.Unschedulable {
		t.Fatalf("oversized gang status = %v, want Unschedulable", s2)
	}
}

// TestAssignGangDomain_MemberAlreadyBound_AdoptsItsDomain: with the in-memory assignment lost (restart) but a gang
// member already placed in a domain, assignGangDomain adopts that domain instead of
// best-fitting fresh — even when a fresh best-fit would fail. Here domain "a" has
// one member already bound and one free node (2 nodes total), so a fresh best-fit
// for a gang of 3 fits nowhere; adoption takes "a" so the remaining members can
// still land with their sibling.
func TestAssignGangDomain_MemberAlreadyBound_AdoptsItsDomain(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	placed := gangPod("team", "pf") // a member already bound in domain a
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), placed),
		nodeInfo(gpuNode("a2", "a", "4")),
		nodeInfo(gpuNode("a3", "a", "4")),
		nodeInfo(gpuNode("b1", "b", "4")),
	}
	st := newCycleState()

	res, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey}, gangPod("team", "pf"))
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success (adopt bound member's domain)", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "a" {
		t.Fatalf("adopted assignment = %q,%v, want a,true", d, ok)
	}
	_, id, remaining, _ := g.assignments.GetOwned("team/pf")
	if g.assignments.Committed("team/pf", id) {
		t.Fatal("partial adopted gang must retain reservations for missing members")
	}
	if remaining != 2 {
		t.Fatalf("adopted reservation = %d remaining, want 2 missing members", remaining)
	}
	if assignment := readAssignment(st); assignment == nil || assignment.domain != "a" {
		t.Fatalf("cycle assignment = %+v, want domain a", assignment)
	}
	if res == nil || !res.NodeNames.Equal(sets.New("a1", "a2", "a3")) {
		t.Fatalf("narrowed to %v, want {a1,a2,a3}", res.NodeNames)
	}
}

// TestAssignGangDomain_AssignedDomainHasNoNodes_ReplansElsewhere: an assignment to a domain that no longer has any node (its
// nodes drained/scaled away, or the topology key changed so the old domain value
// matches nothing) is dropped and re-planned, instead of narrowing every
// candidate away and leaving the gang unplaceable forever.
func TestAssignGangDomain_AssignedDomainHasNoNodes_ReplansElsewhere(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "gone", 0, nil) // assigned to a domain that no longer exists
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("b1", "b", "4")),
		nodeInfo(gpuNode("b2", "b", "4")),
	}
	st := newCycleState()

	res, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, gpuPod("4"))
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success (re-plan off the stale domain)", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "b" {
		t.Fatalf("re-planned assignment = %q,%v, want b,true", d, ok)
	}
	if res == nil || !res.NodeNames.Equal(sets.New("b1", "b2")) {
		t.Fatalf("narrowed to %v, want {b1,b2}", res.NodeNames)
	}
}

// TestAssignGangDomain_StaleAssignmentWithMembersPlacedElsewhere_AdoptsTheirDomain:
// an assignment to a domain with no node left is dropped, and a gang whose
// member already sits in another domain adopts that domain with its free nodes:
// the room is read over them, the candidates are its nodes, and the adopted
// commitment reserves them by name.
func TestAssignGangDomain_StaleAssignmentWithMembersPlacedElsewhere_AdoptsTheirDomain(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "gone", 0, nil) // assigned to a domain that no longer exists
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("b1", "b", "4"), gangPod("team", "pf")), // a member already placed in b
		nodeInfo(gpuNode("b2", "b", "4")),
		nodeInfo(gpuNode("b3", "b", "4")),
	}
	st := newCycleState()

	res, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey}, gangPod("team", "pf"))
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success (adopt the placed member's domain)", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "b" {
		t.Fatalf("adopted assignment = %q,%v, want b,true", d, ok)
	}
	if res == nil || !res.NodeNames.Equal(sets.New("b1", "b2", "b3")) {
		t.Fatalf("narrowed to %v, want {b1,b2,b3}", res.NodeNames)
	}
	if _, _, remaining, _ := g.assignments.GetOwned("team/pf"); remaining != 2 {
		t.Fatalf("adopted reservation = %d remaining, want 2 missing members", remaining)
	}
	if !g.assignments.BlocksNode("b2", nil) {
		t.Fatal("the adopted commitment must reserve the domain's nodes by name")
	}
}

func TestAssignGangDomain_PodGroupRecreated_UnwindsOldAttemptThenAssignsNew(t *testing.T) {
	waitingPod := gangPod("team", "pf")
	waitingPod.Name = "old-waiter"
	waiter := &fakeWaitingPod{pod: waitingPod}
	g := &GangPack{assignments: placement.New(), handle: &fakeHandle{waiting: []framework.WaitingPod{waiter}}}
	_, oldToken, ok := g.assignments.Choose(placement.Gang{Group: "team/pf", Owner: "old-uid", TopologyKey: testKey},
		topology.FreeByDomain{"old": 1}, map[string][]string{"old": {"old-1"}}, 1)
	if !ok || oldToken == 0 {
		t.Fatal("failed to establish old PodGroup commitment")
	}
	g.rememberAttempt(waitingPod, oldToken)
	nodes := []framework.NodeInfo{nodeInfo(gpuNode("new-1", "new", "4"))}
	state := newCycleState()
	_, status := g.assignGangDomain(state, nodes, gangInfo{
		key: "team/pf", uid: "new-uid", minMember: 1, topologyKey: testKey,
	}, gangGPUPod("team", "pf", "4"))
	if status.Code() != framework.Unschedulable {
		t.Fatalf("first recreated PodGroup cycle = %v, want stale-attempt unwind", status)
	}
	if !waiter.rejected {
		t.Fatal("old PodGroup waiter was not rejected before the recreated group retried")
	}
	state = newCycleState()
	_, status = g.assignGangDomain(state, nodes, gangInfo{
		key: "team/pf", uid: "new-uid", minMember: 1, topologyKey: testKey,
	}, gangGPUPod("team", "pf", "4"))
	if !status.IsSuccess() || readAssignment(state).domain != "new" {
		t.Fatalf("recreated PodGroup assignment = %+v, %v, want new domain", readAssignment(state), status)
	}
	_, token, found, ownerMatch := g.assignments.GetOwnedBy("team/pf", "new-uid")
	if !found || !ownerMatch || token == oldToken {
		t.Fatalf("new commitment = token %d found=%v ownerMatch=%v; old token=%d", token, found, ownerMatch, oldToken)
	}
}

// TestAssignGangDomain_AssignedDomainFilledBeforePlacement_ReplansAndReleases: a gang assigned (with a capacity reservation) to a
// domain that then FILLS — another gang won the race for it before this gang placed
// any member — must drop the assignment, re-plan onto a free domain, AND release the
// reservation it leaked on the full domain. Without this the gang retries the full
// domain forever while free domains sit idle, and the leaked reservation
// permanently under-counts that domain for every other gang.
func TestAssignGangDomain_AssignedDomainFilledBeforePlacement_ReplansAndReleases(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	// pf assigned to "a" with a reservation, exactly as a first-member Choose would
	// when "a" and "b" both looked free.
	if d, ok := choose(g.assignments, "team/pf", topology.FreeByDomain{"a": 2, "b": 2}, 2); !ok || d != "a" {
		t.Fatalf("precondition: Choose = %q,%v, want a,true", d, ok)
	}
	// Snapshot now: "a" is full (its node occupied by another gang's pod), "b" free.
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gpuPod("4")), // occupied by a non-pf pod
		nodeInfo(gpuNode("b1", "b", "4")),
		nodeInfo(gpuNode("b2", "b", "4")),
	}
	st := newCycleState()

	res, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, gangGPUPod("team", "pf", "4"))
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success (re-plan off the full domain)", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "b" {
		t.Fatalf("re-planned assignment = %q,%v, want b,true", d, ok)
	}
	if res == nil || !res.NodeNames.Equal(sets.New("b1", "b2")) {
		t.Fatalf("narrowed to %v, want {b1,b2}", res.NodeNames)
	}
	// The reservation pf leaked on "a" must be gone: a fresh gang can take "a" once
	// it frees. If the reservation leaked, "a"'s effective free would be 0 here.
	if d, ok := choose(g.assignments, "team/other", topology.FreeByDomain{"a": 2}, 2); !ok || d != "a" {
		t.Fatalf("reservation on 'a' leaked after re-plan: other gang Choose = %q,%v, want a,true", d, ok)
	}
}

// TestAssignGangDomain_AssignedDomainCordoned_ReplansToSchedulableDomain: a gang assigned to a domain whose nodes have
// become unschedulable (cordoned) — capacity intact but the framework's Filter
// would reject them — must re-plan onto a schedulable domain, not wait there forever.
// freeByDomain excludes unschedulable nodes, so assignmentStale sees the assigned domain
// as unusable and drops it.
func TestAssignGangDomain_AssignedDomainCordoned_ReplansToSchedulableDomain(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "a", 0, nil) // assigned to a
	nodes := []framework.NodeInfo{
		nodeInfo(cordoned(gpuNode("a1", "a", "4"))), // a: cordoned (has gpu, unschedulable)
		nodeInfo(cordoned(gpuNode("a2", "a", "4"))),
		nodeInfo(gpuNode("b1", "b", "4")), // b: schedulable
		nodeInfo(gpuNode("b2", "b", "4")),
	}
	_, status := g.assignGangDomain(newCycleState(), nodes, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, gangGPUPod("team", "pf", "4"))
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain status = %v, want Success (re-plan off the cordoned domain)", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "b" {
		t.Fatalf("re-planned assignment = %q,%v, want b,true", d, ok)
	}
}

// TestAssignGangDomain_FullDomainHoldsOwnMember_KeepsAssignmentAndWaits: an assigned domain that is full but already
// holds one of the gang's own members is NOT stale — re-planning would split the
// gang. The gang keeps its assignment and waits for capacity in its own domain.
func TestAssignGangDomain_FullDomainHoldsOwnMember_KeepsAssignmentAndWaits(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	g.assignments.Set(placement.Gang{Group: "team/pf"}, "a", 0, nil)
	// Domain "a": one node holds a pf member (bound), a second node is full with
	// another gang's pod — so "a" cannot fit a fresh member, but pf lives here.
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gangPod("team", "pf")), // pf's own bound member
		nodeInfo(gpuNode("a2", "a", "4"), gpuPod("4")),           // occupied by another gang
		nodeInfo(gpuNode("b1", "b", "4")),                        // free elsewhere
	}
	st := newCycleState()

	_, status := g.assignGangDomain(st, nodes, gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey}, gangGPUPod("team", "pf", "4"))
	if status.Code() != framework.Unschedulable {
		t.Fatalf("assignGangDomain status = %v, want Unschedulable while assigned domain cannot complete", status)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "a" {
		t.Fatalf("assignment = %q,%v, want a,true (must not re-plan away from a bound member)", d, ok)
	}
}

// TestPreFilter_NoReaderNoLabelOrNoTopologyKey_OnlyUnlabelledPasses verifies standalone pods continue to Filter for the
// reservation barrier, while every labeled but unresolved/invalid pod fails closed.
func TestPreFilter_NoReaderNoLabelOrNoTopologyKey_OnlyUnlabelledPasses(t *testing.T) {
	ctx := context.Background()

	nilReader := &GangPack{assignments: placement.New()} // pgReader nil -> inert
	if _, st := nilReader.PreFilter(ctx, newCycleState(), gangPod("team", "x"), nil); st.Code() != framework.Unschedulable {
		t.Fatalf("nil-reader PreFilter = %v, want Unschedulable", st)
	}

	// No pod-group label -> Success, keeping Filter active for reservation checks.
	nonMember := &GangPack{assignments: placement.New(), pgReader: fakeReader{}}
	res, st := nonMember.PreFilter(ctx, newCycleState(), gangPod("team", ""), nil)
	if res != nil || !st.IsSuccess() {
		t.Fatalf("non-member PreFilter = %v,%v, want nil,Success", res, st)
	}

	// PodGroup present but declares no topology key -> fail closed.
	noTopo := &GangPack{assignments: placement.New(), pgReader: fakeReader{"team/x": {min: 3, topo: ""}}}
	res, st = noTopo.PreFilter(ctx, newCycleState(), gangPod("team", "x"), nil)
	if res != nil || st.Code() != framework.Unschedulable {
		t.Fatalf("no-topology-key PreFilter = %v,%v, want nil,Unschedulable", res, st)
	}
}

// TestPreFilter_PodGroupNotYetReadable_IsUnschedulableNotSkipped: a pod that IS a gang member (carries the
// pod-group label) but whose PodGroup the reader can't resolve yet — the common
// informer-lag race when a workload's pods and PodGroup are created together — must
// be held (Unschedulable), NOT skipped. Skipping would let a lone member bind and
// break all-or-nothing; holding requeues it until the PodGroup appears.
func TestPreFilter_PodGroupNotYetReadable_IsUnschedulableNotSkipped(t *testing.T) {
	g := &GangPack{assignments: placement.New(), pgReader: fakeReader{}} // reader present, group absent
	res, st := g.PreFilter(context.Background(), newCycleState(), gangPod("team", "pf"), nil)
	if res != nil {
		t.Fatalf("PreFilter result = %v, want nil", res)
	}
	if st.Code() != framework.Unschedulable {
		t.Fatalf("PreFilter for uncached PodGroup = %v, want Unschedulable (hold, not Skip)", st)
	}
}

func TestPreFilter_PodGroupWithoutTopologyKey_UsesConfiguredKey(t *testing.T) {
	pod := gangGPUPod("team", "pf", "4")
	g := &GangPack{
		handle:      &fakeHandle{snapshot: []framework.NodeInfo{nodeInfo(gpuNode("n1", "a", "4"))}},
		topologyKey: testKey,
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 1, to: time.Minute}},
	}
	state := newCycleState()
	result, status := g.PreFilter(context.Background(), state, pod, g.handle.(*fakeHandle).snapshot)
	if !status.IsSuccess() {
		t.Fatalf("PreFilter = %v, want configured topology fallback to succeed", status)
	}
	if result == nil || !result.NodeNames.Equal(sets.New("n1")) {
		t.Fatalf("nodes = %v, want n1", result)
	}
	if assignment := readAssignment(state); assignment == nil || assignment.topologyKey != testKey {
		t.Fatalf("assignment = %+v, want configured topology key", assignment)
	}
}

func TestPreFilter_InvalidGangConfiguration_IsUnschedulableAndUnassigned(t *testing.T) {
	cases := []struct {
		name   string
		facts  fakeReader
		mutate func(*v1.Pod)
	}{
		{name: "non-positive minMember", facts: fakeReader{"team/pf": {min: 0, topo: testKey}}},
		{name: "missing topology key", facts: fakeReader{"team/pf": {min: 2}}},
		{name: "unsupported partner placement group", facts: fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute}}, mutate: func(p *v1.Pod) {
			p.Labels[placementGroupLabel] = "service"
		}},
		{name: "unsupported empty partner placement group", facts: fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute}}, mutate: func(p *v1.Pod) {
			p.Labels[placementGroupLabel] = ""
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := gangPod("team", "pf")
			if tc.mutate != nil {
				tc.mutate(pod)
			}
			g := &GangPack{
				assignments:                    placement.New(),
				pgReader:                       tc.facts,
				podGroupTopologyKeyAnnotation:  topologyKeyAnnotation,
				unsupportedPlacementGroupLabel: placementGroupLabel,
			}
			_, status := g.PreFilter(context.Background(), newCycleState(), pod, nil)
			if status.Code() != framework.Unschedulable {
				t.Fatalf("PreFilter = %v, want Unschedulable", status)
			}
			if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
				t.Fatal("invalid gang must never be assigned")
			}
		})
	}
}

func TestPreFilter_PodGroupCarriesPlacementGroup_IsUnschedulable(t *testing.T) {
	g := &GangPack{
		assignments:                    placement.New(),
		podGroupTopologyKeyAnnotation:  topologyKeyAnnotation,
		unsupportedPlacementGroupLabel: placementGroupLabel,
		pgReader:                       fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute, inGroup: true}},
	}
	_, status := g.PreFilter(context.Background(), newCycleState(), gangPod("team", "pf"), nil)
	if status.Code() != framework.Unschedulable {
		t.Fatalf("PreFilter = %v, want explicit unsupported placement-group rejection", status)
	}
}

func TestAssignGangDomain_SiblingNeedsLargerNode_PicksDomainFittingEveryMember(t *testing.T) {
	current := gangGPUPod("team", "pf", "4")
	current.Name = "small"
	large := gangGPUPod("team", "pf", "8")
	large.Name = "large"
	g := &GangPack{
		assignments: placement.New(),
		podLister:   fakeGangPodLister{pods: []*v1.Pod{current, large}},
	}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")), nodeInfo(gpuNode("a2", "a", "4")),
		nodeInfo(gpuNode("b1", "b", "8")), nodeInfo(gpuNode("b2", "b", "8")),
	}
	result, status := g.assignGangDomain(newCycleState(), nodes,
		gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, current)
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain = %v, want Success", status)
	}
	if domain, _ := assignedDomain(g.assignments, "team/pf"); domain != "b" {
		t.Fatalf("assignment = %q, want b (only domain fitting the large sibling)", domain)
	}
	if !result.NodeNames.Equal(sets.New("b1", "b2")) {
		t.Fatalf("candidates = %v, want b nodes", result.NodeNames)
	}
}

func TestAssignGangDomain_SiblingSelectsOneNode_LeavesThatNodeForIt(t *testing.T) {
	current := gangGPUPod("team", "pf", "4")
	current.Name = "flexible"
	constrained := gangGPUPod("team", "pf", "4")
	constrained.Name = "constrained"
	constrained.Spec.NodeSelector = map[string]string{"kubernetes.io/hostname": "n1"}
	n1, n2 := gpuNode("n1", "a", "4"), gpuNode("n2", "a", "4")
	n1.Labels["kubernetes.io/hostname"] = "n1"
	n2.Labels["kubernetes.io/hostname"] = "n2"
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{pods: []*v1.Pod{current, constrained}}}
	result, status := g.assignGangDomain(newCycleState(), []framework.NodeInfo{nodeInfo(n1), nodeInfo(n2)},
		gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, current)
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain = %v, want Success", status)
	}
	if !result.NodeNames.Equal(sets.New("n2")) {
		t.Fatalf("flexible candidates = %v, want only n2 so n1 remains for constrained sibling", result.NodeNames)
	}
}

func TestAssignGangDomain_BoundMembersInTwoDomains_UnresolvableAndUnassigned(t *testing.T) {
	member := func() *v1.Pod {
		p := gangGPUPod("team", "pf", "4")
		return p
	}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "8"), member()),
		nodeInfo(gpuNode("b1", "b", "8"), member()),
		nodeInfo(gpuNode("a2", "a", "8")),
	}
	g := &GangPack{assignments: placement.New()}
	_, status := g.assignGangDomain(newCycleState(), nodes,
		gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey}, gangGPUPod("team", "pf", "4"))
	if status.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("split gang status = %v, want UnschedulableAndUnresolvable", status)
	}
	if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
		t.Fatal("split gang must not be adopted into an arbitrary domain")
	}
}

func TestAssignGangDomain_MemberTemplatesMissing_IsUnschedulable(t *testing.T) {
	current := gangGPUPod("team", "pf", "4")
	current.Name = "only"
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{pods: []*v1.Pod{current}}}
	_, status := g.assignGangDomain(newCycleState(), []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")), nodeInfo(gpuNode("a2", "a", "4")),
	}, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, current)
	if status.Code() != framework.Unschedulable {
		t.Fatalf("assignGangDomain = %v, want Unschedulable until all templates are visible", status)
	}
}

// TestAssignGangDomain_OnlyRoomIsTwoSlotsOnOneNode_SteersBothMembersThere: in a packed pool the only room is
// the two slots a two-member gang vacated on one node. The rebuilt gang takes
// that domain and both members are steered to that node, the worker once the
// leader is assumed there.
func TestAssignGangDomain_OnlyRoomIsTwoSlotsOnOneNode_SteersBothMembersThere(t *testing.T) {
	leader := gangGPUPod("team", "pf", "1")
	leader.Name = "leader"
	worker := gangGPUPod("team", "pf", "1")
	worker.Name = "worker"
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{pods: []*v1.Pod{leader, worker}}}
	gang := gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}
	packed := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "2")),              // the vacated room: two slots on one node
		nodeInfo(gpuNode("a2", "a", "1"), gpuPod("1")), // full
		nodeInfo(gpuNode("b1", "b", "1"), gpuPod("1")), // full
	}

	result, status := g.assignGangDomain(newCycleState(), packed, gang, leader)
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain(leader) = %v, want Success: a1 has room for both members", status)
	}
	if !result.NodeNames.Equal(sets.New("a1")) {
		t.Fatalf("leader candidates = %v, want a1 only", result.NodeNames)
	}
	if domain, _ := assignedDomain(g.assignments, "team/pf"); domain != "a" {
		t.Fatalf("assignment = %q, want a", domain)
	}

	assumedLeader := leader.DeepCopy()
	assumedLeader.Spec.NodeName = "a1"
	packed[0] = nodeInfo(gpuNode("a1", "a", "2"), assumedLeader)
	result, status = g.assignGangDomain(newCycleState(), packed, gang, worker)
	if !status.IsSuccess() {
		t.Fatalf("assignGangDomain(worker) = %v, want Success beside the assumed leader", status)
	}
	if !result.NodeNames.Equal(sets.New("a1")) {
		t.Fatalf("worker candidates = %v, want a1 only", result.NodeNames)
	}
}

// The plugin checks each node against the gang's assignment and other gangs' reservations.

// TestName_Plugin_ReturnsRegisteredName locks the registered plugin name referenced from the scheduler
// config.
func TestName_Plugin_ReturnsRegisteredName(t *testing.T) {
	if got := (&GangPack{}).Name(); got != Name {
		t.Fatalf("Name() = %q, want %q", got, Name)
	}
}

func TestFilter_StandalonePodOnReservedDomain_RejectsOnlyThatDomain(t *testing.T) {
	g := &GangPack{assignments: placement.New()}
	g.assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey}, topology.FreeByDomain{"a": 2}, nil, 2)
	state := newCycleState() // standalone pod has no gang assignment
	if status := g.Filter(context.Background(), state, gpuPod("4"), nodeInfo(gpuNode("a1", "a", "4"))); status.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("reserved-domain Filter = %v, want UnschedulableAndUnresolvable", status)
	}
	if status := g.Filter(context.Background(), state, gpuPod("4"), nodeInfo(gpuNode("b1", "b", "4"))); !status.IsSuccess() {
		t.Fatalf("unreserved-domain Filter = %v, want Success", status)
	}
}

// TestFilter_GangAssignedToDomain_AdmitsOnlyThatDomainsNodes: once a gang is assigned to a domain (PreFilter
// records it in CycleState), Filter admits only nodes in that domain and rejects
// the rest as UnschedulableAndUnresolvable — a wrong-domain node can't become
// right by preempting on it, so the scheduler shouldn't waste preemption there.
// With no assignment recorded (not an assigned gang member), Filter imposes no constraint.
func TestFilter_GangAssignedToDomain_AdmitsOnlyThatDomainsNodes(t *testing.T) {
	g := &GangPack{}
	ctx := context.Background()
	pod := &v1.Pod{}

	// No assignment recorded -> any node passes.
	st := newCycleState()
	if s := g.Filter(ctx, st, pod, nodeInfo(gpuNode("n0", "a", "4"))); !s.IsSuccess() {
		t.Fatalf("no-assignment Filter = %v, want Success", s)
	}

	// Assign the gang to domain "a".
	writeAssignment(st, "a", gangInfo{topologyKey: testKey}, 0)

	if s := g.Filter(ctx, st, pod, nodeInfo(gpuNode("n1", "a", "4"))); !s.IsSuccess() {
		t.Fatalf("in-domain Filter = %v, want Success", s)
	}

	got := g.Filter(ctx, st, pod, nodeInfo(gpuNode("n2", "b", "4")))
	if got.IsSuccess() || got.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("out-of-domain Filter = %v, want UnschedulableAndUnresolvable", got)
	}

	// A node with no domain label is not the assigned domain -> rejected too.
	if s := g.Filter(ctx, st, pod, nodeInfo(gpuNode("n3", "", "4"))); s.IsSuccess() {
		t.Fatalf("no-domain-label Filter = Success, want rejected")
	}
}

// Planning a new domain releases the pods that waited for the old one.

// TestAssignGangDomain_StaleAssignmentReplanned_ActivatesPodsHeldOutOfOldDomain: dropping a stale assignment also
// releases the reservation that kept other pods out of that domain, so the
// pods held out of it are woken like on any other release.
func TestAssignGangDomain_StaleAssignmentReplanned_ActivatesPodsHeldOutOfOldDomain(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandle{}
	g := &GangPack{handle: h, assignments: placement.New()}
	if d, _, ok := g.assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 2, "b": 2}, map[string][]string{"a": {"a1", "a2"}, "b": {"b1", "b2"}}, 2); !ok || d != "a" {
		t.Fatalf("precondition: Choose = %q,%v, want a,true", d, ok)
	}
	standalone := gpuPod("4")
	standalone.Namespace, standalone.Name, standalone.UID = "team", "standalone", "standalone-uid"
	if st := g.Filter(ctx, newCycleState(), standalone, nodeInfo(gpuNode("a1", "a", "4"))); st.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("Filter on the reserved node = %v, want reservation rejection", st)
	}

	// Domain a filled under the assignment before any member landed: the
	// assignment is stale, the gang re-plans onto b, and a's reservation goes
	// with the old assignment.
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gpuPod("4")),
		nodeInfo(gpuNode("a2", "a", "4"), gpuPod("4")),
		nodeInfo(gpuNode("b1", "b", "4")),
		nodeInfo(gpuNode("b2", "b", "4")),
	}
	if _, st := g.assignGangDomain(newCycleState(), nodes, gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey}, gangGPUPod("team", "pf", "4")); !st.IsSuccess() {
		t.Fatalf("assignGangDomain = %v, want Success after re-planning off the stale domain", st)
	}
	if d, ok := assignedDomain(g.assignments, "team/pf"); !ok || d != "b" {
		t.Fatalf("re-planned assignment = %q,%v, want b,true", d, ok)
	}
	if h.activated[string(standalone.UID)] != standalone {
		t.Fatalf("activated = %v, want the pod held out of the released domain", h.activated)
	}
}

// The scheduler plans for the gang members that still need nodes.

// templateGang is the gang team/pf wanting minMember members.
func templateGang(minMember int) gangInfo {
	return gangInfo{key: "team/pf", minMember: minMember, topologyKey: testKey}
}

// placedMembers is what the snapshot holds of the gang: count members
// already on nodes, the named ones found there by name.
func placedMembers(count int, names ...string) boundGangPlacement {
	placed := make(map[string]*v1.Pod, len(names))
	for _, name := range names {
		placed[name] = namedMember(name)
	}
	return boundGangPlacement{count: count, placed: placed}
}

func templateNames(templates []*v1.Pod) []string {
	names := make([]string, 0, len(templates))
	for _, template := range templates {
		names = append(names, template.Name)
	}
	return names
}

// TestGangTemplatesWithoutAListerCopyTheCurrentMember holds that without a
// pod lister every member still to place is a copy of the current one, and
// that the current member always counts, so at least one is needed.
func TestGangTemplatesWithoutAListerCopyTheCurrentMember(t *testing.T) {
	current := namedMember("current")
	for _, tt := range []struct {
		name      string
		minMember int
		placed    int
		wantNeed  int
	}{
		{name: "three members still to place", minMember: 4, placed: 1, wantNeed: 3},
		{name: "every member placed but the current one", minMember: 3, placed: 2, wantNeed: 1},
		{name: "as many members placed as the gang wants", minMember: 2, placed: 2, wantNeed: 1},
		{name: "more members placed than the gang wants", minMember: 2, placed: 5, wantNeed: 1},
		{name: "a gang that wants no member", minMember: 0, placed: 0, wantNeed: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := &GangPack{}
			templates, need, status := g.gangTemplates(templateGang(tt.minMember), current, placedMembers(tt.placed))
			if status != nil {
				t.Fatalf("status = %v, want none", status)
			}
			if need != tt.wantNeed || len(templates) != tt.wantNeed {
				t.Fatalf("need = %d, templates = %d, want %d of each", need, len(templates), tt.wantNeed)
			}
			for i, template := range templates {
				if template != current {
					t.Fatalf("template %d = %v, want the current member", i, template)
				}
			}
		})
	}
}

// TestGangTemplatesListTheMembersStillToPlace holds which listed members are
// templates: the current member first, then its siblings in name order,
// without a sibling that is bound to a node, that the snapshot already holds,
// that is being deleted or that has finished; and how many the gang needs
// beside the members already placed.
func TestGangTemplatesListTheMembersStillToPlace(t *testing.T) {
	current := namedMember("current")
	a, b, c := namedMember("a"), namedMember("b"), namedMember("c")
	bound := namedMember("bound")
	bound.Spec.NodeName = "n1"
	leaving := namedMember("leaving")
	leaving.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
	finished := namedMember("finished")
	finished.Status.Phase = v1.PodSucceeded
	failed := namedMember("failed")
	failed.Status.Phase = v1.PodFailed
	running := namedMember("running")
	running.Status.Phase = v1.PodRunning
	listedAgain := namedMember("current")
	listedAgain.UID = "another-uid"
	for _, tt := range []struct {
		name      string
		minMember int
		placed    boundGangPlacement
		members   []*v1.Pod
		wantNames []string
		wantNeed  int
	}{
		{name: "the current member first, the siblings in name order", minMember: 4, placed: placedMembers(0),
			members: []*v1.Pod{current, c, a, b}, wantNames: []string{"current", "a", "b", "c"}, wantNeed: 4},
		{name: "a sibling the snapshot holds is left out and lowers the need", minMember: 3, placed: placedMembers(1, "a"),
			members: []*v1.Pod{current, a, b, c}, wantNames: []string{"current", "b", "c"}, wantNeed: 2},
		{name: "a sibling bound to a node is left out", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{current, bound, a}, wantNames: []string{"current", "a"}, wantNeed: 2},
		{name: "a sibling being deleted is left out", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{current, leaving, a}, wantNames: []string{"current", "a"}, wantNeed: 2},
		{name: "a sibling that has finished is left out", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{current, finished, failed, a}, wantNames: []string{"current", "a"}, wantNeed: 2},
		{name: "a running sibling without a node is kept", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{running, current}, wantNames: []string{"current", "running"}, wantNeed: 2},
		{name: "the current member listed again is not a second template", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{current, listedAgain, a}, wantNames: []string{"current", "a"}, wantNeed: 2},
		{name: "more siblings than the gang needs are all kept", minMember: 2, placed: placedMembers(0),
			members: []*v1.Pod{current, a, b}, wantNames: []string{"current", "a", "b"}, wantNeed: 2},
		{name: "exactly the members the gang needs", minMember: 3, placed: placedMembers(0),
			members: []*v1.Pod{current, a, b}, wantNames: []string{"current", "a", "b"}, wantNeed: 3},
		{name: "members placed beyond the gang's wish leave one to place", minMember: 2, placed: placedMembers(3),
			members: []*v1.Pod{current, a}, wantNames: []string{"current", "a"}, wantNeed: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := &GangPack{podLister: fakeGangPodLister{pods: tt.members}}
			templates, need, status := g.gangTemplates(templateGang(tt.minMember), current, tt.placed)
			if status != nil {
				t.Fatalf("status = %v, want none", status)
			}
			if got := templateNames(templates); !slices.Equal(got, tt.wantNames) {
				t.Fatalf("templates = %v, want %v", got, tt.wantNames)
			}
			if need != tt.wantNeed {
				t.Fatalf("need = %d, want %d", need, tt.wantNeed)
			}
			if g.hasTemplatesIncomplete(templateGang(tt.minMember)) {
				t.Fatal("a complete set left an incomplete-set record")
			}
		})
	}
}

// TestGangTemplatesHoldAMemberWhoseSetIsShort holds that a member whose
// listed set is short of the need waits with one message, returns no
// templates, and leaves the record that the set was short.
func TestGangTemplatesHoldAMemberWhoseSetIsShort(t *testing.T) {
	current, a := namedMember("current"), namedMember("a")
	for _, tt := range []struct {
		name    string
		gang    gangInfo
		members []*v1.Pod
		want    string
	}{
		{name: "one sibling short", gang: templateGang(3), members: []*v1.Pod{current, a},
			want: "waiting for all PodGroup member templates for team/pf"},
		{name: "a lone member of a pair", gang: templateGang(2), members: []*v1.Pod{current},
			want: "waiting for all PodGroup member templates for team/pf"},
		{name: "a gang key without a namespace lists no siblings", gang: gangInfo{key: "pf", minMember: 2, topologyKey: testKey},
			members: []*v1.Pod{current, a}, want: "waiting for all PodGroup member templates for pf"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := &GangPack{podLister: fakeGangPodLister{pods: tt.members}}
			templates, need, status := g.gangTemplates(tt.gang, current, placedMembers(0))
			if templates != nil || need != 0 {
				t.Fatalf("templates = %v, need = %d, want none and 0", templateNames(templates), need)
			}
			if status.Code() != framework.Unschedulable || status.Message() != tt.want {
				t.Fatalf("status = %v, want Unschedulable %q", status, tt.want)
			}
			if !g.hasTemplatesIncomplete(tt.gang) {
				t.Fatal("the short set left no incomplete-set record")
			}
		})
	}
}

// TestGangTemplatesFailTheCycleWhenTheListFails holds that a lister error
// fails the cycle with that error and records nothing.
func TestGangTemplatesFailTheCycleWhenTheListFails(t *testing.T) {
	g := &GangPack{podLister: fakeGangPodLister{err: errors.New("pod-group index is missing")}}
	templates, need, status := g.gangTemplates(templateGang(2), namedMember("current"), placedMembers(0))
	if templates != nil || need != 0 {
		t.Fatalf("templates = %v, need = %d, want none and 0", templateNames(templates), need)
	}
	if status.Code() != framework.Error || status.Message() != "pod-group index is missing" {
		t.Fatalf("status = %v, want Error with the lister's text", status)
	}
	if g.hasTemplatesIncomplete(templateGang(2)) {
		t.Fatal("a failed list left an incomplete-set record")
	}
}

// TestGangTemplatesRequeueTheMembersHeldOnAShortSetOnce holds that the first
// complete set after a short one requeues the gang's other members, counts
// one activation and consumes the record; a later complete set requeues
// nobody, and a plugin without a scheduler handle keeps the record.
func TestGangTemplatesRequeueTheMembersHeldOnAShortSetOnce(t *testing.T) {
	current, held := namedMember("current"), namedMember("held")
	gang := templateGang(2)
	h := &fakeHandle{}
	g := &GangPack{handle: h, podLister: fakeGangPodLister{pods: []*v1.Pod{current}}}
	if _, _, status := g.gangTemplates(gang, current, placedMembers(0)); status.Code() != framework.Unschedulable {
		t.Fatalf("status of the short set = %v, want Unschedulable", status)
	}
	before := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerTemplatesComplete))

	g.podLister = fakeGangPodLister{pods: []*v1.Pod{current, held}}
	templates, need, status := g.gangTemplates(gang, current, placedMembers(0))
	if status != nil || need != 2 || !slices.Equal(templateNames(templates), []string{"current", "held"}) {
		t.Fatalf("complete set = %v, %d, %v; want current and held, 2, no status", templateNames(templates), need, status)
	}
	if h.activateCalls != 1 || len(h.activated) != 1 || h.activated["team/held"] == nil {
		t.Fatalf("activations = %d of %v, want one of team/held alone", h.activateCalls, h.activated)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerTemplatesComplete)) - before; d != 1 {
		t.Fatalf("activation counter moved by %v, want 1", d)
	}
	if g.hasTemplatesIncomplete(gang) {
		t.Fatal("the record outlived the requeue")
	}

	if _, _, status := g.gangTemplates(gang, current, placedMembers(0)); status != nil || h.activateCalls != 1 {
		t.Fatalf("a later complete set: status = %v, activations = %d; want none and still 1", status, h.activateCalls)
	}

	fresh := &GangPack{handle: &fakeHandle{}, podLister: fakeGangPodLister{pods: []*v1.Pod{current, held}}}
	if _, _, status := fresh.gangTemplates(gang, current, placedMembers(0)); status != nil || fresh.handle.(*fakeHandle).activateCalls != 0 {
		t.Fatalf("a complete set with no record: status = %v, activations = %d; want none and 0", status, fresh.handle.(*fakeHandle).activateCalls)
	}

	noHandle := &GangPack{podLister: fakeGangPodLister{pods: []*v1.Pod{current}}}
	noHandle.gangTemplates(gang, current, placedMembers(0))
	noHandle.podLister = fakeGangPodLister{pods: []*v1.Pod{current, held}}
	if templates, _, status := noHandle.gangTemplates(gang, current, placedMembers(0)); status != nil || len(templates) != 2 {
		t.Fatalf("without a handle = %v, %v; want two templates and no status", templateNames(templates), status)
	}
	if !noHandle.hasTemplatesIncomplete(gang) {
		t.Fatal("without a handle the record was consumed with nobody requeued")
	}
}

// A partly placed gang can lose room or members before the rest bind.

// A gang is one leader pod and its workers, and it serves only when every one
// of them runs. The tests below ask one question of the plugin: when the
// domain a gang was planned into can no longer take the rest of the gang, how
// many of its members are bound to a node? The stories about replaced members
// ask a second one: which nodes does the plugin keep from other pods for the
// gang, and what ends that? Each story runs one gang through PreFilter,
// Filter, Reserve, Permit and Unreserve on the stand-ins of
// helpers_test.go, with whole-node pods on two domains that each have
// room for exactly one such gang.

// domainFullReason is how the plugin refuses a member whose gang is kept in a
// domain that cannot take the members still to place. The controller reads
// these words to end the attempt sooner.
const domainFullReason = "cannot fit all remaining gang members"

// gangShape is one gang size and where a story changes it: first members are
// placed before room is lost, kept members stay when the others are replaced.
type gangShape struct{ size, first, kept int }

// gangShapes are three gang sizes: a leader with one, three or seven
// workers.
var gangShapes = []gangShape{{size: 2, first: 1, kept: 1}, {size: 4, first: 2, kept: 2}, {size: 8, first: 3, kept: 3}}

// depart removes a pod land put on a node, so the node has room again.
func (s *gangStory) depart(t *testing.T, node string, pod *v1.Pod) {
	t.Helper()
	if err := s.infos[node].RemovePod(klog.Background(), pod); err != nil {
		t.Fatalf("removing %s from %s: %v", pod.Name, node, err)
	}
}

// leave takes the node out of the cluster: the next cycle no longer sees it.
func (s *gangStory) leave(node string) {
	s.gone[node] = true
	kept := s.snapshot[:0]
	for _, info := range s.snapshot {
		if info.Node().Name != node {
			kept = append(kept, info)
		}
	}
	s.snapshot = kept
}

// gangDomain is the domain the plugin holds the gang in.
func (s *gangStory) gangDomain(t *testing.T) int {
	t.Helper()
	held, _, _, ok := s.plugin.assignments.GetOwned(fleetGangKey(0))
	for d := range s.names {
		if ok && held.Name == fleetDomainName(d) {
			return d
		}
	}
	t.Fatalf("the gang is held in no domain of the fleet (%+v, %v)", held, ok)
	return -1
}

// refused runs PreFilter for the member and fails unless the plugin refuses it
// with the reason the controller reads.
func (s *gangStory) refused(t *testing.T, member int) {
	t.Helper()
	s.refusedWith(t, member, domainFullReason)
}

// noPlanFullReason is how the plugin refuses a member of a gang it holds no
// plan for, when the domain of the gang's placed members cannot take the
// members still to place. The controller reads these words as well.
const noPlanFullReason = "cannot fit remaining gang members"

// refusedWith runs PreFilter for the member and fails unless the plugin
// refuses it with the reason.
func (s *gangStory) refusedWith(t *testing.T, member int, reason string) {
	t.Helper()
	_, status := s.plugin.PreFilter(context.Background(), newCycleState(), s.member(0, member), s.snapshot)
	if status.IsSuccess() || !strings.Contains(status.Message(), reason) {
		t.Fatalf("member %d: PreFilter = %v, want a refusal that says %q", member, status, reason)
	}
}

// reservedReason is how the plugin's Filter turns a pod outside the gang away
// from a node the gang's plan keeps for its members.
const reservedReason = "node is reserved for a forming gang"

// outsider is a whole-node pod outside every gang that this scheduler places.
func outsider() *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: fleetNamespace, Name: "outsider", UID: "outsider"},
		Spec: v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{gpu: resource.MustParse("4")},
		}}}},
	}
}

// freeNodes lists the nodes of the domain that are in the cluster and hold no
// pod.
func (s *gangStory) freeNodes(domain int) []string {
	var free []string
	for _, name := range s.names[domain] {
		if !s.gone[name] && len(s.infos[name].GetPods()) == 0 {
			free = append(free, name)
		}
	}
	return free
}

// wantNoRoomHeld fails unless the plugin holds no room for the gang: its plan
// keeps no member's place, and Filter lets a pod outside the gang take every
// free node of the domain, of which there must be one at least.
func (s *gangStory) wantNoRoomHeld(t *testing.T, domain int) {
	t.Helper()
	if members, _ := s.reserved(); members != 0 {
		t.Fatalf("the plugin holds room for %d member(s) of a gang it refuses, want none", members)
	}
	free := s.freeNodes(domain)
	if len(free) == 0 {
		t.Fatalf("domain %d has no free node to ask about", domain)
	}
	for _, name := range free {
		if status := s.plugin.Filter(context.Background(), newCycleState(), outsider(), s.entries[name]); !status.IsSuccess() {
			t.Fatalf("free node %s is closed to a pod outside the gang: %q", name, status.Message())
		}
	}
}

// wantRoomHeld fails unless the plugin holds room for that many members and
// Filter turns a pod outside the gang away from every free node of the
// domain, with the words an operator reads on that pod.
func (s *gangStory) wantRoomHeld(t *testing.T, domain, members int) {
	t.Helper()
	if got, held := s.reserved(); !held || got != members {
		t.Fatalf("room held for %d member(s) (held %v), want %d", got, held, members)
	}
	for _, name := range s.freeNodes(domain) {
		status := s.plugin.Filter(context.Background(), newCycleState(), outsider(), s.entries[name])
		if status.IsSuccess() || !strings.Contains(status.Message(), reservedReason) {
			t.Fatalf("free node %s: Filter = %v for a pod outside the gang, want a refusal that says %q", name, status, reservedReason)
		}
	}
}

// toGate runs the member's cycle, fails unless the gate holds the member, and
// returns how long the gate tells the framework to hold it.
func (s *gangStory) toGate(t *testing.T, member int) time.Duration {
	t.Helper()
	pod := s.member(0, member)
	state, node := s.reserveOne(pod)
	if node == "" {
		t.Fatalf("member %d found no node", member)
	}
	status, wait := s.plugin.Permit(context.Background(), state, pod, node)
	if !status.IsWait() {
		t.Fatalf("member %d: Permit = %v, want the gate to hold it", member, status)
	}
	s.handle.waiting[pod.UID] = &fleetWaitingPod{pod: pod, state: state, node: node}
	return wait
}

// gangTimeout is the timeout the gang's PodGroup carries.
func (s *gangStory) gangTimeout() time.Duration {
	return s.plugin.pgReader.(fleetReader)[fleetGangKey(0)].timeout
}

// restart is a scheduler restart: the plugin starts with an empty memory, and
// every member that waited at the gate is an unplaced pod again. Bound
// members stay on their nodes.
func (s *permitFleet) restart() {
	for uid, waiting := range s.handle.waiting {
		s.unassume(waiting.pod)
		delete(s.handle.waiting, uid)
	}
	s.handle = &fleetHandle{reads: &s.reads, waiting: map[types.UID]*fleetWaitingPod{}}
	s.plugin = &GangPack{
		handle: s.handle, topologyKey: testKey, standaloneDomainPacking: true,
		assignments: placement.New(), pgReader: s.plugin.pgReader, podLister: s.lister(),
	}
}

// replace deletes the listed members and creates them again under their
// names: each leaves its node, and a pod with a new UID takes its place in
// the gang.
func (s *gangStory) replace(members ...int) {
	key := fleetGangKey(0)
	for _, m := range members {
		old := s.byGang[key][m]
		s.unassume(old)
		delete(s.bound, old.UID)
		created := old.DeepCopy()
		created.UID = types.UID(fmt.Sprintf("%s-again", old.UID))
		created.DeletionTimestamp = nil
		s.byGang[key][m] = created
		for i, pod := range s.pods {
			if pod == old {
				s.pods[i] = created
			}
		}
	}
}

// collect runs the periodic assignment check while every pod of the gang is terminating.
func (s *gangStory) collect() {
	now := metav1.Now()
	for _, pod := range s.byGang[fleetGangKey(0)] {
		pod.DeletionTimestamp = &now
	}
	s.plugin.gcAssignments()
}

// roomLoss is one way the domain of a forming gang loses a free node.
type roomLoss struct {
	name string
	lose func(t *testing.T, s *gangStory, domain int)
}

// roomLosses are the losses the stories run. Neither is this scheduler's own
// doing, so the plugin learns of each from the node list of the next cycle.
var roomLosses = []roomLoss{
	{"a pod of another scheduler lands", func(t *testing.T, s *gangStory, domain int) { s.land(s.freeNode(t, domain)) }},
	{"a node leaves the cluster", func(t *testing.T, s *gangStory, domain int) { s.leave(s.freeNode(t, domain)) }},
}

// formsThenLosesRoom takes a gang with no member placed through the loss of
// room. Its first members are placed and wait at the gate, then the gang's
// domain loses a free node the rest need. The plugin refuses the next member,
// binds nobody and keeps the room it still holds for the gang. When the gang's
// timeout passes, every waiting member goes back and the gang is held in no
// domain. Planned again, the gang binds whole in the other domain, which had
// room all along.
func (s *gangStory) formsThenLosesRoom(t *testing.T, shape gangShape, loss roomLoss) {
	s.schedule(t, cycleWaiting, memberRange(0, shape.first)...)
	first := s.gangDomain(t)
	loss.lose(t, s, first)

	s.refused(t, shape.first)
	s.wantPlaced(t, 0, shape.first)
	if members, held := s.reserved(); !held || members != shape.size-shape.first {
		t.Fatalf("room held for %d member(s) (held %v), want %d", members, held, shape.size-shape.first)
	}

	s.gateTimesOut(t)
	s.wantPlaced(t, 0, 0)
	if _, held := s.reserved(); held {
		t.Fatal("the gang is still held in its domain after its timeout passed")
	}

	s.scheduleWhole(t)
	if second := s.gangDomain(t); second == first {
		t.Fatalf("the gang bound in domain %d again, want the domain with room for all of it", second)
	}
}

// TestGangFormingInADomainThatLosesRoom: a new gang whose domain loses room
// after its first members were placed binds nobody there. It binds whole in
// the other domain once its timeout has passed (see formsThenLosesRoom).
func TestGangFormingInADomainThatLosesRoom(t *testing.T) {
	for _, shape := range gangShapes {
		for _, loss := range roomLosses {
			t.Run(fmt.Sprintf("gang of %d/%s", shape.size, loss.name), func(t *testing.T) {
				newGangStory(t, shape.size).formsThenLosesRoom(t, shape, loss)
			})
		}
	}
}

// TestGangWhoseLastMembersAreHeldBack: the first members of a new gang wait at
// the gate and the others never reach the scheduler. The plugin binds nobody
// and keeps every node of the domain from other pods. When the gang's timeout
// passes, the waiting members go back and the domain is open again.
func TestGangWhoseLastMembersAreHeldBack(t *testing.T) {
	for _, shape := range gangShapes {
		t.Run(fmt.Sprintf("gang of %d", shape.size), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.schedule(t, cycleWaiting, memberRange(0, shape.first)...)
			free := s.freeNode(t, s.gangDomain(t))
			node := s.infos[free].Node()
			if !s.plugin.assignments.BlocksNode(node.Name, node.Labels) {
				t.Fatalf("node %s of the gang's domain is open to other pods while the gang forms", free)
			}

			s.gateTimesOut(t)
			s.wantPlaced(t, 0, 0)
			if _, held := s.reserved(); held || s.plugin.assignments.BlocksNode(node.Name, node.Labels) {
				t.Fatalf("the gang still holds its domain after its timeout passed (held %v)", held)
			}
		})
	}
}

// A rebuilt gang makes a fresh reservation. Its members wait together if
// their domain loses a free node while they are entering the gate.
func TestGangRebuiltUnderItsPodGroup(t *testing.T) {
	for _, shape := range gangShapes {
		for _, loss := range roomLosses {
			t.Run(fmt.Sprintf("gang of %d/%s", shape.size, loss.name), func(t *testing.T) {
				s := newGangStory(t, shape.size)
				s.scheduleWhole(t)
				s.replace(memberRange(0, shape.size)...)
				s.formsThenLosesRoom(t, shape, loss)
			})
		}
	}
}

// The first members of a rebuilt gang wait together even when the collector
// ran while all its old pods were terminating.
func TestGangRebuiltAfterTheCollectorRan(t *testing.T) {
	for _, shape := range gangShapes {
		t.Run(fmt.Sprintf("gang of %d", shape.size), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.scheduleWhole(t)
			s.collect()
			s.replace(memberRange(0, shape.size)...)

			s.schedule(t, cycleWaiting, memberRange(0, shape.first)...)
			s.wantPlaced(t, 0, shape.first)
			if members, held := s.reserved(); !held || members != shape.size-shape.first {
				t.Fatalf("room held for %d member(s) (held %v), want %d", members, held, shape.size-shape.first)
			}
		})
	}
}

// TestGangWhoseMembersAreReplaced: a gang binds whole, then several of its
// members are deleted and created again while the others keep running, as
// happens when kubelets refuse pods the scheduler has just bound.
//
// The plugin's plan says every member landed, so the plugin drops it and plans
// the gang again in the domain of the members it kept. The first replacement
// waits at the gate, with room held for the other replacements. A pod of
// another scheduler then takes a free node: the plugin refuses the next
// replacement and binds none. When the node is free again the replacements
// are placed one by one, and they bind together once the last has a node.
func TestGangWhoseMembersAreReplaced(t *testing.T) {
	for _, shape := range gangShapes {
		if shape.size-shape.kept < 2 {
			continue
		}
		t.Run(fmt.Sprintf("gang of %d keeps %d", shape.size, shape.kept), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.scheduleWhole(t)
			domain := s.gangDomain(t)
			s.replace(memberRange(shape.kept, shape.size)...)

			s.schedule(t, cycleWaiting, shape.kept)
			s.wantPlaced(t, shape.kept, 1)
			if members, held := s.reserved(); !held || members != shape.size-shape.kept-1 {
				t.Fatalf("room held for %d member(s) (held %v), want %d", members, held, shape.size-shape.kept-1)
			}

			node := s.freeNode(t, domain)
			other := s.land(node)
			s.refused(t, shape.kept+1)
			s.wantPlaced(t, shape.kept, 1)

			s.depart(t, node, other)
			s.schedule(t, cycleWaiting, memberRange(shape.kept+1, shape.size-1)...)
			s.schedule(t, cycleBound, shape.size-1)
			s.wantPlaced(t, shape.size, 0)
		})
	}
}

// TestGangThatLosesAKeptMemberWhileReplacementsWait: several members of a
// bound gang are replaced and the first replacement waits at the gate. One of
// the members the gang kept is then deleted and created again. The plan
// counted that member as placed when it was made, so it holds room for the
// replacements only. The gate opens when the last of them has a node: all but
// one member are bound while that one is not placed. It then binds alone, the
// way a gang short of one member takes it back.
func TestGangThatLosesAKeptMemberWhileReplacementsWait(t *testing.T) {
	for _, shape := range gangShapes {
		if shape.size-shape.kept < 2 {
			continue
		}
		t.Run(fmt.Sprintf("gang of %d keeps %d", shape.size, shape.kept), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.scheduleWhole(t)
			s.replace(memberRange(shape.kept, shape.size)...)
			s.schedule(t, cycleWaiting, shape.kept)

			s.replace(0)
			s.schedule(t, cycleWaiting, memberRange(shape.kept+1, shape.size-1)...)
			s.schedule(t, cycleBound, shape.size-1)
			s.wantPlaced(t, shape.size-1, 0)

			s.schedule(t, cycleBound, 0)
			s.wantPlaced(t, shape.size, 0)
		})
	}
}

// TestGangShortOfOneMemberTakesItBack: one member of a bound gang is deleted
// and created again. The gang is whole as soon as that member lands, so the
// plugin binds it at once: it does not wait at the gate, and the gang keeps
// the plan it has.
func TestGangShortOfOneMemberTakesItBack(t *testing.T) {
	for _, shape := range gangShapes {
		t.Run(fmt.Sprintf("gang of %d", shape.size), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.scheduleWhole(t)
			_, plan, _, _ := s.plugin.assignments.GetOwned(fleetGangKey(0))
			s.replace(shape.size - 1)

			s.schedule(t, cycleBound, shape.size-1)
			s.wantPlaced(t, shape.size, 0)
			if _, now, _, _ := s.plugin.assignments.GetOwned(fleetGangKey(0)); now != plan {
				t.Fatalf("the gang was planned again for one member: plan %d, then %d", plan, now)
			}
		})
	}
}

// eachGangWithMembersReplaced runs the story on every gang shape that can
// lose two members or more while others stay. The story starts from a gang
// that bound whole and then had all but its kept members deleted and created
// again, and it gets the domain the gang sits in.
func eachGangWithMembersReplaced(t *testing.T, story func(t *testing.T, s *gangStory, shape gangShape, domain int)) {
	for _, shape := range gangShapes {
		if shape.size-shape.kept < 2 {
			continue
		}
		t.Run(fmt.Sprintf("gang of %d keeps %d", shape.size, shape.kept), func(t *testing.T) {
			s := newGangStory(t, shape.size)
			s.scheduleWhole(t)
			domain := s.gangDomain(t)
			s.replace(memberRange(shape.kept, shape.size)...)
			story(t, s, shape, domain)
		})
	}
}

// TestGangThatCannotPlaceItsReplacementsHoldsNoRoom: several members of a
// bound gang are replaced, and a pod of another scheduler takes one of the
// nodes they left. The domain has room for all the replacements but one. The
// plugin refuses each replacement and holds no room for them: every free node
// of the domain stays open to a pod outside the gang. That is so while the
// plugin still has the gang's plan, after its periodic release ran, and after
// a scheduler restart, when it has no plan for the gang. Once the node is
// free again the replacements wait at the gate and bind together.
func TestGangThatCannotPlaceItsReplacementsHoldsNoRoom(t *testing.T) {
	eachGangWithMembersReplaced(t, func(t *testing.T, s *gangStory, shape gangShape, domain int) {
		node := s.freeNode(t, domain)
		other := s.land(node)

		s.refused(t, shape.kept)
		s.wantNoRoomHeld(t, domain)
		s.plugin.gcAssignments()
		s.refused(t, shape.kept+1)
		s.wantNoRoomHeld(t, domain)
		if _, held := s.reserved(); !held {
			t.Fatal("the plugin dropped the plan of a gang whose replacements it refuses")
		}

		s.restart()
		s.refusedWith(t, shape.kept, noPlanFullReason)
		s.wantNoRoomHeld(t, domain)

		s.depart(t, node, other)
		s.schedule(t, cycleWaiting, memberRange(shape.kept, shape.size-1)...)
		s.schedule(t, cycleBound, shape.size-1)
		s.wantPlaced(t, shape.size, 0)
	})
}

// TestGangWhoseReplacementWaitsHoldsRoomUntilItsTimeout: several members of a
// bound gang are replaced and the domain has room for all of them. The first
// replacement waits at the gate for the gang's timeout, the one its PodGroup
// carries. While it waits the plugin holds room for the other replacements
// and keeps every free node of the domain from pods outside the gang. A pod of
// another scheduler then takes a free node, and the plugin refuses the next
// replacement. When the timeout passes, the waiting replacement goes back and
// the plugin holds nothing: the gang cannot place its replacements, so every
// free node of the domain is open again and stays open.
func TestGangWhoseReplacementWaitsHoldsRoomUntilItsTimeout(t *testing.T) {
	eachGangWithMembersReplaced(t, func(t *testing.T, s *gangStory, shape gangShape, domain int) {
		others := shape.size - shape.kept - 1
		if wait := s.toGate(t, shape.kept); wait != s.gangTimeout() {
			t.Fatalf("the gate holds the replacement for %s, want the gang's timeout of %s", wait, s.gangTimeout())
		}
		s.wantRoomHeld(t, domain, others)

		s.land(s.freeNode(t, domain))
		s.refused(t, shape.kept+1)
		s.wantPlaced(t, shape.kept, 1)
		s.wantRoomHeld(t, domain, others)

		s.gateTimesOut(t)
		s.wantPlaced(t, shape.kept, 0)
		s.wantNoRoomHeld(t, domain)
		s.refusedWith(t, shape.kept, noPlanFullReason)
		s.wantNoRoomHeld(t, domain)
	})
}

// TestGangRebuiltAfterItsReplacementsCouldNotFit: several members of a bound
// gang are replaced and cannot all be placed, so the plugin refuses them and
// holds no room. The whole gang is then deleted and created again, and its
// domain has room for all of it. The replacements wait at the gate until
// every member has a node, then bind together.
func TestGangRebuiltAfterItsReplacementsCouldNotFit(t *testing.T) {
	eachGangWithMembersReplaced(t, func(t *testing.T, s *gangStory, shape gangShape, domain int) {
		node := s.freeNode(t, domain)
		other := s.land(node)
		s.refused(t, shape.kept)

		s.depart(t, node, other)
		s.replace(memberRange(0, shape.size)...)
		s.scheduleWhole(t)
	})
}

// TestGangPlannedAgainRequeuesOnlyItsOwnMembers: a forming gang holds a
// domain, and its reservation has turned a pod outside every gang away. A
// second gang that bound whole is then rebuilt under its PodGroup. The plan
// the plugin drops for the rebuilt gang held no room, so the pod that waits
// on the first gang's reservation is not requeued. The pass requeues members
// of the rebuilt gang and nobody else.
func TestGangPlannedAgainRequeuesOnlyItsOwnMembers(t *testing.T) {
	s := &gangStory{permitFleet: newPermitFleet(t, fleetShape{domains: 2, gangSize: 2, gangs: 2}), size: 2, gone: map[string]bool{}}
	s.scheduleWhole(t)
	if got := s.scheduleOne(s.member(1, 0)); got != cycleWaiting {
		t.Fatalf("the first member of the forming gang ended its cycle in %d, want it at the gate", got)
	}
	turnedAway := false
	for _, entry := range s.snapshot {
		status := s.plugin.Filter(context.Background(), newCycleState(), outsider(), entry)
		turnedAway = turnedAway || strings.Contains(status.Message(), reservedReason)
	}
	if !turnedAway {
		t.Fatal("the forming gang's reservation turned the pod outside every gang away from no node")
	}

	s.replace(0, 1)
	s.handle.activated = nil
	s.schedule(t, cycleWaiting, 0)
	for _, pod := range s.handle.activated {
		if pod.Labels[podGroupLabel] != fleetGangName(0) {
			t.Fatalf("the pass of the rebuilt gang requeued %s, a pod its plan never kept out", pod.Name)
		}
	}
}

// A rebuilt gang needs enough room for its returning members.

func fullGangFleet(t *testing.T) *permitFleet {
	t.Helper()
	f := newPermitFleet(t, fleetShape{domains: 3, gangSize: 4, gangs: 5})
	for g := 5; g < 22; g++ {
		f.addGang(g, 2)
	}
	for g := range 22 {
		if !f.placeTogether(f.byGang[fleetGangKey(g)]) {
			t.Fatalf("gang %d could not take its initial place", g)
		}
	}
	f.checkBoundGangs()
	return f
}

type gangBatch struct {
	*permitFleet
	old     map[string][]*v1.Pod
	pending []string
}

// Alternate the small gangs between the two domains outside the four-pod gang's domain.
func (b *gangBatch) start(small int) []*v1.Pod {
	var deleting []*v1.Pod
	now := metav1.Now()
	batch := []struct{ gang, domain int }{{0, 0}, {6, 1}, {13, 2}, {7, 1}, {14, 2}}
	for _, group := range batch[:1+small] {
		g := group.gang
		key := fleetGangKey(g)
		node := b.assumed[b.member(g, 0).UID]
		if got := b.infos[node].Node().Labels[testKey]; got != fleetDomainName(group.domain) {
			b.tb.Fatalf("gang %d bound in %q, want domain %d before the rollout", g, got, group.domain)
		}
		b.old[key] = slices.Clone(b.byGang[key])
		for _, pod := range b.old[key] {
			pod.DeletionTimestamp = &now
			deleting = append(deleting, pod)
		}
	}
	return deleting
}

func (b *gangBatch) placePending() {
	b.pending = slices.DeleteFunc(b.pending, func(key string) bool {
		return b.placeTogether(b.byGang[key])
	})
}

func (f *permitFleet) freeNodesByDomain() []int {
	counts := map[string]int{}
	for _, info := range f.snapshot {
		if len(info.GetPods()) == 0 {
			counts[info.Node().Labels[testKey]]++
		}
	}
	free := make([]int, f.shape.domains)
	for domain := range free {
		free[domain] = counts[fleetDomainName(domain)]
	}
	return free
}

// A replacement appears as soon as its last old pod is gone. Every deletion lets waiting gangs try again.
func (b *gangBatch) roll(order []int, deleting []*v1.Pod, collectAt int, trace *strings.Builder) {
	if collectAt == 0 {
		b.plugin.gcAssignments()
	}
	for i, index := range order {
		pod := deleting[index]
		key := pod.Namespace + "/" + pod.Labels[podGroupLabel]
		b.removeMember(pod)
		if i+1 == collectAt {
			b.plugin.gcAssignments()
		}
		if len(b.byGang[key]) == 0 {
			b.replaceGang(key, b.old[key])
			b.pending = append(b.pending, key)
		}
		b.placePending()
		if trace != nil {
			fmt.Fprintf(trace, "pass %d removed %s, cleanup %t, bound %d, free nodes %v\n",
				i+1, pod.UID, i+1 == collectAt, len(b.bound), b.freeNodesByDomain())
		}
	}
	b.placePending()
}

func runGangBatch(t *testing.T, small int, order []int, collectAt int, trace *strings.Builder) bool {
	t.Helper()
	b := gangBatch{permitFleet: fullGangFleet(t), old: map[string][]*v1.Pod{}}
	deleting := b.start(small)
	b.roll(order, deleting, collectAt, trace)
	if len(b.pending) == 0 {
		b.checkBoundGangs()
		return true
	}
	for _, key := range b.pending {
		_, status := b.plugin.PreFilter(t.Context(), newCycleState(), b.byGang[key][0], b.snapshot)
		if want := "no domain has room for gang " + key; status.Message() != want {
			t.Fatalf("waiting gang: got %v, want %q", status, want)
		}
		if trace != nil {
			fmt.Fprintln(trace, status.Message())
		}
	}
	return false
}

func TestRebuiltGangsFitInTheirDomains(t *testing.T) {
	const orders = 2048
	for _, small := range []int{3, 4} {
		t.Run(fmt.Sprintf("%d_gangs_of_two", small), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, 2))
			failedOrders := 0
			for range orders {
				order := rng.Perm(4 + 2*small)
				collectAt := rng.IntN(len(order) + 2) // zero before any removal, or after one, or never
				if runGangBatch(t, small, order, collectAt, nil) {
					continue
				}
				if failedOrders == 0 {
					var trace strings.Builder
					runGangBatch(t, small, order, collectAt, &trace)
					t.Logf("first order with no fitting domain, cleanup after %d removals:\n%s", collectAt, trace.String())
				}
				failedOrders++
			}
			t.Logf("%d of %d deletion orders ended with a gang that fits nowhere", failedOrders, orders)
			if failedOrders > 0 {
				t.Fail()
			}
		})
	}
}

// A gang keeps its domain through termination and through a cleanup with no pods at all.
func emptyGang(t *testing.T, size int) (*gangStory, int, []*v1.Pod) {
	t.Helper()
	s := newGangStory(t, size)
	s.scheduleWhole(t)
	domain := s.gangDomain(t)
	s.collect()
	if s.gangDomain(t) != domain {
		t.Fatal("the gang lost its domain while its pods were terminating")
	}
	old := s.removeGang(0)
	s.plugin.gcAssignments()
	if s.gangDomain(t) != domain {
		t.Fatal("the PodGroup lost its domain while it had no pods")
	}
	s.wantNoRoomHeld(t, domain)
	return s, domain, old
}

func TestRebuiltGangReservesItsDomainAndBindsTogether(t *testing.T) {
	s, domain, old := emptyGang(t, 4)
	key := fleetGangKey(0)
	_, oldAttempt, _, _ := s.plugin.assignments.GetOwned(key)
	// The extra free node makes the other domain a tighter fit for the four pods.
	extra := s.names[domain][s.size]
	s.depart(t, extra, s.infos[extra].GetPods()[0].GetPod())
	s.replaceGang(key, old)
	state := newCycleState()
	if _, status := s.plugin.PreFilter(t.Context(), state, s.member(0, 0), s.snapshot); !status.IsSuccess() {
		t.Fatal(status)
	}
	plan := readAssignment(state)
	if plan.domain != fleetDomainName(domain) || plan.commitment == oldAttempt || plan.soleFit {
		t.Fatalf("expected a fresh reservation in domain %d with a second domain available, got %+v", domain, plan)
	}
	s.wantRoomHeld(t, domain, 4)
	for member := range 3 {
		s.schedule(t, cycleWaiting, member)
		s.wantPlaced(t, 0, member+1)
	}
	s.schedule(t, cycleBound, 3)
	s.checkDrained()
}

func TestRebuiltGangPlansAroundALostNode(t *testing.T) {
	s, domain, old := emptyGang(t, 4)
	s.leave(s.freeNode(t, domain))
	s.replaceGang(fleetGangKey(0), old)
	s.scheduleWhole(t)
	if s.gangDomain(t) == domain {
		t.Fatal("the rebuilt gang landed in the domain with only three nodes available")
	}
	s.checkDrained()
}

func TestRebuiltGangCanLeaveADomainFreedByPreemption(t *testing.T) {
	s := newGangStory(t, 4)
	now := time.Unix(0, 0)
	s.plugin.now = func() time.Time { return now }
	gang, found := resolveGang(s.member(0, 0), s.plugin.pgReader, testKey)
	if !found {
		t.Fatal("missing PodGroup")
	}
	if _, ok := s.plugin.assignments.Hold(gang.placementGang(), fleetDomainName(0), s.size, s.names[0], now.Add(gang.timeout)); !ok {
		t.Fatal("could not hold the domain for the original gang")
	}
	s.scheduleWhole(t)
	old := s.removeGang(0)
	s.plugin.gcAssignments()
	s.leave(s.freeNode(t, 0))
	s.replaceGang(gang.key, old)
	if _, status := s.plugin.PreFilter(t.Context(), newCycleState(), s.member(0, 0), s.snapshot); !status.IsSuccess() {
		t.Fatalf("the original gang bound and another domain fits its replacements: %s", status.Message())
	}
	s.scheduleWhole(t)
	if s.gangDomain(t) == 0 {
		t.Fatal("the completed eviction held the replacement gang in a domain with only three free nodes")
	}
	s.checkDrained()
}

func TestLostNodeLeavesTooLittleRoomInEachDomain(t *testing.T) {
	s, domain, old := emptyGang(t, 4)
	s.leave(s.freeNode(t, domain))
	for range 3 {
		s.land(s.freeNode(t, 1-domain))
	}
	s.replaceGang(fleetGangKey(0), old)
	requireNoDomain(t, s.permitFleet, 0)
	if len(s.freeNodes(domain)) != 3 || len(s.freeNodes(1-domain)) != 1 {
		t.Fatal("expected four free nodes split across the two domains")
	}
}

func TestLargerGangNeedsRoomForItsNewMemberCount(t *testing.T) {
	s, domain, old := emptyGang(t, 2)
	// Only the second domain gains a third free node.
	extra := s.names[1-domain][s.size]
	s.depart(t, extra, s.infos[extra].GetPods()[0].GetPod())
	s.size++
	key := fleetGangKey(0)
	reader := s.plugin.pgReader.(fleetReader)
	facts := reader[key]
	facts.minMember = s.size
	reader[key] = facts
	s.replaceGang(key, append(old, fleetPod(0, 2)))
	s.scheduleWhole(t)
	if s.gangDomain(t) == domain {
		t.Fatal("the gang grew to three pods and returned to a domain with only two free nodes")
	}
	s.checkBoundGangs()
}

func TestOnePodRebuildRespectsAnotherGangsReservation(t *testing.T) {
	s, domain, old := emptyGang(t, 2)
	s.addGang(1, 2)
	if got := s.scheduleOne(s.member(1, 0)); got != cycleWaiting {
		t.Fatal("expected the first pod of the other gang to wait for its sibling")
	}
	key := fleetGangKey(0)
	reader := s.plugin.pgReader.(fleetReader)
	facts := reader[key]
	facts.minMember = 1
	reader[key] = facts
	s.replaceGang(key, old[:1])
	if s.scheduleOne(s.member(0, 0)) != cycleUnschedulable {
		t.Fatal("the one-pod gang must wait while the other gang needs its last node")
	}
	if s.scheduleOne(s.member(1, 1)) != cycleBound {
		t.Fatal("the other gang lost the place it reserved for its sibling")
	}
	if !s.placeTogether(s.byGang[key]) || s.gangDomain(t) == domain {
		t.Fatal("the one-pod gang must use the domain outside the other gang's bound pods")
	}
	s.checkBoundGangs()
}

func TestMigratingGangAvoidsItsExcludedNode(t *testing.T) {
	s, domain, old := emptyGang(t, 4)
	key := fleetGangKey(0)
	s.replaceGang(key, old)
	excluded := s.freeNode(t, domain)
	for _, pod := range s.byGang[key] {
		pod.Spec.Affinity = &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
				MatchExpressions: []v1.NodeSelectorRequirement{{Key: v1.LabelHostname, Operator: v1.NodeSelectorOpNotIn, Values: []string{excluded}}},
			}}},
		}}
	}
	s.scheduleWhole(t)
	s.checkDrained()
	for _, pod := range s.byGang[key] {
		if s.assumed[pod.UID] == excluded {
			t.Fatalf("%s bound to excluded node %s", pod.Name, excluded)
		}
	}
}

func TestEmptyGangLosesItsDomainWhenItsPodGroupIsGone(t *testing.T) {
	for _, change := range []string{"deleted", "recreated"} {
		t.Run(change, func(t *testing.T) {
			s, _, _ := emptyGang(t, 2)
			key := fleetGangKey(0)
			reader := s.plugin.pgReader.(fleetReader)
			facts := reader[key]
			delete(reader, key)
			if change == "recreated" {
				facts.uid += "-next"
				reader[key] = facts
			}
			s.plugin.gcAssignments()
			if _, _, _, found := s.plugin.assignments.GetOwned(key); found {
				t.Fatalf("the %s PodGroup still has the old assignment", change)
			}
		})
	}
}

func requireNoDomain(t *testing.T, f *permitFleet, g int) {
	t.Helper()
	key := fleetGangKey(g)
	for _, pod := range f.byGang[key] {
		_, status := f.plugin.PreFilter(t.Context(), newCycleState(), pod, f.snapshot)
		if status.Message() != "no domain has room for gang "+key || f.bound[pod.UID] {
			t.Fatalf("%s: status %v, bound %t", pod.Name, status, f.bound[pod.UID])
		}
	}
	if _, _, _, assigned := f.plugin.assignments.GetOwned(key); assigned {
		t.Fatal("a gang that fits nowhere kept an assignment")
	}
}

func TestANewGangCanTakeTheNodesAnAbsentGangNeeds(t *testing.T) {
	f := fullGangFleet(t)
	key := fleetGangKey(0)
	old := f.removeGang(0)
	f.plugin.gcAssignments()
	domain, _, reserved, found := f.plugin.assignments.GetOwned(key)
	if !found || reserved != 0 {
		t.Fatalf("absent gang has an assignment: %t, nodes reserved: %d", found, reserved)
	}
	f.addGang(22, 2)
	if !f.placeTogether(f.byGang[fleetGangKey(22)]) {
		t.Fatal("the new gang could not take two free nodes")
	}
	if got, _ := assignedDomain(f.plugin.assignments, fleetGangKey(22)); got != domain.Name {
		t.Fatalf("new gang landed in %q, want %q", got, domain.Name)
	}
	f.removeGang(6)
	delete(f.plugin.pgReader.(fleetReader), fleetGangKey(6))
	f.replaceGang(key, old)
	requireNoDomain(t, f, 0)
	if free := f.freeNodesByDomain(); !slices.Equal(free, []int{2, 2, 0}) {
		t.Fatalf("free nodes = %v, want two pairs of nodes in different domains", free)
	}
}

func TestSchedulerRestartCanSplitTheRoomForAReturningGang(t *testing.T) {
	b := gangBatch{permitFleet: fullGangFleet(t), old: map[string][]*v1.Pod{}}
	deleting := b.start(1)
	b.removeMember(deleting[0])
	b.restart()
	// The gang of two returns when each domain has two free nodes.
	b.roll([]int{1, 4, 5, 2, 3}, deleting, 0, nil)
	requireNoDomain(t, b.permitFleet, 0)
	if free := b.freeNodesByDomain(); !slices.Equal(free, []int{2, 2, 0}) {
		t.Fatalf("free nodes = %v, want two pairs of nodes in different domains", free)
	}
}

func TestReturningGangsShareOneDomainAtTheGate(t *testing.T) {
	f := fullGangFleet(t)
	large := slices.Clone(f.byGang[fleetGangKey(0)])
	f.removeMember(large[0])
	f.removeMember(large[1])
	// Two returning gangs share the second domain. Both sets of old pods leave
	// before either replacement finishes entering the gate.
	for _, g := range []int{6, 7} {
		old := f.removeGang(g)
		f.replaceGang(fleetGangKey(g), old)
	}
	if f.scheduleOne(f.member(6, 0)) != cycleWaiting {
		t.Fatal("expected the first gang to reserve its domain while its sibling arrives")
	}
	if !f.placeTogether(f.byGang[fleetGangKey(7)]) {
		t.Fatal("the second gang should fit beside the first gang at the gate")
	}
	if d, _ := assignedDomain(f.plugin.assignments, fleetGangKey(7)); d != fleetDomainName(1) {
		t.Fatalf("the second gang took %s, want its previous domain", d)
	}
	if f.scheduleOne(f.member(6, 1)) != cycleBound {
		t.Fatal("the first gang lost its reservation")
	}
	f.removeMember(large[2])
	f.removeMember(large[3])
	f.replaceGang(fleetGangKey(0), large)
	if free := f.freeNodesByDomain(); !slices.Equal(free, []int{4, 0, 0}) {
		t.Fatalf("free nodes = %v, want four nodes together for the returning gang", free)
	}
	if !f.placeTogether(f.byGang[fleetGangKey(0)]) {
		t.Fatal("the gang of four could not return after both gangs of two took their own nodes")
	}
	f.checkBoundGangs()
}

// A pod with a node name already belongs to that node's domain when the scheduler sees its siblings.
func TestRebuiltGangJoinsItsPlacedMember(t *testing.T) {
	for _, size := range []int{2, 4} {
		t.Run(fmt.Sprintf("%d members", size), func(t *testing.T) {
			s := newGangStory(t, size)
			s.scheduleWhole(t)
			previous := s.gangDomain(t)
			old := s.removeGang(0)
			s.plugin.gcAssignments()
			s.replaceGang(fleetGangKey(0), old)

			member := s.member(0, 0)
			node := s.freeNode(t, 1-previous)
			member.Spec.NodeName = node
			s.infos[node].AddPod(member)
			s.assumed[member.UID] = node
			s.bound[member.UID] = true
			if size > 2 {
				for _, name := range s.freeNodes(previous) {
					s.land(name)
				}
			}
			s.schedule(t, cycleWaiting, memberRange(1, size-1)...)
			s.schedule(t, cycleBound, size-1)
			s.checkDrained()
		})
	}
}

package gangpack

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

func TestPostFilter_EveryCandidateFailedBeforeReserve_ReleasesAndRejectsSiblings(t *testing.T) {
	sibling := &fakeWaitingPod{pod: gangPod("team", "pf")}
	g := &GangPack{handle: &fakeHandle{waiting: []framework.WaitingPod{sibling}}, assignments: placement.New()}
	_, id, _ := g.assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey}, topology.FreeByDomain{"a": 2}, nil, 2)
	g.rememberAttempt(sibling.pod, id)
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey, timeout: time.Minute}, id)

	_, status := g.PostFilter(context.Background(), state, gangPod("team", "pf"), nil)
	if status.Code() != framework.Unschedulable {
		t.Fatalf("PostFilter = %v, want Unschedulable", status)
	}
	if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
		t.Fatal("assignment leaked after every candidate failed before Reserve")
	}
	if !sibling.rejected {
		t.Fatal("waiting sibling must unwind with the failed member")
	}
}

func TestPostFilter_DomainFailed_NextAssignmentSkipsIt(t *testing.T) {
	g := &GangPack{handle: &fakeHandle{}, assignments: placement.New()}
	gang := gangInfo{key: "team/pf", uid: "uid-1", minMember: 1, topologyKey: testKey, timeout: time.Minute}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")),
		nodeInfo(gpuNode("b1", "b", "4")),
	}
	first := newCycleState()
	_, status := g.assignGangDomain(first, nodes, gang, gangGPUPod("team", "pf", "4"))
	if !status.IsSuccess() || readAssignment(first).domain != "a" {
		t.Fatalf("first assignment = %+v, %v, want domain a", readAssignment(first), status)
	}
	g.PostFilter(context.Background(), first, gangPod("team", "pf"), nil)

	retry := newCycleState()
	_, status = g.assignGangDomain(retry, nodes, gang, gangGPUPod("team", "pf", "4"))
	if !status.IsSuccess() || readAssignment(retry).domain != "b" {
		t.Fatalf("retry assignment = %+v, %v, want domain b after a failed", readAssignment(retry), status)
	}
}

func TestPostFilter_PartialReserveThenSecondFailure_KeepsBothDomainsFailed(t *testing.T) {
	g := &GangPack{handle: &fakeHandle{}, assignments: placement.New()}
	gang := gangInfo{key: "team/pf", uid: "uid-1", minMember: 2, topologyKey: testKey, timeout: time.Minute}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")), nodeInfo(gpuNode("a2", "a", "4")),
		nodeInfo(gpuNode("b1", "b", "4")), nodeInfo(gpuNode("b2", "b", "4")),
	}
	first := newCycleState()
	g.assignGangDomain(first, nodes, gang, gangGPUPod("team", "pf", "4"))
	if readAssignment(first).domain != "a" {
		t.Fatalf("first domain = %q, want a", readAssignment(first).domain)
	}
	g.PostFilter(context.Background(), first, gangPod("team", "pf"), nil)

	second := newCycleState()
	g.assignGangDomain(second, nodes, gang, gangGPUPod("team", "pf", "4"))
	if readAssignment(second).domain != "b" {
		t.Fatalf("second domain = %q, want b", readAssignment(second).domain)
	}
	g.Reserve(context.Background(), second, gangPod("team", "pf"), "b1")
	filtered, _ := g.withoutFailedDomains(gang, topology.FreeByDomain{"a": 2, "b": 2})
	if _, present := filtered["a"]; present {
		t.Fatal("partial Reserve cleared failed domain a before the commitment drained")
	}
	g.PostFilter(context.Background(), second, gangPod("team", "pf"), nil)
	filtered, _ = g.withoutFailedDomains(gang, topology.FreeByDomain{"a": 2, "b": 2})
	if len(filtered) != 0 {
		t.Fatalf("failed domains after a then b = %v, want both excluded", filtered)
	}
}

// An assigned member another Filter vetoes is activated when the release records
// a domain new to its gang: no event covers that retry, and a worker held back by
// its affinity to the unplaced leader cannot plan the next domain for it.
func TestPostFilter_AssignedMemberVetoed_ActivatesItToPlanNextDomain(t *testing.T) {
	ctx := context.Background()
	leader, worker := leaderMember("pf-leader"), workerMember("pf-worker")
	for _, p := range []*v1.Pod{leader, worker} {
		p.Spec.Containers[0].Resources.Requests[gpu] = resource.MustParse("1")
	}
	h := &fakeHandle{}
	g := &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute}},
		podLister:   fakeGangPodLister{pods: []*v1.Pod{leader, worker}},
	}
	// Two single-node domains, each with room for the whole gang: best-fit ties
	// and takes the lowest name first.
	nodes := []framework.NodeInfo{nodeInfo(gpuNode("x", "x", "4")), nodeInfo(gpuNode("y", "y", "4"))}

	first := newCycleState()
	if _, st := g.PreFilter(ctx, first, leader, nodes); !st.IsSuccess() || readAssignment(first).domain != "x" {
		t.Fatalf("leader PreFilter = %+v, %v, want an assignment in domain x", readAssignment(first), st)
	}
	before := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerDomainFailed))
	if _, st := g.PostFilter(ctx, first, leader, nil); st.Code() != framework.Unschedulable {
		t.Fatalf("PostFilter = %v, want Unschedulable", st)
	}
	if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
		t.Fatal("assignment kept after every candidate in domain x was filtered")
	}
	if h.activateCalls != 1 || h.activated["team/pf-leader"] == nil {
		t.Fatalf("activations after the veto = %d %v, want exactly one, for the vetoed leader", h.activateCalls, h.activated)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerDomainFailed)) - before; d != 1 {
		t.Fatalf("domain_failed activation counter delta = %v, want 1", d)
	}

	// The worker's required affinity targets a leader that is neither bound nor
	// assumed: it yields without an assignment and requeues nobody.
	workerState := newCycleState()
	if _, st := g.PreFilter(ctx, workerState, worker, nodes); st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "waiting for gang sibling") {
		t.Fatalf("worker PreFilter = %v, want Unschedulable waiting for its sibling", st)
	}
	if assignment := readAssignment(workerState); assignment != nil {
		t.Fatalf("worker assigned %+v, want no assignment while its leader is unplaced", assignment)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activations after the worker yielded = %d, want still 1", h.activateCalls)
	}

	// The retry the activation produces skips the failed domain and wakes nobody.
	retry := newCycleState()
	if _, st := g.PreFilter(ctx, retry, leader, nodes); !st.IsSuccess() || readAssignment(retry).domain != "y" {
		t.Fatalf("leader retry = %+v, %v, want an assignment in domain y", readAssignment(retry), st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activations after the re-plan = %d, want still 1", h.activateCalls)
	}
}

// A gang held to one domain by a bound member is never activated for a veto
// there: no re-plan can move it, so the member waits for cluster events
// instead of retrying every backoff.
func TestPostFilter_VetoInDomainHeldByBoundMember_ActivatesNobody(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandle{}
	g := &GangPack{handle: h, assignments: placement.New()}
	gang := gangInfo{key: "team/pf", uid: "uid-1", minMember: 2, topologyKey: testKey, timeout: time.Minute}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gangPod("team", "pf")), // a member already bound in domain a
		nodeInfo(gpuNode("a2", "a", "4")),
		nodeInfo(gpuNode("b1", "b", "4")),
	}
	veto := func() {
		t.Helper()
		state := newCycleState()
		if _, st := g.assignGangDomain(state, nodes, gang, gangGPUPod("team", "pf", "4")); !st.IsSuccess() || readAssignment(state).domain != "a" {
			t.Fatalf("assignment = %+v, %v, want the bound member's domain a", readAssignment(state), st)
		}
		if _, st := g.PostFilter(ctx, state, gangGPUPod("team", "pf", "4"), nil); st.Code() != framework.Unschedulable {
			t.Fatalf("PostFilter = %v, want Unschedulable", st)
		}
	}
	veto()
	veto()
	if h.activateCalls != 0 {
		t.Fatalf("activations after two vetoes in the imposed domain a = %d, want 0", h.activateCalls)
	}
}

// Each veto activates the member while a domain is untried; the veto of the
// last fitting domain leaves it held, and an attempt after the lap wraps (an event
// or the periodic flush) starts the sequence again.
func TestPostFilter_VetoesAcrossDomains_ActivateOncePerUntriedDomain(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandle{}
	g := &GangPack{handle: h, assignments: placement.New()}
	gang := gangInfo{key: "team/pf", uid: "uid-1", minMember: 1, topologyKey: testKey, timeout: time.Minute}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("x", "x", "4")), nodeInfo(gpuNode("y", "y", "4")), nodeInfo(gpuNode("z", "z", "4")),
	}
	member := func() *v1.Pod {
		p := gangGPUPod("team", "pf", "4")
		p.Name = "pf-0"
		return p
	}
	for _, step := range []struct {
		domain      string
		activations int
	}{
		{"x", 1}, {"y", 2}, {"z", 2}, // z is the last untried domain
		{"x", 3}, // the lap wrapped: x is untried again
	} {
		state := newCycleState()
		if _, st := g.assignGangDomain(state, nodes, gang, member()); !st.IsSuccess() || readAssignment(state).domain != step.domain {
			t.Fatalf("assignment = %+v, %v, want domain %s", readAssignment(state), st, step.domain)
		}
		if _, st := g.PostFilter(ctx, state, member(), nil); st.Code() != framework.Unschedulable {
			t.Fatalf("PostFilter in %s = %v, want Unschedulable", step.domain, st)
		}
		if h.activateCalls != step.activations {
			t.Fatalf("activations after the veto in %s = %d, want %d", step.domain, h.activateCalls, step.activations)
		}
	}
}

func TestHeldGangWaitsForItsLeadersPortOnASharedNode(t *testing.T) {
	t.Run("the other gang releases after filtering", func(t *testing.T) {
		checkSharedPortRetry(t, false)
	})
	t.Run("the other gang releases during filtering", func(t *testing.T) {
		checkSharedPortRetry(t, true)
	})
	t.Run("the shared node is cordoned", func(t *testing.T) {
		f, leader, state := leaderWithBusyPorts(t, true)
		f.g.PostFilter(t.Context(), state, leader, nil)
		if f.g.assignments.Reserving("team/h") || !f.g.assignments.Reserving("team/second") {
			t.Fatal("only the gang whose original nodes passed the port check should keep its reservation")
		}
	})
	t.Run("the leader's reservation ended during filtering", func(t *testing.T) {
		f, leader, state := leaderWithBusyPorts(t, false)
		releasePortTestGroup(t, f, "team/h")
		f.g.PostFilter(t.Context(), state, leader, nil)
		releasePortTestGroup(t, f, "team/second")
		if f.h.activated[podAttemptKey(leader)] != nil {
			t.Fatal("the second release requeued the leader of an expired reservation")
		}
	})
}

func checkSharedPortRetry(t *testing.T, releaseDuringFilter bool) {
	t.Helper()
	f, leader, state := leaderWithBusyPorts(t, false)
	if releaseDuringFilter {
		releasePortTestGroup(t, f, "team/second")
	}
	if _, status := f.g.PostFilter(t.Context(), state, leader, nil); status.Code() != framework.Unschedulable {
		t.Fatalf("the leader must retry after its port check failed, got %v", status)
	}
	ordinary := gpuPod("4")
	if f.g.Filter(t.Context(), newCycleState(), ordinary, f.nodes[0]).IsSuccess() {
		t.Fatal("a standalone pod could take an original node needed by the leader's three workers")
	}
	if !releaseDuringFilter {
		if f.h.activated[podAttemptKey(leader)] != nil {
			t.Fatal("the scheduler retried the leader while the other gang still held the shared node")
		}
		releasePortTestGroup(t, f, "team/second")
	}
	if f.h.activated[podAttemptKey(leader)] != leader {
		t.Fatal("the scheduler must retry the leader once the shared node is free")
	}
	state = newCycleState()
	candidates, status := f.g.PreFilter(t.Context(), state, leader, f.nodes)
	shared := f.nodes[len(f.nodes)-1]
	name := shared.Node().Name
	if !status.IsSuccess() || candidates == nil || !candidates.NodeNames.Has(name) || !nodeports.Fits(leader, shared) {
		t.Fatalf("the leader needs its free port on %s after release, got %v, %v", name, candidates, status)
	}
	if status := f.g.Filter(t.Context(), state, leader, shared); !status.IsSuccess() {
		t.Fatalf("the leader could not use the shared node after release: %v", status)
	}
}

func TestHeldGangCanChangeRacksWhenTheSharedPortIsBusy(t *testing.T) {
	f, leader, _ := leaderWithBusyPorts(t, false)
	sharedIndex := len(f.nodes) - 1
	shared := f.nodes[sharedIndex].Node()
	listener := f.nodes[0].GetPods()[0].GetPod().DeepCopy()
	listener.Name, listener.Spec.NodeName = "shared-listener", shared.Name
	f.nodes[sharedIndex] = nodeInfo(shared, listener)
	if nodeports.Fits(leader, f.nodes[sharedIndex]) {
		t.Fatal("the listener must occupy the leader's port on the shared node")
	}
	for _, name := range []string{"c1", "c2", "c3", "c4"} {
		f.nodes = append(f.nodes, nodeInfo(gpuNode(name, "c", "4")))
	}
	f.h.snapshot = f.nodes
	state := newCycleState()
	ports := enableSharedNodePortFilter(t, f, state, leader)
	candidates, status := f.g.PreFilter(t.Context(), state, leader, f.nodes)
	if !status.IsSuccess() || candidates == nil || candidates.NodeNames.Len() != 4 {
		t.Fatalf("the first reservation must offer its four original nodes, got %v, %v", candidates, status)
	}
	for _, info := range f.nodes[:4] {
		if !candidates.NodeNames.Has(info.Node().Name) || !ports.Filter(t.Context(), state, leader, info).IsRejected() {
			t.Fatalf("the port check must reject original node %s", info.Node().Name)
		}
	}
	_, post := f.g.PostFilter(t.Context(), state, leader, nil)
	if !f.g.Filter(t.Context(), newCycleState(), gpuPod("4"), f.nodes[0]).IsSuccess() {
		t.Errorf("a standalone pod cannot use the first original node after all five ports failed: %v", post)
	}
	if !f.g.assignments.Reserving("team/second") {
		t.Fatal("the other gang must keep its reservation")
	}
	state = newCycleState()
	candidates, status = f.g.PreFilter(t.Context(), state, leader, f.nodes)
	for _, info := range f.nodes[sharedIndex+1:] {
		if !status.IsSuccess() || candidates == nil || !candidates.NodeNames.Has(info.Node().Name) ||
			!nodeports.Fits(leader, info) || !f.g.Filter(t.Context(), state, leader, info).IsSuccess() {
			t.Fatalf("the next attempt needs four free nodes in rack c, got %v, %v", candidates, status)
		}
	}
}

func TestHeldGangChecksTheSharedPortWithoutOfferingTheNode(t *testing.T) {
	f, leader, state := leaderWithBusyPorts(t, false)
	enableSharedNodePortFilter(t, f, state, leader)
	f.g.PostFilter(t.Context(), state, leader, nil)
	if !f.g.assignments.Reserving("team/h") {
		t.Fatal("the leader's port is free on the shared node, so the workers still need their nodes")
	}
	if state.GetSkipFilterPlugins().Has(Name) {
		t.Fatal("testing the shared node disabled the reservation check for the scheduling cycle")
	}
	releasePortTestGroup(t, f, "team/second")
	if f.h.activated[podAttemptKey(leader)] != leader {
		t.Fatal("the leader must retry after the node with its port becomes available")
	}
}

// A rejected leader can retry in another domain if its gang fits there.

// TestPostFilter_FollowerVetoed_ActivatesReplanOnlyIfAnotherDomainFits: a member vetoed in the
// domain a sibling took is requeued to plan again exactly when the planner saw
// another domain with room for the gang. With a second free domain the leader
// is woken and its retry plans there; with that domain held by another
// forming gang, or absent, the veto wakes nobody.
func TestPostFilter_FollowerVetoed_ActivatesReplanOnlyIfAnotherDomainFits(t *testing.T) {
	ctx := context.Background()

	t.Run("another domain fits", func(t *testing.T) {
		g, h, nodes, leader, worker := heldGang("x1", "x2", "y1", "y2")
		if d := heldRound(t, g, h, nodes, leader, worker); d != "x" {
			t.Fatalf("first round used domain %s, want the best-fit tie x", d)
		}
		// The gate woke the leader once; the veto woke it once more to re-plan.
		if h.activateCalls != 2 || h.activated["team/leader"] == nil {
			t.Fatalf("wake-ups after the veto = %d %v, want 2, both for the leader", h.activateCalls, wokenPods(h))
		}
		if _, woken := h.activated["team/worker"]; woken {
			t.Fatalf("woken pods = %v, want the gate-waiting worker left out", wokenPods(h))
		}
		retry := newCycleState()
		if _, st := g.PreFilter(ctx, retry, leader, nodes); !st.IsSuccess() || readAssignment(retry).domain != "y" {
			t.Fatalf("leader retry = %+v, %v, want an assignment in the untried domain y", readAssignment(retry), st)
		}
	})

	t.Run("other domain reserved by a forming gang", func(t *testing.T) {
		g, h, nodes, leader, worker := heldGang("x1", "x2", "y1", "y2")
		if _, _, ok := g.assignments.Choose(placement.Gang{Group: "team/other", TopologyKey: testKey}, topology.FreeByDomain{"y": 2}, map[string][]string{"y": {"y1", "y2"}}, 2); !ok {
			t.Fatal("failed to reserve domain y for another gang")
		}
		if d := heldRound(t, g, h, nodes, leader, worker); d != "x" {
			t.Fatalf("round used domain %s, want x", d)
		}
		if h.activateCalls != 1 {
			t.Fatalf("wake-ups after the veto = %d %v, want 1 (the gate waking the leader, the veto waking nobody)", h.activateCalls, wokenPods(h))
		}
	})
}

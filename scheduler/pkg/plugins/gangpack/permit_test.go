package gangpack

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"path/filepath"
	goruntime "runtime"
	"sync"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/testing/allocbudget"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

func TestPermit_CommittedGang_AdmitsWithoutSnapshotRead(t *testing.T) {
	assignments := placement.New()
	id := assignments.Set(placement.Gang{Group: "team/pf"}, "a", 0, nil)
	member := namedMember("member-3")
	g := &GangPack{
		handle:      &fakeHandle{},
		assignments: assignments,
		pgReader:    fakeReader{"team/pf": {min: 3, topo: testKey}},
		podLister:   fakeGangPodLister{pods: []*v1.Pod{member}},
	}

	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey, timeout: time.Minute}, id)
	status, _ := g.Permit(context.Background(), state, member, "a3")
	if status.IsWait() {
		t.Fatal("gate never admits: committed gang with 2 bound siblings + arriving member = 3 should admit, not wait")
	}
	if !status.IsSuccess() {
		t.Fatalf("Permit = %v, want Success", status)
	}
}

func TestPermit_WaitingSiblingAlsoAssumed_CountsItOnce(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 4}, map[string][]string{"a": {"a1", "a2", "a3", "a4"}}, 4)
	if !ok {
		t.Fatal("failed to reserve gang")
	}
	// Two members have reached Reserve. Both are already assumed in the snapshot,
	// and one is also in the waiting set; only two of four members have arrived.
	assignments.Place("team/pf", token)
	assignments.Place("team/pf", token)
	waiterPod, current := namedMember("waiter"), namedMember("current")
	waiter := &fakeWaitingPod{pod: waiterPod}
	g := &GangPack{assignments: assignments, podLister: fakeGangPodLister{pods: []*v1.Pod{waiterPod, current}}, handle: &fakeHandle{
		waiting: []framework.WaitingPod{waiter},
		snapshot: []framework.NodeInfo{
			nodeInfo(gpuNode("a1", "a", "4"), waiterPod),
			nodeInfo(gpuNode("a2", "a", "4"), current),
		},
	}}
	g.rememberAttempt(waiterPod, token)
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 4, topologyKey: testKey, timeout: time.Minute}, token)
	status, _ := g.Permit(context.Background(), state, current, "a2")
	if !status.IsWait() {
		t.Fatalf("Permit = %v, want Wait with only two committed arrivals", status)
	}
	if waiter.allowed {
		t.Fatal("waiting sibling was released before the commitment reached minMember")
	}
}

// TestPermit_FormingGangWithBoundSiblings_WaitsWithoutScanningBound: a still-forming gang (remaining>0)
// holds until its reservation drains, regardless of snapshot contents.
func TestPermit_FormingGangWithBoundSiblings_WaitsWithoutScanningBound(t *testing.T) {
	assignments := placement.New()
	_, id, _ := assignments.Choose(placement.Gang{Group: "team/pf"}, topology.FreeByDomain{"a": 5}, nil, 3) // assigned, remaining==3, not committed
	// A snapshot that WOULD satisfy the gate if (wrongly) counted.
	snapshot := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gangPod("team", "pf")),
		nodeInfo(gpuNode("a2", "a", "4"), gangPod("team", "pf")),
	}
	member := namedMember("member-3")
	g := &GangPack{
		handle:      &fakeHandle{snapshot: snapshot},
		assignments: assignments,
		pgReader:    fakeReader{"team/pf": {min: 3, topo: testKey}},
		podLister:   fakeGangPodLister{pods: []*v1.Pod{member}},
	}
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey, timeout: time.Minute}, id)
	status, _ := g.Permit(context.Background(), state, member, "a3")
	if !status.IsWait() {
		t.Fatalf("forming gang (remaining>0) must wait, not count bound siblings; got %v", status)
	}
}

// TestGateDecision: the gang releases when the members already waiting plus the
// arriving one reach minMember — not before.
func TestSameGang_MatchingOrOtherNamespaceGroupOrNoLabel_MatchesOnlySameKey(t *testing.T) {
	if !sameGang(gangPod("team", "pf"), "team/pf") {
		t.Fatal("pod in team/pf should match gang key team/pf")
	}
	if sameGang(gangPod("team", "pf"), "team/decode") {
		t.Fatal("pod in team/pf must not match a different gang")
	}
	if sameGang(gangPod("other", "pf"), "team/pf") {
		t.Fatal("namespace must be part of the gang key")
	}
	if sameGang(gangPod("team", ""), "team/pf") {
		t.Fatal("non-gang pod matches nothing")
	}
}

func TestPermit_LabelledPodWithoutCycleAssignment_IsUnschedulable(t *testing.T) {
	g := &GangPack{}
	status, _ := g.Permit(context.Background(), newCycleState(), gangPod("team", "pf"), "n")
	if status.Code() != framework.Unschedulable {
		t.Fatalf("Permit = %v, want Unschedulable", status)
	}
}

func TestPermit_WaiterFromOlderAttempt_DoesNotCountOrRelease(t *testing.T) {
	assignments := placement.New()
	_, oldToken, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 2}, map[string][]string{"a": {"a1", "a2"}}, 2)
	if !ok || !assignments.Release("team/pf", oldToken, nil) {
		t.Fatal("failed to establish old attempt")
	}
	_, newToken, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"b": 2}, map[string][]string{"b": {"b1", "b2"}}, 2)
	if !ok {
		t.Fatal("failed to establish retry")
	}
	oldWaiter := &fakeWaitingPod{pod: namedMember("old-waiter")}
	current := namedMember("current")
	h := &fakeHandle{waiting: []framework.WaitingPod{oldWaiter}}
	g := &GangPack{handle: h, assignments: assignments, podLister: fakeGangPodLister{pods: []*v1.Pod{oldWaiter.pod, current}}}
	g.rememberAttempt(oldWaiter.pod, oldToken)
	state := newCycleState()
	writeAssignment(state, "b", gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey, timeout: time.Minute}, newToken)

	status, _ := g.Permit(context.Background(), state, current, "b1")
	if !status.IsWait() {
		t.Fatalf("Permit = %v, want Wait; old-attempt waiter must not complete retry", status)
	}
	if oldWaiter.allowed {
		t.Fatal("old-attempt waiter was allowed by retry")
	}
}

// TestPermit_GangComplete_ReleasesTheSiblingsTheInformerLists: the member that
// completes the gang releases the siblings the informer lists for the gang and
// finds waiting at the gate under their UIDs: a sibling recreated under a new
// UID is listed under it, and a sibling that joined the gang after its
// reservation is listed too. A waiting entry of a pod the informer no longer
// lists is a deleted pod, which leaves the gate on its deletion (see Permit), so
// it is left alone, as is a waiter of another gang. Nobody is requeued: every
// listed member is in flight or at the gate.
func TestPermit_GangComplete_ReleasesTheSiblingsTheInformerLists(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 3}, map[string][]string{"a": {"a1", "a2", "a3"}}, 3)
	if !ok {
		t.Fatal("failed to reserve gang")
	}
	for range 3 {
		assignments.Place("team/pf", token)
	}
	leader, recreated, joined := namedMember("leader"), namedMember("worker-1"), namedMember("worker-2")
	deleted := namedMember("worker-1")
	deleted.UID = "worker-1-before-recreation"
	otherGang := namedMember("other-0")
	otherGang.Labels[podGroupLabel] = "other"
	recreatedWait, joinedWait := &fakeWaitingPod{pod: recreated}, &fakeWaitingPod{pod: joined}
	deletedWait, otherWait := &fakeWaitingPod{pod: deleted}, &fakeWaitingPod{pod: otherGang}
	h := &fakeHandle{waiting: []framework.WaitingPod{recreatedWait, joinedWait, deletedWait, otherWait}}
	g := &GangPack{handle: h, assignments: assignments,
		podLister: fakeGangPodLister{pods: []*v1.Pod{leader, recreated, joined, otherGang}}}
	for _, pod := range []*v1.Pod{recreated, joined, deleted, otherGang} {
		g.rememberAttempt(pod, token)
	}
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey, timeout: time.Minute}, token)

	status, _ := g.Permit(context.Background(), state, leader, "a1")
	if !status.IsSuccess() {
		t.Fatalf("Permit of the completing member = %v, want Success", status)
	}
	if !recreatedWait.allowed || !joinedWait.allowed {
		t.Fatalf("released: recreated %v, joined %v; want both siblings the informer lists released", recreatedWait.allowed, joinedWait.allowed)
	}
	if deletedWait.allowed {
		t.Fatal("a waiting entry the informer no longer lists was released")
	}
	if otherWait.allowed {
		t.Fatal("a waiter of another gang was released")
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls = %d, want 0 with every listed member in flight or at the gate", h.activateCalls)
	}
}

// TestPermit_GangPodsUnreadable_FailsTheCycle: the gate tells a gang's waiting
// siblings from the members to requeue by the informer's list of its pods. A
// gate that cannot read the list fails the member's cycle with the error, so
// Unreserve unwinds the attempt and the gang retries, instead of the gate
// holding the member with its siblings unread.
func TestPermit_GangPodsUnreadable_FailsTheCycle(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 2}, map[string][]string{"a": {"a1", "a2"}}, 2)
	if !ok {
		t.Fatal("failed to reserve gang")
	}
	g := &GangPack{handle: &fakeHandle{}, assignments: assignments,
		podLister: fakeGangPodLister{err: errors.New("pod-group index is missing")}}
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 2, topologyKey: testKey, timeout: time.Minute}, token)

	status, _ := g.Permit(context.Background(), state, namedMember("leader"), "a1")
	if status.Code() != framework.Error {
		t.Fatalf("Permit = %v, want an Error status carrying the lister's error", status)
	}
}

// A member reaching Permit or a PodGroup edit can requeue siblings that still need nodes.

// TestPermit_IncompleteGang_ActivatesOnlyHeldSiblings: a member reaching Permit wakes the gang's
// held siblings and counts it under the permit trigger. A sibling whose
// Filter depends on this member being assumed has no cluster event to react to
// otherwise. The member itself and siblings already waiting at the gate are
// left out: they are placed, and a wake-up would only make a later gate
// rejection retry at once instead of being held.
func TestPermit_IncompleteGang_ActivatesOnlyHeldSiblings(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", TopologyKey: testKey},
		topology.FreeByDomain{"a": 3}, map[string][]string{"a": {"a1", "a2", "a3"}}, 3)
	if !ok {
		t.Fatal("failed to reserve gang")
	}
	leader, gated, held := namedMember("leader"), namedMember("gated"), namedMember("held")
	h := &fakeHandle{waiting: []framework.WaitingPod{&fakeWaitingPod{pod: gated}}}
	g := &GangPack{handle: h, assignments: assignments, podLister: fakeGangPodLister{pods: []*v1.Pod{leader, gated, held}}}
	state := newCycleState()
	writeAssignment(state, "a", gangInfo{key: "team/pf", minMember: 3, topologyKey: testKey, timeout: time.Minute}, token)

	before := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerPermit))
	status, _ := g.Permit(context.Background(), state, leader, "a1")
	if !status.IsWait() {
		t.Fatalf("Permit = %v, want Wait for the incomplete gang", status)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls from Permit = %d, want 1", h.activateCalls)
	}
	if _, ok := h.activated["team/held"]; !ok || len(h.activated) != 1 {
		t.Fatalf("woken pods = %v, want only the held sibling", wokenPods(h))
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerPermit)) - before; d != 1 {
		t.Fatalf("permit activation counter delta = %v, want 1", d)
	}

	// With every other member placed, the gate has nobody to wake.
	h.activated, h.activateCalls = nil, 0
	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader, gated}}
	if status, _ := g.Permit(context.Background(), state, leader, "a1"); !status.IsWait() {
		t.Fatalf("Permit = %v, want Wait for the incomplete gang", status)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls with only placed members = %d, want 0", h.activateCalls)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerPermit)) - before; d != 1 {
		t.Fatalf("permit activation counter delta after an empty wake-up = %v, want still 1", d)
	}
}

// TestPodGroupChange_MinMemberShrinks_ActivatesHeldMembers: a PodGroup change stored by the
// plugin's own informer wakes the gang's held members, and the retry it
// triggers reads the changed PodGroup. The scheduler requeues members on its own
// PodGroup watch, which can run ahead of this informer; a member retried against
// the older PodGroup is held again, so this is the wake-up tied to the cache
// PreFilter actually reads.
func TestPodGroupChange_MinMemberShrinks_ActivatesHeldMembers(t *testing.T) {
	ctx := context.Background()
	leader := namedMember("leader")
	g, h, nodes := twoMemberGang(leader)

	// Lone member of a 2-member gang: held short of minMember.
	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); st.Code() != framework.Unschedulable {
		t.Fatalf("lone leader PreFilter = %v, want Unschedulable (templates incomplete)", st)
	}
	if h.activateCalls != 0 {
		t.Fatalf("activate calls after lone leader = %d, want 0", h.activateCalls)
	}

	// minMember shrinks to 1; the plugin's informer stores the edit and reports it.
	g.pgReader = fakeReader{"team/pf": {min: 1, topo: testKey, to: time.Minute}}
	before := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerPodGroupChange))
	g.podGroupChanged("team", "pf")
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after PodGroup change = %d, want 1", h.activateCalls)
	}
	if _, ok := h.activated["team/leader"]; !ok {
		t.Fatalf("activated = %v, want the held leader", h.activated)
	}
	if d := counterValue(t, gangActivationTotal.WithLabelValues(activationTriggerPodGroupChange)) - before; d != 1 {
		t.Fatalf("podgroup_change activation counter delta = %v, want 1", d)
	}

	// The retry reads the changed PodGroup: the gang is complete and proceeds,
	// and the in-flight member wakes nobody else.
	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); !st.IsSuccess() {
		t.Fatalf("leader PreFilter after minMember shrink = %v, want Success", st)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after the retry = %d, want still 1", h.activateCalls)
	}
}

// TestPodGroupChange_GangWithNoPods_ActivatesNobody: a PodGroup change for a gang
// with no live pods is a no-op wake-up.
func TestPodGroupChange_GangWithNoPods_ActivatesNobody(t *testing.T) {
	g, h, _ := twoMemberGang()
	g.podGroupChanged("team", "pf")
	if h.activateCalls != 0 {
		t.Fatalf("activate calls for a gang with no pods = %d, want 0", h.activateCalls)
	}
}

// This benchmark measures the cost of finding a gang among waiting pods.

// benchWaitingPod is a minimal WaitingPod carrying a gang-labelled pod, for the
// Permit iteration benchmark.
type benchWaitingPod struct {
	framework.WaitingPod
	pod *v1.Pod
}

func (w *benchWaitingPod) GetPod() *v1.Pod { return w.pod }
func (w *benchWaitingPod) Allow(string)    {}

// BenchmarkWaitingPodIteration measures the waiting-pod scan used to release or
// unwind same-attempt siblings. Permit readiness itself uses reservation state.
func BenchmarkWaitingPodIteration(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("waiting=%d", n), func(b *testing.B) {
			waiting := make([]framework.WaitingPod, 0, n)
			for i := 0; i < n; i++ {
				// Many distinct gangs waiting concurrently.
				waiting = append(waiting, &benchWaitingPod{pod: gangPod("team", fmt.Sprintf("pg-%d", i%256))})
			}
			h := &fakeHandle{waiting: waiting}
			g := &GangPack{handle: h}
			gangKey := "team/pg-0"
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				count := 0
				g.handle.IterateOverWaitingPods(func(wp framework.WaitingPod) {
					if sameGang(wp.GetPod(), gangKey) {
						count++
					}
				})
				_ = count
			}
		})
	}
}

// A waiting worker lets its leader retry once per scheduling round.

// TestActivation_GangHeldOverRounds_OnePerRoundForTheLeaderOnly: the worker takes the only domain with room and
// waits at the gate; the leader follows the assignment and is vetoed there, which
// unwinds the gang. Nothing changes between rounds. A wake-up bypasses backoff
// and retries its target at once, so the gate must not wake the member that
// entered it, and a veto in a domain no other could stand in for must wake
// nobody: the one wake-up per round is the gate waking the held leader.
func TestActivation_GangHeldOverRounds_OnePerRoundForTheLeaderOnly(t *testing.T) {
	g, h, nodes, leader, worker := heldGang("a1", "a2")
	for round := 1; round <= 3; round++ {
		if d := heldRound(t, g, h, nodes, leader, worker); d != "a" {
			t.Fatalf("round %d used domain %s, want a", round, d)
		}
		if _, woken := h.activated["team/worker"]; woken {
			t.Fatalf("round %d: the worker was woken by its own gate entry", round)
		}
		if h.activateCalls != round {
			t.Fatalf("round %d: %d wake-ups so far, want %d (the gate waking the leader once per round)", round, h.activateCalls, round)
		}
	}
}

// These tests and benchmarks measure scheduling work as waiting gangs bind.

var updateFleetGoldens = flag.Bool("update", false, "re-record this framework's fleet allocation, read and drain goldens")

// interleaved is the pending set with the first member of every gang first,
// then every second member, and so on: the order that keeps the most gangs
// forming at once. gangMajor is the set gang by gang.
func (f *permitFleet) interleaved() []*v1.Pod {
	out := make([]*v1.Pod, 0, len(f.pods))
	for m := 0; m < f.shape.gangSize; m++ {
		for g := 0; g < f.shape.gangs; g++ {
			out = append(out, f.member(g, m))
		}
	}
	return out
}

func (f *permitFleet) gangMajor() []*v1.Pod { return append([]*v1.Pod(nil), f.pods...) }

// drain schedules the pending set in the given order until every gang is
// bound. A pod the plugin activates re-enters the queue at its end, as the
// framework moves it to the active queue; when the queue is empty with pods
// still pending, every one of them re-enters, as the framework's periodic
// requeue of the unschedulable pool does. A set that is not drained after
// fleetFlushLimit such requeues fails.
func (f *permitFleet) drain(order []*v1.Pod) {
	f.tb.Helper()
	f.queue = f.queue[:0]
	for _, pod := range order {
		f.enqueue(pod)
	}
	for len(f.bound) < len(f.pods) {
		if len(f.queue) == 0 {
			f.flushes++
			if f.flushes > fleetFlushLimit {
				f.tb.Fatalf("%s: %d of %d pods bound after %d requeues of the pending set", f.shape, len(f.bound), len(f.pods), f.flushes)
			}
			for _, pod := range f.pods {
				f.enqueue(pod)
			}
			continue
		}
		pod := f.queue[0]
		f.queue = f.queue[1:]
		f.queued[pod.UID] = false
		if f.bound[pod.UID] || f.handle.waiting[pod.UID] != nil {
			continue
		}
		f.scheduleOne(pod)
		for _, activated := range f.handle.activated {
			f.enqueue(activated)
		}
		f.handle.activated = f.handle.activated[:0]
	}
}

// enqueue adds a pod to the active queue unless it is bound, at the gate or
// already queued.
func (f *permitFleet) enqueue(pod *v1.Pod) {
	if f.bound[pod.UID] || f.handle.waiting[pod.UID] != nil || f.queued[pod.UID] {
		return
	}
	f.queued[pod.UID] = true
	f.queue = append(f.queue, pod)
}

// readsOf runs op once and returns what it read.
func (f *permitFleet) readsOf(op func()) fleetReads {
	start := f.reads
	op()
	return f.reads.since(start)
}

// fleetOrders are the two orders a pending set is drained in.
var fleetOrders = []string{"interleaved", "gang-major"}

func (f *permitFleet) ordered(order string) []*v1.Pod {
	if order == "gang-major" {
		return f.gangMajor()
	}
	return f.interleaved()
}

// heapCounter reads the heap's running totals, so a benchmark can report
// what one gang or one pod of a whole run allocated.
type heapCounter struct{ stats goruntime.MemStats }

func (c *heapCounter) read() (allocations, bytes uint64) {
	goruntime.ReadMemStats(&c.stats)
	return c.stats.Mallocs, c.stats.TotalAlloc
}

// BenchmarkPermitFleet is the cost of each operation of a gang member's cycle
// per fleet shape, with the node and waiting-pod reads one call makes; for the
// whole gang, the allocations and bytes per pod beside those per gang.
func BenchmarkPermitFleet(b *testing.B) {
	for _, shape := range fleetShapes {
		f, ops := fleetOps(b, shape)
		for _, op := range ops {
			b.Run(shape.String()+"/"+op.name, func(b *testing.B) {
				reads := f.readsOf(op.op)
				b.ReportAllocs()
				var heap heapCounter
				allocations, bytes := heap.read()
				for b.Loop() {
					op.op()
				}
				b.ReportMetric(float64(reads.nodes), "node-reads/op")
				b.ReportMetric(float64(reads.gangLists), "gang-lists/op")
				b.ReportMetric(float64(reads.waitingScans), "waiting-scans/op")
				b.ReportMetric(float64(reads.waitingPods), "waiting-pod-reads/op")
				b.ReportMetric(float64(reads.waitingLookups), "waiting-lookups/op")
				if op.name == "gang" {
					allocationsAfter, bytesAfter := heap.read()
					pods := float64(b.N * shape.gangSize)
					b.ReportMetric(float64(allocationsAfter-allocations)/pods, "allocs/pod")
					b.ReportMetric(float64(bytesAfter-bytes)/pods, "B/pod")
				}
			})
		}
	}
}

// BenchmarkPermitFleetDrain is the time to drain a whole pending set, with
// the cycles, reads, allocations and bytes per gang it took. One drain is
// seconds to minutes, so run it with -benchtime=1x.
func BenchmarkPermitFleetDrain(b *testing.B) {
	for _, shape := range fleetShapes {
		for _, order := range fleetOrders {
			b.Run(shape.String()+"/"+order, func(b *testing.B) {
				b.ReportAllocs()
				var reads fleetReads
				var heap heapCounter
				var allocations, bytes uint64
				cycles := 0
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					f := newPermitFleet(b, shape)
					pods := f.ordered(order)
					allocationsBefore, bytesBefore := heap.read()
					b.StartTimer()
					f.drain(pods)
					b.StopTimer()
					allocationsAfter, bytesAfter := heap.read()
					allocations += allocationsAfter - allocationsBefore
					bytes += bytesAfter - bytesBefore
					b.StartTimer()
					reads, cycles = f.reads, f.cycles
				}
				gangs := float64(shape.gangs)
				b.ReportMetric(float64(cycles)/gangs, "cycles/gang")
				b.ReportMetric(float64(reads.nodes)/gangs, "node-reads/gang")
				b.ReportMetric(float64(reads.gangLists)/gangs, "gang-lists/gang")
				b.ReportMetric(float64(reads.waitingScans)/gangs, "waiting-scans/gang")
				b.ReportMetric(float64(reads.waitingPods)/gangs, "waiting-pod-reads/gang")
				b.ReportMetric(float64(reads.waitingLookups)/gangs, "waiting-lookups/gang")
				b.ReportMetric(float64(allocations)/float64(b.N)/gangs, "allocs/gang")
				b.ReportMetric(float64(bytes)/float64(b.N)/gangs, "B/gang")
			})
		}
	}
}

// fleetLockShapes are the shapes the unit step holds to the goldens: 504-node
// fleets with the same per-node and per-waiting-pod structure as the measured
// ones, so a read or an allocation added per element shows, in the time the
// race detector allows.
var fleetLockShapes = []fleetShape{
	{domains: 28, gangSize: 2, gangs: 100},
	{domains: 28, gangSize: 4, gangs: 100},
	{domains: 28, gangSize: 8, gangs: 56},
}

// fleetDrainShapes are the shapes whose whole drain runs in the unit step:
// more gangs pending than domains, so the retries every gang completion
// causes are part of the count.
var fleetDrainShapes = []fleetShape{
	{domains: 12, gangSize: 8, gangs: 24},
}

// TestPermitFleet_CycleCostStaysWithinBudget holds, per lock shape and
// operation (the whole gang among them), the allocations to
// the allocation golden for its framework version and the node reads and gang lists,
// with the gate's waiting-set scans, waiting-pod reads and waiting-pod
// lookups, to testdata/permit_fleet_reads.json.
func TestPermitFleet_CycleCostStaysWithinBudget(t *testing.T) {
	allocations := allocbudget.Open(t, filepath.Join("testdata", fleetAllocationGolden), *updateFleetGoldens)
	defer allocations.Close()
	reads := allocbudget.Open(t, filepath.Join("testdata", "permit_fleet_reads.json"), *updateFleetGoldens)
	defer reads.Close()
	for _, shape := range fleetLockShapes {
		f, ops := fleetOps(t, shape)
		for _, op := range ops {
			name := shape.String() + "/" + op.name
			allocations.Check(name, op.op)
			read := f.readsOf(op.op)
			reads.CheckCount(name+"/node-reads", read.nodes)
			reads.CheckCount(name+"/gang-lists", read.gangLists)
			if op.gate {
				reads.CheckCount(name+"/waiting-set-scans", read.waitingScans)
				reads.CheckCount(name+"/waiting-pod-reads", read.waitingPods)
				reads.CheckCount(name+"/waiting-pod-lookups", read.waitingLookups)
			}
		}
	}
}

// TestPermitFleet_PendingSetDrains drains each drain shape in both orders,
// holds the result to the gang rules (every pod bound, one per node, every
// gang whole in one domain) and the cycles, requeues, reads, lists, scans,
// lookups and activations it took to testdata/permit_fleet_drain.json.
func TestPermitFleet_PendingSetDrains(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "permit_fleet_drain.json"), *updateFleetGoldens)
	defer golden.Close()
	for _, shape := range fleetDrainShapes {
		for _, order := range fleetOrders {
			f := newPermitFleet(t, shape)
			start := time.Now()
			f.drain(f.ordered(order))
			f.checkDrained()
			t.Logf("%s %s: %d cycles (%.1f per gang), %d found no node, %d requeues of the set, per gang %d node reads, %d gang lists, %d waiting-set scans over %d waiting pods and %d lookups, %v",
				shape, order, f.cycles, float64(f.cycles)/float64(shape.gangs), f.unschedulable, f.flushes,
				f.reads.nodes/int64(shape.gangs), f.reads.gangLists/int64(shape.gangs), f.reads.waitingScans/int64(shape.gangs),
				f.reads.waitingPods/int64(shape.gangs), f.reads.waitingLookups/int64(shape.gangs), time.Since(start).Round(time.Millisecond))
			name := shape.String() + "/" + order
			golden.CheckCount(name+"/cycles", int64(f.cycles))
			golden.CheckCount(name+"/requeues", int64(f.flushes))
			golden.CheckCount(name+"/node-reads", f.reads.nodes)
			golden.CheckCount(name+"/gang-lists", f.reads.gangLists)
			golden.CheckCount(name+"/waiting-set-scans", f.reads.waitingScans)
			golden.CheckCount(name+"/waiting-pod-reads", f.reads.waitingPods)
			golden.CheckCount(name+"/waiting-pod-lookups", f.reads.waitingLookups)
			golden.CheckCount(name+"/activations", f.reads.activations)
		}
	}
}

// A taint can appear on the leader's reserved node before the last worker arrives.

// Only the leader needs an untainted node. The workers can use any of the
// four nodes, each of which has room for one member.
func reserveThenTaintLeaderNode(t *testing.T) (*gangStory, *v1.Node) {
	t.Helper()
	const key = "workers"
	s := &gangStory{permitFleet: newPermitFleet(t, fleetShape{gangSize: 4, gangs: 1}), size: 4}
	for member := range s.size {
		node := fleetNode(member, 0)
		if member > 0 {
			tainted(node, key)
			s.member(0, member).Spec.Tolerations = []v1.Toleration{{
				Key: key, Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule,
			}}
		}
		info := schedulerframework.NewNodeInfo()
		info.SetNode(node)
		s.snapshot = append(s.snapshot, info)
		s.infos[node.Name], s.entries[node.Name] = info, info
	}
	leader := s.member(0, 0)
	state, name := s.reserveOne(leader)
	if name != s.snapshot[0].Node().Name {
		t.Fatalf("leader reserved %q, want the only untainted node", name)
	}
	clean := s.infos[name].Node()
	s.infos[name].SetNode(tainted(clean.DeepCopy(), key))
	waitAfterTaint(t, s, state, leader, name)
	for _, member := range []int{1, 2} {
		worker := s.member(0, member)
		state, node := s.reserveOne(worker)
		waitAfterTaint(t, s, state, worker, node)
	}
	s.wantPlaced(t, 0, 3)
	if slots, held := s.reserved(); !held || slots != 1 {
		t.Fatalf("held %t, slots %d with three members waiting, want one slot", held, slots)
	}
	return s, clean
}

func waitAfterTaint(t *testing.T, s *gangStory, state framework.CycleState, pod *v1.Pod, node string) {
	t.Helper()
	group, ok := s.plugin.pgReader.get(pod.Namespace, pod.Labels[podGroupLabel])
	if !ok || group.timeout <= 0 {
		t.Fatalf("%s needs a PodGroup with time to wait", pod.Name)
	}
	status, timeout := s.plugin.Permit(t.Context(), state, pod, node)
	if node == "" || !status.IsWait() || timeout != group.timeout {
		t.Fatalf("%s on %q got %v for %v, want a reserved node and a wait of %v", pod.Name, node, status, timeout, group.timeout)
	}
	s.handle.waiting[pod.UID] = &fleetWaitingPod{pod: pod, state: state, node: node}
}

func TestNodeTaintedAfterLeaderReserve(t *testing.T) {
	t.Run("the last worker arrives before the timeout", func(t *testing.T) {
		s, node := reserveThenTaintLeaderNode(t)
		s.schedule(t, cycleBound, 3)
		s.wantPlaced(t, 4, 0)
		if got := s.assumed[s.member(0, 0).UID]; got != node.Name {
			t.Fatalf("leader bound on %q, want its reserved node %q", got, node.Name)
		}
		if slots, _ := s.reserved(); slots != 0 {
			t.Fatalf("the bound gang still reserves %d slots", slots)
		}
	})
	t.Run("the last worker misses the timeout", func(t *testing.T) {
		s, clean := reserveThenTaintLeaderNode(t)
		s.gateTimesOut(t)
		s.wantPlaced(t, 0, 0)
		if _, held := s.reserved(); held {
			t.Fatal("the gang still holds its reservation after the timeout")
		}
		s.schedule(t, cycleUnschedulable, 0, 1, 2, 3)
		s.wantPlaced(t, 0, 0)
		taintedNode := s.infos[clean.Name].Node()
		s.infos[clean.Name].SetNode(clean)
		hint := nodeTaintHint(t, s.plugin)
		for _, member := range s.pods {
			if got, err := hint(klog.Background(), member, taintedNode, clean); err != nil || got != framework.Queue {
				t.Fatalf("removing the taint for %s: hint %v, error %v, want Queue", member.Name, got, err)
			}
		}
		s.scheduleWhole(t)
	})
}

func nodeTaintHint(t *testing.T, plugin *GangPack) framework.QueueingHintFn {
	t.Helper()
	events, err := plugin.EventsToRegister(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Event.Resource == framework.Node && event.Event.ActionType&framework.UpdateNodeTaint != 0 && event.QueueingHintFn != nil {
			return event.QueueingHintFn
		}
	}
	t.Fatal("the scheduler registered no queue hint for a change to a node taint")
	return nil
}

// A replacement pod cannot take the place of an earlier pod waiting under the same name.

// TestRejectReplacedWaiter_OnlyAWaitingMemberWithANewUID_IsRejected: the handler
// rejects a gang member's waiting entry when an update carries a new UID under
// the pod's name, and nothing else: an update that keeps the UID, a replaced pod
// outside any gang, and a replaced member that is not at the gate leave the
// pool as it was.
func TestRejectReplacedWaiter_OnlyAWaitingMemberWithANewUID_IsRejected(t *testing.T) {
	before := namedMember("worker-3")
	before.UID = "worker-3-before-recreation"
	recreated := namedMember("worker-3")
	statusWrite := before.DeepCopy()
	statusWrite.Status.Phase = v1.PodPending
	lone := gpuPod("4")
	lone.Namespace, lone.Name, lone.UID = "team", "lone", "lone-before-recreation"
	loneRecreated := lone.DeepCopy()
	loneRecreated.UID = "lone"

	for name, tc := range map[string]struct {
		old, updated *v1.Pod
		waiting      *v1.Pod
		wantRejected bool
	}{
		"a member recreated under its name": {old: before, updated: recreated, waiting: before, wantRejected: true},
		"a status write that keeps the UID": {old: before, updated: statusWrite, waiting: before},
		"a pod outside any gang":            {old: lone, updated: loneRecreated, waiting: lone},
		"a replaced member not at the gate": {old: before, updated: recreated, waiting: namedMember("worker-5")},
	} {
		t.Run(name, func(t *testing.T) {
			waiting := &fakeWaitingPod{pod: tc.waiting}
			h := &fakeHandle{waiting: []framework.WaitingPod{waiting}}
			g := &GangPack{handle: h}
			g.rejectReplacedWaiter(tc.old, tc.updated)
			if waiting.rejected != tc.wantRejected {
				t.Fatalf("rejected = %v, want %v", waiting.rejected, tc.wantRejected)
			}
			if stillWaiting := h.GetWaitingPod(tc.waiting.UID) != nil; stillWaiting == tc.wantRejected {
				t.Fatalf("entry %s at the gate = %v, want %v", tc.waiting.UID, stillWaiting, !tc.wantRejected)
			}
		})
	}
	// The decision core under unit test has no scheduler handle, so no gate.
	(&GangPack{}).rejectReplacedWaiter(before, recreated)
}

// signalledWaitingPod is a fakeWaitingPod whose rejection the test goroutine can
// wait for while an informer goroutine rejects it.
type signalledWaitingPod struct {
	fakeWaitingPod
	rejection chan struct{}
	once      sync.Once
}

// replaceablePodList is the pod list a fake clientset serves an informer, which
// the test rewrites between the informer's first list and its relist, with the
// watches the informer opens.
type replaceablePodList struct {
	mu      sync.Mutex
	pods    []*v1.Pod
	version string
	watches chan *watch.FakeWatcher
}

// newReplaceablePodList serves pods to the informer: the list reactor answers
// with the current pods, the watch reactor hands each watch to the test.
func newReplaceablePodList(pods []*v1.Pod) (*fake.Clientset, *replaceablePodList) {
	list := &replaceablePodList{pods: append([]*v1.Pod(nil), pods...), version: "1", watches: make(chan *watch.FakeWatcher, 4)}
	client := fake.NewClientset()
	client.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		list.mu.Lock()
		defer list.mu.Unlock()
		podList := &v1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: list.version}}
		for _, pod := range list.pods {
			podList.Items = append(podList.Items, *pod.DeepCopy())
		}
		return true, podList, nil
	})
	client.PrependWatchReactor("pods", func(clienttesting.Action) (bool, watch.Interface, error) {
		w := watch.NewFake()
		list.watches <- w
		return true, w, nil
	})
	return client, list
}

// replace puts pod in place of the pod at index for the next list.
func (l *replaceablePodList) replace(index int, pod *v1.Pod, version string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pods[index], l.version = pod, version
}

// firstWatch is the watch the informer opened after its first list.
func (l *replaceablePodList) firstWatch(t *testing.T) *watch.FakeWatcher {
	t.Helper()
	select {
	case w := <-l.watches:
		return w
	case <-time.After(30 * time.Second):
		t.Fatal("the informer opened no watch within 30s")
		return nil
	}
}

// uidChanges reports, from the informer's own handler chain, each update whose
// old and new pods differ by UID, so a missing rejection is told apart from a
// relist that never happened. A relist also delivers every unchanged pod as an
// update with its UID kept, which the plugin's handler must pass over.
func uidChanges(t *testing.T, informer cache.SharedIndexInformer) <-chan [2]types.UID {
	t.Helper()
	changes := make(chan [2]types.UID, 8)
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, newObj interface{}) {
			update := [2]types.UID{oldObj.(*v1.Pod).UID, newObj.(*v1.Pod).UID}
			if update[0] == update[1] {
				return
			}
			select {
			case changes <- update:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("add the observer: %v", err)
	}
	return changes
}

// waitingSiblings is one waiting entry per member other than the replaced one,
// as the entries the test reads and as the gate's pool.
func waitingSiblings(members []*v1.Pod, replaced *v1.Pod) (entries []*fakeWaitingPod, pool []framework.WaitingPod) {
	for _, member := range members {
		if member != replaced {
			entry := &fakeWaitingPod{pod: member}
			entries = append(entries, entry)
			pool = append(pool, entry)
		}
	}
	return entries, pool
}

// TestNew_MemberRecreatedUnderItsNameInOneRelist_RejectsItsWaitingEntry: a gang
// of 1 leader and 7 workers has 7 members waiting at the gate for the eighth.
// One worker is deleted and recreated under its name while the pod watch is
// down, so the relist delivers the deletion and the recreation as one update:
// the same name, a new UID. The plugin New builds rejects the old pod's entry
// on that update, and the six other entries stay. The informer is the real
// shared one over a fake clientset: its first watch ends with 410 Gone and the
// relist returns the recreated pod.
func TestNew_MemberRecreatedUnderItsNameInOneRelist_RejectsItsWaitingEntry(t *testing.T) {
	// The fake clientset's watch never ends its initial events, so a streaming
	// list would leave the informer unsynced; list then watch instead.
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	ctx, cancel := context.WithCancel(context.Background())

	members := []*v1.Pod{namedMember("leader")}
	for i := 1; i <= 6; i++ {
		members = append(members, namedMember(fmt.Sprintf("worker-%d", i)))
	}
	before := members[3]
	before.UID, before.ResourceVersion = "worker-3-before-recreation", "1"
	recreated := namedMember("worker-3")
	recreated.ResourceVersion = "2"

	client, served := newReplaceablePodList(members)
	factory := informers.NewSharedInformerFactory(client, 0)
	defer func() {
		cancel()
		factory.Shutdown()
	}()
	stale := &signalledWaitingPod{fakeWaitingPod: fakeWaitingPod{pod: before}, rejection: make(chan struct{})}
	others, pool := waitingSiblings(members, before)
	h := &fakeHandle{waiting: append([]framework.WaitingPod{stale}, pool...), informerFactory: factory, kubeConfig: &rest.Config{Host: "https://127.0.0.1:1"}}
	if _, err := New(ctx, &runtime.Unknown{Raw: []byte(`{"gcIntervalSeconds": 3600}`)}, h); err != nil {
		t.Fatalf("New: %v", err)
	}
	changes := uidChanges(t, factory.Core().V1().Pods().Informer())
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	firstWatch := served.firstWatch(t)
	served.replace(3, recreated, "2")
	// 410 Gone ends the watch; the reflector lists again and finds the
	// recreated pod under the deleted one's key.
	firstWatch.Error(&metav1.Status{Code: http.StatusGone, Reason: metav1.StatusReasonGone, Message: "too old resource version"})

	merged := [2]types.UID{before.UID, recreated.UID}
	select {
	case update := <-changes:
		if update != merged {
			t.Fatalf("the relist delivered the update %v, want the deletion and the recreation of worker-3 as one update %v", update, merged)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the relist delivered no update within 30s")
	}
	select {
	case <-stale.rejection:
	case <-time.After(10 * time.Second):
		t.Fatalf("the informer delivered the deletion and the recreation of team/worker-3 as one update (UID %s -> %s); 10s later the old pod's entry still waits at the gate", before.UID, recreated.UID)
	}
	if h.GetWaitingPod(before.UID) != nil {
		t.Fatal("the old pod's entry is still in the pool after its rejection")
	}
	for _, other := range others {
		if other.rejected {
			t.Fatalf("%s was rejected; only the replaced member's entry leaves the gate", other.pod.Name)
		}
	}
}

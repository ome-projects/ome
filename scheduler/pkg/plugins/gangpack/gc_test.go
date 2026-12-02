package gangpack

import (
	"cmp"
	_ "embed"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// TestGC_GangWithNoLivePods_ReleasesItsAssignment: gcAssignments releases the
// assignments of gangs with no live pods and keeps those that still have some.
func TestGC_GangWithNoLivePods_ReleasesItsAssignment(t *testing.T) {
	assignments := placement.New()
	assignments.Set(placement.Gang{Group: "ns/live"}, "a", 0, nil)
	assignments.Set(placement.Gang{Group: "ns/dead"}, "b", 0, nil)
	g := &GangPack{assignments: assignments, podLister: fakeGangPodLister{keys: map[string]bool{"ns/live": true}}}

	g.gcAssignments()

	if _, ok := assignedDomain(assignments, "ns/dead"); ok {
		t.Fatal("assignment for a gang with no live pods should be GC'd")
	}
	if _, ok := assignedDomain(assignments, "ns/live"); !ok {
		t.Fatal("assignment for a gang that still has pods must be kept")
	}
}

// TestGC_LiveGangWithNoMemberPlaced_KeepsFullReservation: a gang assigned to an empty domain with zero
// members placed is still legitimately forming — its full reservation is what
// stops a second gang racing into the same domain. Reconcile sets remaining to
// minMember-placed = minMember, i.e. it leaves the reservation intact. This is the
// deliberate boundary: reconcile reclaims only the reservation NOT backed by real
// remaining need; a still-forming gang keeps its whole claim.
func TestGC_LiveGangWithNoMemberPlaced_KeepsFullReservation(t *testing.T) {
	assignments := placement.New()
	if d, ok := choose(assignments, "team/pf", topology.FreeByDomain{"a": 3}, 3); !ok || d != "a" {
		t.Fatalf("precondition Choose = %q,%v want a,true", d, ok)
	}

	// Snapshot: "a" has 3 nodes, none holding a pf member (A never placed).
	snapshot := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")),
		nodeInfo(gpuNode("a2", "a", "4")),
		nodeInfo(gpuNode("a3", "a", "4")),
	}
	g := &GangPack{
		assignments: assignments,
		handle:      &fakeHandle{snapshot: snapshot},
		pgReader:    fakeReader{"team/pf": {min: 3, topo: testKey}},
		podLister:   fakeGangPodLister{keys: map[string]bool{"team/pf": true}}, // still live
	}

	g.gcAssignments()

	// A justifies its full reservation (0 placed of 3), so a second gang must not be
	// able to take A's domain — A may yet form there.
	if _, ok := choose(assignments, "team/other", topology.FreeByDomain{"a": 3}, 3); ok {
		t.Fatal("with zero members placed, A's reservation is legitimate and must be preserved")
	}
}

// TestGCDoesNotReadOrRewriteLiveReservations: lifecycle callbacks own
// reservation accounting. GC only reaps dead gang keys and must not consult the
// framework snapshot from its background goroutine.
func TestGC_LiveGangWithClaims_LeavesReservationsUntouched(t *testing.T) {
	assignments := placement.New()
	// Gang A took "a" reserving 3, but only its actual placement matters now.
	choose(assignments, "team/pf", topology.FreeByDomain{"a": 5}, 3)

	g := &GangPack{
		assignments: assignments,
		podLister:   fakeGangPodLister{keys: map[string]bool{"team/pf": true}},
	}

	g.gcAssignments()

	// GC preserves all three claims; Reserve is the only path that converts them
	// into assumed-pod occupancy.
	if _, ok := choose(assignments, "team/other", topology.FreeByDomain{"a": 3}, 2); ok {
		t.Fatal("other gang must remain blocked while A has one outstanding member")
	}
	if _, _, remaining, _ := assignments.GetOwned("team/pf"); assignments.Len() != 1 || remaining != 3 {
		t.Fatalf("reservations = %d groups, %d remaining, want one group with three untouched claims", assignments.Len(), remaining)
	}
}

// TestGC_NoPodGroupReader_KeepsAssignmentWithoutPanic / snapshot: the reconcile is inert when its
// inputs are missing, so a plugin without a wired reader never panics.
func TestGC_NoPodGroupReader_KeepsAssignmentWithoutPanic(t *testing.T) {
	assignments := placement.New()
	choose(assignments, "team/pf", topology.FreeByDomain{"a": 3}, 3)
	g := &GangPack{assignments: assignments, podLister: fakeGangPodLister{keys: map[string]bool{"team/pf": true}}}
	g.gcAssignments() // pgReader nil -> reconcile no-op, no panic
	if _, ok := assignedDomain(assignments, "team/pf"); !ok {
		t.Fatal("assignment must survive a no-op reconcile")
	}
}

// TestGC_ListerError_ReleasesNothing: a transient lister error must NOT release
// anything (a partial view could reap live gangs) — the next tick retries.
func TestGC_ListerError_ReleasesNothing(t *testing.T) {
	assignments := placement.New()
	assignments.Set(placement.Gang{Group: "ns/x"}, "a", 0, nil)
	g := &GangPack{assignments: assignments, podLister: fakeGangPodLister{err: errors.New("cache not synced")}}

	g.gcAssignments()

	if _, ok := assignedDomain(assignments, "ns/x"); !ok {
		t.Fatal("must not release assignments on a lister error")
	}
}

// TestLiveGangKeys_MixedPods_DedupesMembersAndSkipsUnlabelled: the informer lister maps pods to gang keys, deduping members
// and ignoring pods with no pod-group label.
func TestLiveGangKeys_MixedPods_DedupesMembersAndSkipsUnlabelled(t *testing.T) {
	l := &informerPodLister{
		list: func() ([]*v1.Pod, error) {
			return []*v1.Pod{
				gangPod("team", "pf"),     // member
				gangPod("team", "pf"),     // sibling -> same key
				gangPod("team", "decode"), // other gang
				gangPod("team", ""),       // no label -> ignored
			}, nil
		},
	}
	keys, err := l.liveGangKeys()
	if err != nil {
		t.Fatalf("liveGangKeys: %v", err)
	}
	if len(keys) != 2 || !keys["team/pf"] || !keys["team/decode"] {
		t.Fatalf("keys = %v, want {team/pf, team/decode}", keys)
	}
}

func TestLiveGangKeys_TerminalOrDeletingPods_LeavesThemOut(t *testing.T) {
	deleting := gangPod("team", "deleting")
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	succeeded := gangPod("team", "succeeded")
	succeeded.Status.Phase = v1.PodSucceeded
	failed := gangPod("team", "failed")
	failed.Status.Phase = v1.PodFailed
	l := &informerPodLister{list: func() ([]*v1.Pod, error) {
		return []*v1.Pod{deleting, succeeded, failed, gangPod("team", "live")}, nil
	}}
	keys, err := l.liveGangKeys()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || !keys["team/live"] {
		t.Fatalf("live keys = %v, want only team/live", keys)
	}
}

func TestGC_PodGroupRecreatedWithNewUID_ReleasesOldAssignment(t *testing.T) {
	assignments := placement.New()
	if _, _, ok := assignments.Choose(placement.Gang{Group: "team/pf", Owner: "old-uid", TopologyKey: testKey},
		topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"a1"}}, 1); !ok {
		t.Fatal("failed to establish old owner")
	}
	g := &GangPack{
		assignments: assignments,
		podLister:   fakeGangPodLister{keys: map[string]bool{"team/pf": true}},
		pgReader:    fakeReader{"team/pf": {min: 1, topo: testKey, uid: "new-uid"}},
	}
	g.gcAssignments()
	if _, ok := assignedDomain(assignments, "team/pf"); ok {
		t.Fatal("same-name assignment from old PodGroup UID survived GC")
	}
}

func TestGC_GangWithNoPodsHasPermitWaiter_RejectsTheWaiter(t *testing.T) {
	assignments := placement.New()
	_, token, ok := assignments.Choose(placement.Gang{Group: "team/pf", Owner: "pg-uid", TopologyKey: testKey},
		topology.FreeByDomain{"a": 1}, map[string][]string{"a": {"a1"}}, 1)
	if !ok {
		t.Fatal("failed to establish commitment")
	}
	pod := gangPod("team", "pf")
	pod.Name = "waiter"
	waiter := &fakeWaitingPod{pod: pod}
	g := &GangPack{
		assignments: assignments, handle: &fakeHandle{waiting: []framework.WaitingPod{waiter}},
		podLister: fakeGangPodLister{keys: map[string]bool{}},
	}
	g.rememberAttempt(pod, token)
	g.gcAssignments()
	if !waiter.rejected {
		t.Fatal("GC released terminal gang assignment without rejecting its Permit waiter")
	}
}

// TestAssignmentReleaseByGang checks which pod and PodGroup observations keep a reservation.
func TestAssignmentReleaseByGang(t *testing.T) {
	const group = "team/gang"
	member := gangPod("team", "gang")
	terminating := member.DeepCopy()
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	live := []*v1.Pod{member}
	owner := fakeReader{group: {uid: "owner"}}
	unexpectedLookup := podGroupLookup(func(namespace, name string) (gangFacts, bool) {
		t.Errorf("unexpected PodGroup lookup for %s/%s", namespace, name)
		return gangFacts{}, false
	})
	for _, test := range []struct {
		name, assignment, owner string
		pods                    []*v1.Pod
		reader                  podGroupReader
		keep                    bool
	}{
		{"one live member keeps the assignment", group, "owner", []*v1.Pod{terminating, member}, owner, true},
		{"a gang with no members loses its assignment", group, "owner", nil, unexpectedLookup, false},
		{"terminating members release the assignment", group, "owner", []*v1.Pod{terminating}, unexpectedLookup, false},
		{"the first live member creates no assignment", "", "", live, unexpectedLookup, false},
		{"a pod without a gang label cannot keep the assignment", group, "owner", []*v1.Pod{gangPod("team", "")}, unexpectedLookup, false},
		{"an assignment without a PodGroup is released", group, "owner", live, fakeReader{}, false},
		{"a recreated PodGroup releases the former assignment", group, "former", live, owner, false},
		{"a live gang without a recorded owner keeps its assignment", group, "", live, unexpectedLookup, true},
		{"a live gang without a reader keeps its assignment", group, "owner", live, nil, true},
		{"a live gang with an incomplete name keeps its assignment", "/gang", "owner", []*v1.Pod{gangPod("", "gang")}, unexpectedLookup, true},
		{"a member in another namespace cannot keep the assignment", group, "owner", []*v1.Pod{gangPod("other", "gang")}, owner, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			// This handle supports waiting pods. A scheduling snapshot is unavailable between cycles.
			g := &GangPack{
				assignments: placement.New(),
				pgReader:    test.reader,
				handle:      &fleetHandle{reads: &fleetReads{}},
				podLister:   &informerPodLister{list: func() ([]*v1.Pod, error) { return test.pods, nil }},
			}
			var token uint64
			if test.assignment != "" {
				gang := placement.Gang{Group: test.assignment, Owner: test.owner, TopologyKey: testKey}
				token = g.assignments.Set(gang, "a", 2, []string{"node-a"})
			}
			g.gcAssignments()
			if !test.keep {
				if owners := g.assignments.Owners(); len(owners) != 0 {
					t.Fatalf("assignments after release = %v, want none", owners)
				}
				return
			}
			domain, current, remaining, found := g.assignments.GetOwned(test.assignment)
			if !found || domain != (placement.Domain{Name: "a", TopologyKey: testKey}) || current != token || remaining != 2 {
				t.Fatalf("assignment = %v, attempt %d, %d nodes, found %t, want domain a, attempt %d, 2 nodes",
					domain, current, remaining, found, token)
			}
		})
	}
}

func TestAssignmentReleaseVisitsEveryGoneGang(t *testing.T) {
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{}}
	for _, group := range []string{"team/first", "team/second"} {
		g.assignments.Set(placement.Gang{Group: group}, "a", 1, nil)
	}
	g.gcAssignments()
	if owners := g.assignments.Owners(); len(owners) != 0 {
		t.Fatalf("assignments after both gangs lost their pods = %v, want none", owners)
	}
}

type podGroupLookup func(namespace, name string) (gangFacts, bool)

// get lets a scheduling callback change the assignment while the collector reads its PodGroup.
func (lookup podGroupLookup) get(namespace, name string) (gangFacts, bool) {
	return lookup(namespace, name)
}

// TestAssignmentReleaseRechecksTheOwner covers scheduling callbacks between the two reads of the assignment store.
func TestAssignmentReleaseRechecksTheOwner(t *testing.T) {
	const group = "team/gang"
	for _, test := range []struct {
		name, nextOwner  string
		keep, keepFailed bool
	}{
		{"an assignment removed during lookup stays absent", "", false, true},
		{"a different owner keeps its new assignment", "other", true, true},
		{"the missing owner loses its current assignment", "owner", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{keys: map[string]bool{group: true}}}
			gang := gangInfo{key: group, uid: "owner"}
			token := g.assignments.Set(gang.placementGang(), "a", 1, nil)
			g.markFailedDomain(gang, placement.Domain{Name: "a"})
			var replacement uint64
			g.pgReader = podGroupLookup(func(namespace, name string) (gangFacts, bool) {
				if namespace != "team" || name != "gang" || !g.assignments.Release(group, token, nil) {
					t.Fatalf("unexpected lookup of %s/%s", namespace, name)
				}
				if test.nextOwner != "" {
					replacement = g.assignments.Set(placement.Gang{Group: group, Owner: test.nextOwner}, "b", 2, nil)
				}
				return gangFacts{}, false
			})
			g.gcAssignments()
			domain, current, remaining, found := g.assignments.GetOwned(group)
			if found != test.keep || (found && (current != replacement || domain.Name != "b" || remaining != 2)) {
				t.Fatalf("assignment = %v, attempt %d, %d nodes, found %t, want replacement kept %t",
					domain, current, remaining, found, test.keep)
			}
			if _, failed := g.withoutFailedDomains(gang, nil); failed != test.keepFailed {
				t.Fatalf("remembered failed domain = %t, want %t", failed, test.keepFailed)
			}
		})
	}
}

type releaseActivation struct {
	fakeHandle
	checkDomains func()
}

func (h *releaseActivation) Activate(_ klog.Logger, _ map[string]*v1.Pod) {
	h.checkDomains()
}

func TestAssignmentReleaseKeepsDomainChoicesUntilPodsAreRequeued(t *testing.T) {
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{}}
	gang := gangInfo{key: "team/gang", uid: "owner", topologyKey: testKey}
	g.assignments.Set(gang.placementGang(), "a", 2, nil)
	g.markFailedDomain(gang, placement.Domain{TopologyKey: testKey, Name: "b"})
	g.rememberReservationBlocked(gangPod("team", "other"))
	room := topology.FreeByDomain{"a": 2, "b": 2}
	calls := 0
	g.handle = &releaseActivation{checkDomains: func() {
		calls++
		choices, _ := g.withoutFailedDomains(gang, room)
		if choices["a"] != 2 || choices["b"] != 0 {
			t.Errorf("domains available during requeue = %v, want only a with 2 nodes", choices)
		}
	}}
	g.gcAssignments()
	if calls != 1 {
		t.Fatalf("reservation requeues = %d, want 1", calls)
	}
	if _, failed := g.withoutFailedDomains(gang, room); failed {
		t.Fatal("the released owner still has failed domains after the requeue")
	}
}

// TestAssignmentReleaseStartsWithThePodList checks when the collector may prune records and expire holds.
func TestAssignmentReleaseStartsWithThePodList(t *testing.T) {
	const group = "team/gang"
	now := time.Unix(0, 0)
	for _, test := range []struct {
		name      string
		listError error
		timeLeft  time.Duration
		keepHold  bool
		reads     []string
	}{
		{"a list error leaves the records alone", errors.New("list unavailable"), 0, true, []string{"pods"}},
		{"a hold expires before the owner check", nil, 0, false, []string{"pods", "members", "clock"}},
		{"a live gang keeps a hold before its deadline", nil, time.Nanosecond, true, []string{"pods", "members", "clock", "owner"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reads []string
			g := &GangPack{assignments: placement.New(), podLister: &informerPodLister{
				list: func() ([]*v1.Pod, error) {
					reads = append(reads, "pods")
					return []*v1.Pod{gangPod("team", "gang")}, test.listError
				},
				listGroup: func(string, string) ([]*v1.Pod, error) {
					reads = append(reads, "members")
					return nil, nil
				},
			}}
			g.now = func() time.Time {
				reads = append(reads, "clock")
				return now
			}
			g.pgReader = podGroupLookup(func(string, string) (gangFacts, bool) {
				reads = append(reads, "owner")
				return gangFacts{uid: "owner"}, true
			})
			if _, ok := g.assignments.Hold(placement.Gang{Group: group, Owner: "owner"}, "a", 1, nil, now.Add(test.timeLeft)); !ok {
				t.Fatal("could not reserve the domain")
			}
			incomplete := gangInfo{key: "team/incomplete"}
			g.markTemplatesIncomplete(incomplete)
			g.gcAssignments()
			if !slices.Equal(reads, test.reads) {
				t.Fatalf("reads = %v, want %v", reads, test.reads)
			}
			if _, _, held := g.assignments.HeldUntil(group); held != test.keepHold {
				t.Fatalf("domain held = %t, want %t", held, test.keepHold)
			}
			if kept := g.clearTemplatesIncomplete(incomplete); kept != (test.listError != nil) {
				t.Fatalf("incomplete gang record kept = %t after list error %v", kept, test.listError)
			}
		})
	}
}

// TestAssignmentReleaseAfterAnotherCallback checks which attempt freed the reservation.
func TestAssignmentReleaseAfterAnotherCallback(t *testing.T) {
	for _, test := range []struct {
		name    string
		replace bool
	}{
		{"a completed release keeps the owner's failed domains", false},
		{"a new attempt keeps its reservation and failed domains", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkConcurrentGangRelease(t, test.replace)
		})
	}
}

func checkConcurrentGangRelease(t *testing.T, replace bool) {
	const group = "team/gang"
	gang := gangInfo{key: group, uid: "owner"}
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{keys: map[string]bool{group: true}}}
	pod := gangPod("team", "gang")
	pod.Name = "waiting"
	waiter := &fakeWaitingPod{pod: pod}
	g.handle = &fakeHandle{waiting: []framework.WaitingPod{waiter}}
	start := make(chan uint64)
	done := make(chan concurrentGangRelease, 1)
	defer close(start)
	go releaseCompetingAssignment(g.assignments, gang.placementGang(), replace, start, done)
	var first uint64
	var lookedUp bool
	g.pgReader = podGroupLookup(func(string, string) (gangFacts, bool) {
		if lookedUp {
			t.Error("collector looked up the PodGroup twice")
		} else {
			lookedUp = true
			start <- first
		}
		return gangFacts{}, false
	})
	// Either callback can take the reservation. Check both outcomes while the store is busy.
	for range 8192 {
		first = g.assignments.Set(gang.placementGang(), "a", 1, nil)
		g.rememberAttempt(pod, first)
		g.markFailedDomain(gang, placement.Domain{Name: "a"})
		waiter.rejected = false
		lookedUp = false
		g.gcAssignments()
		if !lookedUp {
			t.Fatal("collector did not look up the live gang")
		}
		checkGangReleaseResult(t, g, gang, waiter.rejected, <-done)
	}
}

type concurrentGangRelease struct {
	removedFirst bool
	replacement  uint64
}

func releaseCompetingAssignment(assignments *placement.DomainAssignments, gang placement.Gang, replace bool, start <-chan uint64, done chan<- concurrentGangRelease) {
	for first := range start {
		result := concurrentGangRelease{removedFirst: assignments.Release(gang.Group, first, nil)}
		if replace {
			result.replacement = assignments.Set(gang, "b", 2, nil)
		}
		done <- result
	}
}

func checkGangReleaseResult(t *testing.T, g *GangPack, gang gangInfo, rejected bool, result concurrentGangRelease) {
	t.Helper()
	if rejected == result.removedFirst {
		t.Fatalf("collector rejected the first waiter = %t, competing callback released it = %t", rejected, result.removedFirst)
	}
	domain, current, remaining, found := g.assignments.GetOwned(gang.key)
	if found && (current != result.replacement || domain.Name != "b" || remaining != 2) {
		t.Fatalf("remaining assignment = %v, attempt %d, %d nodes, want b, attempt %d, 2 nodes", domain, current, remaining, result.replacement)
	}
	// The collector can release the first attempt or a replacement already present at the owner check.
	released := rejected || (result.replacement != 0 && !found)
	if _, failed := g.withoutFailedDomains(gang, nil); failed == released {
		t.Fatalf("collector released an attempt = %t, kept failed domain = %t", released, failed)
	}
}

//go:embed gc.go
var assignmentCollectorCode string

type assignmentCall struct {
	name string
	at   token.Pos
}

// A callback can replace a reservation after the collector captures the attempt it plans to release.
func TestAssignmentReleaseReadsTheAttemptOnce(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "gc.go", assignmentCollectorCode, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	calls := make(map[string][]assignmentCall)
	captured := make(map[string]token.Pos)
	for _, declaration := range file.Decls {
		method, ok := declaration.(*ast.FuncDecl)
		if !ok || method.Recv == nil || len(method.Recv.List[0].Names) == 0 {
			continue
		}
		pointer, ok := method.Recv.List[0].Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		kind, ok := pointer.X.(*ast.Ident)
		if !ok || kind.Name != "GangPack" {
			continue
		}
		calls[method.Name.Name] = assignmentMethodCalls(method.Body, method.Recv.List[0].Names[0].Name)
		if at := capturedAttemptPosition(method); at.IsValid() {
			captured[method.Name.Name] = at
		}
	}
	checked := 0
	for name, at := range captured {
		checked += checkCapturedRelease(t, calls, name, at)
	}
	if checked == 0 {
		t.Fatal("could not locate a release of a captured attempt")
	}
}

func capturedAttemptPosition(method *ast.FuncDecl) token.Pos {
	for node := range ast.Preorder(method.Type.Params) {
		if kind, ok := node.(*ast.Ident); ok && kind.Name == "assignmentState" {
			return method.Body.Pos()
		}
	}
	for node := range ast.Preorder(method.Body) {
		if value, ok := node.(*ast.CompositeLit); ok {
			if kind, ok := value.Type.(*ast.Ident); ok && kind.Name == "assignmentState" {
				return value.End()
			}
		}
	}
	return token.NoPos
}

func assignmentMethodCalls(body *ast.BlockStmt, receiverName string) []assignmentCall {
	var calls []assignmentCall
	for node := range ast.Preorder(body) {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			continue
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			continue
		}
		receiver, direct := selector.X.(*ast.Ident)
		if selector.Sel.Name == "GetOwned" || selector.Sel.Name == "GetOwnedBy" || (direct && receiver.Name == receiverName) {
			calls = append(calls, assignmentCall{selector.Sel.Name, call.End()})
		}
	}
	// An argument can itself make a call before the call receiving it executes.
	slices.SortFunc(calls, func(a, b assignmentCall) int { return cmp.Compare(a.at, b.at) })
	return calls
}

func checkCapturedRelease(t *testing.T, calls map[string][]assignmentCall, name string, at token.Pos) int {
	t.Helper()
	refreshed := false
	for _, call := range calls[name] {
		if call.at < at {
			continue
		}
		if call.name == "releaseAttempt" {
			if refreshed {
				t.Errorf("%s reads a current token after capturing the attempt to release", name)
			}
			return 1
		}
		refreshed = refreshed || readsCurrentAssignment(calls, call.name, nil)
	}
	return 0
}

func readsCurrentAssignment(calls map[string][]assignmentCall, name string, parents []string) bool {
	if name == "GetOwned" || name == "GetOwnedBy" {
		return true
	}
	if slices.Contains(parents, name) {
		return false
	}
	for _, next := range calls[name] {
		if readsCurrentAssignment(calls, next.name, append(parents, name)) {
			return true
		}
	}
	return false
}

func TestCollectorSkipsWaitersOfOtherGangs(t *testing.T) {
	const absent = 32
	const forming = 8
	f := newPermitFleet(t, fleetShape{domains: forming, gangSize: 2, gangs: absent + forming})
	now := time.Unix(0, 0)
	f.plugin.now = func() time.Time { return now }
	for g := range absent {
		if g%2 == 0 {
			gang, found := resolveGang(f.member(g, 0), f.plugin.pgReader, testKey)
			if !found {
				t.Fatal("the PodGroup is missing")
			}
			if _, ok := f.plugin.assignments.Hold(gang.placementGang(), fleetDomainName(0), gang.minMember, nil, now.Add(gang.timeout)); !ok {
				t.Fatalf("gang %d could not reserve a domain", g)
			}
		}
		if !f.placeTogether(f.byGang[fleetGangKey(g)]) {
			t.Fatalf("gang %d could not take its two nodes", g)
		}
		f.removeGang(g)
	}
	for g := absent; g < absent+forming; g++ {
		if got := f.scheduleOne(f.member(g, 0)); got != cycleWaiting {
			t.Fatalf("gang %d could not wait for its second pod", g)
		}
	}
	now = now.Add(f.plugin.pgReader.(fleetReader)[fleetGangKey(0)].timeout)
	f.plugin.gcAssignments()
	before := f.reads
	f.plugin.gcAssignments()
	reads := f.reads.since(before)
	t.Logf("collector visited %d waiting pods in %d scans", reads.waitingPods, reads.waitingScans)
	if reads.waitingPods > forming {
		t.Fatalf("collector visited %d waiting pods across %d scans for %d absent gangs and %d waiting pods",
			reads.waitingPods, reads.waitingScans, absent, forming)
	}
}

func TestCollectorRejectsTheLastWaiterOfAnAbsentGang(t *testing.T) {
	s := newGangStory(t, 2)
	s.schedule(t, cycleWaiting, 0)
	// The last member has a node. Its binding cycle has yet to admit its sibling.
	_, node := s.reserveOne(s.member(0, 1))
	if node == "" {
		t.Fatal("the last member did not get a node")
	}
	waiter := s.handle.waiting[s.member(0, 0).UID]
	s.removeGang(0)
	s.plugin.gcAssignments()
	if !waiter.rejected {
		t.Fatal("the scheduler kept a waiting pod after both pods disappeared")
	}
	if _, exists := assignedDomain(s.plugin.assignments, fleetGangKey(0)); exists {
		t.Fatal("the scheduler kept the placement of an unfinished gang")
	}
}

// The collector drops the incomplete membership record when the last pod is gone.

// TestGC_GangWithNoPods_DropsIncompleteSetRecord: the incomplete-set record of a gang whose
// pods are all gone is dropped by the assignment garbage collector; a live gang's
// record survives.
func TestGC_GangWithNoPods_DropsIncompleteSetRecord(t *testing.T) {
	g := &GangPack{assignments: placement.New(), podLister: fakeGangPodLister{pods: []*v1.Pod{gangPod("team", "live")}}}
	g.markTemplatesIncomplete(gangInfo{key: "team/live"})
	g.markTemplatesIncomplete(gangInfo{key: "team/gone"})

	g.gcAssignments()

	if !g.clearTemplatesIncomplete(gangInfo{key: "team/live"}) {
		t.Fatal("record for a gang with live pods must survive GC")
	}
	if g.clearTemplatesIncomplete(gangInfo{key: "team/gone"}) {
		t.Fatal("record for a gang with no live pods must be pruned by GC")
	}
}

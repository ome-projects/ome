package gangpack

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/events"
	"k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// The next scheduling cycle sees the pods the API still has, including their current UIDs and nodes.
func (f *preemptionFixture) observePods(t *testing.T, incoming []*v1.Pod) {
	t.Helper()
	pods, err := f.client.CoreV1().Pods(f.member.Namespace).List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	byNode := make(map[string][]*v1.Pod)
	listed := slices.Clone(incoming)
	for i := range pods.Items {
		pod := &pods.Items[i]
		byNode[pod.Spec.NodeName] = append(byNode[pod.Spec.NodeName], pod)
		listed = append(listed, pod)
	}
	for i, info := range f.nodes {
		f.nodes[i] = nodeInfo(info.Node(), byNode[info.Node().Name]...)
	}
	f.g.podLister = &fakeGangPodLister{pods: listed}
	f.cachePods(t, listed...)
}

func TestPreemptionFinishesTheSelectedGang(t *testing.T) {
	for _, refused := range []string{"", "c-3"} {
		t.Run("refused="+refused, func(t *testing.T) {
			f := newPreemptionFixture(t, highPriority, 1)
			f.member.Spec.NodeSelector = map[string]string{testKey: "b"}
			incoming := []*v1.Pod{f.member}
			for i := 1; i < 4; i++ {
				member := f.member.DeepCopy()
				member.Name = fmt.Sprintf("h-%d", i)
				member.UID = types.UID(member.Name)
				incoming = append(incoming, member)
			}
			f.observePods(t, incoming)
			refuseOneDelete(f.client, refused)
			_, _, post := f.cycle(t)
			checkDeleteUIDs(t, f.client, f.running[4:]...)
			want := []string{"a-0", "a-1", "b-0", "b-1"}
			afterFirst := slices.Clone(want)
			if refused != "" {
				afterFirst = append(afterFirst, refused)
			}
			if left := f.remaining(t); !post.IsSuccess() || !slices.Equal(left, afterFirst) {
				t.Fatalf("first pass left %v, want %v. PostFilter: %v", left, afterFirst, post)
			}
			f.observePods(t, incoming)
			f.clock = f.clock.Add(30 * time.Second)
			pre, _, _ := f.cycle(t)
			if left := f.remaining(t); !slices.Equal(left, want) {
				t.Fatalf("after 30s, %s still holds its node after %d retry deletes: %v", refused, podDeleteCount(f.client), pre)
			}
			if refused != "" {
				checkDeleteUIDs(t, f.client, f.running[7])
			} else {
				checkDeleteUIDs(t, f.client)
			}
			f.observePods(t, incoming)
			if pre, _, _ := f.cycle(t); !pre.IsSuccess() {
				t.Fatalf("the four free nodes must admit the incoming gang: %v", pre)
			}
		})
	}
}

// TestPreempt_FreesTheDomainThatEvictsTheLowestPriority: the gang fits no domain,
// so PostFilter evicts both low-priority gangs of domain a, whole, and holds
// the domain; the medium-priority gang in domain b is untouched. The domain's
// hold lasts the gang's gate wait, since the evicted pods declare no grace period.
func TestPreempt_FreesTheDomainThatEvictsTheLowestPriority(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	pre, res, post := f.cycle(t)
	if pre.Code() != framework.Unschedulable || !strings.Contains(pre.Message(), "no domain has room") {
		t.Fatalf("PreFilter = %v, want Unschedulable with no domain has room", pre)
	}
	if !post.IsSuccess() || res == nil || res.Mode() != framework.ModeNoop {
		t.Fatalf("PostFilter = %v %+v, want Success with no nomination", post, res)
	}
	if !strings.Contains(post.Message(), "gang team/a, gang team/b") || !strings.Contains(post.Message(), "domain a") {
		t.Fatalf("PostFilter message %q does not name the evicted gangs and the domain", post.Message())
	}
	if got, want := strings.Join(f.remaining(t), ","), "c-0,c-1,c-2,c-3"; got != want {
		t.Fatalf("pods left = %s, want %s", got, want)
	}
	until, _, held := f.g.assignments.HeldUntil("team/h")
	domain, _, remaining, _ := f.g.assignments.GetOwned("team/h")
	if !held || domain.Name != "a" || remaining != 4 || !until.Equal(f.clock.Add(time.Minute)) {
		t.Fatalf("hold = %v domain %s remaining %d until %v, want domain a, 4 reserved, until %v",
			held, domain.Name, remaining, until, f.clock.Add(time.Minute))
	}
}

// TestPreempt_HeldGangWaitsWithoutEvictingAgainThenPlacesInTheDomain: while the
// evicted pods are still in the snapshot, every retry waits on the held domain and
// evicts nothing more; once they are gone, the gang plans into that domain.
func TestPreempt_HeldGangWaitsWithoutEvictingAgainThenPlacesInTheDomain(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	f.cycle(t)
	before := f.remaining(t)

	pre, _, post := f.cycle(t)
	if pre.Code() != framework.Unschedulable || !strings.Contains(pre.Message(), "waiting for evicted pods to leave domain a") {
		t.Fatalf("retry PreFilter = %v, want a wait on the held domain", pre)
	}
	if post.IsSuccess() || strings.Join(f.remaining(t), ",") != strings.Join(before, ",") {
		t.Fatalf("retry PostFilter = %v and pods %v, want no further eviction", post, f.remaining(t))
	}

	// The evicted pods leave the snapshot: domain a is empty.
	for i := range f.nodes[:4] {
		f.nodes[i] = nodeInfo(gpuNode(f.nodes[i].Node().Name, "a", "4"))
	}
	pre, _, _ = f.cycle(t)
	if !pre.IsSuccess() {
		t.Fatalf("PreFilter after the evicted pods left = %v, want Success", pre)
	}
}

// TestPreempt_DoesNotEvictEqualOrHigherPriority: a gang that outranks nothing
// in any domain evicts nothing and holds nothing.
func TestPreempt_DoesNotEvictEqualOrHigherPriority(t *testing.T) {
	f := newPreemptionFixture(t, lowPriority, 1)
	_, _, post := f.cycle(t)
	if post.Code() != framework.Unschedulable || !strings.Contains(post.Message(), "no domain can be freed") {
		t.Fatalf("PostFilter = %v, want Unschedulable: no domain can be freed", post)
	}
	if len(f.remaining(t)) != 8 || f.g.assignments.Len() != 0 {
		t.Fatalf("pods %v, assignments %d: want all 8 pods and no hold", f.remaining(t), f.g.assignments.Len())
	}
}

// TestPreempt_OffWithoutConfiguration: with no preemption block the plugin
// never preempts: the gang waits, and nothing is evicted.
func TestPreempt_OffWithoutConfiguration(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 0)
	_, res, post := f.cycle(t)
	if post.Code() != framework.Unschedulable || post.Message() != "" || res != nil {
		t.Fatalf("PostFilter = %v %+v, want a bare Unschedulable", post, res)
	}
	if len(f.remaining(t)) != 8 {
		t.Fatalf("pods %v, want all 8", f.remaining(t))
	}
}

func TestPreempt_PolicyNeverEvictsNothing(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	never := v1.PreemptNever
	f.member.Spec.PreemptionPolicy = &never
	_, _, post := f.cycle(t)
	if post.IsSuccess() || !strings.Contains(post.Message(), "preemption policy is Never") || len(f.remaining(t)) != 8 {
		t.Fatalf("PostFilter = %v, pods %v: want no preemption", post, f.remaining(t))
	}
}

func TestMemberThatCannotPreemptWaitsForItsSiblingToRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		priority int32
		policy   v1.PreemptionPolicy
		canEvict bool
	}{
		{"nonpreempting member", highPriority, v1.PreemptNever, false},
		{"member of equal priority", lowPriority, v1.PreemptLowerPriority, false},
		{"another higher priority member", mediumPriority, v1.PreemptLowerPriority, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := twoLowerPriorityGangs()
			selected := f.running[len(f.running)-1]
			incoming := slices.Clone(f.g.podLister.(*fakeGangPodLister).pods[len(f.running):])
			sibling := incoming[1]
			sibling.Spec.Priority = &tc.priority
			sibling.Spec.PreemptionPolicy = &tc.policy
			refuseOneDelete(f.client, selected.Name)
			f.cycle(t)
			checkDeleteUIDs(t, f.client, f.running...)
			f.observePods(t, incoming)
			f.member = sibling
			f.cycle(t)
			if !tc.canEvict {
				checkDeleteUIDs(t, f.client)
				if left := f.remaining(t); !slices.Equal(left, []string{selected.Name}) {
					t.Fatalf("the selected pod should still hold its node. Got %v", left)
				}
				f.member = incoming[0]
				f.cycle(t)
			}
			checkDeleteUIDs(t, f.client, selected)
			if left := f.remaining(t); len(left) != 0 {
				t.Fatalf("the higher priority member should finish the eviction. Got %v", left)
			}
		})
	}
}

func TestEvictionRetryCountsUnboundMembersWhenComparingPriorities(t *testing.T) {
	for _, refused := range []string{"unbound-worker", "b-worker"} {
		t.Run(refused, func(t *testing.T) {
			f := twoLowerPriorityGangs()
			unbound := runningPod("unbound-worker", "a", "", mediumPriority)
			pods := f.client.CoreV1().Pods(unbound.Namespace)
			if _, err := pods.Create(t.Context(), unbound, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			list := f.g.podLister.(*fakeGangPodLister)
			incoming := slices.Clone(list.pods[len(f.running):])
			priority := mediumPriority
			incoming[1].Spec.Priority = &priority
			list.pods = append(list.pods, unbound)
			refuseOneDelete(f.client, refused)
			f.cycle(t)
			checkDeleteUIDs(t, f.client, append(slices.Clone(f.running), unbound)...)
			f.observePods(t, incoming)
			f.client.ClearActions()

			f.member = incoming[1]
			pre, _, _ := f.cycle(t)
			if left := f.remaining(t); pre.Code() != framework.Unschedulable || !slices.Equal(left, []string{refused}) {
				t.Fatalf("priority-%d member must leave %s for its leader. Got delete count %d and remaining pods %v", priority, refused, podDeleteCount(f.client), left)
			}
			checkDeleteUIDs(t, f.client)
			f.member = incoming[0]
			f.cycle(t)
			if left := f.remaining(t); len(left) != 0 {
				t.Fatalf("the leader could not finish the eviction. Got %v", left)
			}
		})
	}
}

// Another gang already waits for a domain that preemption is freeing. The limit is one.
func TestPreempt_RespectsTheInFlightLimit(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	if _, ok := f.g.assignments.Hold(placement.Gang{Group: "team/other", TopologyKey: testKey}, "z", 1, []string{"z1"}, f.clock.Add(time.Hour)); !ok {
		t.Fatal("setup: Hold refused")
	}
	_, _, post := f.cycle(t)
	if post.IsSuccess() || !strings.Contains(post.Message(), "1 preemptions are already in flight") || len(f.remaining(t)) != 8 {
		t.Fatalf("PostFilter = %v, pods %v: want the limit to stop preemption", post, f.remaining(t))
	}
}

// TestPreempt_RoomReservedByAFormingGangIsNotPreemption: domain c is empty but
// a forming gang has reserved it. The gang waits for that reservation; evicting
// anyone would not help, so nothing is evicted.
func TestPreempt_RoomReservedByAFormingGangIsNotPreemption(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	var cNodes []string
	for _, name := range []string{"c1", "c2", "c3", "c4"} {
		f.nodes = append(f.nodes, nodeInfo(gpuNode(name, "c", "4")))
		cNodes = append(cNodes, name)
	}
	if _, _, ok := f.g.assignments.Choose(placement.Gang{Group: "team/forming", TopologyKey: testKey},
		topology.FreeByDomain{"c": 4}, map[string][]string{"c": cNodes}, 4); !ok {
		t.Fatal("setup: forming gang found no domain")
	}
	pre, _, post := f.cycle(t)
	if !strings.Contains(pre.Message(), "reserved for a forming gang") || post.IsSuccess() || len(f.remaining(t)) != 8 {
		t.Fatalf("PreFilter %v, PostFilter %v, pods %v: want a wait on the reservation, no eviction", pre, post, f.remaining(t))
	}
}

// TestPreempt_AfterTheHoldExpiresPodsStillShuttingDownCountAsLeaving: the
// evicted pods are still shutting down when the hold's time is up. The gang plans
// again, finds no room, and holds the same domain without evicting anyone new.
func TestPreempt_AfterTheHoldExpiresPodsStillShuttingDownCountAsLeaving(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 1)
	f.cycle(t)
	deleting := metav1.NewTime(f.clock.Add(30 * time.Second))
	for i := range f.nodes[:4] {
		pod := f.running[i].DeepCopy()
		pod.DeletionTimestamp = &deleting
		f.nodes[i] = nodeInfo(gpuNode(f.nodes[i].Node().Name, "a", "4"), pod)
	}
	f.clock = f.clock.Add(2 * time.Minute)

	_, res, post := f.cycle(t)
	if !post.IsSuccess() || res == nil || !strings.Contains(post.Message(), "holding domain a") {
		t.Fatalf("PostFilter = %v, want domain a held again with no new eviction", post)
	}
	until, _, held := f.g.assignments.HeldUntil("team/h")
	// The slowest pod is due to be gone 30s after the original clock, which is
	// already past; the hold then lasts the gang's gate wait.
	if !held || !until.Equal(f.clock.Add(time.Minute)) {
		t.Fatalf("hold = %v until %v, want until %v", held, until, f.clock.Add(time.Minute))
	}
	if got, want := strings.Join(f.remaining(t), ","), "c-0,c-1,c-2,c-3"; got != want {
		t.Fatalf("pods left = %s, want %s", got, want)
	}
}

// TestReleaseExpiredHolds_DropsAHoldNoMemberWaitsOn: the collector releases a
// hold whose time is up when no member of the gang waits at the gate, and
// leaves a hold that is still running.
func TestReleaseExpiredHolds_DropsAHoldNoMemberWaitsOn(t *testing.T) {
	f := newPreemptionFixture(t, highPriority, 2)
	expired := placement.Gang{Group: "team/expired", Owner: "u1", TopologyKey: testKey}
	running := placement.Gang{Group: "team/running", Owner: "u2", TopologyKey: testKey}
	if _, ok := f.g.assignments.Hold(expired, "x", 1, []string{"x1"}, f.clock.Add(-time.Second)); !ok {
		t.Fatal("setup: Hold refused")
	}
	if _, ok := f.g.assignments.Hold(running, "y", 1, []string{"y1"}, f.clock.Add(time.Second)); !ok {
		t.Fatal("setup: Hold refused")
	}
	f.g.releaseExpiredHolds()
	if _, _, held := f.g.assignments.HeldUntil("team/expired"); held {
		t.Fatal("an expired hold survived the collector")
	}
	if _, _, held := f.g.assignments.HeldUntil("team/running"); !held {
		t.Fatal("the collector released a hold whose time is not up")
	}
}

// TestCandidateUnits_GangsLeaveWholeAndOnlyBelowThePreemptor: a gang is one
// unit with every pod it has on a node; a gang with any pod at or above the
// preemptor's priority, or with room still reserved, is not eligible; pods
// already shutting down and the preemptor's own gang are not candidates.
func TestCandidateUnits_GangsLeaveWholeAndOnlyBelowThePreemptor(t *testing.T) {
	deleting := metav1.NewTime(time.Unix(1, 0))
	leaving := runningPod("leaving", "", "n5", lowPriority)
	leaving.DeletionTimestamp = &deleting
	mixed := runningPod("m-1", "m", "n4", highPriority)
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("n1", "a", "8"), runningPod("a-0", "a", "n1", lowPriority), runningPod("solo", "", "n1", lowPriority)),
		nodeInfo(gpuNode("n2", "b", "8"), runningPod("a-1", "a", "n2", lowPriority), runningPod("f-0", "f", "n2", lowPriority)),
		nodeInfo(gpuNode("n3", "a", "8"), runningPod("m-0", "m", "n3", lowPriority), runningPod("own", "h", "n3", lowPriority)),
		nodeInfo(gpuNode("n4", "a", "8"), mixed),
		nodeInfo(gpuNode("n5", "a", "8"), leaving),
	}
	preemptor := gangGPUPod("team", "h", "4")
	p := mediumPriority
	preemptor.Spec.Priority = &p
	units := candidateUnits(nodes, preemptor, func(gang string) bool { return gang == "team/f" })

	want := map[string]struct {
		pods     int
		eligible bool
	}{
		"gang team/a":   {2, true},
		"pod team/solo": {1, true},
		"gang team/f":   {1, false},
		"gang team/m":   {2, false},
	}
	if len(units) != len(want) {
		var got []string
		for k := range units {
			got = append(got, k)
		}
		t.Fatalf("units %v, want %d units", got, len(want))
	}
	for key, w := range want {
		u := units[key]
		if u == nil || u.unit.Pods != w.pods || u.eligible != w.eligible {
			t.Errorf("unit %s = %+v, want %d pods, eligible %v", key, u, w.pods, w.eligible)
		}
	}
	if units["gang team/a"].unit.Accelerators != 8 {
		t.Errorf("gang team/a accelerators = %d, want 8", units["gang team/a"].unit.Accelerators)
	}
}

// A second eviction waits for the first deadline while the scheduler still remembers it.
func TestRebuiltGangWaitsBeforeAnotherEviction(t *testing.T) {
	s := newGangStory(t, 2)
	now := time.Unix(0, 0)
	s.plugin.now = func() time.Time { return now }
	s.plugin.maxPreemptionsInFlight = 1
	gang, found := resolveGang(s.member(0, 0), s.plugin.pgReader, testKey)
	if !found {
		t.Fatal("the PodGroup is missing")
	}
	deadline := now.Add(gang.timeout)
	if _, ok := s.plugin.assignments.Hold(gang.placementGang(), fleetDomainName(0), s.size, s.names[0], deadline); !ok {
		t.Fatal("the first eviction could not reserve a domain")
	}
	s.scheduleWhole(t)
	s.replaceGang(gang.key, s.removeGang(0))
	for domain := range s.names {
		s.land(s.freeNode(t, domain))
	}
	priority := highPriority
	member := s.member(0, 0)
	member.Spec.Priority = &priority
	api := clientWithPlacedPods(s)
	s.plugin.handle = &fakeHandle{clientSet: api}
	now = deadline.Add(-time.Nanosecond)
	pre, post := retryRebuiltMember(t, s, member)
	if deletes := podDeleteCount(api); deletes != 0 || !strings.Contains(pre.Message(), "waiting for evicted pods") {
		t.Fatalf("scheduler sent %d pod deletion requests before the deadline (PreFilter %v, PostFilter %v)", deletes, pre, post)
	}
	now = deadline
	_, post = retryRebuiltMember(t, s, member)
	if deletes := podDeleteCount(api); deletes != 1 || !post.IsSuccess() {
		t.Fatalf("scheduler sent %d pod deletion requests at the deadline (PostFilter %v)", deletes, post)
	}
}

func clientWithPlacedPods(s *gangStory) *fake.Clientset {
	var objects []runtime.Object
	for _, node := range s.snapshot {
		for _, info := range node.GetPods() {
			pod := info.GetPod()
			pod.Spec.NodeName = node.Node().Name
			pod.Status.Phase = v1.PodRunning
			objects = append(objects, pod.DeepCopy())
		}
	}
	return fake.NewClientset(objects...)
}

func retryRebuiltMember(t *testing.T, s *gangStory, member *v1.Pod) (*framework.Status, *framework.Status) {
	t.Helper()
	state := newCycleState()
	_, pre := s.plugin.PreFilter(t.Context(), state, member, s.snapshot)
	if pre.IsSuccess() {
		t.Fatal("each domain has only one node free for the gang of two")
	}
	_, post := s.plugin.PostFilter(t.Context(), state, member, nil)
	return pre, post
}

func podDeleteCount(api *fake.Clientset) int {
	count := 0
	for _, action := range api.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "pods" {
			count++
		}
	}
	return count
}

func TestRebuiltGangLeavesANewNodeInADomainHeldForEviction(t *testing.T) {
	t.Run("one original node has the second label", func(t *testing.T) {
		checkNewNodeDuringEviction(t, true)
	})
	t.Run("only the new node has the second label", func(t *testing.T) {
		checkNewNodeDuringEviction(t, false)
	})
}

func checkNewNodeDuringEviction(t *testing.T, labelOriginal bool) {
	t.Helper()
	f := newPreemptionFixture(t, highPriority, 1)
	_, _, post := f.cycle(t)
	if !post.IsSuccess() || f.g.assignments.Holding() != 1 {
		t.Fatalf("the higher-priority gang needs its domain reserved, got %v", post)
	}

	const key = "topology.example.com/zone"
	for i := range f.nodes[:4] {
		f.nodes[i] = nodeInfo(gpuNode(f.nodes[i].Node().Name, "a", "4"))
	}
	f.nodes[0].Node().Spec.Unschedulable = true
	if labelOriginal {
		f.nodes[0].Node().Labels[key] = "zone-a"
	}
	newNode := gpuNode("added", "a", "4")
	newNode.Labels[key] = "zone-a"
	f.nodes = append(f.nodes, nodeInfo(newNode))
	if labelOriginal {
		requireFourthEvictionNode(t, f, newNode.Name)
	}
	returning := gangMember("returning", "worker", "4")
	returning.Spec.NodeSelector = map[string]string{key: "zone-a"}
	facts := f.g.pgReader.(fakeReader)["team/h"]
	facts.min, facts.topo, facts.to, facts.uid = 1, key, time.Minute, "returning-group"
	f.g.pgReader.(fakeReader)["team/returning"] = facts
	gang, ok := resolveGang(returning, f.g.pgReader, key)
	if !ok {
		t.Fatal("the returning pod must belong to its group")
	}
	f.g.assignments.Set(gang.placementGang(), "zone-a", 0, nil)
	state := newCycleState()
	result, st := f.g.PreFilter(t.Context(), state, returning, f.nodes)
	if st.IsSuccess() {
		t.Fatalf("the returning pod can take %v while the higher-priority gang still holds their domain", result.NodeNames)
	}
	if st.Code() != framework.Unschedulable || readAssignment(state) != nil {
		t.Fatalf("a pod waiting outside the domain gained an assignment: %v", st)
	}
	requireFourthEvictionNode(t, f, newNode.Name)
	_, id, _, _ := f.g.assignments.GetOwned("team/h")
	f.g.releaseAttempt(&assignmentState{gang: gangInfo{key: "team/h"}, commitment: id}, nil, false)
	result, st = f.g.PreFilter(t.Context(), newCycleState(), returning, f.nodes)
	if !st.IsSuccess() || !result.NodeNames.Has(newNode.Name) {
		t.Fatalf("the pod could not use the new node after the domain was released: %v, %v", result, st)
	}
}

func requireFourthEvictionNode(t *testing.T, f *preemptionFixture, name string) {
	t.Helper()
	high, st := f.g.PreFilter(t.Context(), newCycleState(), f.member, f.nodes)
	if !st.IsSuccess() || high.NodeNames.Len() != 4 || !high.NodeNames.Has(name) {
		t.Fatalf("the gang needs the added node to replace the cordoned node: %v, %v", high, st)
	}
}

func TestHeldGangsKeepTheirOriginalNodesWhenDomainsOverlap(t *testing.T) {
	checkSeparateEvictionNodes(t, nil, false)
}

func TestHeldGangsWithHostPortsKeepTheirOriginalNodes(t *testing.T) {
	ports := []v1.ContainerPort{{ContainerPort: 8080, HostPort: 8080, Protocol: v1.ProtocolTCP}}
	t.Run("shared node accepts pods", func(t *testing.T) {
		checkSeparateEvictionNodes(t, ports, false)
	})
	t.Run("shared node is cordoned", func(t *testing.T) {
		checkSeparateEvictionNodes(t, ports, true)
	})
}

func checkSeparateEvictionNodes(t *testing.T, ports []v1.ContainerPort, cordoned bool) {
	t.Helper()
	const zone = "topology.example.com/zone"
	f := newPreemptionFixture(t, highPriority, 2)
	f.member.Spec.Containers[0].Ports = ports
	members := reserveTwoDomains(t, f, zone)
	shared := gpuNode("added", "a", "4")
	shared.Labels[zone] = "west"
	shared.Spec.Unschedulable = cordoned
	f.nodes = append(f.nodes, nodeInfo(shared))
	f.h.snapshot = f.nodes

	for i, member := range members {
		t.Run(member.Name, func(t *testing.T) {
			originals := f.nodes[i*4 : (i+1)*4]
			want := sets.New[string]()
			for _, info := range originals {
				if !nodeports.Fits(member, info) {
					t.Fatalf("host port unavailable on original node %s", info.Node().Name)
				}
				want.Insert(info.Node().Name)
			}
			state := newCycleState()
			result, status := f.g.PreFilter(t.Context(), state, member, f.nodes)
			if !status.IsSuccess() || result == nil || !result.NodeNames.Equal(want) {
				t.Fatalf("%s needs its four original nodes %v, got %v, %v", member.Name, want, result, status)
			}
			if f.g.Filter(t.Context(), state, member, f.nodes[len(f.nodes)-1]).IsSuccess() {
				t.Fatal("the node in both reservations must stay free while both gangs wait")
			}
			node := originals[0].Node()
			if status := f.g.Filter(t.Context(), state, member, originals[0]); !status.IsSuccess() {
				t.Fatalf("filter refused original node %s: %v", node.Name, status)
			}
			assumed := member.DeepCopy()
			assumed.Spec.NodeName = node.Name
			originals[0] = nodeInfo(node, assumed)
			if status := f.g.Reserve(t.Context(), state, assumed, node.Name); !status.IsSuccess() {
				t.Fatalf("could not reserve original node %s: %v", node.Name, status)
			}
		})
	}
}

func TestEvictionLeavesPodsThatNowBelongToAnotherGang(t *testing.T) {
	f, member := domainWithOneUnboundPod(t)
	pods := f.client.CoreV1().Pods(member.Namespace)
	member, err := pods.Get(t.Context(), member.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	member.Labels[podGroupLabel] = "other"
	member, err = pods.Update(t.Context(), member, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	peer := runningPod("other-worker", "other", "", lowPriority)
	if _, err := pods.Create(t.Context(), peer, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.cachePods(t, member, peer)
	f.client.ClearActions()
	pre, _, _ := f.cycle(t)
	if !pre.IsSuccess() || !slices.Equal(f.remaining(t), []string{peer.Name, member.Name}) {
		t.Fatalf("the two pods in the unselected gang should stay together. Got %v, scheduling result %v", f.remaining(t), pre)
	}
	checkDeleteUIDs(t, f.client)
}

func TestEvictionUsesTheVersionThatStillNamedTheSelectedGang(t *testing.T) {
	for _, change := range []string{"before status", "before delete"} {
		t.Run(change, func(t *testing.T) {
			f, member := domainWithOneUnboundPod(t)
			member = member.DeepCopy()
			member.ResourceVersion = "1"
			f.cachePods(t, member)
			refuseChangedPodVersion(t, f.client, member, change)
			pre, _, _ := f.cycle(t)
			if pre.Code() != framework.Error {
				t.Fatalf("the newer pod version should stop this request. Got %v", pre)
			}
			member.Labels[podGroupLabel] = "other"
			f.cachePods(t, member)
			f.client.ClearActions()
			pre, _, _ = f.cycle(t)
			if !pre.IsSuccess() || len(f.client.Actions()) != 0 {
				t.Fatalf("the scheduler should leave the new group alone. Got %v and %v", pre, f.client.Actions())
			}
		})
	}
}

func refuseChangedPodVersion(t *testing.T, client *fake.Clientset, pod *v1.Pod, change string) {
	t.Helper()
	client.PrependReactor("patch", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
		var patch v1.Pod
		if err := json.Unmarshal(a.(clienttesting.PatchAction).GetPatch(), &patch); err != nil {
			t.Error(err)
		}
		if patch.ResourceVersion != pod.ResourceVersion {
			t.Errorf("status request names version %q, want %q", patch.ResourceVersion, pod.ResourceVersion)
		}
		if change == "before status" {
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pod.Name, errors.New("pod version differs"))
		}
		marked := pod.DeepCopy()
		marked.ResourceVersion = "2"
		return true, marked, nil
	})
	client.PrependReactor("delete", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
		pre := a.(clienttesting.DeleteAction).GetDeleteOptions().Preconditions
		if change != "before delete" || pre == nil || pre.ResourceVersion == nil || *pre.ResourceVersion != "2" {
			t.Errorf("delete must name the version returned by the status write. Got %+v", pre)
		}
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pod.Name, errors.New("pod version differs"))
	})
}

func twoLowerPriorityGangs() *preemptionFixture {
	f := &preemptionFixture{clock: time.Unix(100, 0)}
	var objects []runtime.Object
	for _, group := range []string{"a", "b"} {
		for _, member := range []string{"leader", "worker"} {
			pod := runningPod(group+"-"+member, group, "node", lowPriority)
			f.running = append(f.running, pod)
			objects = append(objects, pod)
		}
	}
	f.client = fake.NewClientset(objects...)
	f.nodes = []framework.NodeInfo{nodeInfo(gpuNode("node", "room", "16"), f.running...)}
	f.h = &fakeHandle{clientSet: f.client}
	f.member = runningPod("leader", "incoming", "", highPriority)
	listed := slices.Concat(f.running, []*v1.Pod{
		f.member, runningPod("worker-1", "incoming", "", highPriority),
		runningPod("worker-2", "incoming", "", highPriority), runningPod("worker-3", "incoming", "", highPriority),
	})
	f.g = &GangPack{
		handle: f.h, assignments: placement.New(),
		pgReader:               fakeReader{"team/incoming": {min: 4, topo: testKey, to: time.Minute, uid: "group"}},
		podLister:              &fakeGangPodLister{pods: listed},
		maxPreemptionsInFlight: 1,
		now:                    func() time.Time { return f.clock },
	}
	return f
}

// The fake API refuses one delete once. Like the API server, it also refuses
// a delete that names the UID of a different pod.
func refuseOneDelete(client *fake.Clientset, refused string) map[string]*v1.Pod {
	observed := make(map[string]*v1.Pod)
	client.PrependReactor("delete", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		request := action.(clienttesting.DeleteAction)
		name := request.GetName()
		pod, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), name)
		if err != nil {
			return true, nil, err
		}
		observed[name] = pod.(*v1.Pod)
		if name == refused {
			refused = ""
			return true, nil, apierrors.NewServiceUnavailable("pod deletion temporarily unavailable")
		}
		pre := request.GetDeleteOptions().Preconditions
		if pre != nil && pre.UID != nil && *pre.UID != pod.(*v1.Pod).UID {
			return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), name, errors.New("pod UID differs"))
		}
		return false, nil, nil
	})
	return observed
}

func checkDeleteUIDs(t *testing.T, client *fake.Clientset, selected ...*v1.Pod) {
	t.Helper()
	want := make(map[string]types.UID)
	for _, pod := range selected {
		want[pod.Namespace+"/"+pod.Name] = pod.UID
	}
	got := make(map[string]types.UID)
	for _, action := range client.Actions() {
		if !action.Matches("delete", "pods") {
			continue
		}
		request := action.(clienttesting.DeleteAction)
		key := request.GetNamespace() + "/" + request.GetName()
		pre := request.GetDeleteOptions().Preconditions
		_, repeated := got[key]
		if pre == nil || pre.UID == nil || repeated {
			t.Fatalf("missing UID or repeated delete for %s: %+v", key, pre)
		}
		got[key] = *pre.UID
	}
	if !maps.Equal(got, want) {
		t.Fatalf("delete requests by pod and UID = %v, want %v", got, want)
	}
	client.ClearActions()
}

func TestOneRefusedDeleteKeepsTheReservationAndRetriesWithTheSelectedUIDs(t *testing.T) {
	before := counterValue(t, gangPreemptionEvictedPods)
	f := twoLowerPriorityGangs()
	replaced, refused := f.running[0], f.running[3]
	observed := refuseOneDelete(f.client, refused.Name)
	_, _, post := f.cycle(t)
	if !post.IsSuccess() || !strings.HasPrefix(post.Message(), "evicted 3 ") {
		t.Fatalf("first preemption = %v, want three successful deletes", post)
	}
	checkDeleteUIDs(t, f.client, f.running...)
	if left := f.remaining(t); !slices.Equal(left, []string{refused.Name}) {
		t.Fatalf("pods left after partial eviction = %v, want [%s]", left, refused.Name)
	}
	const group = "team/incoming"
	until, id, held := f.g.assignments.HeldUntil(group)
	domain, token, slots, found := f.g.assignments.GetOwned(group)
	if !held || !found || domain.Name != "room" || token != id || slots != 4 || !until.Equal(f.clock.Add(time.Minute)) {
		t.Fatalf("after three deletes: domain %v, slots %d, held %t until %v, want room for four until the gate timeout", domain, slots, held, until)
	}
	if status := f.g.Filter(t.Context(), newCycleState(), &v1.Pod{}, f.nodes[0]); status.Code() != framework.UnschedulableAndUnresolvable {
		t.Fatalf("another pod could take the reserved node after three deletes: %v", status)
	}
	newPod := runningPod(replaced.Name, "a", "", highPriority)
	newPod.UID = "replacement"
	pods := f.client.CoreV1().Pods(newPod.Namespace)
	if _, err := pods.Create(t.Context(), newPod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// The scheduler has seen two deletions. It still sees the old UID for
	// the third pod while the API already holds its replacement.
	replaced, refused = observed[replaced.Name], observed[refused.Name]
	f.cachePods(t, replaced, refused)
	f.nodes[0] = nodeInfo(f.nodes[0].Node(), replaced, refused)
	list := f.g.podLister.(*fakeGangPodLister)
	list.pods = slices.DeleteFunc(list.pods, func(p *v1.Pod) bool { return p == f.running[1] || p == f.running[2] })
	f.clock = f.clock.Add(30 * time.Second)
	pre, _, post := f.cycle(t)
	if pre.Code() != framework.Unschedulable || !strings.Contains(pre.Message(), "waiting for evicted pods") || post.IsSuccess() {
		t.Fatalf("retry during the reservation = %v, %v, want a wait", pre, post)
	}
	checkDeleteUIDs(t, f.client, refused)
	if left := f.remaining(t); !slices.Equal(left, []string{newPod.Name}) {
		t.Fatalf("pods left during the reservation = %v, want [%s]", left, newPod.Name)
	}
	f.clock = until.Add(-time.Nanosecond)
	pre, _, post = f.cycle(t)
	if pre.Code() != framework.Unschedulable || !strings.Contains(pre.Message(), "waiting for evicted pods") || post.IsSuccess() {
		t.Fatalf("last pass before expiry = %v, %v, want a wait", pre, post)
	}
	checkDeleteUIDs(t, f.client)
	if end, token, ok := f.g.assignments.HeldUntil(group); !ok || token != id || !end.Equal(until) {
		t.Fatalf("waiting changed the reservation: id %d until %v, want id %d until %v", token, end, id, until)
	}
	f.clock = until
	_, _, post = f.cycle(t)
	if !post.IsSuccess() || !strings.HasPrefix(post.Message(), "evicted 0 ") {
		t.Fatalf("the API had already removed the selected pod. Got %v", post)
	}
	checkDeleteUIDs(t, f.client, replaced, refused)
	if delta := counterValue(t, gangPreemptionEvictedPods) - before; delta != 4 {
		t.Fatalf("the counter reported %.0f evictions for four original pods", delta)
	}
	if left := f.remaining(t); !slices.Equal(left, []string{newPod.Name}) {
		t.Fatalf("pods left after retry = %v, want [%s]", left, newPod.Name)
	}
	if live, err := pods.Get(t.Context(), newPod.Name, metav1.GetOptions{}); err != nil || live.UID != newPod.UID {
		t.Fatalf("replacement with UID %s did not survive: pod %v, error %v", newPod.UID, live, err)
	}
}

func TestGangCanLeaveAnEvictionDomainThatLostItsNodes(t *testing.T) {
	f, member := domainWithOneUnboundPod(t)
	f.nodes = []framework.NodeInfo{nodeInfo(gpuNode("other-node", "other", "16"))}
	refuseOneDelete(f.client, member.Name)
	pre, _, _ := f.cycle(t)
	domain, _, _, ok := f.g.assignments.GetOwned("team/incoming")
	if !pre.IsSuccess() || !ok || domain.Name != "other" {
		t.Fatalf("four places are free in the only remaining domain. Got %v and reservation %v", pre, domain)
	}
	checkDeleteUIDs(t, f.client)
}

func TestEvictionStopsSendingRequestsWhenTheReservationEnds(t *testing.T) {
	for _, end := range []string{"expired", "released", "expired during status retry"} {
		t.Run(end, func(t *testing.T) {
			f, member := domainWithOneUnboundPod(t)
			const group = "team/incoming"
			until, id, _ := f.g.assignments.HeldUntil(group)
			f.clock = until.Add(-time.Nanosecond)
			patches := 0
			f.client.PrependReactor("patch", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
				patches++
				switch end {
				case "released":
					f.g.assignments.Release(group, id, nil)
				case "expired during status retry":
					f.clock = until
					if patches == 1 {
						return true, nil, apierrors.NewServiceUnavailable("status temporarily unavailable")
					}
				default:
					f.clock = until
				}
				return false, nil, nil
			})
			pre, _, _ := f.cycle(t)
			if patches != 1 || podDeleteCount(f.client) != 0 || !slices.Equal(f.remaining(t), []string{member.Name}) {
				t.Fatalf("after the reservation ended, the scheduler sent %d more status requests and %d deletes", patches-1, podDeleteCount(f.client))
			}
			if !pre.IsSuccess() {
				t.Fatalf("the gang can use all four places: %v", pre)
			}
		})
	}
}

func domainWithOneUnboundPod(t *testing.T) (*preemptionFixture, *v1.Pod) {
	t.Helper()
	f := twoLowerPriorityGangs()
	member := runningPod("unbound", "a", "", lowPriority)
	if _, err := f.client.CoreV1().Pods(member.Namespace).Create(t.Context(), member, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	list := f.g.podLister.(*fakeGangPodLister)
	list.pods = append(list.pods, member)
	refuseOneDelete(f.client, member.Name)
	_, _, post := f.cycle(t)
	if !post.IsSuccess() || !slices.Equal(f.remaining(t), []string{member.Name}) {
		t.Fatalf("only the unbound member should remain after four deletes: %v", post)
	}
	checkDeleteUIDs(t, f.client, append(slices.Clone(f.running), member)...)
	f.nodes[0] = nodeInfo(f.nodes[0].Node())
	f.cachePods(t, member)
	return f, member
}

func TestExpiredReservationReplansTheDeleteThatTheAPIRefused(t *testing.T) {
	f := twoLowerPriorityGangs()
	member := f.running[len(f.running)-1]
	incoming := slices.Clone(f.g.podLister.(*fakeGangPodLister).pods[len(f.running):])
	refuseOneDelete(f.client, member.Name)
	f.cycle(t)
	checkDeleteUIDs(t, f.client, f.running...)
	f.observePods(t, incoming)
	until, original, _ := f.g.assignments.HeldUntil("team/incoming")
	f.clock = until.Add(-time.Nanosecond)
	refuseOneDelete(f.client, member.Name)
	if pre, _, _ := f.cycle(t); pre.Code() != framework.Error {
		t.Fatalf("the API refused the delete before the deadline. Got %v", pre)
	}
	checkDeleteUIDs(t, f.client, member)
	if left := f.remaining(t); !slices.Equal(left, []string{member.Name}) {
		t.Fatalf("one pod should still hold its node at the deadline. Got %v", left)
	}
	f.clock = until
	_, _, post := f.cycle(t)
	_, next, held := f.g.assignments.HeldUntil("team/incoming")
	if !post.IsSuccess() || !held || next == original {
		t.Fatalf("the scheduler should choose a new reservation. Got %v and reservation %d", post, next)
	}
	checkDeleteUIDs(t, f.client, member)
	if left := f.remaining(t); len(left) != 0 {
		t.Fatalf("the fourth pod still occupies its node after the new request: %v", left)
	}
}

func TestEvictionWaitsOnlyForPodsThatStillNeedADelete(t *testing.T) {
	for _, observation := range []string{"gone", "terminating", "changed topology", "changed topology with the same domain name"} {
		t.Run(observation, func(t *testing.T) {
			f, member := domainWithOneUnboundPod(t)
			switch observation {
			case "gone":
				pods := f.client.CoreV1().Pods(member.Namespace)
				if err := pods.Delete(t.Context(), member.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				f.cachePods(t)
			case "terminating":
				member = member.DeepCopy()
				now := metav1.NewTime(f.clock)
				member.DeletionTimestamp = &now
				f.cachePods(t, member)
			case "changed topology", "changed topology with the same domain name":
				groups := f.g.pgReader.(fakeReader)
				facts := groups["team/incoming"]
				facts.topo = "other-key"
				groups["team/incoming"] = facts
				node := f.nodes[0].Node().DeepCopy()
				node.Labels[facts.topo] = "new-room"
				if observation == "changed topology with the same domain name" {
					node.Labels[facts.topo] = node.Labels[testKey]
				}
				f.nodes[0] = nodeInfo(node)
			}
			f.client.ClearActions()
			pre, _, _ := f.cycle(t)
			if !pre.IsSuccess() || len(f.client.Actions()) != 0 {
				t.Fatalf("the scheduler should use the four free places without another request: %v, actions %v", pre, f.client.Actions())
			}
		})
	}
}

func TestUnboundMemberIsEvictedOnlyDuringTheOriginalReservation(t *testing.T) {
	for _, when := range []string{"before expiry", "at expiry", "new PodGroup", "new reservation"} {
		t.Run(when, func(t *testing.T) {
			f, member := domainWithOneUnboundPod(t)
			gang, _ := resolveGang(f.member, f.g.pgReader, testKey)
			until, id, _ := f.g.assignments.HeldUntil(gang.key)
			f.clock = until.Add(-time.Nanosecond)
			switch when {
			case "before expiry":
				refuseOneDelete(f.client, member.Name)
				pre, _, _ := f.cycle(t)
				if pre.Code() != framework.Error || !strings.Contains(pre.Message(), "It will retry. Check the scheduler log") {
					t.Fatalf("another refusal should tell the operator when to check the scheduler log. Got %v", pre)
				}
				checkDeleteUIDs(t, f.client, member)
			case "at expiry":
				f.clock = until
			case "new PodGroup":
				groups := f.g.pgReader.(fakeReader)
				facts := groups[gang.key]
				facts.uid = "new-group"
				groups[gang.key] = facts
			case "new reservation":
				f.g.assignments.Release(gang.key, id, nil)
				if _, ok := f.g.assignments.Hold(gang.placementGang(), "room", 4, []string{"node"}, until); !ok {
					t.Fatal("could not reserve the free node for the new attempt")
				}
			}
			if pre, _, _ := f.cycle(t); !pre.IsSuccess() {
				t.Fatalf("the incoming gang should fit: %v", pre)
			}
			if when == "before expiry" {
				checkDeleteUIDs(t, f.client, member)
				if left := f.remaining(t); len(left) != 0 {
					t.Fatalf("pods left from the selected gang = %v", left)
				}
			} else {
				checkDeleteUIDs(t, f.client)
				if left := f.remaining(t); !slices.Equal(left, []string{member.Name}) {
					t.Fatalf("the unbound pod must survive the end of the reservation, got %v", left)
				}
			}
		})
	}
}

func TestPodAlreadyGoneDoesNotCountAsAnotherEviction(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			f, selected := domainWithOneUnboundPod(t)
			pods := f.client.CoreV1().Pods(selected.Namespace)
			if marked {
				current, err := pods.Get(t.Context(), selected.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				f.cachePods(t, current)
			}
			if err := pods.Delete(t.Context(), selected.Name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			recorder := events.NewFakeRecorder(1)
			f.h.recorder = recorder
			before := counterValue(t, gangPreemptionEvictedPods)
			pre, _, _ := f.cycle(t)
			delta := counterValue(t, gangPreemptionEvictedPods) - before
			if !pre.IsSuccess() || delta != 0 || len(recorder.Events) != 0 {
				t.Fatalf("the API had already removed the pod. Got %v, %.0f more evictions and %d events", pre, delta, len(recorder.Events))
			}
		})
	}
}

func TestRefusedEvictionCannotMarkOrDeleteAReplacement(t *testing.T) {
	f, original := domainWithOneUnboundPod(t)
	pods := f.client.CoreV1().Pods(original.Namespace)
	if err := pods.Delete(t.Context(), original.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := original.DeepCopy()
	replacement.UID = "new-member"
	if _, err := pods.Create(t.Context(), replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	// The cache still has the original pod. The API checks the UID on a status patch.
	f.client.PrependReactor("patch", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		request := action.(clienttesting.PatchAction)
		var patch v1.Pod
		if err := json.Unmarshal(request.GetPatch(), &patch); err != nil {
			return true, nil, err
		}
		if request.GetSubresource() != "status" || patch.UID != original.UID {
			t.Errorf("expected a status patch for UID %s, got %s", original.UID, request.GetPatch())
		}
		return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), request.GetName(), errors.New("pod UID differs"))
	})
	if pre, _, _ := f.cycle(t); pre.Code() != framework.Error {
		t.Fatalf("the refused status patch should retry the gang: %v", pre)
	}
	checkDeleteUIDs(t, f.client)
	f.cachePods(t, replacement)
	if pre, _, _ := f.cycle(t); !pre.IsSuccess() || len(f.client.Actions()) != 0 {
		t.Fatalf("the gang should fit with no API requests after observing the new UID: %v, %v", pre, f.client.Actions())
	}
	live, err := pods.Get(t.Context(), replacement.Name, metav1.GetOptions{})
	if err != nil || live.UID != replacement.UID || len(live.Status.Conditions) != 0 {
		t.Fatalf("expected the replacement to survive with its own status, got %v, %v", live, err)
	}
}

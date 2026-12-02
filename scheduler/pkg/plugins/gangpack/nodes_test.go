package gangpack

import (
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/kube-scheduler/framework"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// TestNodeSchedulable_CordonedOrUntoleratedTaint_IsFalse: a node is schedulable for the pod only when it is not
// cordoned and its NoSchedule taints are tolerated — capacity alone is not enough.
func TestNodeSchedulable_CordonedOrUntoleratedTaint_IsFalse(t *testing.T) {
	pod := gpuPod("4") // no tolerations
	if !nodeSchedulable(gpuNode("n", "a", "4"), pod) {
		t.Fatal("plain node should be schedulable")
	}
	if nodeSchedulable(cordoned(gpuNode("n", "a", "4")), pod) {
		t.Fatal("cordoned node should not be schedulable")
	}
	if nodeSchedulable(tainted(gpuNode("n", "a", "4"), "x"), pod) {
		t.Fatal("node with an untolerated NoSchedule taint should not be schedulable")
	}
	tolerant := gpuPod("4")
	tolerant.Spec.Tolerations = []v1.Toleration{{Key: "x", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}}
	if !nodeSchedulable(tainted(gpuNode("n", "a", "4"), "x"), tolerant) {
		t.Fatal("node with a tolerated taint should be schedulable")
	}
	if nodeSchedulable(nil, pod) {
		t.Fatal("nil node should not be schedulable")
	}
}

// TestFreeByDomain_CordonedOrTaintedNodes_CountsThemNotFree: a cordoned (or untolerated-taint) node
// has capacity but is NOT counted free — otherwise Choose would take a domain the
// framework's Filter then rejects, and the gang would never bind.
func TestFreeByDomain_CordonedOrTaintedNodes_CountsThemNotFree(t *testing.T) {
	pod := gpuPod("4")
	nodes := []framework.NodeInfo{
		nodeInfo(cordoned(gpuNode("a1", "a", "4"))),     // a: cordoned
		nodeInfo(tainted(gpuNode("a2", "a", "4"), "x")), // a: untolerated taint
		nodeInfo(gpuNode("b1", "b", "4")),               // b: free
	}
	free := freeByDomain(nodes, testKey, pod)
	if free["a"] != 0 {
		t.Fatalf("domain a free=%d, want 0 (all nodes unschedulable)", free["a"])
	}
	if free["b"] != 1 {
		t.Fatalf("domain b free=%d, want 1", free["b"])
	}
}

func TestDomainOf_LabelledUnlabelledOrNilNode_ReturnsLabelOrEmpty(t *testing.T) {
	if got := domainOf(gpuNode("n", "d7", "4"), testKey); got != "d7" {
		t.Fatalf("domainOf = %q want d7", got)
	}
	if got := domainOf(gpuNode("n", "", "4"), testKey); got != "" {
		t.Fatalf("domainOf(no label) = %q want empty", got)
	}
	if got := domainOf(nil, testKey); got != "" {
		t.Fatalf("domainOf(nil) = %q want empty", got)
	}
}

// TestFreeByDomain_MixedSnapshot_CountsNodesWherePodFits: build topology.FreeByDomain from a framework node snapshot,
// free-ness inferred from whether the GANG POD's own requests fit — no configured
// accelerator name. Only nodes that both carry a domain label and could hold the
// pod's resource (allocatable > 0 for it) participate; free = the pod fits; an
// all-occupied domain still appears at 0; irrelevant and no-label nodes ignored.
func TestFreeByDomain_MixedSnapshot_CountsNodesWherePodFits(t *testing.T) {
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("n1", "a", "4")),              // free
		nodeInfo(gpuNode("n2", "a", "4")),              // free
		nodeInfo(gpuNode("n3", "a", "4"), gpuPod("4")), // occupied -> a stays 2
		nodeInfo(gpuNode("n4", "b", "4")),              // free
		nodeInfo(gpuNode("n5", "d", "4"), gpuPod("4")), // only-occupied domain -> d:0
		nodeInfo(gpuNode("n6", "c", "")),               // labeled but no GPU -> ignored
		nodeInfo(gpuNode("n7", "", "4")),               // no domain -> ignored
	}
	// The gang pod declares what it needs (gpu: 4); free-ness comes from that fit.
	got := freeByDomain(nodes, testKey, gpuPod("4"))
	want := topology.FreeByDomain{"a": 2, "b": 1, "c": 0, "d": 0}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("freeByDomain = %v want %v", got, want)
	}
}

func TestMemberFit_CPUOrPodSlotsExhausted_IsFalse(t *testing.T) {
	node := gpuNode("n", "a", "4")
	node.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("2")
	node.Status.Allocatable[v1.ResourceMemory] = resource.MustParse("2Gi")
	pod := gangGPUPod("team", "pf", "4")
	pod.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("1500m")
	pod.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("1Gi")
	if !needOf(pod).fits(nodeInfo(node), node) {
		t.Fatal("pod should fit all advertised resources")
	}
	cpuUsed := gpuPod("0")
	cpuUsed.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("1")
	if needOf(pod).fits(nodeInfo(node, cpuUsed), node) {
		t.Fatal("remaining CPU is insufficient")
	}
	node.Status.Allocatable[v1.ResourcePods] = resource.MustParse("1")
	if needOf(gpuPod("1")).fits(nodeInfo(node, &v1.Pod{}), node) {
		t.Fatal("node pod capacity is exhausted")
	}
}

func TestMemberFit_SelectorOrRequiredAffinityMismatch_IsFalse(t *testing.T) {
	node := gpuNode("n", "a", "4")
	node.Labels["pool"] = "serving"
	pod := gpuPod("4")
	pod.Spec.NodeSelector = map[string]string{"pool": "other"}
	if needOf(pod).fits(nodeInfo(node), node) {
		t.Fatal("nodeSelector mismatch must reject the node")
	}
	pod.Spec.NodeSelector = nil
	pod.Spec.Affinity = &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
			MatchExpressions: []v1.NodeSelectorRequirement{{Key: "pool", Operator: v1.NodeSelectorOpIn, Values: []string{"other"}}},
		}}},
	}}
	if needOf(pod).fits(nodeInfo(node), node) {
		t.Fatal("required node affinity mismatch must reject the node")
	}
}

// feasibleAtLeastByDomain reads the room per domain over a plain node slice,
// as the planning step does after its one pass over the snapshot.
func feasibleAtLeastByDomain(nodeInfos []framework.NodeInfo, topologyKey string, pods []*v1.Pod, need int) topology.FreeByDomain {
	return roomByDomain(scanSnapshot(nodeInfos, nil, topologyKey, everyDomain).byDomain, membersOf(pods), need)
}

// matchingCandidateNodesForNeed narrows the current member to the domain's
// nodes over a plain node slice, as the planning step does.
func matchingCandidateNodesForNeed(nodeInfos []framework.NodeInfo, topologyKey, domain string, templates []*v1.Pod, need int) sets.Set[string] {
	return candidateNodes(scanSnapshot(nodeInfos, nil, topologyKey, domain).byDomain[domain], membersOf(templates), need)
}

// feasibleByDomain is feasibleAtLeastByDomain with every member required.
func feasibleByDomain(nodeInfos []framework.NodeInfo, topologyKey string, pods []*v1.Pod) topology.FreeByDomain {
	return feasibleAtLeastByDomain(nodeInfos, topologyKey, pods, len(pods))
}

func TestFeasibleByDomain_MembersWithDifferentSelectors_CountsOnlyMatchingNodes(t *testing.T) {
	aGPU := gpuNode("a-gpu", "a", "8")
	aGPU.Labels["kind"] = "gpu"
	aCPU := gpuNode("a-cpu", "a", "4")
	aCPU.Labels["kind"] = "cpu"
	b1 := gpuNode("b1", "b", "8")
	b1.Labels["kind"] = "cpu"
	b2 := gpuNode("b2", "b", "8")
	b2.Labels["kind"] = "cpu"
	large := gpuPod("8")
	large.Spec.NodeSelector = map[string]string{"kind": "gpu"}
	small := gpuPod("4")
	small.Spec.NodeSelector = map[string]string{"kind": "cpu"}

	got := feasibleByDomain([]framework.NodeInfo{nodeInfo(aGPU), nodeInfo(aCPU), nodeInfo(b1), nodeInfo(b2)}, testKey, []*v1.Pod{large, small})
	if got["a"] != 2 || got["b"] != 0 {
		t.Fatalf("feasibleByDomain = %v, want a:2 b:0", got)
	}
}

func TestFeasibleAtLeastByDomain_SurplusMemberFitsNowhere_IgnoresIt(t *testing.T) {
	n1 := gpuNode("n1", "a", "4")
	n1.Labels["pool"] = "usable"
	n2 := gpuNode("n2", "a", "4")
	n2.Labels["pool"] = "usable"
	nodes := []framework.NodeInfo{nodeInfo(n1), nodeInfo(n2)}
	current := gangGPUPod("team", "pf", "4")
	impossible := gangGPUPod("team", "pf", "4")
	impossible.Spec.NodeSelector = map[string]string{"pool": "absent"}
	feasible := gangGPUPod("team", "pf", "4")

	free := feasibleAtLeastByDomain(nodes, testKey, []*v1.Pod{current, impossible, feasible}, 2)
	if free["a"] < 2 {
		t.Fatalf("free = %v, want current plus a feasible surplus member", free)
	}
	candidates := matchingCandidateNodesForNeed(nodes, testKey, "a", []*v1.Pod{current, impossible, feasible}, 2)
	if !candidates.Equal(sets.New("n1", "n2")) {
		t.Fatalf("candidates = %v, want both nodes", candidates)
	}
}

// placedInDomain counts the named gang's members on the nodes of one domain.
func placedInDomain(nodeInfos []framework.NodeInfo, namespace, pgName, topologyKey, domain string) int {
	count := 0
	for _, info := range nodeInfos {
		n := info.Node()
		if n == nil || domainOf(n, topologyKey) != domain {
			continue
		}
		for _, pi := range info.GetPods() {
			mp := pi.GetPod()
			if mp != nil && mp.Namespace == namespace && mp.Labels[podGroupLabel] == pgName {
				count++
			}
		}
	}
	return count
}

// TestPlacedInDomain_MixedOccupants_CountsOnlyThisGangInThatDomain: only the named
// gang's pods in the named domain count. A sibling gang's members, this gang's
// members in another domain, and non-gang pods are all excluded.
func TestPlacedInDomain_MixedOccupants_CountsOnlyThisGangInThatDomain(t *testing.T) {
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4"), gangPod("team", "pf")),     // pf in a  -> count
		nodeInfo(gpuNode("a2", "a", "4"), gangPod("team", "pf")),     // pf in a  -> count
		nodeInfo(gpuNode("a3", "a", "4"), gangPod("team", "decode")), // other gang -> skip
		nodeInfo(gpuNode("a4", "a", "4")),                            // free -> skip
		nodeInfo(gpuNode("b1", "b", "4"), gangPod("team", "pf")),     // pf but wrong domain -> skip
	}
	if got := placedInDomain(nodes, "team", "pf", testKey, "a"); got != 2 {
		t.Fatalf("placedInDomain(team/pf, a) = %d want 2", got)
	}
	if got := placedInDomain(nodes, "team", "pf", testKey, "b"); got != 1 {
		t.Fatalf("placedInDomain(team/pf, b) = %d want 1", got)
	}
	if got := placedInDomain(nodes, "team", "absent", testKey, "a"); got != 0 {
		t.Fatalf("placedInDomain(team/absent, a) = %d want 0", got)
	}
}

// TestFeasibleAtLeastByDomain_RoomOnOneOrTwoNodes_CountsMembersNotNodes: the feasibility reading measures a node's room
// in gang members, the way placement fills it, not in nodes. A two-member gang
// fits one node with room for two just as it fits two nodes with room for one
// each; it does not fit one node with room for one.
func TestFeasibleAtLeastByDomain_RoomOnOneOrTwoNodes_CountsMembersNotNodes(t *testing.T) {
	leader := gangGPUPod("team", "pf", "1")
	leader.Name = "leader"
	worker := gangGPUPod("team", "pf", "1")
	worker.Name = "worker"
	gang := []*v1.Pod{leader, worker}
	cases := []struct {
		name       string
		nodes      []framework.NodeInfo
		feasible   bool
		candidates sets.Set[string]
	}{
		{
			name:       "one node with room for two",
			nodes:      []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "2"))},
			feasible:   true,
			candidates: sets.New("a1"),
		},
		{
			name:       "one node with room for one",
			nodes:      []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "1"))},
			feasible:   false,
			candidates: sets.New[string](),
		},
		{
			name:       "two nodes with room for one each",
			nodes:      []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "1")), nodeInfo(gpuNode("a2", "a", "1"))},
			feasible:   true,
			candidates: sets.New("a1", "a2"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			free := feasibleAtLeastByDomain(tc.nodes, testKey, gang, len(gang))
			if fits := free["a"] >= len(gang); fits != tc.feasible {
				t.Fatalf("free = %v, want domain a feasible=%v for a gang of %d", free, tc.feasible, len(gang))
			}
			candidates := matchingCandidateNodesForNeed(tc.nodes, testKey, "a", gang, len(gang))
			if !candidates.Equal(tc.candidates) {
				t.Fatalf("candidates = %v, want %v", candidates, tc.candidates)
			}
		})
	}
}

// TestFeasibleByDomain_MembersCanShareANode_CountsSharedRoom: a domain fits a gang when its
// members can share one node with room for them, exactly as when each member
// has a node of its own; a domain whose nodes hold one member only does not.
func TestFeasibleByDomain_MembersCanShareANode_CountsSharedRoom(t *testing.T) {
	gang := []*v1.Pod{gangGPUPod("team", "pf", "1"), gangGPUPod("team", "pf", "1")}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "2")),                                    // a: one node, room for two
		nodeInfo(gpuNode("b1", "b", "1")), nodeInfo(gpuNode("b2", "b", "1")), // b: two nodes, room for one each
		nodeInfo(gpuNode("c1", "c", "1")),              // c: one node, room for one
		nodeInfo(gpuNode("d1", "d", "2"), gpuPod("1")), // d: one node, one slot taken
	}
	got := feasibleByDomain(nodes, testKey, gang)
	want := topology.FreeByDomain{"a": 2, "b": 2, "c": 0, "d": 0}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("feasibleByDomain = %v want %v", got, want)
	}
}

// TestFeasibleByDomain_MembersWithMutualAntiAffinity_NeverShareANode: a gang whose members carry a
// required anti-affinity against each other is never read as sharing a node,
// however much room the node has.
func TestFeasibleByDomain_MembersWithMutualAntiAffinity_NeverShareANode(t *testing.T) {
	apart := func(name string) *v1.Pod {
		p := gangGPUPod("team", "pf", "1")
		p.Name = name
		p.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
				TopologyKey:   v1.LabelHostname,
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{podGroupLabel: "pf"}},
			}},
		}}
		return p
	}
	gang := []*v1.Pod{apart("leader"), apart("worker")}
	oneNode := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "2"))}
	if free := feasibleByDomain(oneNode, testKey, gang); free["a"] != 0 {
		t.Fatalf("free = %v, want a:0 (members that must stay apart cannot share a1)", free)
	}
	twoNodes := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "2")), nodeInfo(gpuNode("a2", "a", "1"))}
	if free := feasibleByDomain(twoNodes, testKey, gang); free["a"] != 2 {
		t.Fatalf("free = %v, want a:2 (one member per node)", free)
	}
}

// TestScanSnapshot_GroupsTheScopeAndFindsPlacedMembersEverywhere: one pass
// over the snapshot finds the gang's placed members on every node, in a
// domain or outside every one, and groups the nodes of the scope alone, or of
// every domain, each read once; entries without a node are left out.
func TestScanSnapshot_GroupsTheScopeAndFindsPlacedMembersEverywhere(t *testing.T) {
	pod := gangPod("team", "pf")
	member := func(name string) *v1.Pod {
		p := gangPod("team", "pf")
		p.Name = name
		return p
	}
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "4")),
		nodeInfo(gpuNode("a2", "a", "4"), gangPod("team", "other")),
		nodeInfo(gpuNode("b1", "b", "4"), member("pf-1")),
		nodeInfo(gpuNode("x1", "", "4"), member("pf-2")),
		nil,
		schedulerframework.NewNodeInfo(),
	}
	names := func(group []domainNode) []string {
		out := []string{}
		for _, dn := range group {
			if dn.info.Node() != dn.node {
				t.Fatalf("entry %s carries another node", dn.node.Name)
			}
			out = append(out, dn.node.Name)
		}
		return out
	}

	one := scanSnapshot(nodes, pod, testKey, "a")
	if got := names(one.byDomain["a"]); !reflect.DeepEqual(got, []string{"a1", "a2"}) || len(one.byDomain) != 1 {
		t.Fatalf("scope a grouped %v in %d domains, want a1 and a2 in one", got, len(one.byDomain))
	}
	if one.placed.count != 2 || !one.placed.split || one.placed.domain != "b" || len(one.placed.placed) != 2 {
		t.Fatalf("placed = %+v, want two members, split, last seen in b", one.placed)
	}

	every := scanSnapshot(nodes, pod, testKey, everyDomain)
	if got := names(every.byDomain["b"]); !reflect.DeepEqual(got, []string{"b1"}) || len(every.byDomain) != 2 {
		t.Fatalf("every domain grouped %v in %d domains, want b1 in b beside a", got, len(every.byDomain))
	}
	if planning := every.planning("a"); len(planning) != 1 || len(planning["a"]) != 2 {
		t.Fatalf("planning a = %v, want a's two nodes alone", planning)
	}
	if got := every.names("a"); !reflect.DeepEqual(got, []string{"a1", "a2"}) {
		t.Fatalf("names(a) = %v, want a1 and a2", got)
	}
	if got := every.namesByDomain(); !reflect.DeepEqual(got, map[string][]string{"a": {"a1", "a2"}, "b": {"b1"}}) {
		t.Fatalf("namesByDomain = %v, want a and b", got)
	}
	if none := scanSnapshot(nodes, gpuPod("4"), testKey, everyDomain); none.placed.count != 0 || none.placed.placed != nil {
		t.Fatalf("a pod outside every gang has placed members: %+v", none.placed)
	}
}

// This benchmark measures the cost of counting free room across domains.

// BenchmarkFreeByDomain measures the all-domain projection paid when an unplaced
// gang chooses or replans a domain. Assigned members match only within their domain.
func BenchmarkFreeByDomain(b *testing.B) {
	pod := gpuPod("4")
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			nodes := make([]framework.NodeInfo, 0, n)
			for i := 0; i < n; i++ {
				// ~18 nodes per NVL72-style domain.
				dom := fmt.Sprintf("dom-%d", i/18)
				nodes = append(nodes, nodeInfo(gpuNode(fmt.Sprintf("n-%d", i), dom, "4")))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = freeByDomain(nodes, testKey, pod)
			}
		})
	}
}

// The scheduler checks each member's requirements against the room on each node.

// memberAsking is a gang member of team/pf with the given requests.
func memberAsking(cpu, memory, storage, accelerators string) *v1.Pod {
	pod := gangGPUPod("team", "pf", accelerators)
	requests := pod.Spec.Containers[0].Resources.Requests
	requests[v1.ResourceCPU] = resource.MustParse(cpu)
	requests[v1.ResourceMemory] = resource.MustParse(memory)
	requests[v1.ResourceEphemeralStorage] = resource.MustParse(storage)
	return pod
}

// nodeWithRoom is node n1 in domain a with 4 CPUs, 8Gi of memory, 20Gi of
// ephemeral storage, 8 accelerators and 3 pod slots.
func nodeWithRoom() *v1.Node {
	node := gpuNode("n1", "a", "8")
	node.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("4")
	node.Status.Allocatable[v1.ResourceMemory] = resource.MustParse("8Gi")
	node.Status.Allocatable[v1.ResourceEphemeralStorage] = resource.MustParse("20Gi")
	node.Status.Allocatable[v1.ResourcePods] = resource.MustParse("3")
	return node
}

// runningOnTheNode is the pod nodeWithRoom already runs: 2 CPUs, 4Gi, 10Gi and
// 4 accelerators, so 2 CPUs, 4Gi, 10Gi, 4 accelerators and 2 slots are left.
func runningOnTheNode() *v1.Pod { return memberAsking("2", "4Gi", "10Gi", "4") }

// memberFitsNode reads the member against the node that already runs the
// given pods, as the room reading does for every node of a domain.
func memberFitsNode(node *v1.Node, member *v1.Pod, running ...*v1.Pod) bool {
	entry := nodeInfo(node, running...)
	return needOf(member).fits(entry, entry.Node())
}

// withNoScheduleTaint marks the node with a NoSchedule taint of the given key.
func withNoScheduleTaint(node *v1.Node, key string) {
	node.Spec.Taints = append(node.Spec.Taints, v1.Taint{Key: key, Effect: v1.TaintEffectNoSchedule})
}

// requiringNodeLabel is a required node affinity on one label value.
func requiringNodeLabel(key, value string) *v1.Affinity {
	return &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
			MatchExpressions: []v1.NodeSelectorRequirement{{Key: key, Operator: v1.NodeSelectorOpIn, Values: []string{value}}},
		}}},
	}}
}

// preferringNodeLabel is a preferred node affinity on one label value.
func preferringNodeLabel(key, value string) *v1.Affinity {
	return &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []v1.PreferredSchedulingTerm{{
			Weight: 10,
			Preference: v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: key, Operator: v1.NodeSelectorOpIn, Values: []string{value}},
			}},
		}},
	}}
}

// TestMemberFitReadsTheNodeAgainstTheMember holds which nodes a member may
// land on at all, room aside: the node takes new pods, its hard taints are
// tolerated, a member bound by name is bound to this node, and the member's
// node selector and required node affinity match. Preferences keep nobody out.
func TestMemberFitReadsTheNodeAgainstTheMember(t *testing.T) {
	for _, tt := range []struct {
		name   string
		node   func(*v1.Node)
		member func(*v1.Pod)
		want   bool
	}{
		{name: "a member the node has room for", want: true},
		{name: "a cordoned node", node: func(n *v1.Node) { n.Spec.Unschedulable = true }},
		{name: "a NoSchedule taint the member does not tolerate", node: func(n *v1.Node) { withNoScheduleTaint(n, "drain") }},
		{name: "a NoExecute taint the member does not tolerate", node: func(n *v1.Node) {
			n.Spec.Taints = []v1.Taint{{Key: "drain", Effect: v1.TaintEffectNoExecute}}
		}},
		{name: "a PreferNoSchedule taint keeps nobody out", node: func(n *v1.Node) {
			n.Spec.Taints = []v1.Taint{{Key: "drain", Effect: v1.TaintEffectPreferNoSchedule}}
		}, want: true},
		{name: "a NoSchedule taint the member tolerates", node: func(n *v1.Node) { withNoScheduleTaint(n, "drain") }, member: func(p *v1.Pod) {
			p.Spec.Tolerations = []v1.Toleration{{Key: "drain", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}}
		}, want: true},
		{name: "a member bound by name to another node", member: func(p *v1.Pod) { p.Spec.NodeName = "n2" }},
		{name: "a member bound by name to this node", member: func(p *v1.Pod) { p.Spec.NodeName = "n1" }, want: true},
		{name: "a node selector the node does not match", member: func(p *v1.Pod) { p.Spec.NodeSelector = map[string]string{"pool": "other"} }},
		{name: "a node selector the node matches", node: func(n *v1.Node) { n.Labels["pool"] = "serving" }, member: func(p *v1.Pod) {
			p.Spec.NodeSelector = map[string]string{"pool": "serving"}
		}, want: true},
		{name: "a required node affinity the node does not match", member: func(p *v1.Pod) { p.Spec.Affinity = requiringNodeLabel("pool", "other") }},
		{name: "a required node affinity the node matches", node: func(n *v1.Node) { n.Labels["pool"] = "serving" }, member: func(p *v1.Pod) {
			p.Spec.Affinity = requiringNodeLabel("pool", "serving")
		}, want: true},
		{name: "a preferred node affinity the node does not match keeps nobody out", member: func(p *v1.Pod) {
			p.Spec.Affinity = preferringNodeLabel("pool", "other")
		}, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node, member := nodeWithRoom(), memberAsking("1", "1Gi", "1Gi", "1")
			if tt.node != nil {
				tt.node(node)
			}
			if tt.member != nil {
				tt.member(member)
			}
			if got := memberFitsNode(node, member, runningOnTheNode()); got != tt.want {
				t.Fatalf("fits = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestMemberFitCountsEachDimensionToTheUnit holds that the member fits when
// each request is at most what the node has left, CPU in millicores, memory
// and storage in bytes, each accelerator kind in units, and that one pod slot
// must be free beside them.
func TestMemberFitCountsEachDimensionToTheUnit(t *testing.T) {
	fpga := v1.ResourceName("example.com/fpga")
	askingAnFPGA := memberAsking("1", "1Gi", "1Gi", "1")
	askingAnFPGA.Spec.Containers[0].Resources.Requests[fpga] = resource.MustParse("1")
	for _, tt := range []struct {
		name   string
		member *v1.Pod
		slots  string
		want   bool
	}{
		{name: "exactly the CPU, memory, storage and accelerators left", member: memberAsking("2", "4Gi", "10Gi", "4"), want: true},
		{name: "one millicore more than is left", member: memberAsking("2001m", "4Gi", "10Gi", "4")},
		{name: "one byte of memory more than is left", member: memberAsking("2", "4294967297", "10Gi", "4")},
		{name: "one byte of storage more than is left", member: memberAsking("2", "4Gi", "10737418241", "4")},
		{name: "one accelerator more than is left", member: memberAsking("2", "4Gi", "10Gi", "5")},
		{name: "an accelerator kind the node does not have", member: askingAnFPGA},
		{name: "a member that asks for nothing", member: memberAsking("0", "0", "0", "0"), want: true},
		{name: "the last pod slot", member: memberAsking("1", "1Gi", "1Gi", "1"), slots: "2", want: true},
		{name: "no pod slot left", member: memberAsking("1", "1Gi", "1Gi", "1"), slots: "1"},
		{name: "a member that asks for nothing still needs a pod slot", member: memberAsking("0", "0", "0", "0"), slots: "1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node := nodeWithRoom()
			if tt.slots != "" {
				node.Status.Allocatable[v1.ResourcePods] = resource.MustParse(tt.slots)
			}
			if got := memberFitsNode(node, tt.member, runningOnTheNode()); got != tt.want {
				t.Fatalf("fits = %v, want %v", got, tt.want)
			}
		})
	}
}

// entryWithoutTotals is a snapshot entry whose allocatable or requested total
// is missing; every other reading comes from the entry it wraps.
type entryWithoutTotals struct {
	framework.NodeInfo
	allocatable framework.Resource
	requested   framework.Resource
}

func (e entryWithoutTotals) GetAllocatable() framework.Resource { return e.allocatable }
func (e entryWithoutTotals) GetRequested() framework.Resource   { return e.requested }

// TestMemberFitRefusesWhatItCannotRead holds that a missing entry, node,
// total or member is never a fit, and never a crash.
func TestMemberFitRefusesWhatItCannotRead(t *testing.T) {
	node := nodeWithRoom()
	entry := nodeInfo(node, runningOnTheNode())
	member := memberAsking("1", "1Gi", "1Gi", "1")
	for _, tt := range []struct {
		name string
		got  bool
	}{
		{name: "no snapshot entry", got: needOf(member).fits(nil, node)},
		{name: "no node behind the entry", got: needOf(member).fits(entry, nil)},
		{name: "no member", got: needOf(nil).fits(entry, node)},
		{name: "an entry without an allocatable total", got: needOf(member).fits(entryWithoutTotals{NodeInfo: entry, requested: entry.GetRequested()}, node)},
		{name: "an entry without a requested total", got: needOf(member).fits(entryWithoutTotals{NodeInfo: entry, allocatable: entry.GetAllocatable()}, node)},
	} {
		if tt.got {
			t.Errorf("%s: fits = true, want false", tt.name)
		}
	}
	if !needOf(member).fits(entry, node) {
		t.Fatal("fits = false for a member the node has room for, want true")
	}
}

type fitReadCounter struct {
	framework.NodeInfo
	reads int
}

func (n *fitReadCounter) GetAllocatable() framework.Resource {
	n.reads++
	return n.NodeInfo.GetAllocatable()
}

func TestGangRoomChecksEqualMembersOncePerNode(t *testing.T) {
	member := memberAsking("1", "1Gi", "1Gi", "1")
	member.Spec.NodeSelector = map[string]string{"pool": "serving"}
	member.Spec.Affinity = requiringNodeLabel("pool", "serving")
	member.Spec.Tolerations = []v1.Toleration{{Key: "reserved", Operator: v1.TolerationOpExists}}
	other := member.DeepCopy()
	other.Spec.NodeName = "another-node"
	equal := member.DeepCopy()
	equal.Name = "worker"
	equal.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("500m")
	equal.Spec.Overhead = v1.ResourceList{v1.ResourceCPU: resource.MustParse("500m")}
	equal.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution =
		preferringNodeLabel("zone", "east").NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution

	// A cordoned node rejects each fit after the first read of its capacity.
	node := nodeWithRoom()
	node.Spec.Unschedulable = true
	entry := &fitReadCounter{NodeInfo: nodeInfo(node)}
	newGangRoom([]domainNode{{info: entry, node: node}}, membersOf([]*v1.Pod{member, other, equal}), 3)
	if entry.reads != 2 {
		t.Fatalf("checked the node %d times for two distinct sets of requirements", entry.reads)
	}
}

func TestGangRoomReadsAntiAffinityFromEveryMemberEachCycle(t *testing.T) {
	nodes := []framework.NodeInfo{nodeInfo(gpuNode("n1", "a", "2"))}
	leader := gangGPUPod("team", "group", "1")
	worker := leader.DeepCopy()
	worker.Name = "worker"
	if room := feasibleByDomain(nodes, testKey, []*v1.Pod{leader, worker}); room["a"] != 2 {
		t.Fatalf("two members can share the node, got room %v", room)
	}
	updated := worker.DeepCopy()
	updated.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
			TopologyKey:   v1.LabelHostname,
			LabelSelector: &metav1.LabelSelector{MatchLabels: leader.Labels},
		}},
	}}
	if room := feasibleByDomain(nodes, testKey, []*v1.Pod{leader, updated}); room["a"] != 0 {
		t.Fatalf("the worker requires a separate node, got room %v", room)
	}
}

func TestGangRoomKeepsEachMembersRequirementsAndPlace(t *testing.T) {
	node := nodeWithRoom()
	withNoScheduleTaint(node, "reserved")
	nodes := []domainNode{{info: nodeInfo(node, runningOnTheNode()), node: node}}
	member := memberAsking("1", "1Gi", "1Gi", "1")
	member.Spec.Tolerations = []v1.Toleration{{Key: "reserved", Operator: v1.TolerationOpExists}}
	for _, tt := range []struct {
		name   string
		change func(*v1.PodSpec)
	}{
		{"CPU", func(p *v1.PodSpec) { p.Overhead = v1.ResourceList{v1.ResourceCPU: resource.MustParse("2")} }},
		{"memory", func(p *v1.PodSpec) { p.Overhead = v1.ResourceList{v1.ResourceMemory: resource.MustParse("4Gi")} }},
		{"storage", func(p *v1.PodSpec) {
			p.Overhead = v1.ResourceList{v1.ResourceEphemeralStorage: resource.MustParse("10Gi")}
		}},
		{"accelerator count", func(p *v1.PodSpec) { p.Overhead = v1.ResourceList{gpu: resource.MustParse("4")} }},
		{"accelerator kind", func(p *v1.PodSpec) { p.Overhead = v1.ResourceList{"example.com/device": resource.MustParse("1")} }},
		{"node name", func(p *v1.PodSpec) { p.NodeName = "another-node" }},
		{"selector", func(p *v1.PodSpec) { p.NodeSelector = map[string]string{"pool": "other"} }},
		{"required affinity", func(p *v1.PodSpec) { p.Affinity = requiringNodeLabel("pool", "other") }},
		{"empty required affinity", func(p *v1.PodSpec) {
			p.Affinity = &v1.Affinity{NodeAffinity: &v1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{}}}
		}},
		{"toleration", func(p *v1.PodSpec) { p.Tolerations[0].Key = "other" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			other := member.DeepCopy()
			tt.change(&other.Spec)
			sibling := member.DeepCopy()
			sibling.Name = "worker"
			room := newGangRoom(nodes, membersOf([]*v1.Pod{member, other, nil, sibling}), 3)
			if room.fit(0, 1) || room.fit(0, 2) || !room.currentCanJoin(2) || room.currentCanJoin(3) {
				t.Fatal("only the current member and its equal sibling should fit")
			}
			room = newGangRoom(nodes, membersOf([]*v1.Pod{other, member, sibling}), 2)
			if room.currentCanJoin(2) || len(room.candidates(1)) != 0 {
				t.Fatal("the two siblings cannot take the current member's place")
			}
		})
	}
}

// TestMaxMatchingOneClassCountsTheSlotsTheMatchingFinds holds that the slot
// count answers the matching when every member asks the same of a node: the
// same answer as the augmenting-path search on every random room and limit,
// with no allocation.
func TestMaxMatchingOneClassCountsTheSlotsTheMatchingFinds(t *testing.T) {
	rng := rand.New(rand.NewSource(9))
	for trial := 0; trial < 300; trial++ {
		nodes, pods := 1+rng.Intn(6), 1+rng.Intn(6)
		fits := make([]bool, nodes)
		room := make([]int, nodes)
		for n := range room {
			fits[n] = rng.Intn(2) == 0
			if fits[n] {
				room[n] = rng.Intn(4)
			}
		}
		r := &gangRoom{
			members: gangMembers{classes: make([]memberNeed, 1), classOf: make([]int, pods)},
			nodes:   make([]domainNode, nodes),
			fits:    fits,
			room:    room,
		}
		for limit := 0; limit <= pods+1; limit++ {
			if got, want := r.slotsForOneClass(room, limit), r.augmentingMatch(room, limit); got != want {
				t.Fatalf("trial %d nodes %d pods %d limit %d: slot count %d, matching %d (fits %v room %v)",
					trial, nodes, pods, limit, got, want, fits, room)
			}
		}
		if allocs := testing.AllocsPerRun(100, func() { r.slotsForOneClass(room, pods) }); allocs != 0 {
			t.Fatalf("slot count allocates %v times, want none", allocs)
		}
	}
}

func TestGangRoomCountsEveryFittingRequest(t *testing.T) {
	node := nodeWithRoom()
	nodes := []domainNode{{info: nodeInfo(node), node: node}}
	half := memberAsking("2", "4Gi", "10Gi", "4")
	for _, tc := range []struct {
		name     string
		other    *v1.Pod
		canShare bool
	}{
		{"both members fit together", memberAsking("1", "1Gi", "1Gi", "1"), true},
		{"5 CPUs exceed 4", memberAsking("3", "1Gi", "1Gi", "1"), false},
		{"9Gi of memory exceeds 8Gi", memberAsking("1", "5Gi", "1Gi", "1"), false},
		{"21Gi of storage exceeds 20Gi", memberAsking("1", "1Gi", "11Gi", "1"), false},
		{"9 accelerators exceed 8", memberAsking("1", "1Gi", "1Gi", "5"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, members := range [][]*v1.Pod{{half, tc.other}, {tc.other, half}} {
				room := newGangRoom(nodes, membersOf(members), 2)
				if !room.fit(0, 0) || !room.fit(0, 1) {
					t.Fatal("each member fits on the node alone")
				}
				if got := room.currentCanJoin(2); got != tc.canShare {
					t.Errorf("both members can join = %t, want %t", got, tc.canShare)
				}
				if got := room.candidates(1).Has(node.Name); got != tc.canShare {
					t.Errorf("node offered to the current member = %t, want %t", got, tc.canShare)
				}
			}
		})
	}
}

// A snapshot must give the same fit as checking members individually.

// individualMemberRoom checks each member on each node and matches each sibling
// separately. Members keep their own places even when they ask for equal resources.
func individualMemberRoom(nodes []domainNode, pods []*v1.Pod, need int) *gangRoom {
	members := gangMembers{classOf: make([]int, len(pods))}
	for i, pod := range pods {
		members.classOf[i] = i
		members.classes = append(members.classes, needOf(pod))
	}
	perNode := need
	if membersMustStayApart(pods) {
		perNode = 1
	}
	room := &gangRoom{members: members, nodes: nodes, room: make([]int, len(nodes)), fits: make([]bool, len(nodes)*len(pods))}
	for n, node := range nodes {
		var largest schedulerframework.Resource
		for i, member := range members.classes {
			if member.fits(node.info, node.node) {
				room.fits[n*len(pods)+i] = true
				raiseTo(&largest, member.resource)
			}
		}
		row := room.fits[n*len(pods) : (n+1)*len(pods)]
		if slices.Contains(row, true) {
			room.room[n] = max(1, min(perNode, copiesThatFit(node.info, &largest)))
		}
	}
	return room
}

func checkMemberFits(t *testing.T, domain string, got, want *gangRoom) {
	t.Helper()
	for n, dn := range want.nodes {
		for p := range want.members.classOf {
			if got.fit(n, p) != want.fit(n, p) {
				t.Fatalf("domain %s, node %s, member %d: fit = %t, want %t", domain, dn.node.Name, p, got.fit(n, p), want.fit(n, p))
			}
		}
	}
	if !slices.Equal(got.room, want.room) {
		t.Fatalf("domain %s: slots per node = %v, want %v", domain, got.room, want.room)
	}
}

func checkSnapshotFit(t *testing.T, snapshot []framework.NodeInfo, pods []*v1.Pod, need int) {
	t.Helper()
	byDomain := make(map[string][]domainNode)
	for _, info := range snapshot {
		if info == nil {
			continue
		}
		node := info.Node()
		if domain := domainOf(node, testKey); domain != "" {
			byDomain[domain] = append(byDomain[domain], domainNode{info: info, node: node})
		}
	}
	view := scanSnapshot(snapshot, pods[0], testKey, everyDomain)
	if len(view.byDomain) != len(byDomain) {
		t.Fatalf("snapshot has %d domains, want %d", len(view.byDomain), len(byDomain))
	}
	members := membersOf(pods)
	free := roomByDomain(view.byDomain, members, need)
	for domain, nodes := range byDomain {
		want := individualMemberRoom(nodes, pods, need)
		group := view.byDomain[domain]
		if !slices.Equal(group, nodes) {
			t.Fatalf("domain %s: node entries differ in snapshot order, got %v, want %v", domain, nodeNames(group), nodeNames(nodes))
		}
		checkMemberFits(t, domain, newGangRoom(group, members, need), want)
		slots := 0
		if want.currentCanJoin(need) {
			slots = want.total()
		}
		if got, present := free[domain]; !present || got != slots {
			t.Fatalf("domain %s: room for the gang = %d (present %t), want %d", domain, got, present, slots)
		}
		if got, expected := candidateNodes(group, members, need), want.candidates(need-1); !got.Equal(expected) {
			t.Fatalf("domain %s: candidate nodes = %v, want %v", domain, got, expected)
		}
	}
}

func TestSnapshotFitAgreesWithIndividualMembersOnEachFleet(t *testing.T) {
	for _, shape := range fleetShapes {
		t.Run(shape.String(), func(t *testing.T) {
			f, _ := fleetOps(t, shape)
			fresh := min(shape.gangs-1, shape.domains-1)
			checkSnapshotFit(t, f.snapshot, f.byGang[fleetGangKey(fresh)], shape.gangSize)
		})
	}
}

func TestSnapshotFitAgreesWithIndividualMembersOnMixedGangs(t *testing.T) {
	node := gpuNode("a2", "a", "4")
	node.Labels["pool"] = "serving"
	nodes := []framework.NodeInfo{
		nodeInfo(gpuNode("a1", "a", "1")), nil, nodeInfo(gpuNode("b1", "b", "4")),
		nodeInfo(node), nodeInfo(gpuNode("unlabelled", "", "4")), schedulerframework.NewNodeInfo(),
		nodeInfo(gpuNode("b2", "b", "1")), nodeInfo(gpuNode("a3", "a", "2")), nodeInfo(gpuNode("a4", "a", "4")),
	}
	member := gpuPod("1")
	leaderAndWorkers := []*v1.Pod{gpuPod("2")}
	for range 7 {
		leaderAndWorkers = append(leaderAndWorkers, member.DeepCopy())
	}
	selected := member.DeepCopy()
	selected.Spec.NodeSelector = map[string]string{"pool": "serving"}
	for _, tc := range []struct {
		name string
		pods []*v1.Pod
	}{
		{"a leader and seven equal workers", leaderAndWorkers},
		{"one larger worker", []*v1.Pod{member, gpuPod("3"), member.DeepCopy(), member.DeepCopy()}},
		{"one worker requires a label", []*v1.Pod{member, selected, member.DeepCopy(), member.DeepCopy()}},
		{"leader fits nowhere", []*v1.Pod{gpuPod("5"), member, member.DeepCopy(), member.DeepCopy()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSnapshotFit(t, nodes, tc.pods, len(tc.pods))
			checkSnapshotFit(t, nodes, tc.pods, len(tc.pods)-1)
		})
	}
	updated := node.DeepCopy()
	updated.Labels[testKey] = "b"
	nodes[3] = nodeInfo(updated)
	checkSnapshotFit(t, nodes, []*v1.Pod{member, selected}, 2)
}

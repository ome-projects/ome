package gangpack

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	compmetrics "k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// These helpers supply scheduler state, waiting pods and node snapshots.

func newCycleState() framework.CycleState { return schedulerframework.NewCycleState() }

// choose asks the store for a domain for a group that names no owner, topology
// key or nodes, and answers with the domain alone.
func choose(a *placement.DomainAssignments, group string, free topology.FreeByDomain, size int) (string, bool) {
	domain, _, ok := a.Choose(placement.Gang{Group: group}, free, nil, size)
	return domain, ok
}

// assignedDomain is the domain the group holds, or "" and false.
func assignedDomain(a *placement.DomainAssignments, group string) (string, bool) {
	domain, _, _, ok := a.GetOwned(group)
	return domain.Name, ok
}

// fakeWaitingPod is a minimal framework.WaitingPod for tests: it records whether
// Allow/Reject was called. The embedded nil interface satisfies the methods we
// don't exercise (they panic if called, which surfaces accidental use).
type fakeWaitingPod struct {
	framework.WaitingPod
	pod      *v1.Pod
	allowed  bool
	rejected bool
}

func (w *fakeWaitingPod) GetPod() *v1.Pod { return w.pod }
func (w *fakeWaitingPod) Allow(string)    { w.allowed = true }

// fakeHandle is a minimal framework.Handle exposing the waiting-pod lookup and
// rejection the gate uses, the iteration the unwind uses, the informer factory
// and kubeconfig New reads, the node snapshot, client and event recorder
// preemption reads. The embedded nil Handle satisfies the rest.
type fakeHandle struct {
	framework.Handle
	filters         []framework.FilterPlugin
	waiting         []framework.WaitingPod
	snapshot        []framework.NodeInfo
	activated       map[string]*v1.Pod
	activateCalls   int
	informerFactory informers.SharedInformerFactory
	kubeConfig      *rest.Config
	clientSet       clientset.Interface
	recorder        testEventRecorder
}

func (h *fakeHandle) RunFilterPluginsWithNominatedPods(ctx context.Context, state framework.CycleState, pod *v1.Pod, node framework.NodeInfo) *framework.Status {
	for _, filter := range h.filters {
		if state.GetSkipFilterPlugins().Has(filter.Name()) {
			continue
		}
		if status := filter.Filter(ctx, state, pod, node); !status.IsSuccess() {
			return status
		}
	}
	return nil
}

func (h *fakeHandle) ClientSet() clientset.Interface { return h.clientSet }

func (h *fakeHandle) EventRecorder() testEventRecorder { return h.recorder }

// GetWaitingPod finds a waiting pod by UID, as the framework's map does; a
// pod without a UID is never found.
func (h *fakeHandle) GetWaitingPod(uid types.UID) framework.WaitingPod {
	if uid == "" {
		return nil
	}
	for _, wp := range h.waiting {
		if wp.GetPod().UID == uid {
			return wp
		}
	}
	return nil
}

// RejectWaitingPod rejects the waiting pod with the UID and reports whether one
// was waiting, as the framework does. The entry leaves the pool before the
// rejection is delivered, the order a test waiting on the rejection relies on.
func (h *fakeHandle) RejectWaitingPod(uid types.UID) bool {
	if uid == "" {
		return false
	}
	for i, wp := range h.waiting {
		if wp.GetPod().UID == uid {
			h.waiting = append(h.waiting[:i:i], h.waiting[i+1:]...)
			wp.Reject("", "removed")
			return true
		}
	}
	return false
}

func (h *fakeHandle) SharedInformerFactory() informers.SharedInformerFactory {
	return h.informerFactory
}

func (h *fakeHandle) KubeConfig() *rest.Config { return h.kubeConfig }

func (h *fakeHandle) Activate(_ klog.Logger, pods map[string]*v1.Pod) {
	h.activateCalls++
	if h.activated == nil {
		h.activated = make(map[string]*v1.Pod)
	}
	for key, pod := range pods {
		h.activated[key] = pod
	}
}

func (h *fakeHandle) IterateOverWaitingPods(f func(framework.WaitingPod)) {
	for _, wp := range h.waiting {
		f(wp)
	}
}

func (h *fakeHandle) SnapshotSharedLister() framework.SharedLister {
	return &fakeSharedLister{nodes: h.snapshot}
}

// The test snapshot serves the same nodes by list and by name.
type fakeSharedLister struct {
	framework.SharedLister
	nodes []framework.NodeInfo
}

func (l *fakeSharedLister) NodeInfos() framework.NodeInfoLister {
	return &fakeNodeInfoLister{nodes: l.nodes}
}
func (l *fakeSharedLister) StorageInfos() framework.StorageInfoLister { return nil }

type fakeNodeInfoLister struct{ nodes []framework.NodeInfo }

func (l *fakeNodeInfoLister) List() ([]framework.NodeInfo, error) { return l.nodes, nil }
func (l *fakeNodeInfoLister) HavePodsWithAffinityList() ([]framework.NodeInfo, error) {
	return nil, nil
}
func (l *fakeNodeInfoLister) HavePodsWithRequiredAntiAffinityList() ([]framework.NodeInfo, error) {
	return nil, nil
}
func (l *fakeNodeInfoLister) HavePodsWithRequiredNonHostScopedAntiAffinityList() ([]framework.NodeInfo, error) {
	return nil, nil
}
func (l *fakeNodeInfoLister) Get(name string) (framework.NodeInfo, error) {
	for _, info := range l.nodes {
		if info != nil && info.Node() != nil && info.Node().Name == name {
			return info, nil
		}
	}
	return nil, nil
}

// These helpers give pods a group and supply its scheduling requirements.

const (
	topologyKeyAnnotation = "testing.example/topology-key"
	placementGroupLabel   = "testing.example/placement-group"
)

// fakeReader stands in for the live PodGroup informer: key "ns/name" -> facts.
// inGroup marks a PodGroup that carries the placement-group label.
type fakeReader map[string]struct {
	min     int
	topo    string
	to      time.Duration
	uid     string
	inGroup bool
}

func (f fakeReader) get(namespace, name string) (gangFacts, bool) {
	v, ok := f[namespace+"/"+name]
	if !ok {
		return gangFacts{}, false
	}
	return gangFacts{minMember: v.min, topologyKey: v.topo, timeout: v.to, uid: v.uid, inPlacementGroup: v.inGroup}, true
}

func gangPod(namespace, pg string) *v1.Pod {
	labels := map[string]string{}
	if pg != "" {
		labels[podGroupLabel] = pg
	}
	return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Labels: labels}}
}

// The pod list supplies the live gangs and their members.

// fakeGangPodLister stands in for the informer-backed live-gang lister.
type fakeGangPodLister struct {
	keys map[string]bool
	pods []*v1.Pod
	err  error
}

func (f fakeGangPodLister) liveGangKeys() (map[string]bool, error) { return f.keys, f.err }
func (f fakeGangPodLister) gangPods(namespace, name string) ([]*v1.Pod, error) {
	if f.err != nil {
		return nil, f.err
	}
	var out []*v1.Pod
	for _, pod := range f.pods {
		ns, pg, ok := podGroupNameOf(pod)
		if ok && ns == namespace && pg == name {
			out = append(out, pod)
		}
	}
	return out, nil
}

// These helpers build pods and nodes with accelerator requests, labels and taints.

const testKey = "nvidia.com/gpu.clique"

var gpu = v1.ResourceName("nvidia.com/gpu")

func gpuNode(name, domain, alloc string) *v1.Node {
	labels := map[string]string{}
	if domain != "" {
		labels[testKey] = domain
	}
	status := v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse("110")}}
	if alloc != "" {
		status.Allocatable[gpu] = resource.MustParse(alloc)
	}
	return &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Status: status}
}

func gpuPod(req string) *v1.Pod {
	return &v1.Pod{Spec: v1.PodSpec{Containers: []v1.Container{{
		Resources: v1.ResourceRequirements{Requests: v1.ResourceList{gpu: resource.MustParse(req)}},
	}}}}
}

// gangGPUPod is a gpuPod that is also a gang member (namespace + pod-group label),
// so the snapshot pass can match it as a placed member while free-ness still comes from its
// gpu request.
func gangGPUPod(ns, pg, req string) *v1.Pod {
	p := gpuPod(req)
	p.Namespace = ns
	p.Labels = map[string]string{podGroupLabel: pg}
	return p
}

// cordoned returns the node marked unschedulable (spec.unschedulable), as a drain
// or an autoscaler cordon would.
func cordoned(n *v1.Node) *v1.Node {
	n.Spec.Unschedulable = true
	return n
}

// tainted returns the node with a NoSchedule taint of the given key.
func tainted(n *v1.Node, key string) *v1.Node {
	n.Spec.Taints = append(n.Spec.Taints, v1.Taint{Key: key, Effect: v1.TaintEffectNoSchedule})
	return n
}

func nodeInfo(node *v1.Node, pods ...*v1.Pod) framework.NodeInfo {
	ni := schedulerframework.NewNodeInfo(pods...)
	ni.SetNode(node)
	return ni
}

// The scheduling tests compare counter readings before and after a decision.

func counterValue(t *testing.T, m compmetrics.CounterMetric) float64 {
	t.Helper()
	v, err := testutil.GetCounterMetricValue(m)
	if err != nil {
		t.Fatalf("read counter: %v", err)
	}
	return v
}

// These helpers build gangs whose workers can require a leader on the same domain.

// roleLabel marks a member's role so a worker's required affinity term can
// target the leader alone.
const roleLabel = "testing.example/role"

// twoMemberGang wires a plugin for a 2-member gang whose live member set is
// served by a swappable fake lister, with two free nodes in one domain.
func twoMemberGang(members ...*v1.Pod) (*GangPack, *fakeHandle, []framework.NodeInfo) {
	h := &fakeHandle{}
	g := &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute}},
		podLister:   fakeGangPodLister{pods: members},
	}
	nodes := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "4")), nodeInfo(gpuNode("a2", "a", "4"))}
	return g, h, nodes
}

// namedMember is a member of gang team/pf with a stable identity: its UID is
// its name, so the gate finds it among the waiting pods by UID as the
// framework's map does.
func namedMember(name string) *v1.Pod {
	p := gangGPUPod("team", "pf", "4")
	p.Name = name
	p.UID = types.UID(name)
	return p
}

func leaderMember(name string) *v1.Pod {
	p := namedMember(name)
	p.Labels[roleLabel] = "leader"
	return p
}

// workerMember carries a REQUIRED podAffinity term that only the gang's leader
// can satisfy.
func workerMember(name string) *v1.Pod {
	p := namedMember(name)
	p.Labels[roleLabel] = "worker"
	p.Spec.Affinity = requiredAffinityTo(map[string]string{podGroupLabel: "pf", roleLabel: "leader"})
	return p
}

func requiredAffinityTo(matchLabels map[string]string) *v1.Affinity {
	return &v1.Affinity{PodAffinity: &v1.PodAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
			TopologyKey:   testKey,
			LabelSelector: &metav1.LabelSelector{MatchLabels: matchLabels},
		}},
	}}
}

// These helpers run one scheduling round with a waiting worker and a leader that cannot bind.

// heldGang wires a 2-member gang whose worker carries no constraint of its
// own, over one node per name, each with room for one member.
func heldGang(nodeNames ...string) (*GangPack, *fakeHandle, []framework.NodeInfo, *v1.Pod, *v1.Pod) {
	leader, worker := leaderMember("leader"), namedMember("worker")
	h := &fakeHandle{}
	g := &GangPack{
		handle:      h,
		assignments: placement.New(),
		pgReader:    fakeReader{"team/pf": {min: 2, topo: testKey, to: time.Minute}},
		podLister:   fakeGangPodLister{pods: []*v1.Pod{leader, worker}},
	}
	nodes := make([]framework.NodeInfo, 0, len(nodeNames))
	for _, name := range nodeNames {
		nodes = append(nodes, nodeInfo(gpuNode(name, name[:1], "4")))
	}
	return g, h, nodes, leader, worker
}

// wokenPods lists the pods a fake handle was asked to activate, by key.
func wokenPods(h *fakeHandle) []string {
	keys := make([]string, 0, len(h.activated))
	for key := range h.activated {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// withAssumed returns the snapshot with pod assumed on the named node.
func withAssumed(nodes []framework.NodeInfo, nodeName string, pod *v1.Pod) []framework.NodeInfo {
	out := make([]framework.NodeInfo, 0, len(nodes))
	for _, ni := range nodes {
		if ni.Node().Name == nodeName {
			out = append(out, nodeInfo(ni.Node(), pod))
			continue
		}
		out = append(out, nodeInfo(ni.Node()))
	}
	return out
}

// heldRound drives one round of a gang held Pending: the worker plans the
// domain, is assumed on its first node and waits at the gate; the leader
// follows the assignment, another Filter vetoes every candidate there, and PostFilter
// unwinds the gang; the rejected worker is unreserved. It returns the domain
// the round used.
func heldRound(t *testing.T, g *GangPack, h *fakeHandle, nodes []framework.NodeInfo, leader, worker *v1.Pod) string {
	t.Helper()
	ctx := context.Background()
	workerState := newCycleState()
	if _, st := g.PreFilter(ctx, workerState, worker, nodes); !st.IsSuccess() {
		t.Fatalf("worker PreFilter = %v, want Success", st)
	}
	domain := readAssignment(workerState).domain
	node := domain + "1"
	g.Reserve(ctx, workerState, worker, node)
	waiting := &fakeWaitingPod{pod: worker}
	h.waiting = []framework.WaitingPod{waiting}
	if st, _ := g.Permit(ctx, workerState, worker, node); !st.IsWait() {
		t.Fatalf("worker Permit = %v, want Wait", st)
	}

	leaderState := newCycleState()
	if _, st := g.PreFilter(ctx, leaderState, leader, withAssumed(nodes, node, worker)); !st.IsSuccess() || readAssignment(leaderState).domain != domain {
		t.Fatalf("leader PreFilter = %+v, %v, want the assigned domain %s", readAssignment(leaderState), st, domain)
	}
	if _, st := g.PostFilter(ctx, leaderState, leader, nil); st.Code() != framework.Unschedulable {
		t.Fatalf("leader PostFilter = %v, want Unschedulable", st)
	}
	if !waiting.rejected {
		t.Fatal("the gate-waiting worker was not rejected when its leader was vetoed")
	}
	g.Unreserve(ctx, workerState, worker, node)
	h.waiting = nil
	return domain
}

// These helpers identify waiting gang members across scheduling attempts.

// gangMember builds a member of the named gang requesting req GPUs, with a
// stable identity so activations can be checked by UID.
func gangMember(pg, name, req string) *v1.Pod {
	p := gangGPUPod("team", pg, req)
	p.Name = name
	p.UID = types.UID(name + "-uid")
	return p
}

// These helpers run gangs through the scheduler and count its reads.

// The cost of the gang scheduler at fleet size: one scheduling cycle of one
// gang member (PreFilter, Filter, PreScore, Reserve, Permit), the eight cycles
// of one whole gang, against a cluster of 1,008 to 4,500 nodes in domains of
// 18, with 50 to 500 gangs of 2, 4 or 8 pending at once, and the drain of the
// whole pending set. Everything runs in process against this file's stand-ins
// for the framework: a handle that holds the waiting pods and the activations,
// a pod lister with the informer's index, and node snapshots that count every
// read of a node. Durations are readings for the benchmarks; allocations and
// reads are the same on every machine and are held to the goldens under
// testdata. The reads held are the node reads and the lists of a gang's pods
// of every operation, and at the gate the scans of the waiting set, the
// waiting pods they hand to the plugin and the lookups of a waiting pod by
// UID, so a gate decision whose cost grows with the waiting set shows.

// fleetDomainNodes is the nodes per domain: one GPU-fabric clique of 18 nodes.
const fleetDomainNodes = 18

const (
	fleetNamespace = "team-a"
	// fleetClusterID is the cluster half of a clique label value, which the
	// GPU operator writes as <cluster uuid>.<clique id>.
	fleetClusterID = "8c2f6e1a-4b7d-4c3e-9f2a-1d5e7b9c0a3f"
	// fleetFlushLimit bounds the periodic requeues of a drain: a pending set
	// that needs more is not draining.
	fleetFlushLimit = 50
)

// fleetShape is one pending set on one fleet: domains of fleetDomainNodes
// nodes each, and gangs of gangSize whole-node pods pending at once.
type fleetShape struct {
	domains  int
	gangSize int
	gangs    int
}

func (s fleetShape) nodes() int { return s.domains * fleetDomainNodes }

func (s fleetShape) String() string {
	return fmt.Sprintf("nodes=%d/gang=%d/pending=%d", s.nodes(), s.gangSize, s.gangs)
}

// fleetShapes are the measured fleets. Two gangs of 8 fit one domain, so the
// 1,008-node fleet holds 112 of them, the 3,996-node fleet 444 and the
// 4,500-node fleet 500 exactly; the pending sets stop at those counts so every
// gang can land.
var fleetShapes = []fleetShape{
	{domains: 56, gangSize: 2, gangs: 500},
	{domains: 56, gangSize: 4, gangs: 200},
	{domains: 56, gangSize: 8, gangs: 50},
	{domains: 56, gangSize: 8, gangs: 100},
	{domains: 222, gangSize: 2, gangs: 500},
	{domains: 222, gangSize: 4, gangs: 500},
	{domains: 222, gangSize: 8, gangs: 200},
	{domains: 222, gangSize: 8, gangs: 400},
	{domains: 250, gangSize: 8, gangs: 500},
}

// fleetReads counts what the plugin asked the framework's stand-ins for.
type fleetReads struct {
	nodes          int64 // calls of NodeInfo.Node()
	waitingScans   int64 // calls of IterateOverWaitingPods
	waitingPods    int64 // waiting pods handed to its callback
	waitingLookups int64 // calls of GetWaitingPod
	gangLists      int64 // lists of one gang's pods
	activations    int64 // calls of Activate
	activatedPods  int64 // pods handed to Activate
}

func (r fleetReads) since(start fleetReads) fleetReads {
	return fleetReads{
		nodes:          r.nodes - start.nodes,
		waitingScans:   r.waitingScans - start.waitingScans,
		waitingPods:    r.waitingPods - start.waitingPods,
		waitingLookups: r.waitingLookups - start.waitingLookups,
		gangLists:      r.gangLists - start.gangLists,
		activations:    r.activations - start.activations,
		activatedPods:  r.activatedPods - start.activatedPods,
	}
}

// countingNodeInfo is one snapshot entry that counts every read of its node.
type countingNodeInfo struct {
	framework.NodeInfo
	reads *fleetReads
}

func (n *countingNodeInfo) Node() *v1.Node {
	n.reads.nodes++
	return n.NodeInfo.Node()
}

// fleetWaitingPod is a pod at the gate, with the cycle state the framework
// would keep for its binding cycle.
type fleetWaitingPod struct {
	framework.WaitingPod
	pod      *v1.Pod
	state    framework.CycleState
	node     string
	allowed  bool
	rejected bool
}

func (w *fleetWaitingPod) GetPod() *v1.Pod             { return w.pod }
func (w *fleetWaitingPod) GetPendingPlugins() []string { return []string{Name} }
func (w *fleetWaitingPod) Allow(string)                { w.allowed = true }

// fleetHandle is the framework handle the plugin sees: the waiting pods keyed
// by UID as the framework keeps them, and the pods the plugin activated.
type fleetHandle struct {
	framework.Handle
	reads     *fleetReads
	waiting   map[types.UID]*fleetWaitingPod
	activated []*v1.Pod
}

func (h *fleetHandle) IterateOverWaitingPods(f func(framework.WaitingPod)) {
	h.reads.waitingScans++
	for _, wp := range h.waiting {
		h.reads.waitingPods++
		f(wp)
	}
}

func (h *fleetHandle) GetWaitingPod(uid types.UID) framework.WaitingPod {
	h.reads.waitingLookups++
	if wp, ok := h.waiting[uid]; ok {
		return wp
	}
	return nil
}

// Activate records the pods in name order, so a drain runs the same way
// every time whatever order the plugin's map iterates in.
func (h *fleetHandle) Activate(_ klog.Logger, pods map[string]*v1.Pod) {
	h.reads.activations++
	h.reads.activatedPods += int64(len(pods))
	keys := make([]string, 0, len(pods))
	for key := range pods {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		h.activated = append(h.activated, pods[key])
	}
}

// fleetReader resolves every pending gang's PodGroup.
type fleetReader map[string]gangFacts

func (r fleetReader) get(namespace, name string) (gangFacts, bool) {
	facts, ok := r[namespace+"/"+name]
	return facts, ok
}

func fleetDomainName(d int) string { return fmt.Sprintf("%s.%d", fleetClusterID, d) }
func fleetGangName(g int) string   { return fmt.Sprintf("chat-model-engine-%d", g) }
func fleetGangKey(g int) string    { return fleetNamespace + "/" + fleetGangName(g) }

// fleetNode is node i of domain d: four GPUs, the clique label and the labels
// every node carries.
func fleetNode(i, d int) *v1.Node {
	name := fmt.Sprintf("gpu-node-%04d", i)
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("node-" + name), Labels: map[string]string{
			testKey:                            fleetDomainName(d),
			"kubernetes.io/hostname":           name,
			"kubernetes.io/arch":               "amd64",
			"kubernetes.io/os":                 "linux",
			"topology.kubernetes.io/zone":      "zone-a",
			"topology.kubernetes.io/region":    "region-a",
			"node.kubernetes.io/instance-type": "gpu-4x",
			"nvidia.com/gpu.count":             "4",
			"nvidia.com/gpu.present":           "true",
		}},
		Status: v1.NodeStatus{Allocatable: v1.ResourceList{
			gpu:                         resource.MustParse("4"),
			v1.ResourceCPU:              resource.MustParse("128"),
			v1.ResourceMemory:           resource.MustParse("1Ti"),
			v1.ResourceEphemeralStorage: resource.MustParse("1Ti"),
			v1.ResourcePods:             resource.MustParse("110"),
		}},
	}
}

// fleetPod is member m of gang g: a whole-node engine pod with the identity a
// serving pod carries.
func fleetPod(g, m int) *v1.Pod {
	gang := fleetGangName(g)
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: fleetNamespace,
			Name:      fmt.Sprintf("%s-%d", gang, m),
			UID:       types.UID(fmt.Sprintf("pod-%d-%d", g, m)),
			Labels:    map[string]string{podGroupLabel: gang, "app": "chat-model", "ome.io/component": "engine"},
		},
		Spec: v1.PodSpec{Containers: []v1.Container{{Name: "engine", Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{gpu: resource.MustParse("4"), v1.ResourceCPU: resource.MustParse("32"), v1.ResourceMemory: resource.MustParse("256Gi")},
			Limits:   v1.ResourceList{gpu: resource.MustParse("4")},
		}}}},
	}
}

// permitFleet is one fleet, its pending gangs, the plugin over them, and the
// driver that runs scheduling cycles the way the framework does.
type permitFleet struct {
	tb     testing.TB
	shape  fleetShape
	reads  fleetReads
	plugin *GangPack
	handle *fleetHandle
	// snapshot is what PreFilter sees: every node, counted. entries holds the
	// same counted entries by node name, infos the uncounted node behind each
	// for the driver's own bookkeeping.
	snapshot []framework.NodeInfo
	entries  map[string]framework.NodeInfo
	infos    map[string]*schedulerframework.NodeInfo
	pods     []*v1.Pod
	byGang   map[string][]*v1.Pod
	// assumed is the node each pod sits on once the driver assumed it there;
	// bound marks the pods whose gang the gate admitted.
	assumed map[types.UID]string
	bound   map[types.UID]bool
	queue   []*v1.Pod
	queued  map[types.UID]bool
	// cycles, unschedulable and flushes describe a drain: cycles run, cycles
	// that found no node, and requeues of the whole pending set.
	cycles, unschedulable, flushes int
}

func newPermitFleet(tb testing.TB, shape fleetShape) *permitFleet {
	tb.Helper()
	f := &permitFleet{
		tb: tb, shape: shape,
		entries: map[string]framework.NodeInfo{}, infos: map[string]*schedulerframework.NodeInfo{},
		byGang: map[string][]*v1.Pod{}, assumed: map[types.UID]string{}, bound: map[types.UID]bool{}, queued: map[types.UID]bool{},
	}
	for d := 0; d < shape.domains; d++ {
		for n := 0; n < fleetDomainNodes; n++ {
			node := fleetNode(d*fleetDomainNodes+n, d)
			info := schedulerframework.NewNodeInfo()
			info.SetNode(node)
			entry := &countingNodeInfo{NodeInfo: info, reads: &f.reads}
			f.infos[node.Name] = info
			f.entries[node.Name] = entry
			f.snapshot = append(f.snapshot, entry)
		}
	}
	f.handle = &fleetHandle{reads: &f.reads, waiting: map[types.UID]*fleetWaitingPod{}}
	f.plugin = &GangPack{
		handle: f.handle, topologyKey: testKey, standaloneDomainPacking: true,
		assignments: placement.New(), pgReader: fleetReader{}, podLister: f.lister(),
	}
	for g := 0; g < shape.gangs; g++ {
		f.addGang(g, shape.gangSize)
	}
	return f
}

func (f *permitFleet) addGang(g, size int) {
	key := fleetGangKey(g)
	f.plugin.pgReader.(fleetReader)[key] = gangFacts{minMember: size, topologyKey: testKey, timeout: time.Minute, uid: fmt.Sprintf("pg-%d", g)}
	for m := range size {
		pod := fleetPod(g, m)
		f.pods = append(f.pods, pod)
		f.byGang[key] = append(f.byGang[key], pod)
	}
}

// lister is the gang pod lister over the informer's index: one list per gang,
// a fresh slice per call as the indexer returns one.
func (f *permitFleet) lister() *informerPodLister {
	return &informerPodLister{
		list: func() ([]*v1.Pod, error) { return f.pods, nil },
		listGroup: func(namespace, name string) ([]*v1.Pod, error) {
			f.reads.gangLists++
			members := f.byGang[namespace+"/"+name]
			out := make([]*v1.Pod, len(members))
			copy(out, members)
			return out, nil
		},
	}
}

func (f *permitFleet) member(g, m int) *v1.Pod { return f.byGang[fleetGangKey(g)][m] }

// cycleOutcome is how one scheduling cycle of a pod ended.
type cycleOutcome int

const (
	// cycleUnschedulable: PreFilter or Filter left the pod no node.
	cycleUnschedulable cycleOutcome = iota
	// cycleWaiting: the gate holds the pod, assumed on its node.
	cycleWaiting
	// cycleBound: the gate admitted the gang; the pod and the siblings it
	// released are bound.
	cycleBound
)

// reserveOne runs a pod's cycle up to Reserve the way the framework does:
// PreFilter over the whole snapshot, Filter over the candidates it named,
// PreScore (which the plugin skips for a gang member), the first candidate
// with room, then Reserve with the pod assumed on that node. The node is ""
// when the pod found none.
func (f *permitFleet) reserveOne(pod *v1.Pod) (framework.CycleState, string) {
	f.cycles++
	state := newCycleState()
	result, status := f.plugin.PreFilter(context.Background(), state, pod, f.snapshot)
	if !status.IsSuccess() {
		f.unschedulable++
		return state, ""
	}
	node := f.pickNode(state, pod, result)
	if node == "" {
		f.tb.Fatalf("%s: PreFilter named %d candidates and Filter or room rejected every one", pod.Name, len(result.NodeNames))
	}
	if status := f.plugin.PreScore(context.Background(), state, pod, nil); !status.IsSkip() {
		f.tb.Fatalf("%s: PreScore for a gang member = %v, want Skip", pod.Name, status)
	}
	f.infos[node].AddPod(pod)
	f.assumed[pod.UID] = node
	if status := f.plugin.Reserve(context.Background(), state, pod, node); !status.IsSuccess() {
		f.tb.Fatalf("%s: Reserve refused candidate %s: %s", pod.UID, node, status.Message())
	}
	return state, node
}

// candidates are the nodes a PreFilter result names, in name order.
func (f *permitFleet) candidates(result *framework.PreFilterResult) []string {
	if result.AllNodes() {
		f.tb.Fatalf("PreFilter of a gang member narrowed nothing")
	}
	names := result.NodeNames.UnsortedList()
	sort.Strings(names)
	return names
}

// pickNode is the first candidate Filter admits that has room for the pod,
// which the framework's own resource filter would decide beside this plugin.
func (f *permitFleet) pickNode(state framework.CycleState, pod *v1.Pod, result *framework.PreFilterResult) string {
	need := needOf(pod)
	for _, name := range f.candidates(result) {
		if status := f.plugin.Filter(context.Background(), state, pod, f.entries[name]); !status.IsSuccess() {
			continue
		}
		if info := f.infos[name]; need.fits(info, info.Node()) {
			return name
		}
	}
	return ""
}

// permitOne runs Permit for a reserved pod and applies what it decided: a
// pod the gate holds back joins the waiting set; an admitted pod is bound with the
// siblings the gate released; anything else is unreserved.
func (f *permitFleet) permitOne(state framework.CycleState, pod *v1.Pod, node string) cycleOutcome {
	status, _ := f.plugin.Permit(context.Background(), state, pod, node)
	switch {
	case status.IsWait():
		f.handle.waiting[pod.UID] = &fleetWaitingPod{pod: pod, state: state, node: node}
		return cycleWaiting
	case status.IsSuccess():
		f.bind(state, pod, node)
		f.finishReleased()
		return cycleBound
	default:
		f.plugin.Unreserve(context.Background(), state, pod, node)
		f.unassume(pod)
		f.unschedulable++
		return cycleUnschedulable
	}
}

func (f *permitFleet) scheduleOne(pod *v1.Pod) cycleOutcome {
	state, node := f.reserveOne(pod)
	if node == "" {
		return cycleUnschedulable
	}
	return f.permitOne(state, pod, node)
}

func (f *permitFleet) bind(state framework.CycleState, pod *v1.Pod, node string) {
	f.plugin.PostBind(context.Background(), state, pod, node)
	f.bound[pod.UID] = true
}

func (f *permitFleet) unassume(pod *v1.Pod) {
	if node, ok := f.assumed[pod.UID]; ok {
		if err := f.infos[node].RemovePod(klog.Background(), pod); err != nil {
			f.tb.Fatalf("removing %s from %s: %v", pod.Name, node, err)
		}
		delete(f.assumed, pod.UID)
	}
}

// unscheduleGang returns a bound gang to the pending set: its pods leave their
// nodes and the bound set, and its commitment is released, so the gang can run
// its eight cycles again on the same fleet.
func (f *permitFleet) unscheduleGang(g int) {
	key := fleetGangKey(g)
	if _, id, _, ok := f.plugin.assignments.GetOwned(key); ok {
		f.plugin.assignments.Release(key, id, nil)
	}
	for m := 0; m < f.shape.gangSize; m++ {
		pod := f.member(g, m)
		f.unassume(pod)
		delete(f.bound, pod.UID)
	}
}

// finishReleased ends the binding cycles of the waiting pods the gate
// released or rejected, as the framework does once Permit answers them.
func (f *permitFleet) finishReleased() {
	for uid, wp := range f.handle.waiting {
		switch {
		case wp.allowed:
			delete(f.handle.waiting, uid)
			f.bind(wp.state, wp.pod, wp.node)
		case wp.rejected:
			delete(f.handle.waiting, uid)
			f.plugin.Unreserve(context.Background(), wp.state, wp.pod, wp.node)
			f.unassume(wp.pod)
		}
	}
}

// form runs every member but the last of the first n gangs to the gate, so n
// gangs are forming: each holds its domain, and its members wait.
func (f *permitFleet) form(n int) {
	f.tb.Helper()
	for g := 0; g < n; g++ {
		for m := 0; m < f.shape.gangSize-1; m++ {
			if outcome := f.scheduleOne(f.member(g, m)); outcome != cycleWaiting {
				f.tb.Fatalf("forming gang %d: member %d ended in %d, want the gate to hold it", g, m, outcome)
			}
		}
	}
}

// checkDrained holds the drained fleet to the gang rules: every pod bound, no
// node holding two, every gang whole in one domain.
func (f *permitFleet) checkDrained() {
	f.tb.Helper()
	for g := range f.shape.gangs {
		if got := len(f.byGang[fleetGangKey(g)]); got != f.shape.gangSize {
			f.tb.Fatalf("%s: gang %d has %d members, want %d", f.shape, g, got, f.shape.gangSize)
		}
	}
	f.checkBoundGangs()
}

func (f *permitFleet) checkBoundGangs() {
	f.tb.Helper()
	if len(f.bound) != len(f.pods) {
		f.tb.Fatalf("%s: %d of %d pods bound", f.shape, len(f.bound), len(f.pods))
	}
	nodes := map[string]types.UID{}
	for key, facts := range f.plugin.pgReader.(fleetReader) {
		if n := len(f.byGang[key]); n != facts.minMember {
			f.tb.Fatalf("%s has %d pods, want %d", key, n, facts.minMember)
		}
	}
	for key, members := range f.byGang {
		domain := ""
		for _, pod := range members {
			if !f.bound[pod.UID] {
				f.tb.Fatalf("%s is missing from the bound pods", pod.Name)
			}
			node := f.assumed[pod.UID]
			if other, taken := nodes[node]; taken {
				f.tb.Fatalf("%s: node %s holds %s and %s", f.shape, node, other, pod.UID)
			}
			nodes[node] = pod.UID
			if d := f.infos[node].Node().Labels[testKey]; domain == "" {
				domain = d
			} else if d != domain {
				f.tb.Fatalf("%s: gang %s sits in domains %s and %s", f.shape, key, domain, d)
			}
		}
	}
	if len(nodes) != len(f.pods) {
		f.tb.Fatalf("%s: checked the nodes of %d of %d pods", f.shape, len(nodes), len(f.pods))
	}
}

// fleetOp is one measured operation on a fleet with gangs forming: the name
// the benchmarks and the goldens share, the operation, which leaves the fleet
// as it found it so it can run again, and whether it decides at the gate, so
// its waiting-set scans, waiting-pod reads and lookups are held as well as
// its node reads and gang lists.
type fleetOp struct {
	name string
	op   func()
	gate bool
}

// fleetOps builds a fleet in which every domain but one holds a forming gang,
// its members waiting at the gate, and names six operations on it: the
// PreFilter of a gang's first member (which chooses a domain and gives it
// back), the PreFilter of a gang's last member (which follows its domain),
// the Filter calls over the candidates that PreFilter named, the Permit of a
// waiting member (the gate holds it), the Permit of the last member of a
// gang (the gate opens and releases its siblings), and the whole gang: every
// member of a fresh gang through its cycle, member by member, until the gate
// opens, after which the gang is returned to the pending set.
func fleetOps(tb testing.TB, shape fleetShape) (*permitFleet, []fleetOp) {
	tb.Helper()
	f := newPermitFleet(tb, shape)
	forming := min(shape.gangs-1, shape.domains-1)
	if forming < 3 {
		tb.Fatalf("%s: %d forming gangs, need three and a fresh one", shape, forming)
	}
	f.form(forming)
	fresh, follower, waiter, admit := forming, forming-1, forming-2, forming-3
	last := shape.gangSize - 1
	ctx := context.Background()

	admitPod := f.member(admit, last)
	admitState, admitNode := f.reserveOne(admitPod)
	if admitNode == "" {
		tb.Fatalf("%s: the last member of gang %d found no node", shape, admit)
	}
	followerPod := f.member(follower, last)
	followerState := newCycleState()
	result, status := f.plugin.PreFilter(ctx, followerState, followerPod, f.snapshot)
	if !status.IsSuccess() {
		tb.Fatalf("%s: PreFilter of the last member of gang %d = %v", shape, follower, status)
	}
	followerCandidates := f.candidates(result)
	waitingPod := f.member(waiter, last-1)
	waiting := f.handle.waiting[waitingPod.UID]
	if waiting == nil {
		tb.Fatalf("%s: member %d of gang %d is not at the gate", shape, last-1, waiter)
	}
	freshPod := f.member(fresh, 0)

	return f, []fleetOp{
		{name: "prefilter-first", op: func() {
			state := newCycleState()
			if _, status := f.plugin.PreFilter(ctx, state, freshPod, f.snapshot); !status.IsSuccess() {
				tb.Fatalf("PreFilter of a first member = %v", status)
			}
			assignment := readAssignment(state)
			f.plugin.assignments.Release(assignment.gang.key, assignment.commitment, nil)
		}},
		{name: "prefilter-follower", op: func() {
			if _, status := f.plugin.PreFilter(ctx, newCycleState(), followerPod, f.snapshot); !status.IsSuccess() {
				tb.Fatalf("PreFilter of a last member = %v", status)
			}
		}},
		{name: "filter", op: func() {
			for _, name := range followerCandidates {
				if status := f.plugin.Filter(ctx, followerState, followerPod, f.entries[name]); !status.IsSuccess() {
					tb.Fatalf("Filter of candidate %s = %v", name, status)
				}
			}
		}},
		{name: "permit-wait", gate: true, op: func() {
			f.handle.activated = f.handle.activated[:0]
			if status, _ := f.plugin.Permit(ctx, waiting.state, waitingPod, waiting.node); !status.IsWait() {
				tb.Fatalf("Permit of a waiting member = %v, want Wait", status)
			}
		}},
		{name: "permit-admit", gate: true, op: func() {
			f.handle.activated = f.handle.activated[:0]
			if status, _ := f.plugin.Permit(ctx, admitState, admitPod, admitNode); !status.IsSuccess() {
				tb.Fatalf("Permit of a gang's last member = %v, want Success", status)
			}
		}},
		{name: "gang", gate: true, op: func() {
			f.handle.activated = f.handle.activated[:0]
			for m := 0; m < shape.gangSize; m++ {
				want := cycleWaiting
				if m == last {
					want = cycleBound
				}
				if outcome := f.scheduleOne(f.member(fresh, m)); outcome != want {
					tb.Fatalf("member %d of a whole gang ended in %d, want %d", m, outcome, want)
				}
			}
			f.unscheduleGang(fresh)
		}},
	}
}

// These helpers place some members of a gang and change the room available to the others.

// gangStory is one gang on a fleet of two domains. names holds the node names
// of each domain; gone holds the nodes that left the cluster.
type gangStory struct {
	*permitFleet
	size  int
	names [2][]string
	gone  map[string]bool
}

// newGangStory builds the fleet and fills every node of both domains but
// size of them with a pod of another workload.
func newGangStory(t *testing.T, size int) *gangStory {
	t.Helper()
	s := &gangStory{permitFleet: newPermitFleet(t, fleetShape{domains: 2, gangSize: size, gangs: 1}), size: size, gone: map[string]bool{}}
	for d := range s.names {
		for n := 0; n < fleetDomainNodes; n++ {
			name := s.snapshot[d*fleetDomainNodes+n].Node().Name
			s.names[d] = append(s.names[d], name)
			if n >= size {
				s.land(name)
			}
		}
	}
	return s
}

// land binds a whole-node pod that another scheduler placed to the node.
func (s *gangStory) land(node string) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: fleetNamespace, Name: "other-" + node, UID: types.UID("other-" + node)},
		Spec: v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{gpu: resource.MustParse("4")},
		}}}},
	}
	s.infos[node].AddPod(pod)
	return pod
}

// freeNode is the first node of the domain that is in the cluster and holds
// no pod.
func (s *gangStory) freeNode(t *testing.T, domain int) string {
	t.Helper()
	for _, name := range s.names[domain] {
		if !s.gone[name] && len(s.infos[name].GetPods()) == 0 {
			return name
		}
	}
	t.Fatalf("domain %d has no free node", domain)
	return ""
}

// reserved is how many members the plugin still holds room for in the gang's
// domain, and whether it holds the gang in a domain at all.
func (s *gangStory) reserved() (members int, held bool) {
	_, _, members, held = s.plugin.assignments.GetOwned(fleetGangKey(0))
	return members, held
}

// schedule runs the cycle of each listed member and fails unless every one
// ends as want.
func (s *gangStory) schedule(t *testing.T, want cycleOutcome, members ...int) {
	t.Helper()
	for _, m := range members {
		if got := s.scheduleOne(s.member(0, m)); got != want {
			t.Fatalf("member %d ended its cycle in %d, want %d (0 no node, 1 at the gate, 2 bound)", m, got, want)
		}
	}
}

// scheduleWhole runs every member's cycle in order: all but the last wait at
// the gate, and the last one opens it.
func (s *gangStory) scheduleWhole(t *testing.T) {
	t.Helper()
	s.schedule(t, cycleWaiting, memberRange(0, s.size-1)...)
	s.schedule(t, cycleBound, s.size-1)
	s.wantPlaced(t, s.size, 0)
}

// wantPlaced fails unless bound members are bound to a node and waiting
// members wait at the gate.
func (s *gangStory) wantPlaced(t *testing.T, bound, waiting int) {
	t.Helper()
	if len(s.bound) != bound || len(s.handle.waiting) != waiting {
		t.Fatalf("%d member(s) bound and %d at the gate, want %d bound and %d at the gate", len(s.bound), len(s.handle.waiting), bound, waiting)
	}
}

// gateTimesOut ends the wait of one member at the gate the way the framework
// does when the gang's timeout passes, and finishes the cycles of every member
// that rejection sends back.
func (s *gangStory) gateTimesOut(t *testing.T) {
	t.Helper()
	var first *fleetWaitingPod
	for _, waiting := range s.handle.waiting {
		if first == nil || waiting.pod.Name < first.pod.Name {
			first = waiting
		}
	}
	if first == nil {
		t.Fatal("no member waits at the gate")
	}
	first.Reject(Name, "the gang's timeout passed")
	for rounds := 0; s.anyReleased(); rounds++ {
		if rounds > s.size {
			t.Fatalf("the gate still holds answered members after %d rounds", rounds)
		}
		s.finishReleased()
	}
}

// anyReleased reports whether the gate has answered a member whose cycle is
// not finished yet.
func (s *gangStory) anyReleased() bool {
	for _, waiting := range s.handle.waiting {
		if waiting.allowed || waiting.rejected {
			return true
		}
	}
	return false
}

// memberRange lists the member indexes from, from+1, ... up to but not
// including to.
func memberRange(from, to int) []int {
	out := make([]int, 0, to-from)
	for m := from; m < to; m++ {
		out = append(out, m)
	}
	return out
}

// These helpers remove, replace and schedule gang members.

// placeTogether drives one scheduling cycle per pod. The last pod opens the gate for the whole gang.
func (f *permitFleet) placeTogether(pods []*v1.Pod) bool {
	f.tb.Helper()
	if len(pods) == 0 {
		f.tb.Fatal("expected gang members to schedule")
	}
	bound := len(f.bound)
	for i, pod := range pods {
		outcome := f.scheduleOne(pod)
		if i == 0 && outcome == cycleUnschedulable {
			return false
		}
		if i == len(pods)-1 {
			if outcome != cycleBound || len(f.bound) != bound+len(pods) {
				f.tb.Fatalf("%s reached the last member with %d of %d new pods bound", pod.Name, len(f.bound)-bound, len(pods))
			}
		} else if outcome != cycleWaiting || len(f.bound) != bound {
			f.tb.Fatalf("%s finished with %d new pods bound before the whole gang reached the gate", pod.Name, len(f.bound)-bound)
		}
	}
	return true
}

func (f *permitFleet) removeMember(pod *v1.Pod) {
	f.unassume(pod)
	delete(f.bound, pod.UID)
	key := pod.Namespace + "/" + pod.Labels[podGroupLabel]
	isMember := func(p *v1.Pod) bool { return p.UID == pod.UID }
	f.byGang[key] = slices.DeleteFunc(f.byGang[key], isMember)
	f.pods = slices.DeleteFunc(f.pods, isMember)
}

func (f *permitFleet) removeGang(g int) []*v1.Pod {
	old := slices.Clone(f.byGang[fleetGangKey(g)])
	for _, pod := range old {
		f.removeMember(pod)
	}
	return old
}

func (f *permitFleet) replaceGang(key string, old []*v1.Pod) {
	for _, pod := range old {
		next := pod.DeepCopy()
		next.UID += "-next"
		next.DeletionTimestamp = nil
		f.pods = append(f.pods, next)
		f.byGang[key] = append(f.byGang[key], next)
	}
}

// These helpers replace gang members and check when they can bind.

func replacePair(f *permitFleet, g int) {
	old := f.removeGang(g)
	f.replaceGang(fleetGangKey(g), old)
}

func requireMemberCycle(t *testing.T, f *permitFleet, g, m int, want cycleOutcome) {
	t.Helper()
	if got := f.scheduleOne(f.member(g, m)); got != want {
		t.Fatalf("gang %d member %d ended in %d, want %d (0 no fit, 1 at the gate, 2 bound)", g, m, got, want)
	}
}

// These helpers set up domains and gangs for replacement tests.

// The plugin places the original gangs before the roll. Each pod fills one node.
func newRollFleet(t *testing.T, domains, widths []int) *permitFleet {
	t.Helper()
	f := newPermitFleet(t, fleetShape{domains: len(domains)})
	nodes := f.snapshot[:0]
	for i, node := range f.snapshot {
		if i%fleetDomainNodes < domains[i/fleetDomainNodes] {
			nodes = append(nodes, node)
		}
	}
	f.snapshot = nodes
	for g, width := range widths {
		f.addGang(g, width)
		if !f.placeTogether(f.byGang[fleetGangKey(g)]) {
			t.Fatalf("original gang %d of %d pods found no domain", g, width)
		}
	}
	f.checkBoundGangs()
	return f
}

// These helpers schedule gangs of different priorities around pods selected for eviction.

const (
	lowPriority    int32 = 10
	mediumPriority int32 = 50
	highPriority   int32 = 100
)

// runningPod is a pod bound to node at the given priority that takes the
// node's whole accelerator allocation; pg names its gang, or "" for none.
func runningPod(name, pg, node string, priority int32) *v1.Pod {
	p := gpuPod("4")
	p.Name, p.Namespace, p.UID = name, "team", types.UID("uid-"+name)
	p.Spec.NodeName = node
	p.Spec.Priority = &priority
	if pg != "" {
		p.Labels = map[string]string{podGroupLabel: pg}
	}
	return p
}

// preemptionFixture is a worked example of gang preemption: domain a holds the
// low-priority gangs a (2 pods) and b (2 pods); domain b holds the
// medium-priority gang c (4 pods); every node has room for one pod. The
// high-priority gang h of 4 pods fits neither domain.
type preemptionFixture struct {
	g       *GangPack
	h       *fakeHandle
	client  *fake.Clientset
	nodes   []framework.NodeInfo
	running []*v1.Pod
	member  *v1.Pod
	clock   time.Time
}

func newPreemptionFixture(t *testing.T, preemptorPriority int32, maxInFlight int) *preemptionFixture {
	t.Helper()
	f := &preemptionFixture{clock: time.Unix(10_000, 0)}
	layout := []struct{ node, domain, pod, pg string }{
		{"a1", "a", "a-0", "a"}, {"a2", "a", "a-1", "a"}, {"a3", "a", "b-0", "b"}, {"a4", "a", "b-1", "b"},
		{"b1", "b", "c-0", "c"}, {"b2", "b", "c-1", "c"}, {"b3", "b", "c-2", "c"}, {"b4", "b", "c-3", "c"},
	}
	var objects []runtime.Object
	for _, l := range layout {
		priority := lowPriority
		if l.pg == "c" {
			priority = mediumPriority
		}
		pod := runningPod(l.pod, l.pg, l.node, priority)
		f.running = append(f.running, pod)
		objects = append(objects, pod)
		f.nodes = append(f.nodes, nodeInfo(gpuNode(l.node, l.domain, "4"), pod))
	}
	f.client = fake.NewClientset(objects...)
	f.h = &fakeHandle{snapshot: f.nodes, clientSet: f.client, recorder: events.NewFakeRecorder(100)}
	f.g = &GangPack{
		handle:      f.h,
		assignments: placement.New(),
		pgReader: fakeReader{
			"team/h": {min: 4, topo: testKey, to: time.Minute, uid: "uid-pg-h"},
			"team/a": {min: 2, topo: testKey, to: time.Minute, uid: "uid-pg-a"},
			"team/b": {min: 2, topo: testKey, to: time.Minute, uid: "uid-pg-b"},
			"team/c": {min: 4, topo: testKey, to: time.Minute, uid: "uid-pg-c"},
		},
		maxPreemptionsInFlight: maxInFlight,
		now:                    func() time.Time { return f.clock },
	}
	f.member = gangGPUPod("team", "h", "4")
	f.member.Name, f.member.UID = "h-0", "uid-h-0"
	f.member.Spec.Priority = &preemptorPriority
	return f
}

// cycle runs PreFilter then, on a rejection, PostFilter for the member over the
// fixture's snapshot, as the scheduler does.
func (f *preemptionFixture) cycle(t *testing.T) (*framework.Status, *framework.PostFilterResult, *framework.Status) {
	t.Helper()
	f.h.snapshot = f.nodes
	if f.h.informerFactory == nil {
		f.cachePods(t, f.running...)
	}
	st := newCycleState()
	_, pre := f.g.PreFilter(context.Background(), st, f.member, f.nodes)
	if pre.IsSuccess() {
		return pre, nil, nil
	}
	res, post := f.g.PostFilter(context.Background(), st, f.member, nil)
	return pre, res, post
}

// remaining lists the names of the pods the API still holds.
func (f *preemptionFixture) remaining(t *testing.T) []string {
	t.Helper()
	pods, err := f.client.CoreV1().Pods("team").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list pods: %v", err)
	}
	var names []string
	for _, p := range pods.Items {
		names = append(names, p.Name)
	}
	sort.Strings(names)
	return names
}

func (f *preemptionFixture) cachePods(t *testing.T, pods ...*v1.Pod) {
	t.Helper()
	f.h.informerFactory = informers.NewSharedInformerFactory(f.client, 0)
	store := f.h.informerFactory.Core().V1().Pods().Informer().GetStore()
	for _, pod := range pods {
		if err := store.Add(pod); err != nil {
			t.Fatal(err)
		}
	}
}

func reserveTwoDomains(t *testing.T, f *preemptionFixture, zone string) []*v1.Pod {
	t.Helper()
	for _, info := range f.nodes[4:] {
		info.Node().Labels[zone] = "west"
	}
	second := gangMember("second", "second-0", "4")
	second.Spec.Priority = f.member.Spec.Priority
	second.Spec.Containers[0].Ports = f.member.Spec.Containers[0].Ports
	groups := f.g.pgReader.(fakeReader)
	facts := groups["team/h"]
	facts.topo, facts.uid = zone, "second-group"
	groups["team/second"] = facts
	members := []*v1.Pod{f.member, second}
	for _, member := range members {
		f.member = member
		pre, _, post := f.cycle(t)
		if pre.IsSuccess() || post == nil || !post.IsSuccess() {
			t.Fatalf("%s could not reserve its occupied domain: %v, %v", member.Name, pre, post)
		}
	}
	if f.g.assignments.Holding() != 2 || len(f.remaining(t)) != 0 {
		t.Fatal("both gangs must hold their domains after the eight lower-priority pods leave")
	}
	for i, info := range f.nodes {
		f.nodes[i] = nodeInfo(info.Node())
	}
	return members
}

// These helpers make a leader compete for a host port on a shared node.

// Only the leader requests the port. Its three workers can run on any original node.
func leaderWithBusyPorts(t *testing.T, cordoned bool) (*preemptionFixture, *v1.Pod, framework.CycleState) {
	t.Helper()
	const zone = "topology.example.com/zone"
	f := newPreemptionFixture(t, highPriority, 2)
	ports := []v1.ContainerPort{{Protocol: v1.ProtocolTCP, HostPort: 8080, ContainerPort: 8080}}
	f.member.Spec.Containers[0].Ports = ports
	leader := reserveTwoDomains(t, f, zone)[0]
	f.g.podLister = fakeGangPodLister{pods: []*v1.Pod{
		leader, gangMember("h", "worker-a", "4"), gangMember("h", "worker-b", "4"), gangMember("h", "worker-c", "4"),
	}}
	for i, info := range f.nodes[:4] {
		name := info.Node().Name
		listener := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "listener-" + name},
			Spec:       v1.PodSpec{NodeName: name, Containers: []v1.Container{{Name: "listener", Ports: ports}}},
		}
		f.nodes[i] = nodeInfo(info.Node(), listener)
		if nodeports.Fits(leader, f.nodes[i]) {
			t.Fatalf("the listener must occupy the leader's port on %s", name)
		}
	}
	shared := gpuNode("added", "a", "4")
	shared.Labels[zone] = "west"
	shared.Spec.Unschedulable = cordoned
	f.nodes = append(f.nodes, nodeInfo(shared))
	f.h.snapshot = f.nodes
	state := newCycleState()
	candidates, status := f.g.PreFilter(t.Context(), state, leader, f.nodes)
	if !status.IsSuccess() || candidates == nil || candidates.NodeNames.Len() != 4 || candidates.NodeNames.Has(shared.Name) {
		t.Fatalf("the port filter needs the four original candidates, got %v, %v", candidates, status)
	}
	for _, info := range f.nodes[:4] {
		if !candidates.NodeNames.Has(info.Node().Name) {
			t.Fatalf("missing original candidate %s", info.Node().Name)
		}
	}
	return f, leader, state
}

func releasePortTestGroup(t *testing.T, f *preemptionFixture, group string) {
	t.Helper()
	_, id, _, ok := f.g.assignments.GetOwned(group)
	if !ok {
		t.Fatalf("missing reservation for %s", group)
	}
	a := &assignmentState{gang: gangInfo{key: group}, commitment: id}
	if released, _ := f.g.releaseAttempt(a, nil, false); !released {
		t.Fatalf("could not release %s", group)
	}
}

func enableSharedNodePortFilter(t *testing.T, f *preemptionFixture, state framework.CycleState, leader *v1.Pod) *nodeports.NodePorts {
	t.Helper()
	ports := &nodeports.NodePorts{}
	f.h.filters = []framework.FilterPlugin{f.g, ports}
	if _, status := ports.PreFilter(t.Context(), state, leader, f.nodes); !status.IsSuccess() {
		t.Fatalf("could not read the leader's host port: %v", status)
	}
	return ports
}

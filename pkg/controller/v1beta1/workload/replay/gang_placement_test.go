package replay

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestGangPlacementChecksEveryPodBeforeBindingAny(t *testing.T) {
	const start = `
scenario: placing-a-gang
arrows: [T-create-ready]
initial:
  spec: {replicas: 1, workers: 1, topologyKey: rack, gangScheduling: true, image: example.com/runtime:v1}
  nodes:
    - {name: node-a, labels: {rack: west}}
    - {name: node-b, labels: {rack: east}}
    - {name: node-c, labels: {rack: west}}
timeline:
  - tick: 1
`
	for _, proposed := range []string{"[node-a]", "[node-a, node-a]", "[node-a, missing]", "[node-a, node-b]"} {
		t.Run(proposed, func(t *testing.T) {
			s, err := Parse([]byte(start), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			d, err := newDriver(t.Context(), s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if err := d.runTick(t.Context(), s.Timeline[0]); err != nil {
				t.Fatal(err)
			}
			index := int32(0)
			names := strings.Split(strings.Trim(proposed, "[]"), ", ")
			event := TimelineEvent{ID: placeGang, Args: EventArgs{Instance: &index, Nodes: names}}
			if _, err := applyGangPlacement(t.Context(), d, event); err == nil {
				t.Fatalf("accepted invalid placement %v", names)
			}
			event.Args.Nodes = []string{"node-a", "node-c"}
			if _, err := applyGangPlacement(t.Context(), d, event); err != nil {
				t.Fatalf("refusal must leave both pods available for placement: %v", err)
			}
		})
	}
}

var (
	errPlacementOwnList  = errors.New("own pod list refused")
	errPlacementPeerList = errors.New("peer pod list refused")
	errPlacementNodeList = errors.New("node list refused")
	errPlacementBind     = errors.New("pod update refused")
)

const placementGroupName = "svc-a-engine-0"

// placementGroup builds the group of instance 0 with the given size and topology key.
func placementGroup(minMember int32, topologyKey string, changes ...func(*scheduling.PodGroup)) *scheduling.PodGroup {
	group := &scheduling.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: placementGroupName},
		Spec:       scheduling.PodGroupSpec{MinMember: minMember},
	}
	if topologyKey != "" {
		group.Annotations = map[string]string{query.AnnotationTopologyKey: topologyKey}
	}
	for _, change := range changes {
		change(group)
	}
	return group
}

// placementPod builds an unbound member of the group of instance 0.
func placementPod(name string, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ns-a", Name: name, Labels: map[string]string{query.LabelPodGroup: placementGroupName},
	}}
	for _, change := range changes {
		change(pod)
	}
	return pod
}

// placementNode builds a node whose rack label is domain, or with no rack label when domain is empty.
func placementNode(name, domain string, changes ...func(*corev1.Node)) *corev1.Node {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{}}}
	if domain != "" {
		node.Labels["rack"] = domain
	}
	for _, change := range changes {
		change(node)
	}
	return node
}

func occupyingPlacementPod(name, namespace, node string, phase corev1.PodPhase, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Phase: phase},
	}
	for _, change := range changes {
		change(pod)
	}
	return pod
}

func requiresPlacementDomain(domain string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
					{Key: "rack", Operator: corev1.NodeSelectorOpIn, Values: []string{domain}},
				}}},
			},
		}}
	}
}

func withInvalidRequiredAffinity(pod *corev1.Pod) {
	requiresPlacementDomain("west")(pod)
	terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	terms[0].MatchExpressions[0].Values = nil
}

const invalidAffinityError = "nodeSelectorTerms[0].matchExpressions[0].values: Invalid value: null: for 'in', 'notin' operators, values set can't be empty"

func withPlacementLabel(key, value string) func(*corev1.Node) {
	return func(node *corev1.Node) { node.Labels[key] = value }
}

func cordonPlacementNode(node *corev1.Node) { node.Spec.Unschedulable = true }

func taintPlacementNode(node *corev1.Node) {
	node.Spec.Taints = []corev1.Taint{{Key: "example.com/dedicated", Value: "yes", Effect: corev1.TaintEffectNoSchedule}}
}

const taintProblem = "0/1 nodes are available because the pod does not tolerate example.com/dedicated=yes:NoSchedule. Use a node without those taints or add matching tolerations"

func toleratesPlacementTaint(pod *corev1.Pod) {
	pod.Spec.Tolerations = []corev1.Toleration{{Key: "example.com/dedicated", Value: "yes", Effect: corev1.TaintEffectNoSchedule}}
}

func gatePlacementPod(pod *corev1.Pod) {
	pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/gate"}}
}

func deletePlacementPod(pod *corev1.Pod) {
	deletionTime := metav1.NewTime(traceStart)
	pod.DeletionTimestamp = &deletionTime
	pod.Finalizers = []string{"example.com/hold"}
}

func phasePlacementPod(phase corev1.PodPhase) func(*corev1.Pod) {
	return func(pod *corev1.Pod) { pod.Status.Phase = phase }
}

func unboundPlacementPods(names ...string) map[string]string {
	bound := make(map[string]string, len(names))
	for _, name := range names {
		bound[name] = ""
	}
	return bound
}

// One case places a gang of two pods, pod-a and pod-b, unless a field says otherwise.
// The cluster holds node-a and node-c in rack west, node-b in rack east and node-d with no rack.
type gangPlacementCase struct {
	name          string
	group         *scheduling.PodGroup
	omitGroup     bool
	pods          []*corev1.Pod
	clusterNodes  []*corev1.Node
	extra         []client.Object
	peerPods      []*corev1.Pod
	peerErr       error
	wrap          func() interceptor.Funcs
	instance      int32
	proposed      []string
	expectRefusal bool
	wantDetail    string
	wantErr       string
	wantBound     map[string]string
}

type failingPlacementReader struct{ err error }

func (r failingPlacementReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return r.err
}

func (r failingPlacementReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return r.err
}

func reversePlacementPodLists() interceptor.Funcs {
	return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := c.List(ctx, list, opts...); err != nil {
			return err
		}
		if pods, ok := list.(*corev1.PodList); ok {
			slices.Reverse(pods.Items)
		}
		return nil
	}}
}

// The first allowed pod lists answer and every later pod list refuses.
func failPlacementPodListsAfter(allowed int, err error) func() interceptor.Funcs {
	return func() interceptor.Funcs {
		seen := 0
		return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				seen++
				if seen > allowed {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		}}
	}
}

func TestGangPlacementStopsWhenTheGroupIsMissing(t *testing.T) {
	memberLists := 0
	testCase := gangPlacementCase{
		omitGroup: true,
		wrap: func() interceptor.Funcs {
			return interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				memberLists++
				return errPlacementOwnList
			}}
		},
	}
	driver, _ := newGangPlacementDriver(t, testCase)
	instance := int32(0)
	event := TimelineEvent{ID: placeGang, Args: EventArgs{Instance: &instance, Nodes: []string{"node-a", "node-c"}}}
	_, placementError := applyGangPlacement(t.Context(), driver, event)
	if !apierrors.IsNotFound(placementError) {
		t.Errorf("missing group returned %T (%v), want a Kubernetes NotFound error", placementError, placementError)
	}
	if memberLists != 0 {
		t.Errorf("listed pods %d times after the group read failed, want 0", memberLists)
	}
}

func failPlacementNodeLists(err error) func() interceptor.Funcs {
	return func() interceptor.Funcs {
		return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.NodeList); ok {
				return err
			}
			return c.List(ctx, list, opts...)
		}}
	}
}

func failPlacementBind(podName string) func() interceptor.Funcs {
	return func() interceptor.Funcs {
		return interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Name == podName {
				return errPlacementBind
			}
			return c.Update(ctx, obj, opts...)
		}}
	}
}

func newGangPlacementDriver(t *testing.T, testCase gangPlacementCase) (*driver, client.WithWatch) {
	t.Helper()
	group := testCase.group
	if group == nil && !testCase.omitGroup {
		group = placementGroup(2, "rack")
	}
	pods := testCase.pods
	if pods == nil {
		pods = []*corev1.Pod{placementPod("pod-b"), placementPod("pod-a")}
	}
	nodes := testCase.clusterNodes
	if nodes == nil {
		nodes = []*corev1.Node{
			placementNode("node-a", "west"), placementNode("node-b", "east"),
			placementNode("node-c", "west"), placementNode("node-d", ""),
		}
	}
	var objects []client.Object
	if group != nil {
		objects = append(objects, group)
	}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	for _, node := range nodes {
		objects = append(objects, node)
	}
	objects = append(objects, testCase.extra...)
	scheme, err := buildScheme()
	if err != nil {
		t.Fatal(err)
	}
	stored := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	d := &driver{opts: DefaultOptions(), clock: clocktesting.NewFakeClock(traceStart), cli: stored, nodesSeeded: true}
	if testCase.wrap != nil {
		d.cli = interceptor.NewClient(stored, testCase.wrap())
	}
	switch {
	case testCase.peerErr != nil:
		d.placementPeer = failingPlacementReader{err: testCase.peerErr}
	case testCase.peerPods != nil:
		peer := make([]client.Object, 0, len(testCase.peerPods))
		for _, pod := range testCase.peerPods {
			peer = append(peer, pod)
		}
		d.placementPeer = fake.NewClientBuilder().WithScheme(scheme).WithObjects(peer...).Build()
	}
	return d, stored
}

func gangPlacementOrderCases() []gangPlacementCase {
	placedOnNodesAAndC := "group=svc-a-engine-0 nodes=node-a,node-c placed"
	podsOnNodesAAndC := map[string]string{"pod-a": "node-a", "pod-b": "node-c"}
	return []gangPlacementCase{
		{
			name:       "pods in name order take the proposed nodes in their order",
			wrap:       func() interceptor.Funcs { return reversePlacementPodLists() },
			proposed:   []string{"node-c", "node-a"},
			wantDetail: "group=svc-a-engine-0 nodes=node-c,node-a placed",
			wantBound:  map[string]string{"pod-a": "node-c", "pod-b": "node-a"},
		},
		{
			name:  "the instance names its own group",
			group: placementGroup(2, "rack", func(g *scheduling.PodGroup) { g.Name = "svc-a-engine-1" }),
			pods: []*corev1.Pod{
				placementPod("pod-a", func(p *corev1.Pod) { p.Labels[query.LabelPodGroup] = "svc-a-engine-1" }),
				placementPod("pod-b", func(p *corev1.Pod) { p.Labels[query.LabelPodGroup] = "svc-a-engine-1" }),
			},
			instance: 1, proposed: []string{"node-a", "node-c"},
			wantDetail: "group=svc-a-engine-1 nodes=node-a,node-c placed", wantBound: podsOnNodesAAndC,
		},
		{
			name: "only pods in the namespace with the group label count",
			extra: []client.Object{
				placementPod("pod-other-namespace", func(p *corev1.Pod) { p.Namespace = "ns-b" }),
				placementPod("pod-other-group", func(p *corev1.Pod) { p.Labels[query.LabelPodGroup] = "other" }),
			},
			proposed: []string{"node-a", "node-c"}, wantDetail: placedOnNodesAAndC,
			wantBound: map[string]string{"pod-a": "node-a", "pod-b": "node-c", "pod-other-namespace": "", "pod-other-group": ""},
		},
		{
			name:  "a gang of no members places nothing",
			group: placementGroup(0, "rack"), pods: []*corev1.Pod{}, clusterNodes: []*corev1.Node{},
			wantDetail: "group=svc-a-engine-0 nodes= placed", wantBound: map[string]string{},
		},
		{
			name:  "no topology key allows different rack values",
			group: placementGroup(2, ""), proposed: []string{"node-a", "node-b"},
			wantDetail: "group=svc-a-engine-0 nodes=node-a,node-b placed",
			wantBound:  map[string]string{"pod-a": "node-a", "pod-b": "node-b"},
		},
		{
			name: "an empty topology key allows different rack values",
			group: placementGroup(2, "", func(g *scheduling.PodGroup) {
				g.Annotations = map[string]string{query.AnnotationTopologyKey: ""}
			}),
			proposed:   []string{"node-a", "node-b"},
			wantDetail: "group=svc-a-engine-0 nodes=node-a,node-b placed",
			wantBound:  map[string]string{"pod-a": "node-a", "pod-b": "node-b"},
		},
	}
}

func gangPlacementValueCases() []gangPlacementCase {
	placedOnNodesAAndC := "group=svc-a-engine-0 nodes=node-a,node-c placed"
	podsOnNodesAAndC := map[string]string{"pod-a": "node-a", "pod-b": "node-c"}
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name: "present empty domain values match each other",
			clusterNodes: []*corev1.Node{
				placementNode("node-a", "", withPlacementLabel("rack", "")),
				placementNode("node-c", "", withPlacementLabel("rack", "")),
			},
			proposed: []string{"node-a", "node-c"}, wantDetail: placedOnNodesAAndC, wantBound: podsOnNodesAAndC,
		},
		{
			name: "an empty domain value does not match a named domain",
			clusterNodes: []*corev1.Node{
				placementNode("node-a", "", withPlacementLabel("rack", "")),
				placementNode("node-c", "west"),
			},
			proposed: []string{"node-a", "node-c"},
			wantErr:  "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
		{
			name:  "the domain comes from the key the group names",
			group: placementGroup(2, "zone"),
			clusterNodes: []*corev1.Node{
				placementNode("node-a", "west", withPlacementLabel("zone", "west")),
				placementNode("node-c", "west", withPlacementLabel("zone", "east")),
			},
			proposed: []string{"node-a", "node-c"},
			wantErr:  "gang svc-a-engine-0 needs one domain under zone", wantBound: unbound,
		},
		{
			name:     "ended pods of either walk occupy no node",
			extra:    []client.Object{occupyingPlacementPod("pod-ended", "ns-b", "node-a", corev1.PodFailed)},
			peerPods: []*corev1.Pod{occupyingPlacementPod("peer-ended", "ns-a", "node-c", corev1.PodSucceeded)},
			proposed: []string{"node-a", "node-c"}, wantDetail: placedOnNodesAAndC,
			wantBound: map[string]string{"pod-a": "node-a", "pod-b": "node-c", "pod-ended": "node-a"},
		},
		{
			name:         "a tolerated taint lets the node take the pod",
			pods:         []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", toleratesPlacementTaint)},
			clusterNodes: []*corev1.Node{placementNode("node-a", "west"), placementNode("node-c", "west", taintPlacementNode)},
			proposed:     []string{"node-a", "node-c"}, wantDetail: placedOnNodesAAndC, wantBound: podsOnNodesAAndC,
		},
		{
			name: "required affinity that matches places the gang",
			pods: []*corev1.Pod{
				placementPod("pod-a", requiresPlacementDomain("west")),
				placementPod("pod-b", requiresPlacementDomain("west")),
			},
			proposed: []string{"node-a", "node-c"}, wantDetail: placedOnNodesAAndC, wantBound: podsOnNodesAAndC,
		},
	}
}

func gangPlacementCountCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name:     "fewer proposed nodes than pods and members",
			proposed: []string{"node-a"},
			wantErr:  "gang svc-a-engine-0 has 2 pods and needs 2 members for 1 proposed nodes", wantBound: unbound,
		},
		{
			name:     "more proposed nodes than pods and members",
			proposed: []string{"node-a", "node-c", "node-b"},
			wantErr:  "gang svc-a-engine-0 has 2 pods and needs 2 members for 3 proposed nodes", wantBound: unbound,
		},
		{
			name:  "proposed nodes equal the pods but not the members",
			group: placementGroup(3, "rack"), proposed: []string{"node-a", "node-c"},
			wantErr: "gang svc-a-engine-0 has 2 pods and needs 3 members for 2 proposed nodes", wantBound: unbound,
		},
		{
			name:      "proposed nodes equal the members but not the pods",
			pods:      []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b"), placementPod("pod-c")},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   "gang svc-a-engine-0 has 3 pods and needs 2 members for 2 proposed nodes",
			wantBound: unboundPlacementPods("pod-a", "pod-b", "pod-c"),
		},
		{
			name:      "a missing group is the read error itself",
			omitGroup: true, proposed: []string{"node-a", "node-c"},
			wantErr: `podgroups.scheduling.x-k8s.io "svc-a-engine-0" not found`, wantBound: unbound,
		},
		{
			name: "a refused member list is the read error itself",
			wrap: failPlacementPodListsAfter(0, errPlacementOwnList), proposed: []string{"node-a", "node-c"},
			wantErr: "own pod list refused", wantBound: unbound,
		},
		{
			name: "a refused occupied list of this walk is the read error itself",
			wrap: failPlacementPodListsAfter(1, errPlacementOwnList), proposed: []string{"node-a", "node-c"},
			wantErr: "own pod list refused", wantBound: unbound,
		},
		{
			name:    "a refused occupied list of the peer walk is the read error itself",
			peerErr: errPlacementPeerList, proposed: []string{"node-a", "node-c"},
			wantErr: "peer pod list refused", wantBound: unbound,
		},
		{
			name: "the occupied list of this walk is read before the peer list",
			wrap: failPlacementPodListsAfter(1, errPlacementOwnList), peerErr: errPlacementPeerList,
			proposed: []string{"node-a", "node-c"},
			wantErr:  "own pod list refused", wantBound: unbound,
		},
	}
}

func gangPlacementCannotMoveCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name:     "an empty proposed node name refuses the second pod",
			proposed: []string{"node-a", ""},
			wantErr:  `pod pod-b cannot take node ""`, wantBound: unbound,
		},
		{
			name:     "the same node twice refuses the second pod",
			proposed: []string{"node-a", "node-a"},
			wantErr:  `pod pod-b cannot take node "node-a"`, wantBound: unbound,
		},
		{
			name:      "a deleting pod in another namespace still occupies its node",
			extra:     []client.Object{occupyingPlacementPod("pod-leaving", "ns-b", "node-c", corev1.PodRunning, deletePlacementPod)},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   `pod pod-b cannot take node "node-c"`,
			wantBound: map[string]string{"pod-a": "", "pod-b": "", "pod-leaving": "node-c"},
		},
		{
			name:     "a pod of the peer walk occupies its node",
			peerPods: []*corev1.Pod{occupyingPlacementPod("peer-pod", "ns-b", "node-c", corev1.PodRunning)},
			proposed: []string{"node-a", "node-c"},
			wantErr:  `pod pod-b cannot take node "node-c"`, wantBound: unbound,
		},
		{
			name: "a pod that already has a node cannot move",
			pods: []*corev1.Pod{
				placementPod("pod-a"),
				placementPod("pod-b", func(p *corev1.Pod) { p.Spec.NodeName = "node-b" }),
			},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   `pod pod-b cannot take node "node-c"`,
			wantBound: map[string]string{"pod-a": "", "pod-b": "node-b"},
		},
		{
			name:     "a pod with a scheduling gate cannot move",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", gatePlacementPod)},
			proposed: []string{"node-a", "node-c"},
			wantErr:  `pod pod-b cannot take node "node-c"`, wantBound: unbound,
		},
		{
			name:     "a deleting member cannot move",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", deletePlacementPod)},
			proposed: []string{"node-a", "node-c"},
			wantErr:  `pod pod-b cannot take node "node-c"`, wantBound: unbound,
		},
		{
			name:     "a failed member cannot move",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", phasePlacementPod(corev1.PodFailed))},
			proposed: []string{"node-a", "node-c"},
			wantErr:  `pod pod-b cannot take node "node-c"`, wantBound: unbound,
		},
		{
			name:     "a succeeded member cannot move",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", phasePlacementPod(corev1.PodSucceeded))},
			proposed: []string{"node-a", "node-c"},
			wantErr:  `pod pod-b cannot take node "node-c"`, wantBound: unbound,
		},
	}
}

func gangPlacementNodeCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name:     "a pod that cannot move is refused before its node is read",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", gatePlacementPod)},
			proposed: []string{"node-a", "missing"},
			wantErr:  `pod pod-b cannot take node "missing"`, wantBound: unbound,
		},
		{
			name:     "a missing first node is refused before a later pod that cannot move",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", gatePlacementPod)},
			proposed: []string{"missing", "node-a"},
			wantErr:  `nodes "missing" not found`, wantBound: unbound,
		},
		{
			name:     "a missing second node is the read error itself",
			proposed: []string{"node-a", "missing"},
			wantErr:  `nodes "missing" not found`, wantBound: unbound,
		},
		{
			name:         "a cordoned node cannot take its pod",
			clusterNodes: []*corev1.Node{placementNode("node-a", "west"), placementNode("node-c", "west", cordonPlacementNode)},
			proposed:     []string{"node-a", "node-c"},
			wantErr:      "node node-c cannot take pod pod-b:  (cordoned=true, error=<nil>)", wantBound: unbound,
		},
		{
			name:         "a tainted node cannot take a pod that does not tolerate it",
			clusterNodes: []*corev1.Node{placementNode("node-a", "west"), placementNode("node-c", "west", taintPlacementNode)},
			proposed:     []string{"node-a", "node-c"},
			wantErr:      "node node-c cannot take pod pod-b: " + taintProblem + " (cordoned=false, error=<nil>)",
			wantBound:    unbound,
		},
		{
			name: "a cordoned tainted node names both reasons",
			clusterNodes: []*corev1.Node{
				placementNode("node-a", "west"),
				placementNode("node-c", "west", cordonPlacementNode, taintPlacementNode),
			},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   "node node-c cannot take pod pod-b: " + taintProblem + " (cordoned=true, error=<nil>)",
			wantBound: unbound,
		},
		{
			name: "a refused node list is named in the node refusal",
			wrap: failPlacementNodeLists(errPlacementNodeList), proposed: []string{"node-a", "node-c"},
			wantErr:   "node node-a cannot take pod pod-a:  (cordoned=false, error=replay: list nodes for pod pod-a: node list refused)",
			wantBound: unbound,
		},
	}
}

func gangPlacementDomainCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name:         "a cordoned node is refused before its domain is read",
			clusterNodes: []*corev1.Node{placementNode("node-a", "west"), placementNode("node-b", "east", cordonPlacementNode)},
			proposed:     []string{"node-a", "node-b"},
			wantErr:      "node node-b cannot take pod pod-b:  (cordoned=true, error=<nil>)", wantBound: unbound,
		},
		{
			name:         "a cordoned node is refused before required affinity is read",
			pods:         []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", withInvalidRequiredAffinity)},
			clusterNodes: []*corev1.Node{placementNode("node-a", "west"), placementNode("node-c", "west", cordonPlacementNode)},
			proposed:     []string{"node-a", "node-c"},
			wantErr:      "node node-c cannot take pod pod-b:  (cordoned=true, error=<nil>)", wantBound: unbound,
		},
		{
			name:     "nodes in different domains refuse the gang",
			proposed: []string{"node-a", "node-b"},
			wantErr:  "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
		{
			name:     "a first node with no domain label refuses the gang",
			proposed: []string{"node-d", "node-a"},
			wantErr:  "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
		{
			name:     "a second node with no domain label refuses the gang",
			proposed: []string{"node-a", "node-d"},
			wantErr:  "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
		{
			name:         "two nodes with no domain label refuse the gang",
			clusterNodes: []*corev1.Node{placementNode("node-a", ""), placementNode("node-c", "")},
			proposed:     []string{"node-a", "node-c"},
			wantErr:      "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
		{
			name:     "a domain mismatch is refused before required affinity is read",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", withInvalidRequiredAffinity)},
			proposed: []string{"node-a", "node-b"},
			wantErr:  "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
	}
}

func gangPlacementRefusalCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name: "only the first required affinity refusal is reported",
			pods: []*corev1.Pod{
				placementPod("pod-a", requiresPlacementDomain("east")),
				placementPod("pod-b", requiresPlacementDomain("east")),
			},
			proposed: []string{"node-a", "node-c"}, expectRefusal: true,
			wantDetail: "group=svc-a-engine-0 nodes=node-a,node-c refused=pod-a requires a different node than node-a",
			wantBound:  unbound,
		},
		{
			name: "a later pod that matches its node keeps the first refusal",
			pods: []*corev1.Pod{
				placementPod("pod-a", requiresPlacementDomain("east")),
				placementPod("pod-b", requiresPlacementDomain("west")),
			},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   "group=svc-a-engine-0 nodes=node-a,node-c: pod-a requires a different node than node-a",
			wantBound: unbound,
		},
		{
			name:     "an expected refusal from the second pod binds nothing",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", requiresPlacementDomain("east"))},
			proposed: []string{"node-a", "node-c"}, expectRefusal: true,
			wantDetail: "group=svc-a-engine-0 nodes=node-a,node-c refused=pod-b requires a different node than node-c",
			wantBound:  unbound,
		},
		{
			name:      "an unexpected required affinity refusal is an error and binds nothing",
			pods:      []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", requiresPlacementDomain("east"))},
			proposed:  []string{"node-a", "node-c"},
			wantErr:   "group=svc-a-engine-0 nodes=node-a,node-c: pod-b requires a different node than node-c",
			wantBound: unbound,
		},
		{
			name:     "an expected refusal that does not happen is an error and binds nothing",
			proposed: []string{"node-a", "node-c"}, expectRefusal: true,
			wantErr:   "gang svc-a-engine-0 accepts nodes [node-a node-c], expected its required node affinity to refuse them",
			wantBound: unbound,
		},
		{
			name:     "a missing node after a refusal is an error not a refusal",
			pods:     []*corev1.Pod{placementPod("pod-a", requiresPlacementDomain("east")), placementPod("pod-b")},
			proposed: []string{"node-a", "missing"}, expectRefusal: true,
			wantErr: `nodes "missing" not found`, wantBound: unbound,
		},
		{
			name:     "a repeated node after a refusal is an error not a refusal",
			pods:     []*corev1.Pod{placementPod("pod-a", requiresPlacementDomain("east")), placementPod("pod-b")},
			proposed: []string{"node-a", "node-a"}, expectRefusal: true,
			wantErr: `pod pod-b cannot take node "node-a"`, wantBound: unbound,
		},
		{
			name:     "a domain mismatch after a refusal is an error not a refusal",
			pods:     []*corev1.Pod{placementPod("pod-a", requiresPlacementDomain("east")), placementPod("pod-b")},
			proposed: []string{"node-a", "node-b"}, expectRefusal: true,
			wantErr: "gang svc-a-engine-0 needs one domain under rack", wantBound: unbound,
		},
	}
}

func gangPlacementAffinityBindCases() []gangPlacementCase {
	unbound := unboundPlacementPods("pod-a", "pod-b")
	return []gangPlacementCase{
		{
			name:     "invalid required affinity is the match error itself",
			pods:     []*corev1.Pod{placementPod("pod-a"), placementPod("pod-b", withInvalidRequiredAffinity)},
			proposed: []string{"node-a", "node-c"},
			wantErr:  invalidAffinityError, wantBound: unbound,
		},
		{
			name: "invalid required affinity after a refusal is an error not a refusal",
			pods: []*corev1.Pod{
				placementPod("pod-a", requiresPlacementDomain("east")),
				placementPod("pod-b", withInvalidRequiredAffinity),
			},
			proposed: []string{"node-a", "node-c"}, expectRefusal: true,
			wantErr: invalidAffinityError, wantBound: unbound,
		},
		{
			name: "a refused first bind stops the second bind",
			wrap: failPlacementBind("pod-a"), proposed: []string{"node-a", "node-c"},
			wantErr: "replay: update pod pod-a: pod update refused", wantBound: unbound,
		},
		{
			name: "a refused second bind keeps the first bind",
			wrap: failPlacementBind("pod-b"), proposed: []string{"node-a", "node-c"},
			wantErr:   "replay: update pod pod-b: pod update refused",
			wantBound: map[string]string{"pod-a": "node-a", "pod-b": ""},
		},
	}
}

// The stored node names show whether an earlier bind succeeded before a later bind failed.
func TestGangPlacementRules(t *testing.T) {
	cases := gangPlacementOrderCases()
	cases = append(cases, gangPlacementValueCases()...)
	cases = append(cases, gangPlacementCountCases()...)
	cases = append(cases, gangPlacementCannotMoveCases()...)
	cases = append(cases, gangPlacementNodeCases()...)
	cases = append(cases, gangPlacementDomainCases()...)
	cases = append(cases, gangPlacementRefusalCases()...)
	cases = append(cases, gangPlacementAffinityBindCases()...)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			d, stored := newGangPlacementDriver(t, testCase)
			instance := testCase.instance
			event := TimelineEvent{ID: placeGang, Args: EventArgs{
				Instance: &instance, Nodes: testCase.proposed, ExpectAffinityRefusal: testCase.expectRefusal,
			}}
			detail, err := applyGangPlacement(t.Context(), d, event)
			if detail != testCase.wantDetail {
				t.Errorf("detail = %q, want %q", detail, testCase.wantDetail)
			}
			if testCase.wantErr == "" && err != nil {
				t.Errorf("error = %v, want none", err)
			}
			if testCase.wantErr != "" && (err == nil || err.Error() != testCase.wantErr) {
				t.Errorf("error = %v, want %q", err, testCase.wantErr)
			}
			var pods corev1.PodList
			if err := stored.List(t.Context(), &pods); err != nil {
				t.Fatal(err)
			}
			bound := make(map[string]string, len(pods.Items))
			for i := range pods.Items {
				bound[pods.Items[i].Name] = pods.Items[i].Spec.NodeName
			}
			if !reflect.DeepEqual(bound, testCase.wantBound) {
				t.Errorf("pod nodes = %v, want %v", bound, testCase.wantBound)
			}
		})
	}
}

func gangPlacementWalk(component string, nodes []NodeSpec, timeline []Tick) *Scenario {
	return &Scenario{
		Initial: Initial{
			Spec: SpecState{
				Component: component, Replicas: 1, Workers: 1, TopologyKey: "rack",
				GangScheduling: true, Image: "example.com/runtime:v1",
			},
			Nodes: nodes,
		},
		Timeline: timeline,
	}
}

func TestGangPlacementUsesTheWalkNamespace(t *testing.T) {
	nodes := gangPlacementWalkNodes()
	walk := gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-c", "node-a")})
	trace, placementError := Run(t.Context(), walk, Options{Namespace: "ns-b"})
	if placementError != nil {
		t.Fatal(placementError)
	}
	if !strings.Contains(trace, "group=svc-a-engine-0 nodes=node-c,node-a placed") {
		t.Fatalf("expected both pods in ns-b to take their proposed nodes, got %s", trace)
	}
}

func gangPlacementWalkNodes() []NodeSpec {
	return []NodeSpec{
		{Name: "node-a", Labels: map[string]string{"rack": "west"}},
		{Name: "node-c", Labels: map[string]string{"rack": "west"}},
		{Name: "node-e", Labels: map[string]string{"rack": "west"}},
		{Name: "node-f", Labels: map[string]string{"rack": "west"}},
	}
}

func placeGangTick(tick int, nodes ...string) Tick {
	instance := int32(0)
	return Tick{Tick: tick, Events: []TimelineEvent{
		{ID: placeGang, Args: EventArgs{Instance: &instance, Nodes: nodes}},
	}}
}

type runGangPlacementsCase struct {
	name      string
	first     *Scenario
	second    *Scenario
	wantErr   string
	wantTicks []int
}

func runGangPlacementsRefusalCases() []runGangPlacementsCase {
	nodes := gangPlacementWalkNodes()
	otherNodes := gangPlacementWalkNodes()
	otherNodes[0].Labels = map[string]string{"rack": "east"}
	return []runGangPlacementsCase{
		{
			name:      "different numbers of ticks refuse both walks",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{{Tick: 1}, {Tick: 2}}),
			wantErr:   "the two placement walks need the same nodes and number of ticks",
			wantTicks: []int{},
		},
		{
			name:      "no nodes refuse both walks",
			first:     gangPlacementWalk("engine", nil, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("decoder", nil, []Tick{{Tick: 1}}),
			wantErr:   "the two placement walks need the same nodes and number of ticks",
			wantTicks: []int{},
		},
		{
			name:      "different nodes refuse both walks",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("decoder", otherNodes, []Tick{{Tick: 1}}),
			wantErr:   "the two placement walks need the same nodes and number of ticks",
			wantTicks: []int{},
		},
		{
			name:      "the first walk is built before the second",
			first:     gangPlacementWalk("first-role", nodes, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("second-role", nodes, []Tick{{Tick: 1}}),
			wantErr:   `replay: initial.spec.component "first-role" is not a component role`,
			wantTicks: []int{},
		},
		{
			name:      "a second walk that cannot be built is its own error",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("second-role", nodes, []Tick{{Tick: 1}}),
			wantErr:   `replay: initial.spec.component "second-role" is not a component role`,
			wantTicks: []int{},
		},
		{
			name:      "the same component twice refuses both walks",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}}),
			second:    gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}}),
			wantErr:   "the two placement walks need distinct components",
			wantTicks: []int{},
		},
	}
}

func runGangPlacementsWalkCases() []runGangPlacementsCase {
	nodes := gangPlacementWalkNodes()
	advance := func(duration string) Tick {
		return Tick{Tick: 1, Events: []TimelineEvent{{ID: "clock.advance", Args: EventArgs{Duration: duration}}}}
	}
	return []runGangPlacementsCase{
		{
			name:      "the first gang sees nodes the second took on the preceding tick",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}, {Tick: 2}, placeGangTick(3, "node-a", "node-c")}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-a", "node-c"), {Tick: 3}}),
			wantErr:   `engine tick 3: pod svc-a-engine-0-leader-0 cannot take node "node-a"`,
			wantTicks: []int{1, 1, 2, 2},
		},
		{
			name:      "two gangs on different nodes place in walk order",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-a", "node-c")}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-e", "node-f")}),
			wantTicks: []int{1, 1, 2, 2},
		},
		{
			name:      "a failed first tick stops the second walk at that tick",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-a", "node-a")}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-e", "node-f")}),
			wantErr:   `engine tick 2: pod svc-a-engine-0-worker-0 cannot take node "node-a"`,
			wantTicks: []int{1, 1},
		},
		{
			name:      "the second gang sees the nodes the first gang took",
			first:     gangPlacementWalk("engine", nodes, []Tick{{Tick: 1}, placeGangTick(2, "node-a", "node-c")}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{{Tick: 1}, placeGangTick(99, "node-a", "node-c")}),
			wantErr:   `decoder tick 2: pod svc-a-decoder-0-leader-0 cannot take node "node-a"`,
			wantTicks: []int{1, 1, 2},
		},
		{
			name:      "different times after a tick refuse the pair",
			first:     gangPlacementWalk("engine", nodes, []Tick{advance("5s")}),
			second:    gangPlacementWalk("decoder", nodes, []Tick{advance("6s")}),
			wantErr:   "the two placement walks report different times at tick 1",
			wantTicks: []int{1, 1},
		},
	}
}

func TestRunGangPlacementsRules(t *testing.T) {
	cases := append(runGangPlacementsRefusalCases(), runGangPlacementsWalkCases()...)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ticks := []int{}
			err := RunGangPlacements(t.Context(), testCase.first, testCase.second, func(view TickView) {
				ticks = append(ticks, view.Tick)
			})
			if testCase.wantErr == "" && err != nil {
				t.Errorf("error = %v, want none", err)
			}
			if testCase.wantErr != "" && (err == nil || err.Error() != testCase.wantErr) {
				t.Errorf("error = %v, want %q", err, testCase.wantErr)
			}
			if !reflect.DeepEqual(ticks, testCase.wantTicks) {
				t.Errorf("observed ticks = %v, want %v", ticks, testCase.wantTicks)
			}
		})
	}
}

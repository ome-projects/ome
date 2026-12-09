package replay

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// standingTaintScenario seeds one node carrying a NoSchedule taint the
// pods of the run do not tolerate.
const standingTaintScenario = `
scenario: standing-taint
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
  nodes:
    - {name: node-0, taints: [{key: example.com/standing, effect: NoSchedule}]}
timeline:
  - tick: 1
`

func standingTaintPod(d *driver, name string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: d.opts.Namespace, Name: name,
		Labels: map[string]string{query.LabelInstanceIdx: "0"},
	}}
}

// createAndReadScheduled creates a pod and reads back its scheduling
// report, so each case states its pod and its want in two lines.
func createAndReadScheduled(t *testing.T, ctx context.Context, d *driver, pod *corev1.Pod) *corev1.PodCondition {
	t.Helper()
	if err := d.cli.Create(ctx, pod); err != nil {
		t.Fatalf("create: %v", err)
	}
	return podScheduledOf(t, ctx, d, pod.Name)
}

func podScheduledOf(t *testing.T, ctx context.Context, d *driver, name string) *corev1.PodCondition {
	t.Helper()
	stored := &corev1.Pod{}
	if err := d.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, stored); err != nil {
		t.Fatalf("read pod %s: %v", name, err)
	}
	for i := range stored.Status.Conditions {
		if stored.Status.Conditions[i].Type == corev1.PodScheduled {
			return &stored.Status.Conditions[i]
		}
	}
	return nil
}

// Only a new pod that cannot tolerate the taints needs a scheduler refusal.
func TestStandingTaintMarksACreateUnschedulable(t *testing.T) {
	ctx := context.Background()
	scenario, err := Parse([]byte(standingTaintScenario), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatalf("newDriver: %v", err)
	}
	node := &corev1.Node{}
	if err := d.cli.Get(ctx, client.ObjectKey{Name: "node-0"}, node); err != nil {
		t.Fatalf("the seeded node is in the cluster: %v", err)
	}
	if len(node.Spec.Taints) != 1 || node.Spec.Taints[0].Key != "example.com/standing" || node.Spec.Taints[0].Effect != corev1.TaintEffectNoSchedule {
		t.Fatalf("seeded taints: %+v", node.Spec.Taints)
	}
	if cond := createAndReadScheduled(t, ctx, d, standingTaintPod(d, "first")); cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != corev1.PodReasonUnschedulable {
		t.Fatalf("a create no node takes is marked Unschedulable, got %+v", cond)
	}
	if trace := d.trace.String(); !strings.Contains(trace, "marked-unschedulable name=first") || !strings.Contains(trace, "example.com/standing:NoSchedule") {
		t.Errorf("the trace must name the refused pod and its blocking taint: %s", trace)
	}
	tolerating := standingTaintPod(d, "tolerating")
	tolerating.Spec.Tolerations = []corev1.Toleration{{Key: "example.com/standing", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}
	if cond := createAndReadScheduled(t, ctx, d, tolerating); cond != nil {
		t.Fatalf("a create that tolerates the taint is left alone, got %+v", cond)
	}
	near := []struct {
		name string
		tol  corev1.Toleration
	}{
		{"other-key", corev1.Toleration{Key: "example.com/other", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
		{"other-effect", corev1.Toleration{Key: "example.com/standing", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}},
		{"other-value", corev1.Toleration{Key: "example.com/standing", Operator: corev1.TolerationOpEqual, Value: "other", Effect: corev1.TaintEffectNoSchedule}},
	}
	for _, tc := range near {
		pod := standingTaintPod(d, tc.name)
		pod.Spec.Tolerations = []corev1.Toleration{tc.tol}
		if cond := createAndReadScheduled(t, ctx, d, pod); cond == nil || cond.Reason != corev1.PodReasonUnschedulable {
			t.Fatalf("a toleration that misses the taint leaves %s marked, got %+v", tc.name, cond)
		}
	}
	if err := d.staging(func() error { return d.cli.Create(ctx, standingTaintPod(d, "staged")) }); err != nil {
		t.Fatalf("create: %v", err)
	}
	if cond := podScheduledOf(t, ctx, d, "staged"); cond != nil {
		t.Fatalf("a staged write never meets the scheduler, got %+v", cond)
	}
	bound := standingTaintPod(d, "bound")
	bound.Spec.NodeName = "node-0"
	if cond := createAndReadScheduled(t, ctx, d, bound); cond != nil {
		t.Fatalf("a pod already placed is left alone, got %+v", cond)
	}
	plain := mustDriver(t, minimalScenario)
	if cond := createAndReadScheduled(t, ctx, plain, standingTaintPod(plain, "plain")); cond != nil {
		t.Fatalf("with no node seeded nothing is marked, got %+v", cond)
	}
	soft := mustDriver(t, `
scenario: soft-taint
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
  nodes:
    - {name: node-0, taints: [{key: example.com/standing, effect: PreferNoSchedule}]}
timeline:
  - tick: 1
`)
	if cond := createAndReadScheduled(t, ctx, soft, standingTaintPod(soft, "soft")); cond != nil {
		t.Fatalf("a soft taint asks for nothing, got %+v", cond)
	}
}

func TestStandingTaintChecksPlacementReports(t *testing.T) {
	ctx := context.Background()
	ref := PodRef{Index: 0}
	for _, event := range []string{"pod.scheduled", "pod.ready", "pod.containersReady", "endpoint.rotationIn"} {
		t.Run(event, func(t *testing.T) {
			d := mustDriver(t, standingTaintScenario)
			pod := standingTaintPod(d, d.podName(ref))
			createAndReadScheduled(t, ctx, d, pod)
			ev := TimelineEvent{ID: event, Args: EventArgs{Pod: &ref}}
			if err := d.apply(ctx, ev); err == nil || !strings.Contains(err.Error(), "example.com/standing") {
				t.Fatalf("%s must report the taint that blocks %s, got %v", event, pod.Name, err)
			}
		})
	}
}

func TestStandingTaintChangesWhenANodeOpens(t *testing.T) {
	ctx := context.Background()
	d := mustDriver(t, standingTaintScenario)
	ref := PodRef{Index: 0}
	pod := standingTaintPod(d, d.podName(ref))
	createAndReadScheduled(t, ctx, d, pod)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "open-node"}}
	if err := d.cli.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	if cond := createAndReadScheduled(t, ctx, d, standingTaintPod(d, "another-pod")); cond != nil {
		t.Errorf("one node can accept another pod, got %+v", cond)
	}
	ev := TimelineEvent{ID: "pod.scheduled", Args: EventArgs{Pod: &ref, Message: "node-0"}}
	if err := d.apply(ctx, ev); err == nil {
		t.Fatal("the open node cannot authorize placement on the tainted node")
	}
	ev.Args.Message = node.Name
	if err := d.apply(ctx, ev); err != nil {
		t.Fatal(err)
	}
	cond := podScheduledOf(t, ctx, d, pod.Name)
	if cond == nil || cond.Status != corev1.ConditionTrue || cond.Reason != "" || cond.Message != "" {
		t.Errorf("a successful placement must clear the refusal, got %+v", cond)
	}
}

func TestStandingTaintWaitsForAdmissionAndMatchesTheOperator(t *testing.T) {
	ctx := context.Background()
	scenario := strings.Replace(standingTaintScenario, "effect: NoSchedule", "value: \"4\", effect: NoSchedule", 1)
	d := mustDriver(t, scenario)
	gated := standingTaintPod(d, "awaiting-admission")
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
	if cond := createAndReadScheduled(t, ctx, d, gated); cond != nil && cond.Reason == corev1.PodReasonUnschedulable {
		t.Error("the scheduler reported a taint before the pod passed admission")
	}
	pod := standingTaintPod(d, "comparison")
	pod.Spec.Tolerations = []corev1.Toleration{{Key: "example.com/standing", Operator: corev1.TolerationOpGt, Value: "4"}}
	if cond := createAndReadScheduled(t, ctx, d, pod); cond == nil || cond.Reason != corev1.PodReasonUnschedulable {
		t.Errorf("a greater-than toleration cannot match two equal values, got %+v", cond)
	}
}

// Invalid node names and taints fail the run before the first tick.
func TestStandingTaintNeedsANamedNodeAndATaint(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nodes string
		want  string
	}{
		{"no name", `- {taints: [{key: example.com/standing, effect: NoSchedule}]}`, "name"},
		{"two under one name", `- {name: node-0}
    - {name: node-0}`, "twice"},
		{"no key", `- {name: node-0, taints: [{effect: NoSchedule}]}`, "key"},
		{"no effect", `- {name: node-0, taints: [{key: example.com/standing}]}`, "effect"},
		{"unknown effect", `- {name: node-0, taints: [{key: example.com/standing, effect: Unknown}]}`, "effect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := `
scenario: bad-nodes
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
  nodes:
    ` + tc.nodes + `
timeline:
  - tick: 1
`
			scenario, err := Parse([]byte(text), Vocabulary{})
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			_, err = newDriver(context.Background(), scenario, Options{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("a bad node seat must fail naming %q, got %v", tc.want, err)
			}
		})
	}
}

// Node validation must finish before the first create, even if the last node is invalid.
func TestSeedNodes(t *testing.T) {
	first := NodeSpec{Name: "first", Labels: map[string]string{"pool": "training"}, Taints: []corev1.Taint{
		{Key: "a", Value: "one", Effect: corev1.TaintEffectNoSchedule},
		{Key: "b", Effect: corev1.TaintEffectNoExecute},
		{Key: "c", Effect: corev1.TaintEffectPreferNoSchedule},
	}}
	second := NodeSpec{Name: "second", Labels: map[string]string{}, Taints: []corev1.Taint{}}
	badKey := NodeSpec{Name: "second", Taints: []corev1.Taint{first.Taints[0], {Effect: "unknown"}}}
	badEffect := NodeSpec{Name: "second", Taints: []corev1.Taint{first.Taints[0], {Key: "b", Effect: "unknown"}}}
	missingEffect := NodeSpec{Name: "second", Taints: []corev1.Taint{{Key: "b"}}}
	duplicate := NodeSpec{Name: "first", Taints: badKey.Taints}
	for _, test := range []struct {
		name        string
		specs       []NodeSpec
		seeded      bool
		refuse      string
		wantError   string
		wantCreates []string
		wantSeeded  bool
	}{
		{name: "no nodes"},
		{name: "empty input preserves seeded nodes", specs: []NodeSpec{}, seeded: true, wantSeeded: true},
		{name: "copies nodes in order with all three effects", specs: []NodeSpec{first, second, {Name: "third"}}, wantCreates: []string{"first", "second", "third"}, wantSeeded: true},
		{name: "a name is required before taints", specs: []NodeSpec{first, {Taints: badKey.Taints}}, wantError: "replay: initial.nodes[1] has no name"},
		{name: "a duplicate name precedes its invalid taint", specs: []NodeSpec{first, second, duplicate}, wantError: "replay: initial.nodes names node first twice"},
		{name: "a missing key precedes the effect and later nodes", specs: []NodeSpec{first, badKey, duplicate}, wantError: "replay: initial.nodes[second].taints[1] has no key"},
		{name: "an empty effect names the taint", specs: []NodeSpec{missingEffect}, wantError: `replay: initial.nodes[second].taints[0] has invalid effect ""`},
		{name: "an unknown effect names the taint", specs: []NodeSpec{first, badEffect}, wantError: `replay: initial.nodes[second].taints[1] has invalid effect "unknown"`},
		{name: "the first create fails", specs: []NodeSpec{first, second}, refuse: "first", wantError: "replay: seed node first: create refused", wantCreates: []string{"first"}},
		{name: "a later create stops the batch", specs: []NodeSpec{first, second, {Name: "third"}}, refuse: "second", wantError: "replay: seed node second: create refused", wantCreates: []string{"first", "second"}},
		{name: "an error preserves a seeded cluster", seeded: true, specs: []NodeSpec{second}, refuse: "second", wantError: "replay: seed node second: create refused", wantCreates: []string{"second"}, wantSeeded: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := &driver{nodesSeeded: test.seeded}
			refusal := errors.New("create refused")
			var creates []string
			d.cli = fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, store client.WithWatch, object client.Object, options ...client.CreateOption) error {
					require.True(t, d.quiet, "staged creates suppress trace entries")
					require.Equal(t, test.seeded, d.nodesSeeded, "enable checks after the last create")
					requireSeededNodeCopy(t, test.specs[len(creates)], object.(*corev1.Node))
					creates = append(creates, object.GetName())
					if object.GetName() == test.refuse {
						return refusal
					}
					return store.Create(ctx, object, options...)
				},
			}).Build()
			err := d.seedNodes(t.Context(), test.specs)
			requirePlacementError(t, test.wantError, err)
			wantStored := test.wantCreates
			if test.refuse != "" {
				require.ErrorIs(t, err, refusal)
				wantStored = wantStored[:len(wantStored)-1]
			}
			require.Equal(t, test.wantCreates, creates)
			require.Equal(t, test.wantSeeded, d.nodesSeeded)
			require.False(t, d.quiet)
			var nodes corev1.NodeList
			require.NoError(t, d.cli.List(t.Context(), &nodes))
			var stored []string
			for _, node := range nodes.Items {
				stored = append(stored, node.Name)
			}
			require.ElementsMatch(t, wantStored, stored)
		})
	}
}

// The client can edit a node's labels and taints without changing the starting specification.
func requireSeededNodeCopy(t *testing.T, spec NodeSpec, node *corev1.Node) {
	t.Helper()
	want := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Labels: spec.Labels}, Spec: corev1.NodeSpec{Taints: spec.Taints}}
	require.Equal(t, want, node)
	original := want.DeepCopy()
	if node.Labels != nil {
		node.Labels["test"] = "changed"
	}
	if len(node.Spec.Taints) > 0 {
		node.Spec.Taints[0].Key = "changed"
	}
	require.Equal(t, original, want)
	*node = *original
}

// A placement refusal includes the full reason that the replay reports to its caller.
func requirePlacementError(t *testing.T, want string, err error) {
	t.Helper()
	if want == "" {
		require.NoError(t, err)
		return
	}
	require.EqualError(t, err, want)
}

// Placement checks read the referenced pod and can encounter nodes in any order.
type placementTestClient struct {
	client.Client
	nodes     []corev1.Node
	listError error
	reads     []string
}

// Get records the namespace and name of each pod the event checks.
func (c *placementTestClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	c.reads = append(c.reads, "get "+key.String())
	return c.Client.Get(ctx, key, object, options...)
}

// List records when the driver checks the nodes, including reads that fail.
func (c *placementTestClient) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	c.reads = append(c.reads, "list nodes")
	list.(*corev1.NodeList).Items = c.nodes
	return c.listError
}

// Each node can have several taints in the order the scheduler checks them.
func nodeWithTaints(name string, taints ...corev1.Taint) corev1.Node {
	return corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.NodeSpec{Taints: taints}}
}

const poolRefusal = "0/1 nodes are available because the pod does not tolerate pool=batch:NoSchedule. Use a node without those taints or add matching tolerations"

// Only a pod awaiting scheduling can receive a new scheduler condition.
func TestMarkUnschedulable(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "candidate"}, Status: corev1.PodStatus{
		Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
	}}
	bound := pod.DeepCopy()
	bound.Spec.NodeName = "first"
	gated := pod.DeepCopy()
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "admission"}}
	scheduled := pod.DeepCopy()
	scheduled.Status.Conditions = append(scheduled.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Message: "earlier refusal"})
	assigned := scheduled.DeepCopy()
	assigned.Status.Conditions[1].Status = corev1.ConditionTrue
	blocked := nodeWithTaints("first", corev1.Taint{Key: "pool", Value: "batch", Effect: corev1.TaintEffectNoSchedule})
	listError := errors.New("node list refused")
	transitionTime := metav1.NewTime(time.Unix(37, 0).UTC())
	for _, test := range []struct {
		name       string
		object     client.Object
		quiet      bool
		unseeded   bool
		nodes      []corev1.Node
		listError  error
		wantReads  int
		wantReason string
		wantError  string
	}{
		{name: "a node skips scheduling", object: &blocked},
		{name: "a staged pod skips scheduling", object: pod, quiet: true},
		{name: "a cluster without a starting node list skips scheduling", object: pod, unseeded: true},
		{name: "a bound pod skips scheduling", object: bound},
		{name: "one gate waits for admission", object: gated},
		{name: "an existing scheduler condition stays intact", object: scheduled},
		{name: "a successful scheduler condition stays intact", object: assigned},
		{name: "a node list error leaves the pod alone", object: pod, listError: listError, wantReads: 1, wantError: "replay: list nodes for pod candidate: node list refused"},
		{name: "an eligible node leaves the pod alone", object: pod, nodes: []corev1.Node{blocked, nodeWithTaints("open")}, wantReads: 1},
		{name: "a taint appends a timed refusal", object: pod, nodes: []corev1.Node{blocked}, wantReads: 1, wantReason: poolRefusal},
		{name: "a seeded cluster lost its nodes", object: pod, wantReads: 1, wantReason: "the cluster has no nodes"},
	} {
		t.Run(test.name, func(t *testing.T) {
			list := &placementTestClient{nodes: test.nodes, listError: test.listError}
			d := &driver{cli: list, quiet: test.quiet, nodesSeeded: !test.unseeded, clock: clocktesting.NewFakeClock(transitionTime.Time)}
			object := test.object.DeepCopyObject().(client.Object)
			reason, err := d.markUnschedulable(t.Context(), object)
			requirePlacementError(t, test.wantError, err)
			if test.listError != nil {
				require.ErrorIs(t, err, test.listError)
			}
			require.Len(t, list.reads, test.wantReads)
			require.Equal(t, test.wantReason, reason)
			want := test.object.DeepCopyObject()
			if test.wantReason != "" {
				status := &want.(*corev1.Pod).Status
				status.Phase = corev1.PodPending
				status.Conditions = append(status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
					Reason: corev1.PodReasonUnschedulable, Message: test.wantReason, LastTransitionTime: transitionTime})
			}
			require.Equal(t, want, object)
		})
	}
}

// A requested node must accept the pod, while a placement without a target can use any eligible node.
func TestNodePlacementProblem(t *testing.T) {
	pool := corev1.Taint{Key: "pool", Value: "batch", Effect: corev1.TaintEffectNoSchedule}
	evict := corev1.Taint{Key: "drain", Effect: corev1.TaintEffectNoExecute}
	soft := corev1.Taint{Key: "prefer", Effect: corev1.TaintEffectPreferNoSchedule}
	toleratePool := corev1.Toleration{Key: "pool", Value: "batch", Operator: corev1.TolerationOpEqual, Effect: corev1.TaintEffectNoSchedule}
	first, second, open := nodeWithTaints("first", pool), nodeWithTaints("second", evict), nodeWithTaints("open", soft)
	cordoned := nodeWithTaints("cordoned")
	cordoned.Spec.Unschedulable = true
	numeric := nodeWithTaints("numeric", corev1.Taint{Key: "size", Value: "5", Effect: corev1.TaintEffectNoSchedule})
	greater := corev1.Toleration{Key: "size", Value: "4", Operator: corev1.TolerationOpGt}
	const numericRefusal = "0/1 nodes are available because the pod does not tolerate size=5:NoSchedule. Use a node without those taints or add matching tolerations"
	const evictRefusal = "0/1 nodes are available because the pod does not tolerate drain:NoExecute. Use a node without those taints or add matching tolerations"
	const sharedRefusal = "0/3 nodes are available because the pod does not tolerate drain:NoExecute, pool=batch:NoSchedule. Use a node without those taints or add matching tolerations"
	listError := errors.New("node list refused")
	for _, test := range []struct {
		name        string
		target      string
		nodes       []corev1.Node
		tolerations []corev1.Toleration
		listError   error
		wantReason  string
		wantError   string
	}{
		{name: "a failed list reports the pod", listError: listError, wantError: "replay: list nodes for pod candidate: node list refused"},
		{name: "the cluster is empty", wantReason: "the cluster has no nodes"},
		{name: "a target in an empty cluster is absent", target: "absent", wantReason: "node absent is absent"},
		{name: "other nodes cannot replace an absent target", target: "absent", nodes: []corev1.Node{open, first}, wantReason: "node absent is absent"},
		{name: "a target ignores an eligible alternative", target: "first", nodes: []corev1.Node{open, first}, wantReason: poolRefusal},
		{name: "a soft taint permits the requested node", target: "open", nodes: []corev1.Node{first, open}},
		{name: "a cordon alone passes the taint check", target: "cordoned", nodes: []corev1.Node{cordoned}},
		{name: "a numeric comparison cannot tolerate a hard taint", nodes: []corev1.Node{numeric}, tolerations: []corev1.Toleration{greater}, wantReason: numericRefusal},
		{name: "a later node permits an untargeted placement", nodes: []corev1.Node{first, open}},
		{name: "a matching toleration permits a hard taint", nodes: []corev1.Node{first}, tolerations: []corev1.Toleration{toleratePool}},
		{name: "only the first blocking taint is reported", nodes: []corev1.Node{nodeWithTaints("both", soft, pool, evict)}, wantReason: poolRefusal},
		{name: "a tolerated taint leaves the next taint to check", nodes: []corev1.Node{nodeWithTaints("both", pool, evict)}, tolerations: []corev1.Toleration{toleratePool}, wantReason: evictRefusal},
		{name: "count nodes and list distinct reasons in order", nodes: []corev1.Node{first, second, nodeWithTaints("third", pool)}, wantReason: sharedRefusal},
	} {
		t.Run(test.name, func(t *testing.T) {
			list := &placementTestClient{nodes: test.nodes, listError: test.listError}
			d := &driver{cli: list}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "candidate"}, Spec: corev1.PodSpec{Tolerations: test.tolerations}}
			reason, err := d.nodePlacementProblem(t.Context(), pod, test.target)
			requirePlacementError(t, test.wantError, err)
			if test.listError != nil {
				require.ErrorIs(t, err, test.listError)
			}
			require.Equal(t, test.wantReason, reason)
			require.Equal(t, []string{"list nodes"}, list.reads)
		})
	}
}

// The pod index selects the tainted node only for a scheduling event.
func TestServingReportCanUseAnotherNode(t *testing.T) {
	scenario, parseError := Parse([]byte(standingTaintScenario), Vocabulary{})
	require.NoError(t, parseError)
	scenario.Initial.Nodes = append(scenario.Initial.Nodes, NodeSpec{Name: "open"})
	scenario.Timeline = append(scenario.Timeline, Tick{Tick: 2, Events: []TimelineEvent{
		{ID: "pod.servingOn", Args: EventArgs{Pod: &PodRef{Index: 0}}},
	}})

	trace, replayError := Run(t.Context(), scenario, Options{})
	require.NoError(t, replayError)
	require.Contains(t, trace, "apply pod.servingOn")
}

// Placement reports check the named pod before accepting a new assignment or an event that implies one.
func TestCheckPlacementEvent(t *testing.T) {
	podReference := &PodRef{Index: 2, Runner: "worker", Ordinal: 1}
	const podName = "model-engine-2-worker-1"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: podName}}
	gated := pod.DeepCopy()
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "admission"}}
	bound := gated.DeepCopy()
	bound.Spec.NodeName = "node-2"
	ungated := bound.DeepCopy()
	ungated.Spec.SchedulingGates = nil
	otherNamespace := pod.DeepCopy()
	otherNamespace.Namespace = "team-b"
	blocked := nodeWithTaints("node-2", corev1.Taint{Key: "pool", Value: "batch", Effect: corev1.TaintEffectNoSchedule})
	open := nodeWithTaints("open")
	const denied = ": pod " + podName + " cannot be placed: " + poolRefusal
	const cannotMove = ": pod " + podName + " cannot take a new placement"
	const missingPod = `replay: get pod model-engine-2-worker-1: pods "model-engine-2-worker-1" not found`
	const getPod = "get team-a/" + podName
	lookup, placement := []string{getPod}, []string{getPod, "list nodes"}
	listError := errors.New("node list refused")
	for _, test := range []struct {
		name         string
		event        string
		message      string
		variant      string
		podReference *PodRef
		pod          *corev1.Pod
		unseeded     bool
		nodes        []corev1.Node
		listError    error
		wantReads    []string
		notFound     bool
		wantError    string
	}{
		{name: "without starting nodes the pod is not read", event: "pod.scheduled", podReference: podReference, unseeded: true},
		{name: "no pod reference", event: "pod.scheduled"},
		{name: "an unrelated event skips the pod read", event: "pod.deleted", podReference: podReference},
		{name: "a missing pod fails before listing nodes", event: "pod.ready", podReference: podReference, wantReads: lookup, wantError: missingPod, notFound: true},
		{name: "the same name in another namespace leaves the pod missing", event: "pod.scheduled", podReference: podReference, pod: otherNamespace, wantReads: lookup, wantError: missingPod, notFound: true},
		{name: "the bound pod can report readiness despite its gate", event: "pod.ready", message: "open", podReference: podReference, pod: bound, wantReads: lookup},
		{name: "the current assignment remains valid despite its gate", event: "pod.scheduled", podReference: podReference, pod: bound, wantReads: lookup},
		{name: "a bound pod cannot change nodes", event: "pod.scheduled", variant: "target", message: "open", podReference: podReference, pod: ungated, wantReads: lookup, wantError: "replay: pod.scheduled[target]" + cannotMove},
		{name: "an unbound gated pod cannot report readiness", event: "pod.ready", podReference: podReference, pod: gated, wantReads: lookup, wantError: "replay: pod.ready" + cannotMove},
		{name: "a list error reaches the event caller", event: "pod.ready", podReference: podReference, pod: pod, listError: listError, wantReads: placement, wantError: "replay: list nodes for pod model-engine-2-worker-1: node list refused"},
		{name: "scheduling uses the node for the pod index", event: "pod.scheduled", podReference: podReference, pod: pod, nodes: []corev1.Node{open, blocked}, wantReads: placement, wantError: "replay: pod.scheduled" + denied},
		{name: "scheduling uses the explicit node", event: "pod.scheduled", message: "open", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked, open}, wantReads: placement},
		{name: "scheduling refuses a missing target", event: "pod.scheduled", variant: "target", message: "other", podReference: podReference, pod: pod, nodes: []corev1.Node{open}, wantReads: placement, wantError: "replay: pod.scheduled[target]: pod " + podName + " cannot be placed: node other is absent"},
		{name: "readiness can use any eligible node", event: "pod.ready", message: "node-2", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked, open}, wantReads: placement},
		{name: "readiness needs placement", event: "pod.ready", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked}, wantReads: placement, wantError: "replay: pod.ready" + denied},
		{name: "ready containers need placement", event: "pod.containersReady", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked}, wantReads: placement, wantError: "replay: pod.containersReady" + denied},
		{name: "serving needs placement", event: "pod.servingOn", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked}, wantReads: placement, wantError: "replay: pod.servingOn" + denied},
		{name: "a container restart needs placement", event: "pod.containerRestart", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked}, wantReads: placement, wantError: "replay: pod.containerRestart" + denied},
		{name: "a routed endpoint needs placement", event: "endpoint.rotationIn", podReference: podReference, pod: pod, nodes: []corev1.Node{blocked}, wantReads: placement, wantError: "replay: endpoint.rotationIn" + denied},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := fake.NewClientBuilder()
			if test.pod != nil {
				store = store.WithObjects(test.pod.DeepCopy())
			}
			list := &placementTestClient{Client: store.Build(), nodes: test.nodes, listError: test.listError}
			d := &driver{cli: list, nodesSeeded: !test.unseeded, opts: Options{OwnerName: "model", Namespace: "team-a", Component: "engine"}}
			event := TimelineEvent{ID: test.event, Variant: test.variant, Args: EventArgs{Pod: test.podReference, Message: test.message}}
			err := d.checkPlacementEvent(t.Context(), event)
			requirePlacementError(t, test.wantError, err)
			require.Equal(t, test.notFound, apierrors.IsNotFound(err))
			if test.listError != nil {
				require.ErrorIs(t, err, test.listError)
			}
			require.Equal(t, test.wantReads, list.reads)
		})
	}
}

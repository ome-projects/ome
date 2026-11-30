package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

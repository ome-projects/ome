package replay

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const podsOnTwoNodes = `
scenario: pods-on-two-nodes
arrows: [T-empty-create]
initial:
  spec: {replicas: 3, image: registry.example.com/runtime:v1}
  pods:
    - {index: 0, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 1, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 2, node: worker-b, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`

func stageRecovery(t *testing.T, d *driver, line string) error {
	t.Helper()
	scenario, err := Parse([]byte(minimalScenario+"    events:\n      - "+line+"\n"), Vocabulary{Events: map[string][]string{}})
	if err != nil {
		return err
	}
	return d.apply(t.Context(), scenario.Timeline[0].Events[0])
}

func TestNodeRecoveredPublishesTheKubeletReport(t *testing.T) {
	for _, loss := range []string{"UnreachableTaint", "NodeNotReady"} {
		t.Run(loss, func(t *testing.T) {
			d := mustDriver(t, podsOnTwoNodes)
			ctx := t.Context()
			other := corev1.Taint{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoExecute}
			added := metav1.NewTime(d.clock.Now())
			prefer := corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectPreferNoSchedule, TimeAdded: &added}
			outageKey := corev1.TaintNodeUnreachable
			if loss == "NodeNotReady" {
				outageKey = corev1.TaintNodeNotReady
			}
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "worker-a", UID: "worker-a-uid", Labels: map[string]string{"pool": "workers"}},
				Spec: corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{other, prefer,
					{Key: outageKey, Effect: corev1.TaintEffectNoSchedule},
					{Key: outageKey, Effect: corev1.TaintEffectNoExecute},
				}},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				}},
			}
			require.NoError(t, d.cli.Create(ctx, node))
			for _, index := range []int32{0, 1, 2} {
				require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: loss, Args: EventArgs{Pod: &PodRef{Index: index}}}))
			}
			require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.terminating", Args: EventArgs{Pod: &PodRef{Index: 1}}}))
			require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.stuckTerminating", Args: EventArgs{Pod: &PodRef{Index: 1}}}))

			before := &corev1.PodList{}
			endpoints := &discoveryv1.EndpointSliceList{}
			require.NoError(t, d.cli.List(ctx, before))
			require.NoError(t, d.cli.List(ctx, endpoints))
			d.clock.Step(time.Minute)
			now := metav1.NewTime(d.clock.Now())
			require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))

			want := node.DeepCopy()
			want.Spec.Taints = []corev1.Taint{other, prefer}
			want.Status.Conditions[1] = corev1.NodeCondition{
				Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
				Message: "kubelet is posting ready status", LastTransitionTime: now, LastHeartbeatTime: now,
			}
			got := &corev1.Node{}
			require.NoError(t, d.cli.Get(ctx, client.ObjectKeyFromObject(node), got))
			want.ResourceVersion = got.ResourceVersion
			require.Truef(t, apiequality.Semantic.DeepEqual(want, got), "want %+v, got %+v", want, got)
			after := &corev1.PodList{}
			afterEndpoints := &discoveryv1.EndpointSliceList{}
			require.NoError(t, d.cli.List(ctx, after))
			require.NoError(t, d.cli.List(ctx, afterEndpoints))
			require.Equal(t, before.Items, after.Items)
			require.Equal(t, endpoints.Items, afterEndpoints.Items)

			for _, pod := range after.Items {
				due, err := d.earliestNodeEvidence(ctx, []*corev1.Pod{&pod}, time.Minute)
				require.NoError(t, err)
				if pod.Spec.NodeName == "worker-a" {
					require.True(t, due.IsZero())
				} else {
					require.True(t, due.Equal(now.Time))
				}
			}
		})
	}
}

type interruptedNodeUpdate struct{ client.Client }

func (interruptedNodeUpdate) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return errors.New("node spec update interrupted")
}

func TestNodeRecoveredClearsALingeringTaintWithoutRedatingReady(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	ctx := t.Context()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeReady, Status: corev1.ConditionUnknown,
		}}},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute}}},
	}
	require.NoError(t, d.cli.Create(ctx, node))
	d.clock.Step(time.Minute)
	backend := d.cli
	d.cli = interruptedNodeUpdate{backend}
	require.ErrorContains(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"), "node spec update interrupted")
	report := &corev1.Node{}
	require.NoError(t, backend.Get(ctx, client.ObjectKeyFromObject(node), report))
	require.Equal(t, corev1.ConditionTrue, report.Status.Conditions[0].Status)
	require.True(t, report.Status.Conditions[0].LastTransitionTime.Time.Equal(d.clock.Now()))
	require.Equal(t, node.Spec.Taints, report.Spec.Taints)
	d.cli = backend
	d.clock.Step(time.Minute)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	got := &corev1.Node{}
	require.NoError(t, d.cli.Get(ctx, client.ObjectKeyFromObject(node), got))
	require.Empty(t, got.Spec.Taints)
	require.Equal(t, report.Status, got.Status)
}

func TestNodeRecoveredRequiresAnExistingOutage(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	ref := EventArgs{Pod: &PodRef{Index: 0}}
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "NodeGone", Args: ref}))
	require.NoError(t, d.cli.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cordoned"}, Spec: corev1.NodeSpec{Unschedulable: true}}))
	for _, status := range []corev1.ConditionStatus{corev1.ConditionTrue, ""} {
		name := "healthy"
		if status == "" {
			name = "invalid"
		}
		require.NoError(t, d.cli.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}}}))
	}
	for _, tc := range []struct{ name, line, reason string }{
		{"missing name", "node.recovered: {}", "needs the name of the node"},
		{"variant", "node.recovered[other]: {node: cordoned}", "takes no variant"},
		{"pod argument", "node.recovered: {pod: {index: 0}}", `argument "pod" is not one of node`},
		{"never observed", "node.recovered: {node: absent}", "has no Node object"},
		{"deleted node", "node.recovered: {node: worker-a}", "has no Node object"},
		{"cordon alone", "node.recovered: {node: cordoned}", "no Ready condition showing a loss"},
		{"already recovered", "node.recovered: {node: healthy}", "already Ready and has no outage taint"},
		{"invalid condition", "node.recovered: {node: invalid}", "invalid Ready status"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, after := &corev1.NodeList{}, &corev1.NodeList{}
			require.NoError(t, d.cli.List(ctx, before))
			require.ErrorContains(t, stageRecovery(t, d, tc.line), tc.reason)
			require.NoError(t, d.cli.List(ctx, after))
			require.Equal(t, before.Items, after.Items)
		})
	}
}

func TestNodeLossKeepsOneClockForAllItsPods(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	first := metav1.NewTime(d.clock.Now())
	lose := func(index int32) {
		require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "UnreachableTaint", Args: EventArgs{Pod: &PodRef{Index: index}}}))
	}
	lose(0)
	d.clock.Step(time.Minute)
	lose(1)
	node := &corev1.Node{}
	require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: "worker-a"}, node))
	require.Len(t, node.Spec.Taints, 1)
	require.True(t, node.Spec.Taints[0].TimeAdded.Equal(&first))
	require.Len(t, node.Status.Conditions, 1)
	require.True(t, node.Status.Conditions[0].LastTransitionTime.Equal(&first))
	require.Equal(t, corev1.ConditionUnknown, node.Status.Conditions[0].Status)
	require.Equal(t, "NodeStatusUnknown", node.Status.Conditions[0].Reason)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	d.clock.Step(time.Minute)
	second := metav1.NewTime(d.clock.Now())
	lose(0)
	require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: "worker-a"}, node))
	require.Len(t, node.Spec.Taints, 1)
	require.True(t, node.Spec.Taints[0].TimeAdded.Equal(&second))
	require.Equal(t, corev1.ConditionUnknown, node.Status.Conditions[0].Status)
	require.True(t, node.Status.Conditions[0].LastTransitionTime.Equal(&second))
}

func TestPodReadyAfterNodeLossReportsItsOwnReadiness(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	ref := PodRef{Index: 0}
	name := d.podName(ref)
	require.NoError(t, d.patchPod(ctx, name, func(p *corev1.Pod) {
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			c := findCondition(p, kind)
			c.Status, c.Reason, c.Message = corev1.ConditionFalse, "ContainersNotReady", "containers with unready status: [main]"
		}
		for i := range p.Status.ContainerStatuses {
			p.Status.ContainerStatuses[i].Ready = false
		}
	}))
	before, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.nodeLost", Variant: "UnreachableTaint", Args: EventArgs{Pod: &ref}}))
	down, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.Equal(t, before.Status, down.Status)
	d.clock.Step(time.Minute)
	require.NoError(t, stageRecovery(t, d, "node.recovered: {node: worker-a}"))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: EventArgs{Pod: &ref}}))
	after, err := d.getPod(ctx, name)
	require.NoError(t, err)
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, before.Spec, after.Spec)
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		c := findCondition(after, kind)
		require.Equal(t, corev1.ConditionTrue, c.Status)
		require.Empty(t, c.Reason)
		require.Empty(t, c.Message)
		require.True(t, c.LastTransitionTime.Time.Equal(d.clock.Now()))
	}
}

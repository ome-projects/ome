package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestRecreateReportsTheKubeletAndEndpointsOnTheirOwnPasses(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "member.recreateStarted: {component: engine, index: 0}",
		"member.recreateStarted: {component: engine, index: 0, kubeletDelay: 10s, endpointDelay: 5s}", 1)
	walk = strings.Replace(walk, "      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}", "", 1)
	walk += `  - tick: 7
    events: [{clock.advance: 5s}]
  - tick: 8
    events: [{clock.advance: 5s}]
  - tick: 9
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
`
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 5 {
			return
		}
		checkDelayedDrain(t, ctx, d, tick)
	})
}

func visitDrainTicks(t *testing.T, walk string, visit func(context.Context, *driver, int)) {
	t.Helper()
	ctx := context.Background()
	scenario, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range scenario.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
		visit(ctx, d, tick.Tick)
	}
}

func checkDelayedDrain(t *testing.T, ctx context.Context, d *driver, tick int) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}, pod); err != nil {
		t.Fatal(err)
	}
	if !podreadiness.IsContainersReady(pod) || podreadiness.IsServing(pod) || podreadiness.IsPodReady(pod) != (tick < 7) {
		t.Errorf("tick %d: old pod conditions %+v", tick, pod.Status.Conditions)
	}
	ir, err := d.replica(ctx, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	available := int32(2)
	if tick >= 8 {
		available = 1
	}
	if ir.Status.ReadyReplicas != 2 || ir.Status.AvailableReplicas != available || ir.Status.ServingReplicas != 1 {
		t.Errorf("tick %d: counts %d/%d/%d, want 2/%d/1", tick, ir.Status.ReadyReplicas, ir.Status.AvailableReplicas, ir.Status.ServingReplicas, available)
	}
	if tick == 9 {
		checkDeletingEndpoint(t, d, firstEnginePod, ptr.To(false))
		return
	}
	if listed := routedPodReady(t, ctx, d, firstEnginePod); listed != (tick < 8) {
		t.Errorf("tick %d: old pod listed=%t", tick, listed)
	}
}

func routedPodReady(t *testing.T, ctx context.Context, d *driver, name string) bool {
	t.Helper()
	var slices discoveryv1.EndpointSliceList
	if err := d.cluster.cli.List(ctx, &slices); err != nil {
		t.Fatal(err)
	}
	for _, slice := range slices.Items {
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.Name == name && ptr.Deref(ep.Conditions.Ready, false) {
				return true
			}
		}
	}
	return false
}

func TestDrainedPodHasANonservingTerminatingEndpoint(t *testing.T) {
	visitDrainTicks(t, pairedRebuildWalk, func(_ context.Context, d *driver, tick int) {
		if tick == 6 {
			checkDeletingEndpoint(t, d, firstEnginePod, ptr.To(false))
		}
	})
}

func TestRecreateKeepsTheTimeAtWhichAnUnreadyPodLostReadiness(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}",
		"engine: {nodeName: node-a, pods: [{index: 0, ready: false, serving: true}, {index: 1, ready: true}]}", 1)
	views := recreateViews(t, walk)
	pod := requirePodSet(t, views[4], firstEnginePod, 1)
	checkRunnerReadiness(t, pod, false, metav1.NewTime(views[0].Now))
}

func TestDrainAvailabilityDoesNotDependOnTheRoutedService(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}",
		"engine: {nodeName: node-a, pods: [{index: 0, ready: true, listedAfter: 1m}, {index: 1, ready: true}]}", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 4 && tick != 5 {
			return
		}
		if routedPodReady(t, ctx, d, firstEnginePod) {
			t.Errorf("tick %d: the delayed entry appeared", tick)
		}
		ir, err := d.replica(ctx, v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		if ir.Status.AvailableReplicas != 2 {
			t.Errorf("tick %d: the headless Service has 2 available pods, got %d", tick, ir.Status.AvailableReplicas)
		}
	})
}

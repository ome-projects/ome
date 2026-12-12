package isvcreplay_test

import (
	"maps"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestServicePushWalks(t *testing.T) {
	for _, tc := range []struct {
		walk                                string
		enginePods, decoderPods, routerPods int
	}{
		{"three-engines-fix-removes-the-image-override", 3, 0, 0},
		{"engine-decoder-grouped-push-lands-in-one-write", 4, 4, 2},
	} {
		t.Run(tc.walk, func(t *testing.T) {
			scenario := scenarioNamed(t, tc.walk).scenario
			views := operationViews(t, scenario)
			limits := map[v1beta1.ComponentType]int{
				v1beta1.EngineComponent: tc.enginePods, v1beta1.DecoderComponent: tc.decoderPods, v1beta1.RouterComponent: tc.routerPods,
			}
			t.Run("pods", func(t *testing.T) { checkServicePushPods(t, views, limits) })
			t.Run("service writes", func(t *testing.T) { checkServicePushWrites(t, scenario, views) })
			t.Run("rebuilds", func(t *testing.T) { checkServicePushRebuilds(t, scenario, views) })
		})
	}
}

func checkServicePushPods(t *testing.T, views []replay.TickView, limits map[v1beta1.ComponentType]int) {
	t.Helper()
	failed := map[types.UID]bool{}
	routers := pairingRouterPods(views[0])
	for c, count := range limits {
		if got := len(views[0].Pods[c]); got != count {
			t.Errorf("the service starts with %d %s pods, want %d", got, c, count)
		}
	}
	for _, v := range views {
		if !maps.Equal(routers, pairingRouterPods(v)) {
			t.Errorf("tick %d changed the router pods", v.Tick)
		}
		for c, pods := range v.Pods {
			if len(pods) > limits[c] {
				t.Errorf("tick %d has %d %s pods with room for %d", v.Tick, len(pods), c, limits[c])
			}
			for _, pod := range pods {
				checkServicePushPod(t, v.Tick, pod, failed)
			}
		}
	}
	if len(failed) != 1 {
		t.Errorf("%d distinct pods failed to start the bad engine image, want one", len(failed))
	}
	last := views[len(views)-1]
	for _, p := range last.Pods[v1beta1.EngineComponent] {
		if p.Spec.Containers[0].Image != "registry.example.com/runtime:v2" || !servingPod(p) {
			t.Errorf("tick %d engine pod %s has yet to serve the updated runtime image", last.Tick, p.Name)
		}
	}
	if got := len(last.Pods[v1beta1.EngineComponent]); got != limits[v1beta1.EngineComponent] {
		t.Errorf("the service finished with %d engine pods, want %d", got, limits[v1beta1.EngineComponent])
	}
}

func checkServicePushPod(t *testing.T, tick int, pod *corev1.Pod, failed map[types.UID]bool) {
	t.Helper()
	badImage := pod.Spec.Containers[0].Image == "registry.example.com/broken:v2"
	if podreadiness.IsPodReady(pod) && (pod.Spec.NodeName == "" || badImage) {
		t.Errorf("tick %d pod %s reports Ready on node %q with image %s", tick, pod.Name, pod.Spec.NodeName, pod.Spec.Containers[0].Image)
	}
	if badImage && pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
		t.Errorf("tick %d worker %s received the leader's image", tick, pod.Name)
	}
	for _, runner := range pod.Status.ContainerStatuses {
		last := runner.LastTerminationState.Terminated
		if last == nil || last.Reason != "StartError" {
			continue
		}
		if !badImage || last.ExitCode != 128 || runner.State.Waiting == nil || pod.UID == "" {
			t.Errorf("tick %d pod %s reports an unexpected failed start: %+v", tick, pod.Name, runner)
		}
		failed[pod.UID] = true
	}
}

func checkServicePushWrites(t *testing.T, sc *replay.Scenario, views []replay.TickView) {
	t.Helper()
	writes := 0
	for i, tick := range sc.Timeline {
		for _, event := range tick.Events {
			if event.ID != replay.RevisionWithAnnotations && event.ID != "spec.revision" {
				continue
			}
			writes++
			checkServicePushWrite(t, event, views[i-1], views[i], views[i+1])
		}
	}
	if writes != 2 {
		t.Errorf("the walk made %d service writes, want the bad push and its correction", writes)
	}
}

func checkServicePushWrite(t *testing.T, event replay.TimelineEvent, before, write, next replay.TickView) {
	t.Helper()
	if write.Service.Generation != before.Service.Generation+1 {
		t.Errorf("tick %d moved the service from generation %d to %d", write.Tick, before.Service.Generation, write.Service.Generation)
	}
	if len(write.Revisions) != len(before.Revisions) {
		t.Errorf("tick %d created a replica revision on the service write", write.Tick)
	}
	for c, prior := range before.Replicas {
		if string(c) != event.Args.Component && event.Args.Annotations[string(c)] == nil {
			continue
		}
		if write.Replicas[c].Generation <= prior.Generation || write.Replicas[c].Status.UpdateRevision != prior.Status.UpdateRevision {
			t.Errorf("tick %d %s published a revision before it read the service write", write.Tick, c)
		}
		after := next.Replicas[c]
		if after.Status.UpdateRevision == "" || after.Status.UpdateRevision == prior.Status.UpdateRevision || after.Status.ObservedGeneration != after.Generation {
			t.Errorf("tick %d %s has yet to publish the projected revision", next.Tick, c)
		}
	}
}

func checkServicePushRebuilds(t *testing.T, sc *replay.Scenario, views []replay.TickView) {
	t.Helper()
	starts := 0
	for i, tick := range sc.Timeline {
		taken := map[v1beta1.ComponentType]int32{}
		for _, ev := range tick.Events {
			if ev.ID != "member.recreateStarted" {
				continue
			}
			c := v1beta1.ComponentType(ev.Args.Component)
			checkServicePushStart(t, views[i-1], c, taken[c], batchOrderCase{rules: chartRules()})
			taken[c]++
			starts++
		}
	}
	if starts != 6 {
		t.Errorf("the walk checked %d healthy instances before their old pods drained, want 6", starts)
	}
}

func checkServicePushStart(t *testing.T, before replay.TickView, c v1beta1.ComponentType, taken int32, kase batchOrderCase) {
	t.Helper()
	ir := before.Replicas[c]
	if ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil || ir.Spec.Replicas == nil {
		t.Fatalf("tick %d has no update strategy or count for %s", before.Tick, c)
	}
	strategy := v1beta1convert.UpdateStrategyToWorkload(*ir.Spec.Lifecycle.UpdateStrategy)
	budget := escalation.PerComponentMaxUnavailableBudget(strategy.RollingUpdate, *ir.Spec.Replicas)
	rows := v1beta1convert.InstanceStatusSliceToWorkload(publishedStartRows(t, ir))
	down := max(escalation.CurrentUnavailableInFlight(rows), *ir.Spec.Replicas-ir.Status.ServingReplicas)
	if projected, denied := escalation.BudgetDenies(budget, down, taken); denied {
		t.Errorf("after tick %d draining %s would leave %d unavailable, budget %d", before.Tick, c, projected, budget)
	}
	admitted, _, reason, asked := batchOrderAskTheGate(before, kase, c, taken)
	if !asked || !admitted {
		t.Errorf("after tick %d the update gate did not admit %s: %s", before.Tick, c, reason)
	}
}

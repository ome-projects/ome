package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// gangSurgeWaitWalk is two engine gangs with no rollout group. Version 2 is
// pushed at tick 2, and the replacement of gang 0 finds no node: its row is
// built at index 2 with the wait the event names. At tick 3 the replacement
// reports Ready.
const gangSurgeWaitWalk = `scenario: gang-surge-waits-for-a-node
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, waiting: Unschedulable}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 2}
`

// A gang's replacement that finds no node carries the wait on its own row,
// as the engine names it there. The word leaves once the replacement is
// Ready.
func TestAGangSurgeReplacementCarriesItsWait(t *testing.T) {
	waits := map[int]string{}
	trace, err := runWalk(t, gangSurgeWaitWalk, func(view TickView) {
		for _, row := range view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses {
			if row.Index == 2 && row.Operation != nil {
				waits[view.Tick] = row.Operation.Waiting
			}
		}
	})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	if got, ok := waits[2]; !ok || got != "Unschedulable" {
		t.Errorf("on tick 2 the replacement's row names the wait %q (operation published: %v), want Unschedulable", got, ok)
	}
	if got := waits[3]; got != "" {
		t.Errorf("on tick 3 the replacement is Ready and its row still names the wait %q", got)
	}
	if !strings.Contains(trace, "replacement=2 waiting=Unschedulable") {
		t.Errorf("the trace does not name the wait of the replacement:\n%s", trace)
	}
}

func TestReadinessOnTheOldPodKeepsTheReplacementWait(t *testing.T) {
	const walk = `scenario: old-pod-ready
cells: ["run/example-cell"]
initial:
  service: {components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
      - spec.revision[new]: {component: engine, image: runner:v2}
      - member.surgePodCreated: {component: engine, index: 0, waiting: Unschedulable}
  - tick: 2
    events:
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 0}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 1}
`
	_, err := runWalk(t, walk, func(view TickView) {
		row := view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses[0]
		if row.Operation == nil {
			t.Fatalf("tick %d: missing update on Instance %d", view.Tick, row.Index)
		}
		want := "Unschedulable"
		if view.Tick == 3 {
			want = ""
		}
		if row.Operation.Waiting != want {
			t.Errorf("tick %d: replacement wait = %q, want %q", view.Tick, row.Operation.Waiting, want)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAWaitingPodCanStartOnItsAssignedNode(t *testing.T) {
	const podName = "svc-a-engine-2-default-1"
	walk := strings.Replace(gangSurgeWaitWalk, "  service:", `  replicas:
    engine:
      nodeName: node-a
      headlessEndpoints: true
      podNodes: {svc-a-engine-2-default-1: [""]}
  service:`, 1)
	_, err := runWalk(t, walk, func(view TickView) {
		if view.Tick == 1 {
			return
		}
		pod := enginePods(view)[podName]
		if pod == nil {
			t.Fatalf("tick %d: missing replacement %s among %v", view.Tick, podName, podNames(enginePods(view)))
		}
		_, since, waiting := types.PodUnschedulable(pod)
		if view.Tick == 2 && (!waiting || since.IsZero() || pod.Spec.NodeName != "" || len(pod.Status.ContainerStatuses) != 0) {
			t.Errorf("tick 2: the pending pod reports node %q, wait %t since %v, and %d containers", pod.Spec.NodeName, waiting, since, len(pod.Status.ContainerStatuses))
		}
		if view.Tick == 3 && (waiting || pod.Spec.NodeName != "node-a" || pod.Status.PodIP == "" || len(pod.Status.ContainerStatuses) != 1) {
			t.Errorf("tick 3: the started pod reports node %q, address %q, wait %t, and %d containers", pod.Spec.NodeName, pod.Status.PodIP, waiting, len(pod.Status.ContainerStatuses))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

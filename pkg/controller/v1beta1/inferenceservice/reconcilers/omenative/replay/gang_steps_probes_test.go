package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestGangProbeWaitsForTheReplicaToRun(t *testing.T) {
	const last = "      - member.readyOnTarget: {component: engine, index: 5, runner: worker, containersOnly: true}\n"
	walk := strings.Split(growingGangs, "  - tick: 8")[0]
	const delayed = "      - ir.stale: {component: engine, lag: status}\n"
	walk = strings.Replace(walk, last, last+delayed, 1) + "  - tick: 8\n"
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick < 7 {
			return
		}
		for _, name := range []string{"svc-a-engine-5-leader-0", "svc-a-engine-5-worker-0"} {
			p := gangWalkPods(t, d)[name]
			if p == nil {
				t.Fatalf("tick %d: the API lost pod %s", tick, name)
			}
			if !podreadiness.IsContainersReady(p) || podreadiness.IsServing(p) != (tick == 8) || isReady(p) {
				t.Errorf("tick %d: both probes passed, %s should open its serving gate on tick 8: %+v", tick, name, p.Status.Conditions)
			}
		}
	})
}

func TestGangContainerRestartKeepsTheServingGate(t *testing.T) {
	walk := strings.Replace(gangWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1) + `  - tick: 2
    events:
      - clock.advance: 5s
      - pod.canaryRestarted: {component: engine, index: 0, reason: Error, waiting: CrashLoopBackOff}
      - ir.stale: {component: engine, lag: status}
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 2 {
			return
		}
		p := gangWalkPods(t, d)["svc-a-engine-0-leader-0"]
		if isReady(p) || podreadiness.IsContainersReady(p) || !podreadiness.IsServing(p) {
			t.Fatalf("the kubelet reported the exit while the replica waited: %+v", p.Status.Conditions)
		}
	})
}

func TestGangProbesOnAGroupedStart(t *testing.T) {
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {current: none}\n  config:", 1) + `  - tick: 2
    events:
      - member.readyOnTarget: {component: engine, index: 0, runner: leader, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 0, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 1, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 2, containersOnly: true}
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 0, runner: leader}}]
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick < 2 {
			return
		}
		p := gangWalkPods(t, d)["svc-a-engine-0-leader-0"]
		if p == nil || !podreadiness.IsServing(p) || isReady(p) != (tick == 3) {
			t.Fatalf("tick %d: the leader should report Ready after the replica opens its gate", tick)
		}
	})
}

func TestGangProbeLossNeedsAReportingKubelet(t *testing.T) {
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-a}\n  config:", 1) + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, runner: leader, kubeletStopped: true, containersOnly: true}
`
	if _, err := runWalk(t, walk, nil); err == nil || !strings.Contains(err.Error(), "stopped kubelet cannot report") {
		t.Fatalf("a stopped kubelet must keep its last probe report, got %v", err)
	}
}

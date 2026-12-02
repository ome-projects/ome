package replay

import (
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestSettlingAPartialGangFollowsItsRestartPolicy(t *testing.T) {
	const loss = "  - tick: 2\n    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}}]\n"
	const rest = "      - member.capacityLost: {component: engine, index: 1, gone: true}\n"
	for _, event := range []string{"ir.converged", "capacity.reached", "pod.lastStableRolled", "pod.rejectedGone"} {
		t.Run(event, func(t *testing.T) {
			walk := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "") + loss
			finish := fmt.Sprintf("      - %s: {component: engine}\n", event)
			_, err := runWalk(t, walk+"  - tick: 3\n    events:\n"+finish, nil)
			if err == nil || !strings.Contains(err.Error(), "builds the whole gang again") {
				t.Fatalf("three surviving pods must leave before the four-pod gang returns, got %v", err)
			}
			_, err = runWalk(t, walk+"  - tick: 3\n    events:\n"+rest+"  - tick: 4\n    events:\n"+finish, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = runWalk(t, gangWalk+loss+"  - tick: 3\n    events:\n"+finish, nil)
			if err != nil {
				t.Fatalf("a settled gang under policy None can finish with its three surviving peers: %v", err)
			}
		})
	}
}

func TestTrailingGangWaitsForItsOldWorker(t *testing.T) {
	const walk = gangWalk + "  - tick: 2\n    events: [{'spec.revision[new]': {component: engine, image: example:v2}}]\n" +
		"  - tick: 3\n    events: [{'member.capacityLost[oldRevision]': {component: engine, index: 0, runner: worker, ordinal: 1, gone: true}}]\n" +
		"  - tick: 4\n    events: [{ir.straggling: {component: engine, trailing: 1}}]\n"
	var restored int
	_, err := runWalk(t, walk, func(v TickView) {
		if v.Tick != 4 {
			return
		}
		for _, pod := range v.Pods[v1beta1.EngineComponent] {
			if pod.Name == "svc-a-engine-0-worker-1" {
				restored++
			}
		}
	})
	if err == nil && restored != 0 {
		t.Fatal("a batch updating gang 1 put the missing version 1 worker back in gang 0")
	}
	if err != nil && !strings.Contains(err.Error(), "old revision during a rollout") {
		t.Fatal(err)
	}
}

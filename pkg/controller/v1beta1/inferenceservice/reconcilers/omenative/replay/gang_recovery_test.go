package replay

import (
	"fmt"
	"strings"
	"testing"
)

func TestPartialGangWithARunningRevisionWaitsForItsPeers(t *testing.T) {
	const walk = `scenario: recover-a-gang
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, workers: 3, image: example:v1}
  replicas:
    engine:
      rows: [{index: 0, phase: %s, runningRevision: current}]
      pods:
        - {index: 0, runner: leader, ready: true}
        - {index: 0, runner: worker, ordinal: 0, ready: true}
        - {index: 0, runner: worker, ordinal: 2, ready: true}
timeline:
  - tick: 1
  - tick: 2
    events: [{%s: {component: engine}}]
`
	for _, phase := range []string{"Pending", "Failed"} {
		for _, event := range []string{"ir.converged", "capacity.reached", "pod.lastStableRolled", "pod.rejectedGone"} {
			t.Run(phase+"/"+event, func(t *testing.T) {
				checkGangRefusal(t, fmt.Sprintf(walk, phase, event), "builds the whole gang again")
			})
		}
	}
}

func TestSettlingAGangWaitsForDeletingPeers(t *testing.T) {
	const loss = `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}
      - member.capacityLost: {component: engine, index: 1, runner: leader, gracePeriodSeconds: 30}
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 0, gracePeriodSeconds: 30}
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gracePeriodSeconds: 30}
`
	start := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "") + loss
	for _, event := range []string{"ir.converged", "capacity.reached", "pod.lastStableRolled", "pod.rejectedGone"} {
		t.Run(event, func(t *testing.T) {
			finish := fmt.Sprintf("      - %s: {component: engine}\n", event)
			walk := start + "  - tick: 3\n    events:\n"
			checkGangRefusal(t, walk+finish, "builds the whole gang again")
			_, err := runWalk(t, walk+"      - member.capacityLost: {component: engine, index: 1, gone: true}\n"+finish, nil)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCreatingMissingPodsKeepsADeletingGangMember(t *testing.T) {
	walk := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "") + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, gracePeriodSeconds: 30}
      - member.surgePodCreated: {component: engine, index: 1}
`
	var uid string
	runGangTicks(t, walk, func(d *driver, tick int) {
		pod := gangWalkPods(t, d)["svc-a-engine-1-worker-1"]
		if pod == nil || pod.UID == "" {
			t.Fatal("the deleting worker must keep its name")
		}
		if tick == 1 {
			uid = string(pod.UID)
			return
		}
		if string(pod.UID) != uid || pod.DeletionTimestamp == nil {
			t.Fatal("a create event must leave the deleting worker in place when all four names are occupied")
		}
	})
}

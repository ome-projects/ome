package replay

import (
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestSurgeKeepsTheDeadlineWhileItsPodIsMissing(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events:
      - clock.advance: 5s
      - member.capacityLost[newRevision]: {component: decoder, index: 0, gone: true}
  - tick: 8
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views[6:] {
		row := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0]
		expectedPods := int32(1)
		if v.Tick == 8 {
			expectedPods++
		}
		if row.PodCount != expectedPods || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
			t.Errorf("tick %d has %d pods and operation %+v", v.Tick, row.PodCount, row.Operation)
			continue
		}
		if !row.Operation.StartedAt.Time.Equal(views[3].Now) || !row.Operation.Deadline.Time.Equal(views[3].Now.Add(30*time.Minute)) {
			t.Errorf("tick %d has start %s and deadline %s, want the times from tick 4", v.Tick, row.Operation.StartedAt, row.Operation.Deadline)
		}
	}
}

func TestInitialSurgeCanCarryAnOlderDeadline(t *testing.T) {
	walk := `scenario: surge-before-first-observation
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runner:v2, updateStrategy: {type: SurgeThenDrain}}
  config: {instanceReadyTimeout: 47s}
  replicas:
    engine:
      current: example.com/runner:v1
      target: example.com/runner:v2
      rows: [{index: 0, phase: Updating, runningRevision: example.com/runner:v1, targetRevision: example.com/runner:v2, surgeStartedAt: -25s}]
      pods: [{index: 0, revision: example.com/runner:v1, ready: true}]
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: engine, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views {
		row := engineRow(t, v, 0)
		if row.Operation == nil || !row.Operation.StartedAt.Time.Equal(views[0].Now.Add(-25*time.Second)) ||
			!row.Operation.Deadline.Time.Equal(views[0].Now.Add(22*time.Second)) {
			t.Errorf("tick %d should keep 22 seconds from the initial observation, got %+v", v.Tick, row.Operation)
		}
	}
}

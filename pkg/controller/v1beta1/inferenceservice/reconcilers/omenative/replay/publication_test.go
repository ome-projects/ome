package replay

import (
	"fmt"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const gangPicture = `scenario: observe-engine
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, workers: 2, image: example.com/runner:v2}
  replicas:
    engine:
      current: example.com/runner:v1
      target: example.com/runner:v2
      rows:
        - {index: 0, phase: %s, runningRevision: example.com/runner:v1%s}
      pods:
        - {index: 0, runner: leader, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 0, runner: worker, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 0, runner: worker, ordinal: 1, revision: example.com/runner:v2, ready: true}
timeline:
  - tick: 1
`

const scaledPicture = `scenario: one-kept-index
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runner:v1}
  replicas:
    engine:
      nodeName: node-a
      rows: [{index: 0}, {index: 1}]
      pods:
        - {index: 0, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 1, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 1, ordinal: 1, revision: example.com/runner:v2, ready: false}
timeline:
  - tick: 1
`

func TestGangCountsDuringARebuild(t *testing.T) {
	for _, tc := range []struct {
		name, phase, target string
		want                int32
	}{
		{"settled", "Ready", "", 1},
		{"rebuilding", "Updating", ", targetRevision: example.com/runner:v2", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := recreateViews(t, fmt.Sprintf(gangPicture, tc.phase, tc.target))[0]
			row := engineRow(t, v, 0)
			if (row.Operation != nil) != (tc.target != "") || row.ServingPodCount != 3 {
				t.Fatalf("3 pods should serve during %s, got %+v", tc.name, row)
			}
			checkEngineCounts(t, v, tc.want)
		})
	}
}

func TestServingCountAfterAnIndexLeavesThePlan(t *testing.T) {
	v := recreateViews(t, scaledPicture)[0]
	row := engineRow(t, v, 1)
	if row.PodCount != 2 || row.ServingPodCount != 1 {
		t.Fatalf("the extra index should have 1 of 2 pods serving, got %+v", row)
	}
	checkEngineCounts(t, v, 1)
}

func checkEngineCounts(t *testing.T, v TickView, want int32) {
	t.Helper()
	s := v.Replicas[v1beta1.EngineComponent].Status
	if s.ReadyReplicas != want || s.AvailableReplicas != want || s.ServingReplicas != want {
		t.Errorf("tick %d has %d ready, %d available and %d serving Instances, want %d of each",
			v.Tick, s.ReadyReplicas, s.AvailableReplicas, s.ServingReplicas, want)
	}
}

package replay

import (
	"strings"
	"testing"
)

func TestGangPlacementChecksEveryPodBeforeBindingAny(t *testing.T) {
	const start = `
scenario: placing-a-gang
arrows: [T-create-ready]
initial:
  spec: {replicas: 1, workers: 1, topologyKey: rack, gangScheduling: true, image: example.com/runtime:v1}
  nodes:
    - {name: node-a, labels: {rack: west}}
    - {name: node-b, labels: {rack: east}}
    - {name: node-c, labels: {rack: west}}
timeline:
  - tick: 1
`
	for _, proposed := range []string{"[node-a]", "[node-a, node-a]", "[node-a, missing]", "[node-a, node-b]"} {
		t.Run(proposed, func(t *testing.T) {
			s, err := Parse([]byte(start), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			d, err := newDriver(t.Context(), s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if err := d.runTick(t.Context(), s.Timeline[0]); err != nil {
				t.Fatal(err)
			}
			index := int32(0)
			names := strings.Split(strings.Trim(proposed, "[]"), ", ")
			event := TimelineEvent{ID: placeGang, Args: EventArgs{Instance: &index, Nodes: names}}
			if _, err := applyGangPlacement(t.Context(), d, event); err == nil {
				t.Fatalf("accepted invalid placement %v", names)
			}
			event.Args.Nodes = []string{"node-a", "node-c"}
			if _, err := applyGangPlacement(t.Context(), d, event); err != nil {
				t.Fatalf("refusal must leave both pods available for placement: %v", err)
			}
		})
	}
}

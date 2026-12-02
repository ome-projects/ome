package replay

import (
	"strings"
	"testing"
)

func TestGangProbeUsesTheNamedRevision(t *testing.T) {
	const start = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: leader}}]
  - tick: 4
    events:
`
	const probe = "      - member.readyOnTarget: {component: engine, index: 2, runner: leader, image: registry.example.com/runtime:v1, containersOnly: true}\n"
	_, err := runWalk(t, gangWalk+start+probe, nil)
	if err == nil || !strings.Contains(err.Error(), "has no leader pod") {
		t.Fatalf("the new leader on version 2 accepted a probe for version 1: %v", err)
	}
	const recover = "      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: leader, containersOnly: true}\n" +
		"      - member.readyOnTarget: {component: engine, index: 1, runner: leader, image: registry.example.com/runtime:v1}\n"
	if _, err := runWalk(t, gangWalk+start+recover, nil); err != nil {
		t.Fatalf("the surviving leader should regain readiness on version 1: %v", err)
	}
}

package replay

import (
	"strings"
	"testing"
)

func TestCapacityTimeoutAfterAMemberReplicaReturns(t *testing.T) {
	const walk = `scenario: wait-for-engine-after-decoder-returns
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/engine:v1}
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}
    groups:
      - components: [engine, decoder]
        canary:
          readyTimeout: 90s
          steps:
            - {capacity: "50%", traffic: 50}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/engine:v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/decoder:v2}
  - tick: 3
    events:
      - ir.missing: {component: decoder}
  - tick: 4
  - tick: 5
    events:
      - clock.advance: 60s
      - capacity.reached: {component: decoder}
  - tick: 6
    events:
      - clock.advance: 30s
  - tick: 7
    events:
      - clock.advance: 60s
`
	trace, err := runWalk(t, walk, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"tick=3 run outcome=opened", "decoder=nil/stable=",
		"tick=5 apply capacity.reached component=decoder partition=1 staged=1",
		"tick=6 dispatch unit=engine state=Staging",
		"tick=7 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)",
	} {
		if !strings.Contains(trace, want) {
			t.Fatalf("missing %q from the decoder's return at 60 seconds and the group's timeout at 150 seconds:\n%s", want, trace)
		}
	}
}

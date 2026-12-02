package replay

import (
	"time"
)

// minimalScenario is the smallest loadable timeline, for tests that need a
// constructed driver rather than a full replay.
const minimalScenario = `
scenario: minimal
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
timeline:
  - tick: 1
`

var traceStart = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// The scenario places three pods on two nodes.

const podsOnTwoNodes = `
scenario: pods-on-two-nodes
arrows: [T-empty-create]
initial:
  spec: {replicas: 3, image: registry.example.com/runtime:v1}
  pods:
    - {index: 0, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 1, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 2, node: worker-b, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
`

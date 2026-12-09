package isvcreplay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// pairingMatrixOpenRebuildScenario stages the moment at which the probe's
// count of a side's budget decides: 6 prefill beside 2 decode in one
// blueGreen group, each side rebuilt one Instance at a time. The pairing
// protocol changes, prefill 0 and decode 0 are rebuilt onto the new
// protocol, and prefill 1 goes down for its rebuild on the tick the
// operator takes the change back. On the next tick the pod of prefill 1
// on the old protocol starts again and is not Ready yet. The walk ends
// there.
const pairingMatrixOpenRebuildScenario = `scenario: pairing-matrix-open-rebuild-at-a-take-back
cells:
  - coordination/Idle/member.targetChanged[first]/before
  - run/NoRun/spec.revision[new]/before
  - run/Open/spec.revision[revert]/before
intentional: >-
  6 prefill beside 2 decode in one blueGreen group, each side rebuilt one
  Instance at a time. The pairing protocol changes from pair-v1 to pair-v2,
  prefill 0 and decode 0 are rebuilt onto pair-v2, and prefill 1 goes down for
  its rebuild on the tick the operator sets the protocol back. A tick later
  its pod on pair-v1 starts again and is not Ready yet. The walk ends there:
  it exists for what the gate probe asks on those two ticks.
initial:
  service:
    components:
      engine: {replicas: 6, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
      decoder: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
    groups:
      - components: [engine, decoder]
        blueGreen: {}
    pairingProtocol: pair-v1
    revisionProtocols:
      "registry.example.com/runtime:v1": pair-v1
  config: {requeue: 10s, ratioTolerancePercent: 5}
timeline:
  - tick: 1
    note: a settled service of 6 prefill and 2 decode pods on pair-v1
  - tick: 2
    note: version 2 is pushed on both templates with the protocol changed to pair-v2
    events:
      - clock.advance: 5s
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2, protocol: pair-v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/runtime:v2, protocol: pair-v2}
  - tick: 3
    note: nothing moves
    events:
      - clock.advance: 5s
  - tick: 4
    note: prefill 0 goes down for its rebuild
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 5
    note: new prefill pod 0 is Ready on pair-v2
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 6
    note: decode 0 goes down for its rebuild
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: decoder, index: 0, gone: true}
      - member.surgePodCreated: {component: decoder, index: 0}
  - tick: 7
    note: new decode pod 0 is Ready on pair-v2
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: decoder, index: 0}
      - member.oldPodsGone: {component: decoder, index: 0}
  - tick: 8
    note: prefill 1 goes down for its rebuild, and the operator sets the protocol back to pair-v1 on both templates
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}
      - member.surgePodCreated: {component: engine, index: 1}
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, protocol: pair-v1}
      - spec.revision[new]: {component: decoder, image: registry.example.com/runtime:v1, protocol: pair-v1}
  - tick: 9
    note: the new prefill pod 1 on pair-v2, not Ready yet, is deleted since the protocol is pair-v1 again, and a pod on pair-v1 starts in its place
    events:
      - clock.advance: 5s
      - member.capacityLost: {component: engine, index: 1, image: registry.example.com/runtime:v2, gone: true}
      - member.surgePodCreated: {component: engine, index: 1}
`

// TestPairingMatrixProbeCountsARebuildThatIsStillOpen holds the probe's
// count of the budget slots a rebuilt side has taken. On the tick of the
// take-back prefill 1 is down, and its row carries no operation, since its
// target came back to the revision it runs. A replica controller keeps that
// rebuild open until a pod of the running revision serves, so the probe
// may admit no second prefill rebuild beside it: that would leave 4 of 6
// prefill pods serving, where the side's budget allows no fewer than 5.
// The walk reads both pictures of that Instance: on the tick of the
// take-back it has no pod of the revision it runs, and a tick later it
// has one that is not Ready yet.
func TestPairingMatrixProbeCountsARebuildThatIsStillOpen(t *testing.T) {
	vocab, err := vocabulary()
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse([]byte(pairingMatrixOpenRebuildScenario), vocab)
	if err != nil {
		t.Fatalf("parse the scenario: %v", err)
	}
	walk := pairingMatrixWalk{scenario: scenario.Scenario, engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{1, 1}, unavailable: [2]int32{1, 1}}
	shape := walk.shape()
	var ticks []pairingMatrixTick
	observe := func(view replay.TickView) {
		pt, _ := readPairingMatrixTick(t, view, shape)
		ticks = append(ticks, pt)
		for _, c := range pairingSides {
			serving := map[int32]bool{}
			for _, pod := range view.Pods[c] {
				if index, ok := query.InstanceIdxFromLabels(pod); ok && servingPod(pod) {
					serving[index] = true
				}
			}
			down := scenario.Initial.Service.Components[string(c)].Replicas - int32(len(serving))
			if admitted := int32(len(pt.admitted[c])); down+admitted > shape.steps[c] {
				t.Errorf("tick %d: %d %s Instance(s) have no serving pod and the probe admits %d more rebuild(s); the side rebuilds %d at a time",
					view.Tick, down, c, admitted, shape.steps[c])
			}
		}
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run the scenario: %v", err)
	}
	if len(ticks) != 9 {
		t.Fatalf("the walk has %d ticks, want 9", len(ticks))
	}
	assertPairingMatrixFollowsTheGates(t, walk, ticks)
}

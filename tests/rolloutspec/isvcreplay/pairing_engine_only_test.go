package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// An engine-only service has no partner to wait for. Its own surge budget
// still controls when the next replacement can start.
func TestPairingEngineOnlyFollowsItsGates(t *testing.T) {
	tc := scenarioNamed(t, "pairing-protocol-two-engines")
	w := pairingMatrixWalk{scenario: tc.name, engine: pairingMatrixSurge, steps: [2]int32{1, 0}}
	ticks, _ := recordPairingMatrixWalk(t, tc, w.shape())
	assertPairingMatrixFollowsTheGates(t, w, ticks)
	assertPairingMatrixStagesTheAnswers(t, w, ticks)
	for _, tick := range ticks {
		for _, start := range tick.verdicts {
			if start.gate == v1beta1.RolloutHoldGatePairing {
				t.Errorf("tick %d, engine start waited for a decoder", tick.tick)
			}
		}
		for _, drain := range tick.drains {
			if drain.gate == v1beta1.RolloutHoldGatePairing {
				t.Errorf("tick %d, engine drain waited for a decoder", tick.tick)
			}
		}
	}
}

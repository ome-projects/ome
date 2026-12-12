// The gen-lift family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The walks of the family the engine does not bring to a clean end: a config key
// removed at rest and kept away under RecreateInstanceOnPodRestart stops
// the repair's attempt at Failed with the reason recorded, as it does
// under policy None, with the Component's unavailability budget reported
// exhausted; a push whose first pod waits on a key the ConfigMap lacks,
// the key never added, fails two attempts and rests in the retry record's
// back-off: a single-pod Instance Failed on its serving pod beside the
// waiting replacement under surge, or resting on its waiting pod under
// recreate, and a gang back at Ready on the old revision once its failed
// surge is given up.
var faultMoveEndsCauseKeptOrRemoved = []faultMoveEnd{
	{name: "four-instances-key-removed-at-rest-and-kept-away-recreate-on-restart",
		rows: map[int32]faultScaleRow{
			3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		},
		hold: types.RolloutHoldGateBudget,
	},
	{name: "two-gangs-leader-key-removed-at-rest-and-kept-away-recreate-on-restart",
		rows: map[int32]faultScaleRow{
			1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		},
		hold: types.RolloutHoldGateBudget,
	},
	{name: "four-instances-surge-push-waiting-on-a-missing-key-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "CreateContainerConfigError", targeted: true},
		},
		hold: types.RolloutHoldGateRetryBlock,
	},
	{name: "four-instances-recreate-push-waiting-on-a-missing-key-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "RetryBlock", failure: "CreateContainerConfigError", targeted: true},
		},
		hold: types.RolloutHoldGateRetryBlock,
	},
	{name: "two-gangs-surge-push-waiting-on-a-missing-key-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseReady, serving: 2, failure: "CreateContainerConfigError"},
		},
		hold: types.RolloutHoldGateRetryBlock,
	},
	{name: "two-gangs-recreate-push-waiting-on-a-missing-key-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, waiting: "RetryBlock", failure: "CreateContainerConfigError", targeted: true},
		},
		hold: types.RolloutHoldGateRetryBlock,
	},
}

func init() {
	faultMoveEnds = append(faultMoveEnds, faultMoveEndsCauseKeptOrRemoved...)
}

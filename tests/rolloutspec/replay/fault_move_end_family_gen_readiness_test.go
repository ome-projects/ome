// The gen-readiness family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The readiness walks the engine does not bring to a clean end: a pod that
// stops passing readiness at rest and never passes again runs out of
// rotation under a Ready row, since RecreateInstanceOnPodRestart rebuilds
// an Instance whose runner restarted and reads nothing in a running pod,
// as policy None does; no move is requested and no hold stands.
var faultMoveEndsGenReadiness = []faultMoveEnd{
	{name: "four-instances-highest-instance-not-ready-still-failing-recreate-on-restart",
		rows: map[int32]faultScaleRow{
			3: {phase: types.InstancePhaseReady},
		},
	},
	{name: "two-gangs-highest-leader-not-ready-still-failing-recreate-on-restart",
		rows: map[int32]faultScaleRow{
			1: {phase: types.InstancePhaseReady},
		},
	},
}

func init() {
	faultMoveEnds = append(faultMoveEnds, faultMoveEndsGenReadiness...)
}

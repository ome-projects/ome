// This file holds the gen-competing-gang family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// These are the walks of gen-competitor-kept-and-closed in which the
// competing gang stays to the end. Ninety seconds after the wait first
// showed, the row of the rebuilt gang still keeps its operation open. It
// waits with reason Unschedulable and records that reason. Every pod of the
// gang stands, and none serves. No row reads Failed, and the other gang
// ends Ready and serving with no operation open.
var pendingEndsGenCompetingGang = []pendingEnd{
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
}

func init() {
	pendingEnds = append(pendingEnds, pendingEndsGenCompetingGang...)
}

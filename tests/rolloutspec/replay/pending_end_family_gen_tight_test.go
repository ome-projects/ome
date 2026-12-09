// The gen-tight family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// In these walks of gen-tight the cause stays to the end. Each entry lists
// the rows that keep an operation open there. Under the quota the
// replacement's row waits with reason QuotaExceeded and holds no pod. Under
// the cordon the walk ends 30 s after the pods of a fresh try were refused.
// The row of the waiting gang waits with reason Unschedulable and records
// that reason. Every pod of that gang stands and none serves. No row reads
// Failed at the end. Every row not listed ends Ready and serving with no
// operation open.
var pendingEndsGenTight = []pendingEnd{
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 3, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 3, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 3, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 3, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2, failure: "Unschedulable"},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
	{"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "QuotaExceeded", pods: 0, serving: 0},
	}},
}

func init() {
	pendingEnds = append(pendingEnds, pendingEndsGenTight...)
}

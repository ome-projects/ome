// The gen-preempt family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The preemption walks whose nodes stay closed to the end. Ninety seconds
// after the wait first showed, the row whose new pod found no node still
// keeps its operation open, waits with reason Unschedulable and records
// that reason. No row reads Failed and no retry record is written. A row
// a surge has open beside the waiting replacement keeps its old pods
// serving. Every other row ends Ready and serving with no operation open.
var pendingEndsGenPreempt = []pendingEnd{
	{"four-instances-pod-preempted-at-rest-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, step: "CreatePods", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "Unschedulable", pods: 2, serving: 1, failure: "Unschedulable"},
	}},
	{"four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-pod-preempted-at-rest-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", waiting: "Unschedulable", pods: 2, serving: 1, failure: "Unschedulable"},
	}},
	{"four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 1, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-leader-preempted-at-rest-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationCreate, step: "CreatePods", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseReady, pods: 2, serving: 2},
	}},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-leader-preempted-at-rest-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseRestarting, op: types.InstanceOperationRestart, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseReady, pods: 2, serving: 2},
	}},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-none", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseReady, pods: 2, serving: 2},
	}},
	{"two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-none", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-recreate", map[int32]pendingRow{
		0: {phase: types.InstancePhaseCreating, op: types.InstanceOperationUpdate, step: "GangSurgeTarget", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Surge", pods: 2, serving: 2},
		2: {phase: types.InstancePhaseReady, pods: 2, serving: 2},
	}},
	{"two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-recreate", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
}

func init() {
	pendingEnds = append(pendingEnds, pendingEndsGenPreempt...)
}

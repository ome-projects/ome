package replay_test

// The gen-node family's rows of the roll budget table. Nothing surges
// while a node is down, so the live pods never exceed the count. The
// serving minimum is the count less the Instances the stopped node took:
// three, two, one or none of four Instances of one pod, and one or none of
// two Instances of one pod. This table counts an Instance by its routed
// pod, so it reads a gang as serving while its leader does, also when its
// worker is lost. The stopped-node table counts gangs whole. A row at 0
// holds no serving minimum: the stopped node holds a pod of every
// Instance, or a member of both gangs.
//
// The rows stand in one table for each picture of the stopped node.

// The stopped node holds the pod of one of four Instances of one pod.
var rollBudgetGenNodeFourInstancesOneLost = []rollBudget{
	{"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-auto", 4, 3},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-never", 4, 3},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-auto", 4, 3},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-never", 4, 3},
	{"node-notready-four-instances-one-lost-names-freed-rp-none-mig-auto", 4, 3},
	{"node-notready-four-instances-one-lost-names-freed-rp-none-mig-never", 4, 3},
	{"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-auto", 4, 3},
	{"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-never", 4, 3},
}

// The stopped node holds the pods of two of four Instances of one pod.
var rollBudgetGenNodeFourInstancesTwoLost = []rollBudget{
	{"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-auto", 4, 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-never", 4, 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-auto", 4, 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-never", 4, 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-none-mig-auto", 4, 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-none-mig-never", 4, 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-auto", 4, 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-never", 4, 2},
}

// The stopped node holds the pods of three of four Instances of one pod.
var rollBudgetGenNodeFourInstancesThreeLost = []rollBudget{
	{"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-auto", 4, 1},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-never", 4, 1},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-auto", 4, 1},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-never", 4, 1},
	{"node-notready-four-instances-three-lost-names-freed-rp-none-mig-auto", 4, 1},
	{"node-notready-four-instances-three-lost-names-freed-rp-none-mig-never", 4, 1},
	{"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-auto", 4, 1},
	{"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-never", 4, 1},
}

// The stopped node holds the pods of all four Instances of one pod.
var rollBudgetGenNodeFourInstancesFourLost = []rollBudget{
	{"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-auto", 4, 0},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-never", 4, 0},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-auto", 4, 0},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-never", 4, 0},
	{"node-notready-four-instances-four-lost-names-freed-rp-none-mig-auto", 4, 0},
	{"node-notready-four-instances-four-lost-names-freed-rp-none-mig-never", 4, 0},
	{"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-auto", 4, 0},
	{"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-never", 4, 0},
}

// Two gangs of a leader and one worker. The stopped node holds both leaders.
var rollBudgetGenNodeTwoGangsBothLeadersLost = []rollBudget{
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-auto", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-never", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-auto", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-never", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-auto", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-never", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-auto", 2, 0},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-never", 2, 0},
}

// Two gangs of a leader and one worker. The stopped node holds the leader of one gang and the worker of the other.
var rollBudgetGenNodeTwoGangsLeaderWorkerLost = []rollBudget{
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-auto", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-never", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-auto", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-never", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-auto", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-never", 2, 1},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-auto", 2, 0},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-never", 2, 0},
}

// Two Instances of one pod. The stopped node holds one pod.
var rollBudgetGenNodeTwoInstancesOneLost = []rollBudget{
	{"node-notready-two-instances-one-lost-kubelet-back-default-policies", 2, 1},
	{"node-notready-two-instances-one-lost-names-freed-default-policies", 2, 1},
}

// Two Instances of one pod. The stopped node holds both pods.
var rollBudgetGenNodeTwoInstancesTwoLost = []rollBudget{
	{"node-notready-two-instances-two-lost-kubelet-back-default-policies", 2, 0},
	{"node-notready-two-instances-two-lost-names-freed-default-policies", 2, 0},
}

func init() {
	for _, rows := range [][]rollBudget{
		rollBudgetGenNodeFourInstancesOneLost,
		rollBudgetGenNodeFourInstancesTwoLost,
		rollBudgetGenNodeFourInstancesThreeLost,
		rollBudgetGenNodeFourInstancesFourLost,
		rollBudgetGenNodeTwoGangsBothLeadersLost,
		rollBudgetGenNodeTwoGangsLeaderWorkerLost,
		rollBudgetGenNodeTwoInstancesOneLost,
		rollBudgetGenNodeTwoInstancesTwoLost,
	} {
		rollBudgetScenarios = append(rollBudgetScenarios, rows...)
	}
}

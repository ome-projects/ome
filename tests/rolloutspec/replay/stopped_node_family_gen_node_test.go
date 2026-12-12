package replay_test

// Rows of the stopped-node table. Each walk places the pods of one
// Component on two nodes and stops one node. Where the scheduler puts the
// pods decides how many the node holds, so the walks stage every count. Of
// four Instances of one pod the stopped node holds one, two, three or all
// four. Of two Instances of one pod it holds one or both. Of two gangs of
// a leader and one worker it holds one member of each, so it takes both.
// No walk stages a node that holds one whole gang.
//
// The rows stand in one table for each picture of the stopped node.

// The stopped node holds the pod of one of four Instances of one pod.
var stoppedNodeGenNodeFourInstancesOneLost = []stoppedNodeWalk{
	{"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-auto", 1},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-never", 1},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-auto", 1},
	{"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-never", 1},
	{"node-notready-four-instances-one-lost-names-freed-rp-none-mig-auto", 1},
	{"node-notready-four-instances-one-lost-names-freed-rp-none-mig-never", 1},
	{"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-auto", 1},
	{"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-never", 1},
}

// The stopped node holds the pods of two of four Instances of one pod.
var stoppedNodeGenNodeFourInstancesTwoLost = []stoppedNodeWalk{
	{"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-auto", 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-never", 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-auto", 2},
	{"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-never", 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-none-mig-auto", 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-none-mig-never", 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-auto", 2},
	{"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-never", 2},
}

// The stopped node holds the pods of three of four Instances of one pod.
var stoppedNodeGenNodeFourInstancesThreeLost = []stoppedNodeWalk{
	{"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-auto", 3},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-never", 3},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-auto", 3},
	{"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-never", 3},
	{"node-notready-four-instances-three-lost-names-freed-rp-none-mig-auto", 3},
	{"node-notready-four-instances-three-lost-names-freed-rp-none-mig-never", 3},
	{"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-auto", 3},
	{"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-never", 3},
}

// The stopped node holds the pods of all four Instances of one pod.
var stoppedNodeGenNodeFourInstancesFourLost = []stoppedNodeWalk{
	{"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-auto", 4},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-never", 4},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-auto", 4},
	{"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-never", 4},
	{"node-notready-four-instances-four-lost-names-freed-rp-none-mig-auto", 4},
	{"node-notready-four-instances-four-lost-names-freed-rp-none-mig-never", 4},
	{"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-auto", 4},
	{"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-never", 4},
}

// Two gangs of a leader and one worker. The stopped node holds both leaders.
var stoppedNodeGenNodeTwoGangsBothLeadersLost = []stoppedNodeWalk{
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-auto", 2},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-never", 2},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-auto", 2},
	{"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-never", 2},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-auto", 2},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-never", 2},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-auto", 2},
	{"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-never", 2},
}

// Two gangs of a leader and one worker. The stopped node holds the leader of one gang and the worker of the other.
var stoppedNodeGenNodeTwoGangsLeaderWorkerLost = []stoppedNodeWalk{
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-auto", 2},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-never", 2},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-auto", 2},
	{"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-never", 2},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-auto", 2},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-never", 2},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-auto", 2},
	{"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-never", 2},
}

// Two Instances of one pod. The stopped node holds one pod.
var stoppedNodeGenNodeTwoInstancesOneLost = []stoppedNodeWalk{
	{"node-notready-two-instances-one-lost-kubelet-back-default-policies", 1},
	{"node-notready-two-instances-one-lost-names-freed-default-policies", 1},
}

// Two Instances of one pod. The stopped node holds both pods.
var stoppedNodeGenNodeTwoInstancesTwoLost = []stoppedNodeWalk{
	{"node-notready-two-instances-two-lost-kubelet-back-default-policies", 2},
	{"node-notready-two-instances-two-lost-names-freed-default-policies", 2},
}

func init() {
	for _, rows := range [][]stoppedNodeWalk{
		stoppedNodeGenNodeFourInstancesOneLost,
		stoppedNodeGenNodeFourInstancesTwoLost,
		stoppedNodeGenNodeFourInstancesThreeLost,
		stoppedNodeGenNodeFourInstancesFourLost,
		stoppedNodeGenNodeTwoGangsBothLeadersLost,
		stoppedNodeGenNodeTwoGangsLeaderWorkerLost,
		stoppedNodeGenNodeTwoInstancesOneLost,
		stoppedNodeGenNodeTwoInstancesTwoLost,
	} {
		stoppedNodeWalks = append(stoppedNodeWalks, rows...)
	}
}

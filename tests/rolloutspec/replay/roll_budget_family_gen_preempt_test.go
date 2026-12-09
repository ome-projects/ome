// The gen-preempt family's rows of the table, written from the walks' facts.

package replay_test

// The preemption walks: the scheduler takes one pod for a higher-priority
// pod and every node is closed to the service until the nodes open again,
// or to the end of the walk. The ceiling is the count plus the surge of
// one where a push surges, the raised count under a scale-up, else the
// count. The serving minimum is the count less the Instance the
// preemption took and less the one a drain-first roll has out beside it:
// while a new pod waits for a node, nothing that serves is taken down.

// At rest: nothing rolls.
var rollBudgetScenariosGenPreemptAtRest = []rollBudget{
	{"four-instances-pod-preempted-at-rest-nodes-reopen-policy-none", 4, 3},
	{"four-instances-pod-preempted-at-rest-nodes-stay-closed-policy-none", 4, 3},
	{"four-instances-pod-preempted-at-rest-nodes-reopen-policy-recreate", 4, 3},
	{"four-instances-pod-preempted-at-rest-nodes-stay-closed-policy-recreate", 4, 3},
	{"two-gangs-leader-preempted-at-rest-nodes-reopen-policy-none", 2, 1},
	{"two-gangs-leader-preempted-at-rest-nodes-stay-closed-policy-none", 2, 1},
	{"two-gangs-leader-preempted-at-rest-nodes-reopen-policy-recreate", 2, 1},
	{"two-gangs-leader-preempted-at-rest-nodes-stay-closed-policy-recreate", 2, 1},
}

// As the first new pod of a push is bound to its node.
var rollBudgetScenariosGenPreemptFirstNewPod = []rollBudget{
	{"four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-none", 5, 4},
	{"four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-none", 4, 3},
	{"four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-none", 5, 4},
	{"four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-none", 4, 3},
	{"four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-recreate", 5, 4},
	{"four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-recreate", 4, 3},
	{"four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-recreate", 5, 4},
	{"four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-recreate", 4, 3},
	{"two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-none", 3, 1},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-none", 2, 1},
	{"two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-none", 3, 1},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-none", 2, 1},
	{"two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-recreate", 3, 1},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-recreate", 2, 1},
	{"two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-recreate", 3, 1},
	{"two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-recreate", 2, 1},
}

// Five seconds after an operation lands: a rollback, a strategy switch, a
// runtime edit or a scale.
var rollBudgetScenariosGenPreemptOperation = []rollBudget{
	{"four-instances-rollback-old-pod-preempted-nodes-reopen", 5, 3},
	{"four-instances-switch-to-recreate-new-pod-preempted-nodes-reopen", 5, 3},
	{"four-instances-runtime-edit-new-pod-preempted-nodes-reopen", 5, 4},
	{"four-instances-scale-to-three-pod-preempted-nodes-reopen", 4, 2},
	{"four-instances-scale-to-five-pod-preempted-nodes-reopen", 5, 3},
	{"two-gangs-rollback-old-leader-preempted-nodes-reopen", 3, 1},
	{"two-gangs-switch-to-recreate-new-leader-preempted-nodes-reopen", 3, 1},
	{"two-gangs-runtime-edit-new-leader-preempted-nodes-reopen", 3, 2},
	{"two-gangs-scale-to-one-leader-preempted-nodes-reopen", 2, 0},
	{"two-gangs-scale-to-three-leader-preempted-nodes-reopen", 3, 1},
}

// The nodes close in the middle of a roll and no pod of the Component is
// taken: the scheduler took a pod of another Component of the service.
var rollBudgetScenariosGenPreemptNodesClosed = []rollBudget{
	{"two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-none", 3, 2},
	{"two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-none", 2, 1},
	{"two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-none", 3, 2},
	{"two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-none", 2, 1},
	{"two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-recreate", 3, 2},
	{"two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-recreate", 2, 1},
	{"two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-recreate", 3, 2},
	{"two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-recreate", 2, 1},
}

// The same pushes and the switch in the order where one controller pass
// lists the preempted pod stopped before it is gone. The engine then
// counts the rebuilt Instance as not serving for a minute after its pod
// turns Ready and starts no other Instance meanwhile. The ceiling and the
// serving minimum are those of the walk where no pass lists the pod.
var rollBudgetScenariosGenPreemptSeenStopped = []rollBudget{
	{"four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-none", 4, 3},
	{"four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-recreate", 4, 3},
	{"four-instances-surge-push-new-pod-preempted-seen-stopped-policy-none", 5, 4},
	{"four-instances-surge-push-new-pod-preempted-seen-stopped-policy-recreate", 5, 4},
	{"two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-none", 2, 1},
	{"two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-recreate", 2, 1},
	{"four-instances-switch-to-recreate-new-pod-preempted-seen-stopped", 5, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPreemptAtRest...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPreemptFirstNewPod...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPreemptOperation...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPreemptNodesClosed...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPreemptSeenStopped...)
}

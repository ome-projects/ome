// The gen-evict family's rows of the table, written from the walks' facts.

package replay_test

// The single-eviction walks: one pod evicted through the Eviction API, in
// three tables by the moment of the eviction. The ceiling is the count
// plus the surge of one where a push surges, the raised count under a
// scale-up, else the count. The serving minimum is the count less the
// Instance the eviction took and less the one a drain-first roll or a
// scale-down has out beside it.

// At rest: nothing rolls.
var rollBudgetScenariosGenEvictAtRest = []rollBudget{
	{"four-instances-pod-evicted-once-at-rest-policy-none", 4, 3},
	{"four-instances-pod-evicted-once-at-rest-recreate-on-restart", 4, 3},
	{"two-gangs-leader-evicted-once-at-rest-policy-none", 2, 1},
	{"two-gangs-worker-evicted-once-at-rest-policy-none", 2, 2},
	{"two-gangs-leader-evicted-once-at-rest-recreate-on-restart", 2, 1},
	{"two-gangs-worker-evicted-once-at-rest-recreate-on-restart", 2, 1},
}

// As the first new pod of a push appears.
var rollBudgetScenariosGenEvictFirstNewPod = []rollBudget{
	{"four-instances-surge-push-new-pod-evicted-as-it-appears-policy-none", 5, 4},
	{"four-instances-recreate-push-new-pod-evicted-as-it-appears-policy-none", 4, 3},
	{"four-instances-surge-push-new-pod-evicted-as-it-appears-recreate-on-restart", 5, 4},
	{"four-instances-recreate-push-new-pod-evicted-as-it-appears-recreate-on-restart", 4, 3},
	{"two-gangs-surge-push-leader-evicted-as-the-new-gang-appears-policy-none", 3, 1},
	{"two-gangs-recreate-push-new-leader-evicted-as-it-appears-policy-none", 2, 1},
	{"two-gangs-surge-push-leader-evicted-as-the-new-gang-appears-recreate-on-restart", 3, 1},
	{"two-gangs-recreate-push-new-leader-evicted-as-it-appears-recreate-on-restart", 2, 1},
}

// As an operation lands: a rollback, a strategy switch, a runtime edit or
// a scale.
var rollBudgetScenariosGenEvictOperation = []rollBudget{
	{"four-instances-rollback-pod-evicted-in-the-same-pass", 5, 3},
	{"four-instances-rollback-pod-evicted-in-the-same-pass-and-once-more", 5, 3},
	{"four-instances-rollback-pod-evicted-a-pass-later", 5, 3},
	{"four-instances-rollback-pod-evicted-a-pass-later-and-once-more", 5, 3},
	// The eviction uses the one allowed outage while the replacement starts.
	{"four-instances-switch-to-recreate-pod-evicted-in-the-same-pass", 5, 3},
	{"four-instances-switch-to-recreate-pod-evicted-in-the-same-pass-and-last-new-pod", 5, 3},
	{"four-instances-switch-to-recreate-pod-evicted-a-pass-later", 5, 2},
	{"four-instances-switch-to-recreate-pod-evicted-a-pass-later-and-last-new-pod", 5, 2},
	{"four-instances-runtime-edit-pod-evicted-in-the-same-pass", 5, 3},
	{"four-instances-runtime-edit-pod-evicted-in-the-same-pass-and-once-more", 5, 3},
	{"four-instances-runtime-edit-pod-evicted-a-pass-later", 5, 3},
	{"four-instances-runtime-edit-pod-evicted-a-pass-later-and-once-more", 5, 3},
	{"four-instances-scale-to-three-pod-evicted-in-the-same-pass", 4, 3},
	{"four-instances-scale-to-three-pod-evicted-in-the-same-pass-and-once-more", 4, 2},
	{"four-instances-scale-to-three-pod-evicted-a-pass-later", 4, 2},
	{"four-instances-scale-to-three-pod-evicted-a-pass-later-and-once-more", 4, 2},
	{"four-instances-scale-to-five-pod-evicted-in-the-same-pass", 5, 3},
	{"four-instances-scale-to-five-pod-evicted-a-pass-later", 5, 3},
	{"four-instances-switch-to-recreate-last-pod-evicted-as-it-starts", 5, 3},
	{"four-instances-switch-to-recreate-last-pod-evicted-as-it-starts-and-once-more", 5, 3},
	{"four-instances-switch-to-recreate-pod-evicted-again-between-two-recreations", 5, 3},
	{"four-instances-switch-to-recreate-pod-evicted-between-two-recreations", 5, 3},
	{"four-instances-scale-to-five-pod-evicted-after-the-new-instance-serves", 5, 4},
	{"two-gangs-rollback-leader-evicted-in-the-same-pass", 3, 1},
	{"two-gangs-rollback-leader-evicted-in-the-same-pass-and-once-more", 3, 1},
	{"two-gangs-rollback-leader-evicted-a-pass-later", 3, 1},
	{"two-gangs-rollback-leader-evicted-a-pass-later-and-once-more", 3, 1},
	{"two-gangs-switch-to-recreate-leader-evicted-in-the-same-pass", 3, 1},
	{"two-gangs-switch-to-recreate-leader-evicted-in-the-same-pass-and-at-the-end", 3, 1},
	{"two-gangs-switch-to-recreate-leader-evicted-a-pass-later", 3, 0},
	{"two-gangs-switch-to-recreate-leader-evicted-a-pass-later-and-at-the-end", 3, 0},
	{"two-gangs-runtime-edit-leader-evicted-in-the-same-pass", 3, 1},
	{"two-gangs-runtime-edit-leader-evicted-in-the-same-pass-and-once-more", 3, 1},
	{"two-gangs-runtime-edit-leader-evicted-a-pass-later", 3, 1},
	{"two-gangs-runtime-edit-leader-evicted-a-pass-later-and-once-more", 3, 1},
	{"two-gangs-scale-to-one-leader-evicted-in-the-same-pass", 2, 1},
	{"two-gangs-scale-to-one-leader-evicted-in-the-same-pass-and-once-more", 2, 0},
	{"two-gangs-scale-to-one-leader-evicted-a-pass-later", 2, 0},
	{"two-gangs-scale-to-one-leader-evicted-a-pass-later-and-once-more", 2, 0},
	{"two-gangs-scale-to-three-leader-evicted-in-the-same-pass", 3, 1},
	{"two-gangs-scale-to-three-leader-evicted-a-pass-later", 3, 1},
	{"two-gangs-switch-to-recreate-leader-evicted-after-the-roll", 3, 1},
	{"two-gangs-switch-to-recreate-leader-evicted-after-the-roll-and-once-more", 3, 1},
	{"two-gangs-scale-to-three-leader-evicted-after-the-new-gang-serves", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenEvictAtRest...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenEvictFirstNewPod...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenEvictOperation...)
}

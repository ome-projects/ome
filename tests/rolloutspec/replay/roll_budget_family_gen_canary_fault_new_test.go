package replay_test

// The gen-canary-fault-new family's rows of the roll-budget table: a canary
// whose first new pod breaks under a canary step.
var rollBudgetScenariosGenCanaryFaultNew = []rollBudget{
	// A canary whose first new pod breaks: the ceiling is the count plus the
	// surge budget, since the broken replacement stands beside its source
	// until it is given up or passes. A pod that never serves leaves the
	// serving minimum at the count; a pod that served and then dies, or a
	// runner that exits once after Ready, takes its Instance out of rotation
	// until it is back, so the minimum is the count less one.
	{"eight-instances-canary-dies-at-start-rollback", 9, 8},
	{"eight-instances-canary-dies-at-start-rollback-policy-recreate", 9, 8},
	{"eight-instances-canary-dies-at-start-fix-push", 9, 8},
	{"eight-instances-canary-dies-at-start-fix-push-policy-recreate", 9, 8},
	{"eight-instances-canary-cannot-pull-rollback", 9, 8},
	{"eight-instances-canary-cannot-pull-rollback-policy-recreate", 9, 8},
	{"eight-instances-canary-cannot-pull-fix-push", 9, 8},
	{"eight-instances-canary-cannot-pull-fix-push-policy-recreate", 9, 8},
	{"eight-instances-canary-key-missing-rollback", 9, 8},
	{"eight-instances-canary-key-missing-fix-push", 9, 8},
	{"eight-instances-canary-never-ready-rollback", 9, 8},
	{"eight-instances-canary-never-ready-fix-push", 9, 8},
	{"eight-instances-canary-dies-in-the-pause-rollback", 9, 7},
	{"eight-instances-canary-dies-in-the-pause-rollback-policy-recreate", 9, 7},
	{"eight-instances-canary-dies-in-the-pause-rollback-surge-two", 10, 7},
	{"eight-instances-canary-dies-in-the-pause-rollback-surge-two-policy-recreate", 10, 7},
	{"eight-instances-canary-dies-in-the-pause-fix-push", 9, 7},
	{"eight-instances-canary-dies-in-the-pause-fix-push-policy-recreate", 9, 7},
	{"eight-instances-canary-dies-in-the-pause-fix-push-surge-two", 10, 7},
	{"eight-instances-canary-dies-in-the-pause-fix-push-surge-two-policy-recreate", 10, 7},
	{"eight-instances-canary-dies-after-the-pause-rollback", 9, 7},
	{"eight-instances-canary-dies-after-the-pause-rollback-policy-recreate", 9, 7},
	{"eight-instances-canary-dies-after-the-pause-rollback-surge-two", 10, 7},
	{"eight-instances-canary-dies-after-the-pause-rollback-surge-two-policy-recreate", 10, 7},
	{"eight-instances-canary-dies-after-the-pause-fix-push", 9, 7},
	{"eight-instances-canary-dies-after-the-pause-fix-push-policy-recreate", 9, 7},
	{"eight-instances-canary-dies-after-the-pause-fix-push-surge-two", 10, 7},
	{"eight-instances-canary-dies-after-the-pause-fix-push-surge-two-policy-recreate", 10, 7},
	{"eight-instances-canary-cannot-pull-then-pulls-completes", 9, 8},
	{"eight-instances-canary-key-missing-then-back-completes", 9, 8},
	{"eight-instances-canary-never-ready-then-passes-completes", 9, 8},
	{"eight-instances-canary-unplaceable-then-placed-completes", 9, 8},
	{"eight-instances-canary-runner-exits-once-at-start-completes", 9, 8},
	{"eight-instances-canary-runner-exits-once-at-start-completes-policy-recreate", 9, 8},
	{"eight-instances-canary-runner-exits-once-after-ready-completes", 9, 7},
	{"eight-instances-canary-runner-exits-once-after-ready-completes-policy-recreate", 9, 7},
	{"eight-instances-canary-unplaceable-stays-waiting", 9, 8},
	{"eight-instances-canary-key-missing-stays-waiting", 9, 8},
	{"two-gangs-canary-dies-at-start-rollback", 3, 2},
	{"two-gangs-canary-dies-at-start-fix-push", 3, 2},
	{"two-gangs-canary-cannot-pull-rollback", 3, 2},
	{"two-gangs-canary-cannot-pull-fix-push", 3, 2},
	{"two-gangs-canary-key-missing-rollback", 3, 2},
	{"two-gangs-canary-key-missing-fix-push", 3, 2},
	{"two-gangs-canary-never-ready-rollback", 3, 2},
	{"two-gangs-canary-never-ready-fix-push", 3, 2},
	{"two-gangs-canary-dies-in-the-pause-rollback", 3, 1},
	{"two-gangs-canary-dies-in-the-pause-fix-push", 3, 1},
	{"two-gangs-canary-cannot-pull-then-pulls-completes", 3, 2},
	{"two-gangs-canary-key-missing-then-back-completes", 3, 2},
	{"two-gangs-canary-never-ready-then-passes-completes", 3, 2},
	{"two-gangs-canary-unplaceable-then-placed-completes", 3, 2},
	{"two-gangs-canary-runner-exits-once-at-start-completes", 3, 2},
	{"two-gangs-canary-runner-exits-once-at-start-completes-policy-recreate", 3, 2},
	{"two-gangs-canary-runner-exits-once-after-ready-completes", 3, 1},
	{"two-gangs-canary-runner-exits-once-after-ready-completes-policy-recreate", 3, 1},
	{"two-gangs-canary-unplaceable-stays-waiting", 3, 2},
	{"two-gangs-canary-key-missing-stays-waiting", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCanaryFaultNew...)
}

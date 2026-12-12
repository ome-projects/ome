package replay_test

// All eight engines serve before the break. The broken engine can then take
// one out of service. RecreatePod builds no pod beside the one it drains,
// so the walk never runs more than its eight.
var rollBudgetScenariosGenCanaryBrokenStable = []rollBudget{
	{"gen-canary-broken-stable-crash-start-rollback-mid-auto-none", 8, 7},
	{"gen-canary-broken-stable-crash-start-rollback-late-manual-rp-recreate", 8, 7},
	{"gen-canary-broken-stable-crash-load-rollback-final-manual-rp-recreate", 8, 7},
	{"gen-canary-broken-stable-crash-load-rollback-final-moved-manual-rp-recreate", 8, 7},
	{"gen-canary-broken-stable-configkey-kept-rollback-after-timeout-none", 8, 7},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCanaryBrokenStable...)
}

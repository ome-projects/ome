// The gen-crashloop-idle family's rows of the table, written from the walks' facts.

package replay_test

// The crash-at-rest walks: nothing is pushed, so the most Instances' worth of
// live pods is the count, and the one Instance the crash took is the only
// one out of service until its rebuilt pods serve.
var rollBudgetScenariosGenCrashloopIdle = []rollBudget{
	{"four-instances-crashing-at-start-at-rest-rebuilt-under-recreate-instance", 4, 3},
	{"four-instances-crashing-after-load-at-rest-rebuilt-under-recreate-instance", 4, 3},
	{"two-gangs-leader-crashing-at-start-at-rest-rebuilt-under-recreate-instance", 2, 1},
	{"two-gangs-leader-crashing-after-load-at-rest-rebuilt-under-recreate-instance", 2, 1},
	{"four-instances-highest-instance-broken-by-a-crash-at-every-start-rebuilt-by-the-repair", 4, 3},
	{"two-gangs-highest-instance-broken-by-a-crash-at-every-start-rebuilt-by-the-repair", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCrashloopIdle...)
}

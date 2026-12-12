// The gen-fault-edit family's rows of the table, written from the walks' facts.

package replay_test

// The plain runtime-edit walks: the ceiling is the count plus the surge
// allowance, the serving minimum the count less the drain allowance.
var rollBudgetScenariosGenFaultEdit = []rollBudget{
	{"four-instances-runtime-edit-surge-rolls-every-instance", 5, 4},
	{"four-instances-runtime-edit-recreate-rolls-every-instance", 4, 3},
	{"two-gangs-runtime-edit-surge-rolls-every-gang", 3, 2},
	{"two-gangs-runtime-edit-recreate-rolls-every-gang", 2, 1},
	{"two-instances-runtime-edit-surge-rolls-every-instance", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenFaultEdit...)
}

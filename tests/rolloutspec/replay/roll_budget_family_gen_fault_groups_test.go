package replay_test

// Each new pod must serve before the old one leaves. Only one extra pod can run.
var rollBudgetsGenFaultGroups = []rollBudget{
	{"gen-fault-groups-eight-engines-surge-one", 9, 8},
	{"gen-fault-groups-two-routers-after-engine-surge-one", 3, 2},
	{"gen-fault-groups-two-routers-first-surge-one", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetsGenFaultGroups...)
}

package replay_test

// The gang that fails must follow the new runtime in the same repair.
var editDuringRepairScenariosGenRuntimeEditsBatch2 = []editDuringRepair{
	{scenario: "gen-runtime-edits-two-gangs-recreate-crash-then-image-edit", instance: 1, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}, members: 2},
}

func init() {
	editDuringRepairScenarios = append(editDuringRepairScenarios, editDuringRepairScenariosGenRuntimeEditsBatch2...)
}

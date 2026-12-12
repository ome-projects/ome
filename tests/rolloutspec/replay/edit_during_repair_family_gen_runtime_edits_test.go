// The gen-runtime-edits family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds in which the runtime is
// edited while the repair of a broken Instance is open: Instance 3 of four
// single pods, gang 1 of two gangs. The repair is recorded once, before the
// edit, and the engine says once that the repair follows the edit.
var editDuringRepairScenariosGenRuntimeEdits = []editDuringRepair{
	{scenario: "four-instances-in-place-crash-at-start-then-env-edit-as-the-rebuilt-pod-starts", instance: 3, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "four-instances-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-pod-starts", instance: 3, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "two-gangs-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-gang-starts", instance: 1, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}, members: 2},
}

func init() {
	editDuringRepairScenarios = append(editDuringRepairScenarios, editDuringRepairScenariosGenRuntimeEdits...)
}

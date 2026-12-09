// The gen-runtime-edit-repair family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds in which the runtime is
// edited while the repair of Instance 2 is open. The repair is recorded
// once, before the edit, and the engine says once that the repair follows
// the edit.
var editDuringRepairScenariosGenRuntimeEditRepair = []editDuringRepair{
	{scenario: "three-instances-in-place-crash-after-load-then-env-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-in-place-crash-after-load-then-image-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-in-place-crash-at-start-then-env-edit-policy-none", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-in-place-crash-at-start-then-env-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-in-place-crash-at-start-then-image-edit-policy-none", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-in-place-crash-at-start-then-image-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-recreate-crash-after-load-then-runtime-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-recreate-crash-at-start-then-runtime-edit-policy-none", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-recreate-crash-at-start-then-runtime-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-surge-crash-after-load-then-runtime-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-surge-crash-at-start-then-runtime-edit-policy-none", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
	{scenario: "three-instances-surge-crash-at-start-then-runtime-edit-recreate-on-restart", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}},
}

func init() {
	editDuringRepairScenarios = append(editDuringRepairScenarios, editDuringRepairScenariosGenRuntimeEditRepair...)
}

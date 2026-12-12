package replay_test

// These limits count the single-pod engines that serve during each change.
var rollBudgetScenariosGenRuntimeEditsBatch2SinglePods = []rollBudget{
	{"gen-runtime-edits-four-engines-env-after-the-last-pod-is-patched", 4, 3},
	{"gen-runtime-edits-four-engines-in-place-push-then-image-edit-at-rotating-first-new-pod", 4, 3},
	{"gen-runtime-edits-four-engines-in-place-scale-four-to-five", 5, 4},
	{"gen-runtime-edits-four-engines-in-place-image-edit-at-idle", 4, 3},
	{"gen-runtime-edits-four-engines-recreate-crash-repair-at-idle", 4, 3},
	{"gen-runtime-edits-four-engines-recreate-push-at-idle", 4, 3},
	{"gen-runtime-edits-four-engines-recreate-still-at-idle", 4, 4},
	{"gen-runtime-edits-four-engines-recreate-image-edit-at-idle", 4, 3},
}

// Each walk runs one side of a three-engine, three-decoder service.
var rollBudgetScenariosGenRuntimeEditsBatch2ThreePods = []rollBudget{
	{"gen-runtime-edits-three-decoders-in-place-still-at-idle", 3, 3},
	{"gen-runtime-edits-three-decoders-recreate-push-at-idle", 3, 2},
	{"gen-runtime-edits-three-decoders-recreate-still-at-idle", 3, 3},
	{"gen-runtime-edits-three-engines-in-place-still-at-idle", 3, 3},
	{"gen-runtime-edits-three-engines-recreate-crash-repair-at-idle", 3, 2},
	{"gen-runtime-edits-three-engines-recreate-push-at-idle", 3, 2},
}

// Each Instance has one leader and one worker.
var rollBudgetScenariosGenRuntimeEditsBatch2Gangs = []rollBudget{
	{"gen-runtime-edits-two-gangs-in-place-crash-repair-at-idle", 2, 1},
	{"gen-runtime-edits-two-gangs-in-place-held-then-image-edit", 2, 1},
	{"gen-runtime-edits-two-gangs-in-place-still-at-idle", 2, 2},
	{"gen-runtime-edits-two-gangs-in-place-width-one-to-two-at-idle", 2, 1},
	{"gen-runtime-edits-two-gangs-recreate-crash-then-image-edit", 2, 1},
	{"gen-runtime-edits-two-gangs-recreate-held-then-image-edit", 2, 1},
	{"gen-runtime-edits-two-gangs-recreate-push-at-idle", 2, 1},
	{"gen-runtime-edits-two-gangs-recreate-width-one-to-two-at-idle", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditsBatch2SinglePods...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditsBatch2ThreePods...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditsBatch2Gangs...)
}

package replay_test

// Count the pods OME creates before and after the runtime changes.
var runtimeEditMomentScenariosGenRuntimeEditsBatch2 = []runtimeEditMoment{
	{"gen-runtime-edits-four-engines-env-after-the-last-pod-is-patched", 0, 0, 4},
	{"gen-runtime-edits-two-gangs-recreate-crash-then-image-edit", 2, 0, 4},
	{"gen-runtime-edits-four-engines-recreate-image-edit-at-idle", 0, 0, 4},
}

func init() {
	runtimeEditMomentScenarios = append(runtimeEditMomentScenarios, runtimeEditMomentScenariosGenRuntimeEditsBatch2...)
}

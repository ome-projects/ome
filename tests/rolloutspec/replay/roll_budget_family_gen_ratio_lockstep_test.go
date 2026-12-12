package replay_test

// One Instance patches in place at a time, so the roll never runs more
// pods than its count and never serves fewer than its count less one.
var rollBudgetsGenRatioLockstep = []rollBudget{
	{"gen-ratio-lockstep-four-instances-in-place-annotation-push", 4, 3},
	{"gen-ratio-lockstep-eight-instances-in-place-annotation-push", 8, 7},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetsGenRatioLockstep...)
}

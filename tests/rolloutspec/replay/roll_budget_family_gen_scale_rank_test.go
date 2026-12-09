package replay_test

// Engine 1 keeps serving while the failed update and readiness loss reduce capacity.
var rollBudgetScenariosGenScaleRank = []rollBudget{
	{"gen-scale-rank-three-instances-recreate-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-with-two-out-of-rotation-scaled-down-to-two", 3, 1},
	{"gen-scale-rank-three-instances-recreate-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-with-two-out-of-rotation-scaled-down-to-two", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenScaleRank...)
}

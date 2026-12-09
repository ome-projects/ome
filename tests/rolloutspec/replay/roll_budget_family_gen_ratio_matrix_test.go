package replay_test

// A drain-first side peaks at its count and stays above its minimum on
// all 8 walks (TestRollHoldsItsCeilingAndMinimum reads the pods).
var rollBudgetsGenRatioMatrix = []rollBudget{
	{"gen-ratio-matrix-eight-engines-recreate-one", 8, 7},
	{"gen-ratio-matrix-eight-decoders-recreate-one-slow", 8, 7},
	{"gen-ratio-matrix-six-engines-recreate-three", 6, 4},
	{"gen-ratio-matrix-two-decoders-recreate-one-slow", 2, 1},
	{"gen-ratio-matrix-six-engines-recreate-three-slow", 6, 4},
	{"gen-ratio-matrix-two-decoders-recreate-one", 2, 1},
	{"gen-ratio-matrix-six-engines-recreate-six", 6, 4},
	{"gen-ratio-matrix-two-decoders-recreate-two-slow", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetsGenRatioMatrix...)
}

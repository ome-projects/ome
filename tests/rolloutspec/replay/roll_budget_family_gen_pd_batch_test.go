// The gen-pd-batch family's rows of the budget table, written from the
// walks' facts. Each side rolls alone at its count, step and startup;
// the ceiling is the count and the minimum the count less the step.

package replay_test

var rollBudgetScenariosGenPdBatch = []rollBudget{
	{"gen-pd-batch-prefill-six-recreate-three-at-a-time-fast", 6, 3},
	{"gen-pd-batch-prefill-six-recreate-three-at-a-time-slow", 6, 3},
	{"gen-pd-batch-prefill-six-recreate-two-at-a-time-fast", 6, 4},
	{"gen-pd-batch-prefill-six-recreate-two-at-a-time-slow", 6, 4},
	{"gen-pd-batch-prefill-eight-recreate-three-at-a-time-fast", 8, 5},
	{"gen-pd-batch-prefill-eight-recreate-three-at-a-time-slow", 8, 5},
	{"gen-pd-batch-decode-two-recreate-one-at-a-time-fast", 2, 1},
	{"gen-pd-batch-decode-two-recreate-one-at-a-time-slow", 2, 1},
	{"gen-pd-batch-decode-four-recreate-one-at-a-time-fast", 4, 3},
	{"gen-pd-batch-decode-four-recreate-one-at-a-time-slow", 4, 3},
	{"gen-pd-batch-prefill-six-recreate-three-at-a-time-fast-rollback", 6, 3},
	{"gen-pd-batch-decode-two-recreate-one-at-a-time-slow-rollback", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPdBatch...)
}

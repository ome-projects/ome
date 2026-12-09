package replay_test

var rollBudgetsPairing = []rollBudget{
	{"pairing-four-grouped-instances-one-revision", 5, 4},
	{"pairing-one-grouped-instances-one-revision", 2, 1},
	{"pairing-one-grouped-slow-instances-one-revision", 2, 1},
	{"pairing-two-grouped-instances-one-revision", 3, 2},
	{"pairing-two-ungrouped-instances-one-revision", 3, 2},
	{"pairing-four-grouped-decoder-protocol-change", 5, 4},
	{"pairing-four-grouped-engine-protocol-change", 5, 4},
	{"pairing-one-grouped-decoder-protocol-change", 2, 1},
	{"pairing-one-grouped-decoder-slow-protocol-change", 2, 1},
	{"pairing-one-grouped-engine-protocol-change", 2, 1},
	{"pairing-one-grouped-engine-slow-protocol-change", 2, 1},
	{"pairing-two-grouped-decoder-protocol-change", 3, 2},
	{"pairing-two-grouped-engine-protocol-change", 3, 2},
	{"pairing-two-ungrouped-decoder-protocol-adopt", 3, 2},
	{"pairing-two-ungrouped-decoder-protocol-clear", 3, 2},
	{"pairing-two-ungrouped-engine-protocol-adopt", 3, 2},
	{"pairing-two-ungrouped-engine-protocol-change", 3, 2},
	{"pairing-two-ungrouped-engine-protocol-clear", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetsPairing...)
}

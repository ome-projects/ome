package replay_test

var rollBudgetScenariosGenPDGroupEdits = []rollBudget{
	{"gen-pd-group-edits-eight-surge-after-idle-edit", 9, 8},
	{"gen-pd-group-edits-fifteen-surge-after-idle-edit", 17, 15},
	{"gen-pd-group-edits-sixteen-surge-after-idle-edit", 18, 16},
	{"gen-pd-group-edits-twelve-recreate-after-idle-edit", 12, 10},
	{"gen-pd-group-edits-twelve-recreate-after-idle-edit-no-group", 12, 10},
	{"gen-pd-group-edits-eight-recreate-after-idle-edit", 8, 7},
	{"gen-pd-group-edits-eight-recreate-after-idle-edit-no-group", 8, 7},
	{"gen-pd-group-edits-twenty-recreate-after-idle-edit-no-group", 20, 18},
	{"gen-pd-group-edits-ten-recreate-after-idle-edit", 10, 9},
	{"gen-pd-group-edits-ten-recreate-after-idle-edit-no-group", 10, 9},
	{"gen-pd-group-edits-twenty-four-recreate-after-idle-edit", 24, 21},
	{"gen-pd-group-edits-thirty-recreate-after-idle-edit", 30, 27},
	{"gen-pd-group-edits-four-recreate-after-idle-edit-no-group", 4, 3},
	{"gen-pd-group-edits-fifteen-recreate-after-mid-roll-edit", 15, 13},
	{"gen-pd-group-edits-fifteen-decode-recreate-after-mid-roll-edit", 15, 13},
	{"gen-pd-group-edits-twenty-recreate-after-mid-roll-edit", 20, 18},
	{"gen-pd-group-edits-four-recreate-after-mid-roll-edit", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPDGroupEdits...)
}

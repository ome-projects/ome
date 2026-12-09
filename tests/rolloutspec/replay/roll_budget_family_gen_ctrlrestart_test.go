// The gen-ctrlrestart family's rows of the table, written from the walks' facts.

package replay_test

// The one-restart walks: a scale-down surges nothing, so the most Instances'
// worth of live pods is the starting count and the serving minimum is the new
// count once the tail has drained; a move builds its replacement beside the
// source whatever the strategy, so the walk peaks one over the count and the
// count keeps serving.
var rollBudgetScenariosGenCtrlrestart = []rollBudget{
	{"four-instances-scaled-down-to-two-the-manager-restarted-as-the-tail-drains", 4, 2},
	{"four-instances-recreate-scaled-down-to-two-manager-restart-as-the-tail-drains", 4, 2},
	{"two-gangs-recreate-scaled-down-to-one-manager-restart-as-the-last-gang-drains", 2, 1},
	{"four-instances-recreate-instance-zero-moved-manager-restart-while-the-move-runs", 5, 4},
	{"two-gangs-recreate-instance-zero-moved-manager-restart-while-the-move-runs", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCtrlrestart...)
}

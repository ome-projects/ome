// The gen-ctrlrestart family's rows of the table, written from the walks' facts.

package replay_test

// The one-restart walks of a manager restart under an operation whose
// strategy is dormant: the count lowered with the manager pod deleted once as
// the tail drains, and Instance 0 moved with the manager pod deleted once
// while the move runs, under SurgeThenDrain and under RecreatePod; every walk
// ends with every row Ready and serving at the count, with no operation open.
var rollEndScenariosGenCtrlrestart = []string{
	"four-instances-scaled-down-to-two-the-manager-restarted-as-the-tail-drains",
	"four-instances-recreate-scaled-down-to-two-manager-restart-as-the-tail-drains",
	"two-gangs-recreate-scaled-down-to-one-manager-restart-as-the-last-gang-drains",
	"four-instances-recreate-instance-zero-moved-manager-restart-while-the-move-runs",
	"two-gangs-recreate-instance-zero-moved-manager-restart-while-the-move-runs",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCtrlrestart...)
}

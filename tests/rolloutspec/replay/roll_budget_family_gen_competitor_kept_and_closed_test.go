// This file holds the gen-competitor-kept-and-closed family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-competitor-kept-and-closed push under RecreatePod or
// InPlaceIfPossible while a competing gang takes freed room and stays to the
// end of the walk. The refused gang finds no node and waits. Each row holds
// its walk to two limits. The first is a ceiling on the Instances' worth of
// live pods. The second is the fewest Instances that may serve once the set
// stood. Under a rebuild the ceiling is the count of 2, and the minimum is
// one gang under it.
var rollBudgetScenariosGenCompetitorKeptAndClosed = []rollBudget{
	{"kept-competitor-gangs-of-two-recreate-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-recreate-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-recreate-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-recreate-second-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-in-place-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-in-place-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-in-place-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-two-in-place-second-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-recreate-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-recreate-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-recreate-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-recreate-second-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-in-place-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-in-place-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-in-place-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-four-in-place-second-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-default-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-gang-scheduler", 2, 1},
	{"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-default-scheduler", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetitorKeptAndClosed...)
}

// The gen-rollout family's rows of the table, written from the walks' facts.

package replay_test

// The plain pushes of four single pods and of two gangs: the most Instances'
// worth of live pods each golden shows and the fewest Instances serving once
// the set stood, tightened to what the golden shows. A surge peaks the surge
// budget over the count and never serves fewer than the count; a drain-first
// roll never goes over the count and serves the count less its drain budget,
// which at two gangs with both allowed out at once is nothing for a tick.
var rollBudgetScenariosGenRollout = []rollBudget{
	{"four-instances-plain-annotation-push-surge-one-at-a-time", 5, 4},
	{"four-instances-plain-push-surge-one-at-a-time", 5, 4},
	{"four-instances-plain-push-surge-two-at-a-time", 6, 4},
	{"four-instances-plain-push-surge-twenty-five-percent", 5, 4},
	{"four-instances-plain-push-recreate-two-at-a-time", 4, 2},
	{"four-instances-plain-push-recreate-half-at-a-time", 4, 2},
	{"four-instances-plain-push-in-place-two-at-a-time", 4, 2},
	{"four-instances-plain-push-in-place-half-at-a-time", 4, 2},
	{"four-instances-plain-push-in-place-only-one-at-a-time", 4, 3},
	{"four-instances-plain-push-in-place-only-two-at-a-time", 4, 2},
	{"four-instances-plain-push-in-place-only-half-at-a-time", 4, 2},
	{"two-gangs-plain-push-surge-both-at-once", 4, 2},
	{"two-gangs-plain-push-surge-a-quarter-at-a-time", 3, 2},
	{"two-gangs-plain-push-recreate-both-at-once", 2, 0},
	{"two-gangs-plain-push-recreate-half-at-a-time", 2, 1},
	{"two-gangs-plain-push-in-place-rebuilds-both-gangs-at-once", 2, 0},
	{"two-gangs-plain-push-in-place-rebuilds-half-the-gangs-at-a-time", 2, 1},
	{"two-gangs-plain-push-in-place-only-rebuilds-both-gangs-at-once", 2, 0},
	{"two-gangs-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time", 2, 1},
	{"two-gangs-of-three-plain-push-surge-both-at-once", 4, 2},
	{"two-gangs-of-three-plain-push-surge-a-quarter-at-a-time", 3, 2},
	{"two-gangs-of-three-plain-push-recreate-both-at-once", 2, 0},
	{"two-gangs-of-three-plain-push-recreate-half-at-a-time", 2, 1},
	{"two-gangs-of-three-plain-push-in-place-rebuilds-each-gang", 2, 1},
	{"two-gangs-of-three-plain-push-in-place-rebuilds-both-gangs-at-once", 2, 0},
	{"two-gangs-of-three-plain-push-in-place-rebuilds-half-the-gangs-at-a-time", 2, 1},
	{"two-gangs-of-three-plain-push-in-place-only-rebuilds-each-gang", 2, 1},
	{"two-gangs-of-three-plain-push-in-place-only-rebuilds-both-gangs-at-once", 2, 0},
	{"two-gangs-of-three-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRollout...)
}

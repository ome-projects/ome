// The gen-stale-record family's rows of the table, written from the walks' facts.

package replay_test

// Every walk here runs SurgeThenDrain with maxSurge 1 and maxUnavailable 0.
//
// A push rolled back at the first new pod, on four single pods and on two
// gangs of a leader and a worker: at most one Instance more than the count
// stands, and the whole count serves, on every tick.
//
// A plain scale of four single pods and of two gangs: a scale-up never
// passes its target and never serves fewer than it started with, and a
// scale-down never passes the count it started with and never serves fewer
// than its target.
var rollBudgetScenariosGenStaleRecord = []rollBudget{
	{"four-instances-surge-one-at-a-time-rolled-back-at-the-first-new-pod", 5, 4},
	{"four-instances-surge-one-at-a-time-scaled-down-to-three", 4, 3},
	{"four-instances-surge-one-at-a-time-scaled-up-to-five", 5, 4},
	{"two-gangs-surge-one-at-a-time-rolled-back-at-the-first-new-pod", 3, 2},
	{"two-gangs-surge-one-at-a-time-rolled-back-at-the-first-new-pod-annotation-push", 3, 2},
	{"two-gangs-surge-one-at-a-time-scaled-down-to-one", 2, 1},
	{"two-gangs-surge-one-at-a-time-scaled-up-to-three", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenStaleRecord...)
}

// The gen-tight family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-tight push under SurgeThenDrain while every node is
// cordoned. The replacement gang finds no node until the nodes are
// uncordoned. Each row holds its walk to two limits. The first is the most
// Instances' worth of live pods the golden shows. The second is the fewest
// Instances serving once the set stood. A surge runs one gang's worth of
// pods over the count. Both gangs of the count serve at every tick, through
// the wait too.
var rollBudgetScenariosGenTightCordonSurge = []rollBudget{
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", 3, 2},
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler", 3, 2},
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler", 3, 2},
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler", 3, 2},
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler", 3, 2},
	{"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", 3, 2},
}

// These walks of gen-tight push under RecreatePod while every node is
// cordoned. The rebuilt gang finds no node until the nodes are uncordoned.
// Each row holds its walk to two limits. The first is the most Instances'
// worth of live pods the golden shows. The second is the fewest Instances
// serving once the set stood. A rebuild stays at the count with one gang
// out at a time. That gang is out for the whole wait, and the other serves.
var rollBudgetScenariosGenTightCordonRebuilt = []rollBudget{
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-in-part-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-gang-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-worker-placed-first-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", 2, 1},
}

// These walks of gen-tight push under SurgeThenDrain while every node is
// cordoned to the end of the walk. The placement grace passes, and the
// engine ends the try and retires the replacement gang. A fresh surge is
// refused again. Each row holds its walk to two limits. The first is the
// most Instances' worth of live pods the golden shows. The second is the
// fewest Instances serving once the set stood. The pods of the replacement
// gang stand unplaced over the count. Both gangs of the count serve at
// every tick, to the end of the walk.
var rollBudgetScenariosGenTightCordonSurgeKept = []rollBudget{
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-default-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-gang-scheduler", 3, 2},
	{"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", 3, 2},
}

// These walks of gen-tight push under RecreatePod while every node is
// cordoned to the end of the walk. The placement grace passes, and the
// engine ends the try. The pods of a fresh try are refused again. Each row
// holds its walk to two limits. The first is the most Instances' worth of
// live pods the golden shows. The second is the fewest Instances serving
// once the set stood. The rebuilt gang is out to the end of the walk, and
// the other gang serves.
var rollBudgetScenariosGenTightCordonRebuiltKept = []rollBudget{
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", 2, 1},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", 2, 1},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", 2, 1},
	{"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", 2, 1},
}

// These walks of gen-tight push under SurgeThenDrain under a quota one pod
// short of a gang. The engine creates no pod of the replacement gang. Each
// row holds its walk to two limits. The first is the most Instances' worth
// of live pods the golden shows. The second is the fewest Instances serving
// once the set stood. No pod of the replacement gang is created, so the
// live pods stay at the count. Both gangs serve at every tick.
var rollBudgetScenariosGenTightQuotaSurgeKept = []rollBudget{
	{"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-default-scheduler", 2, 2},
	{"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-gang-scheduler", 2, 2},
}

// These walks of gen-tight push under RecreatePod under a quota one pod
// short of a gang. Each rebuilt gang fits once the old gang is gone. In one
// walk the API refuses one create of the first rebuilt gang, and the next
// try goes through. Each row holds its walk to two limits. The first is the
// most Instances' worth of live pods the golden shows. The second is the
// fewest Instances serving once the set stood. A rebuild stays at the count
// with one gang out at a time, and the other serves.
var rollBudgetScenariosGenTightQuotaRebuilt = []rollBudget{
	{"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-a-gang-ends-pod-by-pod-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-after-one-refused-create-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-default-scheduler", 2, 1},
	{"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-gang-scheduler", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightCordonSurge...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightCordonRebuilt...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightCordonSurgeKept...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightCordonRebuiltKept...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightQuotaSurgeKept...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenTightQuotaRebuilt...)
}

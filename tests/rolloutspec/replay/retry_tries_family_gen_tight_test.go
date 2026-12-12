// The gen-tight family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-tight push under SurgeThenDrain while every node is
// cordoned. The replacement gang finds no node until the nodes are
// uncordoned. Each row gives the most times the golden starts one slot
// toward one revision.
var retryTryReadingsGenTightCordonSurge = []retryTryReading{
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler", most: 2},
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", most: 2},
}

// These walks of gen-tight push under RecreatePod while every node is
// cordoned. The rebuilt gang finds no node until the nodes are uncordoned.
// Each row gives the most times the golden starts one slot toward one
// revision.
var retryTryReadingsGenTightCordonRebuilt = []retryTryReading{
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-in-part-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-gang-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-worker-placed-first-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-then-placed-in-part-default-scheduler", most: 1},
}

// These walks of gen-tight push under SurgeThenDrain while every node is
// cordoned to the end of the walk. The placement grace passes, and the
// engine ends the try and retires the replacement gang. A fresh surge is
// refused again. Each row gives the most times the golden starts one slot
// toward one revision.
var retryTryReadingsGenTightCordonSurgeKept = []retryTryReading{
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-gang-scheduler", most: 2},
	{scenario: "two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", most: 2},
}

// These walks of gen-tight push under RecreatePod while every node is
// cordoned to the end of the walk. The placement grace passes, and the
// engine ends the try. The pods of a fresh try are refused again. Each row
// gives the most times the golden starts one slot toward one revision.
var retryTryReadingsGenTightCordonRebuiltKept = []retryTryReading{
	{scenario: "two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", most: 2},
	{scenario: "two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler", most: 2},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler", most: 2},
	{scenario: "two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler", most: 2},
}

// These walks of gen-tight push under RecreatePod under a quota one pod
// short of a gang. Each rebuilt gang fits once the old gang is gone. In one
// walk the API refuses one create of the first rebuilt gang, and the next
// try goes through. Each row gives the most times the golden starts one
// slot toward one revision.
var retryTryReadingsGenTightQuotaRebuilt = []retryTryReading{
	{scenario: "two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-a-gang-ends-pod-by-pod-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-after-one-refused-create-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-default-scheduler", most: 1},
	{scenario: "two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-gang-scheduler", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenTightCordonSurge...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenTightCordonRebuilt...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenTightCordonSurgeKept...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenTightCordonRebuiltKept...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenTightQuotaRebuilt...)
}

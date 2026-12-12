package isvcreplay_test

// The gen-tight family's rows of the settled-end table: the walks in which
// room opens, or in which a rebuilt gang fits the quota. Each ends with both
// engine gangs Ready on version 2.
var settledEndScenariosGenTight = []string{
	"two-engine-gangs-no-group-surge-every-node-cordoned-first-new-gang-waits-then-placed",
	"two-engine-gangs-no-group-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits",
	"two-engine-gangs-no-group-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenTight...)
}

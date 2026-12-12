// The gen-stale-record family's rows of the table, written from the walks' facts.

package replay_test

// Four single pods and two gangs under SurgeThenDrain with maxSurge 1 and
// maxUnavailable 0: a plain scale, and on four single pods a push rolled
// back at the first new pod. Each walk plays until the engine has nothing
// left to do.
var rollEndScenariosGenStaleRecord = []string{
	"four-instances-surge-one-at-a-time-rolled-back-at-the-first-new-pod",
	"four-instances-surge-one-at-a-time-scaled-down-to-three",
	"four-instances-surge-one-at-a-time-scaled-up-to-five",
	"two-gangs-surge-one-at-a-time-scaled-down-to-one",
	"two-gangs-surge-one-at-a-time-scaled-up-to-three",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenStaleRecord...)
}

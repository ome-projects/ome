// The gen-crashloop-idle family's rows of the table, written from the walks' facts.

package replay_test

// The crash-at-rest walks under restart policy RecreateInstanceOnPodRestart:
// four single pods and two gangs, the highest Instance crashing at start or
// after it loaded; each ends with every Instance Ready and serving on the
// one revision it ran. The two walks under policy None are gen-fault-move's
// rows.
var rollEndScenariosGenCrashloopIdle = []string{
	"four-instances-crashing-at-start-at-rest-rebuilt-under-recreate-instance",
	"four-instances-crashing-after-load-at-rest-rebuilt-under-recreate-instance",
	"two-gangs-leader-crashing-at-start-at-rest-rebuilt-under-recreate-instance",
	"two-gangs-leader-crashing-after-load-at-rest-rebuilt-under-recreate-instance",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCrashloopIdle...)
}

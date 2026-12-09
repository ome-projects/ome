package isvcreplay_test

// The gen-rollback family's rows of the settled-end table. All 4 engines
// end on version 1 and serving, with no run open (4 of 4;
// TestServiceSettlesAtItsEnd).
var settledEndScenariosGenRollback = []string{
	"gen-rollback-four-engines-recreate-broken-readiness-set-back-at-first-new-pod",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenRollback...)
}

package replay_test

// The crash walks of gen-canary-broken-stable play to their end: the repair
// rebuilds the broken Instance on version 1, the canary releases it last,
// and after the rollback every Instance ends on version 1 with no
// operation open. The key-kept walk ends with the repair still open, so it
// carries no end row.
var rollEndScenariosGenCanaryBrokenStable = []string{
	"gen-canary-broken-stable-crash-start-rollback-mid-auto-none",
	"gen-canary-broken-stable-crash-start-rollback-late-manual-rp-recreate",
	"gen-canary-broken-stable-crash-load-rollback-final-manual-rp-recreate",
	"gen-canary-broken-stable-crash-load-rollback-final-moved-manual-rp-recreate",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryBrokenStable...)
}

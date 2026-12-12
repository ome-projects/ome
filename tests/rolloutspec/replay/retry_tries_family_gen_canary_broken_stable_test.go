package replay_test

// Each rolled Instance moves toward a revision once: onto version 2, then
// back onto version 1. A rebuild on the revision the row runs is a repair
// and no try. The key-kept walk rolls nothing, so like the older key-kept
// walk it carries no row here; the corpus-wide try count still reads it.
var retryTriesGenCanaryBrokenStable = []retryTryReading{
	{scenario: "gen-canary-broken-stable-crash-start-rollback-mid-auto-none", most: 1},
	{scenario: "gen-canary-broken-stable-crash-start-rollback-late-manual-rp-recreate", most: 1},
	{scenario: "gen-canary-broken-stable-crash-load-rollback-final-manual-rp-recreate", most: 1},
	{scenario: "gen-canary-broken-stable-crash-load-rollback-final-moved-manual-rp-recreate", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenCanaryBrokenStable...)
}

package replay_test

// A rollback opens one update toward one revision per slot (most 1;
// TestWalksOpenNoTryPastTheRetryBudget).
var retryTriesGenRollback = []retryTryReading{
	{scenario: "gen-rollback-four-recreate-readiness-pushed-early-set-back-at-first-new-pod", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenRollback...)
}

// The gen-crashloop-new family's rows of the table, written from the walks' facts.

package replay_test

// The pushed-crash walks of the Instance lane this family adds, read for
// their tries. Each declares updateRetry.maxAttempts 3. Instance 0 starts
// toward the pushed version three times, the retry record then reads Held,
// and nothing more starts toward that version. The fix is a new version
// with a count of its own, and no slot starts toward it more than twice.
var retryTryReadingsGenCrashloopNew = []retryTryReading{
	{scenario: "four-instances-recreate-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "four-instances-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
	{scenario: "four-instances-surge-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "four-instances-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
	{scenario: "two-gangs-in-place-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "two-gangs-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
	{scenario: "two-gangs-recreate-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "two-gangs-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
	{scenario: "two-gangs-surge-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "two-gangs-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
	{scenario: "four-instances-in-place-pushed-crash-at-start-then-fixed-policy-none", most: 3},
	{scenario: "four-instances-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", most: 3},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCrashloopNew...)
}

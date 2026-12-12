package isvcreplay_test

// The gen-canary-broken-stable family's rows of the events table: a rollback
// onto a broken stable side. The first step waits behind the spent budget and
// records one CanaryStepHeld. An advance to the next step records one
// CanaryStepAdvanced. The kept-key walk stops with CapacityTimeout and records
// one CanaryRollHeld.
var eventReadingsGenCanaryBrokenStable = []eventReading{
	{scenario: "gen-canary-broken-stable-service-crash-start-rollback-mid-auto", owes: []string{"RolloutRunOpened:1", "RolloutRunClosed:1", "CanaryStepAdvanced:1", "CanaryStepHeld:1"}},
	{scenario: "gen-canary-broken-stable-service-crash-start-rollback-late-manual", owes: []string{"RolloutRunOpened:1", "RolloutRunClosed:1", "CanaryStepAdvanced:2", "CanaryStepHeld:1"}},
	{scenario: "gen-canary-broken-stable-service-crash-load-rollback-final-manual", owes: []string{"RolloutRunOpened:1", "RolloutRunClosed:1", "CanaryStepAdvanced:3", "CanaryStepHeld:1"}},
	{scenario: "gen-canary-broken-stable-service-crash-load-rollback-final-moved-manual", owes: []string{"RolloutRunOpened:1", "RolloutRunClosed:1", "CanaryStepAdvanced:3", "CanaryStepHeld:1"}},
	{scenario: "gen-canary-broken-stable-service-configkey-kept-rollback-after-timeout", owes: []string{"RolloutRunOpened:1", "RolloutRunClosed:1", "CanaryRollHeld:1", "CanaryStepHeld:1"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenCanaryBrokenStable...)
}

// Rows of the table for the gen-pd-keep-ratio walks, written from the walks' facts.

package isvcreplay_test

// The four-step timed canary walks over the pair, each read for the events
// it owes: the steps advancing, the completion and the run's open and close.
var canaryPairWalksGenPdKeepRatio = []canaryPairWalk{
	{name: "fifteen-fifteen-surge-thirty-four-percent-slow-decode-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "three-three-surge-ten-percent-slow-decode-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "twelve-eight-recreate-one-at-a-time-slow-decode-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "twelve-twelve-surge-thirty-four-percent-slow-prefill-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
}

func init() {
	canaryPairWalks = append(canaryPairWalks, canaryPairWalksGenPdKeepRatio...)
}

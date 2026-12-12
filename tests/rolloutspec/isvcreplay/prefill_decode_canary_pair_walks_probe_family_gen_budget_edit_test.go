// Rows of the table for the gen-budget-edit walks, written from the walks' facts.

package isvcreplay_test

// The three-step timed canary walk over the pair, read for the events it
// owes: the steps advancing, the completion and the run's open and close.
var canaryPairWalksGenBudgetEdit = []canaryPairWalk{
	{name: "prefill-decode-twelve-eight-three-step-timed-canary-completes", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
}

func init() {
	canaryPairWalks = append(canaryPairWalks, canaryPairWalksGenBudgetEdit...)
}

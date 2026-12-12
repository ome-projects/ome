// Rows of the table for the gen-pd-budget-strategy-edits walks, written from the walks' facts.

package isvcreplay_test

// The four-step timed canary walks over the pair, each read for the events
// it owes: the steps advancing, the completion and the run's open and close.
var canaryPairWalksGenPdBudgetStrategyEdits = []canaryPairWalk{
	{name: "prefill-decode-recreate-sixteen-eight-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-recreate-twelve-eight-ten-percent-four-step-timed-canary-slow-decode", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-recreate-twelve-four-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-recreate-twelve-four-ten-percent-four-step-timed-canary-slow-decode", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-fifteen-fifteen-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-sixteen-eight-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-thirty-ten-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-twelve-eight-ten-percent-four-step-timed-canary-slow-decode", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-twenty-four-eight-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{name: "prefill-decode-surge-twenty-ten-ten-percent-four-step-timed-canary", owes: []string{"CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
}

func init() {
	canaryPairWalks = append(canaryPairWalks, canaryPairWalksGenPdBudgetStrategyEdits...)
}

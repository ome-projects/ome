package isvcreplay_test

// The gen-canary-fault-gate family's rows of the events table: a metric
// breach that rolls the canary back, and a lost source that stalls the
// gate into a hold or a rollback.
var eventReadingsGenCanaryFaultGate = []eventReading{
	// A breach at the failure limit rolls the canary back at once.
	{scenario: "eight-engines-canary-breach-gate-one-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-engines-canary-breach-gate-two-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-engines-canary-breach-gate-three-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-breach-gate-one-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-breach-gate-two-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-breach-gate-three-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-breach-gate-one-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-breach-gate-two-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-breach-gate-three-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	// A source that answers nothing usable stalls the gate: the roll holds
	// under a hold policy and rolls back under a rollback policy.
	{scenario: "eight-engines-canary-source-lost-gate-one-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-engines-canary-source-lost-gate-one-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-engines-canary-source-lost-gate-two-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-engines-canary-source-lost-gate-two-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-engines-canary-source-lost-gate-three-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-engines-canary-source-lost-gate-three-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-one-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-one-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-two-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-two-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-three-stalls-and-holds", owes: []string{"CanaryRollHeld:1"}},
	{scenario: "eight-routed-engines-canary-source-lost-gate-three-stalls-and-rolls-back", owes: []string{"CanaryAnalysisRolledBack:1"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenCanaryFaultGate...)
}

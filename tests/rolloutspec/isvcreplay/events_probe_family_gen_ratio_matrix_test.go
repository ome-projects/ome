package isvcreplay_test

// The ratio-matrix walks open one run per push and close it at the end.
// No walk reports the ratio waiver, since the batch step paces the group.
var eventReadingsGenRatioMatrix = []eventReading{
	{scenario: "gen-ratio-matrix-eight-eight-recreate-one-slow-decode",
		owes:    []string{"RolloutRunOpened:1", "RolloutRunClosed:1"},
		forbids: []string{"RatioGateBypassed"}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-twenty",
		owes:    []string{"RolloutRunOpened:1", "RolloutRunClosed:1"},
		forbids: []string{"RatioGateBypassed"}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-engine-tol-twenty",
		owes:    []string{"RolloutRunOpened:1", "RolloutRunClosed:1"},
		forbids: []string{"RatioGateBypassed"}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-fifty",
		owes:    []string{"RolloutRunOpened:1", "RolloutRunClosed:1"},
		forbids: []string{"RatioGateBypassed"}},
	{scenario: "gen-ratio-matrix-six-two-recreate-six-two-slow-decode-tol-twenty",
		owes:    []string{"RolloutRunOpened:1", "RolloutRunClosed:1"},
		forbids: []string{"RatioGateBypassed"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenRatioMatrix...)
}

package replay_test

// Each side rolls alone with no failure and no retry: one attempt per Instance.
var retryTriesGenPdBatch = []retryTryReading{
	{scenario: "gen-pd-batch-prefill-six-recreate-three-at-a-time-fast", most: 1},
	{scenario: "gen-pd-batch-prefill-six-recreate-three-at-a-time-slow", most: 1},
	{scenario: "gen-pd-batch-prefill-six-recreate-two-at-a-time-fast", most: 1},
	{scenario: "gen-pd-batch-prefill-six-recreate-two-at-a-time-slow", most: 1},
	{scenario: "gen-pd-batch-prefill-eight-recreate-three-at-a-time-fast", most: 1},
	{scenario: "gen-pd-batch-prefill-eight-recreate-three-at-a-time-slow", most: 1},
	{scenario: "gen-pd-batch-decode-two-recreate-one-at-a-time-fast", most: 1},
	{scenario: "gen-pd-batch-decode-two-recreate-one-at-a-time-slow", most: 1},
	{scenario: "gen-pd-batch-decode-four-recreate-one-at-a-time-fast", most: 1},
	{scenario: "gen-pd-batch-decode-four-recreate-one-at-a-time-slow", most: 1},
	{scenario: "gen-pd-batch-prefill-six-recreate-three-at-a-time-fast-rollback", most: 1},
	{scenario: "gen-pd-batch-decode-two-recreate-one-at-a-time-slow-rollback", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenPdBatch...)
}

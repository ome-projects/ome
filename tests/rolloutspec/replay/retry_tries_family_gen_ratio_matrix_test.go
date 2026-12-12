package replay_test

// A plain annotation push takes one attempt per Instance.
var retryTriesGenRatioMatrix = []retryTryReading{
	{scenario: "gen-ratio-matrix-eight-engines-recreate-one", most: 1},
	{scenario: "gen-ratio-matrix-eight-decoders-recreate-one-slow", most: 1},
	{scenario: "gen-ratio-matrix-six-engines-recreate-three", most: 1},
	{scenario: "gen-ratio-matrix-two-decoders-recreate-one-slow", most: 1},
	{scenario: "gen-ratio-matrix-six-engines-recreate-three-slow", most: 1},
	{scenario: "gen-ratio-matrix-two-decoders-recreate-one", most: 1},
	{scenario: "gen-ratio-matrix-six-engines-recreate-six", most: 1},
	{scenario: "gen-ratio-matrix-two-decoders-recreate-two-slow", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenRatioMatrix...)
}

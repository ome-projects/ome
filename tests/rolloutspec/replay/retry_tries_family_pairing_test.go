package replay_test

var retryTriesPairing = []retryTryReading{
	{scenario: "pairing-four-grouped-instances-one-revision", most: 1},
	{scenario: "pairing-one-grouped-instances-one-revision", most: 1},
	{scenario: "pairing-one-grouped-slow-instances-one-revision", most: 1},
	{scenario: "pairing-two-grouped-instances-one-revision", most: 1},
	{scenario: "pairing-two-ungrouped-instances-one-revision", most: 1},
	{scenario: "pairing-four-grouped-decoder-protocol-change", most: 1},
	{scenario: "pairing-four-grouped-engine-protocol-change", most: 1},
	{scenario: "pairing-one-grouped-decoder-protocol-change", most: 1},
	{scenario: "pairing-one-grouped-decoder-slow-protocol-change", most: 1},
	{scenario: "pairing-one-grouped-engine-protocol-change", most: 1},
	{scenario: "pairing-one-grouped-engine-slow-protocol-change", most: 1},
	{scenario: "pairing-two-grouped-decoder-protocol-change", most: 1},
	{scenario: "pairing-two-grouped-engine-protocol-change", most: 1},
	{scenario: "pairing-two-ungrouped-decoder-protocol-adopt", most: 1},
	{scenario: "pairing-two-ungrouped-decoder-protocol-clear", most: 1},
	{scenario: "pairing-two-ungrouped-engine-protocol-adopt", most: 1},
	{scenario: "pairing-two-ungrouped-engine-protocol-change", most: 1},
	{scenario: "pairing-two-ungrouped-engine-protocol-clear", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesPairing...)
}

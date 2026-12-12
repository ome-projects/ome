package replay_test

var rollEndsPairing = []string{
	"pairing-four-grouped-instances-one-revision",
	"pairing-one-grouped-instances-one-revision",
	"pairing-one-grouped-slow-instances-one-revision",
	"pairing-two-grouped-instances-one-revision",
	"pairing-two-ungrouped-instances-one-revision",
	"pairing-four-grouped-decoder-protocol-change",
	"pairing-four-grouped-engine-protocol-change",
	"pairing-one-grouped-decoder-protocol-change",
	"pairing-one-grouped-decoder-slow-protocol-change",
	"pairing-one-grouped-engine-protocol-change",
	"pairing-one-grouped-engine-slow-protocol-change",
	"pairing-two-grouped-decoder-protocol-change",
	"pairing-two-grouped-engine-protocol-change",
	"pairing-two-ungrouped-decoder-protocol-adopt",
	"pairing-two-ungrouped-decoder-protocol-clear",
	"pairing-two-ungrouped-engine-protocol-adopt",
	"pairing-two-ungrouped-engine-protocol-change",
	"pairing-two-ungrouped-engine-protocol-clear",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndsPairing...)
}

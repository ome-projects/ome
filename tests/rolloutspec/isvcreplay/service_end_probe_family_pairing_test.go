package isvcreplay_test

var serviceEndsPairing = []string{
	"pairing-protocol-two-engines",
	"pairing-protocol-two-pairs-adopt-with-routers-together",
	"pairing-protocol-two-pairs-adopt-with-routers-engine-ready-first",
	"pairing-protocol-two-pairs-adopt-with-routers-decoder-ready-first",
	"pairing-protocol-two-pairs-clear-with-routers-together",
	"pairing-protocol-two-pairs-clear-with-routers-engine-ready-first",
	"pairing-protocol-two-pairs-clear-with-routers-decoder-ready-first",
	"pairing-protocol-two-pairs-with-routers-outside-group-together",
	"pairing-protocol-two-pairs-with-routers-outside-group-engine-ready-first",
	"pairing-protocol-two-pairs-with-routers-outside-group-decoder-ready-first",
	"pairing-protocol-two-pairs-with-routers-in-group-together",
	"pairing-protocol-two-pairs-with-routers-in-group-engine-ready-first",
	"pairing-protocol-two-pairs-with-routers-in-group-decoder-ready-first",
	"pairing-protocol-four-pairs-together",
	"pairing-protocol-four-pairs-engine-ready-first",
	"pairing-protocol-four-pairs-decoder-ready-first",
	"pairing-protocol-four-engines-two-decoders-together",
	"pairing-protocol-four-engines-two-decoders-engine-ready-first",
	"pairing-protocol-four-engines-two-decoders-decoder-ready-first",
	"pairing-protocol-one-pair-together",
	"pairing-protocol-one-pair-engine-ready-first",
	"pairing-protocol-one-pair-decoder-ready-first",
	"pairing-protocol-one-pair-slow-engine",
	"pairing-protocol-one-pair-slow-decoder",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndsPairing...)
}

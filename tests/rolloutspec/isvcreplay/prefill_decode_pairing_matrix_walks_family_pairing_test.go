package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

var protocolWalksPairing = []pairingMatrixWalk{
	{scenario: "pairing-protocol-two-pairs-adopt-with-routers-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-adopt-with-routers-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-adopt-with-routers-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-clear-with-routers-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-clear-with-routers-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-clear-with-routers-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-outside-group-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-outside-group-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-outside-group-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-in-group-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-in-group-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-two-pairs-with-routers-in-group-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-pairs-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-pairs-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-pairs-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-engines-two-decoders-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-engines-two-decoders-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-four-engines-two-decoders-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-one-pair-together", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-one-pair-engine-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-one-pair-decoder-ready-first", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}},
	{scenario: "pairing-protocol-one-pair-slow-engine", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}, keeper: v1beta1.DecoderComponent},
	{scenario: "pairing-protocol-one-pair-slow-decoder", engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{1, 1}, keeper: v1beta1.EngineComponent},
}

func init() {
	pairingMatrixWalks = append(pairingMatrixWalks, protocolWalksPairing...)
}

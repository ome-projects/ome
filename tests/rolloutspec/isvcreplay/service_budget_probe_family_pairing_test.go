package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

var serviceBudgetsPairing = []serviceBudget{
	{"pairing-protocol-two-engines", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"pairing-protocol-two-pairs-adopt-with-routers-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-adopt-with-routers-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-adopt-with-routers-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-clear-with-routers-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-clear-with-routers-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-clear-with-routers-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-outside-group-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-outside-group-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-outside-group-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-in-group-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-in-group-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-two-pairs-with-routers-in-group-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"pairing-protocol-four-pairs-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"pairing-protocol-four-pairs-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"pairing-protocol-four-pairs-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"pairing-protocol-four-engines-two-decoders-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"pairing-protocol-four-engines-two-decoders-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"pairing-protocol-four-engines-two-decoders-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"pairing-protocol-one-pair-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}}},
	{"pairing-protocol-one-pair-engine-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}}},
	{"pairing-protocol-one-pair-decoder-ready-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}}},
	{"pairing-protocol-one-pair-slow-engine", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}}},
	{"pairing-protocol-one-pair-slow-decoder", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsPairing...)
}

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-node family's rows of the service-budget table. Nothing is
// pushed, so no member runs more pods than its count. A stopped node takes
// its pods of every member in one tick, so each member's serving minimum
// is its count less what the node took, until the same pods serve again or
// the rebuilt pods are Ready. A member at 0 holds no serving minimum: the
// stopped node holds every pod of that member, or a member of both gangs.
var serviceBudgetScenariosGenNode = []serviceBudget{
	{"node-notready-four-engines-two-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"node-notready-four-engines-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"node-notready-four-engines-two-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"node-notready-four-engines-two-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"node-notready-four-engines-three-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"node-notready-four-engines-three-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"node-notready-four-engines-three-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"node-notready-four-engines-three-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"node-notready-four-engines-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"node-notready-four-engines-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"node-notready-four-engines-four-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}}},
	{"node-notready-four-engines-four-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}}},
	{"node-notready-pd-four-four-two-two-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-two-two-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-two-two-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-two-two-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-three-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-three-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-three-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-one-none-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-one-one-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-one-three-none-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-two-none-none-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-two-one-two-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 0}}},
	{"node-notready-pd-four-four-two-one-two-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 0}}},
	{"node-notready-pd-four-four-two-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-one-none-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-three-one-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 0}}},
	{"node-notready-pd-four-four-three-two-none-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-three-two-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-three-three-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 0}}},
	{"node-notready-pd-four-four-three-four-none-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 0}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-three-four-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 0}, v1beta1.RouterComponent: {2, 0}}},
	{"node-notready-pd-four-four-four-two-none-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"node-notready-pd-four-four-four-two-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-four-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-four-three-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}, v1beta1.DecoderComponent: {4, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-four-four-four-four-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 0}, v1beta1.DecoderComponent: {4, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-two-engine-gangs-both-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}}},
	{"node-notready-two-engine-gangs-both-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}}},
	{"node-notready-two-engine-gangs-both-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}}},
	{"node-notready-two-engine-gangs-both-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}}},
	{"node-notready-two-engine-gangs-two-routers-both-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-two-engine-gangs-two-routers-both-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-rolling-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-no-group-serve-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 0}, v1beta1.RouterComponent: {2, 1}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenNode...)
}

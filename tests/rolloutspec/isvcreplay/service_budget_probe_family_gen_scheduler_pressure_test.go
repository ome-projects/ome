package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-scheduler-pressure family's rows of the service-budget table: two
// or three engine gangs with no rollout group, rolled in a room that holds
// no place beyond what the operation needs. Under SurgeThenDrain the engine
// stands one gang over its count and never serves under it. A scale-up in
// the middle of the push adds one gang to that peak. Under RecreatePod one
// gang is out at a time. The lane holds one pod for each gang.
var serviceBudgetScenariosGenSchedulerPressure = []serviceBudget{
	{"two-engine-gangs-surge-worker-lost-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engine-gangs-surge-set-back-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engine-gangs-surge-scaled-up-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engine-gangs-recreate-push-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engine-gangs-recreate-set-back-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engine-gangs-recreate-scaled-up-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}}},
	{"three-engine-gangs-surge-push-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"three-engine-gangs-surge-worker-lost-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"three-engine-gangs-surge-set-back-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"three-engine-gangs-surge-scaled-up-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}}},
	{"three-engine-gangs-recreate-push-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"three-engine-gangs-recreate-set-back-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"three-engine-gangs-recreate-scaled-up-tight-room", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenSchedulerPressure...)
}

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-tight family's rows of the service-budget table. Two engine gangs
// roll with no rollout group while room is short. Under SurgeThenDrain the
// engine side runs one gang over its count while a replacement stands, and
// both old gangs serve until a replacement serves. Under RecreatePod it
// never runs more than its count, and one gang serves while the other is
// rebuilt. Under the quota that stays to the end it creates nothing.
var serviceBudgetScenariosGenTight = []serviceBudget{
	{"two-engine-gangs-no-group-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engine-gangs-no-group-surge-every-node-cordoned-first-new-gang-waits-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engine-gangs-no-group-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engine-gangs-no-group-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engine-gangs-no-group-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engine-gangs-no-group-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenTight...)
}

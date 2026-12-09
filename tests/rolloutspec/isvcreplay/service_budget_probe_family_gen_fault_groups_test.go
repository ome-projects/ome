package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The roll may start one extra pod per changing component. Every Instance keeps serving.
var serviceBudgetsGenFaultGroups = []serviceBudget{
	{"gen-fault-groups-eight-rolling-writer-between-writes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-rolling-writer-first-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-rolling-writer-after-open", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-rolling-writer-every-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-bluegreen-writer-between-writes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-bluegreen-writer-first-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-bluegreen-writer-after-open", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-eight-bluegreen-writer-every-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"gen-fault-groups-engine-then-router-writer-between-writes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-engine-then-router-writer-first-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-engine-then-router-writer-after-open", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-engine-then-router-writer-every-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-router-alone-writer-between-writes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-router-alone-writer-first-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-router-alone-writer-after-open", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {3, 2}}},
	{"gen-fault-groups-router-alone-writer-every-write", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {3, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsGenFaultGroups...)
}

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

var serviceBudgetGenScaleMoments = []serviceBudget{
	{"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-closed-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 12}}},
	{"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-finished", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 12}}},
	{"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-one-left", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 12}}},
	{"gen-scale-moments-canary-16-recreate-10pct-to-8-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 7}}},
	{"gen-scale-moments-canary-16-recreate-10pct-to-8-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 7}}},
	{"gen-scale-moments-canary-16-surge-10pct-to-24-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {27, 16}}},
	{"gen-scale-moments-canary-16-surge-10pct-to-24-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {27, 16}}},
	{"gen-scale-moments-canary-8-in-place-2-to-4-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 2}}},
	{"gen-scale-moments-canary-8-in-place-2-to-4-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 2}}},
	{"gen-scale-moments-canary-8-in-place-25pct-to-6-second-split", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-in-place-25pct-to-6-pause-expired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-in-place-25pct-to-6-timer-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-recreate-2-to-12-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 6}}},
	{"gen-scale-moments-canary-8-recreate-2-to-12-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 6}}},
	{"gen-scale-moments-canary-8-recreate-25pct-to-6-second-split", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-recreate-25pct-to-6-pause-expired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-recreate-25pct-to-6-timer-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-12-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {13, 8}}},
	{"gen-scale-moments-canary-8-surge-1-to-12-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {13, 8}}},
	{"gen-scale-moments-canary-8-surge-1-to-4-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-4-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-4-second-split", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-4-pause-expired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-4-timer-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 4}}},
	{"gen-scale-moments-canary-8-surge-1-to-7-before-close", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}}},
	{"gen-scale-moments-canary-8-surge-1-to-7-run-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}}},
	{"gen-scale-moments-canary-8-surge-1-to-7-second-split", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}}},
	{"gen-scale-moments-canary-8-surge-1-to-7-pause-expired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}}},
	{"gen-scale-moments-canary-8-surge-1-to-7-timer-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetGenScaleMoments...)
}

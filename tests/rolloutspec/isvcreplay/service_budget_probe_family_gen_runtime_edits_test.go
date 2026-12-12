package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The bounds come from each component's desired count and update budget.
var serviceBudgetsGenRuntimeEdits = []serviceBudget{
	{"gen-runtime-edits-three-three-ratio-refused-at-rotating", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}}},
	{"gen-runtime-edits-three-three-rolling-refused-at-last", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}}},
	{"gen-runtime-edits-three-three-sequential-refused-at-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}}},
	{"gen-runtime-edits-two-gangs-drift-then-sync-image-edit-at-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsGenRuntimeEdits...)
}

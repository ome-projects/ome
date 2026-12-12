package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// A drain-first side peaks at its count and stays above its minimum on
// all 5 walks (TestServiceHoldsItsCeilingAndMinimum reads the pods).
var serviceBudgetsGenRatioMatrix = []serviceBudget{
	{"gen-ratio-matrix-eight-eight-recreate-one-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 7}}},
	{"gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-twenty", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-ratio-matrix-six-two-recreate-three-one-slow-engine-tol-twenty", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-fifty", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-ratio-matrix-six-two-recreate-six-two-slow-decode-tol-twenty", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsGenRatioMatrix...)
}

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-size family's rows of the service-budget table: the engine alone
// pushed beside a decoder and routers that never move (a surge peaks one pod
// over the count, a drain-first or in-place roll serves one Instance fewer
// while a pod is rebuilt or patched, so one Instance serves nothing for a
// while), both sides scaled while the routers hold, and the three-step
// canary, where the stand-in keeps every member at its count.
var serviceBudgetScenariosGenSize = []serviceBudget{
	{"prefill-decode-one-one-no-group-engine-pushed-by-surge-beside-one-router", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {1, 1}, v1beta1.RouterComponent: {1, 1}}},
	{"prefill-decode-one-one-no-group-engine-pushed-by-recreate-beside-one-router", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {1, 0}, v1beta1.DecoderComponent: {1, 1}, v1beta1.RouterComponent: {1, 1}}},
	{"prefill-decode-one-one-no-group-engine-pushed-by-in-place-beside-one-router", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {1, 0}, v1beta1.DecoderComponent: {1, 1}, v1beta1.RouterComponent: {1, 1}}},
	{"prefill-decode-two-two-no-group-engine-pushed-by-surge-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-engine-pushed-by-recreate-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-engine-pushed-by-in-place-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-one-one-no-group-both-sides-scaled-up-to-two-beside-one-router", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {1, 1}}},
	{"prefill-decode-two-two-no-group-both-sides-scaled-down-to-one-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-ten-fifty-hundred-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-ten-fifty-hundred-manual-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-prefill-two-decode-two-routers-ten-fifty-hundred-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-two-routers-ten-fifty-hundred-manual-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenSize...)
}

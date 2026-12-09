package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-crash-once family's rows of the service-budget table: a pushed
// member peaks one over its count while it surges one Instance at a time
// and never serves fewer than its count; the member whose pod's runner
// exits once serves one fewer for a pass; the routers keep their two pods
// unless they are the pushed and restarting member.
var serviceBudgetScenariosGenCrashOnce = []serviceBudget{
	{"engine-four-behind-two-routers-engine-pushed-by-surge-one-at-a-time-while-the-highest-router-pod-restarts-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 1}}},
	{"engine-four-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-at-start", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {3, 1}}},
	{"engine-four-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-after-ready", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {3, 1}}},
	{"engine-two-behind-two-routers-engine-pushed-by-surge-one-at-a-time-while-the-highest-router-pod-restarts-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 1}}},
	{"engine-two-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-at-start", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {3, 1}}},
	{"engine-two-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-after-ready", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {3, 1}}},
	{"prefill-decode-four-four-no-group-engine-pushed-by-surge-one-at-a-time-while-the-highest-decoder-pod-restarts-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-engine-pushed-by-surge-one-at-a-time-while-the-highest-decoder-pod-restarts-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-at-start", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-after-ready", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-at-start", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-after-ready", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCrashOnce...)
}

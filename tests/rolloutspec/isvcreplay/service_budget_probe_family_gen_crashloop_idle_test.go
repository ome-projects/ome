package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-crashloop-idle family's rows of the service-budget table: nothing
// is pushed, so every member peaks at its count; the stand-in keeps the
// crashed Instance's pod serving, so no member serves fewer than its count.
var serviceBudgetScenariosGenCrashloopIdle = []serviceBudget{
	{"four-engines-two-routers-no-group-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-highest-router-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-rolling-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-bluegreen-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-canary-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-highest-router-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-rolling-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-bluegreen-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-canary-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-bluegreen-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-bluegreen-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-canary-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-canary-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-sequential-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-sequential-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-bluegreen-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-bluegreen-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-canary-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-canary-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-sequential-highest-engine-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-sequential-highest-decoder-crashing-at-rest-repaired", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCrashloopIdle...)
}

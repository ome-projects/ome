package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-readiness family's rows of the service-budget table: the highest
// engine pod out of rotation at rest leaves the engine one Instance under
// its count with nothing surged; the engine alone pushed to a revision whose
// pods never pass readiness peaks one pod over its count by surge and keeps
// its count serving, or serves one Instance fewer under a drain-first roll;
// the decoder and the routers hold their count on both sides throughout.
var serviceBudgetScenariosGenReadiness = []serviceBudget{
	{"prefill-decode-router-four-four-two-highest-engine-not-ready-for-good", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-highest-engine-not-ready-for-a-while", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-highest-engine-not-ready-for-good", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-highest-engine-not-ready-for-a-while", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-highest-engine-not-ready-for-good", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-highest-engine-not-ready-for-a-while", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-highest-engine-not-ready-for-good", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-highest-engine-not-ready-for-a-while", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-engine-surge-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-engine-recreate-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-engine-in-place-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-engine-surge-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-engine-recreate-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-engine-in-place-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-engine-surge-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-engine-recreate-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-engine-in-place-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-engine-surge-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-engine-recreate-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-engine-in-place-push-never-ready-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenReadiness...)
}

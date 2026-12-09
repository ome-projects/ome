// The gen-repeat family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-repeat family's rows of the service-budget table: the canary replaces
// in place, so each engine count peaks at itself and never serves fewer; the
// decoders and routers beside a prefill/decode canary are not pushed.
var serviceBudgetScenariosGenRepeat = []serviceBudget{
	{"two-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"three-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}}},
	{"four-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}}},
	{"two-prefill-two-decode-and-two-routers-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"four-prefill-four-decode-and-two-routers-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenRepeat...)
}

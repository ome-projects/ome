// The gen-ctrlrestart family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-ctrlrestart family's rows of the service-budget table: a surging
// side peaks one pod over its count and never serves fewer than its count; a
// drain-first side peaks at its count and serves one fewer while a batch
// rebuilds; the routers beside the pair are not pushed.
var serviceBudgetScenariosGenCtrlrestart = []serviceBudget{
	{"prefill-decode-four-four-rolling-surge-manager-restart-before-batch-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {5, 4}, v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-manager-restart-as-batch-one-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {5, 4}, v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-manager-restart-before-batch-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-manager-restart-as-batch-one-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-manager-restart-before-batch-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-manager-restart-as-batch-one-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-manager-restart-before-batch-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-manager-restart-as-batch-one-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCtrlrestart...)
}

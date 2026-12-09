// The gen-heal family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The missing-key walks of the family: the most pods each member ever runs
// live and the fewest serving. Nothing rolls, so every member stays at its
// count. The engine serves one under its count while its highest Instance
// waits on the key or is rebuilt. The decoders and the routers are never
// touched and serve their whole count throughout.
var serviceBudgetScenariosKeyPutBack = []serviceBudget{
	{"four-engines-grouped-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-grouped-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-grouped-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-grouped-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-grouped-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"two-engines-grouped-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-grouped-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-grouped-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-grouped-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-grouped-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"prefill-decode-router-four-four-two-no-group-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-no-group-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-no-group-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-no-group-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-no-group-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-grouped-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-grouped-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-grouped-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-grouped-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-grouped-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-no-group-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-no-group-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-no-group-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-no-group-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-no-group-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-grouped-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-grouped-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-grouped-key-back-pod-serves-then-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-grouped-key-away-rebuilt-late-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-grouped-key-away-rebuilt-at-once-failed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-key-back-same-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-key-back-rebuilt-pod-serves", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosKeyPutBack...)
}

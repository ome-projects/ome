package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-fault family's rows of the service-budget table. The engine is pushed with no rollout group, and one
// decoder pod is deleted by hand as the push lands or at the first new engine pod. A row holds what its golden
// shows per member: the most pods running on a tick and the fewest serving. The engine peaks one over its count
// and never serves fewer than its count. The decoder serves one short until its pod is back. The routers hold
// their two.
var serviceBudgetScenariosGenFault = []serviceBudget{
	{"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenFault...)
}

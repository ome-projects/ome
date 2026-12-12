package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-pd-rollout family's rows of the service-budget table: both sides
// of a prefill/decode service pushed under a Sequential chain, each side
// rolling in its turn; a surging side peaks its step over its count and
// never serves fewer than its count, a drain-first or in-place side peaks
// at its count and serves one step fewer; a side whose pod a fault takes
// serves one fewer for a pass; the routers keep their two pods unless the
// runtime edit rolls them, when they peak at three.
var serviceBudgetScenariosGenPdRollout = []serviceBudget{
	{"chain-prefill-first-four-four-surge-one-beside-surge-one-slow-decode-first-new-prefill-pod-crash-loops-at-start-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}}},
	{"chain-prefill-first-two-two-recreate-one-beside-recreate-one-manager-restarted-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}}},
	{"chain-prefill-first-four-two-recreate-one-beside-in-place-one-two-routers-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-prefill-first-four-four-in-place-one-beside-in-place-one-two-routers-slow-prefill-first-new-decode-pod-crash-loops-after-ready-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-two-surge-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-never-passes-readiness-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-six-surge-one-beside-in-place-two-two-routers-slow-decode-manager-restarted-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {6, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-two-in-place-one-beside-surge-one-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}}},
	{"chain-decode-first-four-four-in-place-one-beside-in-place-one-manager-restarted-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}}},
	{"chain-prefill-first-eight-four-surge-two-beside-in-place-one-two-routers-slow-decode-runtime-edited-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {3, 2}}},
	{"chain-decode-first-four-four-recreate-one-beside-in-place-one-two-routers-third-revision-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-prefill-first-four-four-in-place-one-beside-recreate-one-two-routers-slow-decode-third-revision-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-six-recreate-one-beside-recreate-two-runtime-edited-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {6, 4}}},
	{"chain-prefill-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-after-ready-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-four-two-in-place-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-cannot-pull-its-image-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-one-three-surge-one-beside-recreate-one-slow-prefill-runtime-edited-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}}},
	{"chain-prefill-first-one-three-in-place-one-beside-surge-one-two-routers-slow-prefill-third-revision-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {1, 0}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-one-three-in-place-one-beside-surge-one-slow-decode-runtime-edited-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {1, 0}, v1beta1.DecoderComponent: {4, 3}}},
	{"chain-prefill-first-four-four-surge-one-beside-recreate-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}}},
	{"chain-prefill-first-one-three-surge-one-beside-in-place-one-slow-prefill-manager-restarted-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}}},
	{"chain-prefill-first-two-two-recreate-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-prefill-first-two-six-recreate-one-beside-recreate-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {6, 6}}},
	{"chain-prefill-first-four-four-in-place-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {5, 4}}},
	{"chain-decode-first-four-two-surge-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-four-four-surge-one-beside-in-place-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}}},
	{"chain-decode-first-one-three-recreate-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {1, 0}, v1beta1.DecoderComponent: {4, 3}}},
	{"chain-decode-first-two-two-recreate-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-six-in-place-one-beside-in-place-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {6, 4}}},
	{"chain-decode-first-two-six-recreate-one-beside-recreate-two-two-routers-plain-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {6, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"chain-decode-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenPdRollout...)
}

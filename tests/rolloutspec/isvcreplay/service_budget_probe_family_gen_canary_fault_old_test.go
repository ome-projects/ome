package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-canary-fault-old family's rows of the service-budget table.
var serviceBudgetScenariosGenCanaryFaultOld = []serviceBudget{
	// The stable side of a canary with pods that cannot pull their image: the
	// broken Instances leave rotation, so the engine's minimum is the count less
	// the pods gone; the canary replaces in place, so every member peaks at its count.
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 5}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 5}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 5}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 5}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 5}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	// gen-canary-fault-old: the held Instance's own faults
	// One stable pod lost on the two-Instance shapes and at the eight routed
	// engines' manual gate, and a stable pod whose config key stays away
	// while the first step's pod waits on it too: the engine's minimum is the
	// count less the pods gone, and less the pod the step replaces in place
	// and never brings up.
	{"eight-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-prefill-eight-decode-and-two-routers-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-prefill-two-decode-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCanaryFaultOld...)
}

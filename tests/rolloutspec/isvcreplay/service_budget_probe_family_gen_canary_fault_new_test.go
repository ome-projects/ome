package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-canary-fault-new family's rows of the service-budget table.
var serviceBudgetScenariosGenCanaryFaultNew = []serviceBudget{
	// A canary whose first new pod breaks: the canary replaces in place, so
	// every member peaks at its count, except that a new pod no node can
	// place stands beside its source, one over the count. A new pod that
	// never serves leaves the engine's serving minimum at its count; a pod
	// that served and then dies leaves its Instance out of rotation, so the
	// minimum is the count less one.
	{"eight-engines-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"eight-engines-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}}},
	{"prefill-decode-router-eight-eight-two-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {9, 8}, v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {9, 8}, v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-routed-engines-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-pod-dies-in-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-first-pod-late-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-four-steps-complete", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-pod-unplaceable-then-placed", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-pod-unplaceable-stop", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-engines-gated-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-pod-dies-after-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"eight-engines-canary-pod-dies-after-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
	{"prefill-decode-router-eight-eight-two-gated-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-after-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-after-the-pause-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 7}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-engines-policy-canary-never-ready-stop-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-policy-canary-never-ready-stop-fix-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-policy-canary-pod-dies-in-the-pause-rollback", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCanaryFaultNew...)
}

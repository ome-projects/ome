package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-stale-record family's rows of the service-budget table: a service
// with no rollout group whose engine record is written back to an earlier
// revision from outside, at rest and at the moments of a push, a rollback
// and a scale. The write moves no pod, so each row is the plain operation's
// own. A push or a rollback by surge peaks one engine over the count and
// never serves fewer than the count. A scale-up peaks at the new count and
// never serves fewer than the old one. A scale-down never serves fewer than
// the new count. A walk at rest holds the count on both sides. The decoders
// and the routers hold their counts throughout.
var serviceBudgetScenariosGenStaleRecord = []serviceBudget{
	{"four-engines-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}}},
	{"four-engines-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"two-engines-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"two-engines-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"four-engines-two-routers-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-at-rest", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-after-the-push-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-as-the-first-old-pod-goes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-after-the-first-old-pod-went", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-as-the-rollback-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-after-the-rollback-landed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-as-the-scale-up-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-before-the-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-as-the-scale-down-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-ungrouped-record-set-back-before-the-scale-down", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenStaleRecord...)
}

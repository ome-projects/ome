package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-evict family's rows of the service-budget table. Each walk
// evicts one pod through the Eviction API beside an engine operation:
// at rest, at the first new pod of a push, as a rollback, a runtime
// edit or a scale lands. A row holds what its golden shows per member:
// the most pods running on a tick and the fewest serving. The routers
// and the decode side stand at their count wherever the walk leaves
// them alone, and one over it while a runtime edit rolls them. Two
// rows hold the walks of one engine Instance rebuilt at rest beside
// decoders and routers, where a pod is deleted by hand: the family's
// at-rest prefill/decode records cite them.
var serviceBudgetScenariosGenEvict = []serviceBudget{
	{"four-engines-four-decoders-and-two-routers-with-no-group-settled-engine-instance-three-pod-deleted-by-hand-and-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-recreate-push-new-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-rollback-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-rollback-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-runtime-edit-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {3, 2}}},
	{"four-engines-two-routers-no-group-runtime-edit-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {3, 2}}},
	{"four-engines-two-routers-no-group-scale-down-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-scale-down-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-scale-up-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-settled-engine-pod-evicted-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-surge-push-new-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-recreate-push-new-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-rollback-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-rollback-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-runtime-edit-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-runtime-edit-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-scale-down-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-scale-down-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-scale-up-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-surge-push-new-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-recreate-push-decoder-evicted-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-surge-push-decoder-evicted-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-rollback-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-rollback-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-runtime-edit-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-runtime-edit-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-scale-down-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-scale-down-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-scale-up-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-decoders-and-two-routers-with-no-group-settled-engine-instance-one-pod-deleted-by-hand-and-rebuilt", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-recreate-push-new-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-rollback-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-rollback-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-runtime-edit-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"two-engines-two-routers-no-group-runtime-edit-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"two-engines-two-routers-no-group-scale-down-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-scale-down-pod-evicted-twice", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-scale-up-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-settled-engine-pod-evicted-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-surge-push-old-pod-evicted", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenEvict...)
}

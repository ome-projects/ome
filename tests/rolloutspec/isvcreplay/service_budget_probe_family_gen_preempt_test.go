package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-preempt family's rows of the service-budget table. In each walk
// the scheduler preempts one pod for a higher-priority pod and every node
// is closed to the service: at rest, at the first new pod of a push, or
// beside a rollback or a scale. The pod the owner builds again waits for
// a node until the nodes open, or to the end of the walk. A row holds
// what its golden shows per member: the most pods running on a tick and
// the fewest serving. A member loses the one Instance the preemption
// took and the one a drain-first roll has out, and nothing more: while a
// pod waits for a node, nothing that serves is taken down. The routers
// and a decode side no pod of which is taken stand at their count.
var serviceBudgetScenariosGenPreempt = []serviceBudget{
	{"four-engines-two-routers-no-group-recreate-new-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-recreate-new-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-rollback-old-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-scale-down-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-scale-up-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-settled-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-settled-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-surge-new-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-two-routers-no-group-surge-new-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-recreate-new-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-recreate-new-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-rollback-old-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-scale-down-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-scale-up-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-settled-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-settled-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-surge-new-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-two-routers-no-group-surge-new-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-recreate-decoder-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-recreate-decoder-preempted-open-soon", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-recreate-decoder-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-rollback-old-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-scale-down-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-scale-up-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-settled-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-settled-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-surge-decoder-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-surge-decoder-preempted-open-soon", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-two-routers-no-group-surge-decoder-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-recreate-new-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-recreate-new-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-rollback-old-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-scale-down-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 0}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-scale-up-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-settled-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-settled-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-surge-old-pod-preempted-closed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-two-routers-no-group-surge-old-pod-preempted-reopen", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenPreempt...)
}

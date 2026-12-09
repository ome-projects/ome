package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-rollback family's rows of the service-budget table. The walk
// pushes a revision over four engines whose highest serves nothing, then
// sets version 1 back at the first new pod. One engine is out at a time.
var serviceBudgetScenariosGenRollback = []serviceBudget{
	{"gen-rollback-four-engines-recreate-broken-readiness-set-back-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenRollback...)
}

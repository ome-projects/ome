package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// A broken engine can take one of the eight engines out of service.
// RecreatePod drains an engine before its replacement comes up, so the
// service never runs more than its eight.
var brokenStableServiceBudgets = []struct {
	name             string
	ceiling, minimum int32
}{
	{"gen-canary-broken-stable-service-crash-start-rollback-mid-auto", 8, 7},
	{"gen-canary-broken-stable-service-crash-start-rollback-late-manual", 8, 7},
	{"gen-canary-broken-stable-service-crash-load-rollback-final-manual", 8, 7},
	{"gen-canary-broken-stable-service-crash-load-rollback-final-moved-manual", 8, 7},
	{"gen-canary-broken-stable-service-configkey-kept-rollback-after-timeout", 8, 7},
}

func init() {
	for _, walk := range brokenStableServiceBudgets {
		members := map[v1beta1.ComponentType]memberBudget{
			v1beta1.EngineComponent: {ceiling: walk.ceiling, minimum: walk.minimum},
		}
		serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudget{name: walk.name, members: members})
	}
}

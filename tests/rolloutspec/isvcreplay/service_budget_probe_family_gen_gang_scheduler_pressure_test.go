package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// Each bound counts individual engine pods on every pass.
var serviceBudgetScenariosGenGangSchedulerPressure = []serviceBudget{
	{"gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-forming", memberBudgets{v1beta1.EngineComponent: {4, 2}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-2-quota-fits", memberBudgets{v1beta1.EngineComponent: {4, 2}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-cordon-waits", memberBudgets{v1beta1.EngineComponent: {16, 8}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-push", memberBudgets{v1beta1.EngineComponent: {16, 8}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-quota-fits", memberBudgets{v1beta1.EngineComponent: {16, 8}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-draining", memberBudgets{v1beta1.EngineComponent: {16, 7}}},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-forming", memberBudgets{v1beta1.EngineComponent: {16, 8}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-2-cordon-waits", memberBudgets{v1beta1.EngineComponent: {6, 4}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-draining", memberBudgets{v1beta1.EngineComponent: {6, 3}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-draining", memberBudgets{v1beta1.EngineComponent: {12, 4}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-forming", memberBudgets{v1beta1.EngineComponent: {12, 8}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-push", memberBudgets{v1beta1.EngineComponent: {12, 8}}},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-forming", memberBudgets{v1beta1.EngineComponent: {12, 8}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenGangSchedulerPressure...)
}

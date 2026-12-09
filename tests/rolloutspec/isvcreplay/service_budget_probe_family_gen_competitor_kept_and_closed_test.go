package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// keptCompetitorServiceBudget is one row of the family's service-budget
// table: the walk's ceiling and serving minimum in pods on the engine.
func keptCompetitorServiceBudget(name string, ceiling, minimum int32) serviceBudget {
	return serviceBudget{name, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {ceiling, minimum}}}
}

// The service has room for both gangs. Its budget keeps one gang serving through the wait.
var serviceBudgetsGenCompetitorKeptAndClosed = []serviceBudget{
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-recreate-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-recreate-second-held-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-recreate-first-held-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-in-place-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-in-place-second-held-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-two-pods-in-place-first-held-push-no-group", 4, 2),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-recreate-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-recreate-second-held-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-recreate-first-held-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-in-place-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-in-place-second-held-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-four-pods-in-place-first-held-push-no-group", 8, 4),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-recreate-push-no-group", 16, 8),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-recreate-second-held-push-no-group", 16, 8),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-recreate-first-held-push-no-group", 16, 8),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-in-place-push-no-group", 16, 8),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-in-place-second-held-push-no-group", 16, 8),
	keptCompetitorServiceBudget("kept-competitor-service-eight-pods-in-place-first-held-push-no-group", 16, 8),
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsGenCompetitorKeptAndClosed...)
}

package isvcreplay_test

// Both gangs end Ready and serving on version 2 with the replica converged.
var serviceEndsGenCompetitorKeptAndClosed = []string{
	"kept-competitor-service-two-pods-recreate-push-no-group",
	"kept-competitor-service-two-pods-in-place-push-no-group",
	"kept-competitor-service-four-pods-recreate-push-no-group",
	"kept-competitor-service-four-pods-in-place-push-no-group",
	"kept-competitor-service-eight-pods-recreate-push-no-group",
	"kept-competitor-service-eight-pods-in-place-push-no-group",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndsGenCompetitorKeptAndClosed...)
}

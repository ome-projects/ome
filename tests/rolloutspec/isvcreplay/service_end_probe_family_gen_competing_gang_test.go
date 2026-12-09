package isvcreplay_test

// Every held-then-placed walk of gen-competing-gang ends with all
// gangs Ready and serving on version 2 with the replica converged.
var serviceEndsGenCompetingGang = []string{
	"gen-competing-gang-three-gangs-four-pods-in-place-first-held-placed-no-group",
	"gen-competing-gang-three-gangs-four-pods-recreate-first-held-placed-no-group",
	"gen-competing-gang-three-gangs-two-pods-in-place-first-held-placed-no-group",
	"gen-competing-gang-three-gangs-two-pods-recreate-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-eight-pods-in-place-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-eight-pods-in-place-second-held-placed-no-group",
	"gen-competing-gang-two-gangs-eight-pods-recreate-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-eight-pods-recreate-second-held-placed-no-group",
	"gen-competing-gang-two-gangs-four-pods-in-place-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-four-pods-in-place-second-held-placed-no-group",
	"gen-competing-gang-two-gangs-four-pods-recreate-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-four-pods-recreate-second-held-placed-no-group",
	"gen-competing-gang-two-gangs-two-pods-in-place-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-two-pods-in-place-second-held-placed-no-group",
	"gen-competing-gang-two-gangs-two-pods-recreate-first-held-placed-no-group",
	"gen-competing-gang-two-gangs-two-pods-recreate-second-held-placed-no-group",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndsGenCompetingGang...)
}

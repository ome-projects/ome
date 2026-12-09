package isvcreplay_test

// The gen-scheduler-pressure family's rows of the settled-end table: every
// walk of a roll in a tight room ends with the engine settled on one
// revision and no run open.
var settledEndScenariosGenSchedulerPressure = []string{
	"two-engine-gangs-surge-worker-lost-tight-room",
	"two-engine-gangs-surge-set-back-tight-room",
	"two-engine-gangs-surge-scaled-up-tight-room",
	"two-engine-gangs-recreate-push-tight-room",
	"two-engine-gangs-recreate-set-back-tight-room",
	"two-engine-gangs-recreate-scaled-up-tight-room",
	"three-engine-gangs-surge-push-tight-room",
	"three-engine-gangs-surge-worker-lost-tight-room",
	"three-engine-gangs-surge-set-back-tight-room",
	"three-engine-gangs-surge-scaled-up-tight-room",
	"three-engine-gangs-recreate-push-tight-room",
	"three-engine-gangs-recreate-set-back-tight-room",
	"three-engine-gangs-recreate-scaled-up-tight-room",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenSchedulerPressure...)
}

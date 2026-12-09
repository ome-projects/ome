package isvcreplay_test

// The gen-conflict family's rows of the settled-end table: a canary whose
// status writes a competing writer refuses once, then lets through.
var settledEndScenariosGenConflict = []string{
	// One refused status write while a step serves its split, or every write
	// refused until the run settles: the canary still completes every step
	// with each member on version 2 and the run closed.
	"two-engines-canary-status-write-refused-once-as-the-first-pause-ends",
	"two-engines-canary-every-status-write-refused-once-until-stable",
	"two-prefill-two-decode-canary-status-write-refused-once-as-the-first-pause-ends",
	"two-prefill-two-decode-canary-every-status-write-refused-once-until-stable",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenConflict...)
}

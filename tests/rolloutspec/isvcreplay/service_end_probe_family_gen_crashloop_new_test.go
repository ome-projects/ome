// The gen-crashloop-new family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The pushed-crash walks of the service lane: the engine pushed alone onto
// a version that exits at every start, held after three failed attempts
// and then fixed by a third version, with no rollout group. Every one
// settles with the engine on the fix and the other members untouched.
var settledEndScenariosGenCrashloopNew = []string{
	"four-four-two-engine-recreate-pushed-crash-at-start-held-then-fixed",
	"four-four-two-engine-surge-pushed-crash-at-start-held-then-fixed",
	"two-two-two-engine-in-place-pushed-crash-at-start-held-then-fixed",
	"two-two-two-engine-recreate-pushed-crash-at-start-held-then-fixed",
	"two-two-two-engine-surge-pushed-crash-at-start-held-then-fixed",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCrashloopNew...)
}

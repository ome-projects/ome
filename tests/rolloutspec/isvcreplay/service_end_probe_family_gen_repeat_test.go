// The gen-repeat family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The gen-repeat family's rows of the settled-end table: a canary that promotes
// on its own with the manager restarted three times while the first step
// serves; every walk completes with each engine on version 2 and the run closed.
var settledEndScenariosGenRepeat = []string{
	"two-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves",
	"three-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves",
	"four-engines-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves",
	"two-prefill-two-decode-and-two-routers-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves",
	"four-prefill-four-decode-and-two-routers-canary-half-then-all-the-manager-restarted-three-times-while-the-first-step-serves",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenRepeat...)
}

// The gen-budget family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The percent-budget walks of the service lane: every no-group push settles
// with the engine on version 2 and the decoder and routers untouched, and
// every four-step canary completes with each member on version 2.
var settledEndScenariosGenBudget = []string{
	"four-four-no-group-engine-surge-one-at-a-time",
	"four-four-no-group-engine-surge-two-at-a-time",
	"four-four-no-group-engine-surge-two-at-a-time-highest-prefill-crashing",
	"four-four-no-group-engine-drain-first-one-at-a-time",
	"four-four-no-group-engine-drain-first-two-at-a-time",
	"four-four-no-group-engine-drain-first-two-at-a-time-highest-prefill-crashing",
	"eight-eight-no-group-engine-surge-one-at-a-time",
	"eight-eight-no-group-engine-surge-two-at-a-time",
	"eight-eight-no-group-engine-surge-two-at-a-time-highest-prefill-crashing",
	"eight-eight-no-group-engine-surge-four-at-a-time",
	"eight-eight-no-group-engine-surge-four-at-a-time-highest-prefill-crashing",
	"eight-eight-no-group-engine-drain-first-one-at-a-time",
	"eight-eight-no-group-engine-drain-first-one-at-a-time-highest-prefill-crashing",
	"eight-eight-no-group-engine-drain-first-two-at-a-time",
	"eight-eight-no-group-engine-drain-first-four-at-a-time",
	"eight-eight-no-group-engine-drain-first-four-at-a-time-highest-prefill-crashing",
	"four-engines-four-step-timed-canary-completes",
	"prefill-decode-router-four-four-two-four-step-timed-canary-completes",
	"eight-engines-four-step-timed-canary-completes",
	"prefill-decode-router-eight-eight-two-four-step-timed-canary-completes",
	"gen-budget-four-engines-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-twenty-five-percent-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engines-drain-twenty-five-percent-crash-once-the-roll-runs",
	"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-four-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-four-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-eight-engines-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-eight-engines-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-once-the-roll-runs",
	"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs",
	"gen-budget-four-engines-drain-two-at-a-time-crash-as-the-push-lands",
	"gen-budget-four-engines-drain-two-at-a-time-crash-once-the-roll-runs",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenBudget...)
}

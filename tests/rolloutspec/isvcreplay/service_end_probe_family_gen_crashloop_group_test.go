// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The crash walks of the family: an engine alone or a prefill/decode pair
// beside two routers, pushed under a blueGreen group, a Sequential chain,
// a rolling group or a rolling group with a ratio band, the highest
// prefill Instance broken on version 1 as version 2 lands or one pass
// after the roll's first start; every one settles with the pushed sides on
// version 2, the run closed and the group Idle.
var settledEndScenariosGenCrashloopGroup = []string{
	"four-engines-bluegreen-drain-first-one-highest-engine-crash-as-the-push-lands",
	"four-engines-bluegreen-drain-first-one-highest-engine-crash-once-the-roll-runs",
	"four-engines-bluegreen-surge-one-highest-engine-crash-as-the-push-lands",
	"four-engines-bluegreen-surge-one-highest-engine-crash-once-the-roll-runs",
	"four-engines-rolling-drain-first-one-highest-engine-crash-as-the-push-lands",
	"four-engines-rolling-drain-first-one-highest-engine-crash-once-the-roll-runs",
	"four-engines-rolling-surge-one-highest-engine-crash-as-the-push-lands",
	"four-engines-rolling-surge-one-highest-engine-crash-once-the-roll-runs",
	"four-four-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"four-four-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands",
	"four-four-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"four-four-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-ratio-surge-one-highest-prefill-crash-as-the-push-lands",
	"four-four-ratio-surge-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-rolling-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"four-four-rolling-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-rolling-surge-one-highest-prefill-crash-as-the-push-lands",
	"four-four-rolling-surge-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"four-four-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"four-four-sequential-surge-one-highest-prefill-crash-as-the-push-lands",
	"four-four-sequential-surge-one-highest-prefill-crash-once-the-roll-runs",
	"three-three-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"three-three-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"three-three-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"three-three-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"three-three-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands",
	"three-three-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs",
	"two-two-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands",
	"two-two-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs",
	"two-two-ratio-surge-one-highest-prefill-crash-as-the-push-lands",
	"two-two-ratio-surge-one-highest-prefill-crash-once-the-roll-runs",
	"two-two-sequential-surge-one-highest-prefill-crash-as-the-push-lands",
	"two-two-sequential-surge-one-highest-prefill-crash-once-the-roll-runs",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCrashloopGroup...)
}

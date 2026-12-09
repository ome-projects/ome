package isvcreplay_test

// The gen-pause-repair family's rows of the settled-end table: the highest
// engine Instance crashes, the service is paused while its repair runs, the
// fix is pushed while paused or nothing, and the pause is removed; every walk
// ends with each member settled on the revision it was left on.
var settledEndScenariosGenPauseRepair = []string{
	"four-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused",
	"four-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused",
	"two-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused",
	"two-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused",
	"prefill-decode-four-four-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused",
	"prefill-decode-four-four-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused",
	"prefill-decode-four-four-no-group-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused",
	"prefill-decode-four-four-no-group-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenPauseRepair...)
}

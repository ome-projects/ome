package isvcreplay_test

// The gen-size family's rows of the settled-end table: a prefill/decode
// service of one or two Instances per Component with the engine alone pushed
// under each strategy, both sides scaled between one and two, and the
// three-step canary (10, 50 and 100 percent) on two engines and on two
// prefill, two decode and two routers;
// every walk ends with each member settled on one revision and no run open.
var settledEndScenariosGenSize = []string{
	"prefill-decode-one-one-no-group-engine-pushed-by-surge-beside-one-router",
	"prefill-decode-one-one-no-group-engine-pushed-by-recreate-beside-one-router",
	"prefill-decode-one-one-no-group-engine-pushed-by-in-place-beside-one-router",
	"prefill-decode-two-two-no-group-engine-pushed-by-surge-beside-two-routers",
	"prefill-decode-two-two-no-group-engine-pushed-by-recreate-beside-two-routers",
	"prefill-decode-two-two-no-group-engine-pushed-by-in-place-beside-two-routers",
	"prefill-decode-one-one-no-group-both-sides-scaled-up-to-two-beside-one-router",
	"prefill-decode-two-two-no-group-both-sides-scaled-down-to-one-beside-two-routers",
	"two-engines-ten-fifty-hundred-timed-canary-completes",
	"two-engines-ten-fifty-hundred-manual-canary-completes",
	"two-prefill-two-decode-two-routers-ten-fifty-hundred-timed-canary-completes",
	"two-prefill-two-decode-two-routers-ten-fifty-hundred-manual-canary-completes",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenSize...)
}

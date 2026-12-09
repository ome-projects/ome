// The gen-crashloop family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The crash walks of the service lane: a prefill/decode service beside two
// routers, the highest prefill Instance crashing on version 1 as version 2
// lands, the engine pushed alone or both sides under a rolling group;
// every one settles with the pushed sides on version 2.
var settledEndScenariosGenCrashloop = []string{
	"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-drain-first-two-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-eight-eight-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-eight-eight-rolling-group-beside-two-routers-both-sides-pushed-drain-first-two-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-four-four-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-four-four-rolling-group-beside-two-routers-both-sides-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-two-two-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
	"prefill-decode-two-two-rolling-group-beside-two-routers-both-sides-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCrashloop...)
}

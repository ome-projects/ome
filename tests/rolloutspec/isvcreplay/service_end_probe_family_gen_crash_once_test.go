package isvcreplay_test

// The gen-crash-once family's rows of the settled-end table: the engine
// pushed beside a router or a decoder whose pod's runner exits once, and
// the engine pushed together with the router or the decoder whose first
// new pod's runner exits once; every walk ends with each member settled on
// the revision it was left on.
var settledEndScenariosGenCrashOnce = []string{
	"engine-four-behind-two-routers-engine-pushed-by-surge-one-at-a-time-while-the-highest-router-pod-restarts-once",
	"engine-four-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-at-start",
	"engine-four-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-after-ready",
	"engine-two-behind-two-routers-engine-pushed-by-surge-one-at-a-time-while-the-highest-router-pod-restarts-once",
	"engine-two-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-at-start",
	"engine-two-behind-two-routers-both-pushed-by-surge-one-at-a-time-the-first-new-router-pod-exits-once-after-ready",
	"prefill-decode-four-four-no-group-engine-pushed-by-surge-one-at-a-time-while-the-highest-decoder-pod-restarts-once",
	"prefill-decode-two-two-no-group-engine-pushed-by-surge-one-at-a-time-while-the-highest-decoder-pod-restarts-once",
	"prefill-decode-four-four-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-at-start",
	"prefill-decode-four-four-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-after-ready",
	"prefill-decode-two-two-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-at-start",
	"prefill-decode-two-two-rolling-both-pushed-by-surge-one-at-a-time-the-first-new-decoder-pod-exits-once-after-ready",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCrashOnce...)
}

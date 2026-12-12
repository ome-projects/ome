package isvcreplay_test

// The gen-crashloop-idle family's rows of the settled-end table: a service at
// rest under every group kind, one member's highest Instance crashing and
// repaired; every walk ends with each member settled on the revision it ran.
var settledEndScenariosGenCrashloopIdle = []string{
	"four-engines-two-routers-no-group-highest-engine-crashing-at-rest-repaired",
	"four-engines-two-routers-no-group-highest-router-crashing-at-rest-repaired",
	"four-engines-two-routers-rolling-highest-engine-crashing-at-rest-repaired",
	"four-engines-two-routers-bluegreen-highest-engine-crashing-at-rest-repaired",
	"four-engines-two-routers-canary-highest-engine-crashing-at-rest-repaired",
	"two-engines-two-routers-no-group-highest-engine-crashing-at-rest-repaired",
	"two-engines-two-routers-no-group-highest-router-crashing-at-rest-repaired",
	"two-engines-two-routers-rolling-highest-engine-crashing-at-rest-repaired",
	"two-engines-two-routers-bluegreen-highest-engine-crashing-at-rest-repaired",
	"two-engines-two-routers-canary-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-no-group-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-no-group-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-four-four-rolling-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-rolling-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-four-four-bluegreen-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-bluegreen-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-four-four-canary-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-canary-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-four-four-sequential-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-four-four-sequential-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-two-two-no-group-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-two-two-no-group-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-two-two-rolling-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-two-two-rolling-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-two-two-bluegreen-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-two-two-bluegreen-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-two-two-canary-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-two-two-canary-highest-decoder-crashing-at-rest-repaired",
	"prefill-decode-two-two-sequential-highest-engine-crashing-at-rest-repaired",
	"prefill-decode-two-two-sequential-highest-decoder-crashing-at-rest-repaired",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCrashloopIdle...)
}

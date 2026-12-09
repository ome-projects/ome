package isvcreplay_test

// The gen-readiness family's rows of the settled-end table: four or two
// engines beside two routers, with or without a decoder side, under no
// rollout group; the highest engine pod stops passing readiness at rest and
// passes again, or the engine alone is pushed to a revision whose pods never
// pass readiness, ended at the Instance ready timeout and followed by the
// fix push, under each strategy; every walk ends with each member settled on
// one revision and no run open. The walks whose pod never passes again end
// with that Instance out of rotation and take no row.
var settledEndScenariosGenReadiness = []string{
	"prefill-decode-router-four-four-two-highest-engine-not-ready-for-a-while",
	"four-engines-two-routers-highest-engine-not-ready-for-a-while",
	"two-engines-two-routers-highest-engine-not-ready-for-a-while",
	"prefill-decode-router-two-two-two-highest-engine-not-ready-for-a-while",
	"prefill-decode-router-four-four-two-engine-surge-push-never-ready-then-fixed",
	"prefill-decode-router-four-four-two-engine-recreate-push-never-ready-then-fixed",
	"prefill-decode-router-four-four-two-engine-in-place-push-never-ready-then-fixed",
	"four-engines-two-routers-engine-surge-push-never-ready-then-fixed",
	"four-engines-two-routers-engine-recreate-push-never-ready-then-fixed",
	"four-engines-two-routers-engine-in-place-push-never-ready-then-fixed",
	"two-engines-two-routers-engine-surge-push-never-ready-then-fixed",
	"two-engines-two-routers-engine-recreate-push-never-ready-then-fixed",
	"two-engines-two-routers-engine-in-place-push-never-ready-then-fixed",
	"prefill-decode-router-two-two-two-engine-surge-push-never-ready-then-fixed",
	"prefill-decode-router-two-two-two-engine-recreate-push-never-ready-then-fixed",
	"prefill-decode-router-two-two-two-engine-in-place-push-never-ready-then-fixed",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenReadiness...)
}

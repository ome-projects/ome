package replay_test

// The walks of gen-canary-crash play to their end: OME builds the broken
// Instance again on version 1, the canary releases it last, and every
// Instance ends on version 2 with no operation open.
var rollEndScenariosGenCanaryCrash = []string{
	"gen-canary-crash-one-held-crash-at-start-surge-one-recreate-on-restart",
	"gen-canary-crash-one-held-crash-at-start-surge-one-recreate-on-restart-late",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-late",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-repair-waits",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-step-first",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-recreate-on-restart",
	"gen-canary-crash-one-held-crash-after-ready-surge-one-recreate-on-restart-late",
	"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart",
	"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-late",
	"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-repair-waits",
	"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-step-first",
	"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none",
	"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-late",
	"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-slow-rebuild",
	"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-repair-waits",
	"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-step-first",
	"gen-canary-crash-one-held-crash-at-start-surge-two-recreate-on-restart",
	"gen-canary-crash-one-held-crash-at-start-surge-two-recreate-on-restart-late",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-late",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-repair-waits",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-step-first",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-recreate-on-restart",
	"gen-canary-crash-one-held-crash-after-ready-surge-two-recreate-on-restart-late",
	"gen-canary-crash-one-held-image-pull-surge-two-policy-none",
	"gen-canary-crash-one-held-image-pull-surge-two-policy-none-late",
	"gen-canary-crash-one-held-image-pull-surge-two-policy-none-repair-waits",
	"gen-canary-crash-one-held-image-pull-surge-two-policy-none-step-first",
	"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart",
	"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-late",
	"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-repair-waits",
	"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-step-first",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryCrash...)
}

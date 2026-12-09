package replay_test

// All eight engines must serve before the fault. The broken engine can then
// take one out of service. Each case allows one or two extra pods for the roll.
var rollBudgetScenariosGenCanaryCrash = []rollBudget{
	{"gen-canary-crash-one-held-crash-at-start-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-one-recreate-on-restart-late", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-late", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-repair-waits", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-policy-none-step-first", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-one-recreate-on-restart-late", 9, 7},
	{"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-late", 9, 7},
	{"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-repair-waits", 9, 7},
	{"gen-canary-crash-one-held-image-pull-surge-one-recreate-on-restart-step-first", 9, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-late", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-slow-rebuild", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-repair-waits", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-policy-none-step-first", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-one-held-crash-at-start-surge-two-recreate-on-restart-late", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-late", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-repair-waits", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-policy-none-step-first", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-one-held-crash-after-ready-surge-two-recreate-on-restart-late", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-policy-none-late", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-policy-none-repair-waits", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-policy-none-step-first", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-late", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-repair-waits", 10, 7},
	{"gen-canary-crash-one-held-image-pull-surge-two-recreate-on-restart-step-first", 10, 7},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCanaryCrash...)
}

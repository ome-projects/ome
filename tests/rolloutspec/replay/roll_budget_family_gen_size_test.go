// The gen-size family's rows of the table, written from the walks' facts.

package replay_test

// The small-fleet walks: one and two Instances pushed, scaled and pushed
// beside a crash loop. A surge peaks one pod over the count; a recreate or an
// in-place roll never exceeds it. The serving minimum is the count less the
// one Instance the roll or the crash takes, so one Instance under a drain-first
// roll serves nothing for a while, the configured outcome at this size. The
// two drain-first walks at two Instances take their rows here too.
var rollBudgetScenariosGenSize = []rollBudget{
	{"one-instance-crashing-after-load-then-in-place-push-policy-none", 1, 0},
	{"one-instance-crashing-after-load-then-in-place-push-recreate-instance", 1, 0},
	{"one-instance-crashing-after-load-then-recreate-push-policy-none", 1, 0},
	{"one-instance-crashing-after-load-then-recreate-push-recreate-instance", 1, 0},
	{"one-instance-crashing-at-start-then-in-place-push-policy-none", 1, 0},
	{"one-instance-crashing-at-start-then-in-place-push-recreate-instance", 1, 0},
	{"one-instance-crashing-at-start-then-recreate-push-policy-none", 1, 0},
	{"one-instance-crashing-at-start-then-recreate-push-recreate-instance", 1, 0},
	{"one-instance-plain-push-in-place", 1, 0},
	{"one-instance-plain-push-recreate", 1, 0},
	{"one-instance-scaled-up-to-two-under-in-place", 2, 1},
	{"one-instance-scaled-up-to-two-under-recreate", 2, 1},
	{"one-instance-scaled-up-to-two-under-surge", 2, 1},
	{"one-instance-surge-push-crashing-after-load-policy-none", 2, 0},
	{"one-instance-surge-push-crashing-after-load-recreate-instance", 2, 0},
	{"one-instance-surge-push-crashing-at-start-policy-none", 2, 0},
	{"one-instance-surge-push-crashing-at-start-recreate-instance", 2, 0},
	{"two-instances-in-place-push-last-crashing-after-load-policy-none", 2, 1},
	{"two-instances-in-place-push-last-crashing-after-load-recreate-instance", 2, 1},
	{"two-instances-in-place-push-last-crashing-at-start-policy-none", 2, 1},
	{"two-instances-in-place-push-last-crashing-at-start-recreate-instance", 2, 1},
	{"two-instances-plain-push-in-place-one-at-a-time", 2, 1},
	{"two-instances-plain-push-recreate-one-at-a-time", 2, 1},
	{"two-instances-recreate-push-last-crashing-after-load-policy-none", 2, 1},
	{"two-instances-recreate-push-last-crashing-after-load-recreate-instance", 2, 1},
	{"two-instances-recreate-push-last-crashing-at-start-policy-none", 2, 1},
	{"two-instances-recreate-push-last-crashing-at-start-recreate-instance", 2, 1},
	{"two-instances-scaled-down-to-one-under-in-place", 2, 1},
	{"two-instances-scaled-down-to-one-under-recreate", 2, 1},
	{"two-instances-scaled-down-to-one-under-surge", 2, 1},
	{"two-instances-surge-push-last-crashing-after-load-policy-none", 3, 1},
	{"two-instances-surge-push-last-crashing-after-load-recreate-instance", 3, 1},
	{"two-instances-surge-push-last-crashing-at-start-policy-none", 3, 1},
	{"two-instances-surge-push-last-crashing-at-start-recreate-instance", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenSize...)
}

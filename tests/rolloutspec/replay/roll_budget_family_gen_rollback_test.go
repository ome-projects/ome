// The gen-rollback family's rows of the budget table, written from the
// walks' facts. Every walk here has one Instance out of service beyond the
// roll's drain budget: the pushed revision's first pod turned Ready and its
// runner then exited, or the highest Instance was broken before the push
// and stays broken. The ceiling is the most Instances' worth of live pods
// the golden shows. The serving minimum is the count less the drain budget,
// less that one Instance. On the two walks that state a minimum of zero (two
// gangs under recreate or in-place, where the drain budget allows one gang
// down and the leader whose runner exited takes the other) no tick can serve
// under the minimum, so the row holds their ceiling alone.

package replay_test

var rollBudgetScenariosGenRollback = []rollBudget{
	{"four-instances-recreate-one-at-a-time-a-promoted-pod-loses-readiness-and-holds-the-next-start-until-the-grace-passes", 4, 2},
	{"four-instances-in-place-pushed-to-a-crash-after-ready-set-back-while-held", 4, 2},
	{"four-instances-recreate-pushed-to-a-crash-after-ready-set-back-while-held", 4, 2},
	{"four-instances-surge-pushed-to-a-crash-after-ready-set-back-while-held", 5, 3},
	{"four-instances-surge-pushed-to-a-crash-after-ready-once-set-back-while-held", 5, 3},
	{"four-instances-surge-pushed-to-a-crash-mid-surge-once-set-back-while-held", 5, 3},
	{"four-instances-recreate-one-at-a-time-the-highest-instance-broken-before-the-push-unready-past-the-grace-not-passing-readiness-for-good-rolled-back-at-the-first-new-pod", 4, 3},
	{"four-instances-in-place-one-at-a-time-the-highest-instance-broken-before-the-push-unready-past-the-grace-not-passing-readiness-until-the-set-back-rolled-back-at-the-last-instance", 4, 3},
	{"four-instances-surge-highest-missing-key-for-good-set-back-at-settling", 4, 3},
	{"four-instances-surge-highest-missing-key-for-good-set-back-at-first-new-pod", 4, 3},
	{"four-instances-surge-highest-not-passing-readiness-for-good-set-back-at-settling", 5, 3},
	{"two-gangs-in-place-pushed-to-a-crash-after-ready-set-back-while-held", 2, 0},
	{"two-gangs-recreate-pushed-to-a-crash-after-ready-set-back-while-held", 2, 0},
	{"two-gangs-surge-pushed-to-a-crash-after-ready-set-back-while-held", 3, 1},
	{"two-gangs-surge-pushed-to-a-crash-after-ready-set-back-before-next-gang-ready", 3, 1},
	{"two-gangs-surge-pushed-to-a-crash-after-ready-once-set-back-while-held", 3, 1},
	{"two-gangs-surge-pushed-to-a-crash-after-ready-once-set-back-while-held-annotation-push", 3, 1},
	{"two-gangs-surge-pushed-to-a-crash-mid-surge-once-set-back-while-held", 3, 1},
	{"two-gangs-surge-pushed-to-a-crash-mid-surge-once-set-back-while-held-annotation-push", 3, 1},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-settling", 2, 1},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-settling-annotation-push", 2, 1},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-first-new-pod", 2, 1},
	{"two-gangs-surge-highest-not-passing-readiness-for-good-set-back-at-settling", 2, 1},
	{"two-gangs-surge-highest-not-passing-readiness-for-good-set-back-at-settling-annotation-push", 2, 1},
	{"gen-rollback-four-recreate-readiness-pushed-early-set-back-at-first-new-pod", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRollback...)
}

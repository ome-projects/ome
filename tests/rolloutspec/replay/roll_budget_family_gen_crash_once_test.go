// The gen-crash-once family's rows of the budget table, written from the
// walks' facts: the ceiling is the count where nothing is pushed and the
// count plus the surge allowance under a surge; the serving minimum is the
// count less the one Instance whose runner restarts, and less the one a
// drain-first roll has down beside it.

package replay_test

var rollBudgetScenariosGenCrashOnce = []rollBudget{
	{"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none", 4, 4},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", 4, 4},
	{"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none", 5, 4},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance", 5, 4},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", 5, 4},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", 5, 4},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", 4, 3},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", 5, 3},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", 4, 3},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 4, 3},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-none", 2, 2},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", 2, 2},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none", 3, 2},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance", 3, 2},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none", 3, 2},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance", 3, 2},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none", 2, 1},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", 3, 1},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", 2, 1},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 2, 1},
	{"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none", 2, 2},
	{"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", 2, 2},
	{"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none", 2, 1},
	{"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 2, 1},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", 3, 2},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", 3, 2},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", 3, 1},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCrashOnce...)
}

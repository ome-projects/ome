// The gen-pause-repair family's rows of the table, written from the walks' facts.

package replay_test

// The pause-around-a-repair walks: the ceiling is the count where nothing
// is pushed and the count plus the surge allowance where a fix is pushed
// while paused; the serving minimum is the count less the one Instance
// that crashed, which the roll's drain allowance keeps as well.
var rollBudgetScenariosGenPauseRepair = []rollBudget{
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-under-restart-policy-none", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-none", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-before-the-repair-opens-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-while-the-repair-runs-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-after-the-repair-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 5, 3},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-under-restart-policy-none", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-none", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-before-the-repair-opens-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-while-the-repair-runs-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-after-the-repair-under-restart-policy-recreate-instance", 2, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenPauseRepair...)
}

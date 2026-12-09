// The gen-readiness family's rows of the table, written from the walks' facts.

package replay_test

// The readiness walks: a pod that stops passing readiness at rest leaves one
// Instance out of rotation and nothing surges, under either restart policy;
// a push whose pods never pass readiness peaks one Instance over the count
// by surge and serves the whole count, or serves one Instance fewer under a
// recreate or an in-place roll that falls back to a recreate, until the fix
// lands. The four idle walks under policy None take their rows here too.
var rollBudgetScenariosGenReadiness = []rollBudget{
	{"a-surge-keeps-its-source-while-a-promoted-pod-fails-readiness", 5, 3},
	{"four-instances-highest-instance-not-ready-passes-again-recreate-on-restart", 4, 3},
	{"four-instances-highest-instance-not-ready-still-failing-recreate-on-restart", 4, 3},
	{"four-instances-highest-instance-not-ready-the-probe-passes-again", 4, 3},
	{"four-instances-highest-instance-not-ready-the-probe-still-failing", 4, 3},
	{"four-instances-in-place-push-never-ready-then-fixed", 4, 3},
	{"four-instances-in-place-push-never-ready-then-fixed-recreate-on-restart", 4, 3},
	{"four-instances-recreate-push-never-ready-then-fixed", 4, 3},
	{"four-instances-recreate-push-never-ready-then-fixed-recreate-on-restart", 4, 3},
	{"four-instances-surge-push-never-ready-then-fixed", 5, 4},
	{"four-instances-surge-push-never-ready-then-fixed-recreate-on-restart", 5, 4},
	{"two-gangs-highest-instance-not-ready-the-probe-passes-again", 2, 1},
	{"two-gangs-highest-instance-not-ready-the-probe-still-failing", 2, 1},
	{"two-gangs-highest-leader-not-ready-passes-again-recreate-on-restart", 2, 1},
	{"two-gangs-highest-leader-not-ready-still-failing-recreate-on-restart", 2, 1},
	{"two-gangs-in-place-push-never-ready-then-fixed", 2, 1},
	{"two-gangs-in-place-push-never-ready-then-fixed-recreate-on-restart", 2, 1},
	{"two-gangs-recreate-push-never-ready-then-fixed", 2, 1},
	{"two-gangs-recreate-push-never-ready-then-fixed-recreate-on-restart", 2, 1},
	{"two-gangs-surge-push-never-ready-then-fixed", 3, 2},
	{"two-gangs-surge-push-never-ready-then-fixed-recreate-on-restart", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadiness...)
}

// The gen-imagepull family's rows of the table, written from the walks' facts.

package replay_test

// The pull-failure walks of the Instance lane. The highest Instance's pod
// is pointed at an image that cannot be pulled in the pass that reads the
// push: a recreate or an in-place roll stays at the count, and one
// Instance, the broken one, is out until the roll rebuilds it. The same
// break one pass later lands beside the roll's open start: a surge peaks
// one Instance over the count with one Instance out, a recreate or an
// in-place roll has two out, the broken one and the one it is updating.
var rollBudgetScenariosGenImagepull = []rollBudget{
	{"four-instances-in-place-only-pull-failure-as-the-push-lands-policy-none", 4, 3},
	{"four-instances-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart", 4, 3},
	{"four-instances-in-place-only-pull-failure-once-the-roll-runs-policy-none", 4, 2},
	{"four-instances-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart", 4, 2},
	{"four-instances-in-place-pull-failure-as-the-push-lands-policy-none", 4, 3},
	{"four-instances-in-place-pull-failure-as-the-push-lands-recreate-on-restart", 4, 3},
	{"four-instances-in-place-pull-failure-once-the-roll-runs-policy-none", 4, 2},
	{"four-instances-in-place-pull-failure-once-the-roll-runs-recreate-on-restart", 4, 2},
	{"four-instances-recreate-pull-failure-as-the-push-lands-recreate-on-restart", 4, 3},
	{"four-instances-recreate-pull-failure-once-the-roll-runs-recreate-on-restart", 4, 2},
	{"four-instances-surge-pull-failure-once-the-roll-runs-recreate-on-restart", 5, 3},
	{"two-gangs-in-place-only-pull-failure-as-the-push-lands-policy-none", 2, 1},
	{"two-gangs-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart", 2, 1},
	{"two-gangs-in-place-only-pull-failure-once-the-roll-runs-policy-none", 2, 0},
	{"two-gangs-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart", 2, 0},
	{"two-gangs-in-place-pull-failure-as-the-push-lands-policy-none", 2, 1},
	{"two-gangs-in-place-pull-failure-as-the-push-lands-recreate-on-restart", 2, 1},
	{"two-gangs-in-place-pull-failure-once-the-roll-runs-policy-none", 2, 0},
	{"two-gangs-in-place-pull-failure-once-the-roll-runs-recreate-on-restart", 2, 0},
	{"two-gangs-recreate-pull-failure-as-the-push-lands-recreate-on-restart", 2, 1},
	{"two-gangs-recreate-pull-failure-once-the-roll-runs-recreate-on-restart", 2, 0},
	{"two-gangs-surge-pull-failure-once-the-roll-runs-recreate-on-restart", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenImagepull...)
}

// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package replay_test

// The crash walks of the Instance lane this family adds: the most
// Instances' worth of live pods each golden shows and the fewest Instances
// serving once the set stood. Three gangs under recreate with the crash in
// the pass that reads the push stay at the count with one gang out. With
// the crash one pass after the push a surge peaks one over the count with
// one Instance out, and a recreate has two out: the crashing Instance and
// the one the roll is rebuilding. Behind a gate that holds every fresh
// start the crashing Instance is the only one out until the gate opens.
var rollBudgetScenariosGenCrashloopGroup = []rollBudget{
	{"four-instances-recreate-crash-after-load-behind-a-held-gate-policy-none", 4, 3},
	{"four-instances-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", 4, 3},
	{"four-instances-recreate-crash-after-load-once-the-roll-runs-policy-none", 4, 2},
	{"four-instances-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", 4, 2},
	{"four-instances-recreate-crash-at-start-behind-a-held-gate-policy-none", 4, 3},
	{"four-instances-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", 4, 3},
	{"four-instances-recreate-crash-at-start-once-the-roll-runs-policy-none", 4, 2},
	{"four-instances-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", 4, 2},
	{"four-instances-surge-crash-after-load-behind-a-held-gate-policy-none", 5, 3},
	{"four-instances-surge-crash-after-load-behind-a-held-gate-recreate-on-restart", 5, 3},
	{"four-instances-surge-crash-after-load-once-the-roll-runs-policy-none", 5, 3},
	{"four-instances-surge-crash-after-load-once-the-roll-runs-recreate-on-restart", 5, 3},
	{"four-instances-surge-crash-at-start-behind-a-held-gate-policy-none", 5, 3},
	{"four-instances-surge-crash-at-start-behind-a-held-gate-recreate-on-restart", 5, 3},
	{"four-instances-surge-crash-at-start-once-the-roll-runs-policy-none", 5, 3},
	{"four-instances-surge-crash-at-start-once-the-roll-runs-recreate-on-restart", 5, 3},
	{"three-gangs-recreate-crash-after-load-as-the-push-lands-policy-none", 3, 2},
	{"three-gangs-recreate-crash-after-load-as-the-push-lands-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-crash-after-load-behind-a-held-gate-policy-none", 3, 2},
	{"three-gangs-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-crash-after-load-once-the-roll-runs-policy-none", 3, 1},
	{"three-gangs-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", 3, 1},
	{"three-gangs-recreate-crash-at-start-as-the-push-lands-policy-none", 3, 2},
	{"three-gangs-recreate-crash-at-start-as-the-push-lands-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-crash-at-start-behind-a-held-gate-policy-none", 3, 2},
	{"three-gangs-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-crash-at-start-once-the-roll-runs-policy-none", 3, 1},
	{"three-gangs-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", 3, 1},
	{"two-gangs-surge-crash-after-load-behind-a-held-gate-policy-none", 3, 1},
	{"two-gangs-surge-crash-after-load-behind-a-held-gate-recreate-on-restart", 3, 1},
	{"two-gangs-surge-crash-after-load-once-the-roll-runs-policy-none", 3, 1},
	{"two-gangs-surge-crash-after-load-once-the-roll-runs-recreate-on-restart", 3, 1},
	{"two-gangs-surge-crash-at-start-behind-a-held-gate-policy-none", 3, 1},
	{"two-gangs-surge-crash-at-start-behind-a-held-gate-recreate-on-restart", 3, 1},
	{"two-gangs-surge-crash-at-start-once-the-roll-runs-policy-none", 3, 1},
	{"two-gangs-surge-crash-at-start-once-the-roll-runs-recreate-on-restart", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCrashloopGroup...)
}

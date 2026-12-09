// The gen-crashloop-new family's rows of the table, written from the walks' facts.

package replay_test

// The pushed-crash walks of the Instance lane this family adds: the most
// Instances' worth of live pods each golden shows and the fewest Instances
// serving once the set stood. The pushed version exits at every start, so
// it never serves. A surge runs one extra set of pods, the failed
// replacement and later the fix's, and every Instance keeps serving. A
// drain-first or in-place roll stays at the count with one Instance out:
// the one the three failed attempts hold, then each Instance the fix takes.
var rollBudgetScenariosGenCrashloopNew = []rollBudget{
	{"four-instances-recreate-pushed-crash-at-start-then-fixed-policy-none", 4, 3},
	{"four-instances-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", 4, 3},
	{"four-instances-surge-pushed-crash-at-start-then-fixed-policy-none", 5, 4},
	{"four-instances-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", 5, 4},
	{"two-gangs-in-place-pushed-crash-at-start-then-fixed-policy-none", 2, 1},
	{"two-gangs-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", 2, 1},
	{"two-gangs-recreate-pushed-crash-at-start-then-fixed-policy-none", 2, 1},
	{"two-gangs-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", 2, 1},
	{"two-gangs-surge-pushed-crash-at-start-then-fixed-policy-none", 3, 2},
	{"two-gangs-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", 3, 2},
	{"four-instances-in-place-pushed-crash-at-start-then-fixed-policy-none", 4, 3},
	{"four-instances-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCrashloopNew...)
}

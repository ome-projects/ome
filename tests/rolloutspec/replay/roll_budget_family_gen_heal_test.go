// The gen-heal family's rows of the table, written from the walks' facts.

package replay_test

// The missing-key walks of the Instance lane this family adds: four single
// pods or two gangs of a leader and a worker at rest, the ConfigMap key of
// the highest Instance removed and put back. Nothing rolls, so no walk ever
// runs more pods than its count. The broken Instance is the only one out,
// whether its own pod waits or a repair rebuilds it, so each walk serves one
// under its count at the least.
var rollBudgetScenariosKeyPutBack = []rollBudget{
	{"four-instances-settled-pod-missing-key-put-back-in-time-policy-none", 4, 3},
	{"four-instances-settled-pod-missing-key-put-back-after-failed-policy-none", 4, 3},
	{"four-instances-settled-pod-missing-key-put-back-in-time-recreate-on-restart", 4, 3},
	{"four-instances-settled-pod-missing-key-put-back-after-failed-recreate-on-restart", 4, 3},
	{"four-instances-fresh-pod-missing-key-put-back-in-time-policy-none", 4, 3},
	{"four-instances-fresh-pod-missing-key-put-back-in-time-late-start-policy-none", 4, 3},
	{"four-instances-fresh-pod-missing-key-put-back-after-failed-policy-none", 4, 3},
	{"four-instances-fresh-pod-missing-key-put-back-in-time-recreate-on-restart", 4, 3},
	{"four-instances-fresh-pod-missing-key-put-back-after-failed-recreate-on-restart", 4, 3},
	{"two-gangs-settled-leader-missing-key-put-back-in-time-policy-none", 2, 1},
	{"two-gangs-settled-leader-missing-key-put-back-after-failed-policy-none", 2, 1},
	{"two-gangs-settled-leader-missing-key-put-back-in-time-recreate-on-restart", 2, 1},
	{"two-gangs-settled-leader-missing-key-put-back-after-failed-recreate-on-restart", 2, 1},
	{"two-gangs-fresh-leader-missing-key-put-back-in-time-policy-none", 2, 1},
	{"two-gangs-fresh-leader-missing-key-put-back-in-time-late-start-policy-none", 2, 1},
	{"two-gangs-fresh-leader-missing-key-put-back-after-failed-policy-none", 2, 1},
	{"two-gangs-fresh-leader-missing-key-put-back-in-time-recreate-on-restart", 2, 1},
	{"two-gangs-fresh-leader-missing-key-put-back-after-failed-recreate-on-restart", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosKeyPutBack...)
}

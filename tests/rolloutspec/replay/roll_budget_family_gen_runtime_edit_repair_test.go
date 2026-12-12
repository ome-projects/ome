// The gen-runtime-edit-repair family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds: three single-pod
// Instances, the highest one broken by a crash at every start or by its
// runner stopped after Ready, and a runtime edit. Each row gives the most
// Instances' worth of live pods the golden shows and the fewest Instances
// serving. A surge peaks at four pods and keeps two Instances serving
// beside the broken one. A recreate or an in-place roll stays at three
// pods. It keeps two serving while the broken Instance is the only one out,
// and one when the break lands while the roll has a healthy Instance out.
// The walks in which nothing breaks keep three serving under a surge and
// two under the other strategies.
var rollBudgetScenariosGenRuntimeEditRepair = []rollBudget{
	{"three-instances-in-place-crash-after-load-then-env-edit-recreate-on-restart", 3, 2},
	{"three-instances-in-place-crash-after-load-then-image-edit-recreate-on-restart", 3, 2},
	{"three-instances-in-place-crash-at-start-then-env-edit-policy-none", 3, 2},
	{"three-instances-in-place-crash-at-start-then-env-edit-recreate-on-restart", 3, 2},
	{"three-instances-in-place-crash-at-start-then-image-edit-policy-none", 3, 2},
	{"three-instances-in-place-crash-at-start-then-image-edit-recreate-on-restart", 3, 2},
	{"three-instances-in-place-env-edit-rolls-every-instance-policy-none", 3, 2},
	{"three-instances-in-place-env-edit-rolls-every-instance-recreate-on-restart", 3, 2},
	{"three-instances-in-place-env-edit-then-crash-after-load-policy-none", 3, 1},
	{"three-instances-in-place-env-edit-then-crash-after-load-recreate-on-restart", 3, 1},
	{"three-instances-in-place-env-edit-then-crash-at-start-policy-none", 3, 1},
	{"three-instances-in-place-env-edit-then-crash-at-start-recreate-on-restart", 3, 1},
	{"three-instances-in-place-env-edit-with-crash-after-load-policy-none", 3, 2},
	{"three-instances-in-place-env-edit-with-crash-after-load-recreate-on-restart", 3, 2},
	{"three-instances-in-place-env-edit-with-crash-at-start-policy-none", 3, 2},
	{"three-instances-in-place-env-edit-with-crash-at-start-recreate-on-restart", 3, 2},
	{"three-instances-in-place-image-edit-rolls-every-instance-policy-none", 3, 2},
	{"three-instances-in-place-image-edit-rolls-every-instance-recreate-on-restart", 3, 2},
	{"three-instances-in-place-image-edit-then-crash-after-load-policy-none", 3, 1},
	{"three-instances-in-place-image-edit-then-crash-after-load-recreate-on-restart", 3, 1},
	{"three-instances-in-place-image-edit-then-crash-at-start-policy-none", 3, 1},
	{"three-instances-in-place-image-edit-then-crash-at-start-recreate-on-restart", 3, 1},
	{"three-instances-in-place-image-edit-with-crash-after-load-policy-none", 3, 2},
	{"three-instances-in-place-image-edit-with-crash-after-load-recreate-on-restart", 3, 2},
	{"three-instances-in-place-image-edit-with-crash-at-start-policy-none", 3, 2},
	{"three-instances-in-place-image-edit-with-crash-at-start-recreate-on-restart", 3, 2},
	{"three-instances-recreate-crash-after-load-then-runtime-edit-recreate-on-restart", 3, 2},
	{"three-instances-recreate-crash-at-start-then-runtime-edit-policy-none", 3, 2},
	{"three-instances-recreate-crash-at-start-then-runtime-edit-recreate-on-restart", 3, 2},
	{"three-instances-recreate-runtime-edit-rolls-every-instance-policy-none", 3, 2},
	{"three-instances-recreate-runtime-edit-rolls-every-instance-recreate-on-restart", 3, 2},
	{"three-instances-recreate-runtime-edit-then-crash-after-load-policy-none", 3, 1},
	{"three-instances-recreate-runtime-edit-then-crash-after-load-recreate-on-restart", 3, 1},
	{"three-instances-recreate-runtime-edit-then-crash-at-start-policy-none", 3, 1},
	{"three-instances-recreate-runtime-edit-then-crash-at-start-recreate-on-restart", 3, 1},
	{"three-instances-recreate-runtime-edit-with-crash-after-load-policy-none", 3, 2},
	{"three-instances-recreate-runtime-edit-with-crash-after-load-recreate-on-restart", 3, 2},
	{"three-instances-recreate-runtime-edit-with-crash-at-start-policy-none", 3, 2},
	{"three-instances-recreate-runtime-edit-with-crash-at-start-recreate-on-restart", 3, 2},
	{"three-instances-surge-crash-after-load-then-runtime-edit-recreate-on-restart", 4, 2},
	{"three-instances-surge-crash-at-start-then-runtime-edit-policy-none", 4, 2},
	{"three-instances-surge-crash-at-start-then-runtime-edit-recreate-on-restart", 4, 2},
	{"three-instances-surge-runtime-edit-rolls-every-instance-policy-none", 4, 3},
	{"three-instances-surge-runtime-edit-rolls-every-instance-recreate-on-restart", 4, 3},
	{"three-instances-surge-runtime-edit-then-crash-after-load-policy-none", 4, 2},
	{"three-instances-surge-runtime-edit-then-crash-after-load-recreate-on-restart", 4, 2},
	{"three-instances-surge-runtime-edit-then-crash-at-start-policy-none", 4, 2},
	{"three-instances-surge-runtime-edit-then-crash-at-start-recreate-on-restart", 4, 2},
	{"three-instances-surge-runtime-edit-with-crash-after-load-policy-none", 4, 2},
	{"three-instances-surge-runtime-edit-with-crash-after-load-recreate-on-restart", 4, 2},
	{"three-instances-surge-runtime-edit-with-crash-at-start-policy-none", 4, 2},
	{"three-instances-surge-runtime-edit-with-crash-at-start-recreate-on-restart", 4, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditRepair...)
}

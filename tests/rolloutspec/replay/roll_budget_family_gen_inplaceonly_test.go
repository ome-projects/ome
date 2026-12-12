// The gen-inplaceonly family's rows of the table, written from the walks' facts.

package replay_test

// The in-place-only walks at four single pods and four gangs of two: nothing
// surges, so the most Instances' worth of live pods is the count, and one
// Instance is out of service at a time, whether the roll took it or a
// crash did, so the fewest serving is three.
var rollBudgetScenariosGenInplaceonly = []rollBudget{
	{"in-place-only-four-instances-image-push-none", 4, 3},
	{"in-place-only-four-instances-env-edit-refused-then-corrected-none", 4, 3},
	{"in-place-only-four-instances-request-edit-refused-then-corrected-none", 4, 3},
	{"in-place-only-four-instances-image-push-recreate-instance", 4, 3},
	{"in-place-only-four-instances-env-edit-refused-then-corrected-recreate-instance", 4, 3},
	{"in-place-only-four-instances-request-edit-refused-then-corrected-recreate-instance", 4, 3},
	{"in-place-only-four-instances-crash-at-start-at-rest-none", 4, 3},
	{"in-place-only-four-instances-crash-at-start-at-rest-recreate-instance", 4, 3},
	{"in-place-only-four-instances-crash-after-load-at-rest-recreate-instance", 4, 3},
	{"in-place-only-four-instances-crash-under-refused-env-edit-none", 4, 3},
	{"in-place-only-four-instances-crash-under-refused-env-edit-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-image-push-rebuilds-each-gang-none", 4, 3},
	{"in-place-only-four-gangs-env-edit-rebuilds-each-gang-none", 4, 3},
	{"in-place-only-four-gangs-request-edit-rebuilds-each-gang-none", 4, 3},
	{"in-place-only-four-gangs-image-push-rebuilds-each-gang-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-env-edit-rebuilds-each-gang-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-request-edit-rebuilds-each-gang-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-leader-crash-at-start-at-rest-none", 4, 3},
	{"in-place-only-four-gangs-leader-crash-at-start-at-rest-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-leader-crash-after-load-at-rest-recreate-instance", 4, 3},
	{"in-place-only-four-gangs-leader-crash-under-env-edit-none", 4, 3},
	{"in-place-only-four-gangs-leader-crash-under-env-edit-recreate-instance", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenInplaceonly...)
}

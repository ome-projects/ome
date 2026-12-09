package replay_test

// The gen-pending family's rows of the budget table: a settled service
// whose one pod, or whose gang's leader, is deleted by hand never runs
// more than its count of Instances' worth of pods, and every Instance but
// the one being rebuilt keeps serving.
func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, []rollBudget{
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-to-the-end", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-until-it-is-raised", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuilt-pod-unplaceable-past-the-placement-grace", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuilt-pod-unplaceable-until-the-taint-is-removed", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuild-refused-by-the-quota-to-the-end", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuild-refused-by-the-quota-until-it-is-raised", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-past-the-placement-grace", 4, 3},
		{"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-until-the-taint-is-removed", 4, 3},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-to-the-end", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-until-it-is-raised", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuilt-leader-unplaceable-past-the-placement-grace", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuilt-leader-unplaceable-until-the-taint-is-removed", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-gang-rebuild-refused-by-the-quota-to-the-end", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-gang-rebuild-refused-by-the-quota-until-it-is-raised", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-past-the-placement-grace", 2, 1},
		{"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-until-the-taint-is-removed", 2, 1},
	}...)
}

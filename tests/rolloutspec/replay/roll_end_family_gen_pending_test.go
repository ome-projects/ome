package replay_test

// The gen-pending family's rows of the roll-end table: the walks in which
// the cause is removed (the taint taken off every node, the quota raised) and the
// settled service, the push, the set-back, the strategy edit or the
// runtime edit then plays to its end.
func init() {
	rollEndScenarios = append(rollEndScenarios, []string{
		"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-until-it-is-raised",
		"four-instances-settled-pod-lost-at-rest-under-restart-policy-none-the-rebuilt-pod-unplaceable-until-the-taint-is-removed",
		"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuild-refused-by-the-quota-until-it-is-raised",
		"four-instances-settled-pod-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-until-the-taint-is-removed",
		"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuild-refused-by-the-quota-until-it-is-raised",
		"two-gangs-settled-leader-lost-at-rest-under-restart-policy-none-the-rebuilt-leader-unplaceable-until-the-taint-is-removed",
		"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-gang-rebuild-refused-by-the-quota-until-it-is-raised",
		"two-gangs-settled-leader-lost-at-rest-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-until-the-taint-is-removed",
		"four-instances-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-pod-refused-by-the-quota-until-it-is-raised",
		"four-instances-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-pod-unplaceable-until-the-taint-is-removed",
		"four-instances-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-pod-refused-by-the-quota-until-it-is-raised",
		"four-instances-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-pod-unplaceable-until-the-taint-is-removed",
		"four-instances-surge-one-at-a-time-under-restart-policy-none-the-replacement-refused-by-the-quota-until-it-is-raised",
		"four-instances-surge-one-at-a-time-under-restart-policy-none-the-replacement-unplaceable-until-the-taint-is-removed",
		"four-instances-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-refused-by-the-quota-until-it-is-raised",
		"four-instances-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-unplaceable-until-the-taint-is-removed",
		"two-gangs-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-gang-refused-by-the-quota-until-it-is-raised",
		"two-gangs-recreate-one-at-a-time-under-restart-policy-none-the-rebuilt-gang-unplaceable-until-the-taint-is-removed",
		"two-gangs-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-gang-refused-by-the-quota-until-it-is-raised",
		"two-gangs-recreate-one-at-a-time-under-restart-policy-recreate-instance-the-rebuilt-gang-unplaceable-until-the-taint-is-removed",
		"two-gangs-surge-one-at-a-time-under-restart-policy-none-the-replacement-gang-refused-by-the-quota-until-it-is-raised",
		"two-gangs-surge-one-at-a-time-under-restart-policy-none-the-replacement-gang-unplaceable-until-the-taint-is-removed",
		"two-gangs-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-gang-refused-by-the-quota-until-it-is-raised",
		"two-gangs-surge-one-at-a-time-under-restart-policy-recreate-instance-the-replacement-gang-unplaceable-until-the-taint-is-removed",
		"four-instances-runtime-edit-surge-one-at-a-time-the-replacement-refused-by-the-quota-until-it-is-raised",
		"four-instances-runtime-edit-surge-one-at-a-time-the-replacement-unplaceable-until-the-taint-is-removed",
		"two-gangs-runtime-edit-surge-one-at-a-time-the-replacement-gang-refused-by-the-quota-until-it-is-raised",
		"two-gangs-runtime-edit-surge-one-at-a-time-the-replacement-gang-unplaceable-until-the-taint-is-removed",
		"four-instances-recreate-one-at-a-time-set-back-while-the-rebuild-is-refused-by-the-quota-until-it-is-raised",
		"four-instances-recreate-one-at-a-time-set-back-while-the-rebuilt-pod-is-unplaceable-until-the-taint-is-removed",
		"two-gangs-recreate-one-at-a-time-set-back-while-the-gang-rebuild-is-refused-by-the-quota-until-it-is-raised",
		"two-gangs-recreate-one-at-a-time-set-back-while-the-rebuilt-gang-is-unplaceable-until-the-taint-is-removed",
		"four-instances-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-is-refused-by-the-quota-until-it-is-raised",
		"four-instances-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-is-unplaceable-until-the-taint-is-removed",
		"two-gangs-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-gang-is-refused-by-the-quota-until-it-is-raised",
		"two-gangs-surge-switched-to-recreate-as-the-push-lands-while-the-replacement-gang-is-unplaceable-until-the-taint-is-removed",
	}...)
}

// The gen-webhook family's rows of the table, written from the walks' facts.

package replay_test

// The admission-outage walks: the ceiling is the count plus the surge
// allowance, the serving minimum the count less the drain allowance; a
// refused create holds the roll where it stands, so neither bound moves.
var rollBudgetScenariosGenWebhook = []rollBudget{
	{"four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window", 5, 4},
	{"four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", 4, 3},
	{"four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", 4, 3},
	{"four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", 4, 3},
	{"four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", 4, 3},
	{"four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", 4, 3},
	{"four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", 4, 3},
	{"four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", 5, 4},
	{"four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window", 5, 4},
	{"four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-settled-admission-unreachable-then-restored", 4, 4},
	{"four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", 5, 4},
	{"four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", 5, 4},
	{"four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", 5, 4},
	{"four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window", 5, 4},
	{"four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded", 5, 4},
	{"four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", 5, 3},
	{"four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", 5, 3},
	{"two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window", 3, 2},
	{"two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", 2, 1},
	{"two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", 2, 1},
	{"two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", 2, 1},
	{"two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", 2, 1},
	{"two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", 2, 1},
	{"two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", 2, 1},
	{"two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", 3, 2},
	{"two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window", 3, 2},
	{"two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-settled-admission-unreachable-then-restored", 2, 2},
	{"two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", 3, 2},
	{"two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", 3, 2},
	{"two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", 3, 2},
	{"two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window", 3, 2},
	{"two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded", 3, 2},
	{"two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", 3, 1},
	{"two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", 3, 1},
	{"idle-creating-admission-unreachable-then-restored", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenWebhook...)
}

// The gen-webhook family's rows of the table, written from the walks' facts.

package replay_test

// The admission-outage walks: a settled Component, a push by surge or
// drain first, a scale-up, a move, a revert, a strategy edit and a runtime
// edit, each with the apiserver unable to reach the pod admission webhook
// at one moment and reaching it again; and a short outage over a surge row
// left Creating. Each ends with every Instance settled on the revision the
// last spec named.
var rollEndScenariosGenWebhook = []string{
	"four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window",
	"four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded",
	"four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window",
	"four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded",
	"four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window",
	"four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded",
	"four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window",
	"four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded",
	"four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window",
	"four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded",
	"four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window",
	"four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded",
	"four-instances-settled-admission-unreachable-then-restored",
	"four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window",
	"four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded",
	"four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window",
	"four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded",
	"four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window",
	"four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded",
	"four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window",
	"four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded",
	"four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window",
	"four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded",
	"two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window",
	"two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded",
	"two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window",
	"two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded",
	"two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window",
	"two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded",
	"two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window",
	"two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded",
	"two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window",
	"two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded",
	"two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window",
	"two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded",
	"two-gangs-settled-admission-unreachable-then-restored",
	"two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window",
	"two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded",
	"two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window",
	"two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded",
	"two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window",
	"two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded",
	"two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window",
	"two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded",
	"two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window",
	"two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded",
	"idle-creating-admission-unreachable-then-restored",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenWebhook...)
}

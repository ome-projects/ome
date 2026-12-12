// The gen-imagepull family's rows of the table, written from the walks' facts.

package replay_test

// The pull-failure walks of the Instance lane: four single pods or two
// gangs, the highest Instance's pod pointed at an image that cannot be
// pulled in the pass that reads the push or one pass later, each ending
// with every Instance on version 2.
var rollEndScenariosGenImagepull = []string{
	"four-instances-surge-pull-failure-once-the-roll-runs-recreate-on-restart",
	"four-instances-recreate-pull-failure-as-the-push-lands-recreate-on-restart",
	"four-instances-recreate-pull-failure-once-the-roll-runs-recreate-on-restart",
	"four-instances-in-place-pull-failure-as-the-push-lands-policy-none",
	"four-instances-in-place-pull-failure-once-the-roll-runs-policy-none",
	"four-instances-in-place-pull-failure-as-the-push-lands-recreate-on-restart",
	"four-instances-in-place-pull-failure-once-the-roll-runs-recreate-on-restart",
	"four-instances-in-place-only-pull-failure-as-the-push-lands-policy-none",
	"four-instances-in-place-only-pull-failure-once-the-roll-runs-policy-none",
	"four-instances-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart",
	"four-instances-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart",
	"two-gangs-surge-pull-failure-once-the-roll-runs-recreate-on-restart",
	"two-gangs-recreate-pull-failure-as-the-push-lands-recreate-on-restart",
	"two-gangs-recreate-pull-failure-once-the-roll-runs-recreate-on-restart",
	"two-gangs-in-place-pull-failure-as-the-push-lands-policy-none",
	"two-gangs-in-place-pull-failure-once-the-roll-runs-policy-none",
	"two-gangs-in-place-pull-failure-as-the-push-lands-recreate-on-restart",
	"two-gangs-in-place-pull-failure-once-the-roll-runs-recreate-on-restart",
	"two-gangs-in-place-only-pull-failure-as-the-push-lands-policy-none",
	"two-gangs-in-place-only-pull-failure-once-the-roll-runs-policy-none",
	"two-gangs-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart",
	"two-gangs-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenImagepull...)
}

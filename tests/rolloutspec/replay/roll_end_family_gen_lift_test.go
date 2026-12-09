// The gen-lift family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the family that come to a clean end: an image that cannot be pulled
// at rest rebuilt by the repair under RecreateInstanceOnPodRestart; a push
// whose first pod waits on a missing key until the key is added, or until
// the attempt ends and the fix is pushed, under surge and recreate; a surge
// push whose first pod passes readiness late or cannot pull its image until
// it is pointed back; the fix push after a key removed or readiness lost at
// rest; and a pull failure as the push lands; each ends with every Instance
// Ready and serving on one revision with no operation open and nothing
// held.
var rollEndScenariosCauseKeptOrRemoved = []string{
	"four-instances-pull-failure-at-rest-rebuilt-recreate-on-restart",
	"two-gangs-leader-pull-failure-at-rest-rebuilt-recreate-on-restart",
	"four-instances-surge-push-waiting-on-a-missing-key-kept-away-then-fixed",
	"four-instances-surge-push-waiting-on-a-missing-key-then-added",
	"four-instances-recreate-push-waiting-on-a-missing-key-kept-away-then-fixed",
	"four-instances-recreate-push-waiting-on-a-missing-key-then-added",
	"two-gangs-surge-push-waiting-on-a-missing-key-kept-away-then-fixed",
	"two-gangs-surge-push-waiting-on-a-missing-key-then-added",
	"two-gangs-recreate-push-waiting-on-a-missing-key-kept-away-then-fixed",
	"two-gangs-recreate-push-waiting-on-a-missing-key-then-added",
	"four-instances-surge-push-first-pod-ready-late",
	"four-instances-surge-push-first-pod-ready-late-recreate-on-restart",
	"two-gangs-surge-push-first-pod-ready-late",
	"two-gangs-surge-push-first-pod-ready-late-recreate-on-restart",
	"four-instances-surge-push-first-pod-image-put-back",
	"four-instances-surge-push-first-pod-image-put-back-recreate-on-restart",
	"two-gangs-surge-push-first-pod-image-put-back",
	"two-gangs-surge-push-first-pod-image-put-back-recreate-on-restart",
	"four-instances-fix-push-after-key-removed",
	"four-instances-fix-push-after-key-removed-recreate-on-restart",
	"two-gangs-fix-push-after-key-removed",
	"two-gangs-fix-push-after-key-removed-recreate-on-restart",
	"four-instances-fix-push-after-readiness-lost-still-failing",
	"four-instances-fix-push-after-readiness-lost-still-failing-recreate-on-restart",
	"four-instances-fix-push-after-readiness-lost-then-passes",
	"four-instances-fix-push-after-readiness-lost-then-passes-recreate-on-restart",
	"two-gangs-fix-push-after-readiness-lost-still-failing",
	"two-gangs-fix-push-after-readiness-lost-still-failing-recreate-on-restart",
	"two-gangs-fix-push-after-readiness-lost-then-passes",
	"two-gangs-fix-push-after-readiness-lost-then-passes-recreate-on-restart",
	"four-instances-surge-push-pull-failure-as-the-push-lands",
	"four-instances-surge-push-pull-failure-as-the-push-lands-cause-kept",
	"four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart",
	"four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept",
	"two-gangs-surge-push-pull-failure-as-the-push-lands",
	"two-gangs-surge-push-pull-failure-as-the-push-lands-cause-kept",
	"two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart",
	"two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosCauseKeptOrRemoved...)
}

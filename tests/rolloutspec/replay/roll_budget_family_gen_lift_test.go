// The gen-lift family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the family: a config key kept away or an image that cannot be pulled
// at rest leaves one Instance out of rotation and nothing surges, under
// either restart policy; a push whose first pod waits on a missing key,
// passes readiness late or cannot pull its image peaks one Instance over
// the count by surge and serves the whole count, or serves one Instance
// fewer under a recreate, until the key is added or the fix lands; a fix
// push after a break at rest, and a pull failure as the push lands, peak
// one over the count with the broken Instance serving nothing. The walks
// of the key kept away, the pull failure rebuilt and the held pull-failure
// push take their rows here too.
var rollBudgetScenariosCauseKeptOrRemoved = []rollBudget{
	{"four-instances-fix-push-after-key-removed", 5, 3},
	{"four-instances-fix-push-after-key-removed-recreate-on-restart", 5, 3},
	{"four-instances-fix-push-after-readiness-lost-still-failing", 5, 3},
	{"four-instances-fix-push-after-readiness-lost-still-failing-recreate-on-restart", 5, 3},
	{"four-instances-fix-push-after-readiness-lost-then-passes", 5, 3},
	{"four-instances-fix-push-after-readiness-lost-then-passes-recreate-on-restart", 5, 3},
	{"four-instances-highest-instance-broken-by-an-image-that-cannot-be-pulled-rebuilt-by-the-repair", 4, 3},
	{"four-instances-highest-instance-waiting-on-a-missing-config-key-the-key-still-away", 4, 3},
	{"four-instances-key-removed-at-rest-and-kept-away-recreate-on-restart", 4, 3},
	{"four-instances-pull-failure-at-rest-rebuilt-recreate-on-restart", 4, 3},
	{"four-instances-image-restored-before-repair-recreate-on-restart", 4, 3},
	{"four-instances-push-to-an-image-that-cannot-be-pulled-held", 5, 4},
	{"four-instances-recreate-push-waiting-on-a-missing-key-held", 4, 3},
	{"four-instances-recreate-push-waiting-on-a-missing-key-kept-away-then-fixed", 4, 3},
	{"four-instances-recreate-push-waiting-on-a-missing-key-then-added", 4, 3},
	{"four-instances-surge-push-first-pod-image-put-back", 5, 4},
	{"four-instances-surge-push-first-pod-image-put-back-recreate-on-restart", 5, 4},
	{"four-instances-surge-push-first-pod-ready-late", 5, 4},
	{"four-instances-surge-push-first-pod-ready-late-recreate-on-restart", 5, 4},
	{"four-instances-surge-push-pull-failure-as-the-push-lands", 5, 3},
	{"four-instances-surge-push-pull-failure-as-the-push-lands-cause-kept", 5, 3},
	{"four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart", 5, 3},
	{"four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept", 5, 3},
	{"four-instances-surge-push-waiting-on-a-missing-key-held", 5, 4},
	{"four-instances-surge-push-waiting-on-a-missing-key-kept-away-then-fixed", 5, 4},
	{"four-instances-surge-push-waiting-on-a-missing-key-then-added", 5, 4},
	{"two-gangs-fix-push-after-key-removed", 3, 1},
	{"two-gangs-fix-push-after-key-removed-recreate-on-restart", 3, 1},
	{"two-gangs-fix-push-after-readiness-lost-still-failing", 3, 1},
	{"two-gangs-fix-push-after-readiness-lost-still-failing-recreate-on-restart", 3, 1},
	{"two-gangs-fix-push-after-readiness-lost-then-passes", 3, 1},
	{"two-gangs-fix-push-after-readiness-lost-then-passes-recreate-on-restart", 3, 1},
	{"two-gangs-highest-instance-broken-by-an-image-that-cannot-be-pulled-rebuilt-by-the-repair", 2, 1},
	{"two-gangs-highest-instance-waiting-on-a-missing-config-key-the-key-still-away", 2, 1},
	{"two-gangs-leader-key-removed-at-rest-and-kept-away-recreate-on-restart", 2, 1},
	{"two-gangs-leader-pull-failure-at-rest-rebuilt-recreate-on-restart", 2, 1},
	{"two-gangs-image-restored-before-repair-recreate-on-restart", 2, 1},
	{"two-gangs-push-to-an-image-that-cannot-be-pulled-held", 3, 2},
	{"two-gangs-recreate-push-waiting-on-a-missing-key-held", 2, 1},
	{"two-gangs-recreate-push-waiting-on-a-missing-key-kept-away-then-fixed", 2, 1},
	{"two-gangs-recreate-push-waiting-on-a-missing-key-then-added", 2, 1},
	{"two-gangs-surge-push-first-pod-image-put-back", 3, 2},
	{"two-gangs-surge-push-first-pod-image-put-back-recreate-on-restart", 3, 2},
	{"two-gangs-surge-push-first-pod-ready-late", 3, 2},
	{"two-gangs-surge-push-first-pod-ready-late-recreate-on-restart", 3, 2},
	{"two-gangs-surge-push-pull-failure-as-the-push-lands", 3, 1},
	{"two-gangs-surge-push-pull-failure-as-the-push-lands-cause-kept", 3, 1},
	{"two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart", 3, 1},
	{"two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept", 3, 1},
	{"two-gangs-surge-push-waiting-on-a-missing-key-held", 3, 2},
	{"two-gangs-surge-push-waiting-on-a-missing-key-kept-away-then-fixed", 3, 2},
	{"two-gangs-surge-push-waiting-on-a-missing-key-then-added", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosCauseKeptOrRemoved...)
}

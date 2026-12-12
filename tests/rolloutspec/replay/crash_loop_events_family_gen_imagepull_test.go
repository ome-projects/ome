// The gen-imagepull family's rows of the table, written from the walks' facts.

package replay_test

// The pull-failure walks of the Instance lane whose goldens are read for
// their events, the family's own and the plain-push and runtime-edit walks
// listed with them: the broken Instance is off the pushed revision, so the
// roll owns it and no repair is recorded for it under either restart
// policy, whether the break lands with the push or one pass later.
var crashLoopEventReadingsGenImagepull = []crashLoopEventReading{
	{scenario: "four-instances-in-place-only-pull-failure-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-only-pull-failure-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pull-failure-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pull-failure-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-runtime-edit-recreate-last-instance-broken-by-an-image-that-cannot-be-pulled-as-the-edit-lands", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-runtime-edit-recreate-last-instance-broken-by-an-image-that-cannot-be-pulled-once-the-roll-has-started", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-runtime-edit-surge-last-instance-broken-by-an-image-that-cannot-be-pulled-once-the-roll-has-started", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-push-pull-failure-as-the-push-lands", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-push-pull-failure-as-the-push-lands-cause-kept", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-only-pull-failure-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-only-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-only-pull-failure-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-only-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pull-failure-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pull-failure-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-recreate-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-recreate-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-runtime-edit-recreate-last-gang-broken-by-an-image-that-cannot-be-pulled-as-the-edit-lands", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-runtime-edit-recreate-last-gang-broken-by-an-image-that-cannot-be-pulled-once-the-roll-has-started", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-runtime-edit-surge-last-gang-broken-by-an-image-that-cannot-be-pulled-once-the-roll-has-started", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-pull-failure-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-push-pull-failure-as-the-push-lands", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-push-pull-failure-as-the-push-lands-cause-kept", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-push-pull-failure-as-the-push-lands-recreate-on-restart-cause-kept", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenImagepull...)
}

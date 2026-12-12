// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package replay_test

// The crash walks of the Instance lane this family adds, read for their
// events: the crashing Instance is off the pushed revision, so the roll
// owns it and no repair is recorded for it under either restart policy,
// whichever of the push and the crash is read first.
var crashLoopEventReadingsGenCrashloopGroup = []crashLoopEventReading{
	{scenario: "four-instances-recreate-crash-after-load-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-after-load-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-at-start-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-at-start-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-after-load-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-after-load-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-after-load-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-after-load-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-at-start-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-at-start-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-at-start-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-crash-at-start-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-as-the-push-lands-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-as-the-push-lands-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-after-load-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-after-load-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-after-load-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-after-load-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-at-start-behind-a-held-gate-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-at-start-behind-a-held-gate-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-at-start-once-the-roll-runs-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-crash-at-start-once-the-roll-runs-recreate-on-restart", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenCrashloopGroup...)
}

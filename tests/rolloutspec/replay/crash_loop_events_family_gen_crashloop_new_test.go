// The gen-crashloop-new family's rows of the table, written from the walks' facts.

package replay_test

// The pushed-crash walks of the Instance lane this family adds, read for
// their events: no pod of the pushed version ever serves, so the roll owns
// every failed attempt and no repair is recorded under either restart
// policy.
var crashLoopEventReadingsGenCrashloopNew = []crashLoopEventReading{
	{scenario: "four-instances-recreate-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-recreate-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-surge-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pushed-crash-at-start-then-fixed-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenCrashloopNew...)
}

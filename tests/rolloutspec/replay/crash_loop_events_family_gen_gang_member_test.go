// The gen-gang-member family's rows of the table, written from the walks' facts.

package replay_test

// The lost-member walks, read for their events. One member of a gang is
// deleted by hand around a push. Where the engine reads the push first, or
// in the same pass, a gang still on the old version is left to the roll,
// which replaces it whole, and a gang the roll is building gets its one
// missing pod again: no restart of a whole gang is recorded under either
// restart policy. Where the engine reads the deletion one pass before the
// push, no roll is open yet: restart policy None creates only the lost
// pod again and records no restart, and RecreateInstanceOnPodRestart
// rebuilds the gang as a whole, so those rows owe the RestartTriggered
// event.
var crashLoopEventReadingsGenGangMember = []crashLoopEventReading{
	{scenario: "three-gangs-surge-leader-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-being-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-being-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-being-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-being-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-new-leader-deleted-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-new-leader-deleted-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-new-worker-deleted-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-new-worker-deleted-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-leader-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-surge-worker-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-new-leader-deleted-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-new-leader-deleted-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-new-worker-deleted-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-new-worker-deleted-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-leader-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-surge-worker-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-leader-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-recreate-worker-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-before-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-before-the-push-recreate-on-restart", owes: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-a-pass-later-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-a-pass-later-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-with-the-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-with-the-push-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-leader-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-at-first-drain-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-three-recreate-worker-deleted-at-first-drain-recreate-on-restart", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenGangMember...)
}

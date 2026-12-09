// The gen-size family's rows of the table, written from the walks' facts.

package replay_test

// The crash walks of the small fleets whose goldens are read for their
// events: the roll owns the crashing Instance from the push, so no repair is
// recorded for it under either restart policy. The two walks that break a pod
// after load under RecreateInstanceOnPodRestart before the push are not
// listed: there the policy rebuilds the pod once, before the push, as their
// notes say. The two walks that break a pod at start before the push under
// that policy are listed: inside the one-minute grace the engine records a
// retry block and holds instead of rebuilding.
var crashLoopEventReadingsGenSize = []crashLoopEventReading{
	{scenario: "one-instance-surge-push-crashing-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-surge-push-crashing-at-start-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-surge-push-crashing-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-surge-push-crashing-after-load-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-at-start-then-recreate-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-at-start-then-recreate-push-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-after-load-then-recreate-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-at-start-then-in-place-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-at-start-then-in-place-push-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "one-instance-crashing-after-load-then-in-place-push-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-surge-push-last-crashing-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-surge-push-last-crashing-at-start-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-surge-push-last-crashing-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-surge-push-last-crashing-after-load-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-recreate-push-last-crashing-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-recreate-push-last-crashing-at-start-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-recreate-push-last-crashing-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-recreate-push-last-crashing-after-load-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-in-place-push-last-crashing-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-in-place-push-last-crashing-at-start-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-in-place-push-last-crashing-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "two-instances-in-place-push-last-crashing-after-load-recreate-instance", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenSize...)
}

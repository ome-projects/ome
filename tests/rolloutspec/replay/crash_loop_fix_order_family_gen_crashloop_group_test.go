// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package replay_test

// The crash walks the family cites that run three Instances or more:
// four single pods under surge and under recreate and three gangs under
// recreate, the highest Instance crashing on version 1 in the pass that
// reads the push or one pass later, with the roll open on Instance 0 or
// held at a group's gate, under either restart policy. The push is the
// fix, and the Instance it breaks is never the last to land it.
// The walks of two gangs are not read: with one peer the order is the
// break's timing.
var crashLoopFixOrdersGenCrashloopGroup = []crashLoopFixOrder{
	{scenario: "four-instances-recreate-crash-after-load-behind-a-held-gate-policy-none", broken: 3},
	{scenario: "four-instances-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", broken: 3},
	{scenario: "four-instances-recreate-crash-after-load-once-the-roll-runs-policy-none", broken: 3},
	{scenario: "four-instances-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", broken: 3},
	{scenario: "four-instances-recreate-crash-at-start-behind-a-held-gate-policy-none", broken: 3},
	{scenario: "four-instances-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", broken: 3},
	{scenario: "four-instances-recreate-crash-at-start-once-the-roll-runs-policy-none", broken: 3},
	{scenario: "four-instances-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", broken: 3},
	{scenario: "four-instances-recreate-one-at-a-time-the-highest-instance-crashing-after-load-as-the-push-lands-under-restart-policy-none", broken: 3},
	{scenario: "four-instances-recreate-one-at-a-time-the-highest-instance-crashing-after-load-as-the-push-lands-under-restart-policy-recreate-instance", broken: 3},
	{scenario: "four-instances-recreate-one-at-a-time-the-highest-instance-crashing-at-start-as-the-push-lands-under-restart-policy-none", broken: 3},
	{scenario: "four-instances-recreate-one-at-a-time-the-highest-instance-crashing-at-start-as-the-push-lands-under-restart-policy-recreate-instance", broken: 3},
	{scenario: "four-instances-surge-crash-after-load-behind-a-held-gate-policy-none", broken: 3},
	{scenario: "four-instances-surge-crash-after-load-behind-a-held-gate-recreate-on-restart", broken: 3},
	{scenario: "four-instances-surge-crash-after-load-once-the-roll-runs-policy-none", broken: 3},
	{scenario: "four-instances-surge-crash-after-load-once-the-roll-runs-recreate-on-restart", broken: 3},
	{scenario: "four-instances-surge-crash-at-start-behind-a-held-gate-policy-none", broken: 3},
	{scenario: "four-instances-surge-crash-at-start-behind-a-held-gate-recreate-on-restart", broken: 3},
	{scenario: "four-instances-surge-crash-at-start-once-the-roll-runs-policy-none", broken: 3},
	{scenario: "four-instances-surge-crash-at-start-once-the-roll-runs-recreate-on-restart", broken: 3},
	{scenario: "four-instances-surge-one-at-a-time-the-highest-instance-crashing-after-load-as-the-push-lands-under-restart-policy-none", broken: 3},
	{scenario: "four-instances-surge-one-at-a-time-the-highest-instance-crashing-after-load-as-the-push-lands-under-restart-policy-recreate-instance", broken: 3},
	{scenario: "four-instances-surge-one-at-a-time-the-highest-instance-crashing-at-start-as-the-push-lands-under-restart-policy-none", broken: 3},
	{scenario: "four-instances-surge-one-at-a-time-the-highest-instance-crashing-at-start-as-the-push-lands-under-restart-policy-recreate-instance", broken: 3},
	{scenario: "three-gangs-recreate-crash-after-load-as-the-push-lands-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-after-load-as-the-push-lands-recreate-on-restart", broken: 2},
	{scenario: "three-gangs-recreate-crash-after-load-behind-a-held-gate-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart", broken: 2},
	{scenario: "three-gangs-recreate-crash-after-load-once-the-roll-runs-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-as-the-push-lands-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-as-the-push-lands-recreate-on-restart", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-behind-a-held-gate-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-once-the-roll-runs-policy-none", broken: 2},
	{scenario: "three-gangs-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart", broken: 2},
}

func init() {
	crashLoopFixOrders = append(crashLoopFixOrders, crashLoopFixOrdersGenCrashloopGroup...)
}

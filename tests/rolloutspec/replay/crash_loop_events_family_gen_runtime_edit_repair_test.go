// The gen-runtime-edit-repair family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds in which the break is
// read with the runtime edit or after it, and the walks in which nothing
// breaks. The broken Instance runs the version the edit replaced, so the
// roll owns it and no repair is recorded for it under either restart
// policy.
var crashLoopEventReadingsGenRuntimeEditRepair = []crashLoopEventReading{
	{scenario: "three-instances-in-place-env-edit-rolls-every-instance-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-rolls-every-instance-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-then-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-then-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-then-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-then-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-with-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-with-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-with-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-env-edit-with-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-rolls-every-instance-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-rolls-every-instance-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-then-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-then-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-then-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-then-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-with-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-with-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-with-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-in-place-image-edit-with-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-rolls-every-instance-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-rolls-every-instance-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-then-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-then-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-then-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-then-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-with-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-with-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-with-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-runtime-edit-with-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-rolls-every-instance-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-rolls-every-instance-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-then-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-then-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-then-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-then-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-with-crash-after-load-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-with-crash-after-load-recreate-on-restart", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-with-crash-at-start-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-runtime-edit-with-crash-at-start-recreate-on-restart", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenRuntimeEditRepair...)
}

// The gen-group-policy-faults family's rows of the table, written from the walks' facts.

package replay_test

// The fault walks of the Instance lane whose goldens are read for their
// events: the failure warning a held push records, and the repair the
// restart policy must not trigger.
var nodeFaultEventReadingsGenGroupPolicyFaults = []nodeFaultEventReading{
	{scenario: "four-instances-recreate-ten-percent-push-a-stable-pod-deleted-by-hand-at-the-first-new-pod-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-a-stable-pod-evicted-through-the-eviction-api-at-the-first-new-pod-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-deleted-by-hand-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}, forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-deleted-by-hand-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-evicted-by-its-kubelet-under-pressure-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-evicted-through-the-eviction-api-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-refused-by-its-kubelet-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-refused-by-its-kubelet-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-manager-restarted-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}, forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-manager-restarted-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}, forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-deleted-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-deleted-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-drained-then-a-fix-push-under-restart-policy-none", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-drained-then-a-fix-push-under-restart-policy-recreate-instance", owes: []string{"InstanceFailed"}},
	{scenario: "four-instances-recreate-ten-percent-push-the-manager-restarted-at-the-first-new-pod-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-recreate-ten-percent-push-the-manager-restarted-at-the-first-new-pod-under-restart-policy-recreate-instance", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-settled-a-stable-pod-deleted-by-hand-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-settled-a-stable-pod-evicted-through-the-eviction-api-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-settled-the-manager-restarted-under-restart-policy-none", forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-settled-the-manager-restarted-under-restart-policy-recreate-instance", forbids: []string{"RestartTriggered"}},
}

func init() {
	nodeFaultEventReadings = append(nodeFaultEventReadings, nodeFaultEventReadingsGenGroupPolicyFaults...)
}

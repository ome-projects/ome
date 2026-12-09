// The gen-group-policy-faults family's rows of the table, written from the walks' facts.

package replay_test

// The fault walks of the Instance lane: the most live pods each golden shows
// and the fewest Instances serving once the set stood, tightened to what
// the golden shows.
var rollBudgetScenariosGenGroupPolicyFaults = []rollBudget{
	{"four-instances-recreate-ten-percent-push-a-stable-pod-crashing-after-load-at-the-first-new-pod-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-crashing-after-load-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-crashing-at-start-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-deleted-by-hand-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-deleted-by-hand-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-evicted-by-its-kubelet-under-pressure-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-evicted-through-the-eviction-api-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-evicted-through-the-eviction-api-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-preempted-and-its-replacement-held-unschedulable-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-preempted-and-its-replacement-held-unschedulable-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-refused-by-its-kubelet-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-refused-by-its-kubelet-out-of-cpu-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-a-stable-pod-refused-by-its-kubelet-out-of-cpu-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-deleted-by-hand-then-a-fix-push-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-deleted-by-hand-then-a-fix-push-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-evicted-by-its-kubelet-under-pressure-then-a-fix-push-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-evicted-through-the-eviction-api-then-a-fix-push-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-refused-by-its-kubelet-then-a-fix-push-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-a-stable-pod-refused-by-its-kubelet-then-a-fix-push-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-manager-restarted-then-a-fix-push-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-manager-restarted-then-a-fix-push-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-deleted-then-a-fix-push-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-deleted-then-a-fix-push-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-drained-then-a-fix-push-under-restart-policy-none", 4, 2},
	{"four-instances-recreate-ten-percent-push-held-on-a-first-pod-never-ready-the-node-under-a-stable-pod-drained-then-a-fix-push-under-restart-policy-recreate-instance", 4, 2},
	{"four-instances-recreate-ten-percent-push-the-kubelet-under-a-stable-pod-stopped-until-the-force-delete-threshold-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-kubelet-under-a-stable-pod-stopped-until-the-force-delete-threshold-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-manager-restarted-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-manager-restarted-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-node-under-a-stable-pod-deleted-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-node-under-a-stable-pod-deleted-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-node-under-a-stable-pod-drained-at-the-first-new-pod-under-restart-policy-none", 4, 3},
	{"four-instances-recreate-ten-percent-push-the-node-under-a-stable-pod-drained-at-the-first-new-pod-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-crashing-after-load-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-crashing-after-load-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-crashing-at-start-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-deleted-by-hand-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-deleted-by-hand-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-evicted-by-its-kubelet-under-pressure-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-evicted-by-its-kubelet-under-pressure-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-evicted-through-the-eviction-api-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-evicted-through-the-eviction-api-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-preempted-and-its-replacement-held-unschedulable-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-preempted-and-its-replacement-held-unschedulable-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-refused-by-its-kubelet-out-of-cpu-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-refused-by-its-kubelet-out-of-cpu-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-a-stable-pod-refused-by-its-kubelet-under-restart-policy-none", 4, 3},
	{"four-instances-settled-a-stable-pod-refused-by-its-kubelet-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-the-kubelet-under-a-stable-pod-stopped-until-the-force-delete-threshold-under-restart-policy-none", 4, 3},
	{"four-instances-settled-the-kubelet-under-a-stable-pod-stopped-until-the-force-delete-threshold-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-the-manager-restarted-under-restart-policy-none", 4, 4},
	{"four-instances-settled-the-manager-restarted-under-restart-policy-recreate-instance", 4, 4},
	{"four-instances-settled-the-node-under-a-stable-pod-deleted-under-restart-policy-none", 4, 3},
	{"four-instances-settled-the-node-under-a-stable-pod-deleted-under-restart-policy-recreate-instance", 4, 3},
	{"four-instances-settled-the-node-under-a-stable-pod-drained-under-restart-policy-none", 4, 3},
	{"four-instances-settled-the-node-under-a-stable-pod-drained-under-restart-policy-recreate-instance", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGroupPolicyFaults...)
}

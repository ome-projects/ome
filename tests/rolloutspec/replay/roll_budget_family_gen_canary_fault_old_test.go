package replay_test

// The gen-canary-fault-old family's rows of the roll-budget table.
var rollBudgetScenariosGenCanaryFaultOld = []rollBudget{
	// The held Instance of a canary step whose pod cannot pull its image: the
	// ceiling is the count plus the surge budget; the pod that cannot start
	// leaves one Instance out of rotation until the repair rebuilds it.
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push", 9, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push-cause-kept", 9, 7},
	{"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push", 10, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push-under-restart-policy-recreate-instance-on-pod-restart", 9, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages", 9, 7},
	{"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages", 10, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages-under-restart-policy-recreate-instance-on-pod-restart", 9, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves", 9, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves-cause-kept", 9, 7},
	{"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves", 10, 7},
	{"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves-under-restart-policy-recreate-instance-on-pod-restart", 9, 7},
	{"two-gangs-under-a-canary-step-the-held-gang-cannot-pull-its-image-while-the-step-serves", 3, 1},
	{"two-gangs-under-a-canary-step-the-held-gang-cannot-pull-its-image-while-the-step-serves-cause-kept", 3, 1},
	// gen-canary-fault-old: the held Instance's own faults
	// The held Instance's pod crashes at start or after load, exits once,
	// fails readiness for a while or for good, or waits on a config key
	// removed and put back or kept away: the ceiling is the count plus the
	// surge budget, and one Instance is out of rotation while its pod is
	// down. The two key-kept-away walks never surge: the repair of the held
	// Instance never closes, and the push waits behind it.
	{"canary-held-instance-crashing-at-start-before-the-push", 9, 7},
	{"canary-held-instance-crashing-at-start-before-the-push-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-at-start-before-the-push-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-first-step-stages", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-first-step-stages-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-at-start-while-the-first-step-stages-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-step-serves", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-step-serves-cause-kept", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-step-serves-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-at-start-while-the-step-serves-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-at-start-while-the-step-serves-recreate-instance-cause-kept", 9, 7},
	{"canary-held-instance-crashing-after-load-before-the-push", 9, 7},
	{"canary-held-instance-crashing-after-load-before-the-push-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-after-load-before-the-push-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-first-step-stages", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-first-step-stages-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-after-load-while-the-first-step-stages-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-step-serves", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-step-serves-cause-kept", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-step-serves-two-at-a-time", 10, 7},
	{"canary-held-instance-crashing-after-load-while-the-step-serves-recreate-instance", 9, 7},
	{"canary-held-instance-crashing-after-load-while-the-step-serves-recreate-instance-cause-kept", 9, 7},
	{"canary-held-instance-runner-exiting-once-while-the-step-serves", 9, 7},
	{"canary-held-instance-runner-exiting-once-while-the-step-serves-recreate-instance", 9, 7},
	{"canary-held-instance-unready-for-good-before-the-push", 9, 7},
	{"canary-held-instance-unready-for-good-while-the-step-serves", 9, 7},
	{"canary-held-instance-unready-for-a-while-before-the-push", 9, 7},
	{"canary-held-instance-unready-for-a-while-while-the-step-serves", 9, 7},
	{"canary-held-instance-key-missing-then-back-before-the-push", 9, 7},
	{"canary-held-instance-key-missing-then-back-before-the-push-recreate-instance", 9, 7},
	{"canary-held-instance-key-missing-then-back-while-the-step-serves", 9, 7},
	{"canary-held-instance-key-missing-then-back-while-the-step-serves-recreate-instance", 9, 7},
	{"canary-held-instance-key-kept-away-before-the-push", 8, 7},
	{"canary-held-gang-crashing-at-start-while-the-step-serves", 3, 1},
	{"canary-held-gang-crashing-at-start-while-the-step-serves-cause-kept", 3, 1},
	{"canary-held-gang-crashing-at-start-while-the-step-serves-recreate-instance", 3, 1},
	{"canary-held-gang-crashing-at-start-while-the-step-serves-recreate-instance-cause-kept", 3, 1},
	{"canary-held-gang-crashing-after-load-while-the-step-serves", 3, 1},
	{"canary-held-gang-crashing-after-load-while-the-step-serves-cause-kept", 3, 1},
	{"canary-held-gang-crashing-after-load-while-the-step-serves-recreate-instance", 3, 1},
	{"canary-held-gang-crashing-after-load-while-the-step-serves-recreate-instance-cause-kept", 3, 1},
	{"canary-held-gang-runner-exiting-once-while-the-step-serves", 3, 1},
	{"canary-held-gang-runner-exiting-once-while-the-step-serves-recreate-instance", 3, 1},
	{"canary-held-gang-unready-for-good-while-the-step-serves", 3, 1},
	{"canary-held-gang-unready-for-a-while-while-the-step-serves", 3, 1},
	{"canary-held-gang-key-missing-then-back-while-the-step-serves", 3, 1},
	{"canary-held-gang-key-missing-then-back-while-the-step-serves-recreate-instance", 3, 1},
	{"canary-held-gang-key-kept-away-before-the-push", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCanaryFaultOld...)
}

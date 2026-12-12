package replay_test

// The gen-canary-fault-old family's rows of the roll-end table: the held Instance of a canary step whose pod cannot pull its image.
var rollEndScenariosGenCanaryFaultOld = []string{
	// The held Instance of a canary step whose pod cannot pull its image:
	// eight single-pod Instances surging one or two at a time under either
	// restart policy, and two gangs; the step's partition keeps its Instances
	// on version 1 at the end.
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push-cause-kept",
	"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-before-the-push-under-restart-policy-recreate-instance-on-pod-restart",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages",
	"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-first-step-stages-under-restart-policy-recreate-instance-on-pod-restart",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves-cause-kept",
	"eight-instances-surging-two-at-a-time-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves",
	"eight-instances-under-a-canary-step-a-held-instance-cannot-pull-its-image-while-the-step-serves-under-restart-policy-recreate-instance-on-pod-restart",
	"two-gangs-under-a-canary-step-the-held-gang-cannot-pull-its-image-while-the-step-serves",
	"two-gangs-under-a-canary-step-the-held-gang-cannot-pull-its-image-while-the-step-serves-cause-kept",
	// gen-canary-fault-old: the held Instance's own faults
	// The held Instance's pod crashes at start or after load, exits once,
	// fails readiness for a while or for good, or waits on a config key
	// that comes back: the step's partition keeps its Instances on version 1
	// at the end. The key-kept-away walks are not here: their roll never
	// starts, so there is no end to read.
	"canary-held-instance-crashing-at-start-before-the-push",
	"canary-held-instance-crashing-at-start-before-the-push-two-at-a-time",
	"canary-held-instance-crashing-at-start-before-the-push-recreate-instance",
	"canary-held-instance-crashing-at-start-while-the-first-step-stages",
	"canary-held-instance-crashing-at-start-while-the-first-step-stages-two-at-a-time",
	"canary-held-instance-crashing-at-start-while-the-first-step-stages-recreate-instance",
	"canary-held-instance-crashing-at-start-while-the-step-serves",
	"canary-held-instance-crashing-at-start-while-the-step-serves-cause-kept",
	"canary-held-instance-crashing-at-start-while-the-step-serves-two-at-a-time",
	"canary-held-instance-crashing-at-start-while-the-step-serves-recreate-instance",
	"canary-held-instance-crashing-at-start-while-the-step-serves-recreate-instance-cause-kept",
	"canary-held-instance-crashing-after-load-before-the-push",
	"canary-held-instance-crashing-after-load-before-the-push-two-at-a-time",
	"canary-held-instance-crashing-after-load-before-the-push-recreate-instance",
	"canary-held-instance-crashing-after-load-while-the-first-step-stages",
	"canary-held-instance-crashing-after-load-while-the-first-step-stages-two-at-a-time",
	"canary-held-instance-crashing-after-load-while-the-first-step-stages-recreate-instance",
	"canary-held-instance-crashing-after-load-while-the-step-serves",
	"canary-held-instance-crashing-after-load-while-the-step-serves-cause-kept",
	"canary-held-instance-crashing-after-load-while-the-step-serves-two-at-a-time",
	"canary-held-instance-crashing-after-load-while-the-step-serves-recreate-instance",
	"canary-held-instance-crashing-after-load-while-the-step-serves-recreate-instance-cause-kept",
	"canary-held-instance-runner-exiting-once-while-the-step-serves",
	"canary-held-instance-runner-exiting-once-while-the-step-serves-recreate-instance",
	"canary-held-instance-unready-for-good-before-the-push",
	"canary-held-instance-unready-for-good-while-the-step-serves",
	"canary-held-instance-unready-for-a-while-before-the-push",
	"canary-held-instance-unready-for-a-while-while-the-step-serves",
	"canary-held-instance-key-missing-then-back-before-the-push",
	"canary-held-instance-key-missing-then-back-before-the-push-recreate-instance",
	"canary-held-instance-key-missing-then-back-while-the-step-serves",
	"canary-held-instance-key-missing-then-back-while-the-step-serves-recreate-instance",
	"canary-held-gang-crashing-at-start-while-the-step-serves",
	"canary-held-gang-crashing-at-start-while-the-step-serves-cause-kept",
	"canary-held-gang-crashing-at-start-while-the-step-serves-recreate-instance",
	"canary-held-gang-crashing-at-start-while-the-step-serves-recreate-instance-cause-kept",
	"canary-held-gang-crashing-after-load-while-the-step-serves",
	"canary-held-gang-crashing-after-load-while-the-step-serves-cause-kept",
	"canary-held-gang-crashing-after-load-while-the-step-serves-recreate-instance",
	"canary-held-gang-crashing-after-load-while-the-step-serves-recreate-instance-cause-kept",
	"canary-held-gang-runner-exiting-once-while-the-step-serves",
	"canary-held-gang-runner-exiting-once-while-the-step-serves-recreate-instance",
	"canary-held-gang-unready-for-good-while-the-step-serves",
	"canary-held-gang-unready-for-a-while-while-the-step-serves",
	"canary-held-gang-key-missing-then-back-while-the-step-serves",
	"canary-held-gang-key-missing-then-back-while-the-step-serves-recreate-instance",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryFaultOld...)
}

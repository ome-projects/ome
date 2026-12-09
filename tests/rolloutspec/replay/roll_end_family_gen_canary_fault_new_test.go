package replay_test

// The gen-canary-fault-new family's rows of the roll-end table: a canary
// whose first new pod breaks, then rolled back, pushed again with a fix, or
// completed once the break goes away.
var rollEndScenariosGenCanaryFaultNew = []string{
	// Eight single-pod Instances surging one or two at a time under either
	// restart policy, and two gangs. A rollback ends every Instance on version
	// 1, a fix push on version 3, and a break that goes away lets the canary
	// complete on version 2. A break that stays is held by the fault-scale
	// end table instead.
	"eight-instances-canary-dies-at-start-rollback",
	"eight-instances-canary-dies-at-start-rollback-policy-recreate",
	"eight-instances-canary-dies-at-start-fix-push",
	"eight-instances-canary-dies-at-start-fix-push-policy-recreate",
	"eight-instances-canary-cannot-pull-rollback",
	"eight-instances-canary-cannot-pull-rollback-policy-recreate",
	"eight-instances-canary-cannot-pull-fix-push",
	"eight-instances-canary-cannot-pull-fix-push-policy-recreate",
	"eight-instances-canary-key-missing-rollback",
	"eight-instances-canary-key-missing-fix-push",
	"eight-instances-canary-never-ready-rollback",
	"eight-instances-canary-never-ready-fix-push",
	"eight-instances-canary-dies-in-the-pause-rollback",
	"eight-instances-canary-dies-in-the-pause-rollback-policy-recreate",
	"eight-instances-canary-dies-in-the-pause-rollback-surge-two",
	"eight-instances-canary-dies-in-the-pause-rollback-surge-two-policy-recreate",
	"eight-instances-canary-dies-in-the-pause-fix-push",
	"eight-instances-canary-dies-in-the-pause-fix-push-policy-recreate",
	"eight-instances-canary-dies-in-the-pause-fix-push-surge-two",
	"eight-instances-canary-dies-in-the-pause-fix-push-surge-two-policy-recreate",
	"eight-instances-canary-dies-after-the-pause-rollback",
	"eight-instances-canary-dies-after-the-pause-rollback-policy-recreate",
	"eight-instances-canary-dies-after-the-pause-rollback-surge-two",
	"eight-instances-canary-dies-after-the-pause-rollback-surge-two-policy-recreate",
	"eight-instances-canary-dies-after-the-pause-fix-push",
	"eight-instances-canary-dies-after-the-pause-fix-push-policy-recreate",
	"eight-instances-canary-dies-after-the-pause-fix-push-surge-two",
	"eight-instances-canary-dies-after-the-pause-fix-push-surge-two-policy-recreate",
	"eight-instances-canary-cannot-pull-then-pulls-completes",
	"eight-instances-canary-key-missing-then-back-completes",
	"eight-instances-canary-never-ready-then-passes-completes",
	"eight-instances-canary-unplaceable-then-placed-completes",
	"eight-instances-canary-runner-exits-once-at-start-completes",
	"eight-instances-canary-runner-exits-once-at-start-completes-policy-recreate",
	"eight-instances-canary-runner-exits-once-after-ready-completes",
	"eight-instances-canary-runner-exits-once-after-ready-completes-policy-recreate",
	"two-gangs-canary-dies-at-start-rollback",
	"two-gangs-canary-dies-at-start-fix-push",
	"two-gangs-canary-cannot-pull-rollback",
	"two-gangs-canary-cannot-pull-fix-push",
	"two-gangs-canary-key-missing-rollback",
	"two-gangs-canary-key-missing-fix-push",
	"two-gangs-canary-never-ready-rollback",
	"two-gangs-canary-never-ready-fix-push",
	"two-gangs-canary-dies-in-the-pause-rollback",
	"two-gangs-canary-dies-in-the-pause-fix-push",
	"two-gangs-canary-cannot-pull-then-pulls-completes",
	"two-gangs-canary-key-missing-then-back-completes",
	"two-gangs-canary-never-ready-then-passes-completes",
	"two-gangs-canary-unplaceable-then-placed-completes",
	"two-gangs-canary-runner-exits-once-at-start-completes",
	"two-gangs-canary-runner-exits-once-at-start-completes-policy-recreate",
	"two-gangs-canary-runner-exits-once-after-ready-completes",
	"two-gangs-canary-runner-exits-once-after-ready-completes-policy-recreate",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryFaultNew...)
}

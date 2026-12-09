// The gen-crash-once family's rows of the roll-end table: every walk of a
// runner that exits once ends settled, on version 2 where a push landed.

package replay_test

var rollEndScenariosGenCrashOnce = []string{
	"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance",
	"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance",
	"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance",
	"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance",
	"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none",
	"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance",
	"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none",
	"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance",
	"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none",
	"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance",
	"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none",
	"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none",
	"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none",
	"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance",
	"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none",
	"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance",
	"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none",
	"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance",
	"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none",
	"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none",
	"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none",
	"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance",
	"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none",
	"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
	"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none",
	"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance",
	"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none",
	"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCrashOnce...)
}

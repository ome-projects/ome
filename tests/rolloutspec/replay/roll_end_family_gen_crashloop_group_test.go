// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package replay_test

// The crash walks of the Instance lane this family adds: four single pods,
// two gangs or three gangs, the highest Instance crashing on version 1 in
// the pass that reads the push of version 2 or one pass later, with the
// roll open on Instance 0 or held at a group's gate, each ending with
// every Instance on version 2.
var rollEndScenariosGenCrashloopGroup = []string{
	"four-instances-recreate-crash-after-load-behind-a-held-gate-policy-none",
	"four-instances-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart",
	"four-instances-recreate-crash-after-load-once-the-roll-runs-policy-none",
	"four-instances-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart",
	"four-instances-recreate-crash-at-start-behind-a-held-gate-policy-none",
	"four-instances-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart",
	"four-instances-recreate-crash-at-start-once-the-roll-runs-policy-none",
	"four-instances-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart",
	"four-instances-surge-crash-after-load-behind-a-held-gate-policy-none",
	"four-instances-surge-crash-after-load-behind-a-held-gate-recreate-on-restart",
	"four-instances-surge-crash-after-load-once-the-roll-runs-policy-none",
	"four-instances-surge-crash-after-load-once-the-roll-runs-recreate-on-restart",
	"four-instances-surge-crash-at-start-behind-a-held-gate-policy-none",
	"four-instances-surge-crash-at-start-behind-a-held-gate-recreate-on-restart",
	"four-instances-surge-crash-at-start-once-the-roll-runs-policy-none",
	"four-instances-surge-crash-at-start-once-the-roll-runs-recreate-on-restart",
	"three-gangs-recreate-crash-after-load-as-the-push-lands-policy-none",
	"three-gangs-recreate-crash-after-load-as-the-push-lands-recreate-on-restart",
	"three-gangs-recreate-crash-after-load-behind-a-held-gate-policy-none",
	"three-gangs-recreate-crash-after-load-behind-a-held-gate-recreate-on-restart",
	"three-gangs-recreate-crash-after-load-once-the-roll-runs-policy-none",
	"three-gangs-recreate-crash-after-load-once-the-roll-runs-recreate-on-restart",
	"three-gangs-recreate-crash-at-start-as-the-push-lands-policy-none",
	"three-gangs-recreate-crash-at-start-as-the-push-lands-recreate-on-restart",
	"three-gangs-recreate-crash-at-start-behind-a-held-gate-policy-none",
	"three-gangs-recreate-crash-at-start-behind-a-held-gate-recreate-on-restart",
	"three-gangs-recreate-crash-at-start-once-the-roll-runs-policy-none",
	"three-gangs-recreate-crash-at-start-once-the-roll-runs-recreate-on-restart",
	"two-gangs-surge-crash-after-load-behind-a-held-gate-policy-none",
	"two-gangs-surge-crash-after-load-behind-a-held-gate-recreate-on-restart",
	"two-gangs-surge-crash-after-load-once-the-roll-runs-policy-none",
	"two-gangs-surge-crash-after-load-once-the-roll-runs-recreate-on-restart",
	"two-gangs-surge-crash-at-start-behind-a-held-gate-policy-none",
	"two-gangs-surge-crash-at-start-behind-a-held-gate-recreate-on-restart",
	"two-gangs-surge-crash-at-start-once-the-roll-runs-policy-none",
	"two-gangs-surge-crash-at-start-once-the-roll-runs-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCrashloopGroup...)
}

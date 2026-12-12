// The gen-crashloop-new family's rows of the table, written from the walks' facts.

package replay_test

// The pushed-crash walks of the Instance lane this family adds: four
// single pods or two gangs pushed onto a version that exits at every
// start, held after three failed attempts, then fixed by a third version.
// Each ends with every Instance on the fix.
var rollEndScenariosGenCrashloopNew = []string{
	"four-instances-recreate-pushed-crash-at-start-then-fixed-policy-none",
	"four-instances-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart",
	"four-instances-surge-pushed-crash-at-start-then-fixed-policy-none",
	"four-instances-surge-pushed-crash-at-start-then-fixed-recreate-on-restart",
	"two-gangs-in-place-pushed-crash-at-start-then-fixed-policy-none",
	"two-gangs-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart",
	"two-gangs-recreate-pushed-crash-at-start-then-fixed-policy-none",
	"two-gangs-recreate-pushed-crash-at-start-then-fixed-recreate-on-restart",
	"two-gangs-surge-pushed-crash-at-start-then-fixed-policy-none",
	"two-gangs-surge-pushed-crash-at-start-then-fixed-recreate-on-restart",
	"four-instances-in-place-pushed-crash-at-start-then-fixed-policy-none",
	"four-instances-in-place-pushed-crash-at-start-then-fixed-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCrashloopNew...)
}

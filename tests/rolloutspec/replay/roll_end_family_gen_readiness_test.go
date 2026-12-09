// The gen-readiness family's rows of the table, written from the walks' facts.

package replay_test

// The readiness walks that come to a clean end: a pod that stops passing
// readiness at rest and passes again under RecreateInstanceOnPodRestart, and
// a push whose pods never pass readiness, ended at the Instance ready
// timeout and followed by the fix push, under each strategy and both
// restart policies; each ends with every Instance Ready and serving on one
// revision with no operation open and nothing held.
var rollEndScenariosGenReadiness = []string{
	"a-surge-keeps-its-source-while-a-promoted-pod-fails-readiness",
	"four-instances-highest-instance-not-ready-passes-again-recreate-on-restart",
	"two-gangs-highest-leader-not-ready-passes-again-recreate-on-restart",
	"four-instances-surge-push-never-ready-then-fixed",
	"four-instances-surge-push-never-ready-then-fixed-recreate-on-restart",
	"four-instances-recreate-push-never-ready-then-fixed",
	"four-instances-recreate-push-never-ready-then-fixed-recreate-on-restart",
	"four-instances-in-place-push-never-ready-then-fixed",
	"four-instances-in-place-push-never-ready-then-fixed-recreate-on-restart",
	"two-gangs-surge-push-never-ready-then-fixed",
	"two-gangs-surge-push-never-ready-then-fixed-recreate-on-restart",
	"two-gangs-recreate-push-never-ready-then-fixed",
	"two-gangs-recreate-push-never-ready-then-fixed-recreate-on-restart",
	"two-gangs-in-place-push-never-ready-then-fixed",
	"two-gangs-in-place-push-never-ready-then-fixed-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenReadiness...)
}

// The gen-heal family's rows of the table, written from the walks' facts.

package replay_test

// The missing-key walks of the Instance lane this family adds: each ends
// with the key back, every Instance Ready on version 1 with no operation
// open, every pod serving and nothing held.
var rollEndScenariosKeyPutBack = []string{
	"four-instances-settled-pod-missing-key-put-back-in-time-policy-none",
	"four-instances-settled-pod-missing-key-put-back-after-failed-policy-none",
	"four-instances-settled-pod-missing-key-put-back-in-time-recreate-on-restart",
	"four-instances-settled-pod-missing-key-put-back-after-failed-recreate-on-restart",
	"four-instances-fresh-pod-missing-key-put-back-in-time-policy-none",
	"four-instances-fresh-pod-missing-key-put-back-in-time-late-start-policy-none",
	"four-instances-fresh-pod-missing-key-put-back-after-failed-policy-none",
	"four-instances-fresh-pod-missing-key-put-back-in-time-recreate-on-restart",
	"four-instances-fresh-pod-missing-key-put-back-after-failed-recreate-on-restart",
	"two-gangs-settled-leader-missing-key-put-back-in-time-policy-none",
	"two-gangs-settled-leader-missing-key-put-back-after-failed-policy-none",
	"two-gangs-settled-leader-missing-key-put-back-in-time-recreate-on-restart",
	"two-gangs-settled-leader-missing-key-put-back-after-failed-recreate-on-restart",
	"two-gangs-fresh-leader-missing-key-put-back-in-time-policy-none",
	"two-gangs-fresh-leader-missing-key-put-back-in-time-late-start-policy-none",
	"two-gangs-fresh-leader-missing-key-put-back-after-failed-policy-none",
	"two-gangs-fresh-leader-missing-key-put-back-in-time-recreate-on-restart",
	"two-gangs-fresh-leader-missing-key-put-back-after-failed-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosKeyPutBack...)
}

// The gen-runtime-edit-repair family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds: three single-pod
// Instances, the highest one broken by a crash at every start or by its
// runner stopped after Ready. The runtime is edited in the pass that reads
// the break, one pass before it, or while the repair of the broken Instance
// is open. Each walk, and each walk in which nothing breaks, ends with
// every Instance on version 2 and nothing held.
var rollEndScenariosGenRuntimeEditRepair = []string{
	"three-instances-in-place-crash-after-load-then-env-edit-recreate-on-restart",
	"three-instances-in-place-crash-after-load-then-image-edit-recreate-on-restart",
	"three-instances-in-place-crash-at-start-then-env-edit-policy-none",
	"three-instances-in-place-crash-at-start-then-env-edit-recreate-on-restart",
	"three-instances-in-place-crash-at-start-then-image-edit-policy-none",
	"three-instances-in-place-crash-at-start-then-image-edit-recreate-on-restart",
	"three-instances-in-place-env-edit-rolls-every-instance-policy-none",
	"three-instances-in-place-env-edit-rolls-every-instance-recreate-on-restart",
	"three-instances-in-place-env-edit-then-crash-after-load-policy-none",
	"three-instances-in-place-env-edit-then-crash-after-load-recreate-on-restart",
	"three-instances-in-place-env-edit-then-crash-at-start-policy-none",
	"three-instances-in-place-env-edit-then-crash-at-start-recreate-on-restart",
	"three-instances-in-place-env-edit-with-crash-after-load-policy-none",
	"three-instances-in-place-env-edit-with-crash-after-load-recreate-on-restart",
	"three-instances-in-place-env-edit-with-crash-at-start-policy-none",
	"three-instances-in-place-env-edit-with-crash-at-start-recreate-on-restart",
	"three-instances-in-place-image-edit-rolls-every-instance-policy-none",
	"three-instances-in-place-image-edit-rolls-every-instance-recreate-on-restart",
	"three-instances-in-place-image-edit-then-crash-after-load-policy-none",
	"three-instances-in-place-image-edit-then-crash-after-load-recreate-on-restart",
	"three-instances-in-place-image-edit-then-crash-at-start-policy-none",
	"three-instances-in-place-image-edit-then-crash-at-start-recreate-on-restart",
	"three-instances-in-place-image-edit-with-crash-after-load-policy-none",
	"three-instances-in-place-image-edit-with-crash-after-load-recreate-on-restart",
	"three-instances-in-place-image-edit-with-crash-at-start-policy-none",
	"three-instances-in-place-image-edit-with-crash-at-start-recreate-on-restart",
	"three-instances-recreate-crash-after-load-then-runtime-edit-recreate-on-restart",
	"three-instances-recreate-crash-at-start-then-runtime-edit-policy-none",
	"three-instances-recreate-crash-at-start-then-runtime-edit-recreate-on-restart",
	"three-instances-recreate-runtime-edit-rolls-every-instance-policy-none",
	"three-instances-recreate-runtime-edit-rolls-every-instance-recreate-on-restart",
	"three-instances-recreate-runtime-edit-then-crash-after-load-policy-none",
	"three-instances-recreate-runtime-edit-then-crash-after-load-recreate-on-restart",
	"three-instances-recreate-runtime-edit-then-crash-at-start-policy-none",
	"three-instances-recreate-runtime-edit-then-crash-at-start-recreate-on-restart",
	"three-instances-recreate-runtime-edit-with-crash-after-load-policy-none",
	"three-instances-recreate-runtime-edit-with-crash-after-load-recreate-on-restart",
	"three-instances-recreate-runtime-edit-with-crash-at-start-policy-none",
	"three-instances-recreate-runtime-edit-with-crash-at-start-recreate-on-restart",
	"three-instances-surge-crash-after-load-then-runtime-edit-recreate-on-restart",
	"three-instances-surge-crash-at-start-then-runtime-edit-policy-none",
	"three-instances-surge-crash-at-start-then-runtime-edit-recreate-on-restart",
	"three-instances-surge-runtime-edit-rolls-every-instance-policy-none",
	"three-instances-surge-runtime-edit-rolls-every-instance-recreate-on-restart",
	"three-instances-surge-runtime-edit-then-crash-after-load-policy-none",
	"three-instances-surge-runtime-edit-then-crash-after-load-recreate-on-restart",
	"three-instances-surge-runtime-edit-then-crash-at-start-policy-none",
	"three-instances-surge-runtime-edit-then-crash-at-start-recreate-on-restart",
	"three-instances-surge-runtime-edit-with-crash-after-load-policy-none",
	"three-instances-surge-runtime-edit-with-crash-after-load-recreate-on-restart",
	"three-instances-surge-runtime-edit-with-crash-at-start-policy-none",
	"three-instances-surge-runtime-edit-with-crash-at-start-recreate-on-restart",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenRuntimeEditRepair...)
}

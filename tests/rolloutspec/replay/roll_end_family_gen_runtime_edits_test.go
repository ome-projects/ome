// The gen-runtime-edits family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds: four single-pod Instances or two gangs of a leader and one worker, and an
// edit of the runtime the service inherits. The edit lands on the Instances at
// rest, at a moment of a push, on an open repair or while a scale-up
// starts. Each walk ends with every Instance on the edited
// revision and nothing held.
var rollEndScenariosGenRuntimeEdits = []string{
	"four-instances-in-place-crash-at-start-then-env-edit-as-the-rebuilt-pod-starts",
	"four-instances-recreate-push-then-runtime-edit-as-the-first-new-pod-starts",
	"four-instances-recreate-push-then-runtime-edit-as-the-first-old-pod-goes",
	"four-instances-recreate-scaled-to-five-then-runtime-edit-as-the-new-pod-starts",
	"four-instances-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-pod-starts",
	"four-instances-surge-push-then-runtime-edit-as-the-first-old-pod-goes",
	"four-instances-surge-push-then-runtime-edit-as-the-last-new-pod-starts",
	"four-instances-surge-push-then-runtime-edit-as-the-second-new-pod-starts",
	"four-instances-surge-push-then-runtime-edit-as-the-third-old-pod-goes",
	"four-instances-surge-runtime-edit-five-seconds-after-ready",
	"two-gangs-in-place-push-then-env-edit-as-the-first-new-gang-starts",
	"two-gangs-in-place-push-then-env-edit-as-the-first-old-gang-goes",
	"two-gangs-in-place-push-then-env-edit-as-the-last-new-gang-starts",
	"two-gangs-in-place-push-then-env-edit-as-the-last-old-gang-goes",
	"two-gangs-in-place-push-then-image-edit-as-the-first-new-gang-starts",
	"two-gangs-in-place-push-then-image-edit-as-the-first-old-gang-goes",
	"two-gangs-recreate-push-then-runtime-edit-as-the-last-new-gang-starts",
	"two-gangs-recreate-push-then-runtime-edit-as-the-last-old-gang-goes",
	"two-gangs-recreate-runtime-edit-five-seconds-after-ready",
	"two-gangs-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-gang-starts",
	"two-gangs-surge-push-then-runtime-edit-as-the-first-new-gang-starts",
	"two-gangs-surge-runtime-edit-five-seconds-after-ready",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenRuntimeEdits...)
}

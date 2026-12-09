// The gen-runtime-edits family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds: four single-pod Instances or two gangs of a leader and one worker, and an
// edit of the runtime the service inherits. The edit lands on the fleet at
// rest, at a moment of a push, on an open repair or while a scale-up
// starts. Each row gives the pods the engine had created
// when the edit landed, how many of them had reported Ready, and the pods
// it created after the edit: one pod set for every Instance the walk ends
// with.
var runtimeEditMomentScenariosGenRuntimeEdits = []runtimeEditMoment{
	{"four-instances-in-place-crash-at-start-then-env-edit-as-the-rebuilt-pod-starts", 1, 0, 4},
	{"four-instances-recreate-push-then-runtime-edit-as-the-first-new-pod-starts", 1, 0, 4},
	{"four-instances-recreate-push-then-runtime-edit-as-the-first-old-pod-goes", 0, 0, 4},
	{"four-instances-recreate-scaled-to-five-then-runtime-edit-as-the-new-pod-starts", 1, 0, 5},
	{"four-instances-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-pod-starts", 1, 0, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-first-old-pod-goes", 1, 1, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-last-new-pod-starts", 4, 3, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-second-new-pod-starts", 2, 1, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-third-old-pod-goes", 3, 3, 4},
	{"four-instances-surge-runtime-edit-five-seconds-after-ready", 0, 0, 4},
	{"two-gangs-in-place-push-then-env-edit-as-the-first-new-gang-starts", 2, 0, 4},
	{"two-gangs-in-place-push-then-env-edit-as-the-first-old-gang-goes", 0, 0, 4},
	{"two-gangs-in-place-push-then-env-edit-as-the-last-new-gang-starts", 4, 2, 4},
	{"two-gangs-in-place-push-then-env-edit-as-the-last-old-gang-goes", 2, 2, 4},
	{"two-gangs-in-place-push-then-image-edit-as-the-first-new-gang-starts", 2, 0, 4},
	{"two-gangs-in-place-push-then-image-edit-as-the-first-old-gang-goes", 0, 0, 4},
	{"two-gangs-recreate-push-then-runtime-edit-as-the-last-new-gang-starts", 4, 2, 4},
	{"two-gangs-recreate-push-then-runtime-edit-as-the-last-old-gang-goes", 2, 2, 4},
	{"two-gangs-recreate-runtime-edit-five-seconds-after-ready", 0, 0, 4},
	{"two-gangs-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-gang-starts", 2, 0, 4},
	{"two-gangs-surge-push-then-runtime-edit-as-the-first-new-gang-starts", 2, 0, 4},
	{"two-gangs-surge-runtime-edit-five-seconds-after-ready", 0, 0, 4},
}

func init() {
	runtimeEditMomentScenarios = append(runtimeEditMomentScenarios, runtimeEditMomentScenariosGenRuntimeEdits...)
}

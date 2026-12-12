// The gen-runtime-edits family's rows of the table, written from the walks' facts.

package replay_test

// The runtime-edit walks of the Instance lane this family adds, read for
// their tries. A try is one start of an Instance toward one version, and
// each walk declares updateRetry.maxAttempts 3. These are the walks of
// four single pods: no Instance starts more than once toward one version,
// the pushed one or the edited one.
var retryTryReadingsGenRuntimeEditsSinglePods = []retryTryReading{
	{scenario: "four-instances-in-place-crash-at-start-then-env-edit-as-the-rebuilt-pod-starts", most: 1},
	{scenario: "four-instances-recreate-push-then-runtime-edit-as-the-first-new-pod-starts", most: 1},
	{scenario: "four-instances-recreate-push-then-runtime-edit-as-the-first-old-pod-goes", most: 1},
	{scenario: "four-instances-recreate-scaled-to-five-then-runtime-edit-as-the-new-pod-starts", most: 1},
	{scenario: "four-instances-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-pod-starts", most: 1},
	{scenario: "four-instances-surge-push-then-runtime-edit-as-the-first-old-pod-goes", most: 1},
	{scenario: "four-instances-surge-push-then-runtime-edit-as-the-last-new-pod-starts", most: 1},
	{scenario: "four-instances-surge-push-then-runtime-edit-as-the-second-new-pod-starts", most: 1},
	{scenario: "four-instances-surge-push-then-runtime-edit-as-the-third-old-pod-goes", most: 1},
	{scenario: "four-instances-surge-runtime-edit-five-seconds-after-ready", most: 1},
}

// The same edits at two gangs of a leader and one worker. No gang starts
// more than once toward one version either. Two surge walks still read 2,
// because the count is kept by index and a gang surge uses index 0 twice.
// Gang 0 leaves first, and its replacement comes up at the spare index 2.
// The engine then builds gang 1's replacement at the freed index 0. The
// row of index 0 carries one update operation as the gang that leaves and
// one as the place of a replacement, both toward the edited version. In
// the surge walk with a crash the repair rebuilds gang 1 on the edited
// version, so the surge replaces gang 0 alone and reads 1.
var retryTryReadingsGenRuntimeEditsGangs = []retryTryReading{
	{scenario: "two-gangs-in-place-push-then-env-edit-as-the-first-new-gang-starts", most: 1},
	{scenario: "two-gangs-in-place-push-then-env-edit-as-the-first-old-gang-goes", most: 1},
	{scenario: "two-gangs-in-place-push-then-env-edit-as-the-last-new-gang-starts", most: 1},
	{scenario: "two-gangs-in-place-push-then-env-edit-as-the-last-old-gang-goes", most: 1},
	{scenario: "two-gangs-in-place-push-then-image-edit-as-the-first-new-gang-starts", most: 1},
	{scenario: "two-gangs-in-place-push-then-image-edit-as-the-first-old-gang-goes", most: 1},
	{scenario: "two-gangs-recreate-push-then-runtime-edit-as-the-last-new-gang-starts", most: 1},
	{scenario: "two-gangs-recreate-push-then-runtime-edit-as-the-last-old-gang-goes", most: 1},
	{scenario: "two-gangs-recreate-runtime-edit-five-seconds-after-ready", most: 1},
	{scenario: "two-gangs-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-gang-starts", most: 1},
	{scenario: "two-gangs-surge-push-then-runtime-edit-as-the-first-new-gang-starts", most: 2},
	{scenario: "two-gangs-surge-runtime-edit-five-seconds-after-ready", most: 2},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenRuntimeEditsSinglePods...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenRuntimeEditsGangs...)
}

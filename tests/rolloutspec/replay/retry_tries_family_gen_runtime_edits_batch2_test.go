package replay_test

// Count the tries OME opens for one Instance toward one revision.
var retryTryReadingsGenRuntimeEditsBatch2 = []retryTryReading{
	{scenario: "gen-runtime-edits-four-engines-env-after-the-last-pod-is-patched", most: 1},
	{scenario: "gen-runtime-edits-four-engines-recreate-push-at-idle", most: 1},
	{scenario: "gen-runtime-edits-four-engines-recreate-image-edit-at-idle", most: 1},
	{scenario: "gen-runtime-edits-three-decoders-recreate-push-at-idle", most: 1},
	{scenario: "gen-runtime-edits-three-engines-recreate-push-at-idle", most: 1},
	{scenario: "gen-runtime-edits-two-gangs-in-place-held-then-image-edit", most: 3},
	{scenario: "gen-runtime-edits-two-gangs-in-place-width-one-to-two-at-idle", most: 1},
	{scenario: "gen-runtime-edits-two-gangs-recreate-crash-then-image-edit", most: 1},
	{scenario: "gen-runtime-edits-two-gangs-recreate-held-then-image-edit", most: 3},
	{scenario: "gen-runtime-edits-two-gangs-recreate-push-at-idle", most: 1},
	{scenario: "gen-runtime-edits-two-gangs-recreate-width-one-to-two-at-idle", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenRuntimeEditsBatch2...)
}

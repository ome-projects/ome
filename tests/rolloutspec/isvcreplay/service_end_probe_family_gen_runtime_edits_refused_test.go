package isvcreplay_test

// Both sides must finish the rollout and serve on their desired revisions.

func init() {
	settledEndScenarios = append(settledEndScenarios,
		"gen-runtime-edits-three-three-ratio-refused-at-rotating",
		"gen-runtime-edits-three-three-rolling-refused-at-last",
		"gen-runtime-edits-three-three-sequential-refused-at-idle",
	)
}

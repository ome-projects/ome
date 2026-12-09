package isvcreplay_test

// The prefill/decode canary cell walks that end rolled back (a rollback
// by the operator at a state, kept through a later verb) or held (the
// canary stopped at a step, the stop standing through a later verb or
// a scale).
func init() {
	canaryEndScenarios = append(canaryEndScenarios, []canaryEndScenario{
		{"thirty-ten-canary-decode-scaled-down-after-the-stop", canaryHeld},
		{"thirty-ten-canary-manual-steps-pod-crash-looping-at-the-manual-step", canaryHeld},
		{"thirty-ten-canary-metric-metric-inconclusive-holds-at-the-metric-step", canaryHeld},
		{"thirty-ten-canary-paused-after-the-revert", canaryRolledBack},
		{"thirty-ten-canary-plan-edited-during-the-revert", canaryRolledBack},
		{"thirty-ten-canary-plan-re-read-after-the-revert", canaryRolledBack},
		{"thirty-ten-canary-pod-crash-looping-at-the-final-step", canaryHeld},
		{"thirty-ten-canary-pod-crash-looping-in-the-drain-window", canaryHeld},
		{"thirty-ten-canary-prefill-scaled-down-after-the-revert", canaryRolledBack},
		{"thirty-ten-canary-prefill-scaled-up-after-the-revert", canaryRolledBack},
		{"thirty-ten-canary-promoted-during-the-revert", canaryRolledBack},
		{"thirty-ten-canary-rollback-then-resume-during-the-revert", canaryRolledBack},
		{"thirty-ten-canary-rolled-back-after-the-revert", canaryRolledBack},
		{"thirty-ten-canary-rolled-back-after-the-stop", canaryRolledBack},
		{"thirty-ten-canary-run-lost-during-the-revert", canaryRolledBack},
		{"thirty-ten-canary-stale-promote-after-the-revert", canaryRolledBack},
		{"twelve-eight-canary-held-final-pod-crash-looping-behind-the-held-gate", canaryHeld},
		{"twelve-eight-canary-metric-metric-inconclusive-rolls-back-at-the-metric-step", canaryRolledBack},
		{"twelve-eight-canary-paused-during-the-revert", canaryRolledBack},
		{"twelve-eight-canary-plan-edited-after-the-revert", canaryRolledBack},
		{"twelve-eight-canary-plan-re-read-during-the-revert", canaryRolledBack},
		{"twelve-eight-canary-pod-crash-looping-during-the-timed-wait", canaryHeld},
		{"twelve-eight-canary-pod-crash-looping-under-the-pre-step-hold", canaryHeld},
		{"twelve-eight-canary-promoted-after-the-revert", canaryRolledBack},
		{"twelve-eight-canary-rolled-back-during-the-revert", canaryRolledBack},
		{"twelve-eight-canary-run-lost-after-the-revert", canaryRolledBack},
		{"twelve-eight-canary-stale-promote-during-the-revert", canaryRolledBack},
		{"twelve-eight-canary-stopped-on-an-unpullable-decode-image", canaryHeld},
	}...)
}

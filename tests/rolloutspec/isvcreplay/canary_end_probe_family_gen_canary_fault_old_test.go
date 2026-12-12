package isvcreplay_test

// The gen-canary-fault-old family's rows of the canary-end table: a stable
// pod whose config key stays away while the first step's new pod waits on
// the same key. The first step never comes Ready, so the canary stops
// Failed at the ready timeout with the stable pod still down.
func init() {
	canaryEndScenarios = append(canaryEndScenarios, []canaryEndScenario{
		{"eight-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
		{"eight-prefill-eight-decode-and-two-routers-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
		{"eight-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
		{"two-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
		{"two-prefill-two-decode-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
		{"two-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", canaryHeldStableDown},
	}...)
}

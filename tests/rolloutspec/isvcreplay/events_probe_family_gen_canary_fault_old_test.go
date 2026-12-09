package isvcreplay_test

// The gen-canary-fault-old family's rows of the events table: the warnings a short stable side records.
var eventReadingsGenCanaryFaultOld = []eventReading{
	// The stable side of a canary with pods that cannot pull their image:
	// each step a short stable side serves under records one warning naming
	// how far it is short, and a stable side with no serving pod left records
	// one warning that its traffic has no pod to go to.
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate", owes: []string{"CanaryStableSideShort:2"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push", owes: []string{"CanaryStableSideShort:1"}},
	// gen-canary-fault-old: the held Instance's own faults
	// Two engines warn when the last old pod stops serving, including at the first split.
	// Eight routed engines report how many old engines are missing while others still serve.
	// If a missing configuration key prevents readiness, the first step times out and stops.
	{scenario: "eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryStableSideShort:1"}},
	{scenario: "two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate", owes: []string{"CanaryTrafficOffStable:1"}},
	{scenario: "eight-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
	{scenario: "eight-prefill-eight-decode-and-two-routers-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
	{scenario: "eight-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
	{scenario: "two-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
	{scenario: "two-prefill-two-decode-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
	{scenario: "two-routed-engines-canary-missing-key-stops-the-first-step-at-the-ready-timeout", owes: []string{"CanaryRollHeld"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenCanaryFaultOld...)
}

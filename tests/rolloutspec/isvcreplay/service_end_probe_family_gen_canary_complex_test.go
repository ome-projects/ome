package isvcreplay_test

// The gen-canary-complex family's rows of the settled-end table, one list per
// shape: every walk whose canary completes ends with the run closed and each
// pushed member on its final revision, version 3 after a second push or a fix
// push and version 2 otherwise.

// eight engines.
var settledEndScenariosGenCanaryComplexEightEngines = []string{
	"eight-engines-two-step",
	"eight-engines-four-step",
	"eight-engines-six-step",
	"eight-engines-manual",
	"eight-engines-analysis",
	"eight-engines-six-analysis",
	"eight-engines-mixed-promoted-at-step-1",
	"eight-engines-held-final",
	"eight-engines-capacity-ahead",
	"eight-engines-four-step-paused-at-step-1",
	"eight-engines-four-step-deeper-pause-at-step-1",
	"eight-engines-four-step-replanned-at-step-1-then-promoted",
	"eight-engines-four-step-re-push-at-step-1",
	"eight-engines-four-step-scaled-up-to-10-at-step-1",
	"eight-engines-four-step-forced-at-step-2",
	"eight-engines-four-step-rolled-back-then-resumed",
	"eight-engines-four-step-fixed-after-the-stop-new-pod-dies-at-start",
	"eight-engines-four-step-stable-pod-lost-at-step-1",
	"eight-engines-four-step-canary-pod-lost-at-step-1",
	"eight-engines-four-step-canary-node-lost-at-step-1",
	"eight-engines-four-step-stable-crash-at-step-1",
	"eight-engines-four-step-paused-at-step-0",
	"eight-engines-four-step-paused-at-step-2",
	"eight-engines-four-step-paused-at-the-drain",
}

// eight prefill and eight decode.
var settledEndScenariosGenCanaryComplexPrefillDecodeEight = []string{
	"pd-eight-two-step-forced-at-step-1",
	"pd-eight-decoder-push-six-analysis-canary-node-lost-at-the-drain",
	"pd-eight-decoder-push-held-final-deeper-pause-at-step-1",
	"pd-eight-capacity-ahead-deeper-pause-at-step-1",
	"pd-eight-decoder-push-mixed-promoted-at-step-1",
	"pd-eight-engine-push-four-step-deeper-pause-at-the-drain",
	"pd-eight-decoder-push-analysis-stable-pod-lost-at-step-2",
	"pd-eight-engine-push-manual-re-push-at-the-drain",
	"pd-eight-engine-push-mixed-promoted-at-step-1-canary-node-lost-at-step-1",
	"pd-eight-held-final-replanned-s1-then-promoted-canary-engine-node-lost-s1",
	"pd-eight-decoder-push-manual-scaled-down-to-6-at-the-drain",
	"pd-eight-engine-push-capacity-ahead-scaled-down-to-6-at-the-drain",
	"pd-eight-decoder-push-manual-scaled-up-to-10-at-the-drain",
	"pd-eight-two-step-scaled-up-to-10-at-step-0-stable-engine-crash-at-step-0",
	"pd-eight-manual-fixed-after-the-stop-new-pod-dies-at-start",
	"pd-eight-held-final-replanned-at-step-1-then-promoted",
	"pd-eight-decoder-push-capacity-ahead-re-push-in-drain-canary-pod-lost-in-drain",
	"pd-eight-capacity-ahead-paused-at-step-0-stable-engine-crash-at-step-0",
	"pd-eight-manual-stable-decoder-pod-lost-at-step-1",
	"pd-eight-capacity-ahead",
	"pd-eight-analysis-deeper-pause-at-step-1",
}

// three prefill and three decode.
var settledEndScenariosGenCanaryComplexPrefillDecodeThree = []string{
	"pd-three-engine-push-six-step-deeper-pause-at-step-4",
	"pd-three-engine-push-capacity-ahead-forced-at-step-1",
	"pd-three-decoder-push-two-step",
	"pd-three-four-step-paused-at-step-2-canary-engine-node-lost-at-step-2",
	"pd-three-decoder-push-manual-canary-pod-lost-at-step-1",
	"pd-three-decoder-push-six-analysis-paused-at-step-4",
	"pd-three-engine-push-mixed-promoted-at-step-1",
	"pd-three-engine-push-manual-re-push-at-step-0",
	"pd-three-held-final-replanned-s1-then-promoted-stable-engine-pod-lost-s1",
	"pd-three-analysis-re-push-at-step-0",
	"pd-three-six-analysis-re-push-at-step-1-canary-engine-pod-lost-at-step-1",
	"pd-three-engine-push-held-final-rolled-back-then-resumed",
	"pd-three-engine-push-held-final-scaled-up-to-4-at-step-0",
	"pd-three-decoder-push-six-step-scaled-up-to-4-at-step-4",
	"pd-three-six-step-paused-at-step-4-stable-engine-pod-lost-at-step-4",
	"pd-three-decoder-push-four-step-fixed-after-the-stop-new-pod-dies-at-start",
	"pd-three-manual-scaled-up-to-4-at-the-drain-canary-engine-node-lost-at-the-drain",
	"pd-three-engine-push-two-step-fixed-after-the-stop-new-pod-dies-at-start",
	"pd-three-decoder-push-six-step-replanned-at-step-1-then-promoted",
	"pd-three-held-final-paused-at-step-3-canary-engine-pod-lost-at-step-3",
}

// eight prefill and eight decode behind two routers.
var settledEndScenariosGenCanaryComplexRoutedEight = []string{
	"pd-router-eight-decoder-push-four-step-forced-s2-stable-pod-lost-s1",
	"pd-router-eight-manual",
	"pd-router-eight-engine-push-analysis-paused-at-step-1",
	"pd-router-eight-engine-push-six-analysis-deeper-pause-s0-stable-pod-lost-s0",
	"pd-router-eight-two-step-paused-at-the-drain",
	"pd-router-eight-decoder-push-capacity-ahead-stable-crash-at-step-0",
	"pd-router-eight-decoder-push-six-step-re-push-in-drain-canary-node-lost-in-drain",
	"pd-router-eight-held-final-re-push-at-step-2-canary-engine-pod-lost-at-step-2",
	"pd-router-eight-mixed-promoted-at-step-1",
	"pd-router-eight-decoder-push-six-step-replanned-at-step-1-then-promoted",
	"pd-router-eight-engine-push-two-step-paused-at-step-0",
	"pd-router-eight-engine-push-capacity-ahead-forced-at-step-1",
	"pd-router-eight-decoder-push-held-final-paused-at-step-3",
	"pd-router-eight-engine-push-six-analysis-scaled-up-to-10-s1-stable-pod-lost-s1",
	"pd-router-eight-engine-push-four-step-deeper-pause-s2-stable-crash-s2",
	"pd-router-eight-decoder-push-capacity-ahead-fixed-after-stop-new-pod-dies",
	"pd-router-eight-engine-push-mixed-promoted-at-step-1-stable-pod-lost-at-step-1",
	"pd-router-eight-decoder-push-capacity-ahead-scaled-up-to-10-at-the-drain",
	"pd-router-eight-engine-push-four-step-replanned-s1-then-promoted-can-pod-lost-s1",
	"pd-router-eight-decoder-push-four-step-canary-node-lost-at-step-1",
	"pd-router-eight-mixed-promoted-at-step-1-stable-decoder-pod-lost-at-step-1",
}

// three prefill and three decode behind two routers.
var settledEndScenariosGenCanaryComplexRoutedThree = []string{
	"pd-router-three-analysis-deeper-pause-at-step-2-canary-engine-pod-lost-in-drain",
	"pd-router-three-engine-push-held-final-fixed-after-stop-new-pod-dies-at-start",
	"pd-router-three-decoder-push-capacity-ahead-paused-at-step-0",
	"pd-router-three-mixed-promoted-at-step-1",
	"pd-router-three-six-analysis-re-push-at-step-4-stable-engine-pod-lost-at-step-4",
	"pd-router-three-engine-push-two-step-deeper-pause-s0-canary-node-lost-s0",
	"pd-router-three-four-step",
	"pd-router-three-decoder-push-four-step-re-push-at-step-2",
	"pd-router-three-engine-push-four-step-replanned-at-step-1-then-promoted",
	"pd-router-three-decoder-push-manual",
	"pd-router-three-decoder-push-two-step-re-push-at-the-drain",
	"pd-router-three-analysis-scaled-up-to-4-s2-canary-engine-pod-lost-s2",
	"pd-router-three-engine-push-six-step",
	"pd-router-three-engine-push-mixed-promoted-at-step-1-canary-pod-lost-at-step-1",
	"pd-router-three-decoder-push-manual-re-push-at-step-2-stable-crash-at-step-2",
	"pd-router-three-two-step-scaled-down-to-2-at-the-drain",
	"pd-router-three-engine-push-four-step-scaled-up-to-4-at-step-2",
	"pd-router-three-decoder-push-analysis-deeper-pause-at-step-2",
	"pd-router-three-six-analysis-canary-engine-pod-lost-at-step-4",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryComplexEightEngines...)
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryComplexPrefillDecodeEight...)
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryComplexPrefillDecodeThree...)
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryComplexRoutedEight...)
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryComplexRoutedThree...)
}

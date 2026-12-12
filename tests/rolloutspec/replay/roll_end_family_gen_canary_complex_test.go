package replay_test

// The gen-canary-complex family's rows of the roll-end table, one list per fleet and
// strategy: every walk ends with each Instance Ready and serving on its final
// revision, nothing mid-operation and nothing held: version 1 after a rollback,
// version 3 after a second push or a fix push, version 2 otherwise.

// eight single-pod Instances under SurgeThenDrain.
var rollEndScenariosGenCanaryComplexSingleSurge = []string{
	"eight-instances-surge-two-step",
	"eight-instances-surge-six-analysis-canary-node-lost-once-rolled-policy-recreate",
	"eight-instances-surge-held-final-deeper-pause-s1-held-readiness-dip-s1",
	"eight-instances-surge-analysis-paused-at-step-1-new-pod-pull-waits",
	"eight-inst-surge-four-step-deeper-pause-once-rolled-canary-pod-restarts-in-drain",
	"eight-instances-surge-capacity-ahead-held-crash-at-step-0-policy-recreate",
	"eight-inst-surge-manual-re-push-once-rolled-new-pod-restarts-once-after-ready",
	"eight-instances-surge-manual-scaled-down-to-6-once-rolled-new-pod-pull-waits",
	"eight-instances-surge-two-step-rolled-back-s0-held-pod-lost-s0-policy-recreate",
	"eight-instances-surge-manual-fixed-after-stop-new-pod-dies-policy-recreate",
	"eight-instances-surge-capacity-ahead-fixed-after-the-stop-new-pod-dies-at-start",
	"eight-inst-surge-capacity-ahead-scaled-up-to-10-once-rolled-new-pod-pull-waits",
	"eight-instances-surge-manual-rolled-back-s2-held-pod-lost-s2-policy-recreate",
	"eight-instances-surge-four-step",
	"eight-instances-surge-six-step",
	"eight-instances-surge-manual",
	"eight-instances-surge-analysis",
	"eight-instances-surge-six-analysis",
	"eight-instances-surge-mixed",
	"eight-instances-surge-held-final",
	"eight-instances-surge-capacity-ahead",
	"eight-instances-surge-four-step-rolled-back-at-step-1",
	"eight-instances-surge-four-step-paused-at-step-1",
	"eight-instances-surge-four-step-deeper-pause-at-step-1",
	"eight-instances-surge-four-step-re-push-at-step-1",
	"eight-instances-surge-four-step-scaled-up-to-10-at-step-1",
	"eight-instances-surge-four-step-rolled-back-then-resumed",
	"eight-instances-surge-four-step-fixed-after-the-stop-new-pod-dies-at-start",
	"eight-instances-surge-four-step-new-pod-restarts-once-after-ready",
	"eight-instances-surge-four-step-canary-pod-restarts-at-step-1",
	"eight-instances-surge-four-step-held-pod-lost-at-step-1",
	"eight-instances-surge-four-step-canary-pod-lost-at-step-1",
	"eight-instances-surge-four-step-canary-node-lost-at-step-1",
	"eight-instances-surge-four-step-held-readiness-dip-at-step-1",
	"eight-instances-surge-four-step-new-pod-pull-waits",
	"eight-instances-surge-four-step-held-crash-at-step-1",
	"eight-instances-surge-four-step-paused-at-step-0",
	"eight-instances-surge-four-step-paused-at-step-2",
	"eight-instances-surge-four-step-paused-once-rolled",
	"eight-instances-surge-four-step-policy-recreate",
	"eight-instances-surge-analysis-gate-rolls-back",
	"eight-instances-surge-manual-held-pod-lost-at-step-1",
	"eight-instances-surge-four-step-canary-node-gone-at-step-1",
	"eight-instances-surge-analysis-deeper-pause-at-step-1",
}

// eight single-pod Instances under RecreatePod.
var rollEndScenariosGenCanaryComplexSingleRecreate = []string{
	"eight-instances-recreate-four-step-held-pod-lost-at-step-1-policy-recreate",
	"eight-instances-recreate-manual-canary-pod-restarts-at-step-2",
	"eight-instances-recreate-capacity-ahead-deeper-pause-s1-new-pod-pull-waits",
	"eight-instances-recreate-mixed-new-pod-restarts-once-after-ready-policy-recreate",
	"eight-inst-recreate-six-step-re-push-once-rolled-can-node-lost-once-rolled-rp-ri",
	"eight-instances-recreate-six-step-held-readiness-dip-at-step-1",
	"eight-instances-recreate-mixed-canary-node-lost-at-step-1",
	"eight-inst-recreate-held-final-paused-s3-canary-pod-restarts-s3-policy-recreate",
	"eight-instances-recreate-six-step-rolled-back-at-step-4-policy-recreate",
	"eight-inst-recreate-cap-ahead-scaled-down-to-6-once-rolled-new-restart-once-late",
	"eight-instances-recreate-manual-scaled-up-to-10-once-rolled",
	"eight-inst-recreate-six-analysis-scaled-up-to-10-s1-held-pod-lost-s1-rp-recreate",
	"eight-instances-recreate-four-step-deeper-pause-s2-held-crash-s2-policy-recreate",
	"eight-instances-recreate-mixed-held-pod-lost-at-step-1-policy-recreate",
	"eight-instances-recreate-four-step-canary-pod-lost-at-step-1-policy-recreate",
	"eight-instances-recreate-four-step",
	"eight-instances-recreate-capacity-ahead",
}

// eight single-pod Instances under InPlaceIfPossible.
var rollEndScenariosGenCanaryComplexSingleInPlace = []string{
	"eight-instances-in-place-six-analysis-deeper-pause-s0-held-pod-lost-s0",
	"eight-inst-in-place-two-step-paused-once-rolled-new-restart-once-late-rp-ri",
	"eight-instances-in-place-held-final-re-push-at-step-2-canary-pod-lost-at-step-2",
	"eight-instances-in-place-analysis-held-pod-lost-at-step-2-policy-recreate",
	"eight-instances-in-place-mixed-policy-recreate",
	"eight-instances-in-place-held-final-canary-node-lost-at-step-1",
	"eight-instances-in-place-two-step-paused-at-step-0-held-readiness-dip-at-step-0",
	"eight-instances-in-place-capacity-ahead-held-readiness-dip-at-step-0",
	"eight-inst-in-place-manual-rolled-back-once-rolled-new-restart-once-late-rp-ri",
	"eight-instances-in-place-two-step-scaled-up-to-10-at-step-0-held-crash-at-step-0",
	"eight-instances-in-place-held-final-canary-pod-restarts-at-step-1",
	"eight-inst-in-place-cap-ahead-re-push-once-rolled-can-lost-once-rolled-rp-ri",
	"eight-instances-in-place-capacity-ahead-paused-at-step-0-held-crash-at-step-0",
	"eight-instances-in-place-four-step",
	"eight-instances-in-place-mixed-held-pod-lost-at-step-1",
}

// three gangs under SurgeThenDrain.
var rollEndScenariosGenCanaryComplexGangSurge = []string{
	"three-gangs-surge-analysis-deep-pause-s2-can-leader-lost-once-rolled-rp-recreate",
	"three-gangs-surge-four-step-paused-s2-canary-node-lost-s2-policy-recreate",
	"three-gangs-surge-mixed-held-readiness-dip-at-step-1",
	"three-gangs-surge-held-final-held-worker-pod-lost-at-step-1-policy-recreate",
	"three-gangs-surge-four-step-policy-recreate",
	"three-gangs-surge-six-analysis-re-push-s1-canary-leader-pod-lost-s1-rp-recreate",
	"three-gangs-surge-analysis-scaled-up-to-4-s2-can-leader-pod-lost-s2-rp-recreate",
	"three-gangs-surge-six-step-scaled-up-to-4-s4-canary-pod-restarts-s4",
	"three-gangs-surge-six-step-paused-at-step-4-held-worker-pod-lost-at-step-4",
	"three-gangs-surge-manual-re-push-at-step-2-held-crash-at-step-2-policy-recreate",
	"three-gangs-surge-held-final-rolled-back-at-step-2-held-readiness-dip-at-step-2",
	"three-gangs-surge-manual-scaled-up-to-4-can-node-lost-once-rolled-rp-ri",
	"three-gangs-surge-two-step-fixed-after-the-stop-new-pod-dies-at-start",
	"three-gangs-surge-six-step-canary-node-lost-at-step-3",
	"three-gangs-surge-six-analysis-canary-leader-pod-lost-at-step-4-policy-recreate",
	"three-gangs-surge-held-final-paused-s3-canary-leader-pod-lost-s3-policy-recreate",
	"three-gangs-surge-two-step-re-push-s0-then-rolled-back-after-the-first-split",
	"three-gangs-surge-manual-canary-worker-pod-lost-at-step-1",
	"three-gangs-surge-four-step-rolled-back-at-step-2-canary-node-lost-at-step-2",
}

// three gangs under RecreatePod.
var rollEndScenariosGenCanaryComplexGangRecreate = []string{
	"three-gangs-recreate-held-final-fixed-after-the-stop-new-pod-dies-at-start",
	"three-gangs-recreate-capacity-ahead-policy-recreate",
	"three-gangs-recreate-two-step-new-pod-pull-waits",
	"three-gangs-recreate-six-analysis-paused-at-step-4",
	"three-gangs-recreate-six-analysis-re-push-s4-held-worker-pod-lost-s4",
	"three-gangs-recreate-manual-re-push-at-step-0-held-readiness-dip-at-step-0",
	"three-gangs-recreate-two-step-deeper-pause-at-step-0-canary-node-lost-at-step-0",
	"three-gangs-recreate-four-step-new-pod-restarts-once-after-ready-policy-recreate",
	"three-gangs-recreate-manual-held-readiness-dip-at-step-2",
	"three-gangs-recreate-analysis-rolled-back-early-can-leader-lost-s0-rp-recreate",
	"three-gangs-recreate-six-analysis-rolled-back-early-new-pod-pull-waits",
	"three-gangs-recreate-two-step-re-push-once-rolled-can-restart-in-drain-rp-ri",
	"three-gangs-recreate-six-step-policy-recreate",
	"three-gangs-recreate-mixed-canary-leader-pod-lost-at-step-1-policy-recreate",
	"three-gangs-recreate-four-step-scaled-up-to-4-s2-held-readiness-dip-s2",
	"three-gangs-recreate-analysis-deeper-pause-at-step-2-policy-recreate",
}

// three gangs under InPlaceIfPossible.
var rollEndScenariosGenCanaryComplexGangInPlace = []string{
	"three-gangs-in-place-six-step-deeper-pause-s4-new-pod-restarts-once-after-ready",
	"three-gangs-in-place-capacity-ahead-paused-s0-canary-pod-restarts-s0-rp-recreate",
	"three-gangs-in-place-manual-canary-leader-pod-lost-at-step-1-policy-recreate",
	"three-gangs-in-place-mixed-canary-pod-restarts-at-step-1-policy-recreate",
	"three-gangs-in-place-four-step-re-push-at-step-2-new-pod-pull-waits",
	"three-gangs-in-place-analysis-re-push-at-step-0-policy-recreate",
	"three-gangs-in-place-held-final-rolled-back-then-resumed-policy-recreate",
	"three-gangs-in-place-cap-ahead-rolled-back-can-node-lost-once-rolled-rp-ri",
	"three-gangs-in-place-four-step-rolled-back-s1-canary-pod-restarts-s1",
	"three-gangs-in-place-hld-final-scaled-up-to-4-s0-new-restart-once-after-ready",
	"three-gangs-in-place-four-step-fixed-after-the-stop-new-pod-dies-at-start",
	"three-gangs-in-place-two-step-scaled-down-to-2-once-rolled-policy-recreate",
	"three-gangs-in-place-six-step-new-pod-restarts-once-after-ready",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexSingleSurge...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexSingleRecreate...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexSingleInPlace...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexGangSurge...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexGangRecreate...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenCanaryComplexGangInPlace...)
}

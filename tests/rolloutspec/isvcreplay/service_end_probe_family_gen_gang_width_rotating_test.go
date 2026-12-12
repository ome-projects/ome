package isvcreplay_test

// The gen-gang-width rotating-loss and canary service walks, read by the
// settled-end probe: every walk ends with no run open, its group Idle and
// every gang whole on the pushed revision.
var settledEndScenariosGenGangWidthRotating = []string{
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-service-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-service-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-service-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-service-policy-none",
	"gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-run-completes",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenGangWidthRotating...)
}

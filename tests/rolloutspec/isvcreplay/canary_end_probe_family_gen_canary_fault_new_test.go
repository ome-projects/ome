package isvcreplay_test

// The gen-canary-fault-new family's rows of the canary-end table: a canary
// whose first new pod never passes readiness or dies while serving, rolled
// back by the operator.
var canaryEndScenariosGenCanaryFaultNew = []canaryEndScenario{
	{"eight-engines-canary-never-ready-stop-rollback", canaryRolledBack},
	{"eight-engines-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-never-ready-stop-rollback", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"eight-routed-engines-canary-never-ready-stop-rollback", canaryRolledBack},
	{"eight-routed-engines-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"two-engines-canary-never-ready-stop-rollback", canaryRolledBack},
	{"two-engines-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"two-routed-engines-canary-never-ready-stop-rollback", canaryRolledBack},
	{"two-routed-engines-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"two-prefill-two-decode-canary-never-ready-stop-rollback", canaryRolledBack},
	{"two-prefill-two-decode-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	{"eight-engines-canary-pod-dies-after-the-pause-rollback", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-pod-dies-after-the-pause-rollback", canaryRolledBack},
	{"eight-engines-policy-canary-never-ready-stop-rollback", canaryRolledBack},
	{"eight-engines-policy-canary-pod-dies-in-the-pause-rollback", canaryRolledBack},
	// A taint on every node keeps the first step's canary pod unplaced, so
	// the canary stops at its ready timeout with the stable side serving
	// every Instance and nothing rolling back, while the unplaced rows
	// still wait with their operations open.
	{"eight-engines-canary-pod-unplaceable-stop", canaryStoppedWaiting},
	{"two-engines-canary-pod-unplaceable-stop", canaryStoppedWaiting},
	{"eight-routed-engines-canary-pod-unplaceable-stop", canaryStoppedWaiting},
	{"two-routed-engines-canary-pod-unplaceable-stop", canaryStoppedWaiting},
	{"eight-prefill-eight-decode-canary-pod-unplaceable-stop", canaryStoppedWaiting},
	{"two-prefill-two-decode-canary-pod-unplaceable-stop", canaryStoppedWaiting},
}

func init() {
	canaryEndScenarios = append(canaryEndScenarios, canaryEndScenariosGenCanaryFaultNew...)
}

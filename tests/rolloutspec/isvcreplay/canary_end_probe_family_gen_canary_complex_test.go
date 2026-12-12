package isvcreplay_test

// The gen-canary-complex family's rows of the canary-end table: the walks the
// operator, or the metric gate, rolls back, which end with the run closed RolledBack
// and the rejected revision recorded.
var canaryEndScenariosGenCanaryComplex = []canaryEndScenario{
	{"pd-three-analysis-rolled-back-after-the-first-split-canary-engine-pod-lost-s0", canaryRolledBack},
	{"pd-router-three-decoder-push-six-analysis-rolled-back-after-the-first-split", canaryRolledBack},
	{"pd-eight-engine-push-manual-rolled-back-at-the-drain", canaryRolledBack},
	{"pd-router-eight-engine-push-six-step-rolled-back-at-step-4", canaryRolledBack},
	{"pdr-three-capacity-ahead-rolled-back-in-drain-can-engine-node-lost-in-drain", canaryRolledBack},
	{"pd-router-eight-decoder-push-two-step-rolled-back-s0-stable-pod-lost-s0", canaryRolledBack},
	{"pd-three-four-step-rolled-back-at-step-1", canaryRolledBack},
	{"pd-three-decoder-push-held-final-rolled-back-at-step-2", canaryRolledBack},
	{"pd-router-eight-decoder-push-manual-rolled-back-s2-stable-pod-lost-s2", canaryRolledBack},
	{"eight-engines-four-step-rolled-back-at-step-1", canaryRolledBack},
	{"pd-router-three-six-step-replanned-s3-then-rolled-back-can-decoder-node-lost-s3", canaryRolledBack},
	{"pd-eight-decoder-push-analysis-decoder-breaches-the-gate", canaryRolledBack},
	{"pd-router-three-two-step-re-push-s0-then-rolled-back-after-the-first-split", canaryRolledBack},
	{"pd-router-three-four-step-rolled-back-s2-canary-engine-node-lost-s2", canaryRolledBack},
}

func init() {
	canaryEndScenarios = append(canaryEndScenarios, canaryEndScenariosGenCanaryComplex...)
}

// The gen-reference-shape-changes family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The reference-shape canary walks the operator rolls back at the third
// step: each ends rolled back, every Instance of the unit on the stable
// revision.
var canaryEndScenariosGenReferenceShapeChanges = []canaryEndScenario{
	{"reference-engines-canary-drain10-forty-with-four-routers-engine-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-drain10-forty-with-four-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-drain10-small-six-with-ten-routers-engine-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-drain10-small-six-with-ten-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-drain3-forty-with-four-routers-engine-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-drain3-forty-with-four-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-gang-router-no-restart-ten-with-three-routers-engine-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-gang-router-no-restart-ten-with-three-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-gang-twenty-with-five-routers-engine-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-canary-gang-twenty-with-five-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
	{"reference-engines-router-canary-twelve-with-three-routers-router-canary-rolled-back-at-the-third-step", canaryRolledBack},
}

func init() {
	canaryEndScenarios = append(canaryEndScenarios, canaryEndScenariosGenReferenceShapeChanges...)
}

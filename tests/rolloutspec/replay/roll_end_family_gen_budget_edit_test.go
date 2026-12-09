// The gen-budget-edit family's rows of the table, written from the walks' facts.

package replay_test

// The Instance walks of the family: the Component's own budget moved at a
// moment of the roll, the strategy switched mid-roll, a plain gang push, and
// the roll held on a pod that never reports Ready until the fix push; every
// one plays to the end its header states, read by the roll end probe. One
// list per shape.

// Sixteen single-pod engines, on their own budget and under a rollout
// group that names no budget, where a quarter may be down at once.
var rollEndScenariosGenBudgetEditSixteen = []string{
	"grouped-sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod",
	"grouped-sixteen-in-place-max-unavailable-two-to-one-at-the-last-batch",
	"grouped-sixteen-instances-in-place-twenty-five-percent-switched-to-surge-at-the-last-batch",
	"grouped-sixteen-instances-recreate-ten-percent-drain-one-switched-to-surge-at-the-first-drain",
	"grouped-sixteen-instances-recreate-ten-percent-switched-to-surge-at-the-last-batch",
	"grouped-sixteen-instances-recreate-twenty-five-percent-switched-to-in-place-as-the-push-lands",
	"grouped-sixteen-instances-surge-ten-percent-switched-to-in-place-at-the-first-new-pod",
	"grouped-sixteen-instances-surge-twenty-five-percent-drain-one-switched-to-recreate-at-the-first-new-pod",
	"sixteen-instances-recreate-ten-percent-drain-one-three-step-canary-switched-to-surge-while-the-second-step-serves",
	"sixteen-instances-recreate-ten-percent-three-step-canary-switched-to-in-place-while-the-first-step-comes-up",
	"sixteen-instances-surge-ten-percent-switched-to-in-place-as-the-push-lands",
	"sixteen-instances-surge-twenty-five-percent-drain-one-switched-to-recreate-at-the-first-drain",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready",
	"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves",
	"sixteen-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready",
	"sixteen-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up",
	"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready",
}

// Twenty-four single-pod engines, on their own budget and under a rollout
// group that names no budget.
var rollEndScenariosGenBudgetEditTwentyFour = []string{
	"grouped-twenty-four-instances-recreate-ten-percent-switched-to-in-place-at-the-first-new-pod",
	"grouped-twenty-four-instances-recreate-twenty-five-percent-switched-to-in-place-at-the-first-drain",
	"grouped-twenty-four-instances-recreate-twenty-five-percent-switched-to-surge-as-the-push-lands",
	"grouped-twenty-four-instances-surge-ten-percent-switched-to-recreate-at-the-first-new-pod",
	"grouped-twenty-four-instances-surge-ten-percent-switched-to-recreate-at-the-last-batch",
	"grouped-twenty-four-instances-surge-twenty-five-percent-drain-one-switched-to-in-place-at-the-last-batch",
	"grouped-twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-at-the-last-batch",
	"grouped-twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-last-batch",
	"twenty-four-instances-in-place-ten-percent-drain-one-switched-to-surge-at-the-last-batch",
	"twenty-four-instances-recreate-twenty-five-percent-drain-one-three-step-canary-switched-to-surge-while-the-first-step-comes-up",
	"twenty-four-instances-surge-twenty-five-percent-drain-one-three-step-canary-switched-to-in-place-while-the-second-step-serves",
	"twenty-four-instances-surge-twenty-five-percent-three-step-canary-switched-to-recreate-while-the-first-step-comes-up",
	"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready",
	"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"twenty-four-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready",
	"twenty-four-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves",
	"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready",
	"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves",
	"twenty-four-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready",
	"twenty-four-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
	"twenty-four-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"twenty-four-surge-max-surge-two-to-one-while-the-first-canary-step-comes-up",
}

// Four engine gangs of a leader and one worker, on their own budget and
// under a rollout group that names no budget; the plain gang pushes are
// here.
var rollEndScenariosGenBudgetEditFourGangs = []string{
	"four-gangs-in-place-max-unavailable-one-push",
	"four-gangs-in-place-max-unavailable-ten-percent-to-thirty-four-percent-at-the-last-batch",
	"four-gangs-in-place-max-unavailable-twenty-five-percent-push",
	"four-gangs-in-place-max-unavailable-two-push",
	"four-gangs-recreate-max-unavailable-one-push",
	"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready",
	"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"four-gangs-recreate-max-unavailable-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready",
	"four-gangs-recreate-max-unavailable-thirty-four-percent-push",
	"four-gangs-recreate-max-unavailable-two-push",
	"four-gangs-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up",
	"four-gangs-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves",
	"four-gangs-surge-max-surge-one-push",
	"four-gangs-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"four-gangs-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves",
	"four-gangs-surge-max-surge-thirty-four-percent-push",
	"four-gangs-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready",
	"four-gangs-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
	"four-gangs-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"four-gangs-surge-max-surge-two-to-one-held-by-a-pod-that-never-reports-ready",
	"grouped-four-gangs-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"grouped-four-gangs-surge-max-surge-twenty-five-percent-to-one-at-the-first-drain",
}

// The prefill side of the 12:8 pair: twelve Instances walked as one
// Component, three of the walks under a rollout group that names no budget.
var rollEndScenariosGenBudgetEditTwelve = []string{
	"grouped-twelve-instances-in-place-twenty-five-percent-drain-one-switched-to-surge-at-the-first-new-pod",
	"grouped-twelve-instances-recreate-ten-percent-switched-to-in-place-at-the-last-batch",
	"grouped-twelve-instances-surge-twenty-five-percent-drain-one-switched-to-in-place-at-the-first-drain",
	"twelve-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands",
	"twelve-instances-recreate-twenty-five-percent-drain-one-switched-to-surge-at-the-first-new-pod",
	"twelve-instances-recreate-twenty-five-percent-three-step-canary-switched-to-in-place-while-the-second-step-serves",
	"twelve-instances-surge-ten-percent-drain-one-three-step-canary-switched-to-in-place-while-the-first-step-comes-up",
	"twelve-instances-surge-twenty-five-percent-three-step-canary-switched-to-recreate-while-the-second-step-serves",
	"twelve-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"twelve-recreate-max-unavailable-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready",
	"twelve-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"twelve-recreate-max-unavailable-two-to-one-at-the-first-drain",
	"twelve-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready",
	"twelve-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up",
	"twelve-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves",
	"twelve-surge-max-surge-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready",
	"twelve-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready",
	"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves",
	"twelve-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
}

// The decode side of the 12:8 pair: eight Instances walked as one
// Component, three of the walks under a rollout group that names no budget.
var rollEndScenariosGenBudgetEditEight = []string{
	"eight-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands",
	"eight-instances-recreate-twenty-five-percent-drain-one-switched-to-surge-at-the-first-new-pod",
	"eight-instances-recreate-twenty-five-percent-three-step-canary-switched-to-in-place-while-the-second-step-serves",
	"eight-instances-surge-ten-percent-drain-one-three-step-canary-switched-to-in-place-while-the-first-step-comes-up",
	"eight-instances-surge-twenty-five-percent-three-step-canary-switched-to-recreate-while-the-second-step-serves",
	"eight-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"eight-recreate-max-unavailable-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready",
	"eight-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"eight-recreate-max-unavailable-two-to-one-at-the-first-drain",
	"eight-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready",
	"eight-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up",
	"eight-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves",
	"eight-surge-max-surge-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready",
	"eight-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"eight-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready",
	"eight-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"eight-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves",
	"eight-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
	"grouped-eight-instances-in-place-twenty-five-percent-drain-one-switched-to-surge-at-the-first-new-pod",
	"grouped-eight-instances-recreate-ten-percent-switched-to-in-place-at-the-last-batch",
	"grouped-eight-instances-surge-twenty-five-percent-drain-one-switched-to-in-place-at-the-first-drain",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenBudgetEditSixteen...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenBudgetEditTwentyFour...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenBudgetEditFourGangs...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenBudgetEditTwelve...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenBudgetEditEight...)
}

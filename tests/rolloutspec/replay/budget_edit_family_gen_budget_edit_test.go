// The gen-budget-edit family's rows of the table, written from the walks' facts.

package replay_test

// The walks that move the Component's own budget at a moment of the roll:
// as the push lands, at the first new pod, at the first drain, at the last
// batch, while a canary step comes up or serves, and while the push is held
// on a pod that never reports Ready; also the walks under a rollingUpdate
// group whose fill of a quarter bounds the batches. The paced field, the
// tick the edit lands on, the budget in Instances before and after it, the
// Instances in flight as it lands and once its own pass has run. The
// numbers are the goldens' own.
var budgetEditScenariosGenBudgetEdit = []budgetEdit{
	{"grouped-sixteen-in-place-max-unavailable-two-to-one-at-the-last-batch", "maxUnavailable", 38, 2, 1, 2, 2},
	{"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 1, 6, 1, 6},
	{"grouped-four-gangs-surge-max-surge-twenty-five-percent-to-one-at-the-first-drain", "maxSurge", 6, 1, 1, 1, 1},
	{"four-gangs-in-place-max-unavailable-ten-percent-to-thirty-four-percent-at-the-last-batch", "maxUnavailable", 15, 1, 2, 1, 1},
	{"twenty-four-surge-max-surge-two-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 2, 1, 2, 2},
	{"twelve-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", "maxUnavailable", 3, 3, 1, 3, 3},
	{"eight-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", "maxUnavailable", 3, 2, 1, 2, 2},
	{"grouped-twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-at-the-last-batch", "maxUnavailable", 95, 1, 6, 1, 1},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 2, 6, 2, 6},
	{"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxUnavailable", 50, 1, 6, 0, 0},
	{"twelve-recreate-max-unavailable-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 3, 1, 3, 3},
	{"eight-recreate-max-unavailable-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 2, 1, 2, 2},
	{"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxSurge", 3, 2, 5, 2, 3},
	{"eight-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxSurge", 3, 1, 3, 1, 2},
	{"twelve-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxUnavailable", 10, 3, 1, 0, 0},
	{"eight-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxUnavailable", 10, 2, 1, 0, 0},
	{"four-gangs-surge-max-surge-two-to-one-held-by-a-pod-that-never-reports-ready", "maxSurge", 7, 2, 1, 2, 2},
	{"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 1, 1, 1, 1},
	{"four-gangs-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves", "maxSurge", 12, 1, 2, 0, 0},
	{"grouped-sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", "maxUnavailable", 6, 1, 4, 0, 3},
	{"twelve-recreate-max-unavailable-two-to-one-at-the-first-drain", "maxUnavailable", 4, 2, 1, 2, 2},
	{"eight-recreate-max-unavailable-two-to-one-at-the-first-drain", "maxUnavailable", 4, 2, 1, 2, 2},
	// The raise to 34 percent names 2 gangs, and the group's fill of a quarter
	// caps it at 1. The row holds the cap.
	{"grouped-four-gangs-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 1, 1, 1, 1},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 1, 4, 1, 4},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 2, 1, 2, 2},
	{"sixteen-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 2, 1, 2, 2},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves", "maxUnavailable", 18, 2, 6, 0, 0},
	// The raise to 34 percent names 9 Instances, and the group's fill of a
	// quarter caps it at 6. The row holds the cap.
	{"grouped-twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-last-batch", "maxUnavailable", 38, 3, 6, 3, 3},
	{"twenty-four-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 6, 1, 6, 6},
	{"twenty-four-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 2, 1, 2, 2},
	{"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 3, 9, 3, 9},
	{"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 1, 6, 1, 6},
	{"twenty-four-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 6, 1, 6, 6},
	{"twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 3, 9, 3, 6},
	{"twenty-four-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxSurge", 12, 6, 1, 0, 0},
	{"twenty-four-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", "maxUnavailable", 26, 2, 1, 0, 0},
	{"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves", "maxSurge", 22, 3, 9, 0, 0},
	{"twelve-surge-max-surge-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 1, 3, 1, 3},
	{"eight-surge-max-surge-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 1, 2, 1, 2},
	{"twelve-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 2, 1, 2, 2},
	{"eight-recreate-max-unavailable-two-to-one-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 2, 1, 2, 2},
	{"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 2, 5, 2, 5},
	{"eight-surge-max-surge-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready", "maxSurge", 6, 1, 3, 1, 3},
	{"twelve-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 1, 3, 1, 3},
	{"eight-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 1, 2, 1, 2},
	{"twelve-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 3, 1, 3, 3},
	{"eight-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 2, 1, 2, 2},
	{"twelve-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 2, 1, 2, 2},
	{"eight-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 2, 1, 2, 2},
	{"twelve-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxSurge", 32, 1, 3, 0, 0},
	{"eight-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxSurge", 22, 1, 2, 0, 0},
	{"twelve-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", "maxUnavailable", 18, 2, 1, 0, 0},
	{"eight-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", "maxUnavailable", 10, 2, 1, 0, 0},
	{"twelve-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves", "maxSurge", 22, 2, 5, 0, 0},
	{"eight-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-second-canary-step-serves", "maxSurge", 22, 1, 3, 0, 0},
	{"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 1, 1, 1, 1},
	{"four-gangs-surge-max-surge-twenty-five-percent-to-one-held-by-a-pod-that-never-reports-ready", "maxSurge", 7, 1, 1, 1, 1},
	{"four-gangs-recreate-max-unavailable-ten-percent-to-thirty-four-percent-held-by-a-pod-that-never-reports-ready", "maxUnavailable", 8, 1, 2, 1, 2},
	{"four-gangs-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 1, 1, 0, 1},
	{"four-gangs-recreate-max-unavailable-two-to-one-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 2, 1, 1, 1},
	{"four-gangs-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxSurge", 3, 1, 2, 0, 1},
	{"four-gangs-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxUnavailable", 10, 1, 1, 0, 0},
	{"four-gangs-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxSurge", 12, 1, 1, 0, 0},
	{"four-gangs-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", "maxUnavailable", 10, 2, 1, 0, 0},
}

func init() {
	budgetEditScenarios = append(budgetEditScenarios, budgetEditScenariosGenBudgetEdit...)
}

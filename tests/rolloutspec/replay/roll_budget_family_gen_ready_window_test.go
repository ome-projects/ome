// The gen-ready-window family's rows of the table, written from the walks' facts.

package replay_test

// The family's walks of three single-pod Instances and a healthy change: a
// push under each strategy and budget, an image edit applied in place, a
// scale from three to four. Each row gives the most Instances' worth of
// live pods the golden shows and the fewest Instances serving once the set
// stood. A surge runs one pod over the count and keeps all three serving. A
// drain-first or in-place roll stays at the count with one Instance out at
// a time. The scale-up counts the fourth Instance from the moment it has
// served.
var rollBudgetScenariosGenReadyWindowSinglePodsPlain = []rollBudget{
	{"three-instances-in-place-ninety-second-window-image-edit", 3, 2},
	{"three-instances-recreate-ninety-second-window-plain-push", 3, 2},
	{"three-instances-recreate-ninety-second-window-scaled-up-to-four", 4, 3},
	{"three-instances-recreate-thirty-second-window-plain-push", 3, 2},
	{"three-instances-recreate-thirty-second-window-scaled-up-to-four", 4, 3},
	{"three-instances-surge-ninety-second-window-plain-push", 4, 3},
	{"three-instances-surge-one-down-ninety-second-window-plain-push", 4, 3},
	{"three-instances-surge-one-down-no-window-plain-push", 4, 3},
	{"three-instances-surge-one-down-thirty-second-window-plain-push", 4, 3},
	{"three-instances-surge-thirty-second-window-plain-push", 4, 3},
}

// The family's walks of three single-pod Instances rebuilt in place of the
// old pod, pushed onto a version whose runner exits a few seconds after it
// is up, held after three tries and then fixed. Each row gives the most
// Instances' worth of live pods the golden shows and the fewest Instances
// serving once the set stood. The Instance the three tries rebuild serves
// for a few seconds at a time until the fix, and the other two serve at
// every tick.
var rollBudgetScenariosGenReadyWindowSinglePodsRecreateCrash = []rollBudget{
	{"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 3, 2},
	{"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 3, 2},
	{"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 3, 2},
	{"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 3, 2},
	{"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 3, 2},
	{"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 3, 2},
	{"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 3, 2},
	{"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 3, 2},
}

// The family's walks of three single-pod Instances replaced by a surge,
// pushed onto a version whose runner exits a few seconds after it is up,
// held after three tries and then fixed. Each row gives the most Instances'
// worth of live pods the golden shows and the fewest Instances serving once
// the set stood. The failed replacement stands beside its old pod, which
// serves on, so all three Instances serve at every tick.
var rollBudgetScenariosGenReadyWindowSinglePodsSurgeCrash = []rollBudget{
	{"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 4, 3},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 4, 3},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 4, 3},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 4, 3},
}

// The family's walks of three gangs of a leader and one worker and a
// healthy push under each strategy and budget. Each row gives the most
// Instances' worth of live pods the golden shows and the fewest Instances
// serving once the set stood. A surge runs one gang's worth of pods over
// the count and keeps all three gangs serving. A drain-first roll stays at
// the count with one gang out at a time.
var rollBudgetScenariosGenReadyWindowGangsPlain = []rollBudget{
	{"three-gangs-of-two-recreate-ninety-second-window-plain-push", 3, 2},
	{"three-gangs-of-two-recreate-thirty-second-window-plain-push", 3, 2},
	{"three-gangs-of-two-surge-ninety-second-window-plain-push", 4, 3},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-plain-push", 4, 3},
	{"three-gangs-of-two-surge-one-down-no-window-plain-push", 4, 3},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-plain-push", 4, 3},
	{"three-gangs-of-two-surge-thirty-second-window-plain-push", 4, 3},
}

// The family's walks of three gangs of a leader and one worker rebuilt in
// place of the old gang, pushed onto a version whose runners exit a few
// seconds after they are up, held after three tries and then fixed. Each
// row gives the most Instances' worth of live pods the golden shows and the
// fewest Instances serving once the set stood. The gang the three tries
// rebuild serves for a few seconds at a time until the fix, and the other
// two serve at every tick.
var rollBudgetScenariosGenReadyWindowGangsRecreateCrash = []rollBudget{
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 3, 2},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", 3, 2},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 3, 2},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", 3, 2},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 3, 2},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", 3, 2},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 3, 2},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", 3, 2},
}

// The family's walks of three gangs of a leader and one worker replaced by
// a surge, pushed onto a version whose runners exit a few seconds after
// they are up, held after three tries and then fixed. Each row gives the
// most Instances' worth of live pods the golden shows and the fewest
// Instances serving once the set stood. The failed replacement gang stands
// beside the old gang, which serves on, so all three gangs serve at every
// tick.
var rollBudgetScenariosGenReadyWindowGangsSurgeCrash = []rollBudget{
	{"three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 4, 3},
	{"three-gangs-of-two-surge-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowSinglePodsPlain...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowSinglePodsRecreateCrash...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowSinglePodsSurgeCrash...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowGangsPlain...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowGangsRecreateCrash...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReadyWindowGangsSurgeCrash...)
}

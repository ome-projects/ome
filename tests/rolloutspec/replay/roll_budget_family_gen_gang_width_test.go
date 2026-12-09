// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The wide-gang walks of the Instance lane: gangs of one leader and seven
// or fifteen workers, under a budget of one gang. Each row is the most
// gangs' worth of live pods the golden shows and the fewest gangs serving
// once the set stood. A surge runs one spare gang and keeps every gang
// serving. A drain-first or in-place roll, the rebuild of a gang that lost
// a member and a drain-first roll set back have one gang out. A scale
// keeps the smaller count serving. A walk of one gang reads a minimum of
// 0: with one gang and a budget of one gang the whole set may be out, so
// that row holds the ceiling and no serving minimum.
//
// The test counts a gang as serving through its routed leader. On a walk
// that deletes a worker under restart policy None the leader stays in
// rotation, so the test's count stands one higher while that gang is
// short. Such a row keeps the number of whole gangs, one of two or none
// of one: it does not rest on a count that includes a gang short of a
// member.

// A push that plays to its end, one gang at a time.
var rollBudgetScenariosGenGangWidthPushes = []rollBudget{
	{"two-gangs-of-eight-surge-push-one-gang-at-a-time", 3, 2},
	{"three-gangs-of-eight-surge-push-one-gang-at-a-time", 4, 3},
	{"two-gangs-of-eight-recreate-push-one-gang-at-a-time", 2, 1},
	{"three-gangs-of-eight-recreate-push-one-gang-at-a-time", 3, 2},
	{"two-gangs-of-eight-in-place-push-one-gang-at-a-time", 2, 1},
	{"three-gangs-of-eight-in-place-push-one-gang-at-a-time", 3, 2},
	{"one-gang-of-eight-recreate-push-one-gang-at-a-time", 1, 0},
	{"one-gang-of-eight-in-place-push-one-gang-at-a-time", 1, 0},
	{"two-gangs-of-sixteen-surge-push-one-gang-at-a-time", 3, 2},
	{"three-gangs-of-sixteen-surge-push-one-gang-at-a-time", 4, 3},
	{"two-gangs-of-sixteen-recreate-push-one-gang-at-a-time", 2, 1},
	{"three-gangs-of-sixteen-recreate-push-one-gang-at-a-time", 3, 2},
	{"two-gangs-of-sixteen-in-place-push-one-gang-at-a-time", 2, 1},
	{"three-gangs-of-sixteen-in-place-push-one-gang-at-a-time", 3, 2},
	{"one-gang-of-sixteen-recreate-push-one-gang-at-a-time", 1, 0},
	{"one-gang-of-sixteen-in-place-push-one-gang-at-a-time", 1, 0},
}

// One pod of gang 0 deleted by hand at rest, and gone before a pass lists it.
var rollBudgetScenariosGenGangWidthLosses = []rollBudget{
	{"two-gangs-of-eight-leader-deleted-at-rest-policy-none", 2, 1},
	{"two-gangs-of-eight-leader-deleted-at-rest-policy-recreate", 2, 1},
	{"two-gangs-of-eight-worker-deleted-at-rest-policy-none", 2, 1},
	{"two-gangs-of-eight-worker-deleted-at-rest-policy-recreate", 2, 1},
	{"one-gang-of-eight-leader-deleted-at-rest-policy-none", 1, 0},
	{"one-gang-of-eight-leader-deleted-at-rest-policy-recreate", 1, 0},
	{"one-gang-of-eight-worker-deleted-at-rest-policy-none", 1, 0},
	{"one-gang-of-eight-worker-deleted-at-rest-policy-recreate", 1, 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-policy-none", 2, 1},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-policy-recreate", 2, 1},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-policy-none", 2, 1},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-policy-recreate", 2, 1},
	{"one-gang-of-sixteen-leader-deleted-at-rest-policy-none", 1, 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-policy-recreate", 1, 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-policy-none", 1, 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-policy-recreate", 1, 0},
}

// The same deletions with the pod listed for two passes while it stops,
// and for one pass stopped, before it is gone.
var rollBudgetScenariosGenGangWidthLossesSeenStopped = []rollBudget{
	{"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-none", 2, 1},
	{"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate", 2, 1},
	{"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-none", 2, 1},
	{"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate", 2, 1},
	{"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-none", 1, 0},
	{"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate", 1, 0},
	{"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-none", 1, 0},
	{"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate", 1, 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none", 2, 1},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate", 2, 1},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none", 2, 1},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate", 2, 1},
	{"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none", 1, 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate", 1, 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none", 1, 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate", 1, 0},
}

// A scale each way, and a push set back at its first new pods.
var rollBudgetScenariosGenGangWidthScalesAndSetBacks = []rollBudget{
	{"three-gangs-of-eight-scaled-down-to-two-under-surge", 3, 2},
	{"three-gangs-of-eight-scaled-down-to-two-under-recreate", 3, 2},
	{"two-gangs-of-eight-scaled-up-to-three-under-surge", 3, 2},
	{"two-gangs-of-eight-scaled-up-to-three-under-recreate", 3, 2},
	{"two-gangs-of-eight-surge-push-set-back-at-the-first-new-pod", 3, 2},
	{"two-gangs-of-eight-recreate-push-set-back-at-the-first-new-pod", 2, 1},
	{"one-gang-of-eight-recreate-push-set-back-at-the-first-new-pod", 1, 0},
	{"three-gangs-of-sixteen-scaled-down-to-two-under-surge", 3, 2},
	{"three-gangs-of-sixteen-scaled-down-to-two-under-recreate", 3, 2},
	{"two-gangs-of-sixteen-scaled-up-to-three-under-surge", 3, 2},
	{"two-gangs-of-sixteen-scaled-up-to-three-under-recreate", 3, 2},
	{"two-gangs-of-sixteen-surge-push-set-back-at-the-first-new-pod", 3, 2},
	{"two-gangs-of-sixteen-recreate-push-set-back-at-the-first-new-pod", 2, 1},
	{"one-gang-of-sixteen-recreate-push-set-back-at-the-first-new-pod", 1, 0},
}

// A push with the first new pod of one runner deleted by hand on gang 0:
// the roll refills that one pod and runs to its end. Three gangs stand at
// most; the serving minimum is one gang: the count less the budget of one
// and the fault's slack of one.
var rollBudgetScenariosGenGangWidthRotatingLosses = []rollBudget{
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-recreate", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", 3, 1},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", 3, 1},
}

// A two-step canary on two gangs: the steps build one gang at a time, so
// two gangs stand at most and one serves at least.
var rollBudgetScenariosGenGangWidthCanary = []rollBudget{
	{"gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-completes", 2, 1},
}

func init() {
	for _, rows := range [][]rollBudget{rollBudgetScenariosGenGangWidthRotatingLosses, rollBudgetScenariosGenGangWidthCanary} {
		for _, row := range rows {
			completeGangBudgetWalks[row.name] = true
		}
	}
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthPushes...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthLosses...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthLossesSeenStopped...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthScalesAndSetBacks...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthRotatingLosses...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangWidthCanary...)
}

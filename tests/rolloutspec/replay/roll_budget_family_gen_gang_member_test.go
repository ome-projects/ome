// The gen-gang-member family's rows of the table, written from the walks' facts.

package replay_test

// The lost-member walks: three gangs roll to a new version and one member
// of one gang is deleted by hand, one pass before the push, as it lands,
// as the first new gang appears, or at the roll's first drain. A row's
// ceiling is the most gangs' worth of live pods its golden shows. A row's
// minimum is the fewest gangs that serve with every member on any tick of
// its golden. The test counts a gang as serving through its routed leader,
// so on a walk that deletes a worker its count stands one higher while
// that gang is short. Such a row keeps the number of whole gangs: it does
// not rest on a count that includes a gang short of a member.

// A surging roll with a surge budget of one and a drain budget of zero,
// and a gang that serves nothing for a while: it lost its leader, or the
// restart policy rebuilds it whole. The ceiling is the count plus one.
// Two of three gangs serve at the fewest.
var rollBudgetScenariosGenGangMemberSurge = []rollBudget{
	{"three-gangs-surge-leader-deleted-before-the-push-policy-none", 4, 2},
	{"three-gangs-surge-leader-deleted-before-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-worker-deleted-before-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-leader-deleted-a-pass-later-policy-none", 4, 2},
	{"three-gangs-surge-leader-deleted-a-pass-later-recreate-on-restart", 4, 2},
	{"three-gangs-surge-leader-being-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-surge-leader-being-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-leader-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-surge-leader-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-leader-deleted-at-first-drain-policy-none", 4, 2},
	{"three-gangs-surge-leader-deleted-at-first-drain-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-before-the-push-policy-none", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-before-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-before-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-a-pass-later-policy-none", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-a-pass-later-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-at-first-drain-policy-none", 4, 2},
	{"three-gangs-of-three-surge-leader-deleted-at-first-drain-recreate-on-restart", 4, 2},
}

// The same roll with a worker lost and its gang's leader still routed.
// The test's count never drops under three. Two gangs serve whole at the
// fewest, and the row keeps two.
var rollBudgetScenariosGenGangMemberSurgeWorker = []rollBudget{
	{"three-gangs-surge-worker-deleted-before-the-push-policy-none", 4, 2},
	{"three-gangs-surge-worker-deleted-a-pass-later-policy-none", 4, 2},
	{"three-gangs-surge-worker-deleted-a-pass-later-recreate-on-restart", 4, 2},
	{"three-gangs-surge-worker-being-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-surge-worker-being-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-worker-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-surge-worker-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-surge-worker-deleted-at-first-drain-policy-none", 4, 2},
	{"three-gangs-surge-worker-deleted-at-first-drain-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-before-the-push-policy-none", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-a-pass-later-policy-none", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-a-pass-later-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-with-the-push-policy-none", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-with-the-push-recreate-on-restart", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-at-first-drain-policy-none", 4, 2},
	{"three-gangs-of-three-surge-worker-deleted-at-first-drain-recreate-on-restart", 4, 2},
}

// The same roll with a member of the first new gang deleted before it
// served. The deletion takes no serving pod, so the serving minimum is
// the count: three of three.
var rollBudgetScenariosGenGangMemberNewGang = []rollBudget{
	{"three-gangs-surge-new-leader-deleted-policy-none", 4, 3},
	{"three-gangs-surge-new-leader-deleted-recreate-on-restart", 4, 3},
	{"three-gangs-surge-new-worker-deleted-policy-none", 4, 3},
	{"three-gangs-surge-new-worker-deleted-recreate-on-restart", 4, 3},
	{"three-gangs-of-three-surge-new-leader-deleted-policy-none", 4, 3},
	{"three-gangs-of-three-surge-new-leader-deleted-recreate-on-restart", 4, 3},
	{"three-gangs-of-three-surge-new-worker-deleted-policy-none", 4, 3},
	{"three-gangs-of-three-surge-new-worker-deleted-recreate-on-restart", 4, 3},
}

// A drain-first roll with a drain budget of one and no surge. The ceiling
// is the count. Either the gang that lost its member is the one gang the
// roll has out, or the roll waits until that gang serves again. Two of
// three gangs serve at the fewest.
var rollBudgetScenariosGenGangMemberRecreate = []rollBudget{
	{"three-gangs-recreate-leader-deleted-before-the-push-policy-none", 3, 2},
	{"three-gangs-recreate-leader-deleted-before-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-worker-deleted-before-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-leader-deleted-a-pass-later-policy-none", 3, 2},
	{"three-gangs-recreate-leader-deleted-a-pass-later-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-worker-deleted-a-pass-later-policy-none", 3, 2},
	{"three-gangs-recreate-worker-deleted-a-pass-later-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-leader-deleted-with-the-push-policy-none", 3, 2},
	{"three-gangs-recreate-leader-deleted-with-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-recreate-worker-deleted-with-the-push-policy-none", 3, 2},
	{"three-gangs-recreate-worker-deleted-with-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-before-the-push-policy-none", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-before-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-worker-deleted-before-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-a-pass-later-policy-none", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-a-pass-later-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-worker-deleted-a-pass-later-policy-none", 3, 2},
	{"three-gangs-of-three-recreate-worker-deleted-a-pass-later-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-with-the-push-policy-none", 3, 2},
	{"three-gangs-of-three-recreate-leader-deleted-with-the-push-recreate-on-restart", 3, 2},
	{"three-gangs-of-three-recreate-worker-deleted-with-the-push-policy-none", 3, 2},
	{"three-gangs-of-three-recreate-worker-deleted-with-the-push-recreate-on-restart", 3, 2},
}

// The same roll with the leader of gang 1 deleted while the roll has gang
// 0 out: two gangs serve nothing, and one of three serves.
var rollBudgetScenariosGenGangMemberRecreateTwoOut = []rollBudget{
	{"three-gangs-recreate-leader-deleted-at-first-drain-policy-none", 3, 1},
	{"three-gangs-recreate-leader-deleted-at-first-drain-recreate-on-restart", 3, 1},
	{"three-gangs-of-three-recreate-leader-deleted-at-first-drain-policy-none", 3, 1},
	{"three-gangs-of-three-recreate-leader-deleted-at-first-drain-recreate-on-restart", 3, 1},
}

// The same roll with a worker lost, its gang's leader still routed, and
// another gang out for the roll. The test's count never drops under two.
// One gang serves whole at the fewest, and the row keeps one.
var rollBudgetScenariosGenGangMemberRecreateWorker = []rollBudget{
	{"three-gangs-recreate-worker-deleted-before-the-push-policy-none", 3, 1},
	{"three-gangs-recreate-worker-deleted-at-first-drain-policy-none", 3, 1},
	{"three-gangs-recreate-worker-deleted-at-first-drain-recreate-on-restart", 3, 1},
	{"three-gangs-of-three-recreate-worker-deleted-before-the-push-policy-none", 3, 1},
	{"three-gangs-of-three-recreate-worker-deleted-at-first-drain-policy-none", 3, 1},
	{"three-gangs-of-three-recreate-worker-deleted-at-first-drain-recreate-on-restart", 3, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberSurge...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberSurgeWorker...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberNewGang...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberRecreate...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberRecreateTwoOut...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenGangMemberRecreateWorker...)
}

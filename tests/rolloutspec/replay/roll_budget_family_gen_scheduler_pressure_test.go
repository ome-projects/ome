// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. Each picture is walked four times: the deleted gang leaves at once
// or one pod a second, and the scheduler binds a new gang in one step or
// its leader a second before its workers. Each row gives the most
// Instances' worth of live pods the golden shows and the fewest Instances
// serving once the set stood.
var rollBudgetScenariosGenSchedulerPressure = []rollBudget{
	// The push alone. A surge runs one gang's worth of pods over the count
	// and keeps every gang of the count serving. A drain-first roll stays
	// at the count with one gang out at a time.
	{"three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", 2, 1},
	{"two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", 2, 1},
	{"two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", 2, 1},
	{"two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", 2, 1},
	{"two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", 3, 2},
	// A worker of the first gang forming on the pushed version is deleted
	// by hand, under restart policy None. The gang that loses the worker is
	// still forming and serves nothing yet. Under a surge every gang of the
	// count serves meanwhile, and under a drain-first roll one gang is out,
	// as in a plain push.
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 2, 1},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 2, 1},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 2, 1},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 2, 1},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 2, 1},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 2, 1},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 2, 1},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 2, 1},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 3, 2},
	// The operator sets the image back as the first pods of the pushed
	// version start. Under a surge the replacement gang is given up and
	// every gang of the count serves throughout. Under a drain-first roll
	// gang 0 is out until it is rebuilt on the starting version.
	{"three-gangs-of-four-recreate-set-back-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-set-back-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-four-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-four-recreate-set-back-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"three-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-whole", 3, 2},
	{"three-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"three-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"three-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-whole", 4, 3},
	{"three-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-by-pod", 4, 3},
	{"three-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-whole", 4, 3},
	{"two-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-whole", 3, 2},
	{"two-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-by-pod", 2, 1},
	{"two-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-whole", 2, 1},
	{"two-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", 2, 1},
	{"two-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-whole", 2, 1},
	{"two-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-whole", 3, 2},
	{"two-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-by-pod", 3, 2},
	{"two-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-whole", 3, 2},
	// The operator raises the count by one gang as the first pods of the
	// pushed version start. The ceiling is one gang higher than a push
	// runs: the new gang stands beside the roll. The serving count is held
	// against the gangs the walk started with.
	{"three-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", 4, 2},
	{"three-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-whole", 4, 2},
	{"three-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", 4, 2},
	{"three-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", 4, 2},
	{"three-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", 4, 2},
	{"three-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-whole", 4, 2},
	{"three-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", 4, 2},
	{"three-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", 4, 2},
	{"three-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", 5, 3},
	{"three-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-whole", 5, 3},
	{"three-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", 5, 3},
	{"three-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-whole", 5, 3},
	{"two-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", 3, 1},
	{"two-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-whole", 3, 1},
	{"two-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", 3, 1},
	{"two-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", 3, 1},
	{"two-gangs-of-four-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", 4, 2},
	{"two-gangs-of-four-surge-scaled-up-tight-room-leave-at-once-seated-whole", 4, 2},
	{"two-gangs-of-four-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", 4, 2},
	{"two-gangs-of-four-surge-scaled-up-tight-room-leave-in-turn-seated-whole", 4, 2},
	{"two-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", 3, 1},
	{"two-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-whole", 3, 1},
	{"two-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", 3, 1},
	{"two-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", 3, 1},
	{"two-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", 4, 2},
	{"two-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-whole", 4, 2},
	{"two-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", 4, 2},
	{"two-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-whole", 4, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenSchedulerPressure...)
}

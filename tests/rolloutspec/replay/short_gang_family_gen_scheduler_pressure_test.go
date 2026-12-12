// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. In these a worker of the first gang forming on the pushed version is
// deleted by hand, under restart policy None. The rows are read for what
// the row of the short gang publishes. The index names the gang that loses
// the worker: the replacement gang at the spare index under a surge, gang 0
// under a drain-first roll. In half of the walks the worker is gone at
// once. In the other half it stays listed for two passes while it stops.
// The row never counts every pod of the gang as serving while the gang is
// short.
var shortGangScenariosGenSchedulerPressure = []shortGang{
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 0},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 0},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 0},
	{"three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 0},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3},
	{"three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 3},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 0},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 0},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 0},
	{"three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 0},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 3},
	{"three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 3},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 0},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 0},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 0},
	{"two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 0},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 2},
	{"two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 2},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", 0},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", 0},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", 0},
	{"two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", 0},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", 2},
	{"two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", 2},
}

func init() {
	shortGangScenarios = append(shortGangScenarios, shortGangScenariosGenSchedulerPressure...)
}

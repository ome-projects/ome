package replay_test

var shortGangsGenGangSchedulerPressure = []shortGang{
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-while-forming-leave-at-once-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-while-forming-leave-at-once-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-while-forming-leave-in-turn-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-while-forming-leave-in-turn-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-first-drains-leave-at-once-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-first-drains-leave-at-once-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-first-drains-leave-in-turn-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-first-drains-leave-in-turn-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-forming-leave-at-once-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-forming-leave-at-once-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-forming-leave-in-turn-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-while-forming-leave-in-turn-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-while-first-drains-leave-at-once-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-while-first-drains-leave-at-once-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-while-first-drains-leave-in-turn-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-while-first-drains-leave-in-turn-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-first-drains-leave-at-once-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-first-drains-leave-at-once-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-first-drains-leave-in-turn-seated-by-pod", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-first-drains-leave-in-turn-seated-whole", index: 1},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-forming-leave-at-once-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-forming-leave-at-once-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-forming-leave-in-turn-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-while-forming-leave-in-turn-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-while-forming-leave-at-once-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-while-forming-leave-at-once-seated-whole", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-while-forming-leave-in-turn-seated-by-pod", index: 0},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-while-forming-leave-in-turn-seated-whole", index: 0},
}

func init() {
	shortGangScenarios = append(shortGangScenarios, shortGangsGenGangSchedulerPressure...)
}

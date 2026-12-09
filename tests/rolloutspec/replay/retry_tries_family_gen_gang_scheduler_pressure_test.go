package replay_test

// The push opens one update attempt for each gang it rebuilds.
var retryTryReadingsGenGangSchedulerPressure = []retryTryReading{
	{"gen-gang-scheduler-pressure-2-gangs-of-2-rebuilt-gang-fits-after-drain-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-2-rebuilt-gang-fits-after-drain-seated-whole", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-fits-after-drain-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-fits-after-drain-seated-whole", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-at-once-told-together-seated-whole", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-at-once-told-worker-first-seated-worker-first", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-in-turn-told-together-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-recreate-push-tight-room-leave-at-once-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-recreate-push-tight-room-leave-at-once-seated-whole", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-recreate-push-tight-room-leave-in-turn-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-2-gangs-of-8-recreate-push-tight-room-leave-in-turn-seated-whole", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-at-once-told-together-seated-whole", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-at-once-told-worker-first-seated-worker-first", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-in-turn-told-together-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-in-place-push-tight-room-leave-at-once-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-in-place-push-tight-room-leave-at-once-seated-whole", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-in-place-push-tight-room-leave-in-turn-seated-by-pod", 1},
	{"gen-gang-scheduler-pressure-3-gangs-of-4-in-place-push-tight-room-leave-in-turn-seated-whole", 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenGangSchedulerPressure...)
}

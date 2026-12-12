// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. Each picture is walked four times: the deleted gang leaves at once
// or one pod a second, and the scheduler binds a new gang in one step or
// its leader a second before its workers. The rows are read for their
// tries: how often one index starts toward one version. Each walk declares
// a retry budget of three.
var retryTryReadingsGenSchedulerPressure = []retryTryReading{
	// The push alone. Under RecreatePod each gang starts toward the pushed
	// version once, at its own index. Under SurgeThenDrain one index counts
	// two starts: first for the old gang it held, later for the replacement
	// it holds next.
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", most: 2},
	// A worker of the first gang forming on the pushed version is deleted
	// by hand, under restart policy None. The lost worker is created again
	// inside the try that was open, so the count is that of a plain push.
	{scenario: "three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-worker-lost-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-worker-lost-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-worker-lost-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-worker-lost-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-worker-lost-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-worker-lost-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-worker-lost-tight-room-leave-in-turn-seated-whole", most: 2},
	// The operator sets the image back as the first pods of the pushed
	// version start. The gang that had started toward the pushed version
	// starts once more, toward the starting version. That is one start for
	// each version.
	{scenario: "three-gangs-of-four-recreate-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-surge-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-surge-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-surge-set-back-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-surge-set-back-tight-room-leave-in-turn-seated-whole", most: 1},
	// The operator raises the count by one gang as the first pods of the
	// pushed version start. The new gang is created on the pushed version
	// and opens no update. The gangs of the roll count as in a plain push.
	{scenario: "three-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "three-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "three-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "three-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "three-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-scaled-up-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-four-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-four-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-scaled-up-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-four-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-four-surge-scaled-up-tight-room-leave-in-turn-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-scaled-up-tight-room-leave-at-once-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 1},
	{scenario: "two-gangs-of-two-recreate-scaled-up-tight-room-leave-in-turn-seated-whole", most: 1},
	{scenario: "two-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-scaled-up-tight-room-leave-at-once-seated-whole", most: 2},
	{scenario: "two-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-by-pod", most: 2},
	{scenario: "two-gangs-of-two-surge-scaled-up-tight-room-leave-in-turn-seated-whole", most: 2},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenSchedulerPressure...)
}

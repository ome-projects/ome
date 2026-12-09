// The gen-fault-node-loss family's rows of the table, written from the walks' facts.

package replay_test

// A replacement can start a second time after a refusal. Each row counts
// how often the same set of pods starts toward the same revision.
var retryTryReadingsGenFaultNodeLoss = []retryTryReading{
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-node-drained-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-node-drained-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-four-singles-in-place-restart-none-node-deleted-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-four-singles-in-place-restart-none-node-deleted-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-serving-pod-refused-out-of-cpu-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-first-new-pod", 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-last-instance", 1},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-drained-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-drained-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-deleted-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-deleted-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-serving-pod-refused-unexpected-admission-error-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-drained-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-drained-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-drained-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-drained-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-deleted-under-a-serving-pod-at-first-new-pod", 1},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-deleted-under-a-serving-pod-at-last-instance", 1},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 1},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-serving-pod-refused-node-affinity-as-first-old-pod-leaves", 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenFaultNodeLoss...)
}

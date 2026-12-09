package replay_test

var retryTryReadingsGenNodeFaults = []retryTryReading{
	{"gen-node-faults-twenty-four-recreate-first-bound-pod-lost", 2},
	{"gen-node-faults-twenty-four-recreate-first-loss-before-binding", 1},
	{"gen-node-faults-twenty-four-recreate-first-loss-with-binding", 1},
	{"gen-node-faults-twenty-four-surge-last-both-pods-lost", 2},
	{"gen-node-faults-twenty-four-surge-last-old-pod-lost", 1},
	{"gen-node-faults-twenty-four-surge-last-peers-lost", 2},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenNodeFaults...)
}

// The gen-stale-record family's rows of the table, written from the walks' facts.

package replay_test

// Four single pods under SurgeThenDrain with maxSurge 1 and maxUnavailable
// 0: version 2 is pushed and rolled back at the first new pod. Instance 0
// starts toward version 2 once, and nothing starts toward version 1, which
// every Instance still runs.
var retryTryReadingsGenStaleRecord = []retryTryReading{
	{"four-instances-surge-one-at-a-time-rolled-back-at-the-first-new-pod", 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenStaleRecord...)
}

// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. In these a worker of the first gang forming on the pushed version is
// deleted by hand, under restart policy None. The walks are read for their
// events. The gang the roll is building gets its one missing pod again, so
// no restart of a whole gang is recorded. The walks are the family's
// short-gang rows, so this file holds no list of its own.
func init() {
	for _, row := range shortGangScenariosGenSchedulerPressure {
		crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReading{scenario: row.name, forbids: []string{"RestartTriggered"}})
	}
}

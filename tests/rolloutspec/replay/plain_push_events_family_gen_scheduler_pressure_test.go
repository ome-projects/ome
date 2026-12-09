// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. In these the operator pushes a version and nothing else happens. The
// rows are read for their events. A gang is never patched in place: the
// engine builds a whole gang on the pushed version and records the rebuild
// pair once per gang, with no in-place event.
var plainPushEventReadingsGenSchedulerPressure = []plainPushEventReading{
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-recreate-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-recreate-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-four-surge-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-at-once-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-by-pod", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-two-surge-push-tight-room-leave-in-turn-seated-whole", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
}

func init() {
	plainPushEventReadings = append(plainPushEventReadings, plainPushEventReadingsGenSchedulerPressure...)
}

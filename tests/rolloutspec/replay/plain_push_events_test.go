package replay_test

import "testing"

// plainPushEventReading is what one plain push's golden shows among the
// Kubernetes events the engine records as it moves each Instance to the
// new revision: every owed reason at least once, exactly its count when a
// term names one, and no forbidden reason at all. A term is an event
// reason with an optional :count. A plain-push reading has the node-fault
// reading's shape and is read by the same check.
type plainPushEventReading = nodeFaultEventReading

// A single pod under an in-place strategy is patched where it stands and
// records the in-place pair when the push changes the image alone; a push
// that raises a resource request is rebuilt under InPlaceIfPossible and
// records the rebuild pair. A gang under InPlaceIfPossible is rebuilt
// whole and records the rebuild pair instead, with no in-place event and
// no InPlaceUpdateNotPossible; a drain-first rebuild records the rebuild
// pair; a surge records no in-place event. A gang under InPlaceOnly is
// rebuilt the same way and records the rebuild pair with no in-place
// event. The table takes no side on whether that rebuild owes the operator
// a warning, so those rows do not forbid InPlaceUpdateNotPossible. The
// goldens show each pair once per Instance. No plain push records a group
// event: the Instance lane has no group, and the service lane's rows read
// that claim on its own walks.
// Every term is spelled out on its row in quoted words, never by a name
// that stands for them.
var plainPushEventReadings = []plainPushEventReading{
	// Four single pods pushed by surge.
	{scenario: "four-instances-plain-annotation-push-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-surge-two-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-surge-twenty-five-percent", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	// Four single pods rebuilt drain first.
	{scenario: "four-instances-plain-push-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-recreate-two-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-recreate-half-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	// Four single pods patched in place, under either in-place strategy.
	{scenario: "four-instances-plain-push-in-place-one-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-in-place-two-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-in-place-half-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-in-place-only-one-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-in-place-only-two-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-plain-push-in-place-only-half-at-a-time", owes: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible"}},
	// Two gangs of a leader and a worker.
	{scenario: "two-gangs-plain-annotation-push-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-surge-both-at-once", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-surge-a-quarter-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-recreate-both-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-recreate-half-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-in-place-rebuilds-each-gang", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-in-place-rebuilds-both-gangs-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-in-place-rebuilds-half-the-gangs-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-plain-push-in-place-only-rebuilds-each-gang", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	{scenario: "two-gangs-plain-push-in-place-only-rebuilds-both-gangs-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	{scenario: "two-gangs-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	// Two gangs of a leader and two workers.
	{scenario: "two-gangs-of-three-plain-push-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-surge-both-at-once", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-surge-a-quarter-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-recreate-both-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-recreate-half-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-rebuilds-each-gang", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-rebuilds-both-gangs-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-rebuilds-half-the-gangs-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-only-rebuilds-each-gang", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-only-rebuilds-both-gangs-at-once", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	{scenario: "two-gangs-of-three-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted"}},
	// A push that raises a resource request and changes nothing else, by
	// surge, drain first and under InPlaceIfPossible.
	{scenario: "four-instances-cpu-request-edit-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-cpu-request-edit-under-in-place-rebuilds-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-memory-request-edit-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "four-instances-memory-request-edit-under-in-place-rebuilds-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "six-instances-cpu-request-edit-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "six-instances-memory-request-edit-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-instances-cpu-request-edit-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-instances-memory-request-edit-recreate-one-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-instances-memory-request-edit-surge-one-at-a-time", forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
}

// TestPlainPushWalksRecordTheEventsTheyOwe replays each walk, holds the
// trace to its golden and reads the golden's event lines against the
// reading.
func TestPlainPushWalksRecordTheEventsTheyOwe(t *testing.T) {
	checkWalksRecordTheEventsTheyOwe(t, plainPushEventReadings)
}

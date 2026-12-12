// The gen-inplaceonly family's rows of the table, written from the walks' facts.

package replay_test

// The in-place-only walks of the Instance lane and the events each golden
// records. A single pod under an image push is patched where it stands
// and records the in-place pair once per Instance, with no rebuild, no
// refusal and no repair. An environment edit on a single pod is refused on
// every pass it is held (InPlaceUpdateNotPossible), and the corrective
// push then records the in-place pair once per Instance; a crash that
// lands beside the refused edit draws no repair under either restart
// policy, since a repair yields an Instance that is off the roll's target
// to the roll. A crash at rest is repaired once (RestartTriggered and
// RestartCompleted) with no update event. A gang is rebuilt whole and
// records the rebuild pair once per gang with no in-place event. The table
// takes no side on whether that rebuild owes the operator a warning, so
// those rows do not forbid InPlaceUpdateNotPossible. An edit of a resource
// request reads as an environment edit does, on a single pod and on a gang.
var nodeFaultEventReadingsGenInplaceonly = []nodeFaultEventReading{
	{scenario: "in-place-only-four-instances-image-push-none",
		owes: []string{"InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-env-edit-refused-then-corrected-none",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-request-edit-refused-then-corrected-none",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-image-push-recreate-instance",
		owes: []string{"InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-env-edit-refused-then-corrected-recreate-instance",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-request-edit-refused-then-corrected-recreate-instance",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-crash-at-start-at-rest-none",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-instances-crash-at-start-at-rest-recreate-instance",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-instances-crash-after-load-at-rest-recreate-instance",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-instances-crash-under-refused-env-edit-none",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-instances-crash-under-refused-env-edit-recreate-instance",
		owes: []string{"InPlaceUpdateNotPossible", "InPlaceUpdateStarted:4", "InPlaceUpdateCompleted:4"}, forbids: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-image-push-rebuilds-each-gang-none",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-env-edit-rebuilds-each-gang-none",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-request-edit-rebuilds-each-gang-none",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-image-push-rebuilds-each-gang-recreate-instance",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-env-edit-rebuilds-each-gang-recreate-instance",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-request-edit-rebuilds-each-gang-recreate-instance",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-leader-crash-at-start-at-rest-none",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-gangs-leader-crash-at-start-at-rest-recreate-instance",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-gangs-leader-crash-after-load-at-rest-recreate-instance",
		owes: []string{"RestartTriggered:1", "RestartCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "RecreateUpdateStarted", "InPlaceUpdateNotPossible"}},
	{scenario: "in-place-only-four-gangs-leader-crash-under-env-edit-none",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
	{scenario: "in-place-only-four-gangs-leader-crash-under-env-edit-recreate-instance",
		owes: []string{"RecreateUpdateStarted:4", "RecreateUpdateCompleted:4"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "RestartTriggered", "RestartCompleted"}},
}

func init() {
	nodeFaultEventReadings = append(nodeFaultEventReadings, nodeFaultEventReadingsGenInplaceonly...)
}

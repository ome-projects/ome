// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The wide-gang pushes of the Instance lane, read for their events. A
// gang is never patched in place: under every strategy the engine builds
// a whole gang on the pushed version and records the rebuild pair once
// per gang, with no in-place event.
var plainPushEventReadingsGenGangWidth = []plainPushEventReading{
	{scenario: "two-gangs-of-eight-surge-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-eight-surge-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-eight-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-eight-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-eight-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-eight-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "one-gang-of-eight-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "one-gang-of-eight-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-sixteen-surge-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-sixteen-surge-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-sixteen-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-sixteen-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "two-gangs-of-sixteen-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "three-gangs-of-sixteen-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "one-gang-of-sixteen-recreate-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
	{scenario: "one-gang-of-sixteen-in-place-push-one-gang-at-a-time", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible"}},
}

// The pushes set back at their first new pods, read by the same test for
// the events of the turn back. Each row states how often its golden
// records an event. A surge that is set back records the start of the
// update once and GangSurgeAbandoned once, and no completion: the spare
// gang is given up. A drain-first roll that is set back records the start
// and the completion once each: the turn back happens inside the same
// update, which ends on the starting version. Neither records an in-place
// event.
var plainPushEventReadingsGenGangWidthSetBacks = []plainPushEventReading{
	{scenario: "two-gangs-of-eight-surge-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "GangSurgeAbandoned:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RecreateUpdateCompleted"}},
	{scenario: "two-gangs-of-eight-recreate-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "RecreateUpdateCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "GangSurgeAbandoned"}},
	{scenario: "one-gang-of-eight-recreate-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "RecreateUpdateCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "GangSurgeAbandoned"}},
	{scenario: "two-gangs-of-sixteen-surge-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "GangSurgeAbandoned:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RecreateUpdateCompleted"}},
	{scenario: "two-gangs-of-sixteen-recreate-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "RecreateUpdateCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "GangSurgeAbandoned"}},
	{scenario: "one-gang-of-sixteen-recreate-push-set-back-at-the-first-new-pod", owes: []string{"RecreateUpdateStarted:1", "RecreateUpdateCompleted:1"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "GangSurgeAbandoned"}},
}

// A push with the first new pod of one runner deleted by hand on gang 0.
// The engine rebuilds a whole gang on the pushed version under RecreatePod
// and records the rebuild pair once per gang, with no in-place event. The
// roll refills the one lost pod as the batch's own work: the forming
// gang's row is Updating with its attempt in flight, which the repair
// trigger does not touch, so no RestartTriggered is recorded under
// either restart policy.
var plainPushEventReadingsGenGangWidthRotatingLosses = []plainPushEventReading{
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
	{scenario: "gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-completes", owes: []string{"RecreateUpdateStarted", "RecreateUpdateCompleted"}, forbids: []string{"InPlaceUpdateStarted", "InPlaceUpdateCompleted", "InPlaceUpdateNotPossible", "RestartTriggered"}},
}

func init() {
	plainPushEventReadings = append(plainPushEventReadings, plainPushEventReadingsGenGangWidth...)
	plainPushEventReadings = append(plainPushEventReadings, plainPushEventReadingsGenGangWidthSetBacks...)
	plainPushEventReadings = append(plainPushEventReadings, plainPushEventReadingsGenGangWidthRotatingLosses...)
}

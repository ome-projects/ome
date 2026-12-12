// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The wide-gang walks that push a version, read for their tries: how often
// one index starts toward one version. Each walk declares a retry budget
// of three. Under RecreatePod and InPlaceIfPossible the engine rebuilds
// every gang once at its own index, so each index starts once. Under
// SurgeThenDrain each replacement gang is built at a spare index, and the
// index a drained gang frees is the spare of the next gang. So one index
// opens two update operations toward the pushed version: one for the old
// gang it held, and one for the replacement it holds next. Those are two
// starts of two gangs, counted on one index.
//
// The walks of a scale and of a member deleted at rest have no row. They
// open no update operation, and a pod built again on the version its row
// runs is a repair and no try. The repair-scope rows hold that each pod
// of a repaired gang is created once.
var retryTryReadingsGenGangWidthPushes = []retryTryReading{
	{scenario: "two-gangs-of-eight-surge-push-one-gang-at-a-time", most: 2},
	{scenario: "three-gangs-of-eight-surge-push-one-gang-at-a-time", most: 2},
	{scenario: "two-gangs-of-eight-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "three-gangs-of-eight-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "two-gangs-of-eight-in-place-push-one-gang-at-a-time", most: 1},
	{scenario: "three-gangs-of-eight-in-place-push-one-gang-at-a-time", most: 1},
	{scenario: "one-gang-of-eight-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "one-gang-of-eight-in-place-push-one-gang-at-a-time", most: 1},
	{scenario: "two-gangs-of-sixteen-surge-push-one-gang-at-a-time", most: 2},
	{scenario: "three-gangs-of-sixteen-surge-push-one-gang-at-a-time", most: 2},
	{scenario: "two-gangs-of-sixteen-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "three-gangs-of-sixteen-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "two-gangs-of-sixteen-in-place-push-one-gang-at-a-time", most: 1},
	{scenario: "three-gangs-of-sixteen-in-place-push-one-gang-at-a-time", most: 1},
	{scenario: "one-gang-of-sixteen-recreate-push-one-gang-at-a-time", most: 1},
	{scenario: "one-gang-of-sixteen-in-place-push-one-gang-at-a-time", most: 1},
}

// The pushes set back at their first new pods. The first gang starts once
// toward the pushed version, the operator sets the image back, and nothing
// starts toward the pushed version again.
var retryTryReadingsGenGangWidthSetBacks = []retryTryReading{
	{scenario: "two-gangs-of-eight-surge-push-set-back-at-the-first-new-pod", most: 1},
	{scenario: "two-gangs-of-eight-recreate-push-set-back-at-the-first-new-pod", most: 1},
	{scenario: "one-gang-of-eight-recreate-push-set-back-at-the-first-new-pod", most: 1},
	{scenario: "two-gangs-of-sixteen-surge-push-set-back-at-the-first-new-pod", most: 1},
	{scenario: "two-gangs-of-sixteen-recreate-push-set-back-at-the-first-new-pod", most: 1},
	{scenario: "one-gang-of-sixteen-recreate-push-set-back-at-the-first-new-pod", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenGangWidthPushes...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenGangWidthSetBacks...)
}

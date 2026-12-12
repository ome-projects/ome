// This file holds the gen-competing-gang family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under SurgeThenDrain while a competing gang takes the cluster's spare
// room ahead of the first replacement gang. That gang finds no node until
// the competitor is removed. The rows read these walks for their tries. A
// gang surge counts two for one slot. The slot is first the gang that
// leaves and later the place of the next replacement. The wait for a node
// opens no further try.
var retryTryReadingsGenCompetingGangSurgeFirst = []retryTryReading{
	{scenario: "three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "three-gangs-of-four-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "three-gangs-of-two-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "two-gangs-of-two-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under SurgeThenDrain while a competing gang takes the room the first old
// gang leaves. The second replacement gang finds no node until the
// competitor is removed. The rows read these walks for their tries. A gang
// surge counts two for one slot. The slot is first the gang that leaves and
// later the place of the next replacement. The wait for a node opens no
// further try.
var retryTryReadingsGenCompetingGangSurgeSecond = []retryTryReading{
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-whole", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-worker-placed-first", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-in-part", most: 2},
	{scenario: "two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-whole", most: 2},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the first old gang leaves. The rebuilt gang finds no node until the
// competitor is removed. The rows read these walks for their tries. Each
// gang starts toward version 2 once. The wait for a node is part of that
// one try and opens no second.
var retryTryReadingsGenCompetingGangRebuiltFirst = []retryTryReading{
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the second old gang leaves. The second rebuilt gang finds no node
// until the competitor is removed. The rows read these walks for their
// tries. Each gang starts toward version 2 once. The wait for a node is
// part of that one try and opens no second.
var retryTryReadingsGenCompetingGangRebuiltSecond = []retryTryReading{
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", most: 1},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the first old gang leaves. The competitor stays to the end of the
// walk. The rows read these walks for their tries. Each gang starts toward
// version 2 once. The wait for a node is part of that one try and opens no
// second.
var retryTryReadingsGenCompetingGangKept = []retryTryReading{
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", most: 1},
}

// These walks of gen-competing-gang push under RecreatePod or
// InPlaceIfPossible by pod annotation, while a competing gang takes freed
// room and the refused gang waits for it.
// The rows read these walks for their tries. Each gang starts toward
// version 2 once. The wait for a node is part of that one try and opens
// no second.
var retryTryReadingsGenCompetingGangRebuiltAnnotation = []retryTryReading{
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", most: 1},
	{scenario: "two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangSurgeFirst...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangSurgeSecond...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangRebuiltFirst...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangRebuiltSecond...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangKept...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetingGangRebuiltAnnotation...)
}

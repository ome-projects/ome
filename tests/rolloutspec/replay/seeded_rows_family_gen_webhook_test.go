// The gen-webhook family's seeded rows: the admission outage and its end
// staged on the rows no golden tick shows.

package replay_test

import "strings"

// The single-pod shapes the outage is seeded against: a repair in flight
// under the restart policy that rebuilds a lost Instance, and an in-place
// roll from v1 to v2.
const (
	repairingSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    restartPolicy: RecreateInstanceOnPodRestart
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    updateRetry: {maxAttempts: 2, initialDelay: 5m, maxDelay: 30m, multiplier: 2.0}
`
	inPlacePatchSpec = `  spec:
    replicas: 1
    strategy: InPlaceIfPossible
    maxSurge: "0"
    maxUnavailable: "1"
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  currentRevision: registry.example.com/runtime:v1
`
)

// The outage alone, and the outage opened on one tick and closed on the
// next: the restore needs a standing outage to clear.
const (
	outageTick      = "api.admissionUnavailable: {}"
	patchOutageTick = "api.admissionUnavailable: {verb: patch}"
)

func outageThenRestore(outage string) string {
	return oneTick(outage) + "  - tick: 2\n    events:\n      - api.admissionRestored: {}\n"
}

// webhookSeed is one row seeded for both events: the outage on its own
// tick, and the outage followed by the restore.
type webhookSeed struct {
	state   string
	row     int32
	initial string
	outage  string
}

var webhookSeeds = []webhookSeed{
	// An index with no row under a pause: the paused Create pass starts nothing.
	{state: "Empty", initial: pausedPendingSpec},
	// A Pending row under a pause creates nothing.
	{state: "Pending", initial: pausedPendingSpec + `  rows:
    - {index: 0, phase: Pending, runningRevision: current}
  pods:
    - {index: 0, node: node-0, ready: true, readyAt: 0s}
`},
	// A Failed row with no operation, its revision held.
	{state: "Failed", initial: rollingSpec + heldFailedRow + `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true, readyAt: 0s}
`},
	// A gang's Create attempt ended with its operation kept, under pause.
	{state: "Failed/Create", initial: pausedGangSpec + `  rows:
    - {index: 0, phase: Failed, operation: {type: Create, step: CreatePods}}
  pods:
    - {index: 0, runner: leader, node: node-0, ready: true, readyAt: 0s}
    - {index: 0, runner: worker, node: node-0, ready: true, readyAt: 0s}
`},
	// A gang update held back with its pods serving, and the same held at Failed.
	{state: "Update/Parked", initial: gangRecreateRollingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, incarnation: 2, node: node-0, ready: true, serving: true, readyAt: 0s}
`},
	{state: "Failed/Parked", initial: gangRecreateRollingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0, ready: true, readyAt: 0s}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`},
	// A repair held at Failed on a rebuilt pod that never came up creates nothing until it starts again.
	{state: "Failed/Repair", initial: repairingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: current, operation: {type: Restart, step: Drain}}
  pods:
    - {index: 0, incarnation: 2, node: node-0}
`},
	// A repair whose drained pod is gone issues its rebuild create.
	{state: "Restart/Drain", initial: repairingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Restarting, runningRevision: current, operation: {type: Restart, step: Drain}}
`},
	// A Create attempt whose pod is still to be created.
	{state: "Create/CreatePods", initial: repairingSpec + `  rows:
    - {index: 0, phase: Creating, operation: {type: Create, step: CreatePods}}
`},
	// An in-place roll whose pod patch is still to land: the product's pod
	// webhook intercepts creates alone, so the patch meets the outage only
	// where a cluster registers a webhook on pod updates.
	{state: "Update/InPlace", outage: patchOutageTick, initial: inPlacePatchSpec + `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: InPlace, strategy: InPlaceIfPossible}}
  pods:
    - {index: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
`},
	// A surge at its drain step whose replacement is lost, so the step recreates it.
	{state: "Update/SurgeDrain", initial: rollingSpec + `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain}}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
`},
	// A scale-down's drain at an index the plan no longer covers.
	{state: "Delete/Drain", row: 1, initial: leftoverIndexSpec + `    - {index: 1, phase: Deleting, runningRevision: current, readySince: 0s, operation: {type: Delete, step: Drain}}
  pods:
    - {index: 0, node: node-0, ready: true, serving: true, routed: true}
    - {index: 1, node: node-1, serving: true, routed: true}
`},
	// The gang surge pairs failed at the surge step and at the drain step.
	{state: "Failed/GangSurge", initial: gangRollingSpec + gangFailedSurgePair},
	{state: "Failed/GangSurgeDrain", initial: gangRollingSpec + gangFailedDrainPair},
	{state: "Failed/GangSurgeTarget", row: 1, initial: gangRollingSpec + gangFailedDrainPair},
	// The move whose surge is still to be created, read on the source and on
	// the surge row, and the move whose surge failed.
	{state: "Migrate/CreateSurge", initial: migrationSpec + migrationRows + migrationSourcePod},
	{state: "Migrate/SurgeTarget", row: 1, initial: migrationSpec + migrationRows + migrationSourcePod},
	{state: "Failed/MigrateTarget", row: 1, initial: unplacedMigrationTarget},
}

func init() {
	for _, seed := range webhookSeeds {
		outage := seed.outage
		if outage == "" {
			outage = outageTick
		}
		stem := strings.ReplaceAll(seed.state, "/", "-")
		seededCases = append(seededCases,
			seededCase{name: stem + "-api.admissionUnavailable", cell: "instance/" + seed.state + "/api.admissionUnavailable/before", row: seed.row,
				initial: seed.initial, timeline: oneTick(outage)},
			seededCase{name: stem + "-api.admissionRestored", cell: "instance/" + seed.state + "/api.admissionRestored/before", row: seed.row,
				initial: seed.initial, timeline: outageThenRestore(outage)},
		)
	}
}

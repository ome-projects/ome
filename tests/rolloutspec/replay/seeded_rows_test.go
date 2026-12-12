package replay_test

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A seeded case holds one row of the instance table that no golden tick
// shows: the row's state is seeded the way a controller restarted
// mid-operation finds it, the row's event is staged on the last tick, and
// the pass's answer is read against the table's own outcome for the cell.
// An ignore or defer row leaves the row in its state; a transition row
// lands in the decided state. The case is cited from the row's coverage,
// so a change to the row's outcome re-judges the case.
type seededCase struct {
	name string
	// cell is the before-window grid key the case holds.
	cell string
	// row is the index the cell's state is read on.
	row int32
	// initial is the scenario's initial block, indented under initial:.
	initial string
	// timeline is the scenario's timeline, indented under timeline:. Its
	// last tick stages the cell's event.
	timeline string
}

// The single-pod shapes. Every block sets minReadySeconds and the
// stuck-pod grace so the availability window and the readiness grace
// have a clock to run.
const (
	// A paused Component is the shape a Pending row exists in.
	pausedPendingSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    restartPolicy: None
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
    minReadySeconds: 30
    paused: true
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
`
	// A Ready Instance beside an index the plan no longer covers, whose
	// scale-down waits its interval.
	leftoverIndexSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    scaleDownRequeueInterval: 30s
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
`
	// A single-pod roll from v1 to v2 in flight.
	rollingSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  currentRevision: registry.example.com/runtime:v1
`
	recreateRollingSpec = `  spec:
    replicas: 1
    strategy: RecreatePod
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    updateRetry: {maxAttempts: 3, initialDelay: 1h, maxDelay: 2h, multiplier: 2}
  currentRevision: registry.example.com/runtime:v1
`
	// A gang of one leader and one worker.
	gangSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    containerName: ome-container
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
`
	pausedGangSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    containerName: ome-container
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
    minReadySeconds: 30
    paused: true
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
`
	// A gang surge from v1 to v2 in flight.
	gangRollingSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    containerName: ome-container
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  currentRevision: registry.example.com/runtime:v1
`
	// The same gang surge, its target v2 superseded by v3.
	gangSupersededSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    containerName: ome-container
    image: registry.example.com/runtime:v3
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  currentRevision: registry.example.com/runtime:v1
`
	// A single-pod Instance being moved off its node.
	migrationSpec = `  spec:
    replicas: 1
` + migrationSettings
	migrationSettings = `    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    migrationMode: Auto
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    migrationAudit: {maxInFlight: 1, maxPerWindow: 4, window: 1h}
  migrations:
    - {instance: 0, surgeIndex: 1, fromNode: node-0, reason: NodeDrain}
`
	gangRecreateRollingSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: RecreatePod
    containerName: ome-container
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    updateRetry: {maxAttempts: 3, initialDelay: 1h, maxDelay: 2h, multiplier: 2}
  currentRevision: registry.example.com/runtime:v1
`
	// This policy rebuilds the whole gang after a member disappears.
	// The revision's retry record decides whether the repair can start.
	gangRecreateRestartSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: RecreatePod
    restartPolicy: RecreateInstanceOnPodRestart
    containerName: ome-container
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    updateRetry: {maxAttempts: 3, initialDelay: 1h, maxDelay: 2h, multiplier: 2}
  currentRevision: registry.example.com/runtime:v1
`
)

// heldFailedRow is a Failed row with no operation whose target revision a
// Held block keeps the roll away from.
const heldFailedRow = `  rows:
    - {index: 0, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current}
  retryBlocks:
    - {revision: current, state: Held, attemptsStarted: 1, reason: ImagePullBackOff}
`

// parkedBlock is the Backoff block that paces a parked update attempt.
const parkedBlock = `  retryBlocks:
    - {revision: current, state: Backoff, attemptsStarted: 1, nextRetryAt: 1h30m, reason: ReadinessGateNotSatisfied}
`

// The target has spent all the attempts its retry policy allows.
const heldRetryBlock = `  retryBlocks:
    - {revision: current, state: Held, attemptsStarted: 3, reason: DeadlineExceeded}
`

// The gang surge pairs: a source at index 0 and its replacement gang at
// index 1, live, failed at the surge step, failed at the drain step with
// the replacement short of readiness, and with the replacement retired.
const (
	gangLivePair = `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Creating, targetRevision: current, operation: {type: Update, step: GangSurgeTarget}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true}
    - {index: 1, runner: leader, node: node-1}
    - {index: 1, runner: worker, node: node-1}
`
	gangRetiredPair = `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: registry.example.com/runtime:v2, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain, surgeIndex: 1, targetRevision: registry.example.com/runtime:v2}}
    - {index: 1, phase: Creating, targetRevision: registry.example.com/runtime:v2, operation: {type: Update, step: GangSurgeTargetCleanup, targetRevision: registry.example.com/runtime:v2}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true}
    - {index: 1, runner: leader, previousImage: registry.example.com/runtime:v2, node: node-1}
    - {index: 1, runner: worker, previousImage: registry.example.com/runtime:v2, node: node-1}
`
	gangFailedSurgePair = `  rows:
    - {index: 0, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Failed, targetRevision: current, operation: {type: Update, step: GangSurgeTarget}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, readyAt: 0s}
    - {index: 1, runner: leader, node: node-1}
    - {index: 1, runner: worker, node: node-1}
`
	gangFailedDrainPair = `  rows:
    - {index: 0, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Failed, targetRevision: current, operation: {type: Update, step: GangSurgeTarget}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 1, runner: leader, node: node-1, ready: true, serving: true, routed: true, readyAt: 0s}
    - {index: 1, runner: worker, node: node-1}
`
	gangFailedRetiredPair = `  rows:
    - {index: 0, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Failed, targetRevision: current, operation: {type: Update, step: GangSurgeTargetCleanup}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true}
    - {index: 1, runner: leader, node: node-1}
    - {index: 1, runner: worker, node: node-1}
`
	// The migration pairs: the source at index 0, its surge at index 1,
	// with the surge pod Pending, running, Ready inside its window, missing,
	// and failed on the scheduler grace.
	migrationRows = `  rows:
    - {index: 0, phase: Migrating, runningRevision: current, readySince: 0s, operation: {type: Migrate, step: CreateSurge, surgeIndex: 1, requestUUID: migration-1}}
    - {index: 1, phase: Creating, operation: {type: Migrate, step: CreateSurge, surgeIndex: 0, requestUUID: migration-1}}
`
	migrationFailedTargetRows = `  rows:
    - {index: 0, phase: Migrating, runningRevision: current, readySince: 0s, operation: {type: Migrate, step: CreateSurge, surgeIndex: 1, requestUUID: migration-1}}
    - {index: 1, phase: Failed, operation: {type: Migrate, step: CreateSurge, surgeIndex: 0, requestUUID: migration-1}}
`
	migrationSourcePod = `  pods:
    - {index: 0, node: node-0, ready: true, serving: true, routed: true, readyAt: 0s}
`
	unplacedMigrationTarget = migrationSpec + migrationFailedTargetRows + migrationSourcePod + `    - {index: 1}
`
)

func oneTick(events ...string) string {
	return "  - tick: 1\n    events:\n      - " + strings.Join(events, "\n      - ") + "\n"
}

var seededCases = []seededCase{
	// An index with no row under a pause while the group's start-time
	// answer ends a hold on every start of the side: the answer allocates no
	// row and the paused Create pass starts nothing.
	{
		name: "Empty-gate.allow", cell: "instance/Empty/gate.allow/before",
		initial:  pausedPendingSpec,
		timeline: ticks([]string{startHoldRatio}, []string{startHoldEnds}),
	},
	// A group hold can delay updates while an unused index stays free.
	{
		name: "Empty-gate.deny[Ratio]", cell: "instance/Empty/gate.deny[Ratio]/before",
		initial:  pausedPendingSpec,
		timeline: ticks([]string{startHoldRatio}),
	},
	// A Failed row with no operation: a surge toward v2 whose replacement
	// could not pull its image, the revision held, the source still serving.
	{
		name: "Failed-timer.minReady", cell: "instance/Failed/timer.minReady/before",
		initial: rollingSpec + heldFailedRow + `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Failed-pod.servingOn[target]", cell: "instance/Failed/pod.servingOn[target]/before",
		initial: rollingSpec + heldFailedRow + `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, node: node-1, ready: true}
`,
		timeline: oneTick("pod.servingOn[target]: {pod: {index: 0, ordinal: 1}}"),
	},
	{
		name: "Failed-pod.servingOff[target]", cell: "instance/Failed/pod.servingOff[target]/before",
		initial: rollingSpec + heldFailedRow + `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, node: node-1, ready: true, serving: true}
`,
		timeline: oneTick("pod.servingOff[target]: {pod: {index: 0, ordinal: 1}}"),
	},
	// A Pending row under pause.
	{
		name: "Pending-timer.minReady", cell: "instance/Pending/timer.minReady/before",
		initial: pausedPendingSpec + `  rows:
    - {index: 0, phase: Pending, runningRevision: current}
  pods:
    - {index: 0, node: node-0, ready: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Pending-pod.runningNotReady[source]", cell: "instance/Pending/pod.runningNotReady[source]/before",
		initial: pausedPendingSpec + `  rows:
    - {index: 0, phase: Pending, runningRevision: current}
  pods:
    - {index: 0, node: node-0}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0}, slack: 1s}"),
	},
	// A scale-down's drain at an index the plan no longer covers.
	{
		name: "Delete-Drain-pod.runningNotReady[source]", cell: "instance/Delete/Drain/pod.runningNotReady[source]/before", row: 1,
		initial: leftoverIndexSpec + `    - {index: 1, phase: Deleting, runningRevision: current, readySince: 0s, operation: {type: Delete, step: Drain}}
  pods:
    - {index: 0, node: node-0, ready: true, serving: true, routed: true}
    - {index: 1, node: node-1, serving: true, routed: true}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 1}, slack: 1s}"),
	},
	// A recreate in flight, its rebuilt pod running but never Ready.
	{
		name: "Update-Drain-pod.runningNotReady[source]", cell: "instance/Update/Drain/pod.runningNotReady[source]/before",
		initial: recreateRollingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Drain, strategy: RecreatePod}}
  pods:
    - {index: 0, incarnation: 2, node: node-0}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0}, slack: 1s}"),
	},
	// A surge in flight, the source failing its probes.
	{
		name: "Update-Surge-pod.runningNotReady[source]", cell: "instance/Update/Surge/pod.runningNotReady[source]/before",
		initial: rollingSpec + `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain}}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, ordinal: 0}, slack: 1s}"),
	},
	// A surge at its drain step, the source out of rotation.
	{
		name: "Update-SurgeDrain-pod.runningNotReady[source]", cell: "instance/Update/SurgeDrain/pod.runningNotReady[source]/before",
		initial: rollingSpec + `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain}}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 0, ordinal: 1, node: node-1, ready: true, serving: true, routed: true}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, ordinal: 0}, slack: 1s}"),
	},
	{
		name: "Update-SurgeDrain-pod.runningNotReady[target]", cell: "instance/Update/SurgeDrain/pod.runningNotReady[target]/before",
		initial: rollingSpec + `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain}}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 0, ordinal: 1, node: node-1, ready: true, serving: true, routed: true}
`,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 0, ordinal: 1}, slack: 1s}"),
	},
	// A gang's Create attempt ended with its operation kept, under pause.
	{
		name: "Failed-Create-timer.minReady", cell: "instance/Failed/Create/timer.minReady/before",
		initial: pausedGangSpec + `  rows:
    - {index: 0, phase: Failed, operation: {type: Create, step: CreatePods}}
  pods:
    - {index: 0, runner: leader, node: node-0, ready: true, readyAt: 0s}
    - {index: 0, runner: worker, node: node-0, ready: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Failed-Create-pod.runningNotReady[source]", cell: "instance/Failed/Create/pod.runningNotReady[source]/before",
		initial: pausedGangSpec + `  rows:
    - {index: 0, phase: Failed, operation: {type: Create, step: CreatePods}}
  pods:
    - {index: 0, runner: leader, node: node-0}
    - {index: 0, runner: worker, node: node-0, ready: true}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, runner: leader}, slack: 1s}"),
	},
	{
		name: "Failed-Create-gate.allow", cell: "instance/Failed/Create/gate.allow/before",
		initial: pausedGangSpec + `  rows:
    - {index: 0, phase: Failed, operation: {type: Create, step: CreatePods}}
  pods:
    - {index: 0, runner: leader, node: node-0, ready: true}
    - {index: 0, runner: worker, node: node-0, ready: true}
`,
		timeline: `  - tick: 1
    events:
      - gate.deny[Pairing]: {pod: {index: 0, runner: leader}, message: the other side has no partner on the new protocol}
  - tick: 2
    events:
      - gate.allow: {pod: {index: 0, runner: leader}}
`,
	},
	// A gang update held with its pods serving, and the same held with them down.
	{
		name: "Update-Parked-timer.minReady", cell: "instance/Update/Parked/timer.minReady/before",
		initial: gangRecreateRollingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, incarnation: 2, node: node-0, ready: true, serving: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Failed-Parked-timer.minReady", cell: "instance/Failed/Parked/timer.minReady/before",
		initial: gangRecreateRollingSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0, ready: true, readyAt: 0s}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	// The gang has never served. When it loses its worker, the repair
	// must wait for permission to run the target version.
	{
		name: "Failed-Parked-pod.deleted[source]-held-denies-the-rebuild", cell: "instance/Failed/Parked/pod.deleted[source]/before",
		initial: gangRecreateRestartSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: Held}}
` + heldRetryBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: oneTick("pod.deleted[source]: {pod: {index: 0, runner: worker}}"),
	},
	// The same loss while the target waits in backoff: the rebuild
	// waits for the record, so the pass writes nothing either.
	{
		name: "Failed-Parked-pod.deleted[source]-backoff-denies-the-rebuild", cell: "instance/Failed/Parked/pod.deleted[source]/before",
		initial: gangRecreateRestartSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: oneTick("pod.deleted[source]: {pod: {index: 0, runner: worker}}"),
	},
}

var seededPairCases = []seededCase{
	// The live gang surge: the source's readiness is not read on the replacement's row.
	{
		name: "Update-GangSurgeTarget-pod.runningNotReady[source]", cell: "instance/Update/GangSurgeTarget/pod.runningNotReady[source]/before", row: 1,
		initial:  gangRollingSpec + gangLivePair,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, runner: leader}, slack: 1s}"),
	},
	// The retired replacement under a live source.
	{
		name: "Update-GangSurgeTargetCleanup-pod.runningNotReady[target]", cell: "instance/Update/GangSurgeTargetCleanup/pod.runningNotReady[target]/before", row: 1,
		initial:  gangSupersededSpec + gangRetiredPair,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: leader}, slack: 1s}"),
	},
	{
		name: "Update-GangSurgeTargetCleanup-pod.terminating[target]", cell: "instance/Update/GangSurgeTargetCleanup/pod.terminating[target]/before", row: 1,
		initial:  gangSupersededSpec + gangRetiredPair,
		timeline: oneTick("pod.terminating[target]: {pod: {index: 1, runner: leader}}"),
	},
	// The pair failed at the surge step: the source's row while the replacement is retired.
	{
		name: "Failed-GangSurge-pod.runningNotReady[source]", cell: "instance/Failed/GangSurge/pod.runningNotReady[source]/before",
		initial:  gangRollingSpec + gangFailedSurgePair,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, runner: worker}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurge-pod.runningNotReady[target]", cell: "instance/Failed/GangSurge/pod.runningNotReady[target]/before",
		initial:  gangRollingSpec + gangFailedSurgePair,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: leader}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurge-timer.minReady", cell: "instance/Failed/GangSurge/timer.minReady/before",
		initial:  gangRollingSpec + gangFailedSurgePair,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	// The pair failed at the drain step, the continuation waiting on a replacement short of readiness.
	{
		name: "Failed-GangSurgeDrain-pod.terminating[source]", cell: "instance/Failed/GangSurgeDrain/pod.terminating[source]/before",
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("pod.terminating[source]: {pod: {index: 0, runner: worker}}"),
	},
	{
		name: "Failed-GangSurgeDrain-pod.runningNotReady[source]", cell: "instance/Failed/GangSurgeDrain/pod.runningNotReady[source]/before",
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, runner: worker}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeDrain-pod.runningNotReady[target]", cell: "instance/Failed/GangSurgeDrain/pod.runningNotReady[target]/before",
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: worker}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeDrain-gate.allow", cell: "instance/Failed/GangSurgeDrain/gate.allow/before",
		initial: gangRollingSpec + gangFailedDrainPair,
		timeline: `  - tick: 1
    events:
      - gate.deny[Pairing]: {pod: {index: 0, runner: leader}, message: the other side has no partner on the new protocol}
  - tick: 2
    events:
      - gate.allow: {pod: {index: 0, runner: leader}}
`,
	},
	{
		name: "Failed-GangSurgeDrain-timer.minReady", cell: "instance/Failed/GangSurgeDrain/timer.minReady/before",
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeTarget-pod.runningNotReady[source]", cell: "instance/Failed/GangSurgeTarget/pod.runningNotReady[source]/before", row: 1,
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0, runner: worker}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeTarget-pod.runningNotReady[target]", cell: "instance/Failed/GangSurgeTarget/pod.runningNotReady[target]/before", row: 1,
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: worker}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeTarget-timer.minReady", cell: "instance/Failed/GangSurgeTarget/timer.minReady/before", row: 1,
		initial:  gangRollingSpec + gangFailedDrainPair,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	// The failed pair's replacement being retired.
	{
		name: "Failed-GangSurgeTargetCleanup-pod.runningNotReady[target]", cell: "instance/Failed/GangSurgeTargetCleanup/pod.runningNotReady[target]/before", row: 1,
		initial:  gangRollingSpec + gangFailedRetiredPair,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: leader}, slack: 1s}"),
	},
	{
		name: "Failed-GangSurgeTargetCleanup-spec.migrateRequest", cell: "instance/Failed/GangSurgeTargetCleanup/spec.migrateRequest/before", row: 1,
		initial:  gangRollingSpec + gangFailedRetiredPair,
		timeline: oneTick("spec.migrateRequest: {instance: 0, fromNode: node-0, reason: NodeDrain}"),
	},
	{
		name: "Failed-GangSurgeTargetCleanup-api.throttled[TooManyRequests]", cell: "instance/Failed/GangSurgeTargetCleanup/api.throttled[TooManyRequests]/before", row: 1,
		initial:  gangRollingSpec + gangFailedRetiredPair,
		timeline: oneTick("api.throttled[TooManyRequests]: {verb: delete, resource: pods, retryAfter: 1s}"),
	},
	// The move of a single-pod Instance: the source and its surge.
	{
		name: "Migrate-CreateSurge-pod.runningNotReady[source]", cell: "instance/Migrate/CreateSurge/pod.runningNotReady[source]/before",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0}, slack: 1s}"),
	},
	{
		name: "Migrate-SurgeTarget-pod.runningNotReady[source]", cell: "instance/Migrate/SurgeTarget/pod.runningNotReady[source]/before", row: 1,
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick("pod.runningNotReady[source]: {pod: {index: 0}, slack: 1s}"),
	},
	{
		name: "Migrate-CreateSurge-pod.runningNotReady[target]", cell: "instance/Migrate/CreateSurge/pod.runningNotReady[target]/before",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1}, slack: 1s}"),
	},
	{
		name: "Migrate-SurgeTarget-pod.runningNotReady[target]", cell: "instance/Migrate/SurgeTarget/pod.runningNotReady[target]/before", row: 1,
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1}, slack: 1s}"),
	},
	{
		name: "Migrate-CreateSurge-timer.minReady", cell: "instance/Migrate/CreateSurge/timer.minReady/before",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1, ready: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Migrate-SurgeTarget-timer.minReady", cell: "instance/Migrate/SurgeTarget/timer.minReady/before", row: 1,
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1, ready: true, readyAt: 0s}
`,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Migrate-SurgeTarget-api.alreadyExists", cell: "instance/Migrate/SurgeTarget/api.alreadyExists/before", row: 1,
		initial:  migrationSpec + migrationRows + migrationSourcePod,
		timeline: oneTick("api.alreadyExists: {verb: create, resource: pods}"),
	},
	// The placement grace period expired and the replacement still needs a node.
	{
		name: "Failed-MigrateTarget-timer.minReady", cell: "instance/Failed/MigrateTarget/timer.minReady/before", row: 1,
		initial:  unplacedMigrationTarget,
		timeline: oneTick("timer.minReady: {slack: 1s}"),
	},
	{
		name: "Failed-MigrateTarget-pod.runningNotReady[target]", cell: "instance/Failed/MigrateTarget/pod.runningNotReady[target]/before", row: 1,
		initial: `  spec:
    replicas: 1
    workers: 1
` + migrationSettings + migrationFailedTargetRows + `  pods:
    - {index: 0, runner: leader, node: node-0, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, node: node-0, ready: true, serving: true}
    - {index: 1, runner: leader, node: node-1}
    - {index: 1, runner: worker}
`,
		timeline: oneTick("pod.runningNotReady[target]: {pod: {index: 1, runner: leader}, slack: 1s}"),
	},
	{
		name: "Failed-MigrateTarget-spec.migrateRequest", cell: "instance/Failed/MigrateTarget/spec.migrateRequest/before", row: 1,
		initial:  unplacedMigrationTarget,
		timeline: oneTick("spec.migrateRequest: {instance: 0, fromNode: node-0, reason: NodeDrain}"),
	},
}

// cellCoordinates splits a before-window grid key into its state and its
// event key: instance/Failed/Create/timer.minReady/before reads as the
// state Failed/Create and the event timer.minReady.
func cellCoordinates(t *testing.T, cell string) (state, event string) {
	t.Helper()
	rest, ok := strings.CutPrefix(cell, machineName+"/")
	if !ok {
		t.Fatalf("cell %s does not name the %s machine", cell, machineName)
	}
	rest, ok = strings.CutSuffix(rest, "/"+rolloutspec.WindowBefore)
	if !ok {
		t.Fatalf("cell %s is not a before-window key", cell)
	}
	i := strings.LastIndex(rest, "/")
	if i < 0 {
		t.Fatalf("cell %s names no event", cell)
	}
	return rest[:i], rest[i+1:]
}

// rowStateIn reads the state of one row of a tick's view; a row the view
// does not carry is Empty.
func rowStateIn(ts tableStates, view replay.TickView, idx int32) string {
	for i := range view.Rows {
		if view.Rows[i].Index == idx {
			return ts.of(&view.Rows[i])
		}
	}
	return string(types.StateEmpty)
}

// TestSeededRowsAnswerTheirEvents seeds each case's state, stages the
// cell's event and holds the row to the table's outcome for the cell.
func TestSeededRowsAnswerTheirEvents(t *testing.T) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	grid, err := machine.Expand()
	if err != nil {
		t.Fatalf("expand %s machine: %v", machineName, err)
	}
	cells := make(map[string]*rolloutspec.Cell, len(grid.Cells))
	for _, gc := range grid.Cells {
		cells[machineName+"/"+gc.Key()] = gc.Cell
	}
	ts := newTableStates(machine)
	vocab := vocabularyOf(t)
	seen := map[string]bool{}
	for _, tc := range append(append([]seededCase{}, seededCases...), seededPairCases...) {
		if seen[tc.name] {
			t.Fatalf("case %s is listed twice", tc.name)
		}
		seen[tc.name] = true
		t.Run(tc.name, func(t *testing.T) {
			cell, ok := cells[tc.cell]
			if !ok {
				t.Fatalf("cell %s is not in the grid", tc.cell)
			}
			state, event := cellCoordinates(t, tc.cell)
			text := "scenario: " + tc.name + "\ncells:\n  - " + tc.cell + "\ninitial:\n" + tc.initial + "timeline:\n" + tc.timeline
			scenario, err := replay.Parse([]byte(text), vocab)
			if err != nil {
				t.Fatalf("parse: %v\n%s", err, text)
			}
			last := scenario.Timeline[len(scenario.Timeline)-1]
			staged := false
			for _, ev := range last.Events {
				staged = staged || ev.Key() == event
			}
			if !staged {
				t.Fatalf("the last tick does not stage %s", event)
			}
			views := map[int]replay.TickView{}
			trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: func(v replay.TickView) { views[v.Tick] = v }})
			if err != nil {
				t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
			}
			before := string(types.StateEmpty)
			if last.Tick == 1 {
				for _, spec := range scenario.Initial.Rows {
					if spec.Index == tc.row {
						before = ts.seeded(spec)
					}
				}
			} else {
				before = rowStateIn(ts, views[last.Tick-1], tc.row)
			}
			if before != state {
				t.Fatalf("row %d is in %s when %s lands, not %s\n%s", tc.row, before, event, state, trace)
			}
			after := rowStateIn(ts, views[last.Tick], tc.row)
			switch cell.Outcome {
			case rolloutspec.OutcomeIgnore, rolloutspec.OutcomeDefer:
				if after != state {
					t.Fatalf("the table says %s; the pass moved row %d from %s to %s\n%s", cell.Outcome, tc.row, state, after, trace)
				}
			case rolloutspec.OutcomeTransition:
				landed := after == cell.To || (cell.To == string(types.StateFailed) && ts.failedShape(after))
				if !landed {
					t.Fatalf("the table says transition to %s; the pass left row %d in %s\n%s", cell.To, tc.row, after, trace)
				}
			default:
				t.Fatalf("outcome %s of %s is not one this test reads", cell.Outcome, tc.cell)
			}
		})
	}
}

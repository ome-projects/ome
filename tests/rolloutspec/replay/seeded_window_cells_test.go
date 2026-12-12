package replay_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A windowed case holds a cell of the instance table that no golden tick
// shows in its window: the cell's arrow is walked by the row, in the last
// tick for a boundary cell and in the tick before it for an after cell,
// the cell's event is staged in the last tick, and the row is read against
// the table's outcome. A transition row lands in its state. An ignore or
// defer row stays where the arrow left it, unless the case names where the
// row lands: in these windows the table's ignore often says the event is
// not this arrow's business and the state the row is in decides, so the
// case holds that answer and anchors it to the table by an arrow chain of
// at most two steps from the cell's state or the arrow's end into the
// landed state. A before cell with a landed state is read the same way.
//
// A self arrow writes no row, so a case keyed on one holds the row to its
// state across the arrow tick and cannot show the arrow itself, unless the
// case names where another write of the same tick left the row; the floor
// file's self-arrow count keeps those rows apart.
type windowedCase struct {
	name string
	// cell is the grid key the case holds: instance/<state>/<event>/<window>[@<arrow>].
	cell string
	// row is the index the cell's state is read on.
	row int32
	// lands names the state an ignore or defer row is in after the event's
	// tick when the landed state's own rows decide; empty holds the row
	// where the arrow put it.
	lands string
	// initial is the scenario's initial block, indented under initial:.
	initial string
	// timeline is the scenario's timeline, indented under timeline:. Its
	// last tick stages the cell's event; for an after cell the tick before
	// walks the arrow, for a boundary cell the last tick does.
	timeline string
}

// windowCoordinates splits a grid key into its state, its event key, its
// window and the arrow it is keyed on, which is empty for a before cell.
func windowCoordinates(t *testing.T, cell string) (state, event, window, arrow string) {
	t.Helper()
	rest, ok := strings.CutPrefix(cell, machineName+"/")
	if !ok {
		t.Fatalf("cell %s does not name the %s machine", cell, machineName)
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 3 {
		t.Fatalf("cell %s does not read as state/event/window", cell)
	}
	window = parts[len(parts)-1]
	if i := strings.Index(window, "@"); i >= 0 {
		window, arrow = window[:i], window[i+1:]
	}
	event = parts[len(parts)-2]
	state = strings.Join(parts[:len(parts)-2], "/")
	return state, event, window, arrow
}

// landedOnArrow reports whether a row's state after the arrow tick is the
// arrow's end: the state itself, any Failed shape for Failed, and for
// Delete/Drain also a row with no operation beyond the desired set, which
// is how the arrows gate reads the write that leaves an index to the reap.
func landedOnArrow(ts tableStates, view replay.TickView, idx int32, landed, to string) bool {
	switch {
	case landed == to:
		return true
	case to == string(types.StateFailed) && ts.failedShape(landed):
		return true
	case to == string(types.StateDeleteDrain):
		for i := range view.Rows {
			r := &view.Rows[i]
			if r.Index == idx {
				return r.Operation == nil && (idx >= view.Spec.Replicas || view.Spec.Teardown)
			}
		}
	}
	return false
}

// connected reports whether the table joins one of the origins to the
// landed state by at most two arrows, any event, reading Failed as any
// Failed shape.
func connected(machine *rolloutspec.Machine, ts tableStates, origins []string, landed string) bool {
	reaches := func(to string) bool {
		return to == landed || (to == string(types.StateFailed) && ts.failedShape(landed))
	}
	next := map[string][]string{}
	for _, tr := range machine.Transitions {
		next[tr.From] = append(next[tr.From], tr.To)
	}
	for _, from := range origins {
		for _, to := range next[from] {
			if reaches(to) {
				return true
			}
			for _, further := range next[to] {
				if reaches(further) {
					return true
				}
			}
		}
	}
	return false
}

// TestSeededRowsAnswerTheirEventsAcrossAWindow walks each case's arrow,
// stages the cell's event and holds the row to the table's outcome for
// the cell.
func TestSeededRowsAnswerTheirEventsAcrossAWindow(t *testing.T) {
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
	arrows := make(map[string]rolloutspec.Transition, len(machine.Transitions))
	for _, tr := range machine.Transitions {
		arrows[tr.ID] = tr
	}
	ts := newTableStates(machine)
	vocab := vocabularyOf(t)
	seen := map[string]bool{}
	for _, tc := range windowedCases {
		if seen[tc.name] {
			t.Fatalf("case %s is listed twice", tc.name)
		}
		seen[tc.name] = true
		t.Run(tc.name, func(t *testing.T) {
			cell, ok := cells[tc.cell]
			if !ok {
				t.Fatalf("cell %s is not in the grid", tc.cell)
			}
			state, event, window, arrowID := windowCoordinates(t, tc.cell)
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
			// stateAt reads the row's state after a tick; tick 0 is the seed.
			stateAt := func(tick int) string {
				if tick == 0 {
					for _, spec := range scenario.Initial.Rows {
						if spec.Index == tc.row {
							return ts.seeded(spec)
						}
					}
					return string(types.StateEmpty)
				}
				return rowStateIn(ts, views[tick], tc.row)
			}
			arrowEnd := state
			origins := []string{state}
			if arrowID != "" {
				tr, ok := arrows[arrowID]
				if !ok || tr.From != state {
					t.Fatalf("cell %s is keyed on %s, which does not leave %s", tc.cell, arrowID, state)
				}
				arrowTick := last.Tick
				if window == rolloutspec.WindowAfter {
					arrowTick = last.Tick - 1
				}
				if before := stateAt(arrowTick - 1); before != state {
					t.Fatalf("row %d is in %s when the arrow tick %d starts, not %s\n%s", tc.row, before, arrowTick, state, trace)
				}
				landed := stateAt(arrowTick)
				switch {
				case tr.From == tr.To:
					if landed != state && (tc.lands == "" || landed != tc.lands) {
						t.Fatalf("%s is a self arrow; the pass moved row %d from %s to %s in tick %d\n%s", arrowID, tc.row, state, landed, arrowTick, trace)
					}
				case window == rolloutspec.WindowBoundary && tc.lands != "":
					// The event and the arrow's trigger land together and the
					// case names where the row ends; the arrow is not held.
				case !landedOnArrow(ts, views[arrowTick], tc.row, landed, tr.To):
					t.Fatalf("row %d did not walk %s in tick %d: it is in %s, not %s\n%s", tc.row, arrowID, arrowTick, landed, tr.To, trace)
				}
				arrowEnd = landed
				origins = append(origins, tr.To, landed)
			} else if before := stateAt(last.Tick - 1); before != state {
				t.Fatalf("row %d is in %s when %s lands, not %s\n%s", tc.row, before, event, state, trace)
			}
			after := stateAt(last.Tick)
			switch cell.Outcome {
			case rolloutspec.OutcomeTransition:
				if !(after == cell.To || (cell.To == string(types.StateFailed) && ts.failedShape(after))) {
					t.Fatalf("the table says transition to %s; the pass left row %d in %s\n%s", cell.To, tc.row, after, trace)
				}
			case rolloutspec.OutcomeIgnore, rolloutspec.OutcomeDefer:
				if tc.lands == "" {
					if after != arrowEnd {
						t.Fatalf("the table says %s; the pass moved row %d from %s to %s\n%s", cell.Outcome, tc.row, arrowEnd, after, trace)
					}
					return
				}
				if after != tc.lands {
					t.Fatalf("the case says the %s row lands in %s; the pass left row %d in %s\n%s", cell.Outcome, tc.lands, tc.row, after, trace)
				}
				if !connected(machine, ts, origins, tc.lands) {
					t.Fatalf("the table joins none of %v to %s within two arrows", origins, tc.lands)
				}
			default:
				t.Fatalf("outcome %s of %s is not one this test reads", cell.Outcome, tc.cell)
			}
		})
	}
}

// The shapes the windowed cases start from. Each is a controller restarted
// into the row's state, as the seeded cases' shapes are.
const (
	// A gang retired by a scale-down, its members deleted and the leader's
	// kubelet gone, beside a serving gang.
	retiredGangSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    migrationMode: Auto
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    scaleDownRequeueInterval: 30s
    teardownDeadline: 10m
    forceDelete: {overdueSlack: 1m, nodeUnreachableThreshold: 5m}
    migrationAudit: {maxInFlight: 1, maxPerWindow: 4, window: 1h}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
    - {index: 1, phase: Deleting, runningRevision: current, readySince: 0s, operation: {type: Delete, step: Drain}}
  pods:
    - {index: 0, runner: leader, ready: true, serving: true, routed: true, node: node-0}
    - {index: 0, runner: worker, ready: true, serving: true, node: node-1}
    - {index: 1, runner: leader, node: node-2, terminating: true}
    - {index: 1, runner: worker, node: node-3, terminating: true}
`
	// A single-pod Instance under InPlaceOnly, whose environment the
	// next edit rewrites.
	inPlaceOnlyReadySpec = `  spec:
    replicas: 1
    strategy: InPlaceOnly
    restartPolicy: RecreateInstanceOnPodRestart
    image: registry.example.com/runtime:v1
    env: {LOG_LEVEL: info}
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
`
	// A single-pod Instance Ready on v2 under InPlaceIfPossible, with v1
	// stored as the revision it rolled from.
	inPlaceReadyOnSecondSpec = `  spec:
    replicas: 1
    strategy: InPlaceIfPossible
    restartPolicy: RecreateInstanceOnPodRestart
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
`
	// A gang mid-repair: both members rebuilt at the next incarnation and
	// not yet Ready.
	gangRebuildingSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    restartPolicy: RecreateInstanceOnPodRestart
    containerName: ome-container
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    updateRetry: {maxAttempts: 3, initialDelay: 2m, maxDelay: 10m, multiplier: 2}
  rows:
    - {index: 0, incarnation: 2, phase: Restarting, runningRevision: current, readySince: 0s, operation: {type: Restart, step: Drain}}
  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`
	// A single-pod Instance mid-repair, its rebuilt pod bound.
	rebuildingSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    restartPolicy: RecreateInstanceOnPodRestart
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  rows:
    - {index: 0, incarnation: 2, phase: Restarting, runningRevision: current, readySince: 0s, operation: {type: Restart, step: Drain}}
  pods:
    - {index: 0, incarnation: 2, node: node-1}
`
	// The gang surge pair failed at the drain step with the replacement
	// whole and serving and the source drained.
	gangFailedDrainWholePair = `  rows:
    - {index: 0, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Failed, targetRevision: current, operation: {type: Update, step: GangSurgeTarget}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 1, runner: leader, node: node-1, ready: true, serving: true, routed: true, readyAt: 0s}
    - {index: 1, runner: worker, node: node-1, ready: true, serving: true, readyAt: 0s}
`
	// A Component with one planned index and no row, and the same with a
	// Pending row the recovery create answers for.
	// A single-pod Instance serving on version 1 with room for the plan to grow.
	readyOneSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
`
	// An index with no row whose revision sits in Backoff, the block due in
	// two minutes.
	backoffEmptySpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    updateRetry: {maxAttempts: 3, initialDelay: 2m, maxDelay: 10m, multiplier: 2}
  retryBlocks:
    - {revision: current, state: Backoff, attemptsStarted: 1, nextRetryAt: 2m, reason: ImagePullBackOff}
`
	// A single-pod Instance serving on version 1 that the operator may move
	// off its node.
	migrateReadySpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    migrationMode: Auto
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    migrationAudit: {maxInFlight: 1, maxPerWindow: 4, window: 1h}
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
`
	emptyIndexSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
`
	pendingRecoverySpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    restartPolicy: None
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
  rows:
    - {index: 0, phase: Pending, runningRevision: current}
`
	// A single-pod in-place roll from v1 to v2, the pod out of rotation and
	// the patch pending.
	inPlaceRollingSpec = `  spec:
    replicas: 1
    strategy: InPlaceIfPossible
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    forceDelete: {overdueSlack: 1m, nodeUnreachableThreshold: 5m}
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: InPlace, strategy: InPlaceIfPossible}}
`
	inPlacePodLive = `  pods:
    - {index: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
`
	inPlacePodLeaving = `  pods:
    - {index: 0, previousImage: registry.example.com/runtime:v1, node: node-0, terminating: true}
`
	// A single-pod Instance Ready on v1 under InPlaceIfPossible, which the
	// walks below roll to v2.
	inPlaceReadySpec = `  spec:
    replicas: 1
    strategy: InPlaceIfPossible
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
`
	// A single-pod recreate from v1 to v2 at its drain step, the old pod
	// still published, or deleted and left behind by its kubelet.
	drainRollingSpec = `  spec:
    replicas: 1
    strategy: RecreatePod
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    forceDelete: {overdueSlack: 1m, nodeUnreachableThreshold: 5m}
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Drain, strategy: RecreatePod}}
`
	drainPodPublished = `  pods:
    - {index: 0, incarnation: 1, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
`
	drainPodLeaving = `  pods:
    - {index: 0, incarnation: 1, previousImage: registry.example.com/runtime:v1, node: node-0, terminating: true}
`
	// The same recreate past its drain step: the old pod gone and the
	// rebuilt pod standing with no placement yet, or bound, serving and
	// routed one pass short of its promote.
	drainRebuiltPodUnplaced = `  pods:
    - {index: 0, incarnation: 2}
`
	drainRebuiltPodServing = `  pods:
    - {index: 0, incarnation: 2, node: node-1, ready: true, serving: true, routed: true}
`
	// The same recreate under an owner with a teardown deadline configured.
	drainRollingSpecWithTeardownDeadline = `  spec:
    replicas: 1
    strategy: RecreatePod
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    teardownDeadline: 10m
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Drain, strategy: RecreatePod}}
`
	// Two single-pod Instances rolling from v1 to v2 under a recreate, both
	// past their drain step with their rebuilt pods standing with no
	// placement; the plan keeps a rebuild that is coming up ahead of a
	// serving row, so a count of one takes the higher index.
	drainPairBothUnplaced = `  spec:
    replicas: 2
    strategy: RecreatePod
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    scaleDownRequeueInterval: 30s
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Drain, strategy: RecreatePod}}
    - {index: 1, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Drain, strategy: RecreatePod}}
  pods:
    - {index: 0, incarnation: 2}
    - {index: 1, incarnation: 2}
`
	// A gang recreate from v1 to v2 past its drain step: the old gang gone,
	// the rebuilt worker bound and the rebuilt leader with no placement.
	gangDrainRebuiltSpec = `  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    strategy: RecreatePod
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    unschedulableGrace: 15m
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, incarnation: 2, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Drain, strategy: RecreatePod}}
  pods:
    - {index: 0, runner: leader, incarnation: 2}
    - {index: 0, runner: worker, incarnation: 2, node: node-1}
`
	// A single-pod surge from v1 to v2, at its surge step and at its drain
	// step, with the source serving or deleted and left behind.
	surgeSpec = `  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    forceDelete: {overdueSlack: 1m, nodeUnreachableThreshold: 5m}
  currentRevision: registry.example.com/runtime:v1
`
	surgeRow = `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: Surge, strategy: SurgeThenDrain}}
`
	surgeDrainRow = `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain}}
`
	sourceServing = `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, serving: true, routed: true}
`
	sourceDraining = `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true, routed: true}
`
	sourceLeaving = `  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, node: node-0, terminating: true}
`
	replacementBooting = `    - {index: 0, ordinal: 1, node: node-1}
`
	replacementGated = `    - {index: 0, ordinal: 1, node: node-1, containersReady: true, serving: true}
`
	replacementServing = `    - {index: 0, ordinal: 1, node: node-1, ready: true, serving: true, routed: true}
`
	// The gang surge pair at the drain step with the replacement whole and
	// serving and the source drained.
	gangDrainPair = `  rows:
    - {index: 0, phase: Updating, runningRevision: registry.example.com/runtime:v1, targetRevision: current, readySince: 0s, operation: {type: Update, step: SurgeDrain, strategy: SurgeThenDrain, surgeIndex: 1}}
    - {index: 1, phase: Creating, targetRevision: current, operation: {type: Update, step: GangSurgeTarget}}
  pods:
    - {index: 0, runner: leader, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 0, runner: worker, previousImage: registry.example.com/runtime:v1, node: node-0, ready: true}
    - {index: 1, runner: leader, node: node-1, ready: true, serving: true, routed: true, readyAt: 0s}
    - {index: 1, runner: worker, node: node-1, ready: true, serving: true, readyAt: 0s}
`
)

const (
	forceLeaderOnClock      = "clock.advance: 2m"
	retiredLeaderLeftBehind = "pod.stuckTerminating: {pod: {index: 1, runner: leader}}"
	overdueClock            = "timer.forceDelete[overdueSlack]: {slack: 1s}"
	ownerDeleted            = "spec.teardown[deleted]: {}"
	teardownClock           = "timer.teardownDeadline: {slack: 1s}"
	thirdRevision           = "spec.revision: {image: registry.example.com/runtime:v3}"
	refusedPod              = "pod.unschedulable[source]: {pod: {index: 0}}"
	refusedLeader           = "pod.unschedulable[source]: {pod: {index: 0, runner: leader}}"
	workerPullFails         = "pod.waiting[ImagePullBackOff]: {pod: {index: 0, runner: worker}, message: \"manifest unknown\"}"
	waitingReasonGraceClock = "timer.stuckPodGrace: {slack: 1s}"
	fourthRevision          = "spec.revision: {image: registry.example.com/runtime:v4}"
	secondRevision          = "spec.revision: {image: registry.example.com/runtime:v2}"
	sourcePodLost           = "pod.deleted[source]: {pod: {index: 0, ordinal: 0}}"
	sourcePodLeftBehind     = "pod.stuckTerminating: {pod: {index: 0, ordinal: 0}}"
	replacementReady        = "pod.ready[target]: {pod: {index: 0, ordinal: 1}}"
	replacementRouted       = "endpoint.rotationIn[target]: {pod: {index: 0, ordinal: 1}}"
	replacementLost         = "pod.deleted[target]: {pod: {index: 0, ordinal: 1}}"
	controllerCrash         = "ctrl.crash: {}"
	// The group gate's standing answer to every start of the side: a hold
	// for the other side's batch, then its end.
	startHoldRatio = "gate.deny[Ratio]: {message: \"engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)\"}"
	startHoldEnds  = "gate.allow: {}"
	surgeRefused   = "pod.admissionRejected[OutOfResource]: {pod: {index: 1}, resource: nvidia.com/gpu, message: \"Node didn't have enough resource: nvidia.com/gpu, requested: 1, used: 8, capacity: 8\"}"
)

// Both pods belong to an update that stopped while the instance still recorded version 1.
const stoppedGangWithSurvivors = gangRecreateRestartSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`

// This gang can scale down or end when its teardown deadline passes.
// Its restart policy leaves pod losses to the operation already running.
const lossGangSpec = `  spec:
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
    scaleDownRequeueInterval: 30s
    teardownDeadline: 10m
  currentRevision: registry.example.com/runtime:v1
`

// A single-pod recreate roll from v1 to v2 that a stopped attempt waits
// on, with the teardown deadline configured. No restart policy, so a
// lost pod never starts a repair again.
const lossSingleSpec = `  spec:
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
    teardownDeadline: 10m
  currentRevision: registry.example.com/runtime:v1
`

// A single-pod roll from v1 to v2 under InPlaceIfPossible that a stopped
// in-place attempt waits on. No restart policy, so a lost pod never
// starts a repair again.
const lossInplaceSpec = `  spec:
    replicas: 1
    strategy: InPlaceIfPossible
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

// ticks writes a timeline of as many ticks as it is given lists of
// events; an empty list is a tick in which only the pass runs.
func ticks(perTick ...[]string) string {
	var b strings.Builder
	for i, events := range perTick {
		b.WriteString("  - tick: " + strconv.Itoa(i+1) + "\n")
		if len(events) == 0 {
			continue
		}
		b.WriteString("    events:\n      - " + strings.Join(events, "\n      - ") + "\n")
	}
	return b.String()
}

var windowedCases = []windowedCase{
	{
		name: "Failed-Parked-pod.deleted[source]-partition-keeps-version", cell: "instance/Failed/Parked/pod.deleted[source]/boundary@T-failedparked-member-lost",
		initial:  stoppedGangWithSurvivors,
		timeline: oneTick("spec.partition: {to: 1}", "pod.deleted[source]: {pod: {index: 0, runner: worker}}"),
	},
	{
		name: "Failed-Parked-pod.deleted[source]-rollout-takes-instance", cell: "instance/Failed/Parked/pod.deleted[source]/boundary@T-failedparked-retry",
		initial:  stoppedGangWithSurvivors,
		timeline: oneTick("timer.retryAt: {slack: 1s}", "pod.deleted[source]: {pod: {index: 0, runner: worker}}"),
	},
	// A group stop holds a scale-up on the target until release. An ordinary
	// batch wait allows a new Instance to start.
	{
		name: "Empty-gate.allow@T-empty-create", cell: "instance/Empty/gate.allow/boundary@T-empty-create", row: 1,
		initial: readyOneSpec,
		timeline: ticks(
			[]string{secondRevision, "gate.deny[Held]: {message: The decoder exhausted its retries.}"},
			[]string{"spec.replicasUp: {to: 2}"},
			[]string{startHoldEnds},
		),
	},
	{
		name: "Empty-scale-up-as-ratio-wait-ends", cell: "instance/Empty/gate.allow/boundary@T-empty-create", row: 1,
		initial:  readyOneSpec,
		timeline: ticks([]string{startHoldRatio}, []string{"spec.replicasUp: {to: 2}", startHoldEnds}),
	},
	{
		name: "Empty-gate.allow@T-empty-create-retry", cell: "instance/Empty/gate.allow/boundary@T-empty-create-retry", row: 0,
		initial:  backoffEmptySpec,
		timeline: ticks([]string{startHoldRatio}, []string{"timer.retryAt: {slack: 1s}", startHoldEnds}),
	},
	{
		name: "Empty-gate.allow@T-empty-unpause", cell: "instance/Empty/gate.allow/boundary@T-empty-unpause", row: 0,
		initial:  pausedPendingSpec,
		timeline: ticks([]string{startHoldRatio}, []string{"spec.unpause: {}", startHoldEnds}),
	},
	{
		name: "Empty-gate.allow@T-empty-migrate-target", cell: "instance/Empty/gate.allow/boundary@T-empty-migrate-target", row: 1,
		initial:  migrateReadySpec,
		timeline: ticks([]string{startHoldRatio}, []string{"spec.migrateRequest: {instance: 0, fromNode: node-0, reason: NodeDrain}", startHoldEnds}),
	},
	// A ratio wait still lets ordinary scale-up, due retries and migrations use a free index.
	{
		name: "Empty-gate.deny[Ratio]@T-empty-create", cell: "instance/Empty/gate.deny[Ratio]/boundary@T-empty-create", row: 1,
		initial:  readyOneSpec,
		timeline: ticks([]string{"spec.replicasUp: {to: 2}", startHoldRatio}),
	},
	{
		name: "Empty-gate.deny[Ratio]@T-empty-create-retry", cell: "instance/Empty/gate.deny[Ratio]/boundary@T-empty-create-retry", row: 0,
		initial:  backoffEmptySpec,
		timeline: ticks([]string{"timer.retryAt: {slack: 1s}", startHoldRatio}),
	},
	{
		name: "Empty-gate.deny[Ratio]@T-empty-unpause", cell: "instance/Empty/gate.deny[Ratio]/boundary@T-empty-unpause", row: 0,
		initial:  pausedPendingSpec,
		timeline: ticks([]string{"spec.unpause: {}", startHoldRatio}),
	},
	{
		name: "Empty-gate.deny[Ratio]@T-empty-migrate-target", cell: "instance/Empty/gate.deny[Ratio]/boundary@T-empty-migrate-target", row: 1,
		initial:  migrateReadySpec,
		timeline: ticks([]string{"spec.migrateRequest: {instance: 0, fromNode: node-0, reason: NodeDrain}", startHoldRatio}),
	},
	// A retired gang whose leader's kubelet is gone and whom the sweep force-deletes: the
	// force delete is a self arrow, and what lands with it or after it is
	// read as the Delete/Drain row's own.
	{
		name: "Delete-Drain-spec.replicasUp@T-delete-force", cell: "instance/Delete/Drain/spec.replicasUp/boundary@T-delete-force", row: 1,
		initial:  retiredGangSpec,
		timeline: oneTick(forceLeaderOnClock, retiredLeaderLeftBehind, "spec.replicasUp: {to: 2}"),
	},
	{
		name: "Delete-Drain-spec.migrateRequest@T-delete-force", cell: "instance/Delete/Drain/spec.migrateRequest/boundary@T-delete-force", row: 1,
		initial:  retiredGangSpec,
		timeline: oneTick(forceLeaderOnClock, retiredLeaderLeftBehind, "spec.migrateRequest: {instance: 1, fromNode: node-2, reason: NodeDrain}"),
	},
	{
		name: "Delete-Drain-pod.deleted[source]@T-delete-force", cell: "instance/Delete/Drain/pod.deleted[source]/after@T-delete-force", row: 1, lands: "Empty",
		initial:  retiredGangSpec,
		timeline: ticks([]string{forceLeaderOnClock, retiredLeaderLeftBehind}, []string{"pod.deleted[source]: {pod: {index: 1, runner: worker}}"}),
	},
	{
		name: "Delete-Drain-timer.teardownDeadline@T-delete-force", cell: "instance/Delete/Drain/timer.teardownDeadline/after@T-delete-force", row: 1, lands: "Empty",
		initial:  retiredGangSpec,
		timeline: ticks([]string{forceLeaderOnClock, retiredLeaderLeftBehind}, []string{ownerDeleted, teardownClock}),
	},
	{
		name: "Delete-Drain-spec.replicasUp@T-delete-force-clock", cell: "instance/Delete/Drain/spec.replicasUp/boundary@T-delete-force-clock", row: 1,
		initial:  retiredGangSpec,
		timeline: ticks([]string{retiredLeaderLeftBehind}, []string{overdueClock, "spec.replicasUp: {to: 2}"}),
	},
	{
		name: "Delete-Drain-spec.migrateRequest@T-delete-force-clock", cell: "instance/Delete/Drain/spec.migrateRequest/boundary@T-delete-force-clock", row: 1,
		initial:  retiredGangSpec,
		timeline: ticks([]string{retiredLeaderLeftBehind}, []string{overdueClock, "spec.migrateRequest: {instance: 1, fromNode: node-2, reason: NodeDrain}"}),
	},
	{
		name: "Delete-Drain-pod.deleted[source]@T-delete-force-clock", cell: "instance/Delete/Drain/pod.deleted[source]/after@T-delete-force-clock", row: 1, lands: "Empty",
		initial:  retiredGangSpec,
		timeline: ticks([]string{retiredLeaderLeftBehind}, []string{overdueClock}, []string{"pod.deleted[source]: {pod: {index: 1, runner: worker}}"}),
	},
	{
		name: "Delete-Drain-timer.teardownDeadline@T-delete-force-clock", cell: "instance/Delete/Drain/timer.teardownDeadline/after@T-delete-force-clock", row: 1, lands: "Empty",
		initial:  retiredGangSpec,
		timeline: ticks([]string{retiredLeaderLeftBehind}, []string{overdueClock}, []string{ownerDeleted, teardownClock}),
	},
	// A Ready Instance losing its pod as a roll the strategy refuses (the
	// refusal leaves the row Ready and the status publication then writes
	// it Pending, since no pod is left to back it), and as a rollback
	// target starts an in-place attempt that has no pod to patch.
	{
		name: "Ready-pod.deleted[source]@T-ready-inplaceonly-reject", cell: "instance/Ready/pod.deleted[source]/boundary@T-ready-inplaceonly-reject", lands: "Pending",
		initial:  inPlaceOnlyReadySpec,
		timeline: oneTick("spec.revision: {env: {LOG_LEVEL: debug}}", "pod.deleted[source]: {pod: {index: 0}}"),
	},
	{
		name: "Ready-pod.deleted[source]@T-ready-rollback-inplace", cell: "instance/Ready/pod.deleted[source]/boundary@T-ready-rollback-inplace", lands: "Update/Drain",
		initial:  inPlaceReadyOnSecondSpec,
		timeline: oneTick("spec.rollbackTarget[set]: {image: registry.example.com/runtime:v1}", "pod.deleted[source]: {pod: {index: 0}}"),
	},
	// A repair recycling an exited rebuilt member while another reports
	// readiness, and recycling a rebuilt pod its node refused.
	{
		name: "Restart-Drain-pod.containersReady[source]@T-restart-recycle-terminal", cell: "instance/Restart/Drain/pod.containersReady[source]/boundary@T-restart-recycle-terminal",
		initial:  gangRebuildingSpec,
		timeline: oneTick("pod.phaseTerminal[Failed]: {pod: {index: 0, runner: worker}}", "pod.containersReady[source]: {pod: {index: 0, runner: leader}}"),
	},
	{
		name: "Restart-Drain-pod.admissionRejected[OutOfResource]@T-restart-recycle-terminal", cell: "instance/Restart/Drain/pod.admissionRejected[OutOfResource]/boundary@T-restart-recycle-terminal",
		initial:  rebuildingSpec,
		timeline: oneTick("pod.admissionRejected[OutOfResource]: {pod: {index: 0}, resource: nvidia.com/gpu, message: \"Node didn't have enough resource: nvidia.com/gpu, requested: 1, used: 8, capacity: 8\"}"),
	},
	// The gang surge pairs: a replacement retired by a newer revision as
	// the deadline lands, or edited again the tick after; a failed drain
	// completing as the source pods go; a failed retirement completing.
	{
		name: "Update-GangSurgeTarget-timer.operationDeadline@T-gangtarget-cleanup-superseded", cell: "instance/Update/GangSurgeTarget/timer.operationDeadline/boundary@T-gangtarget-cleanup-superseded", row: 1, lands: "Failed/GangSurgeTargetCleanup",
		initial:  gangRollingSpec + gangLivePair,
		timeline: oneTick("spec.revision: {image: registry.example.com/runtime:v3}", "timer.operationDeadline: {slack: 1s}"),
	},
	{
		name: "Update-GangSurgeTarget-timer.operationDeadline@T-gangtarget-cleanup-failed", cell: "instance/Update/GangSurgeTarget/timer.operationDeadline/boundary@T-gangtarget-cleanup-failed", row: 1, lands: "Failed/GangSurgeTargetCleanup",
		initial:  gangRollingSpec + gangLivePair,
		timeline: oneTick("spec.revision: {image: registry.example.com/runtime:v3}", "timer.operationDeadline: {slack: 1s}"),
	},
	{
		name: "Update-GangSurgeTarget-spec.revision@T-gangtarget-cleanup-failed", cell: "instance/Update/GangSurgeTarget/spec.revision/after@T-gangtarget-cleanup-failed", row: 1,
		initial:  gangRollingSpec + gangLivePair,
		timeline: ticks([]string{"spec.revision: {image: registry.example.com/runtime:v3}"}, []string{"spec.revision: {image: registry.example.com/runtime:v4}"}),
	},
	{
		name: "Failed-GangSurgeDrain-pod.deleted[source]@T-failedgangsurgedrain-complete", cell: "instance/Failed/GangSurgeDrain/pod.deleted[source]/boundary@T-failedgangsurgedrain-complete",
		initial:  gangRollingSpec + gangFailedDrainWholePair,
		timeline: oneTick("pod.deleted[source]: {pod: {index: 0, runner: leader}}", "pod.deleted[source]: {pod: {index: 0, runner: worker}}"),
	},
	{
		name: "Failed-GangSurgeTargetCleanup-pod.deleted[target]@T-failedgangcleanup-done", cell: "instance/Failed/GangSurgeTargetCleanup/pod.deleted[target]/boundary@T-failedgangcleanup-done", row: 1,
		initial:  gangRollingSpec + gangFailedRetiredPair,
		timeline: oneTick("pod.deleted[target]: {pod: {index: 1, runner: leader}}", "pod.deleted[target]: {pod: {index: 1, runner: worker}}"),
	},
	// The move of a single-pod Instance: the source lost as the deadline
	// expires, the pair taken by the teardown as the source goes, and the
	// surge's refusals and wedges landing after the teardown took the pair.
	{
		name: "Migrate-CreateSurge-pod.deleted[source]@T-migrate-deadline-restore", cell: "instance/Migrate/CreateSurge/pod.deleted[source]/boundary@T-migrate-deadline-restore", lands: "Failed",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick("pod.deleted[source]: {pod: {index: 0}}", "timer.migrationDeadline: {slack: 1s}"),
	},
	{
		name: "Migrate-CreateSurge-pod.deleted[source]@T-migrate-teardown", cell: "instance/Migrate/CreateSurge/pod.deleted[source]/boundary@T-migrate-teardown",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: oneTick(ownerDeleted, "pod.deleted[source]: {pod: {index: 0}}"),
	},
	{
		name: "Migrate-CreateSurge-pod.admissionRejected[OutOfResource]@T-migrate-teardown", cell: "instance/Migrate/CreateSurge/pod.admissionRejected[OutOfResource]/after@T-migrate-teardown",
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: ticks([]string{ownerDeleted}, []string{surgeRefused}),
	},
	{
		name: "Migrate-SurgeTarget-pod.admissionRejected[OutOfResource]@T-migratetarget-teardown", cell: "instance/Migrate/SurgeTarget/pod.admissionRejected[OutOfResource]/after@T-migratetarget-teardown", row: 1,
		initial: migrationSpec + migrationRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: ticks([]string{ownerDeleted}, []string{surgeRefused}),
	},
	{
		name: "Failed-MigrateTarget-pod.waiting[ImagePullBackOff]@T-failedmigratetarget-teardown", cell: "instance/Failed/MigrateTarget/pod.waiting[ImagePullBackOff]/after@T-failedmigratetarget-teardown", row: 1,
		initial: migrationSpec + migrationFailedTargetRows + migrationSourcePod + `    - {index: 1, node: node-1}
`,
		timeline: ticks([]string{ownerDeleted}, []string{"pod.waiting[ImagePullBackOff]: {pod: {index: 1}, message: \"manifest unknown\"}"}),
	},
	// A refusal armed for the create that materializes an index with no
	// row, or recovers a Pending one: the attempt is written first, so the
	// refusal is classified on it and the row reads Failed.
	{
		name: "Empty-api.invalid", cell: "instance/Empty/api.invalid/before", lands: "Failed",
		initial:  emptyIndexSpec,
		timeline: oneTick("api.invalid: {}"),
	},
	{
		name: "Empty-api.namespaceTerminating", cell: "instance/Empty/api.namespaceTerminating/before", lands: "Failed",
		initial:  emptyIndexSpec,
		timeline: oneTick("api.namespaceTerminating: {count: 2}"),
	},
	{
		name: "Pending-api.namespaceTerminating", cell: "instance/Pending/api.namespaceTerminating/before", lands: "Failed",
		initial:  pendingRecoverySpec,
		timeline: oneTick("api.namespaceTerminating: {count: 2}"),
	},
	// An in-place roll: a further edit or the kubelet's confirmation landing
	// as the roll retargets or as the sweep force-deletes the patched pod;
	// an edit the tick after the roll promoted, failed on its deadline, or
	// held on a failing pull read on time or on the grace clock.
	{
		name: "Update-InPlace-pod.containersReady[source]@T-inplace-retarget", cell: "instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-retarget",
		initial:  inPlaceRollingSpec + inPlacePodLive,
		timeline: oneTick("pod.containersReady[source]: {pod: {index: 0}}", thirdRevision),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-retarget", cell: "instance/Update/InPlace/spec.revision/boundary@T-inplace-retarget",
		initial:  inPlaceRollingSpec + inPlacePodLive,
		timeline: oneTick(thirdRevision),
	},
	{
		name: "Update-InPlace-pod.containersReady[source]@T-inplace-force-clock", cell: "instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-force-clock",
		initial:  inPlaceRollingSpec + inPlacePodLeaving,
		timeline: ticks([]string{"pod.stuckTerminating: {pod: {index: 0}}"}, []string{"pod.containersReady[source]: {pod: {index: 0}}", overdueClock}),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-force-clock", cell: "instance/Update/InPlace/spec.revision/boundary@T-inplace-force-clock",
		initial:  inPlaceRollingSpec + inPlacePodLeaving,
		timeline: ticks([]string{"pod.stuckTerminating: {pod: {index: 0}}"}, []string{overdueClock, thirdRevision}),
	},
	{
		name: "Update-InPlace-timer.forceDelete[overdueSlack]@T-inplace-force-clock", cell: "instance/Update/InPlace/timer.forceDelete[overdueSlack]/boundary@T-inplace-force-clock",
		initial:  inPlaceRollingSpec + inPlacePodLeaving,
		timeline: ticks([]string{"pod.stuckTerminating: {pod: {index: 0}}"}, []string{overdueClock, overdueClock}),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-ready", cell: "instance/Update/InPlace/spec.revision/after@T-inplace-ready", lands: "Update/InPlace",
		initial: inPlaceReadySpec,
		timeline: ticks([]string{secondRevision}, []string{"endpoint.rotationOut[source]: {pod: {index: 0}}", "pod.ready[target]: {pod: {index: 0}}"}, nil,
			[]string{"pod.ready[target]: {pod: {index: 0}}"}, []string{thirdRevision}),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-deadline", cell: "instance/Update/InPlace/spec.revision/after@T-inplace-deadline", lands: "Update/InPlace",
		initial: inPlaceReadySpec,
		timeline: ticks([]string{secondRevision}, []string{"endpoint.rotationOut[source]: {pod: {index: 0}}"}, []string{"timer.operationDeadline: {slack: 1s}"},
			[]string{thirdRevision}),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-stuck", cell: "instance/Update/InPlace/spec.revision/after@T-inplace-stuck", lands: "Update/InPlace",
		initial: inPlaceReadySpec,
		timeline: ticks([]string{secondRevision}, []string{"endpoint.rotationOut[source]: {pod: {index: 0}}", "clock.advance: 2m"},
			[]string{"pod.waiting[ImagePullBackOff]: {pod: {index: 0}, message: \"manifest unknown\"}"}, []string{"clock.advance: 2m"}, []string{thirdRevision}),
	},
	{
		name: "Update-InPlace-spec.revision@T-inplace-stuckgrace", cell: "instance/Update/InPlace/spec.revision/after@T-inplace-stuckgrace", lands: "Update/InPlace",
		initial: inPlaceReadySpec,
		timeline: ticks([]string{secondRevision}, []string{"endpoint.rotationOut[source]: {pod: {index: 0}}", "pod.waiting[ImagePullBackOff]: {pod: {index: 0}, message: \"manifest unknown\"}"},
			[]string{"timer.stuckPodGrace: {slack: 1s}"}, nil, []string{thirdRevision}),
	},
	// A recreate at its drain step: the old pod reporting Ready as the roll
	// retargets and as the sweep force-deletes it.
	{
		name: "Update-Drain-pod.ready[source]@T-drain-retarget", cell: "instance/Update/Drain/pod.ready[source]/boundary@T-drain-retarget",
		initial:  drainRollingSpec + drainPodPublished,
		timeline: oneTick("pod.ready[source]: {pod: {index: 0}}", thirdRevision),
	},
	{
		name: "Update-Drain-pod.ready[source]@T-drain-force-clock", cell: "instance/Update/Drain/pod.ready[source]/boundary@T-drain-force-clock",
		initial:  drainRollingSpec + drainPodLeaving,
		timeline: ticks([]string{"pod.stuckTerminating: {pod: {index: 0}}"}, []string{overdueClock, "pod.ready[source]: {pod: {index: 0}}"}),
	},
	// A recreate past its drain step whose rebuilt pod the scheduler
	// refuses as the roll promotes, retargets, scales down, tears down or
	// outruns its teardown deadline, as the sweep frees the old pod, and as
	// a rebuilt gang's other member fails its pull past the grace.
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-ready", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-ready",
		initial:  drainRollingSpec + drainRebuiltPodServing,
		timeline: oneTick(refusedPod),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-retarget", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-retarget",
		initial:  drainRollingSpec + drainRebuiltPodUnplaced,
		timeline: oneTick(refusedPod, thirdRevision),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-force-clock", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-force-clock",
		initial:  drainRollingSpec + drainPodLeaving,
		timeline: ticks([]string{"pod.stuckTerminating: {pod: {index: 0}}"}, []string{overdueClock, refusedPod}),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-scaledown", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-scaledown", row: 1,
		initial:  drainPairBothUnplaced,
		timeline: oneTick("spec.replicasDown: {to: 1}", "pod.unschedulable[source]: {pod: {index: 1}}"),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-teardown", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-teardown",
		initial:  drainRollingSpec + drainRebuiltPodUnplaced,
		timeline: oneTick(ownerDeleted, refusedPod),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-teardown-deadline", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-teardown-deadline",
		initial:  drainRollingSpecWithTeardownDeadline + drainRebuiltPodUnplaced,
		timeline: oneTick(ownerDeleted, teardownClock, refusedPod),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-stuck", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-stuck",
		initial:  gangDrainRebuiltSpec,
		timeline: ticks([]string{"clock.advance: 2m"}, []string{workerPullFails, refusedLeader}),
	},
	{
		name: "Update-Drain-pod.unschedulable[source]@T-drain-stuckgrace", cell: "instance/Update/Drain/pod.unschedulable[source]/boundary@T-drain-stuckgrace",
		initial:  gangDrainRebuiltSpec,
		timeline: ticks([]string{workerPullFails}, []string{waitingReasonGraceClock, refusedLeader}),
	},
	// A surge: the replacement's readiness landing with the deadline or
	// the pull failing past the grace, the source lost as the replacement reports Ready
	// and what lands the tick after, the abandon of a surge whose revision a newer one replaced and
	// what lands after it, the sweep clearing a source its kubelet left behind, and a rollback
	// target landing on a surge whose replacement never materialized.
	{
		name: "Update-Surge-pod.ready[target]@T-surge-deadline", cell: "instance/Update/Surge/pod.ready[target]/boundary@T-surge-deadline", lands: "Update/SurgeDrain",
		initial:  surgeSpec + surgeRow + sourceServing + replacementGated,
		timeline: oneTick("timer.operationDeadline: {slack: 1s}", replacementReady, replacementRouted),
	},
	{
		name: "Update-Surge-pod.ready[target]@T-surge-stuck", cell: "instance/Update/Surge/pod.ready[target]/boundary@T-surge-stuck", lands: "Update/SurgeDrain",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{"clock.advance: 2m"}, []string{"pod.waiting[ImagePullBackOff]: {pod: {index: 0, ordinal: 1}, message: \"manifest unknown\"}", replacementReady, replacementRouted}),
	},
	{
		name: "Update-Surge-pod.ready[target]@T-surge-source-lost-promote", cell: "instance/Update/Surge/pod.ready[target]/after@T-surge-source-lost-promote",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{replacementReady, sourcePodLost}, []string{replacementReady}),
	},
	{
		name: "Update-Surge-spec.revision@T-surge-source-lost-promote-boundary", cell: "instance/Update/Surge/spec.revision/boundary@T-surge-source-lost-promote",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: oneTick(replacementReady, sourcePodLost, thirdRevision),
	},
	{
		name: "Update-Surge-spec.revision@T-surge-source-lost-promote", cell: "instance/Update/Surge/spec.revision/after@T-surge-source-lost-promote", lands: "Update/Surge",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{replacementReady, sourcePodLost}, []string{thirdRevision}),
	},
	{
		name: "Update-Surge-ctrl.crash@T-surge-source-lost-promote", cell: "instance/Update/Surge/ctrl.crash/after@T-surge-source-lost-promote",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{replacementReady, sourcePodLost}, []string{controllerCrash}),
	},
	{
		name: "Update-Surge-spec.revision@T-surge-abandon-superseded", cell: "instance/Update/Surge/spec.revision/after@T-surge-abandon-superseded", lands: "Update/Surge",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{thirdRevision}, []string{replacementLost}, []string{fourthRevision}),
	},
	{
		name: "Update-Surge-ctrl.crash@T-surge-abandon-superseded", cell: "instance/Update/Surge/ctrl.crash/after@T-surge-abandon-superseded", lands: "Update/Surge",
		initial:  surgeSpec + surgeRow + sourceServing + replacementBooting,
		timeline: ticks([]string{thirdRevision}, []string{replacementLost}, []string{controllerCrash}),
	},
	{
		name: "Update-Surge-spec.revision@T-surge-force-clock", cell: "instance/Update/Surge/spec.revision/boundary@T-surge-force-clock",
		initial:  surgeSpec + surgeRow + sourceLeaving + replacementBooting,
		timeline: ticks([]string{sourcePodLeftBehind}, []string{overdueClock, thirdRevision}),
	},
	{
		name: "Update-Surge-ctrl.crash@T-surge-force-clock", cell: "instance/Update/Surge/ctrl.crash/boundary@T-surge-force-clock",
		initial:  surgeSpec + surgeRow + sourceLeaving + replacementBooting,
		timeline: ticks([]string{sourcePodLeftBehind}, []string{overdueClock, overdueClock, controllerCrash}),
	},
	{
		name: "Update-Surge-spec.rollbackTarget[set]", cell: "instance/Update/Surge/spec.rollbackTarget[set]/before",
		initial:  surgeSpec + surgeRow + sourceServing,
		timeline: oneTick("spec.rollbackTarget[set]: {image: registry.example.com/runtime:v1}"),
	},
	// The drain step of a surge: a replacement lost as the deadline lands,
	// as a gang member whose pull keeps failing is read past the grace, as the starting
	// revision is re-applied over a whole replacement gang, and as the sweep
	// clears the source its kubelet left behind.
	{
		name: "Update-SurgeDrain-pod.deleted[target]@T-surgedrain-deadline", cell: "instance/Update/SurgeDrain/pod.deleted[target]/boundary@T-surgedrain-deadline",
		initial:  surgeSpec + surgeDrainRow + sourceDraining + replacementServing,
		timeline: oneTick(replacementLost, "timer.operationDeadline: {slack: 1s}"),
	},
	{
		name: "Update-SurgeDrain-pod.deleted[target]@T-surgedrain-stuck", cell: "instance/Update/SurgeDrain/pod.deleted[target]/boundary@T-surgedrain-stuck",
		initial:  gangRollingSpec + gangDrainPair,
		timeline: ticks([]string{"pod.waiting[ImagePullBackOff]: {pod: {index: 1, runner: worker}, message: \"manifest unknown\"}"}, []string{"clock.advance: 2m", "pod.deleted[target]: {pod: {index: 1, runner: leader}}"}),
	},
	{
		name: "Update-SurgeDrain-pod.deleted[target]@T-surgedrain-gang-withdrawn", cell: "instance/Update/SurgeDrain/pod.deleted[target]/boundary@T-surgedrain-gang-withdrawn",
		initial:  gangRollingSpec + gangDrainPair,
		timeline: oneTick("spec.revision: {image: registry.example.com/runtime:v1}", "pod.deleted[target]: {pod: {index: 1, runner: leader}}", "pod.deleted[target]: {pod: {index: 1, runner: worker}}"),
	},
	{
		name: "Update-SurgeDrain-pod.deleted[target]@T-surgedrain-force-clock", cell: "instance/Update/SurgeDrain/pod.deleted[target]/boundary@T-surgedrain-force-clock",
		initial:  surgeSpec + surgeDrainRow + sourceLeaving + replacementServing,
		timeline: ticks([]string{sourcePodLeftBehind}, []string{overdueClock, overdueClock, replacementLost}),
	},
	// A stopped gang whose set recovers: the recovery moves the row to the
	// roll in progress, and a worker lost beside the serving leader
	// after it keeps that reading.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-serves", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-serves",
		initial: lossGangSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: ticks([]string{
			"pod.containersReady[source]: {pod: {index: 0, runner: leader}}",
			"pod.containersReady[source]: {pod: {index: 0, runner: worker}}",
			"pod.servingOn[source]: {pod: {index: 0, runner: leader}}",
			"pod.servingOn[source]: {pod: {index: 0, runner: worker}}",
		}, []string{"pod.deleted[source]: {pod: {index: 0, runner: worker}}"}),
	},
	// A stopped gang the due record re-opens: the fresh recreate drains
	// the stopped set, and a member lost into the drain stays there.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-retry", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-retry",
		initial: lossGangSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: ticks([]string{"timer.retryAt: {slack: 1s}"}, []string{"pod.deleted[source]: {pod: {index: 0, runner: worker}}"}),
	},
	// A stopped in-place attempt the due record re-opens: the loss of
	// its only pod re-resolves the fresh patch to a recreate.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-retry-inplace", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-retry-inplace", lands: "Update/Drain",
		initial: lossInplaceSpec + `  rows:
    - {index: 0, incarnation: 1, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: InPlaceIfPossible, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, incarnation: 1, node: node-0}
`,
		timeline: ticks([]string{"timer.retryAt: {slack: 1s}"}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
	// A stopped row with no pod left that the due record rebuilds: the
	// loss of the fresh pod is the Create pass's to re-issue.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-retry-create", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-retry-create",
		initial: lossSingleSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock,
		timeline: ticks([]string{"timer.retryAt: {slack: 1s}"}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
	// A new version starts draining the gang. Losing a worker during the
	// drain leaves that update in progress.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-corrective", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-corrective",
		initial: lossGangSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: ticks([]string{thirdRevision}, []string{"pod.deleted[source]: {pod: {index: 0, runner: worker}}"}),
	},
	// A new version starts updating the pod in place. When the pod
	// disappears, the update switches to replacing it.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-corrective-inplace", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-corrective-inplace", lands: "Update/Drain",
		initial: lossInplaceSpec + `  rows:
    - {index: 0, incarnation: 1, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: InPlaceIfPossible, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, incarnation: 1, node: node-0}
`,
		timeline: ticks([]string{thirdRevision}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
	// A stopped row with no pod left that a corrective revision rebuilds:
	// the loss of the fresh pod is the Create pass's to re-issue.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-corrective-create", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-corrective-create",
		initial: lossSingleSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock,
		timeline: ticks([]string{thirdRevision}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
	// A stopped row the partition holds while its whole set is terminal:
	// the rebuild of the terminal set claims it, and the loss of that pod
	// is the Create pass's to rebuild past.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-recycle-rebuild", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-recycle-rebuild",
		initial: lossSingleSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, incarnation: 2, node: node-0, phase: Failed}
`,
		timeline: ticks([]string{"spec.partition: {to: 1}"}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
	// A stopped row the scale-down wave retires beside a serving row:
	// the loss of its last pod completes the wave and removes the row.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-scaledown", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-scaledown", row: 1, lands: "Empty",
		initial: `  spec:
    replicas: 2
    strategy: RecreatePod
    maxUnavailable: "2"
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
    minReadySeconds: 30
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 1m
    updateRetry: {maxAttempts: 3, initialDelay: 1h, maxDelay: 2h, multiplier: 2}
    scaleDownRequeueInterval: 30s
  currentRevision: registry.example.com/runtime:v1
  rows:
    - {index: 0, phase: Ready, runningRevision: current, readySince: 0s}
    - {index: 1, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, ready: true, serving: true, routed: true, node: node-0}
    - {index: 1, incarnation: 2, node: node-1}
`,
		timeline: ticks([]string{"spec.replicasDown: {to: 1}"}, []string{"pod.deleted[source]: {pod: {index: 1}}"}),
	},
	// A stopped gang the teardown wave retires: a member lost into the
	// drain is progress toward the wave's completion.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-teardown", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-teardown",
		initial: lossGangSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, runner: leader, incarnation: 2, node: node-0}
    - {index: 0, runner: worker, incarnation: 2, node: node-0}
`,
		timeline: ticks([]string{ownerDeleted}, []string{"pod.deleted[source]: {pod: {index: 0, runner: worker}}"}),
	},
	// A stopped row purged past the teardown deadline: no row is left,
	// so the loss of its pod advances nothing.
	{
		name: "Failed-Parked-pod.deleted[source]@T-failedparked-teardown-deadline", cell: "instance/Failed/Parked/pod.deleted[source]/after@T-failedparked-teardown-deadline",
		initial: lossSingleSpec + `  rows:
    - {index: 0, incarnation: 2, phase: Failed, runningRevision: registry.example.com/runtime:v1, targetRevision: current, operation: {type: Update, step: Parked, strategy: RecreatePod, waiting: RetryBlock}}
` + parkedBlock + `  pods:
    - {index: 0, incarnation: 2, node: node-0}
`,
		timeline: ticks([]string{ownerDeleted, "timer.teardownDeadline: {slack: 1s}"}, []string{"pod.deleted[source]: {pod: {index: 0}}"}),
	},
}

// The grouped move-beside-a-push walks' rows of the table, written from the walks' facts.

package replay_test

import (
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The grouped move-beside-a-push walks of the Instance lane: one Instance moves off its
// node beside an annotation push at six moments, under RecreatePod or
// in-place with one unavailable, the roll under a rolling group;
// every one plays to the end its header states.
var rollEndScenariosGenMigratePush = []string{
	"gen-migrate-recreate-move-then-push-at-accept",
	"gen-migrate-recreate-move-then-push-at-surge",
	"gen-migrate-recreate-move-then-push-at-drain",
	"gen-migrate-recreate-push-then-move-at-settling",
	"gen-migrate-recreate-push-then-move-at-first-new-pod",
	"gen-migrate-recreate-push-then-move-at-last-old-instance",
	"gen-migrate-in-place-move-then-push-at-accept",
	"gen-migrate-in-place-move-then-push-at-surge",
	"gen-migrate-in-place-move-then-push-at-drain",
	"gen-migrate-in-place-push-then-move-at-settling",
	"gen-migrate-in-place-push-then-move-at-first-new-pod",
	"gen-migrate-in-place-push-then-move-at-last-old-instance",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenMigratePush...)
}

// Each cited event must land while the affected engine is in the recorded state.
func TestGroupedMoveCitationsMatchTheEnginePass(t *testing.T) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatal(err)
	}
	grid, err := machine.Expand()
	if err != nil {
		t.Fatal(err)
	}
	cells := make(map[string]rolloutspec.GridCell, len(grid.Cells))
	for _, cell := range grid.Cells {
		cells[machine.Machine+"/"+cell.Key()] = cell
	}
	gate := newTraceGate(t, machine, nil)
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollEndScenariosGenMigratePush, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) { checkEngineMoveCitations(t, tc, gate, cells) })
	}
}

func checkEngineMoveCitations(t *testing.T, tc loaded, gate *traceGate, cells map[string]rolloutspec.GridCell) {
	t.Helper()
	ticks := newTickReader(tc, gate.ts, gate.am)
	trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: ticks.observe})
	if err != nil {
		t.Fatal(err)
	}
	walk := ticks.finish(trace)
	for _, name := range tc.scenario.Cells {
		k, ok := cells[name]
		if !ok {
			t.Fatalf("unknown instance citation %s", name)
		}
		cell := &rolloutspec.Cell{State: k.State, Event: k.Event, Windows: []string{k.Window}, Transition: k.Transition}
		if k.Variant != "" {
			cell.Variants = []string{k.Variant}
		}
		row := rolloutspec.CreditRow{Cell: cell}
		window := rolloutspec.WindowsOf(gate.machine, row)
		if why := gate.unreachedBy(walk, gate.creditWalks(walk, window), row, window); why != "" {
			t.Errorf("%s: %s", name, why)
		}
	}
}

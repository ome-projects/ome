package replay_test

import (
	"context"
	"flag"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

var updateHeldReadings = flag.Bool(rolloutspec.HeldReadingsUpdateFlag, false,
	"rewrite "+rolloutspec.HeldReadingsFileName+" from the declarations beside the probes")

// heldReading is one probe's statement that it holds a reading on
// some of its walks: the assertion counts the picture the reading forbids
// from the walk's pods and rows, and fails on it. rolloutspec.HeldReading
// states the contract.
type heldReading = rolloutspec.HeldReading[*testing.T]

// heldReadings are the lane's declarations, made from init beside each
// probe. Each probe names the reading it checks.
var heldReadings = rolloutspec.HeldReadings[*testing.T]{Lane: "replay"}

// servingMinimumHeld is the declaration of a probe that counts the
// Instances serving in a routed rotation on every tick.
func servingMinimumHeld(probe, by, counts string, walks func() []string, refuses func(t *testing.T) []string) {
	heldReadings.Declare(heldReading{
		Reading: "L pairable-capacity", Probe: probe, By: by, Counts: counts,
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldWithoutProtocolChange,
		Walks: walks, Refuses: refuses,
	})
}

// observeWalk replays one walk for a control and hands every tick's view
// to observe.
func observeWalk(t *testing.T, name string, observe func(view replay.TickView)) {
	t.Helper()
	for _, tc := range loadScenarios(t) {
		if tc.name != name {
			continue
		}
		if trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe, ReadAudit: true}); err != nil {
			t.Fatalf("run %s for a control: %v\npartial trace:\n%s", name, err, trace)
		}
		return
	}
	t.Fatalf("scenario %s is not in the corpus", name)
}

// Each declaration must reject its control and have its rows in the file.
func TestHeldReadingsFile(t *testing.T) {
	loadScenarios(t)
	for _, problem := range heldReadings.Hold(t, ".", *updateHeldReadings) {
		t.Error(problem)
	}
}

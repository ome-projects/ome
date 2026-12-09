package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// keepRatioRules are the operator's prefill/decode settings one walk runs
// under: the default ratio tolerance the lane configures, the ratio rule
// (which plans the two sides' batches together) on or off, and the side
// named to move first inside every batch, or neither.
func keepRatioRules(keepRatio bool, firstSide v1beta1.ComponentType) coordination.GroupDefaults {
	return coordination.GroupDefaults{
		RatioTolerancePercent: ptr.To(int32(5)),
		PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: keepRatio, FirstSide: firstSide},
	}
}

// keepRatioSide is one side's update path: the strategy and its own
// budget, a count or a percent.
func keepRatioSide(strategy workloadtypes.UpdateStrategyType, budget string) referenceShapeSide {
	return referenceShapeSide{strategy: strategy, budget: intstr.Parse(budget)}
}

// keepRatioWalk is one walk of a prefill/decode group under one setting of
// the prefill/decode roll rules: both sides pushed together, each side in
// its own update path and budget, the group's tolerance or the default.
// The walk is read for five things: every start the stand-in stages was
// admitted by the production update gate under the walk's rules on the
// picture the previous tick left; a side left still with Instances to
// start while the run is open was held by that gate, so the walk takes
// every start the engine would; under a pairing-protocol change an old pod
// leaves beside its serving replacement only once the drain gate releases
// it; both sides end on their target with the run closed and the group
// Idle; and the Instances each version runs between batches stay within
// the group's tolerance of the fleet's ratio, or the walk names the drift
// the engine leaves.
type keepRatioWalk struct {
	name     string
	shape    referenceShape
	rules    coordination.GroupDefaults
	protocol bool
}

// keepRatioWalks are the walks, registered by the rows files.
var keepRatioWalks []keepRatioWalk

// TestPrefillDecodeKeepRatioWalks replays each walk with the observer on,
// records after every pass the pods, the replicas, the group, the gate's
// answers under the walk's rules, the drain gate's answers under a
// protocol change and the ratio watch's readings, holds the record to
// golden/<scenario>.gates, and holds the walk to its five readings.
func TestPrefillDecodeKeepRatioWalks(t *testing.T) {
	for _, walk := range keepRatioWalks {
		tc := scenarioNamed(t, walk.name)
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			ticks, gateRecord := replayKeepRatioWalk(t, tc, walk)
			holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, gateRecord)
			assertWalkStaged(t, walk.name, walk.shape, walk.protocol, ticks)
		})
	}
}

func init() {
	declareCountedBetweenBatches("TestPrefillDecodeKeepRatioWalks", func() []driftRow {
		rows := make([]driftRow, 0, len(keepRatioWalks))
		for _, walk := range keepRatioWalks {
			rows = append(rows, driftRow{walk: walk.name, knownDrift: walk.shape.knownDrift})
		}
		return rows
	})
}

// replayKeepRatioWalk replays one walk with the observer on and returns
// the ticks it read and the gate record; the trace must equal the golden.
func replayKeepRatioWalk(t *testing.T, tc loaded, walk keepRatioWalk) ([]walkTick, string) {
	t.Helper()
	var out strings.Builder
	var ticks []walkTick
	watch := newRatioWatch(tc.scenario)
	observe := func(view replay.TickView) {
		text, pt, _ := describeTickUnderRules(t, view, walk.shape, walk.rules, nil)
		out.WriteString(text)
		kt := walkTick{referenceShapeTick: pt, target: map[v1beta1.ComponentType]string{}}
		if view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil {
			kt.runID = view.Service.Status.Rollout.ActiveRun.RunID
		}
		for _, c := range walk.shape.order {
			if ir := view.Replicas[c]; ir != nil {
				kt.target[c] = ir.Status.UpdateRevision
			}
		}
		if walk.protocol {
			text, drains := describeWalkDrains(t, view, walk.shape, walk.rules)
			out.WriteString(text)
			kt.drains = drains
		}
		for _, f := range watch.Observe(view) {
			fmt.Fprintf(&out, "tick=%d ratio %s: %s\n", view.Tick, f.Class, f.Detail)
		}
		ticks = append(ticks, kt)
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", walk.name)
	}
	return ticks, out.String()
}

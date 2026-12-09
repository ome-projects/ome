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

// batchStepRules are the operator's settings the batch-step walks run
// under: the ratio rule on, which plans the two sides' batches together to
// the group's tolerance or to the default of 5 percent where the group
// names none, and the decoder named as the side that moves first inside
// every batch.
var batchStepRules = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(5)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// batchStepSide is one side's update path: the strategy and its own
// budget, a count or a percent.
func batchStepSide(strategy workloadtypes.UpdateStrategyType, budget string) referenceShapeSide {
	return referenceShapeSide{strategy: strategy, budget: intstr.Parse(budget)}
}

// batchStepWalk is one walk of a prefill/decode group paced by the batch
// step: both sides pushed together, each side in its own kind of step, a
// router rolling in the group where the walk lists one. The walk is read
// for five things: every start the stand-in stages was admitted by the
// production update gate under the walk's rules on the picture the
// previous tick left; a side left still with Instances to start while the
// run is open was held by that gate, so the walk takes every start the
// engine would; under a pairing-protocol change an old pod leaves beside
// its serving replacement only once the drain gate releases it; both sides
// end on the new version with the run closed and the group Idle; and the
// Instances each version runs between batches stay within the group's
// tolerance of the fleet's ratio, or the walk names the drift the engine
// leaves.
type batchStepWalk struct {
	name     string
	shape    referenceShape
	protocol bool
}

// batchStepWalks are the walks, registered by the rows files.
var batchStepWalks []batchStepWalk

// Eight prefills still serve while replacement decoders start. After one prefill
// returns, another decoder drain would leave seven old prefills with a partner.
func TestPrefillWaitNamesTheDecoderMinimum(t *testing.T) {
	for _, tc := range []struct {
		walk        string
		oldDecoders int32
	}{
		{"eight-four-recreate-three-and-one-protocol-change-slow-decode", 3},
		{"eight-four-recreate-fifty-percent-protocol-change-slow-decode", 2},
	} {
		t.Run(tc.walk, func(t *testing.T) {
			scenario := scenarioNamed(t, tc.walk).scenario
			settings := batchOrderCases()[tc.walk]
			var held bool
			observe := func(view replay.TickView) {
				if view.Tick != 4 {
					return
				}
				prefill := view.Replicas[v1beta1.EngineComponent]
				decode := view.Replicas[v1beta1.DecoderComponent]
				if prefill.Status.ServingReplicas != 8 || decode.Status.ServingReplicas != tc.oldDecoders || decode.Status.UpdatedReadyReplicas != 0 {
					t.Fatalf("serving prefill/decode = %d/%d with %d new decoders ready", prefill.Status.ServingReplicas, decode.Status.ServingReplicas, decode.Status.UpdatedReadyReplicas)
				}
				reads := referenceShapeReader(t, view, referenceShape{sides: settings.sides})
				target := revisionNamed(view, prefill.Namespace, prefill.Status.UpdateRevision)
				allowed, gate, reason := (coordination.PassObservation{}).CheckUpdateStart(t.Context(), reads, view.Service,
					v1beta1.EngineComponent, ptr.To(int32(0)), prefill.Status.CurrentRevision, target, nil, settings.rules,
					workloadtypes.UpdateStrategyRecreatePod, workloadtypes.InFlightStarts{})
				want := fmt.Sprintf("fewer than %d decoder servers with partners (4 desired, %d allowed unavailable)", tc.oldDecoders, 4-tc.oldDecoders)
				if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, want) {
					t.Fatalf("8 prefills and %d decoders serving: allowed=%v, gate=%s, reason=%q, want %q", tc.oldDecoders, allowed, gate, reason, want)
				}
				t.Logf("8 prefills and %d decoders serving: %s held the prefill: %s", tc.oldDecoders, gate, reason)
				held = true
			}
			if _, err := replay.Run(t.Context(), scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			if !held {
				t.Fatal("the walk did not reach the first prefill wait")
			}
		})
	}
}

// TestPrefillDecodeBatchStepWalks replays each walk with the observer on,
// records after every pass the pods, the replicas, the group, the gate's
// answers under the walk's rules, the drain gate's answers under a
// protocol change and the ratio watch's readings, holds the record to
// golden/<scenario>.gates, and holds the walk to its five readings.
func TestPrefillDecodeBatchStepWalks(t *testing.T) {
	for _, walk := range batchStepWalks {
		tc := scenarioNamed(t, walk.name)
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			ticks, gateRecord := replayBatchStepWalk(t, tc, walk)
			holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, gateRecord)
			assertWalkStaged(t, walk.name, walk.shape, walk.protocol, ticks)
		})
	}
}

func init() {
	declareCountedBetweenBatches("TestPrefillDecodeBatchStepWalks", func() []driftRow {
		rows := make([]driftRow, 0, len(batchStepWalks))
		for _, walk := range batchStepWalks {
			rows = append(rows, driftRow{walk: walk.name, knownDrift: walk.shape.knownDrift})
		}
		return rows
	})
}

// replayBatchStepWalk replays one walk with the observer on and returns
// the ticks it read and the gate record; the trace must equal the golden.
func replayBatchStepWalk(t *testing.T, tc loaded, walk batchStepWalk) ([]walkTick, string) {
	t.Helper()
	var out strings.Builder
	var ticks []walkTick
	watch := newRatioWatch(tc.scenario)
	observe := func(view replay.TickView) {
		text, pt, _ := describeTickUnderRules(t, view, walk.shape, batchStepRules, nil)
		out.WriteString(text)
		bt := walkTick{referenceShapeTick: pt, target: map[v1beta1.ComponentType]string{}}
		if view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil {
			bt.runID = view.Service.Status.Rollout.ActiveRun.RunID
		}
		for _, c := range walk.shape.order {
			if ir := view.Replicas[c]; ir != nil {
				bt.target[c] = ir.Status.UpdateRevision
			}
		}
		if walk.protocol {
			text, drains := describeWalkDrains(t, view, walk.shape, batchStepRules)
			out.WriteString(text)
			bt.drains = drains
		}
		for _, f := range watch.Observe(view) {
			fmt.Fprintf(&out, "tick=%d ratio %s: %s\n", view.Tick, f.Class, f.Detail)
		}
		ticks = append(ticks, bt)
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

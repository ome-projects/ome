package isvcreplay_test

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// unplaceableDecodeScenario is the 12 prefill beside 8 decode recreate roll
// whose first decode replacement the scheduler cannot place: the placement
// grace ends the attempt twice, with nothing counted on the decoder's
// retry record, before a node frees.
const unplaceableDecodeScenario = "prefill-decode-recreate-twelve-eight-decode-pod-unplaceable-past-the-grace"

// TestPrefillDecodeUnplaceableDecodeGateProbe holds the batch step to the
// attempt the placement grace ended. On every tick where a decode row reads
// Failed with no retry record standing, the prefill side's next start is
// held under the Ratio gate on decode batch 1 with the Instance named and
// told to start again, and the decoder's own next start, that attempt, is
// admitted; while the attempt is open and the scheduler holds its pod, the
// prefill side's hold names the token. Over the whole run version 2 never
// runs more than the first prefill batch of 2 while no decode Instance
// serves: a reading that settled the batch on the ended attempt let a
// second prefill batch through on each grace cycle.
//
// Cells: coordination/Failed/ratio.batchWait[previousBatch]/before, coordination/Surging/ratio.batchWait[previousBatch]/before, coordination/Surging/member.failed/before
func TestPrefillDecodeUnplaceableDecodeGateProbe(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	var tc loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == unplaceableDecodeScenario {
			tc = candidate
		}
	}
	if tc.name == "" {
		t.Fatalf("scenario %s is not in the corpus", unplaceableDecodeScenario)
	}
	shape := referenceShapeScenarios[unplaceableDecodeScenario]
	var ticks []referenceShapeTick
	endedTicks, heldOpenTicks := 0, 0
	observe := func(view replay.TickView) {
		_, pt := describeReferenceShapeTick(t, view, shape)
		ticks = append(ticks, pt)
		ended, heldOpen := readUnplaceableDecodeTick(t, view, pt)
		endedTicks += ended
		heldOpenTicks += heldOpen
	}
	if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run with the probe on: %v", err)
	}
	if endedTicks < 2 || heldOpenTicks < 3 {
		t.Fatalf("the scenario no longer drives the picture: %d ticks with the attempt ended and nothing recorded, %d with the pod held by the scheduler", endedTicks, heldOpenTicks)
	}
	for _, pt := range ticks {
		if pt.promoted(dec) == 0 && pt.promoted(eng) > 2 {
			t.Errorf("tick %d: version 2 runs %d prefill while no decode Instance serves; the prefill side moved past its first batch on an attempt the grace ended", pt.tick, pt.promoted(eng))
		}
	}
}

// readUnplaceableDecodeTick holds one tick's gate answers to the decode
// rows off the target: an attempt the grace ended with nothing recorded
// (the prefill side waits on it with the Instance named, the decoder's
// own start is admitted) and an open attempt the scheduler holds (the
// prefill side's hold names the token). It returns how many rows of each
// kind the tick showed.
func readUnplaceableDecodeTick(t *testing.T, view replay.TickView, pt referenceShapeTick) (ended, heldOpen int) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	ir := view.Replicas[dec]
	if ir == nil {
		return 0, 0
	}
	target := ir.Status.UpdateRevision
	_, recorded := irprojector.RetryBlockFor(&ir.Status, target)
	for _, row := range ir.Status.InstanceStatuses {
		if row.RunningRevision == target || row.TargetRevision != target {
			continue
		}
		failed := v1beta1convert.InstanceStatusToWorkload(row).Phase == workloadtypes.InstancePhaseFailed
		switch {
		case failed && !recorded:
			ended++
			want := "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving; decoder Instance 0 Unschedulable, starts again)"
			if v, ok := pt.answer(eng, 0); !ok || v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || v.reason != want {
				t.Errorf("tick %d: the prefill side must wait on the decode attempt the grace ended; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
			}
			if v, ok := pt.answer(dec, 0); !ok || !v.allowed {
				t.Errorf("tick %d: the decoder's next start is the ended attempt again and must be admitted; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		case !failed && row.Operation != nil && row.Operation.Waiting == workloadtypes.WaitingReasonUnschedulable:
			heldOpen++
			if v, ok := pt.answer(eng, 0); !ok || v.allowed || !strings.HasSuffix(v.reason, "; decoder Instance 0 Unschedulable)") {
				t.Errorf("tick %d: the prefill side's hold must name the token the open attempt waits on; got allowed=%v reason=%q", pt.tick, v.allowed, v.reason)
			}
		}
	}
	return ended, heldOpen
}

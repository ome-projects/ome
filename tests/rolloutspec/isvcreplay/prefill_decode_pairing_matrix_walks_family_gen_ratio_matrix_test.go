package isvcreplay_test

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// Each rebuild names the Instance that the replica gate admitted on the previous tick.
var pairingMatrixWalksGenRatioMatrix = []pairingMatrixWalk{
	{scenario: "gen-ratio-matrix-eight-eight-recreate-one-slow-decode", engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{1, 1}, unavailable: [2]int32{1, 1}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-fifty", engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{3, 1}, unavailable: [2]int32{3, 1}},
	{scenario: "gen-ratio-matrix-six-two-recreate-six-two-slow-decode-tol-twenty", engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{6, 2}, unavailable: [2]int32{6, 2}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-twenty", engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{3, 1}, unavailable: [2]int32{3, 1}},
	{scenario: "gen-ratio-matrix-six-two-recreate-three-one-slow-engine-tol-twenty", engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{3, 1}, unavailable: [2]int32{3, 1}},
}

func init() {
	pairingMatrixWalks = append(pairingMatrixWalks, pairingMatrixWalksGenRatioMatrix...)
}

func TestRatioMatrixGateEvents(t *testing.T) {
	for _, walk := range pairingMatrixWalksGenRatioMatrix {
		t.Run(walk.scenario, func(t *testing.T) {
			shape := walk.shape()
			observeWalk(t, walk.scenario, func(view replay.TickView) {
				// The gate can emit a reason for each candidate on either side.
				count := 0
				for _, ir := range view.Replicas {
					if ir != nil && ir.Spec.Replicas != nil {
						count += int(*ir.Spec.Replicas)
					}
				}
				events := record.NewFakeRecorder(count)
				shape.startEvents = events
				askPairingMatrixStarts(t, &strings.Builder{}, view, shape, mixedReader(t, view, shape))
				if slices.Contains(drainRecordedReasons(events), coordination.EventReasonRatioGateBypassed) {
					t.Errorf("tick %d: a pod rebuild emitted %s", view.Tick, coordination.EventReasonRatioGateBypassed)
				}
			})
		})
	}
}

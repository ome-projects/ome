package isvcreplay_test

import (
	"fmt"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRecreateUpdatesPublishDrain(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, _ loaded, r *observedReplay) {
		for _, problem := range r.recreateSteps {
			t.Error(problem)
		}
	})
}

func recreateStepFindings(view replay.TickView) []string {
	var findings []string
	for c, ir := range view.Replicas {
		if ir == nil || ir.Status.ObservedGeneration != ir.Generation {
			continue
		}
		lc := ir.Spec.Lifecycle
		if lc == nil || lc.UpdateStrategy == nil || lc.UpdateStrategy.Type != v1beta1.UpdateStrategyRecreatePod {
			continue
		}
		rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
		if err != nil {
			findings = append(findings, fmt.Sprintf("tick %d %s: %v", view.Tick, c, err))
			continue
		}
		for _, row := range rows {
			op := row.Operation
			if op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.Step == types.UpdateStepDrain {
				continue
			}
			// A strategy switch can leave the extra row of an earlier gang surge
			// listed while its replacement pods are being removed.
			if row.RunningRevision == "" && op.Step == types.UpdateStepGangSurgeTarget {
				continue
			}
			findings = append(findings, fmt.Sprintf("tick %d %s Instance %d published Update/%s under RecreatePod, want Update/Drain", view.Tick, c, row.Index, op.Step))
		}
	}
	return findings
}

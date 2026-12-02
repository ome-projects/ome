package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestResizeReadsServiceBoundsAfterProjection(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	s := strings.ReplaceAll(e.serviceWalk(), "externalScaler: true", "externalScaler: false")
	s = strings.Replace(s, "replica.scale", "spec.replicas[down]", 1)
	views := recreateViews(t, s+"  - tick: 3\n")
	native := e.workloadViews(t, e.workloadWalk())
	before := workloadReading(native[0])
	before.desired = e.to
	if got := e.serviceReading(t, views[1]); got != before {
		t.Errorf("the service projected the new count with %+v, want %+v", got, before)
	}
	if got, want := e.serviceReading(t, views[2]), workloadReading(native[1]); got != want {
		t.Errorf("after the workload read the projection, service %+v, workload %+v", got, want)
	}
}

func TestResizeOnlyKeepsCapacityThatCanServeDuringARebuild(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		serving, held, wantDelete bool
	}{
		{"serving extra", true, false, false},
		{"unserving extra", false, false, true},
		{"held rebuild", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := resizePlan{ComponentPlan: types.ComponentPlan{Instances: []types.InstancePlan{{Index: 0}}}}
			observed := types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{{
				Index: 0, Phase: types.InstancePhaseUpdating, TargetRevision: "new",
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain},
			}}}
			if tc.held {
				observed.RetryBlocks = []types.RetryBlock{{TargetRevision: "new", State: types.RetryBlockHeld}}
			}
			m := member{workloadResize: true, rows: []rowState{{index: 0}, {index: 1, phase: v1beta1.OMENativeInstanceReady}},
				pods: []podState{{index: 0}, {index: 1, serving: tc.serving}}}
			plan.waitForRebuild = m.waitsForRebuild(plan.ComponentPlan, observed)
			m.retireResizeRows(plan)
			row := m.row(1)
			if row == nil || (row.phase == v1beta1.OMENativeInstanceDeleting) != tc.wantDelete {
				t.Fatalf("extra Instance at index 1: %+v, want deleting=%t", row, tc.wantDelete)
			}
		})
	}
}

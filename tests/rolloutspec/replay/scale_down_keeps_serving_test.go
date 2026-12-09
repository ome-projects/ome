package replay_test

import (
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestScaleDownKeepsTheGangThatStillServes(t *testing.T) {
	for _, test := range []struct {
		walk   string
		retire int32
	}{
		{"two-gangs-scale-to-one-leader-evicted-in-the-same-pass", 0},
		{"two-gangs-scale-to-one-leader-evicted-a-pass-later", 1},
	} {
		t.Run(test.walk, func(t *testing.T) {
			var retiring []int32
			observeWalk(t, test.walk, func(view replay.TickView) {
				if view.Tick != 2 {
					return
				}
				for _, row := range view.Rows {
					if row.Operation != nil && row.Operation.Type == types.InstanceOperationDelete {
						retiring = append(retiring, row.Index)
					}
				}
			})
			if !slices.Equal(retiring, []int32{test.retire}) {
				t.Errorf("on the scale-down pass OME retired gangs %v, want only gang %d", retiring, test.retire)
			}
		})
	}
}

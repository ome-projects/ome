// The gen-scale-moments family's rows of the table, written from the walks' facts.

package replay_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The ceiling allows surge above the larger count. The serving minimum uses
// the smaller count minus maxUnavailable, resolved on the new count.

// Eight or sixteen single-pod Instances.
var rollBudgetScenariosGenScaleMomentsEngines = []rollBudget{
	{"eight-engines-surge-one-scaled-to-twelve-at-the-first-new-pod", 13, 8},
	{"eight-engines-surge-one-scaled-to-seven-at-the-first-drain", 9, 7},
	{"eight-engines-surge-one-scaled-to-seven-after-the-next-surge-starts", 9, 7},
	{"sixteen-engines-in-place-only-two-scaled-to-twenty-four-with-one-left", 24, 14},
	{"sixteen-engines-in-place-only-two-scaled-to-twenty-four-as-the-roll-ends", 24, 14},
	{"sixteen-engines-surge-ten-percent-scaled-to-twenty-four-at-the-first-drain", 27, 16},
	{"sixteen-engines-surge-ten-percent-scaled-to-twenty-four-after-the-first-drain", 27, 16},
	{"sixteen-engines-recreate-ten-percent-scaled-to-fourteen-at-the-first-new-pod", 16, 12},
	{"eight-engines-surge-two-scaled-to-six-with-one-left", 10, 6},
	{"eight-engines-surge-two-scaled-to-six-as-the-roll-ends", 10, 6},
	{"eight-engines-in-place-only-a-quarter-scaled-to-four-with-one-left", 8, 3},
	{"eight-engines-in-place-only-a-quarter-scaled-to-four-as-the-roll-ends", 8, 3},
}

// Four gangs of a leader and one worker. The counts are gangs.
var rollBudgetScenariosGenScaleMomentsGangs = []rollBudget{
	{"four-gangs-of-two-in-place-one-scaled-to-two-at-the-first-drain", 4, 1},
	{"four-gangs-of-two-in-place-a-quarter-scaled-to-two-at-the-first-new-pod", 4, 1},
	{"four-gangs-of-two-in-place-one-scaled-to-six-at-the-first-drain", 6, 3},
	{"four-gangs-of-two-in-place-one-scaled-to-six-the-rebuilt-gang-serves-first", 6, 3},
	{"four-gangs-of-two-in-place-only-one-scaled-to-six-at-the-first-drain", 6, 3},
	{"four-gangs-of-two-in-place-only-one-scaled-to-six-the-rebuilt-gang-serves-first", 6, 3},
	{"four-gangs-of-two-in-place-only-one-scaled-to-three-at-the-first-drain", 4, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetGenScaleMomentsGroups...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenScaleMomentsEngines...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenScaleMomentsGangs...)
}

var rollBudgetGenScaleMomentsGroups = []rollBudget{
	{"gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-finished", 24, 12},
	{"gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-one-left", 24, 12},
	{"gen-scale-moments-instance-canary-16-recreate-10pct-to-8-after-stable", 16, 7},
	{"gen-scale-moments-instance-canary-16-surge-10pct-to-24-after-stable", 27, 16},
	{"gen-scale-moments-instance-canary-8-in-place-2-to-4-after-stable", 8, 2},
	{"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-second-split", 8, 4},
	{"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-pause-expired", 8, 4},
	{"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-timer-first", 8, 4},
	{"gen-scale-moments-instance-canary-8-recreate-2-to-12-after-stable", 12, 6},
	{"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-second-split", 8, 4},
	{"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-pause-expired", 8, 4},
	{"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-timer-first", 8, 4},
	{"gen-scale-moments-instance-canary-8-surge-1-to-12-after-stable", 13, 8},
	{"gen-scale-moments-instance-canary-8-surge-1-to-4-after-stable", 9, 4},
	{"gen-scale-moments-instance-canary-8-surge-1-to-4-second-split", 9, 4},
	{"gen-scale-moments-instance-canary-8-surge-1-to-4-pause-expired", 9, 4},
	{"gen-scale-moments-instance-canary-8-surge-1-to-4-timer-first", 9, 4},
	{"gen-scale-moments-instance-canary-8-surge-1-to-7-after-stable", 9, 7},
	{"gen-scale-moments-instance-canary-8-surge-1-to-7-second-split", 9, 7},
	{"gen-scale-moments-instance-canary-8-surge-1-to-7-pause-expired", 9, 7},
	{"gen-scale-moments-instance-canary-8-surge-1-to-7-timer-first", 9, 7},
}

// A surge keeps the old engine serving until the replacement is Ready.
// A separate delete operation drains engines removed by the resize.
func TestGenScaleMomentsSurgeKeepsServing(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !strings.HasPrefix(tc.name, "gen-scale-moments-instance-canary-") ||
			tc.scenario.Initial.Spec.Strategy != string(types.UpdateStrategySurgeThenDrain) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			started := map[int32]bool{}
			observe := func(view replay.TickView) {
				for _, row := range view.Rows {
					if row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
						continue
					}
					started[row.Index] = true
					if !slices.ContainsFunc(view.Pods[row.Index], podreadiness.ReadyAndServing) {
						t.Errorf("tick %d drained engine %d before a replacement served", view.Tick, row.Index)
					}
				}
			}
			if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			if len(started) == 0 {
				t.Fatal("the push started no surge replacement")
			}
			t.Logf("%d engines kept serving during replacement", len(started))
		})
	}
}

package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Four engines share one unavailable slot. A moving engine starts its copy before it leaves service.
var plainOperationWalksGenMigratePush = []plainWalk{
	{
		name:   "gen-migrate-service-recreate-copy-and-push-on-the-same-tick",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}},
	},
	{
		name:   "gen-migrate-service-recreate-push-while-the-copy-starts",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}},
	},
	{
		name:   "gen-migrate-service-recreate-push-before-the-source-is-removed",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}},
	},
	{
		name:   "gen-migrate-service-recreate-copy-after-the-first-rebuild",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}},
	},
	{
		name:   "gen-migrate-service-recreate-copy-after-the-fourth-rebuild",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}},
	},
}

func init() {
	plainOperationWalks = append(plainOperationWalks, plainOperationWalksGenMigratePush...)
}

// A service citation belongs to the group phase in which its event is observed.
func TestGroupedMoveCitationsMatchTheServicePass(t *testing.T) {
	cells := rolloutCitationCells(t)
	for _, walk := range plainOperationWalksGenMigratePush {
		t.Run(walk.name, func(t *testing.T) {
			tc := scenarioNamed(t, walk.name)
			reader := newServiceTraceReader(tc)
			if _, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe}); err != nil {
				t.Fatal(err)
			}
			facts := reader.finish()
			for _, name := range tc.scenario.Cells {
				cite, ok := cells[name]
				if !ok {
					t.Fatalf("unknown service citation %s", name)
				}
				if _, shown := cite.read(facts); !shown {
					t.Errorf("no service pass shows %s", name)
				}
			}
		})
	}
}

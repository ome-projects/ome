package isvcreplay_test

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Each member keeps its starting pod count under the strategy and budgets its service declares.
var plainOperationWalksGenRuntimeEdits = []plainWalk{
	{
		name:   "gen-runtime-edits-four-engines-in-place-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyInPlaceIfPossible, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
	{
		name:   "gen-runtime-edits-four-engines-recreate-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
	{
		name:   "gen-runtime-edits-four-engines-surge-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategySurgeThenDrain, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
	{
		name:   "gen-runtime-edits-three-three-ratio-recreate-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}, v1beta1.DecoderComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}},
	},
	{
		name:   "gen-runtime-edits-three-three-rolling-recreate-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}, v1beta1.DecoderComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}},
	},
	{
		name:   "gen-runtime-edits-three-three-rolling-surge-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategySurgeThenDrain, "1", "0"}, v1beta1.DecoderComponent: {workloadtypes.UpdateStrategySurgeThenDrain, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}},
	},
	{
		name:   "gen-runtime-edits-three-three-sequential-in-place-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyInPlaceIfPossible, "0", "1"}, v1beta1.DecoderComponent: {workloadtypes.UpdateStrategyInPlaceIfPossible, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}},
	},
	{
		name:   "gen-runtime-edits-three-three-sequential-recreate-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}, v1beta1.DecoderComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}},
	},
	{
		name:   "gen-runtime-edits-two-gangs-in-place-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyInPlaceIfPossible, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
	{
		name:   "gen-runtime-edits-two-gangs-recreate-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategyRecreatePod, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
	{
		name:   "gen-runtime-edits-two-gangs-surge-stand-still-after-a-refused-edit",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {workloadtypes.UpdateStrategySurgeThenDrain, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}},
	},
}

func init() {
	plainOperationWalks = append(plainOperationWalks, plainOperationWalksGenRuntimeEdits...)
}

func TestRefusedRuntimeEditWalksKeepTheirDeclaredStrategyAndPods(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !strings.HasPrefix(tc.name, "gen-runtime-edits-") || !strings.HasSuffix(tc.name, "-stand-still-after-a-refused-edit") {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			walk := refusedRuntimeWalkRow(t, tc.name)
			perInstance := map[v1beta1.ComponentType]int32{}
			for comp, cs := range tc.scenario.Initial.Service.Components {
				perInstance[v1beta1.ComponentType(comp)] = 1 + cs.Workers
			}
			observeWalk(t, walk.name, func(view replay.TickView) {
				checkServiceSettled(t, view, perInstance)
				checkRefusedRuntimeStrategies(t, view, walk)
			})
		})
	}
}

func checkRefusedRuntimeStrategies(t *testing.T, view replay.TickView, walk plainWalk) {
	t.Helper()
	if len(walk.sides) != len(view.Replicas) {
		t.Fatalf("tick %d: the service has %d components and its strategy table names %d", view.Tick, len(view.Replicas), len(walk.sides))
	}
	for c, want := range walk.sides {
		ir := view.Replicas[c]
		if ir == nil {
			t.Fatalf("tick %d: the service has no replica for %s", view.Tick, c)
		}
		strategy, ok := declaredStrategy(ir)
		if !ok || strategy.RollingUpdate == nil {
			t.Fatalf("tick %d: %s needs its declared update strategy and budgets", view.Tick, c)
		}
		budgets := strategy.RollingUpdate
		if string(strategy.Type) != string(want.strategy) || budgets.MaxSurge.String() != want.maxSurge ||
			budgets.MaxUnavailable.String() != want.maxUnavailable {
			t.Errorf("tick %d: %s has strategy %s and budgets %s/%s, want %s and %s/%s",
				view.Tick, c, strategy.Type, budgets.MaxSurge, budgets.MaxUnavailable,
				want.strategy, want.maxSurge, want.maxUnavailable)
		}
	}
}

func refusedRuntimeWalkRow(t *testing.T, name string) plainWalk {
	t.Helper()
	if !slices.Contains(settledEndScenarios, name) {
		t.Fatalf("%s needs a row in the service end check", name)
	}
	i := slices.IndexFunc(plainOperationWalks, func(w plainWalk) bool { return w.name == name })
	if i < 0 {
		t.Fatalf("%s needs a row with its strategy and budgets", name)
	}
	return plainOperationWalks[i]
}

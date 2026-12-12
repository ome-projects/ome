package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The gen-competing-gang family's held-then-placed walks register for
// the shared start-gate probe: one engine side, the case's strategy
// and one gang down. Every staged start needs the replica's own
// admission on the tick before.
var oneComponentStartGateWalksGenCompetingGang = []oneComponentStartGateWalk{
	{name: "gen-competing-gang-three-gangs-four-pods-in-place-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-three-gangs-four-pods-recreate-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-three-gangs-two-pods-in-place-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-three-gangs-two-pods-recreate-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-eight-pods-in-place-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-eight-pods-in-place-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-eight-pods-recreate-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-eight-pods-recreate-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-four-pods-in-place-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-four-pods-in-place-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-four-pods-recreate-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-four-pods-recreate-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-two-pods-in-place-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-two-pods-in-place-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-two-pods-recreate-first-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-competing-gang-two-gangs-two-pods-recreate-second-held-placed-no-group", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
}

func init() {
	oneComponentStartGateWalks = append(oneComponentStartGateWalks, oneComponentStartGateWalksGenCompetingGang...)
}

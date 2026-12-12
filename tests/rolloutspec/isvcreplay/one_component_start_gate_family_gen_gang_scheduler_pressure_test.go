package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Every staged start of these walks follows the admission its own replica gave on the pass before.
var oneComponentStartGateWalksGenGangSchedulerPressure = []oneComponentStartGateWalk{
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-forming", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-2-quota-fits", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-cordon-waits", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-push", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-quota-fits", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-draining", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-forming", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-cordon-waits", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-draining", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-draining", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-forming", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-push", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
	{name: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-forming", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, budget: intstr.FromInt32(1)},
}

func init() {
	oneComponentStartGateWalks = append(oneComponentStartGateWalks, oneComponentStartGateWalksGenGangSchedulerPressure...)
}

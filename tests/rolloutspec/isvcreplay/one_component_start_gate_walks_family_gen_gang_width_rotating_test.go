package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The rotating-loss service walks of the gen-gang-width family, read by the
// one-component start-gate probe: three engine gangs of one leader and seven
// or fifteen workers, rolled one gang at a time under RecreatePod with
// maxUnavailable 1 and no rollout group.
var oneComponentStartGateWalksGenGangWidthRotating = []oneComponentStartGateWalk{
	{name: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-service-policy-none", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-service-policy-none", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-service-policy-none", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-service-policy-none", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-run-completes", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
}

func init() {
	oneComponentStartGateWalks = append(oneComponentStartGateWalks, oneComponentStartGateWalksGenGangWidthRotating...)
}

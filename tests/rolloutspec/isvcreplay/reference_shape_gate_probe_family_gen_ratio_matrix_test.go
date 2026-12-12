package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Each shape uses the side budgets and ratio tolerance from its service.
var (
	recreateOneGenRatioMatrix = referenceShapeSide{
		strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1),
	}
	recreateTwoGenRatioMatrix = referenceShapeSide{
		strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(2),
	}
	recreateThreeGenRatioMatrix = referenceShapeSide{
		strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(3),
	}
	recreateSixGenRatioMatrix = referenceShapeSide{
		strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(6),
	}
	pairGenRatioMatrix            = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	shapeEightEightGenRatioMatrix = referenceShape{
		rules: chartRules(),
		order: pairGenRatioMatrix,
		sides: map[v1beta1.ComponentType]referenceShapeSide{
			v1beta1.EngineComponent:  recreateOneGenRatioMatrix,
			v1beta1.DecoderComponent: recreateOneGenRatioMatrix,
		},
		tolerance: 10,
	}
	shapeSixTwoTolTwentyGenRatioMatrix = referenceShape{
		rules: chartRules(),
		order: pairGenRatioMatrix,
		sides: map[v1beta1.ComponentType]referenceShapeSide{
			v1beta1.EngineComponent:  recreateThreeGenRatioMatrix,
			v1beta1.DecoderComponent: recreateOneGenRatioMatrix,
		},
		tolerance: 20,
	}
	shapeSixTwoTolFiftyGenRatioMatrix = referenceShape{
		rules: chartRules(),
		order: pairGenRatioMatrix,
		sides: map[v1beta1.ComponentType]referenceShapeSide{
			v1beta1.EngineComponent:  recreateThreeGenRatioMatrix,
			v1beta1.DecoderComponent: recreateOneGenRatioMatrix,
		},
		tolerance: 50,
	}
	shapeSixTwoSixTwoGenRatioMatrix = referenceShape{
		rules: chartRules(),
		order: pairGenRatioMatrix,
		sides: map[v1beta1.ComponentType]referenceShapeSide{
			v1beta1.EngineComponent:  recreateSixGenRatioMatrix,
			v1beta1.DecoderComponent: recreateTwoGenRatioMatrix,
		},
		tolerance: 20,
	}
)

func init() {
	referenceShapeWalks = append(referenceShapeWalks, []referenceShapeWalk{
		{name: "gen-ratio-matrix-eight-eight-recreate-one-slow-decode", shape: shapeEightEightGenRatioMatrix},
		{name: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-twenty", shape: shapeSixTwoTolTwentyGenRatioMatrix},
		{name: "gen-ratio-matrix-six-two-recreate-three-one-slow-engine-tol-twenty", shape: shapeSixTwoTolTwentyGenRatioMatrix},
		{name: "gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-fifty", shape: shapeSixTwoTolFiftyGenRatioMatrix},
		{name: "gen-ratio-matrix-six-two-recreate-six-two-slow-decode-tol-twenty", shape: shapeSixTwoSixTwoGenRatioMatrix},
	}...)
}

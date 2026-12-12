// The gen-reference-shape-changes family's rows of the table, written from the walks' facts.

package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The reference-shape walks whose prefill and decode sides roll in one
// group: each side's strategy and budget and the group's tolerance, so the
// gate probe can read every start against the gate and the serving band
// between batches.
var referenceShapeWalksGenReferenceShapeChanges = []referenceShapeWalk{
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-prefill-scaled-down-to-four",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-prefill-scaled-down-to-four-the-manager-restarted-while-settling",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-prefill-scaled-up-to-six",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-five-five-with-two-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-one-one-one-with-one-router-prefill-scaled-up-to-two",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-one-one-one-with-one-router-prefill-scaled-up-to-two-the-manager-restarted-while-settling",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-one-one-one-with-one-router-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-one-one-one-with-one-router-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain100-one-one-one-with-one-router-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-prefill-scaled-down-to-eleven",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-prefill-scaled-up-to-thirteen",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-rollback-at-the-first-new-pod-the-manager-restarted-while-settling",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-drain20-twelve-eight-with-eight-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("20%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-prefill-scaled-down-to-five",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-prefill-scaled-up-to-seven",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-push-the-manager-restarted-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-bluegreen-ratio-surge100-six-four-with-two-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("100%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-prefill-scaled-down-to-eleven",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-prefill-scaled-down-to-eleven-the-manager-restarted-while-settling",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-prefill-scaled-up-to-thirteen",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-rollback-from-a-held-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-drain10-twelve-eight-with-four-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-prefill-scaled-down-to-eleven",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-prefill-scaled-up-to-thirteen",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-even-twelve-twelve-with-four-routers-runtime-edit-the-manager-restarted-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-prefill-scaled-down-to-eleven",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-prefill-scaled-up-to-thirteen",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-prefill-scaled-up-to-thirteen-the-manager-restarted-while-settling",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-push",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-rollback-at-the-first-new-pod",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
	{
		name: "reference-prefill-decode-ratio-surge10-twelve-eight-with-four-routers-runtime-edit",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.DecoderComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")},
				v1beta1.RouterComponent:  {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance: 20,
		},
	},
}

func init() {
	referenceShapeWalks = append(referenceShapeWalks, referenceShapeWalksGenReferenceShapeChanges...)
}

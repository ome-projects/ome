// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The crash walks of the family whose group lists the engine alone, under
// a blueGreen group and under a rolling group: the engine's strategy and
// its budget of one. The gate probe reads every start of a serving
// Instance against the gate's answer on the tick before; the group has one
// side, so no serving band is read. The broken Instance serves nothing
// when its replacement begins, so the gate does not count it.
var referenceShapeWalksGenCrashloopGroup = []referenceShapeWalk{
	{
		name: "four-engines-bluegreen-drain-first-one-highest-engine-crash-as-the-push-lands",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-bluegreen-drain-first-one-highest-engine-crash-once-the-roll-runs",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-bluegreen-surge-one-highest-engine-crash-as-the-push-lands",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-bluegreen-surge-one-highest-engine-crash-once-the-roll-runs",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-rolling-drain-first-one-highest-engine-crash-as-the-push-lands",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-rolling-drain-first-one-highest-engine-crash-once-the-roll-runs",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-rolling-surge-one-highest-engine-crash-as-the-push-lands",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
	{
		name: "four-engines-rolling-surge-one-highest-engine-crash-once-the-roll-runs",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: {strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)}},
			order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		},
	},
}

func init() {
	referenceShapeWalks = append(referenceShapeWalks, referenceShapeWalksGenCrashloopGroup...)
}

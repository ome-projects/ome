package isvcreplay_test

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The gate must admit each replacement on the preceding tick, including a router behind eight engines.
var (
	surgeGenFaultGroups  = referenceShapeSide{strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)}
	engineGenFaultGroups = referenceShape{
		order: []v1beta1.ComponentType{v1beta1.EngineComponent},
		sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: surgeGenFaultGroups},
	}
	chainGenFaultGroups = referenceShape{
		order: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent},
		sides: map[v1beta1.ComponentType]referenceShapeSide{
			v1beta1.EngineComponent: surgeGenFaultGroups,
			v1beta1.RouterComponent: surgeGenFaultGroups,
		},
	}
)

func init() {
	referenceShapeWalks = append(referenceShapeWalks, []referenceShapeWalk{
		{name: "gen-fault-groups-eight-rolling-writer-between-writes", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-rolling-writer-first-write", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-rolling-writer-after-open", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-rolling-writer-every-write", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-bluegreen-writer-between-writes", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-bluegreen-writer-first-write", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-bluegreen-writer-after-open", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-eight-bluegreen-writer-every-write", shape: engineGenFaultGroups},
		{name: "gen-fault-groups-engine-then-router-writer-between-writes", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-engine-then-router-writer-first-write", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-engine-then-router-writer-after-open", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-engine-then-router-writer-every-write", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-router-alone-writer-between-writes", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-router-alone-writer-first-write", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-router-alone-writer-after-open", shape: chainGenFaultGroups},
		{name: "gen-fault-groups-router-alone-writer-every-write", shape: chainGenFaultGroups},
	}...)
}

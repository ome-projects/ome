// Rows of the table for the gen-crashloop-group walks, written from the walks' facts.

package isvcreplay_test

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The crash walks whose group lists both sides: a prefill Instance broken
// on version 1 as version 2 is pushed on both sides, or one pass after the
// roll's first start, under a blueGreen group, a rolling group and a
// rolling group with a ratio band. Each row names each side's strategy and
// its own budget of one. The tolerance is the group's band or the default
// of 5 where it names none, and the drift is the one the record shows
// between batches. The broken Instance serves nothing, so the
// gate does not count its replacement as a start and the probe does not
// read it; every start of a serving Instance is held to the gate's answer.
var batchStepWalksGenCrashloopGroup = []batchStepWalk{
	{
		name: "four-four-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 25,
		},
	},
	{
		name: "four-four-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 25,
		},
	},
	{
		name: "four-four-ratio-surge-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 25,
		},
	},
	{
		name: "four-four-ratio-surge-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 25,
		},
	},
	{
		name: "four-four-rolling-drain-first-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-rolling-drain-first-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-rolling-surge-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "four-four-rolling-surge-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 3 ticks, at worst 1 of 4 prefill beside 2 of 4 decode, 25 points off",
		},
	},
	{
		name: "three-three-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 2 ticks, at worst 1 of 3 prefill beside 2 of 3 decode, 33.3 points off",
		},
	},
	{
		name: "three-three-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 2 ticks, at worst 1 of 3 prefill beside 2 of 3 decode, 33.3 points off",
		},
	},
	{
		name: "three-three-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 50,
		},
	},
	{
		name: "three-three-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 50,
		},
	},
	{
		name: "two-two-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 1 ticks, at worst 1 of 2 prefill beside 2 of 2 decode, 50 points off",
		},
	},
	{
		name: "two-two-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's: between batches version 2 reads outside tolerance 5 on 1 ticks, at worst 1 of 2 prefill beside 2 of 2 decode, 50 points off",
		},
	},
	{
		name: "two-two-ratio-surge-one-highest-prefill-crash-as-the-push-lands",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 50,
		},
	},
	{
		name: "two-two-ratio-surge-one-highest-prefill-crash-once-the-roll-runs",
		shape: referenceShape{
			sides:     map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 50,
		},
	},
}

func init() {
	batchStepWalks = append(batchStepWalks, batchStepWalksGenCrashloopGroup...)
}

// Rows of the table for the gen-pd-reference-walks group, written from the walks' facts.

package isvcreplay_test

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The reference walks: the six reference prefill/decode shapes through five
// update paths, with both roll rules (the ratio rule on, the decoder named
// to move first) and with neither, then a scale, a pause and a third
// version on 12:8 and 30:10 under RecreatePod and SurgeThenDrain. Both
// sides share one strategy and one budget. Every group names maintainRatio
// tolerance 20. The drift the record shows between batches is named where
// there is one.
var keepRatioWalksGenPdReferenceWalks = []keepRatioWalk{
	{
		name: "eight-eight-recreate-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-eight-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-eight-surge-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-eight-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-eight-in-place-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-eight-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-eight-bluegreen-recreate-twenty-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 8 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 0 of 8 prefill beside 2 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-eight-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-eight-bluegreen-surge-whole-fleet-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 8 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 0 of 8 prefill beside 2 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-eight-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 12 of 12 prefill beside 6 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-surge-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 12 of 12 prefill beside 6 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-in-place-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off and an in-place side leaves the batch step off, so the new-revision lockstep paces the sides: a side may stand ahead of its peer's share by the tolerance of its own count, one Instance at least, which on a small side is more than 20 points: between batches version 2 reads outside tolerance 20 on 1 tick, at worst 10 of 12 prefill beside 5 of 8 decode, 20.8 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-bluegreen-recreate-twenty-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 8 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 0 of 12 prefill beside 2 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-bluegreen-surge-whole-fleet-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 8 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 0 of 12 prefill beside 2 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twenty-four-eight-recreate-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twenty-four-eight-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twenty-four-eight-surge-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twenty-four-eight-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twenty-four-eight-in-place-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twenty-four-eight-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twenty-four-eight-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twenty-four-eight-bluegreen-surge-whole-fleet-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 8 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 0 of 24 prefill beside 2 of 8 decode, 25 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twenty-four-eight-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "thirty-ten-recreate-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "thirty-ten-surge-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "thirty-ten-in-place-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "thirty-ten-bluegreen-recreate-twenty-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "thirty-ten-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "six-two-recreate-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 6 prefill beside 1 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "six-two-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 2 of 6 prefill beside 2 of 2 decode, 66.7 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "six-two-surge-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 6 prefill beside 1 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "six-two-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 2 of 6 prefill beside 2 of 2 decode, 66.7 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "six-two-in-place-ten-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 6 prefill beside 1 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "six-two-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off and an in-place side leaves the batch step off, so the new-revision lockstep paces the sides: a side may stand ahead of its peer's share by the tolerance of its own count, one Instance at least, which on a small side is more than 20 points: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 6 prefill beside 1 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "six-two-bluegreen-recreate-twenty-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 0 of 6 prefill beside 1 of 2 decode, 50 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "six-two-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 1 tick, at worst 4 of 6 prefill beside 2 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "six-two-bluegreen-surge-whole-fleet-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 0 of 6 prefill beside 1 of 2 decode, 50 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "six-two-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 1 tick, at worst 4 of 6 prefill beside 2 of 2 decode, 33.3 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-two-recreate-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 6 ticks, at worst 2 of 8 prefill beside 2 of 2 decode, 75 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-two-surge-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 6 ticks, at worst 2 of 8 prefill beside 2 of 2 decode, 75 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-two-in-place-ten-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyInPlaceIfPossible, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off and an in-place side leaves the batch step off, so the new-revision lockstep paces the sides: a side may stand ahead of its peer's share by the tolerance of its own count, one Instance at least, which on a small side is more than 20 points: between batches version 2 reads outside tolerance 20 on 4 ticks, at worst 1 of 8 prefill beside 1 of 2 decode, 37.5 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-two-bluegreen-recreate-twenty-percent-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 8 prefill beside 1 of 2 decode, 37.5 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-two-bluegreen-recreate-twenty-percent-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "20%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 3 ticks, at worst 4 of 8 prefill beside 2 of 2 decode, 50 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "eight-two-bluegreen-surge-whole-fleet-both-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, the decided behaviour of coordination/Surging/ratio.batchWait[firstSide]/before, where the first side's slice of a batch moves before the other side's; the plan keeps every picture within the rule's allowance of one step in Instances, and one step on a side of 2 decode Instances is more than 20 points of its share: between batches version 2 reads outside tolerance 20 on 2 ticks, at worst 1 of 8 prefill beside 1 of 2 decode, 37.5 points off",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "eight-two-bluegreen-surge-whole-fleet-no-rules",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "100%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the ratio rule is off, so each side walks its own step and the sides' steps are not the fleet line; both sides start a batch together once every side's previous batch serves, the decided behaviour of coordination/Surging/ratio.batchWait[previousBatch]/before, and the side with fewer batches finishes first: between batches version 2 reads outside tolerance 20 on 3 ticks, at worst 4 of 8 prefill beside 2 of 2 decode, 50 points off",
		},
		rules:    keepRatioRules(false, ""),
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-ten-percent-both-rules-both-scaled-up-at-batch-two",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "The two sides finish their batches at different times. Between batches the shares serving version 2 differ by more than 20 percentage points on 2 ticks. On tick 20, 13 of 15 prefill engines and 6 of 10 decoders serve version 2.",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-ten-percent-both-rules-paused-at-the-first-new-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-ten-percent-both-rules-third-version-at-the-last-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-surge-ten-percent-both-rules-both-scaled-up-at-batch-two",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-surge-ten-percent-both-rules-paused-at-the-first-new-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "twelve-eight-surge-ten-percent-both-rules-third-version-at-the-last-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-recreate-ten-percent-both-rules-prefill-scaled-up-at-batch-two",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-recreate-ten-percent-both-rules-paused-at-the-first-new-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-recreate-ten-percent-both-rules-third-version-at-the-last-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategyRecreatePod, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-surge-ten-percent-both-rules-prefill-scaled-up-at-batch-two",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-surge-ten-percent-both-rules-paused-at-the-first-new-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
	{
		name: "thirty-ten-surge-ten-percent-both-rules-third-version-at-the-last-pod",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%"), v1beta1.DecoderComponent: keepRatioSide(workloadtypes.UpdateStrategySurgeThenDrain, "10%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "",
		},
		rules:    keepRatioRules(true, v1beta1.DecoderComponent),
		protocol: false,
	},
}

func init() {
	keepRatioWalks = append(keepRatioWalks, keepRatioWalksGenPdReferenceWalks...)
}

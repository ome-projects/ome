// Rows of the table for the gen-pd-batch walks, written from the walks' facts.

package isvcreplay_test

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The batch-step walks: each side's strategy and own budget, the group's
// tolerance (the default of 5 where the group names none), whether the push
// changes the pairing protocol, and the drift the record shows between
// batches where there is one.
var batchStepWalksGenPdBatch = []batchStepWalk{
	{
		name: "eight-four-recreate-and-surge-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 6 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-and-surge-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 6 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-and-surge-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-and-surge-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-and-surge-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-and-surge-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-and-surge-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-fifty-percent-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 2 of 4 decode beside 0 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-three-and-one-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-recreate-two-and-one-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-and-recreate-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-and-recreate-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-and-recreate-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-and-recreate-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-and-recreate-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-and-recreate-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-and-recreate-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-both-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 7 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-both-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 7 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-both-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-both-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 2 of 4 decode beside 2 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "eight-four-surge-both-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-both-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-both-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "eight-four-surge-both-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 8 ticks: at worst 1 of 4 decode beside 0 of 8 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-and-surge-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 2 of 6 prefill, 16.7 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-and-surge-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 2 of 6 prefill, 16.7 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-and-surge-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 2 of 2 decode beside 4 of 6 prefill, 33.3 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 2 of 2 decode beside 4 of 6 prefill, 33.3 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-and-surge-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-and-surge-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-and-surge-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-and-surge-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-fifty-percent-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-prefill-to-eight-at-the-first-new-pod-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 2 decode beside 4 of 8 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-prefill-to-eight-at-the-first-new-pod-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "The two sides finish their batches at different times. Between batches the shares serving version 2 differ by more than 5 percentage points on 2 ticks. On tick 11, 5 of 8 prefill engines and 2 of 2 decoders serve version 2.",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-rolled-back-at-the-first-serve-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "after the push back to version 1 the one decode pod that reached version 2 is the only pod off the target, so while it is rebuilt version 1 stands at 6 of 6 prefill beside 1 of 2 decode on 2 ticks, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-rolled-back-at-the-first-serve-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "after the push back to version 1 the one decode pod that reached version 2 is the only pod off the target, so while it is rebuilt version 1 stands at 6 of 6 prefill beside 1 of 2 decode on 2 ticks, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-rolled-back-at-the-first-serve-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "after the push back to version 1 the one decode pod that reached version 2 is the only pod off the target, so while it is rebuilt version 1 stands at 6 of 6 prefill beside 1 of 2 decode on 2 ticks, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-rolled-back-at-the-first-serve-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "after the push back to version 1 the one decode pod that reached version 2 is the only pod off the target, so while it is rebuilt version 1 stands at 6 of 6 prefill beside 1 of 2 decode on 2 ticks, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-two-surging-routers-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-three-and-one-two-surging-routers-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"), v1beta1.RouterComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5; on 1 of those ticks the prefill side stands a batch ahead instead, while the drain gate keeps a decode pod of the old protocol for the old prefill pods",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5; on 1 of those ticks the prefill side stands a batch ahead instead, while the drain gate keeps a decode pod of the old protocol for the old prefill pods",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5; on 1 of those ticks the prefill side stands a batch ahead instead, while the drain gate keeps a decode pod of the old protocol for the old prefill pods",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-protocol-change-both-slow",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-two-and-one-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-version-three-at-the-first-serve-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "after the second push the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 3 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-version-three-at-the-first-serve-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "after the second push the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 3 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-version-three-at-the-first-serve-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "after the second push the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 3 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-recreate-version-three-at-the-first-serve-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "after the second push the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 3 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-and-recreate-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-and-recreate-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-and-recreate-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-and-recreate-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-and-recreate-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-and-recreate-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-and-recreate-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-both-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 2 of 6 prefill, 16.7 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-both-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 2 of 6 prefill, 16.7 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-both-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 2 of 2 decode beside 4 of 6 prefill, 33.3 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-both-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 1 tick: at worst 2 of 2 decode beside 4 of 6 prefill, 33.3 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "six-two-surge-both-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-both-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 2 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-both-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "six-two-surge-both-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "2"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "1")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 1 of 2 decode beside 0 of 6 prefill, 50 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-and-surge-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-recreate-and-surge-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-recreate-and-surge-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-recreate-and-surge-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-and-surge-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-and-surge-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-recreate-and-surge-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-and-recreate-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-and-recreate-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-and-recreate-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-and-recreate-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-and-recreate-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-and-recreate-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-and-recreate-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-both-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-both-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-both-ratio-twenty-protocol-change-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-both-ratio-twenty-protocol-change-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 3 ticks: at worst 4 of 8 decode beside 3 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: true,
	},
	{
		name: "twelve-eight-surge-both-ratio-twenty-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-both-ratio-twenty-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  20,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 20",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-both-slow-decode",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
	{
		name: "twelve-eight-surge-both-slow-prefill",
		shape: referenceShape{
			sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%"), v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategySurgeThenDrain, "50%")},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the decode side moves first inside every batch and lands before the prefill side starts, so between batches version 2 stands one decode step past the plan's mark on 4 ticks: at worst 2 of 8 decode beside 0 of 12 prefill, 25 points off at tolerance 5",
		},
		protocol: false,
	},
}

func init() {
	batchStepWalks = append(batchStepWalks, batchStepWalksGenPdBatch...)
}

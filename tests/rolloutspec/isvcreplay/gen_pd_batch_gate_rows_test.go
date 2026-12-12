package isvcreplay_test

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Each row names the strategies, budgets and effective group tolerance of a case.
// A side named in behind receives its turn one pass later in each batch.
var genPdBatchGateRows = []genPdBatchGateWalk{
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the steps of 2 prefill and 1 decode are not the sides' 3:1, so between batches version 2 stands one prefill past the mark: 16.7 points off at 2:1 and 5:2, past the tolerance of 5, until the prefill side finishes",
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "2"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 5,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:     []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance: 20,
		},
		behind: v1beta1.EngineComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-together",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the rollback flips the target back to version 1 while 3 prefill and 1 decode still move, so the target's picture stands 3 of 6 beside 2 of 2 for a tick, 50 points off at tolerance 5",
		},
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-prefill-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the rollback flips the target back to version 1 while 3 prefill and 1 decode still move, so the target's picture stands 3 of 6 beside 2 of 2 for a tick, 50 points off at tolerance 5",
		},
		behind: v1beta1.DecoderComponent,
	},
	{
		name: "gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-decode-first",
		shape: referenceShape{
			sides: map[v1beta1.ComponentType]referenceShapeSide{
				v1beta1.EngineComponent:  batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "3"),
				v1beta1.DecoderComponent: batchStepSide(workloadtypes.UpdateStrategyRecreatePod, "1"),
			},
			order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			tolerance:  5,
			knownDrift: "the rollback flips the target back to version 1 while 3 prefill and 1 decode still move, so the target's picture stands 3 of 6 beside 2 of 2 for two ticks, 50 points off at tolerance 5",
		},
		behind: v1beta1.EngineComponent,
	},
}

func init() {
	genPdBatchGateWalks = append(genPdBatchGateWalks, genPdBatchGateRows...)
}

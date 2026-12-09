package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// plainWalkSide is the update strategy and the budget words of one pushed
// member of a plain-operation walk: maxSurge then maxUnavailable, each a
// count or a percent. The service lane's spec carries neither, so this
// table states them. The probe holds the member's Instances in flight on
// every tick to the step the declared budget admits at its count, so a
// stated budget is one the golden walks.
type plainWalkSide struct {
	strategy       workloadtypes.UpdateStrategyType
	maxSurge       string
	maxUnavailable string
}

// step is the number of Instances the side's budget lets move at once at
// a count: a surging side's maxSurge, any other side's maxUnavailable; a
// percent rounds up, as the engine resolves it.
func (s plainWalkSide) step(count int32) int32 {
	word := s.maxUnavailable
	if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		word = s.maxSurge
	}
	if percent, ok := strings.CutSuffix(word, "%"); ok {
		n, _ := strconv.Atoi(percent)
		return (count*int32(n) + 99) / 100
	}
	n, _ := strconv.Atoi(word)
	return int32(n)
}

// plainWalk is one whole-service timeline of a plain operation on a
// settled service: a push of one, two or three Components under a group
// of any kind or under none, a scale of one or both sides, or a push under
// a partition. sides are the members the walk pushes, with what each
// declares; bounds are, per member, the most pods its golden shows live
// and the fewest Ready and serving once every Instance of its count has
// served, the golden's own numbers tightened to what it shows. The member
// stand-in builds a replacement before it retires the old pod under every
// strategy, so a drain-first side's peak reads one step over its count.
type plainWalk struct {
	name   string
	sides  map[v1beta1.ComponentType]plainWalkSide
	bounds map[v1beta1.ComponentType]memberBudget
}

// plainOperationWalks are the plain-operation walks the probe reads: the
// pushes, scales and partitioned pushes of a prefill/decode service.
var plainOperationWalks = []plainWalk{
	{
		name: "prefill-decode-bluegreen-decode-surges-four-while-prefill-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "4", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {12, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-decode-surges-two-while-prefill-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "2", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {10, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-eight-eight-in-place-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {inPlace, "1", "1"},
			v1beta1.DecoderComponent: {inPlace, "1", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-eight-eight-recreate-all-at-once",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "100%"},
			v1beta1.DecoderComponent: {recreate, "0", "100%"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}, v1beta1.DecoderComponent: {16, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-eight-eight-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-eight-four-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-eight-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-surge-partition-holds-two-prefill",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-bluegreen-two-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-keep-ratio-both-sides-scaled-down-to-two",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-eight-eight-recreate-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "1"},
			v1beta1.DecoderComponent: {recreate, "0", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-eight-eight-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-eight-eight-surge-two-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "2", "0"},
			v1beta1.DecoderComponent: {surge, "2", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {10, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-eight-two-recreate-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "1"},
			v1beta1.DecoderComponent: {recreate, "0", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-eight-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-one-one-surge",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-prefill-rebuilds-three-while-decode-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "3"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {11, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-prefill-rebuilds-two-while-decode-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "2"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-prefill-surges-half-while-decode-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "50%", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-surge-partition-holds-two-prefill",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-three-three-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-tolerance-five-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-tolerance-ten-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-two-two-recreate-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "1"},
			v1beta1.DecoderComponent: {recreate, "0", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-two-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-keep-ratio-two-two-tolerance-ten-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-no-group-surge-partition-holds-two-prefill",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-rolling-both-sides-scaled-down-to-two",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-eight-eight-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-eight-eight-surge-two-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "2", "0"},
			v1beta1.DecoderComponent: {surge, "2", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {10, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-group-budget-a-quarter-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-group-budget-one-and-one-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-group-budget-two-and-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-prefill-in-place-while-decode-surges",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {inPlace, "0", "1"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-prefill-rebuilds-while-decode-surges",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "1"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-prefill-surges-half-while-decode-surges-one",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "50%", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-prefill-surges-while-decode-rebuilds",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {recreate, "0", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-surge-partition-holds-two-prefill",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-rolling-two-two-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-router-bluegreen-three-components-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
			v1beta1.RouterComponent:  {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}},
	},
	{
		name: "prefill-decode-router-keep-ratio-three-components-surge-one-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
			v1beta1.RouterComponent:  {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}},
	},
	{
		name: "prefill-decode-router-no-group-all-three-pushed-surge",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
			v1beta1.RouterComponent:  {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}},
	},
	{
		name:   "prefill-decode-router-no-group-both-sides-scaled-down-from-eight-to-two",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 2}, v1beta1.DecoderComponent: {8, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-router-no-group-both-sides-scaled-down-to-four",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {8, 4}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-router-no-group-both-sides-scaled-down-to-two",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-router-no-group-engine-pushed-alone-surge",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "prefill-decode-router-no-group-engine-pushed-twice",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-router-no-group-scaled-down-to-one-and-two",
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-eight-eight-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-prefill-surges-two-at-a-time",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "2", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-two-two-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-two-two-recreate-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {recreate, "0", "1"},
			v1beta1.DecoderComponent: {recreate, "0", "1"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-waits-sixty-seconds",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-decoder-then-engine-waits-thirty-seconds",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-engine-then-decoder-eight-eight-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name: "sequential-router-then-decoder-then-engine-eight-eight-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
			v1beta1.RouterComponent:  {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {3, 2}},
	},
	{
		name: "sequential-router-then-decoder-then-engine-two-two-no-wait",
		sides: map[v1beta1.ComponentType]plainWalkSide{
			v1beta1.EngineComponent:  {surge, "1", "0"},
			v1beta1.DecoderComponent: {surge, "1", "0"},
			v1beta1.RouterComponent:  {surge, "1", "0"},
		},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {3, 2}},
	},
}

// TestPlainOperationWalksSettleWithinTheirBudgets replays each walk with
// the observer on, holds the trace to its golden, holds every tick to
// each member's ceiling and, from the first tick on which every Instance
// of its count serves, to its serving minimum, holds each pushed side's
// Instances in flight to the step its declared budget admits, and holds
// the last tick to the end state of a settled service.
func TestPlainOperationWalksSettleWithinTheirBudgets(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range plainOperationWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			var last replay.TickView
			stood := map[v1beta1.ComponentType]bool{}
			observe := func(view replay.TickView) {
				last = view
				checkPlainWalkTick(t, view, walk, stood)
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", walk.name)
			}
			for c := range walk.bounds {
				if !stood[c] {
					t.Errorf("no tick shows every %s Instance serving; the golden proves no serving minimum for it", c)
				}
			}
			perInstance := map[v1beta1.ComponentType]int32{}
			for comp, cs := range tc.scenario.Initial.Service.Components {
				perInstance[v1beta1.ComponentType(comp)] = 1 + cs.Workers
			}
			checkServiceSettled(t, last, perInstance)
		})
	}
}

// checkPlainWalkTick reads one tick: each bounded member's live pods
// against its ceiling and, once every Instance of the member has served,
// its serving pods against its minimum; and each pushed side's Instances
// started toward the update revision and not yet on it against the step
// its budget admits.
func checkPlainWalkTick(t *testing.T, view replay.TickView, walk plainWalk, stood map[v1beta1.ComponentType]bool) {
	t.Helper()
	for _, finding := range plainWalkTickFindings(view, walk, stood) {
		t.Error(finding)
	}
}

// plainWalkTickFindings is checkPlainWalkTick's reading of one tick,
// returned as the sentences the check fails with.
func plainWalkTickFindings(view replay.TickView, walk plainWalk, stood map[v1beta1.ComponentType]bool) []string {
	var findings []string
	for c, want := range walk.bounds {
		findings = append(findings, memberBudgetFindings(view, c, want, stood)...)
	}
	for c, side := range walk.sides {
		ir := view.Replicas[c]
		if ir == nil || ir.Spec.Replicas == nil {
			continue
		}
		if open, step := openReplacementsOf(ir), side.step(*ir.Spec.Replicas); open > step {
			findings = append(findings, fmt.Sprintf("tick %d: %s has %d Instance(s) moving to its update revision, over the step of %d its budget admits", view.Tick, c, open, step))
		}
	}
	return findings
}

func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestPlainOperationWalksSettleWithinTheirBudgets", By: "checkPlainWalkTick",
		Counts:  "counts each member's Ready and serving pods on every tick, once all its Instances have served, against the walk's minimum.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldWithoutProtocolChange,
		Walks: plainOperationHeldWalks, Refuses: plainOperationRefusesAMemberThatStopsServing,
	})
}

// plainOperationHeldWalks are the walks whose bounds hold a serving
// minimum for every member.
func plainOperationHeldWalks() []string {
	var out []string
	for _, walk := range plainOperationWalks {
		if boundsEveryMember(walk.name, walk.bounds) {
			out = append(out, walk.name)
		}
	}
	return out
}

// plainOperationRefusesAMemberThatStopsServing replays a walk and, once a
// member has stood whole, hands the check the same tick with every pod of
// that member gone.
func plainOperationRefusesAMemberThatStopsServing(t *testing.T) []string {
	rows := map[string]plainWalk{}
	for _, walk := range plainOperationWalks {
		rows[walk.name] = walk
	}
	return refusedOnAWalk(plainOperationHeldWalks(), func(walk string) []string {
		return stoppedServingFindings(t, walk, rows[walk].bounds, func(view replay.TickView, stood map[v1beta1.ComponentType]bool) []string {
			return plainWalkTickFindings(view, rows[walk], stood)
		})
	})
}

// openReplacementsOf counts the member's Instances started toward its
// update revision and not yet running it, as the gate reads a published
// row.
func openReplacementsOf(ir *v1beta1.InferenceReplica) int32 {
	update := ir.Status.UpdateRevision
	var open int32
	for _, row := range ir.Status.InstanceStatuses {
		if row.TargetRevision == update && row.RunningRevision != update {
			open++
		}
	}
	return open
}

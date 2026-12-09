// The gen-pd-reference-walks family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The reference walks of the family: the most pods each member ever runs
// live and the fewest serving once every Instance of its count had served. A
// drain-first or in-place side peaks at its count and serves its count less
// its step between batches; a surging side peaks its step over its count and
// never serves fewer than its count; a side scaled up a quarter reads its new
// count and the step the new count resolves.
var serviceBudgetScenariosGenPdReferenceWalks = []serviceBudget{
	{"eight-eight-recreate-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 7}}},
	{"eight-eight-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 7}}},
	{"eight-eight-surge-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}}},
	{"eight-eight-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {9, 8}}},
	{"eight-eight-in-place-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 7}}},
	{"eight-eight-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 7}}},
	{"eight-eight-bluegreen-recreate-twenty-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {8, 6}}},
	{"eight-eight-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {8, 6}}},
	{"eight-eight-bluegreen-surge-whole-fleet-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {10, 8}}},
	{"eight-eight-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-surge-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {14, 12}, v1beta1.DecoderComponent: {9, 8}}},
	{"twelve-eight-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {14, 12}, v1beta1.DecoderComponent: {9, 8}}},
	{"twelve-eight-in-place-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-bluegreen-recreate-twenty-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-bluegreen-surge-whole-fleet-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twenty-four-eight-recreate-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 21}, v1beta1.DecoderComponent: {8, 7}}},
	{"twenty-four-eight-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 21}, v1beta1.DecoderComponent: {8, 7}}},
	{"twenty-four-eight-surge-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {27, 24}, v1beta1.DecoderComponent: {9, 8}}},
	{"twenty-four-eight-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {27, 24}, v1beta1.DecoderComponent: {9, 8}}},
	{"twenty-four-eight-in-place-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 21}, v1beta1.DecoderComponent: {8, 7}}},
	{"twenty-four-eight-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 21}, v1beta1.DecoderComponent: {8, 7}}},
	{"twenty-four-eight-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 19}, v1beta1.DecoderComponent: {8, 6}}},
	{"twenty-four-eight-bluegreen-surge-whole-fleet-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 24}, v1beta1.DecoderComponent: {10, 8}}},
	{"twenty-four-eight-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 24}, v1beta1.DecoderComponent: {10, 8}}},
	{"thirty-ten-recreate-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-surge-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {33, 30}, v1beta1.DecoderComponent: {11, 10}}},
	{"thirty-ten-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {33, 30}, v1beta1.DecoderComponent: {11, 10}}},
	{"thirty-ten-in-place-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-bluegreen-recreate-twenty-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 24}, v1beta1.DecoderComponent: {10, 8}}},
	{"thirty-ten-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 24}, v1beta1.DecoderComponent: {10, 8}}},
	{"thirty-ten-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {38, 30}, v1beta1.DecoderComponent: {13, 10}}},
	{"six-two-recreate-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 5}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 5}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-in-place-ten-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 5}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 5}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-bluegreen-recreate-twenty-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-bluegreen-surge-whole-fleet-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"eight-two-recreate-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {2, 1}}},
	{"eight-two-surge-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {3, 2}}},
	{"eight-two-in-place-ten-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {2, 1}}},
	{"eight-two-bluegreen-recreate-twenty-percent-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"eight-two-bluegreen-recreate-twenty-percent-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"eight-two-bluegreen-surge-whole-fleet-both-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {3, 2}}},
	{"eight-two-bluegreen-surge-whole-fleet-no-rules", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {3, 2}}},
	{"twelve-eight-recreate-ten-percent-both-rules-both-scaled-up-at-batch-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 10}, v1beta1.DecoderComponent: {10, 7}}},
	{"twelve-eight-recreate-ten-percent-both-rules-paused-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-recreate-ten-percent-both-rules-third-version-at-the-last-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 10}, v1beta1.DecoderComponent: {8, 7}}},
	{"twelve-eight-surge-ten-percent-both-rules-both-scaled-up-at-batch-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {17, 12}, v1beta1.DecoderComponent: {11, 8}}},
	{"twelve-eight-surge-ten-percent-both-rules-paused-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {14, 12}, v1beta1.DecoderComponent: {9, 8}}},
	{"twelve-eight-surge-ten-percent-both-rules-third-version-at-the-last-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {14, 12}, v1beta1.DecoderComponent: {9, 8}}},
	{"thirty-ten-recreate-ten-percent-both-rules-prefill-scaled-up-at-batch-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {38, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-recreate-ten-percent-both-rules-paused-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-recreate-ten-percent-both-rules-third-version-at-the-last-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {30, 27}, v1beta1.DecoderComponent: {10, 9}}},
	{"thirty-ten-surge-ten-percent-both-rules-prefill-scaled-up-at-batch-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {42, 30}, v1beta1.DecoderComponent: {11, 10}}},
	{"thirty-ten-surge-ten-percent-both-rules-paused-at-the-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {33, 30}, v1beta1.DecoderComponent: {11, 10}}},
	{"thirty-ten-surge-ten-percent-both-rules-third-version-at-the-last-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {33, 30}, v1beta1.DecoderComponent: {11, 10}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenPdReferenceWalks...)
}

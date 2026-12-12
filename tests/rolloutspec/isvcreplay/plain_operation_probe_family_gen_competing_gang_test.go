package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// Without a group, each engine's own budget sets how many gangs may roll.
// A surge adds one gang. Rebuilding a gang takes one out of service.
var plainOperationWalksGenCompetingGang = []plainWalk{
	{
		name:   "three-engines-no-group-pushed-by-surge-one-at-a-time",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}},
	},
	{
		name:   "gen-competing-gang-two-gangs-four-pods-in-place-second-held-placed-no-group",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {inPlace, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}},
	},
	{
		name:   "gen-competing-gang-three-gangs-four-pods-in-place-first-held-placed-no-group",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {inPlace, "0", "1"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}},
	},
}

func init() {
	plainOperationWalks = append(plainOperationWalks, plainOperationWalksGenCompetingGang...)
}

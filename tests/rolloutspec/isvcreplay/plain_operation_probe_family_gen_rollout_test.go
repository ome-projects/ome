package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// Rows of the plain-operation table for walks that push the engine alone
// with no rollout group, by surge one Instance at a time, on five shapes.
// The pushed side peaks one Instance over its count and never serves fewer
// than its count. Every member that keeps its template holds its count on
// both sides.
var plainOperationWalksGenRollout = []plainWalk{
	{
		name:   "four-engines-no-group-pushed-by-surge-one-at-a-time",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}},
	},
	{
		name:   "two-engines-no-group-pushed-by-surge-one-at-a-time",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}},
	},
	{
		name:   "four-engines-and-two-routers-no-group-engine-pushed-alone-surge",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-four-four-and-two-routers-no-group-engine-pushed-alone-surge",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}},
	},
	{
		name:   "prefill-decode-two-two-and-two-routers-no-group-engine-pushed-alone-surge",
		sides:  map[v1beta1.ComponentType]plainWalkSide{v1beta1.EngineComponent: {surge, "1", "0"}},
		bounds: map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}},
	},
}

func init() {
	plainOperationWalks = append(plainOperationWalks, plainOperationWalksGenRollout...)
}

// The gen-crashloop-group family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The crash walks of the family: the most pods each member ever runs live
// and the fewest serving once every Instance of its count had served. A
// surging side peaks one over its count and a drain-first side stays at
// it. The broken side serves one under its count while the broken Instance
// waits for its replacement, and two under it where a drain-first roll had
// already taken an Instance when the break landed. A healthy surging side
// never serves fewer than its count, a healthy drain-first side serves one
// fewer while an Instance is rebuilt, and the routers hold two.
var serviceBudgetScenariosGenCrashloopGroup = []serviceBudget{
	{"four-engines-bluegreen-drain-first-one-highest-engine-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-bluegreen-drain-first-one-highest-engine-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"four-engines-bluegreen-surge-one-highest-engine-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}}},
	{"four-engines-bluegreen-surge-one-highest-engine-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}}},
	{"four-engines-rolling-drain-first-one-highest-engine-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-drain-first-one-highest-engine-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"four-engines-rolling-surge-one-highest-engine-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}}},
	{"four-engines-rolling-surge-one-highest-engine-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}}},
	{"four-four-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-ratio-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-ratio-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-rolling-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-rolling-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-rolling-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-rolling-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-sequential-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-sequential-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-bluegreen-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-bluegreen-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-ratio-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-ratio-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-three-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-bluegreen-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-ratio-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-ratio-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-sequential-surge-one-highest-prefill-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-sequential-surge-one-highest-prefill-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCrashloopGroup...)
}

// The gen-crashloop family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The crash walks of the service lane: the most pods each member ever runs
// live and the fewest serving once every Instance of its count had served.
// A surging engine peaks one over its count, a drain-first one at it, and
// either serves one under its drain budget while the crashing Instance
// waits for its replacement; a decoder pushed under the group surges one
// at a time and never serves fewer than its count; the routers hold two.
var serviceBudgetScenariosGenCrashloop = []serviceBudget{
	{"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-drain-first-two-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-eight-eight-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 7}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-eight-eight-rolling-group-beside-two-routers-both-sides-pushed-drain-first-two-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {9, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-group-beside-two-routers-both-sides-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-group-beside-two-routers-both-sides-pushed-by-surge-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-group-beside-two-routers-both-sides-pushed-drain-first-one-at-a-time-the-highest-prefill-instance-crashing-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCrashloop...)
}

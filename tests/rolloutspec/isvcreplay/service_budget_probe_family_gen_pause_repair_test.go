package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-pause-repair family's rows of the service-budget table: the stand-in
// keeps the crashed Instance's pod serving, so a member peaks at its count
// with nothing pushed and one over it while the roll surges one Instance at
// a time, and never serves fewer than its count once the set stood; the
// routers keep their two pods.
var serviceBudgetScenariosGenPauseRepair = []serviceBudget{
	{"four-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}}},
	{"four-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"two-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}}},
	{"prefill-decode-four-four-rolling-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-highest-engine-crashing-paused-while-its-repair-runs-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-highest-engine-crashing-paused-while-its-repair-runs-the-fix-pushed-while-paused-then-unpaused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenPauseRepair...)
}
